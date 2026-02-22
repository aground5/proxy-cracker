import asyncio
import contextlib
import os
import tempfile
import unittest
from datetime import timedelta

try:
    from fastapi.testclient import TestClient

    from proxy_cracker.server.app import create_app
    from proxy_cracker.server.config import ServerSettings
    from proxy_cracker.server.models import ProxyRecord, ProxyState, TaskRecord, TaskStatus, TaskType, utcnow

    _HAS_SERVER_DEPS = True
except ModuleNotFoundError:
    _HAS_SERVER_DEPS = False


@unittest.skipUnless(_HAS_SERVER_DEPS, "server dependencies not installed")
class TestServerTaskContract(unittest.TestCase):
    def setUp(self) -> None:
        fd, path = tempfile.mkstemp(suffix=".db")
        os.close(fd)
        self._db_path = path
        settings = ServerSettings(
            database_url=f"sqlite+aiosqlite:///{self._db_path}",
            scheduler_interval_sec=0.1,
        )
        self.app = create_app(settings=settings)
        self.client = TestClient(self.app)
        self.client.__enter__()

    def tearDown(self) -> None:
        self.client.__exit__(None, None, None)
        for suffix in ("", "-shm", "-wal"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(f"{self._db_path}{suffix}")

    async def _insert_task(
        self,
        *,
        task_status: TaskStatus,
        assigned_bot_id: str | None = None,
        lease_expired: bool = False,
    ) -> str:
        now = utcnow()
        lease_expires_at = None
        if lease_expired:
            lease_expires_at = now - timedelta(seconds=1)
        elif assigned_bot_id:
            lease_expires_at = now + timedelta(seconds=30)

        async with self.app.state.db.session_factory() as session:
            proxy = ProxyRecord(
                proxy_url="socks5://127.0.0.1:1080",
                scheme="socks5",
                host="127.0.0.1",
                port=1080,
                max_rps=1.0,
                state=ProxyState.ACTIVE,
                created_at=now,
                updated_at=now,
            )
            session.add(proxy)
            await session.flush()

            task = TaskRecord(
                task_type=TaskType.HEALTHCHECK,
                status=task_status,
                proxy_id=proxy.id,
                payload={"url": "https://gofile.io", "timeout_sec": 4.0},
                assigned_bot_id=assigned_bot_id,
                lease_expires_at=lease_expires_at,
                created_at=now,
                updated_at=now,
            )
            session.add(task)
            await session.commit()
            return task.id

    def _register_bot(self, name: str) -> str:
        res = self.client.post(
            "/api/bots/register",
            json={"name": name, "version": "test", "metadata": {"host": "test"}},
        )
        self.assertEqual(res.status_code, 200, res.text)
        return str(res.json()["bot_id"])

    def test_reject_duplicate_completion_after_done(self) -> None:
        bot_id = self._register_bot("bot-contract-1")
        task_id = asyncio.run(self._insert_task(task_status=TaskStatus.QUEUED))

        poll = self.client.post(f"/api/bots/{bot_id}/poll-task", json={"max_tasks": 1})
        self.assertEqual(poll.status_code, 200, poll.text)
        tasks = poll.json()["tasks"]
        self.assertEqual(len(tasks), 1)
        self.assertEqual(tasks[0]["id"], task_id)

        first = self.client.post(
            f"/api/bots/{bot_id}/tasks/{task_id}/result",
            json={"success": True, "http_status": 200, "latency_ms": 10},
        )
        self.assertEqual(first.status_code, 200, first.text)

        second = self.client.post(
            f"/api/bots/{bot_id}/tasks/{task_id}/result",
            json={"success": True, "http_status": 200, "latency_ms": 10},
        )
        self.assertEqual(second.status_code, 409, second.text)
        self.assertIn("not assigned", second.text)

    def test_reject_expired_task_lease(self) -> None:
        bot_id = self._register_bot("bot-contract-2")
        task_id = asyncio.run(
            self._insert_task(
                task_status=TaskStatus.ASSIGNED,
                assigned_bot_id=bot_id,
                lease_expired=True,
            )
        )

        res = self.client.post(
            f"/api/bots/{bot_id}/tasks/{task_id}/result",
            json={"success": True, "http_status": 200, "latency_ms": 10},
        )
        self.assertEqual(res.status_code, 409, res.text)
        self.assertIn("lease", res.text)

    def test_result_batch_endpoint(self) -> None:
        bot_id = self._register_bot("bot-contract-3")
        task_id = asyncio.run(self._insert_task(task_status=TaskStatus.QUEUED))

        poll = self.client.post(f"/api/bots/{bot_id}/poll-task", json={"max_tasks": 1})
        self.assertEqual(poll.status_code, 200, poll.text)
        tasks = poll.json()["tasks"]
        self.assertEqual(len(tasks), 1)
        self.assertEqual(tasks[0]["id"], task_id)

        res = self.client.post(
            f"/api/bots/{bot_id}/tasks/result-batch",
            json={
                "items": [
                    {
                        "task_id": task_id,
                        "result": {"success": True, "http_status": 200, "latency_ms": 10},
                    },
                    {
                        "task_id": "missing-task-id",
                        "result": {"success": True, "http_status": 200, "latency_ms": 10},
                    },
                ]
            },
        )
        self.assertEqual(res.status_code, 200, res.text)
        payload = res.json().get("data", {})
        items = {str(item.get("task_id")): item for item in payload.get("items", [])}
        self.assertTrue(items[task_id]["ok"])
        self.assertFalse(items["missing-task-id"]["ok"])


if __name__ == "__main__":
    unittest.main()
