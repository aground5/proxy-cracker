"""Async bot worker that polls tasks from control-plane server."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import socket
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import httpx
from httpx_socks import AsyncProxyTransport

from .gofile_profile import (
    account_create_headers,
    config_js_headers,
    content_request_headers,
    extract_website_token,
    parse_account_create_response,
    parse_content_api_status,
)


@dataclass
class RequestResult:
    ok: bool
    status_code: int | None
    body: str
    error: str | None
    latency_ms: int


@dataclass
class PendingTaskResult:
    task_id: str
    task_type: str
    payload: dict[str, Any]


SOCKS_PROXY_SCHEMES = {"socks4", "socks4a", "socks5", "socks5h"}


def _proxy_scheme(proxy_url: str) -> str:
    return urlsplit(proxy_url).scheme.strip().lower()


def _build_async_proxy_client(
    *,
    proxy_url: str,
    timeout_sec: float,
    follow_redirects: bool,
    insecure_tls: bool,
) -> httpx.AsyncClient:
    scheme = _proxy_scheme(proxy_url)
    common = {
        "verify": not insecure_tls,
        "follow_redirects": follow_redirects,
        "timeout": httpx.Timeout(timeout_sec),
        "trust_env": False,
    }
    if scheme in SOCKS_PROXY_SCHEMES:
        transport = AsyncProxyTransport.from_url(proxy_url)
        return httpx.AsyncClient(transport=transport, **common)
    return httpx.AsyncClient(proxy=proxy_url, **common)


async def run_request(
    *,
    url: str,
    proxy_url: str,
    timeout_sec: float,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    cookies: dict[str, str] | None = None,
    data: str | None = None,
    follow_redirects: bool = True,
    insecure_tls: bool = True,
) -> RequestResult:
    started = time.perf_counter()
    try:
        async with _build_async_proxy_client(
            proxy_url=proxy_url,
            timeout_sec=timeout_sec,
            follow_redirects=follow_redirects,
            insecure_tls=insecure_tls,
        ) as client:
            response = await client.request(
                method=method.upper(),
                url=url,
                headers=headers,
                cookies=cookies,
                content=data,
            )
    except Exception as exc:
        latency_ms = int((time.perf_counter() - started) * 1000)
        return RequestResult(
            ok=False,
            status_code=None,
            body="",
            error=f"{type(exc).__name__}: {exc}",
            latency_ms=latency_ms,
        )

    latency_ms = int((time.perf_counter() - started) * 1000)
    status_code = int(response.status_code)
    body = response.text
    ok = 200 <= status_code < 400
    return RequestResult(
        ok=ok,
        status_code=status_code,
        body=body,
        error=None if ok else f"request returned {status_code}",
        latency_ms=latency_ms,
    )


class BotWorker:
    def __init__(
        self,
        *,
        server_url: str,
        name: str,
        version: str,
        concurrency: int = 1,
        poll_interval_sec: float = 0.5,
        heartbeat_interval_sec: float = 5.0,
        insecure_tls: bool = True,
        result_submit_retries: int = 5,
        retry_backoff_sec: float = 0.5,
        result_batch_size: int = 20,
        result_flush_interval_sec: float = 0.5,
    ) -> None:
        self.server_url = server_url.rstrip("/")
        self.name = name
        self.version = version
        self.concurrency = max(1, int(concurrency))
        self.poll_interval_sec = poll_interval_sec
        self.heartbeat_interval_sec = heartbeat_interval_sec
        self.insecure_tls = insecure_tls
        self.result_submit_retries = max(1, int(result_submit_retries))
        self.retry_backoff_sec = max(0.1, float(retry_backoff_sec))
        self.result_batch_size = max(1, int(result_batch_size))
        self.result_flush_interval_sec = max(0.05, float(result_flush_interval_sec))
        self.bot_id: str | None = None
        self._stop = asyncio.Event()
        self._inflight: set[asyncio.Task[None]] = set()
        self._pending_results: list[PendingTaskResult] = []
        self._pending_results_lock = asyncio.Lock()
        self._last_result_flush_mono = time.monotonic()
        self._client = httpx.AsyncClient(timeout=20.0)

    async def close(self) -> None:
        await self._client.aclose()

    async def run_forever(self) -> None:
        await self.register()
        heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        try:
            while not self._stop.is_set():
                await self._flush_pending_results_if_due(force=False)
                capacity = self.concurrency - len(self._inflight)
                if capacity > 0:
                    try:
                        await self.poll_once(max_tasks=capacity)
                    except Exception as exc:
                        await self.emit("poll_error", {"error": str(exc)})
                await self._wait_or_reap(timeout=self.poll_interval_sec)
                await self._flush_pending_results_if_due(force=False)
        finally:
            self._stop.set()
            heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat_task
            for task in list(self._inflight):
                task.cancel()
            if self._inflight:
                await asyncio.gather(*self._inflight, return_exceptions=True)
            for _ in range(self.result_submit_retries):
                await self._flush_pending_results_if_due(force=True)
                if await self._pending_result_count() == 0:
                    break
                await asyncio.sleep(self.retry_backoff_sec)
            await self.close()

    async def register(self) -> None:
        payload = {
            "name": self.name,
            "version": self.version,
            "metadata": {"host": socket.gethostname(), "concurrency": self.concurrency},
        }
        r = await self._client.post(f"{self.server_url}/api/bots/register", json=payload)
        r.raise_for_status()
        self.bot_id = r.json()["bot_id"]

    async def _heartbeat_loop(self) -> None:
        assert self.bot_id
        while not self._stop.is_set():
            try:
                await self._client.post(
                    f"{self.server_url}/api/bots/{self.bot_id}/heartbeat",
                    json={
                        "metadata": {
                            "host": socket.gethostname(),
                            "concurrency": self.concurrency,
                            "inflight_tasks": len(self._inflight),
                        }
                    },
                )
            except Exception:
                pass
            await asyncio.sleep(self.heartbeat_interval_sec)

    async def _wait_or_reap(self, timeout: float) -> None:
        if not self._inflight:
            await asyncio.sleep(timeout)
            return
        done, pending = await asyncio.wait(self._inflight, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        self._inflight = set(pending)
        for task in done:
            with contextlib.suppress(asyncio.CancelledError):
                exc = task.exception()
                if exc is not None:
                    await self.emit("task_runner_error", {"error": str(exc)})

    async def poll_once(self, *, max_tasks: int = 1) -> None:
        assert self.bot_id
        limit = max(1, min(int(max_tasks), 100))
        r = await self._client.post(
            f"{self.server_url}/api/bots/{self.bot_id}/poll-task",
            json={"max_tasks": limit},
        )
        r.raise_for_status()
        tasks = r.json().get("tasks", [])
        for task in tasks:
            if len(self._inflight) >= self.concurrency:
                break
            worker_task = asyncio.create_task(self._execute_task_safe(task))
            self._inflight.add(worker_task)

    async def _execute_task_safe(self, task: dict[str, Any]) -> None:
        try:
            await self.execute_task(task)
        except Exception as exc:  # pragma: no cover - safety net
            await self.emit("task_runner_error", {"error": str(exc)}, task_id=task.get("id"))

    async def _pending_result_count(self) -> int:
        async with self._pending_results_lock:
            return len(self._pending_results)

    async def _queue_task_result(self, pending: PendingTaskResult) -> None:
        async with self._pending_results_lock:
            self._pending_results.append(pending)

    async def _restore_pending_results(self, batch: list[PendingTaskResult]) -> None:
        if not batch:
            return
        async with self._pending_results_lock:
            self._pending_results = batch + self._pending_results

    async def _emit_task_finished_for(self, item: PendingTaskResult) -> None:
        await self.emit(
            "task_finished",
            {
                "task_type": item.task_type,
                "success": item.payload.get("success"),
                "error": item.payload.get("error"),
            },
            task_id=item.task_id,
        )

    async def _flush_pending_results_if_due(self, *, force: bool) -> None:
        now_mono = time.monotonic()
        batch: list[PendingTaskResult] = []
        async with self._pending_results_lock:
            pending_count = len(self._pending_results)
            if pending_count == 0:
                return
            due = (
                force
                or pending_count >= self.result_batch_size
                or (now_mono - self._last_result_flush_mono) >= self.result_flush_interval_sec
            )
            if not due:
                return
            take = pending_count if force else min(pending_count, self.result_batch_size)
            batch = self._pending_results[:take]
            del self._pending_results[:take]
            self._last_result_flush_mono = now_mono

        submitted = await self._submit_result_batch(batch)
        if not submitted:
            await self._restore_pending_results(batch)

    async def _submit_result_batch(self, batch: list[PendingTaskResult]) -> bool:
        assert self.bot_id
        if not batch:
            return True
        payload = {
            "items": [
                {
                    "task_id": item.task_id,
                    "result": item.payload,
                }
                for item in batch
            ]
        }

        for attempt in range(1, self.result_submit_retries + 1):
            try:
                response = await self._client.post(
                    f"{self.server_url}/api/bots/{self.bot_id}/tasks/result-batch",
                    json=payload,
                )
                if response.status_code == 404:
                    fallback_ok = True
                    for item in batch:
                        submitted = await self._submit_task_result(item.task_id, item.payload)
                        if submitted:
                            await self._emit_task_finished_for(item)
                        else:
                            fallback_ok = False
                    return fallback_ok
                response.raise_for_status()
                data = response.json().get("data", {})
                response_items = data.get("items", [])
                by_task_id = {
                    str(item.get("task_id")): item
                    for item in response_items
                    if isinstance(item, dict) and item.get("task_id") is not None
                }
                for item in batch:
                    result = by_task_id.get(item.task_id)
                    if result is None or bool(result.get("ok", True)):
                        await self._emit_task_finished_for(item)
                        continue
                    await self.emit(
                        "task_result_submit_error",
                        {
                            "attempts": attempt,
                            "error": result.get("error", "result rejected"),
                            "status_code": result.get("status_code"),
                        },
                        task_id=item.task_id,
                    )
                return True
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                if 400 <= status < 500 and status != 429:
                    for item in batch:
                        await self.emit(
                            "task_result_submit_error",
                            {"attempts": attempt, "status_code": status, "error": str(exc)},
                            task_id=item.task_id,
                        )
                    return True
                if attempt >= self.result_submit_retries:
                    return False
                await asyncio.sleep(self.retry_backoff_sec * (2 ** (attempt - 1)))
            except Exception:
                if attempt >= self.result_submit_retries:
                    return False
                await asyncio.sleep(self.retry_backoff_sec * (2 ** (attempt - 1)))
        return False

    async def _submit_task_result(self, task_id: str, result_payload: dict[str, Any]) -> bool:
        assert self.bot_id
        for attempt in range(1, self.result_submit_retries + 1):
            try:
                response = await self._client.post(
                    f"{self.server_url}/api/bots/{self.bot_id}/tasks/{task_id}/result",
                    json=result_payload,
                )
                response.raise_for_status()
                return True
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                # 4xx (except 429) are usually non-retriable contract/state errors.
                if 400 <= status < 500 and status != 429:
                    await self.emit(
                        "task_result_submit_error",
                        {"attempts": attempt, "status_code": status, "error": str(exc)},
                        task_id=task_id,
                    )
                    return False
                if attempt >= self.result_submit_retries:
                    await self.emit(
                        "task_result_submit_error",
                        {"attempts": attempt, "status_code": status, "error": str(exc)},
                        task_id=task_id,
                    )
                    return False
                await asyncio.sleep(self.retry_backoff_sec * (2 ** (attempt - 1)))
            except Exception as exc:
                if attempt >= self.result_submit_retries:
                    await self.emit(
                        "task_result_submit_error",
                        {"attempts": attempt, "error": str(exc)},
                        task_id=task_id,
                    )
                    return False
                await asyncio.sleep(self.retry_backoff_sec * (2 ** (attempt - 1)))
        return False

    async def execute_task(self, task: dict[str, Any]) -> None:
        assert self.bot_id
        task_id = task["id"]
        task_type = task["type"]
        await self.emit("task_started", {"task_type": task_type, "proxy": task["proxy_url"]}, task_id=task_id)
        result_payload: dict[str, Any]
        try:
            if task_type == "HEALTHCHECK":
                result_payload = await self._execute_healthcheck(task)
            elif task_type == "SESSION_BOOTSTRAP":
                result_payload = await self._execute_session_bootstrap(task)
            elif task_type == "CRAWL":
                result_payload = await self._execute_crawl(task)
            else:
                result_payload = {"success": False, "error": f"unknown task type {task_type}"}
        except Exception as exc:  # pragma: no cover
            result_payload = {"success": False, "error": str(exc)}

        await self._queue_task_result(
            PendingTaskResult(
                task_id=task_id,
                task_type=task_type,
                payload=result_payload,
            )
        )
        await self._flush_pending_results_if_due(force=False)

    async def emit(self, event_type: str, payload: dict[str, Any], task_id: str | None = None) -> None:
        assert self.bot_id
        try:
            await self._client.post(
                f"{self.server_url}/api/bots/{self.bot_id}/telemetry",
                json={"event_type": event_type, "payload": payload, "task_id": task_id},
            )
        except Exception:
            return

    async def _execute_healthcheck(self, task: dict[str, Any]) -> dict[str, Any]:
        payload = task.get("payload") or {}
        timeout_sec = float(payload.get("timeout_sec", 4.0))
        url = str(payload.get("url", "https://gofile.io"))
        res = await run_request(
            url=url,
            proxy_url=task["proxy_url"],
            timeout_sec=timeout_sec,
            method="GET",
            headers=None,
            cookies=None,
            data=None,
            follow_redirects=True,
            insecure_tls=self.insecure_tls,
        )
        return {
            "success": res.ok,
            "http_status": res.status_code,
            "error": res.error,
            "latency_ms": res.latency_ms,
            "response_body": res.body[:2000],
        }

    async def _execute_session_bootstrap(self, task: dict[str, Any]) -> dict[str, Any]:
        payload = task.get("payload") or {}
        timeout_sec = float(payload.get("timeout_sec", 8.0))
        proxy_url = task["proxy_url"]

        account = await run_request(
            url="https://api.gofile.io/accounts",
            proxy_url=proxy_url,
            timeout_sec=timeout_sec,
            method="POST",
            headers=account_create_headers(),
            cookies=None,
            data="",
            follow_redirects=False,
            insecure_tls=self.insecure_tls,
        )
        account_data = parse_account_create_response(account.body) if account.ok else None
        if not account_data:
            return {
                "success": False,
                "http_status": account.status_code,
                "error": account.error or "failed to create account",
                "latency_ms": account.latency_ms,
                "response_body": account.body[:2000],
            }

        token = str(account_data.get("token", ""))
        wt_resp = await run_request(
            url="https://gofile.io/dist/js/config.js",
            proxy_url=proxy_url,
            timeout_sec=timeout_sec,
            method="GET",
            headers=config_js_headers(),
            cookies={"accountToken": token},
            data=None,
            follow_redirects=True,
            insecure_tls=self.insecure_tls,
        )
        wt = extract_website_token(wt_resp.body) if wt_resp.ok else None
        if not wt:
            return {
                "success": False,
                "http_status": wt_resp.status_code,
                "error": wt_resp.error or "failed to get website token",
                "latency_ms": account.latency_ms + wt_resp.latency_ms,
                "response_body": wt_resp.body[:2000],
            }
        return {
            "success": True,
            "http_status": wt_resp.status_code,
            "latency_ms": account.latency_ms + wt_resp.latency_ms,
            "session_token": token,
            "session_wt": wt,
            "session_account_id": account_data.get("id"),
            "session_root_folder": account_data.get("rootFolder"),
            "response_body": wt_resp.body[:400],
        }

    async def _execute_crawl(self, task: dict[str, Any]) -> dict[str, Any]:
        payload = task.get("payload") or {}
        profile = payload.get("profile", "gofile")
        timeout_sec = float(payload.get("timeout_sec", 10.0))
        request_url = task.get("request_url")
        if not request_url:
            return {"success": False, "error": "missing request_url"}
        headers = None
        if profile == "gofile":
            token = task.get("session_token")
            wt = task.get("session_wt")
            if not token or not wt:
                return {"success": False, "error": "missing gofile session token/wt"}
            headers = content_request_headers(token, wt)

        res = await run_request(
            url=request_url,
            proxy_url=task["proxy_url"],
            timeout_sec=timeout_sec,
            method="GET",
            headers=headers,
            cookies=None,
            data=None,
            follow_redirects=True,
            insecure_tls=self.insecure_tls,
        )
        api_status = parse_content_api_status(res.body) if profile == "gofile" else None
        rate_limited = (res.status_code == 429) or (api_status == "error-rateLimit")
        success = bool(res.status_code is not None and 200 <= res.status_code < 400 and not rate_limited)
        return {
            "success": success,
            "http_status": res.status_code,
            "api_status": api_status,
            "error": "rate_limited" if rate_limited else res.error,
            "latency_ms": res.latency_ms,
            "response_body": res.body[:3000],
            "rate_limited": rate_limited,
            "metadata": {"profile": profile, "request_key": task.get("request_key")},
        }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="proxy-cracker-bot")
    parser.add_argument("--server-url", default="http://127.0.0.1:8080")
    parser.add_argument("--name", required=True)
    parser.add_argument("--version", default="1.0.0")
    parser.add_argument("--concurrency", type=int, default=1, help="Max concurrent tasks to execute")
    parser.add_argument("--result-batch-size", type=int, default=20, help="Max task results per batch upload")
    parser.add_argument(
        "--result-flush-interval",
        type=float,
        default=0.5,
        help="Max seconds to wait before flushing pending task results",
    )
    parser.add_argument("--poll-interval", type=float, default=0.5)
    parser.add_argument("--heartbeat-interval", type=float, default=5.0)
    parser.add_argument("--strict-tls", action="store_true", help="Enable strict TLS verification")
    return parser


async def _amain(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.concurrency < 1:
        raise SystemExit("--concurrency must be >= 1")
    if args.result_batch_size < 1:
        raise SystemExit("--result-batch-size must be >= 1")
    if args.result_flush_interval <= 0:
        raise SystemExit("--result-flush-interval must be > 0")
    worker = BotWorker(
        server_url=args.server_url,
        name=args.name,
        version=args.version,
        concurrency=args.concurrency,
        result_batch_size=args.result_batch_size,
        result_flush_interval_sec=args.result_flush_interval,
        poll_interval_sec=args.poll_interval,
        heartbeat_interval_sec=args.heartbeat_interval,
        insecure_tls=not args.strict_tls,
    )
    await worker.run_forever()
    return 0


def main(argv: list[str] | None = None) -> int:
    return asyncio.run(_amain(argv))


if __name__ == "__main__":
    raise SystemExit(main())
