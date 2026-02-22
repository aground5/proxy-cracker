"""Background async scheduler for proxy checks, sessions, and crawl tasks."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..key_stream import ALPHABET, BASE, KEY_LENGTH
from .config import ServerSettings
from .database import allocate_unique_request_key
from .models import BotNodeRecord, BotStatus, CrawlJobRecord, JobStatus, ProxyRecord, ProxyState, TaskRecord, TaskStatus, TaskType


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def encode_base62(value: int, width: int = KEY_LENGTH) -> str:
    chars: list[str] = []
    n = value
    for _ in range(width):
        n, rem = divmod(n, BASE)
        chars.append(ALPHABET[rem])
    return "".join(reversed(chars))


def build_request_url(base_url: str, request_key: str, profile: str) -> str:
    from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

    parsed = urlsplit(base_url)
    path = parsed.path.rstrip("/")
    new_path = f"{path}/{request_key}" if path else f"/{request_key}"
    query = parsed.query
    if profile == "gofile":
        q = dict(parse_qsl(parsed.query, keep_blank_values=True))
        q.setdefault("page", "1")
        q.setdefault("pageSize", "1")
        query = urlencode(q)
    return urlunsplit((parsed.scheme, parsed.netloc, new_path, query, parsed.fragment))


@dataclass
class SchedulerContext:
    session_factory: async_sessionmaker[AsyncSession]
    settings: ServerSettings
    event_sink: Callable[[dict[str, Any]], Awaitable[None]]


class OrchestratorScheduler:
    def __init__(self, context: SchedulerContext) -> None:
        self.context = context
        self._stop = asyncio.Event()
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        if self._task is not None:
            return
        self._task = asyncio.create_task(self._run_loop())

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            await self._task
            self._task = None

    async def _run_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self.tick()
            except Exception as exc:  # pragma: no cover - defensive logging path
                await self.context.event_sink(
                    {
                        "type": "scheduler_error",
                        "error": str(exc),
                        "ts": utcnow().isoformat(),
                    }
                )
            await asyncio.sleep(self.context.settings.scheduler_interval_sec)

    async def tick(self) -> None:
        now = utcnow()
        async with self.context.session_factory() as session:
            await self._mark_offline_bots(session, now)
            await self._requeue_expired_tasks(session, now)
            await self._enqueue_healthcheck_tasks(session, now)
            await self._enqueue_session_tasks(session, now)
            await self._enqueue_crawl_tasks(session, now)
            await session.commit()

    async def _mark_offline_bots(self, session: AsyncSession, now: datetime) -> None:
        deadline = now - timedelta(seconds=self.context.settings.offline_bot_timeout_sec)
        bots = (
            await session.scalars(
                select(BotNodeRecord).where(
                    BotNodeRecord.status == BotStatus.ONLINE,
                    BotNodeRecord.last_heartbeat_at < deadline,
                )
            )
        ).all()
        for bot in bots:
            bot.status = BotStatus.OFFLINE
            bot.updated_at = now
            await self.context.event_sink(
                {"type": "bot_offline", "bot_id": bot.id, "name": bot.name, "ts": now.isoformat()}
            )

    async def _requeue_expired_tasks(self, session: AsyncSession, now: datetime) -> None:
        tasks = (
            await session.scalars(
                select(TaskRecord).where(
                    TaskRecord.status == TaskStatus.ASSIGNED,
                    TaskRecord.lease_expires_at.is_not(None),
                    TaskRecord.lease_expires_at < now,
                )
            )
        ).all()
        for task in tasks:
            owner_bot_id = task.assigned_bot_id
            task.status = TaskStatus.QUEUED
            task.assigned_bot_id = None
            task.lease_expires_at = None
            task.updated_at = now
            if owner_bot_id:
                owner_bot = await session.get(BotNodeRecord, owner_bot_id)
                if owner_bot is not None and owner_bot.current_task_id == task.id:
                    owner_bot.current_task_id = await session.scalar(
                        select(TaskRecord.id)
                        .where(
                            TaskRecord.assigned_bot_id == owner_bot_id,
                            TaskRecord.status == TaskStatus.ASSIGNED,
                            TaskRecord.id != task.id,
                        )
                        .order_by(TaskRecord.updated_at.asc())
                    )
                    owner_bot.updated_at = now
            await self.context.event_sink(
                {"type": "task_requeued", "task_id": task.id, "task_type": task.task_type, "ts": now.isoformat()}
            )

    async def _enqueue_healthcheck_tasks(self, session: AsyncSession, now: datetime) -> None:
        due = (
            await session.scalars(
                select(ProxyRecord).where(
                    or_(ProxyRecord.next_healthcheck_at.is_(None), ProxyRecord.next_healthcheck_at <= now),
                    or_(ProxyRecord.cooldown_until.is_(None), ProxyRecord.cooldown_until <= now),
                    ProxyRecord.state != ProxyState.DISABLED,
                )
            )
        ).all()
        for proxy in due:
            if await self._has_any_pending_task(session, proxy.id):
                continue
            payload = {
                "url": self.context.settings.healthcheck_url,
                "timeout_sec": self.context.settings.healthcheck_timeout_sec,
            }
            session.add(
                TaskRecord(
                    task_type=TaskType.HEALTHCHECK,
                    proxy_id=proxy.id,
                    payload=payload,
                    status=TaskStatus.QUEUED,
                    created_at=now,
                    updated_at=now,
                )
            )

    async def _enqueue_session_tasks(self, session: AsyncSession, now: datetime) -> None:
        proxies = (
            await session.scalars(
                select(ProxyRecord).where(
                    ProxyRecord.state == ProxyState.ACTIVE,
                    or_(ProxyRecord.session_token.is_(None), ProxyRecord.session_wt.is_(None)),
                    or_(ProxyRecord.cooldown_until.is_(None), ProxyRecord.cooldown_until <= now),
                )
            )
        ).all()
        for proxy in proxies:
            if await self._has_any_pending_task(session, proxy.id):
                continue
            payload = {"timeout_sec": self.context.settings.session_timeout_sec}
            session.add(
                TaskRecord(
                    task_type=TaskType.SESSION_BOOTSTRAP,
                    proxy_id=proxy.id,
                    payload=payload,
                    status=TaskStatus.QUEUED,
                    created_at=now,
                    updated_at=now,
                )
            )

    async def _enqueue_crawl_tasks(self, session: AsyncSession, now: datetime) -> None:
        jobs = (
            await session.scalars(
                select(CrawlJobRecord).where(CrawlJobRecord.status.in_([JobStatus.QUEUED, JobStatus.RUNNING]))
            )
        ).all()
        for job in jobs:
            remaining = max(0, job.target_count - job.created_count)
            if remaining == 0:
                if job.success_count + job.failed_count >= job.target_count:
                    job.status = JobStatus.DONE
                    job.updated_at = now
                continue

            batch = min(remaining, self.context.settings.crawl_enqueue_batch_size)
            created = 0
            for _ in range(batch):
                proxy = await self._claim_proxy_for_crawl(session, now)
                if proxy is None:
                    break
                key = await allocate_unique_request_key(session, encode_fn=encode_base62)
                request_url = build_request_url(job.base_url, key, job.profile)
                task = TaskRecord(
                    task_type=TaskType.CRAWL,
                    proxy_id=proxy.id,
                    job_id=job.id,
                    request_key=key,
                    request_url=request_url,
                    payload={
                        "profile": job.profile,
                        "timeout_sec": self.context.settings.request_timeout_sec,
                    },
                    status=TaskStatus.QUEUED,
                    created_at=now,
                    updated_at=now,
                )
                session.add(task)
                created += 1
                job.created_count += 1
                job.status = JobStatus.RUNNING
                job.updated_at = now

                interval = 1.0 / max(proxy.max_rps, 0.001)
                proxy.next_allowed_at = now + timedelta(seconds=interval)
                proxy.updated_at = now

            if created > 0:
                await self.context.event_sink(
                    {
                        "type": "crawl_tasks_enqueued",
                        "job_id": job.id,
                        "count": created,
                        "remaining": max(0, job.target_count - job.created_count),
                        "ts": now.isoformat(),
                    }
                )

    async def _has_pending_task(self, session: AsyncSession, task_type: TaskType, proxy_id: int) -> bool:
        row = await session.scalar(
            select(TaskRecord.id).where(
                TaskRecord.task_type == task_type,
                TaskRecord.proxy_id == proxy_id,
                TaskRecord.status.in_([TaskStatus.QUEUED, TaskStatus.ASSIGNED]),
            )
        )
        return row is not None

    async def _claim_proxy_for_crawl(self, session: AsyncSession, now: datetime) -> ProxyRecord | None:
        pending_proxy_ids = (
            select(TaskRecord.proxy_id)
            .where(TaskRecord.status.in_([TaskStatus.QUEUED, TaskStatus.ASSIGNED]))
            .subquery()
        )
        proxy = await session.scalar(
            select(ProxyRecord)
            .where(
                ProxyRecord.state == ProxyState.ACTIVE,
                ProxyRecord.session_token.is_not(None),
                ProxyRecord.session_wt.is_not(None),
                or_(ProxyRecord.cooldown_until.is_(None), ProxyRecord.cooldown_until <= now),
                or_(ProxyRecord.next_allowed_at.is_(None), ProxyRecord.next_allowed_at <= now),
                ~ProxyRecord.id.in_(select(pending_proxy_ids.c.proxy_id)),
            )
            .order_by(func.coalesce(ProxyRecord.next_allowed_at, now), ProxyRecord.id)
            .limit(1)
            .with_for_update()
        )
        return proxy

    async def _has_any_pending_task(self, session: AsyncSession, proxy_id: int) -> bool:
        row = await session.scalar(
            select(TaskRecord.id).where(
                TaskRecord.proxy_id == proxy_id,
                TaskRecord.status.in_([TaskStatus.QUEUED, TaskStatus.ASSIGNED]),
            )
        )
        return row is not None


def compute_cooldown(base_cooldown_sec: float, max_cooldown_sec: float, consecutive_failures: int) -> float:
    if consecutive_failures <= 0:
        return 0.0
    return min(base_cooldown_sec * (2 ** (consecutive_failures - 1)), max_cooldown_sec)


def should_isolate(
    *,
    consecutive_failures: int,
    recent_failures: int,
    recent_total: int,
    isolate_after_consecutive_failures: int,
    failure_rate_threshold: float,
    failure_rate_min_samples: int,
) -> bool:
    if consecutive_failures >= isolate_after_consecutive_failures:
        return True
    if recent_total < failure_rate_min_samples:
        return False
    return (recent_failures / max(recent_total, 1)) >= failure_rate_threshold
