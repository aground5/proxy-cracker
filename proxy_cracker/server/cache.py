"""In-memory cache and write-behind components for server hot paths."""

from __future__ import annotations

import asyncio
import copy
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .models import TelemetryEventRecord
from .telemetry import TelemetryHub


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class TelemetryWriteItem:
    event_type: str
    bot_id: str | None
    task_id: str | None
    payload: dict[str, Any]
    created_at: datetime


class DashboardSnapshotCache:
    """Small TTL cache for expensive dashboard aggregation queries."""

    def __init__(self, *, ttl_sec: float = 1.0) -> None:
        self._ttl_sec = max(0.0, float(ttl_sec))
        self._snapshot: dict[str, Any] | None = None
        self._updated_at_mono: float = 0.0
        self._lock = asyncio.Lock()

    async def get(self) -> dict[str, Any] | None:
        async with self._lock:
            if self._snapshot is None:
                return None
            if self._ttl_sec == 0.0:
                return None
            age = time.monotonic() - self._updated_at_mono
            if age > self._ttl_sec:
                return None
            return copy.deepcopy(self._snapshot)

    async def set(self, snapshot: dict[str, Any]) -> None:
        async with self._lock:
            self._snapshot = copy.deepcopy(snapshot)
            self._updated_at_mono = time.monotonic()

    async def invalidate(self) -> None:
        async with self._lock:
            self._snapshot = None
            self._updated_at_mono = 0.0


class TelemetryEventCache:
    """Write-behind cache for telemetry events with real-time fan-out."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        hub: TelemetryHub,
        flush_interval_sec: float = 0.5,
        flush_batch_size: int = 200,
        queue_max_size: int = 10000,
        recent_events_max: int = 1000,
    ) -> None:
        self._session_factory = session_factory
        self._hub = hub
        self._flush_interval_sec = max(0.05, float(flush_interval_sec))
        self._flush_batch_size = max(1, int(flush_batch_size))
        self._queue: asyncio.Queue[TelemetryWriteItem] = asyncio.Queue(maxsize=max(1, int(queue_max_size)))
        self._recent_events: deque[dict[str, Any]] = deque(maxlen=max(1, int(recent_events_max)))
        self._recent_lock = asyncio.Lock()
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._task is not None:
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._run_loop())

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            await self._task
            self._task = None
        await self._flush_now(self._drain_queue_nowait())

    async def publish(
        self,
        *,
        event_type: str,
        payload: dict[str, Any],
        bot_id: str | None = None,
        task_id: str | None = None,
        persist: bool = True,
        created_at: datetime | None = None,
    ) -> dict[str, Any]:
        ts = created_at or utcnow()
        event = {
            "id": None,
            "type": event_type,
            "event_type": event_type,
            "bot_id": bot_id,
            "task_id": task_id,
            "payload": payload,
            "created_at": ts.isoformat(),
        }
        async with self._recent_lock:
            self._recent_events.appendleft(event)
        await self._hub.publish(event)
        if persist:
            self._enqueue_write(
                TelemetryWriteItem(
                    event_type=event_type,
                    bot_id=bot_id,
                    task_id=task_id,
                    payload=payload,
                    created_at=ts,
                )
            )
        return event

    async def publish_external(self, event: dict[str, Any], *, persist: bool = True) -> dict[str, Any]:
        event_type = str(event.get("type") or event.get("event_type") or "event")
        payload_raw = event.get("payload")
        payload = payload_raw if isinstance(payload_raw, dict) else {}
        created_at_raw = event.get("created_at")
        created_at: datetime | None = None
        if isinstance(created_at_raw, str) and created_at_raw:
            try:
                created_at = datetime.fromisoformat(created_at_raw)
            except ValueError:
                created_at = None
        return await self.publish(
            event_type=event_type,
            payload=payload,
            bot_id=event.get("bot_id"),
            task_id=event.get("task_id"),
            persist=persist,
            created_at=created_at,
        )

    async def get_recent_events(self, *, limit: int) -> list[dict[str, Any]]:
        n = max(0, int(limit))
        async with self._recent_lock:
            if n == 0:
                return []
            return [copy.deepcopy(item) for item in list(self._recent_events)[:n]]

    def _enqueue_write(self, item: TelemetryWriteItem) -> None:
        try:
            self._queue.put_nowait(item)
            return
        except asyncio.QueueFull:
            pass
        # Drop oldest item when queue is full to preserve liveness.
        try:
            self._queue.get_nowait()
        except asyncio.QueueEmpty:
            return
        try:
            self._queue.put_nowait(item)
        except asyncio.QueueFull:
            return

    def _drain_queue_nowait(self) -> list[TelemetryWriteItem]:
        items: list[TelemetryWriteItem] = []
        while True:
            try:
                items.append(self._queue.get_nowait())
            except asyncio.QueueEmpty:
                break
        return items

    async def _run_loop(self) -> None:
        while not self._stop.is_set():
            try:
                first = await asyncio.wait_for(self._queue.get(), timeout=self._flush_interval_sec)
            except TimeoutError:
                continue
            batch = [first]
            while len(batch) < self._flush_batch_size:
                try:
                    batch.append(self._queue.get_nowait())
                except asyncio.QueueEmpty:
                    break
            await self._flush_now(batch)

    async def _flush_now(self, batch: list[TelemetryWriteItem]) -> None:
        if not batch:
            return
        rows = [
            {
                "event_type": item.event_type,
                "bot_id": item.bot_id,
                "task_id": item.task_id,
                "payload": item.payload,
                "created_at": item.created_at,
            }
            for item in batch
        ]
        try:
            async with self._session_factory() as session:
                await session.execute(insert(TelemetryEventRecord), rows)
                await session.commit()
        except Exception:
            # Keep serving requests even if telemetry persistence temporarily fails.
            return
