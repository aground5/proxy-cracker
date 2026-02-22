"""Async database bootstrap and helpers."""

from __future__ import annotations

import math
import secrets
from dataclasses import dataclass
from datetime import datetime, timezone

from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from ..discovery import default_discovery_sources
from ..key_stream import MODULUS
from .models import Base, CrawlResultRecord, DiscoverySourceRecord, KeyStreamStateRecord


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class DatabaseConfig:
    url: str
    echo: bool = False


def _random_coprime_step() -> int:
    while True:
        step = secrets.randbelow(MODULUS - 1) + 1
        if math.gcd(step, MODULUS) == 1:
            return step


class AsyncDatabase:
    def __init__(self, config: DatabaseConfig) -> None:
        is_sqlite = config.url.startswith("sqlite")
        connect_args: dict[str, object] = {}
        if is_sqlite:
            # SQLite allows only one writer at a time; wait instead of failing fast.
            connect_args["timeout"] = 30

        self.engine = create_async_engine(
            config.url,
            echo=config.echo,
            future=True,
            connect_args=connect_args,
        )
        self.session_factory = async_sessionmaker(self.engine, expire_on_commit=False, class_=AsyncSession)

        if is_sqlite:
            @event.listens_for(self.engine.sync_engine, "connect")
            def _set_sqlite_pragmas(dbapi_connection, _connection_record) -> None:
                cursor = dbapi_connection.cursor()
                # WAL improves concurrent readers/writers for file-based SQLite.
                cursor.execute("PRAGMA journal_mode=WAL")
                cursor.execute("PRAGMA synchronous=NORMAL")
                cursor.execute("PRAGMA busy_timeout=30000")
                cursor.close()

    async def init_models(self) -> None:
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with self.session_factory() as session:
            await self._ensure_key_stream_state(session)
            await self._ensure_discovery_sources(session)
            await session.commit()

    async def dispose(self) -> None:
        await self.engine.dispose()

    async def _ensure_key_stream_state(self, session: AsyncSession) -> None:
        row = await session.get(KeyStreamStateRecord, 1)
        if row is not None:
            return
        session.add(
            KeyStreamStateRecord(
                id=1,
                start=secrets.randbelow(MODULUS),
                step=_random_coprime_step(),
                emitted=0,
                updated_at=utcnow(),
            )
        )

    async def _ensure_discovery_sources(self, session: AsyncSession) -> None:
        existing = await session.scalar(select(DiscoverySourceRecord.id).limit(1))
        if existing is not None:
            return
        now = utcnow()
        for idx, source in enumerate(default_discovery_sources()):
            urls_raw = source.get("urls", [])
            if isinstance(urls_raw, str):
                urls_raw = [urls_raw]
            urls = [str(url).strip() for url in urls_raw if str(url).strip()]
            if not urls:
                continue
            session.add(
                DiscoverySourceRecord(
                    name=str(source.get("name", f"source-{idx+1}")).strip() or f"source-{idx+1}",
                    kind=str(source.get("kind", "http")).strip().lower() or "http",
                    urls_json=urls,
                    enabled=1,
                    position=idx,
                    created_at=now,
                    updated_at=now,
                )
            )


async def allocate_unique_request_key(session: AsyncSession, encode_fn) -> str:
    """Allocate unique request key while skipping already persisted crawl results."""
    state = await session.get(KeyStreamStateRecord, 1, with_for_update=True)
    if state is None:
        state = KeyStreamStateRecord(id=1, start=0, step=1, emitted=0, updated_at=utcnow())
        session.add(state)
        await session.flush()

    attempts = 0
    while attempts < 100:
        value = (state.start + (state.step * state.emitted)) % MODULUS
        key = encode_fn(value)
        exists = await session.scalar(
            select(CrawlResultRecord.id).where(CrawlResultRecord.request_key == key).limit(1)
        )
        state.emitted += 1
        state.updated_at = utcnow()
        if exists is None:
            return key
        attempts += 1
    raise RuntimeError("unable to allocate unique key after 100 attempts")
