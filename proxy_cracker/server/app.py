"""FastAPI application factory for the async control plane."""

from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI

from .api import router
from .cache import DashboardSnapshotCache, TelemetryEventCache
from .config import ServerSettings, load_settings
from .database import AsyncDatabase, DatabaseConfig
from .scheduler import OrchestratorScheduler, SchedulerContext
from .telemetry import TelemetryHub


def _static_index_path() -> Path:
    return Path(__file__).resolve().parent / "static" / "index.html"


def create_app(settings: ServerSettings | None = None) -> FastAPI:
    settings = settings or load_settings()
    db = AsyncDatabase(DatabaseConfig(url=settings.database_url))
    hub = TelemetryHub()
    dashboard_cache = DashboardSnapshotCache(ttl_sec=settings.dashboard_cache_ttl_sec)
    event_cache = TelemetryEventCache(
        session_factory=db.session_factory,
        hub=hub,
        flush_interval_sec=settings.telemetry_flush_interval_sec,
        flush_batch_size=settings.telemetry_flush_batch_size,
        queue_max_size=settings.telemetry_queue_max_size,
        recent_events_max=settings.telemetry_recent_events_max,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await db.init_models()
        await event_cache.start()
        scheduler = OrchestratorScheduler(
            SchedulerContext(
                session_factory=db.session_factory,
                settings=settings,
                event_sink=lambda e: event_cache.publish_external(e, persist=False),
            )
        )
        await scheduler.start()
        app.state.db = db
        app.state.settings = settings
        app.state.telemetry_hub = hub
        app.state.event_cache = event_cache
        app.state.dashboard_cache = dashboard_cache
        app.state.scheduler = scheduler
        app.state.static_index_path = _static_index_path()
        try:
            yield
        finally:
            await scheduler.stop()
            await event_cache.stop()
            await db.dispose()

    app = FastAPI(
        title="Proxy Cracker Control Plane",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.include_router(router)
    return app
