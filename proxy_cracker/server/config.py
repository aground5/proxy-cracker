"""Server configuration."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class ServerSettings:
    database_url: str = "sqlite+aiosqlite:///./proxy_cracker_server.db"
    host: str = "0.0.0.0"
    port: int = 8080
    scheduler_interval_sec: float = 1.0
    task_lease_sec: int = 45
    healthcheck_url: str = "https://gofile.io"
    healthcheck_timeout_sec: float = 4.0
    session_timeout_sec: float = 8.0
    request_timeout_sec: float = 10.0
    active_healthcheck_interval_sec: float = 60.0
    checking_healthcheck_interval_sec: float = 20.0
    isolate_after_consecutive_failures: int = 6
    failure_rate_window: int = 30
    failure_rate_threshold: float = 0.70
    failure_rate_min_samples: int = 10
    base_cooldown_sec: float = 1.0
    max_cooldown_sec: float = 120.0
    gofile_rate_limit_cooldown_sec: float = 45.0
    dashboard_events_limit: int = 100
    offline_bot_timeout_sec: int = 30
    crawl_enqueue_batch_size: int = 100
    dashboard_cache_ttl_sec: float = 1.0
    telemetry_flush_interval_sec: float = 0.5
    telemetry_flush_batch_size: int = 200
    telemetry_queue_max_size: int = 10000
    telemetry_recent_events_max: int = 1000


def load_settings() -> ServerSettings:
    return ServerSettings(
        database_url=os.getenv("PROXY_CRACKER_DATABASE_URL", "sqlite+aiosqlite:///./proxy_cracker_server.db"),
        host=os.getenv("PROXY_CRACKER_HOST", "0.0.0.0"),
        port=int(os.getenv("PROXY_CRACKER_PORT", "8080")),
        scheduler_interval_sec=float(os.getenv("PROXY_CRACKER_SCHEDULER_INTERVAL", "1.0")),
        task_lease_sec=int(os.getenv("PROXY_CRACKER_TASK_LEASE_SEC", "45")),
        healthcheck_url=os.getenv("PROXY_CRACKER_HEALTHCHECK_URL", "https://gofile.io"),
        healthcheck_timeout_sec=float(os.getenv("PROXY_CRACKER_HEALTHCHECK_TIMEOUT", "4.0")),
        session_timeout_sec=float(os.getenv("PROXY_CRACKER_SESSION_TIMEOUT", "8.0")),
        request_timeout_sec=float(os.getenv("PROXY_CRACKER_REQUEST_TIMEOUT", "10.0")),
        active_healthcheck_interval_sec=float(
            os.getenv("PROXY_CRACKER_ACTIVE_HEALTHCHECK_INTERVAL", "60.0")
        ),
        checking_healthcheck_interval_sec=float(
            os.getenv("PROXY_CRACKER_CHECKING_HEALTHCHECK_INTERVAL", "20.0")
        ),
        isolate_after_consecutive_failures=int(
            os.getenv("PROXY_CRACKER_ISOLATE_AFTER_CONSECUTIVE_FAILURES", "6")
        ),
        failure_rate_window=int(os.getenv("PROXY_CRACKER_FAILURE_RATE_WINDOW", "30")),
        failure_rate_threshold=float(os.getenv("PROXY_CRACKER_FAILURE_RATE_THRESHOLD", "0.70")),
        failure_rate_min_samples=int(os.getenv("PROXY_CRACKER_FAILURE_RATE_MIN_SAMPLES", "10")),
        base_cooldown_sec=float(os.getenv("PROXY_CRACKER_BASE_COOLDOWN_SEC", "1.0")),
        max_cooldown_sec=float(os.getenv("PROXY_CRACKER_MAX_COOLDOWN_SEC", "120.0")),
        gofile_rate_limit_cooldown_sec=float(
            os.getenv("PROXY_CRACKER_GOFILE_RATE_LIMIT_COOLDOWN_SEC", "45.0")
        ),
        dashboard_events_limit=int(os.getenv("PROXY_CRACKER_DASHBOARD_EVENTS_LIMIT", "100")),
        offline_bot_timeout_sec=int(os.getenv("PROXY_CRACKER_OFFLINE_BOT_TIMEOUT_SEC", "30")),
        crawl_enqueue_batch_size=int(os.getenv("PROXY_CRACKER_CRAWL_ENQUEUE_BATCH_SIZE", "100")),
        dashboard_cache_ttl_sec=float(os.getenv("PROXY_CRACKER_DASHBOARD_CACHE_TTL_SEC", "1.0")),
        telemetry_flush_interval_sec=float(os.getenv("PROXY_CRACKER_TELEMETRY_FLUSH_INTERVAL_SEC", "0.5")),
        telemetry_flush_batch_size=int(os.getenv("PROXY_CRACKER_TELEMETRY_FLUSH_BATCH_SIZE", "200")),
        telemetry_queue_max_size=int(os.getenv("PROXY_CRACKER_TELEMETRY_QUEUE_MAX_SIZE", "10000")),
        telemetry_recent_events_max=int(os.getenv("PROXY_CRACKER_TELEMETRY_RECENT_EVENTS_MAX", "1000")),
    )
