"""Async server ORM models."""

from __future__ import annotations

import enum
import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import JSON, DateTime, Float, ForeignKey, Integer, String, Text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


class ProxyState(str, enum.Enum):
    NEW = "NEW"
    CHECKING = "CHECKING"
    ACTIVE = "ACTIVE"
    ISOLATED = "ISOLATED"
    DISABLED = "DISABLED"


class JobStatus(str, enum.Enum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    DONE = "DONE"
    FAILED = "FAILED"


class TaskType(str, enum.Enum):
    HEALTHCHECK = "HEALTHCHECK"
    SESSION_BOOTSTRAP = "SESSION_BOOTSTRAP"
    CRAWL = "CRAWL"


class TaskStatus(str, enum.Enum):
    QUEUED = "QUEUED"
    ASSIGNED = "ASSIGNED"
    DONE = "DONE"
    FAILED = "FAILED"


class BotStatus(str, enum.Enum):
    ONLINE = "ONLINE"
    OFFLINE = "OFFLINE"


class ProxyRecord(Base):
    __tablename__ = "proxy_records"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    proxy_url: Mapped[str] = mapped_column(String(255), unique=True, nullable=False)
    scheme: Mapped[str] = mapped_column(String(16), nullable=False)
    host: Mapped[str] = mapped_column(String(255), nullable=False)
    port: Mapped[int] = mapped_column(Integer, nullable=False)
    username: Mapped[str | None] = mapped_column(String(128))
    password: Mapped[str | None] = mapped_column(String(128))
    max_rps: Mapped[float] = mapped_column(Float, default=1.0, nullable=False)

    state: Mapped[ProxyState] = mapped_column(String(16), default=ProxyState.NEW, nullable=False)
    consecutive_failures: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    total_successes: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    total_failures: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    cooldown_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_allowed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_healthcheck_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_success_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_failure_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(Text)

    session_token: Mapped[str | None] = mapped_column(String(128))
    session_wt: Mapped[str | None] = mapped_column(String(128))
    session_account_id: Mapped[str | None] = mapped_column(String(128))
    session_root_folder: Mapped[str | None] = mapped_column(String(128))
    session_updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)

    tasks: Mapped[list["TaskRecord"]] = relationship(back_populates="proxy")
    crawl_results: Mapped[list["CrawlResultRecord"]] = relationship(back_populates="proxy")
    outcomes: Mapped[list["ProxyOutcomeRecord"]] = relationship(back_populates="proxy")


class CrawlJobRecord(Base):
    __tablename__ = "crawl_jobs"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    base_url: Mapped[str] = mapped_column(String(500), nullable=False)
    profile: Mapped[str] = mapped_column(String(32), default="gofile", nullable=False)
    target_count: Mapped[int] = mapped_column(Integer, nullable=False)
    created_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    success_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    failed_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    status: Mapped[JobStatus] = mapped_column(String(16), default=JobStatus.QUEUED, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)

    tasks: Mapped[list["TaskRecord"]] = relationship(back_populates="job")
    results: Mapped[list["CrawlResultRecord"]] = relationship(back_populates="job")


class TaskRecord(Base):
    __tablename__ = "task_queue"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    task_type: Mapped[TaskType] = mapped_column(String(32), nullable=False)
    status: Mapped[TaskStatus] = mapped_column(String(16), default=TaskStatus.QUEUED, nullable=False)

    proxy_id: Mapped[int] = mapped_column(ForeignKey("proxy_records.id"), nullable=False)
    job_id: Mapped[str | None] = mapped_column(ForeignKey("crawl_jobs.id"))
    request_key: Mapped[str | None] = mapped_column(String(16))
    request_url: Mapped[str | None] = mapped_column(String(700))

    payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict, nullable=False)
    result: Mapped[dict[str, Any] | None] = mapped_column(JSON)
    attempts: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    assigned_bot_id: Mapped[str | None] = mapped_column(ForeignKey("bot_nodes.id"))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)

    proxy: Mapped[ProxyRecord] = relationship(back_populates="tasks")
    job: Mapped[CrawlJobRecord | None] = relationship(back_populates="tasks")
    assigned_bot: Mapped["BotNodeRecord | None"] = relationship(back_populates="assigned_tasks")


class CrawlResultRecord(Base):
    __tablename__ = "crawl_results"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    job_id: Mapped[str] = mapped_column(ForeignKey("crawl_jobs.id"), nullable=False)
    proxy_id: Mapped[int] = mapped_column(ForeignKey("proxy_records.id"), nullable=False)
    request_key: Mapped[str] = mapped_column(String(16), unique=True, nullable=False)
    request_url: Mapped[str] = mapped_column(String(700), nullable=False)
    http_status: Mapped[int | None] = mapped_column(Integer)
    api_status: Mapped[str | None] = mapped_column(String(64))
    success: Mapped[bool] = mapped_column(Integer, nullable=False)
    error: Mapped[str | None] = mapped_column(Text)
    response_body: Mapped[str | None] = mapped_column(Text)
    latency_ms: Mapped[int | None] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)

    job: Mapped[CrawlJobRecord] = relationship(back_populates="results")
    proxy: Mapped[ProxyRecord] = relationship(back_populates="crawl_results")


class ProxyOutcomeRecord(Base):
    __tablename__ = "proxy_outcomes"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    proxy_id: Mapped[int] = mapped_column(ForeignKey("proxy_records.id"), nullable=False)
    ok: Mapped[bool] = mapped_column(Integer, nullable=False)
    kind: Mapped[str] = mapped_column(String(64), nullable=False)
    error: Mapped[str | None] = mapped_column(Text)
    latency_ms: Mapped[int | None] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)

    proxy: Mapped[ProxyRecord] = relationship(back_populates="outcomes")


class DiscoverySourceRecord(Base):
    __tablename__ = "discovery_sources"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    urls_json: Mapped[list[str]] = mapped_column(JSON, default=list, nullable=False)
    enabled: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    position: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)


class BotNodeRecord(Base):
    __tablename__ = "bot_nodes"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    name: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    version: Mapped[str] = mapped_column(String(64), default="unknown", nullable=False)
    status: Mapped[BotStatus] = mapped_column(String(16), default=BotStatus.ONLINE, nullable=False)
    last_heartbeat_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    current_task_id: Mapped[str | None] = mapped_column(String(36))
    metadata_json: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)

    assigned_tasks: Mapped[list[TaskRecord]] = relationship(back_populates="assigned_bot")
    telemetry_events: Mapped[list["TelemetryEventRecord"]] = relationship(back_populates="bot")


class TelemetryEventRecord(Base):
    __tablename__ = "telemetry_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    bot_id: Mapped[str | None] = mapped_column(ForeignKey("bot_nodes.id"))
    task_id: Mapped[str | None] = mapped_column(String(36))
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)

    bot: Mapped[BotNodeRecord | None] = relationship(back_populates="telemetry_events")


class KeyStreamStateRecord(Base):
    __tablename__ = "key_stream_state"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    start: Mapped[int] = mapped_column(Integer, nullable=False)
    step: Mapped[int] = mapped_column(Integer, nullable=False)
    emitted: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, nullable=False)
