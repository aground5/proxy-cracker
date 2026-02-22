"""Pydantic schemas for server API."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

from .models import JobStatus, ProxyState, TaskStatus, TaskType


class ImportProxiesRequest(BaseModel):
    proxy_text: str
    default_rps: float = Field(default=1.0, gt=0)


class DiscoverProxiesRequest(BaseModel):
    default_rps: float = Field(default=1.0, gt=0)
    timeout_sec: float = Field(default=20.0, gt=0)
    geonode_pages: int = Field(default=3, ge=0)
    max_proxies: int = Field(default=300, gt=0, le=5000)
    shuffle: bool = True


class DiscoverySourceItem(BaseModel):
    id: int
    name: str = Field(min_length=1, max_length=128)
    kind: Literal["mixed", "http", "https", "socks4", "socks5"]
    urls: list[str] = Field(min_length=1)
    enabled: bool = True
    position: int = Field(default=0, ge=0)


class DiscoverySourceUpsert(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    kind: Literal["mixed", "http", "https", "socks4", "socks5"]
    urls: list[str] = Field(min_length=1)
    enabled: bool = True


class ReplaceDiscoverySourcesRequest(BaseModel):
    sources: list[DiscoverySourceUpsert] = Field(default_factory=list)


class CreateJobRequest(BaseModel):
    base_url: str
    target_count: int = Field(gt=0)
    profile: Literal["gofile", "generic"] = "gofile"


class RegisterBotRequest(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    version: str = "unknown"
    metadata: dict[str, Any] = Field(default_factory=dict)


class RegisterBotResponse(BaseModel):
    bot_id: str


class HeartbeatRequest(BaseModel):
    metadata: dict[str, Any] = Field(default_factory=dict)


class PollTaskRequest(BaseModel):
    max_tasks: int = Field(default=1, ge=1, le=100)


class TaskEnvelope(BaseModel):
    id: str
    type: TaskType
    proxy_id: int
    proxy_url: str
    payload: dict[str, Any]
    request_key: str | None = None
    request_url: str | None = None
    job_id: str | None = None
    session_token: str | None = None
    session_wt: str | None = None


class PollTaskResponse(BaseModel):
    tasks: list[TaskEnvelope]


class TaskResultRequest(BaseModel):
    success: bool
    http_status: int | None = None
    api_status: str | None = None
    error: str | None = None
    latency_ms: int | None = None
    response_body: str | None = None
    rate_limited: bool = False
    session_token: str | None = None
    session_wt: str | None = None
    session_account_id: str | None = None
    session_root_folder: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


class TaskResultBatchItem(BaseModel):
    task_id: str
    result: TaskResultRequest


class TaskResultBatchRequest(BaseModel):
    items: list[TaskResultBatchItem] = Field(min_length=1, max_length=200)


class TelemetryRequest(BaseModel):
    event_type: str
    payload: dict[str, Any] = Field(default_factory=dict)
    task_id: str | None = None


class ProxySummary(BaseModel):
    id: int
    proxy_url: str
    state: ProxyState
    max_rps: float
    consecutive_failures: int
    total_successes: int
    total_failures: int
    cooldown_until: datetime | None = None
    next_allowed_at: datetime | None = None
    next_healthcheck_at: datetime | None = None


class JobSummary(BaseModel):
    id: str
    base_url: str
    profile: str
    target_count: int
    created_count: int
    success_count: int
    failed_count: int
    status: JobStatus
    created_at: datetime
    updated_at: datetime


class DashboardResponse(BaseModel):
    server_time: datetime
    proxy_state_counts: dict[str, int]
    task_status_counts: dict[str, int]
    bot_status_counts: dict[str, int]
    jobs: list[JobSummary]
    proxies: list[ProxySummary]
    recent_events: list[dict[str, Any]]


class GenericResponse(BaseModel):
    ok: bool = True
    message: str | None = None
    data: dict[str, Any] = Field(default_factory=dict)
