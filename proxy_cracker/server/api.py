"""FastAPI routes for orchestration server."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from sqlalchemy import delete, exists, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ..discovery import DiscoveryOptions, discover_proxies
from ..gofile_profile import parse_content_api_status
from ..proxy_parser import parse_proxy_text
from .cache import DashboardSnapshotCache, TelemetryEventCache
from .config import ServerSettings
from .models import (
    BotNodeRecord,
    BotStatus,
    CrawlJobRecord,
    CrawlResultRecord,
    DiscoverySourceRecord,
    JobStatus,
    ProxyOutcomeRecord,
    ProxyRecord,
    ProxyState,
    TaskRecord,
    TaskStatus,
    TaskType,
)
from .schemas import (
    CreateJobRequest,
    DashboardResponse,
    DiscoverProxiesRequest,
    DiscoverySourceItem,
    GenericResponse,
    HeartbeatRequest,
    ImportProxiesRequest,
    JobSummary,
    PollTaskRequest,
    PollTaskResponse,
    ReplaceDiscoverySourcesRequest,
    ProxySummary,
    RegisterBotRequest,
    RegisterBotResponse,
    TaskEnvelope,
    TaskResultBatchRequest,
    TaskResultRequest,
    TelemetryRequest,
)
from .scheduler import compute_cooldown, should_isolate
from .telemetry import TelemetryHub

router = APIRouter()


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _normalize_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def get_settings(request: Request) -> ServerSettings:
    return request.app.state.settings


def get_hub(request: Request) -> TelemetryHub:
    return request.app.state.telemetry_hub


def get_event_cache(request: Request) -> TelemetryEventCache:
    return request.app.state.event_cache


def get_dashboard_cache(request: Request) -> DashboardSnapshotCache:
    return request.app.state.dashboard_cache


async def get_session(request: Request):
    async with request.app.state.db.session_factory() as session:
        session.info["event_cache"] = request.app.state.event_cache
        yield session


async def emit_event(
    session: AsyncSession,
    hub: TelemetryHub,
    *,
    event_type: str,
    payload: dict[str, Any],
    bot_id: str | None = None,
    task_id: str | None = None,
) -> None:
    cache = session.info.get("event_cache")
    if isinstance(cache, TelemetryEventCache):
        await cache.publish(
            event_type=event_type,
            payload=payload,
            bot_id=bot_id,
            task_id=task_id,
            persist=True,
        )
        return

    from .models import TelemetryEventRecord

    rec = TelemetryEventRecord(
        event_type=event_type,
        bot_id=bot_id,
        task_id=task_id,
        payload=payload,
        created_at=utcnow(),
    )
    session.add(rec)
    await session.flush()
    await hub.publish(
        {
            "id": rec.id,
            "type": event_type,
            "bot_id": bot_id,
            "task_id": task_id,
            "payload": payload,
            "created_at": rec.created_at.isoformat(),
        }
    )


def _to_proxy_summary(proxy: ProxyRecord) -> ProxySummary:
    return ProxySummary(
        id=proxy.id,
        proxy_url=proxy.proxy_url,
        state=ProxyState(proxy.state),
        max_rps=proxy.max_rps,
        consecutive_failures=proxy.consecutive_failures,
        total_successes=proxy.total_successes,
        total_failures=proxy.total_failures,
        cooldown_until=proxy.cooldown_until,
        next_allowed_at=proxy.next_allowed_at,
        next_healthcheck_at=proxy.next_healthcheck_at,
    )


def _to_job_summary(job: CrawlJobRecord) -> JobSummary:
    return JobSummary(
        id=job.id,
        base_url=job.base_url,
        profile=job.profile,
        target_count=job.target_count,
        created_count=job.created_count,
        success_count=job.success_count,
        failed_count=job.failed_count,
        status=JobStatus(job.status),
        created_at=job.created_at,
        updated_at=job.updated_at,
    )


def _to_discovery_source_item(source: DiscoverySourceRecord) -> DiscoverySourceItem:
    urls_raw = source.urls_json or []
    if isinstance(urls_raw, str):
        urls_raw = [urls_raw]
    urls = [str(url).strip() for url in urls_raw if str(url).strip()]
    return DiscoverySourceItem(
        id=source.id,
        name=source.name,
        kind=source.kind,
        urls=urls,
        enabled=bool(source.enabled),
        position=source.position,
    )


def _clear_proxy_session(proxy: ProxyRecord, now: datetime) -> None:
    proxy.session_token = None
    proxy.session_wt = None
    proxy.session_account_id = None
    proxy.session_root_folder = None
    proxy.session_updated_at = now
    proxy.updated_at = now


def _should_reset_proxy_session(
    *,
    http_status: int | None,
    api_status: str | None,
    error: str | None,
) -> bool:
    if http_status in {401, 403}:
        return True
    status_text = (api_status or "").lower()
    error_text = (error or "").lower()
    for marker in ("token", "auth", "authorization", "unauthorized", "forbidden"):
        if marker in status_text or marker in error_text:
            return True
    return False


async def _proxy_recent_failure_stats(
    session: AsyncSession,
    proxy_id: int,
    window: int,
) -> tuple[int, int]:
    rows = (
        await session.execute(
            select(ProxyOutcomeRecord.ok)
            .where(ProxyOutcomeRecord.proxy_id == proxy_id)
            .order_by(ProxyOutcomeRecord.id.desc())
            .limit(window)
        )
    ).all()
    total = len(rows)
    failures = sum(1 for (ok,) in rows if not bool(ok))
    return failures, total


async def _record_proxy_success(
    session: AsyncSession,
    *,
    proxy: ProxyRecord,
    kind: str,
    latency_ms: int | None,
    settings: ServerSettings,
) -> None:
    now = utcnow()
    proxy.state = ProxyState.ACTIVE
    proxy.consecutive_failures = 0
    proxy.total_successes += 1
    proxy.cooldown_until = None
    proxy.last_error = None
    proxy.last_checked_at = now
    proxy.last_success_at = now
    proxy.next_healthcheck_at = now + timedelta(seconds=settings.active_healthcheck_interval_sec)
    proxy.updated_at = now
    session.add(
        ProxyOutcomeRecord(
            proxy_id=proxy.id,
            ok=True,
            kind=kind,
            error=None,
            latency_ms=latency_ms,
            created_at=now,
        )
    )


async def _record_proxy_failure(
    session: AsyncSession,
    *,
    proxy: ProxyRecord,
    kind: str,
    error: str | None,
    latency_ms: int | None,
    settings: ServerSettings,
    prefer_checking_state: bool,
) -> None:
    now = utcnow()
    proxy.total_failures += 1
    proxy.consecutive_failures += 1
    recent_failures, recent_total = await _proxy_recent_failure_stats(
        session,
        proxy.id,
        settings.failure_rate_window,
    )
    # include current result in rate decision
    recent_failures += 1
    recent_total += 1
    isolate = should_isolate(
        consecutive_failures=proxy.consecutive_failures,
        recent_failures=recent_failures,
        recent_total=recent_total,
        isolate_after_consecutive_failures=settings.isolate_after_consecutive_failures,
        failure_rate_threshold=settings.failure_rate_threshold,
        failure_rate_min_samples=settings.failure_rate_min_samples,
    )
    if isolate:
        proxy.state = ProxyState.ISOLATED
    elif prefer_checking_state:
        proxy.state = ProxyState.CHECKING
    else:
        proxy.state = ProxyState.ACTIVE

    cooldown = compute_cooldown(
        base_cooldown_sec=settings.base_cooldown_sec,
        max_cooldown_sec=settings.max_cooldown_sec,
        consecutive_failures=proxy.consecutive_failures,
    )
    proxy.cooldown_until = now + timedelta(seconds=cooldown)
    proxy.next_healthcheck_at = now + timedelta(seconds=settings.checking_healthcheck_interval_sec)
    proxy.last_checked_at = now
    proxy.last_failure_at = now
    proxy.last_error = error
    proxy.updated_at = now

    session.add(
        ProxyOutcomeRecord(
            proxy_id=proxy.id,
            ok=False,
            kind=kind,
            error=error,
            latency_ms=latency_ms,
            created_at=now,
        )
    )


@router.get("/", response_class=HTMLResponse)
async def dashboard_html(request: Request) -> HTMLResponse:
    html_path = request.app.state.static_index_path
    return HTMLResponse(html_path.read_text(encoding="utf-8"))


@router.post("/api/proxies/import", response_model=GenericResponse)
async def import_proxies(
    body: ImportProxiesRequest,
    session: AsyncSession = Depends(get_session),
    hub: TelemetryHub = Depends(get_hub),
) -> GenericResponse:
    parsed = parse_proxy_text(body.proxy_text, default_rps=body.default_rps)
    now = utcnow()
    created = 0
    updated = 0
    for item in parsed:
        row = await session.scalar(select(ProxyRecord).where(ProxyRecord.proxy_url == item.proxy_url))
        if row is None:
            row = ProxyRecord(
                proxy_url=item.proxy_url,
                scheme=item.scheme,
                host=item.host,
                port=item.port,
                username=item.username,
                password=item.password,
                max_rps=item.max_rps,
                state=ProxyState.CHECKING,
                next_healthcheck_at=now,
                created_at=now,
                updated_at=now,
            )
            session.add(row)
            created += 1
        else:
            row.scheme = item.scheme
            row.host = item.host
            row.port = item.port
            row.username = item.username
            row.password = item.password
            row.max_rps = item.max_rps
            row.state = ProxyState.CHECKING
            row.next_healthcheck_at = now
            row.updated_at = now
            updated += 1
    await emit_event(
        session,
        hub,
        event_type="proxies_imported",
        payload={"created": created, "updated": updated, "total_input": len(parsed)},
    )
    await session.commit()
    return GenericResponse(data={"created": created, "updated": updated, "total": len(parsed)})


@router.post("/api/proxies/discover", response_model=GenericResponse)
async def discover_and_import(
    body: DiscoverProxiesRequest,
    session: AsyncSession = Depends(get_session),
    hub: TelemetryHub = Depends(get_hub),
) -> GenericResponse:
    source_rows = (
        await session.scalars(
            select(DiscoverySourceRecord)
            .where(DiscoverySourceRecord.enabled == 1)
            .order_by(DiscoverySourceRecord.position.asc(), DiscoverySourceRecord.id.asc())
        )
    ).all()
    configured_sources = [
        {
            "name": row.name,
            "kind": row.kind,
            "urls": list(row.urls_json or []),
        }
        for row in source_rows
    ]
    options = DiscoveryOptions(
        timeout_sec=body.timeout_sec,
        geonode_pages=body.geonode_pages,
        max_proxies=body.max_proxies,
        shuffle=body.shuffle,
        github_sources=configured_sources if configured_sources else None,
    )
    discovery_result = await asyncio.to_thread(discover_proxies, options)
    proxy_text = "\n".join(f"{p} rps={body.default_rps}" for p in discovery_result.proxies)
    parsed = parse_proxy_text(proxy_text, default_rps=body.default_rps) if proxy_text else []
    now = utcnow()
    created = 0
    updated = 0
    for item in parsed:
        row = await session.scalar(select(ProxyRecord).where(ProxyRecord.proxy_url == item.proxy_url))
        if row is None:
            session.add(
                ProxyRecord(
                    proxy_url=item.proxy_url,
                    scheme=item.scheme,
                    host=item.host,
                    port=item.port,
                    username=item.username,
                    password=item.password,
                    max_rps=item.max_rps,
                    state=ProxyState.CHECKING,
                    next_healthcheck_at=now,
                    created_at=now,
                    updated_at=now,
                )
            )
            created += 1
        else:
            row.max_rps = item.max_rps
            row.state = ProxyState.CHECKING
            row.next_healthcheck_at = now
            row.updated_at = now
            updated += 1

    await emit_event(
        session,
        hub,
        event_type="proxies_discovered",
        payload={
            "discovered": len(discovery_result.proxies),
            "created": created,
            "updated": updated,
            "source_added": discovery_result.source_added,
            "source_errors": discovery_result.source_errors,
        },
    )
    await session.commit()
    return GenericResponse(
        data={
            "discovered": len(discovery_result.proxies),
            "created": created,
            "updated": updated,
            "source_added": discovery_result.source_added,
            "source_errors": discovery_result.source_errors,
        }
    )


@router.get("/api/discovery/sources", response_model=list[DiscoverySourceItem])
async def list_discovery_sources(session: AsyncSession = Depends(get_session)) -> list[DiscoverySourceItem]:
    rows = (
        await session.scalars(
            select(DiscoverySourceRecord).order_by(DiscoverySourceRecord.position.asc(), DiscoverySourceRecord.id.asc())
        )
    ).all()
    return [_to_discovery_source_item(row) for row in rows]


@router.put("/api/discovery/sources", response_model=GenericResponse)
async def replace_discovery_sources(
    body: ReplaceDiscoverySourcesRequest,
    session: AsyncSession = Depends(get_session),
    hub: TelemetryHub = Depends(get_hub),
) -> GenericResponse:
    now = utcnow()
    cleaned_sources: list[dict[str, Any]] = []
    seen_names: set[str] = set()
    for idx, source in enumerate(body.sources):
        name = source.name.strip()
        name_key = name.lower()
        if name_key in seen_names:
            raise HTTPException(status_code=400, detail=f"duplicate source name: {name}")
        seen_names.add(name_key)
        urls = [url.strip() for url in source.urls if url.strip()]
        if not urls:
            raise HTTPException(status_code=400, detail=f"source '{name}' has no valid urls")
        cleaned_sources.append(
            {
                "name": name,
                "kind": source.kind,
                "urls": urls,
                "enabled": 1 if source.enabled else 0,
                "position": idx,
            }
        )

    await session.execute(delete(DiscoverySourceRecord))
    for source in cleaned_sources:
        session.add(
            DiscoverySourceRecord(
                name=source["name"],
                kind=source["kind"],
                urls_json=source["urls"],
                enabled=source["enabled"],
                position=source["position"],
                created_at=now,
                updated_at=now,
            )
        )

    await emit_event(
        session,
        hub,
        event_type="discovery_sources_updated",
        payload={"count": len(cleaned_sources)},
    )
    await session.commit()
    return GenericResponse(data={"count": len(cleaned_sources)})


@router.get("/api/proxies", response_model=list[ProxySummary])
async def list_proxies(session: AsyncSession = Depends(get_session)) -> list[ProxySummary]:
    proxies = (await session.scalars(select(ProxyRecord).order_by(ProxyRecord.id.asc()))).all()
    return [_to_proxy_summary(p) for p in proxies]


@router.post("/api/jobs", response_model=JobSummary)
async def create_job(
    body: CreateJobRequest,
    session: AsyncSession = Depends(get_session),
    hub: TelemetryHub = Depends(get_hub),
) -> JobSummary:
    now = utcnow()
    job = CrawlJobRecord(
        base_url=body.base_url,
        profile=body.profile,
        target_count=body.target_count,
        status=JobStatus.QUEUED,
        created_at=now,
        updated_at=now,
    )
    session.add(job)
    await session.flush()
    await emit_event(
        session,
        hub,
        event_type="job_created",
        payload={"job_id": job.id, "target_count": job.target_count, "profile": job.profile},
    )
    await session.commit()
    return _to_job_summary(job)


@router.get("/api/jobs", response_model=list[JobSummary])
async def list_jobs(session: AsyncSession = Depends(get_session)) -> list[JobSummary]:
    jobs = (await session.scalars(select(CrawlJobRecord).order_by(CrawlJobRecord.created_at.desc()))).all()
    return [_to_job_summary(j) for j in jobs]


@router.get("/api/jobs/{job_id}", response_model=JobSummary)
async def get_job(job_id: str, session: AsyncSession = Depends(get_session)) -> JobSummary:
    job = await session.get(CrawlJobRecord, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return _to_job_summary(job)


@router.get("/api/dashboard", response_model=DashboardResponse)
async def dashboard(
    request: Request,
    session: AsyncSession = Depends(get_session),
    event_cache: TelemetryEventCache = Depends(get_event_cache),
    dashboard_cache: DashboardSnapshotCache = Depends(get_dashboard_cache),
) -> DashboardResponse:
    cached_snapshot = await dashboard_cache.get()
    if cached_snapshot is not None:
        return DashboardResponse(**cached_snapshot)

    settings = request.app.state.settings
    proxy_rows = (
        await session.execute(select(ProxyRecord.state, func.count(ProxyRecord.id)).group_by(ProxyRecord.state))
    ).all()
    task_rows = (
        await session.execute(select(TaskRecord.status, func.count(TaskRecord.id)).group_by(TaskRecord.status))
    ).all()
    bot_rows = (
        await session.execute(select(BotNodeRecord.status, func.count(BotNodeRecord.id)).group_by(BotNodeRecord.status))
    ).all()

    proxy_counts = {str(state): int(count) for state, count in proxy_rows}
    task_counts = {str(state): int(count) for state, count in task_rows}
    bot_counts = {str(state): int(count) for state, count in bot_rows}

    jobs = (
        await session.scalars(select(CrawlJobRecord).order_by(CrawlJobRecord.created_at.desc()).limit(20))
    ).all()
    proxies = (
        await session.scalars(select(ProxyRecord).order_by(ProxyRecord.updated_at.desc()).limit(200))
    ).all()
    recent_events = await event_cache.get_recent_events(limit=settings.dashboard_events_limit)
    if not recent_events:
        from .models import TelemetryEventRecord

        rows = (
            await session.scalars(
                select(TelemetryEventRecord)
                .order_by(TelemetryEventRecord.created_at.desc())
                .limit(settings.dashboard_events_limit)
            )
        ).all()
        recent_events = [
            {
                "id": row.id,
                "event_type": row.event_type,
                "bot_id": row.bot_id,
                "task_id": row.task_id,
                "payload": row.payload,
                "created_at": row.created_at.isoformat(),
            }
            for row in rows
        ]

    snapshot = {
        "server_time": utcnow(),
        "proxy_state_counts": proxy_counts,
        "task_status_counts": task_counts,
        "bot_status_counts": bot_counts,
        "jobs": [_to_job_summary(j) for j in jobs],
        "proxies": [_to_proxy_summary(p) for p in proxies],
        "recent_events": recent_events,
    }
    await dashboard_cache.set(snapshot)
    return DashboardResponse(**snapshot)


@router.post("/api/bots/register", response_model=RegisterBotResponse)
async def register_bot(
    body: RegisterBotRequest,
    session: AsyncSession = Depends(get_session),
    hub: TelemetryHub = Depends(get_hub),
) -> RegisterBotResponse:
    now = utcnow()
    bot = await session.scalar(select(BotNodeRecord).where(BotNodeRecord.name == body.name))
    if bot is None:
        bot = BotNodeRecord(
            name=body.name,
            version=body.version,
            status=BotStatus.ONLINE,
            metadata_json=body.metadata,
            last_heartbeat_at=now,
            created_at=now,
            updated_at=now,
        )
        session.add(bot)
        await session.flush()
    else:
        bot.version = body.version
        bot.status = BotStatus.ONLINE
        bot.metadata_json = body.metadata
        bot.last_heartbeat_at = now
        bot.updated_at = now
    await emit_event(
        session,
        hub,
        event_type="bot_registered",
        bot_id=bot.id,
        payload={"name": bot.name, "version": bot.version},
    )
    await session.commit()
    return RegisterBotResponse(bot_id=bot.id)


@router.post("/api/bots/{bot_id}/heartbeat", response_model=GenericResponse)
async def bot_heartbeat(
    bot_id: str,
    body: HeartbeatRequest,
    session: AsyncSession = Depends(get_session),
    hub: TelemetryHub = Depends(get_hub),
) -> GenericResponse:
    bot = await session.get(BotNodeRecord, bot_id)
    if bot is None:
        raise HTTPException(status_code=404, detail="bot not found")
    now = utcnow()
    bot.status = BotStatus.ONLINE
    bot.last_heartbeat_at = now
    bot.metadata_json = body.metadata
    bot.updated_at = now
    await emit_event(session, hub, event_type="bot_heartbeat", bot_id=bot.id, payload={"metadata": body.metadata})
    await session.commit()
    return GenericResponse(data={"bot_id": bot.id, "status": bot.status})


@router.post("/api/bots/{bot_id}/poll-task", response_model=PollTaskResponse)
async def poll_task(
    bot_id: str,
    body: PollTaskRequest,
    request: Request,
    session: AsyncSession = Depends(get_session),
    hub: TelemetryHub = Depends(get_hub),
) -> PollTaskResponse:
    bot = await session.get(BotNodeRecord, bot_id)
    if bot is None:
        raise HTTPException(status_code=404, detail="bot not found")
    now = utcnow()
    bot.status = BotStatus.ONLINE
    bot.last_heartbeat_at = now
    bot.updated_at = now

    candidate_tasks = (
        await session.scalars(
            select(TaskRecord)
            .where(TaskRecord.status == TaskStatus.QUEUED)
            .order_by(TaskRecord.created_at.asc())
            .limit(max(body.max_tasks * 5, body.max_tasks))
            .with_for_update()
        )
    ).all()

    lease = now + timedelta(seconds=request.app.state.settings.task_lease_sec)
    envelopes: list[TaskEnvelope] = []
    for task in candidate_tasks:
        if len(envelopes) >= body.max_tasks:
            break
        if task.status != TaskStatus.QUEUED:
            continue
        proxy = await session.get(ProxyRecord, task.proxy_id)
        if proxy is None:
            continue

        claimed_task_id = await session.scalar(
            update(TaskRecord)
            .where(
                TaskRecord.id == task.id,
                TaskRecord.status == TaskStatus.QUEUED,
                ~exists(
                    select(TaskRecord.id).where(
                        TaskRecord.proxy_id == task.proxy_id,
                        TaskRecord.status == TaskStatus.ASSIGNED,
                    )
                ),
            )
            .values(
                status=TaskStatus.ASSIGNED,
                assigned_bot_id=bot.id,
                lease_expires_at=lease,
                attempts=TaskRecord.attempts + 1,
                updated_at=now,
            )
            .returning(TaskRecord.id)
        )
        if claimed_task_id is None:
            continue
        if bot.current_task_id is None:
            bot.current_task_id = task.id

        envelopes.append(
            TaskEnvelope(
                id=task.id,
                type=TaskType(task.task_type),
                proxy_id=proxy.id,
                proxy_url=proxy.proxy_url,
                payload=task.payload,
                request_key=task.request_key,
                request_url=task.request_url,
                job_id=task.job_id,
                session_token=proxy.session_token,
                session_wt=proxy.session_wt,
            )
        )
        await emit_event(
            session,
            hub,
            event_type="task_assigned",
            bot_id=bot.id,
            task_id=task.id,
            payload={"task_type": task.task_type, "proxy_id": proxy.id},
        )

    await session.commit()
    return PollTaskResponse(tasks=envelopes)


async def _apply_task_result(
    *,
    bot_id: str,
    task_id: str,
    body: TaskResultRequest,
    request: Request,
    session: AsyncSession,
    hub: TelemetryHub,
) -> TaskStatus:
    settings = request.app.state.settings
    bot = await session.get(BotNodeRecord, bot_id)
    if bot is None:
        raise HTTPException(status_code=404, detail="bot not found")
    task = await session.get(TaskRecord, task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="task not found")
    now = utcnow()
    if task.status != TaskStatus.ASSIGNED:
        raise HTTPException(status_code=409, detail=f"task is not assigned (status={task.status})")
    if task.assigned_bot_id != bot_id:
        raise HTTPException(status_code=409, detail="task is assigned to another bot")
    lease_expires_at = _normalize_utc(task.lease_expires_at)
    if lease_expires_at is not None and lease_expires_at < now:
        raise HTTPException(status_code=409, detail="task lease already expired")
    proxy = await session.get(ProxyRecord, task.proxy_id)
    if proxy is None:
        raise HTTPException(status_code=404, detail="proxy not found")

    task.status = TaskStatus.DONE if body.success else TaskStatus.FAILED
    task.result = body.model_dump()
    task.assigned_bot_id = None
    task.lease_expires_at = None
    task.updated_at = now
    with session.no_autoflush:
        bot.current_task_id = await session.scalar(
            select(TaskRecord.id).where(
                TaskRecord.assigned_bot_id == bot_id,
                TaskRecord.status == TaskStatus.ASSIGNED,
                TaskRecord.id != task_id,
            ).order_by(TaskRecord.updated_at.asc())
        )
    bot.last_heartbeat_at = now
    bot.updated_at = now

    if task.task_type == TaskType.HEALTHCHECK:
        if body.success:
            await _record_proxy_success(
                session,
                proxy=proxy,
                kind="healthcheck",
                latency_ms=body.latency_ms,
                settings=settings,
            )
        else:
            await _record_proxy_failure(
                session,
                proxy=proxy,
                kind="healthcheck",
                error=body.error,
                latency_ms=body.latency_ms,
                settings=settings,
                prefer_checking_state=True,
            )

    elif task.task_type == TaskType.SESSION_BOOTSTRAP:
        if body.success and body.session_token and body.session_wt:
            proxy.session_token = body.session_token
            proxy.session_wt = body.session_wt
            proxy.session_account_id = body.session_account_id
            proxy.session_root_folder = body.session_root_folder
            proxy.session_updated_at = now
            await _record_proxy_success(
                session,
                proxy=proxy,
                kind="session_bootstrap",
                latency_ms=body.latency_ms,
                settings=settings,
            )
        else:
            _clear_proxy_session(proxy, now)
            await _record_proxy_failure(
                session,
                proxy=proxy,
                kind="session_bootstrap",
                error=body.error or "session bootstrap failed",
                latency_ms=body.latency_ms,
                settings=settings,
                prefer_checking_state=False,
            )

    elif task.task_type == TaskType.CRAWL:
        if task.job_id is None or task.request_key is None or task.request_url is None:
            raise HTTPException(status_code=500, detail="invalid crawl task payload")
        crawl_success = body.success
        api_status = body.api_status
        if api_status is None and body.response_body:
            api_status = parse_content_api_status(body.response_body)

        result = CrawlResultRecord(
            job_id=task.job_id,
            proxy_id=proxy.id,
            request_key=task.request_key,
            request_url=task.request_url,
            http_status=body.http_status,
            api_status=api_status,
            success=1 if crawl_success else 0,
            error=body.error,
            response_body=body.response_body,
            latency_ms=body.latency_ms,
            created_at=now,
        )
        session.add(result)
        job = await session.get(CrawlJobRecord, task.job_id)
        if job is not None:
            if crawl_success:
                job.success_count += 1
            else:
                job.failed_count += 1
            if job.success_count + job.failed_count >= job.target_count:
                job.status = JobStatus.DONE
            else:
                job.status = JobStatus.RUNNING
            job.updated_at = now

        if body.rate_limited:
            proxy.state = ProxyState.ACTIVE
            proxy.consecutive_failures = 0
            proxy.cooldown_until = now + timedelta(seconds=settings.gofile_rate_limit_cooldown_sec)
            proxy.next_healthcheck_at = now + timedelta(seconds=settings.active_healthcheck_interval_sec)
            proxy.updated_at = now
            session.add(
                ProxyOutcomeRecord(
                    proxy_id=proxy.id,
                    ok=True,
                    kind="crawl_rate_limited",
                    error="rate_limited",
                    latency_ms=body.latency_ms,
                    created_at=now,
                )
            )
        elif crawl_success:
            await _record_proxy_success(
                session,
                proxy=proxy,
                kind="crawl",
                latency_ms=body.latency_ms,
                settings=settings,
            )
        else:
            if _should_reset_proxy_session(
                http_status=body.http_status,
                api_status=api_status,
                error=body.error,
            ):
                _clear_proxy_session(proxy, now)
            await _record_proxy_failure(
                session,
                proxy=proxy,
                kind="crawl",
                error=body.error,
                latency_ms=body.latency_ms,
                settings=settings,
                prefer_checking_state=False,
            )

    await emit_event(
        session,
        hub,
        event_type="task_completed",
        bot_id=bot_id,
        task_id=task_id,
        payload={
            "task_type": task.task_type,
            "success": body.success,
            "http_status": body.http_status,
            "api_status": body.api_status,
            "error": body.error,
        },
    )
    return TaskStatus(task.status)


@router.post("/api/bots/{bot_id}/tasks/{task_id}/result", response_model=GenericResponse)
async def complete_task(
    bot_id: str,
    task_id: str,
    body: TaskResultRequest,
    request: Request,
    session: AsyncSession = Depends(get_session),
    hub: TelemetryHub = Depends(get_hub),
) -> GenericResponse:
    task_status = await _apply_task_result(
        bot_id=bot_id,
        task_id=task_id,
        body=body,
        request=request,
        session=session,
        hub=hub,
    )
    await session.commit()
    return GenericResponse(data={"task_id": task_id, "status": task_status.value})


@router.post("/api/bots/{bot_id}/tasks/result-batch", response_model=GenericResponse)
async def complete_task_batch(
    bot_id: str,
    body: TaskResultBatchRequest,
    request: Request,
    session: AsyncSession = Depends(get_session),
    hub: TelemetryHub = Depends(get_hub),
) -> GenericResponse:
    items: list[dict[str, Any]] = []
    for item in body.items:
        try:
            async with session.begin_nested():
                task_status = await _apply_task_result(
                    bot_id=bot_id,
                    task_id=item.task_id,
                    body=item.result,
                    request=request,
                    session=session,
                    hub=hub,
                )
            items.append({"task_id": item.task_id, "ok": True, "status": task_status.value})
        except HTTPException as exc:
            items.append({"task_id": item.task_id, "ok": False, "error": str(exc.detail), "status_code": exc.status_code})
        except Exception as exc:  # pragma: no cover - defensive batch path
            items.append({"task_id": item.task_id, "ok": False, "error": str(exc)})
    await session.commit()
    return GenericResponse(data={"items": items})


@router.post("/api/bots/{bot_id}/telemetry", response_model=GenericResponse)
async def bot_telemetry(
    bot_id: str,
    body: TelemetryRequest,
    session: AsyncSession = Depends(get_session),
    hub: TelemetryHub = Depends(get_hub),
) -> GenericResponse:
    bot = await session.get(BotNodeRecord, bot_id)
    if bot is None:
        raise HTTPException(status_code=404, detail="bot not found")
    await emit_event(
        session,
        hub,
        event_type=body.event_type,
        bot_id=bot_id,
        task_id=body.task_id,
        payload=body.payload,
    )
    await session.commit()
    return GenericResponse(data={"accepted": True})


@router.get("/api/bots", response_model=list[dict[str, Any]])
async def list_bots(session: AsyncSession = Depends(get_session)) -> list[dict[str, Any]]:
    bots = (await session.scalars(select(BotNodeRecord).order_by(BotNodeRecord.updated_at.desc()))).all()
    return [
        {
            "id": b.id,
            "name": b.name,
            "version": b.version,
            "status": b.status,
            "last_heartbeat_at": b.last_heartbeat_at.isoformat() if b.last_heartbeat_at else None,
            "current_task_id": b.current_task_id,
            "metadata": b.metadata_json,
        }
        for b in bots
    ]


@router.websocket("/ws/telemetry")
async def telemetry_ws(websocket: WebSocket):
    await websocket.accept()
    hub: TelemetryHub = websocket.app.state.telemetry_hub
    heartbeat_interval_sec = 15.0
    try:
        async with hub.subscribe() as queue:
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=heartbeat_interval_sec)
                except TimeoutError:
                    event = {
                        "type": "heartbeat",
                        "payload": {},
                        "created_at": utcnow().isoformat(),
                    }
                await websocket.send_json(event)
    except WebSocketDisconnect:
        return
