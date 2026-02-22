"""Bot worker that executes queries via proxy pool."""

from __future__ import annotations

import json
import sqlite3
import time
import uuid
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from .db import Database
from .gofile_profile import (
    account_create_headers,
    config_js_headers,
    content_request_headers,
    parse_content_api_status,
)
from .key_stream import UniqueKeyStream
from .policy import ProxyPolicy
from .transport import HttpxTransport, RequestResult


@dataclass(frozen=True)
class BotConfig:
    healthcheck_url: str
    crawler_profile: str = "gofile"
    request_timeout_sec: float = 10.0
    healthcheck_timeout_sec: float = 5.0
    session_bootstrap_timeout_sec: float = 7.0
    active_healthcheck_interval_sec: float = 30.0
    checking_healthcheck_interval_sec: float = 10.0
    gofile_rate_limit_cooldown_sec: float = 60.0
    gofile_page: int = 1
    gofile_page_size: int = 1
    idle_sleep_sec: float = 0.5
    session_header_name: str = "X-Proxy-Session"
    max_key_collision_retries: int = 5


class BotRunner:
    def __init__(
        self,
        db: Database,
        transport: HttpxTransport,
        config: BotConfig,
        policy: ProxyPolicy | None = None,
        key_stream: UniqueKeyStream | None = None,
    ) -> None:
        self.db = db
        self.transport = transport
        self.config = config
        self.policy = policy or ProxyPolicy()
        self.key_stream = key_stream or UniqueKeyStream()

    def run_forever(self) -> None:
        while True:
            worked = self.run_once()
            if not worked:
                time.sleep(self.config.idle_sleep_sec)

    def run_iterations(self, iterations: int) -> None:
        for _ in range(iterations):
            worked = self.run_once()
            if not worked:
                time.sleep(self.config.idle_sleep_sec)

    def run_once(self) -> bool:
        worked = False
        if self._process_due_healthchecks():
            worked = True
        if self._warmup_one_session():
            worked = True
        if self._process_one_request():
            worked = True
        return worked

    def _process_due_healthchecks(self) -> bool:
        now_ts = time.time()
        due = self.db.proxies_due_for_healthcheck(now_ts=now_ts, limit=100)
        if not due:
            return False

        for proxy in due:
            result = self.transport.health_check(
                url=self.config.healthcheck_url,
                proxy_url=proxy["proxy_url"],
                timeout_sec=self.config.healthcheck_timeout_sec,
            )
            if result.ok:
                self._record_success(
                    proxy_id=int(proxy["id"]),
                    kind="healthcheck",
                    latency_ms=result.latency_ms,
                )
            else:
                self._record_failure(
                    proxy_id=int(proxy["id"]),
                    kind="healthcheck",
                    error=result.error,
                    latency_ms=result.latency_ms,
                    prefer_checking_state=True,
                )
        return True

    def _process_one_request(self) -> bool:
        job = self.db.claim_job_with_remaining()
        if job is None:
            return False

        proxy = self.db.claim_proxy_for_request()
        if proxy is None:
            return False

        session = self._ensure_session(proxy, job.get("signup_url"))
        if session is None:
            return True

        headers = self._build_request_headers(session)
        result: RequestResult | None = None
        inserted = False
        request_success = False
        api_status: str | None = None
        request_error: str | None = None
        is_rate_limited = False

        for _ in range(self.config.max_key_collision_retries):
            request_key = self._next_available_key()
            request_url = self._build_request_url(job["base_url"], request_key)
            result = self.transport.fetch(
                url=request_url,
                proxy_url=proxy["proxy_url"],
                timeout_sec=self.config.request_timeout_sec,
                headers=headers,
            )
            request_success, api_status, request_error, is_rate_limited = self._classify_request_result(
                result
            )

            try:
                self.db.insert_request(
                    job_id=int(job["id"]),
                    proxy_id=int(proxy["id"]),
                    request_key=request_key,
                    request_url=request_url,
                    status_code=result.status_code,
                    success=request_success,
                    api_status=api_status,
                    response_body=result.body,
                    error=request_error,
                    latency_ms=result.latency_ms,
                )
                inserted = True
                break
            except sqlite3.IntegrityError:
                continue

        if not inserted or result is None:
            return True

        if is_rate_limited:
            self._record_rate_limited(
                proxy_id=int(proxy["id"]),
                kind="request_rate_limited",
                latency_ms=result.latency_ms,
            )
        elif request_success:
            self._record_success(
                proxy_id=int(proxy["id"]),
                kind="request",
                latency_ms=result.latency_ms,
            )
        else:
            self._record_failure(
                proxy_id=int(proxy["id"]),
                kind="request",
                error=request_error,
                latency_ms=result.latency_ms,
                prefer_checking_state=False,
            )

        self.db.mark_job_done_if_complete(int(job["id"]))
        return True

    def _warmup_one_session(self) -> bool:
        if self.config.crawler_profile != "gofile":
            return False
        proxy = self.db.claim_proxy_for_session_bootstrap()
        if proxy is None:
            return False
        self._ensure_session(proxy, signup_url=None)
        return True

    def _ensure_session(self, proxy: dict, signup_url: str | None) -> dict[str, Any] | None:
        existing = self.db.get_proxy_session(int(proxy["id"]))
        if existing is not None:
            parsed = self._decode_session(existing)
            if self._is_session_valid(parsed):
                return parsed

        if self.config.crawler_profile == "gofile":
            return self._bootstrap_gofile_session(proxy)

        session_token = uuid.uuid4().hex
        session_data: dict[str, object] = {"created_at": time.time()}

        if signup_url:
            result = self.transport.fetch(
                url=signup_url,
                proxy_url=proxy["proxy_url"],
                timeout_sec=self.config.request_timeout_sec,
                headers=None,
            )
            if not result.ok:
                self._record_failure(
                    proxy_id=int(proxy["id"]),
                    kind="session_bootstrap",
                    error=result.error,
                    latency_ms=result.latency_ms,
                    prefer_checking_state=False,
                )
                return None

            session_data["signup_status"] = result.status_code
            self._record_success(
                proxy_id=int(proxy["id"]),
                kind="session_bootstrap",
                latency_ms=result.latency_ms,
            )

        self.db.upsert_proxy_session(
            proxy_id=int(proxy["id"]),
            session_token=session_token,
            session_data=session_data,
        )
        return {"token": session_token}

    def _bootstrap_gofile_session(self, proxy: dict) -> dict[str, Any] | None:
        proxy_id = int(proxy["id"])
        proxy_url = str(proxy["proxy_url"])

        account_result, account_data = self.transport.create_gofile_account(
            proxy_url=proxy_url,
            timeout_sec=self.config.session_bootstrap_timeout_sec,
            headers=account_create_headers(),
        )
        if account_data is None:
            self._record_failure(
                proxy_id=proxy_id,
                kind="session_account",
                error=account_result.error or "gofile account creation failed",
                latency_ms=account_result.latency_ms,
                prefer_checking_state=False,
            )
            return None

        token = str(account_data.get("token", "")).strip()
        if not token:
            self._record_failure(
                proxy_id=proxy_id,
                kind="session_account",
                error="gofile account token missing",
                latency_ms=account_result.latency_ms,
                prefer_checking_state=False,
            )
            return None

        wt_result, wt = self.transport.get_gofile_website_token(
            proxy_url=proxy_url,
            account_token=token,
            timeout_sec=self.config.session_bootstrap_timeout_sec,
            headers=config_js_headers(),
        )
        if not wt:
            self._record_failure(
                proxy_id=proxy_id,
                kind="session_website_token",
                error=wt_result.error or "gofile website token missing",
                latency_ms=wt_result.latency_ms,
                prefer_checking_state=False,
            )
            return None

        session_payload: dict[str, Any] = {
            "profile": "gofile",
            "token": token,
            "wt": wt,
            "account_id": account_data.get("id"),
            "root_folder": account_data.get("rootFolder"),
            "created_at": time.time(),
        }
        self.db.upsert_proxy_session(
            proxy_id=proxy_id,
            session_token=token,
            session_data=session_payload,
        )
        self._record_success(
            proxy_id=proxy_id,
            kind="session_bootstrap",
            latency_ms=account_result.latency_ms + wt_result.latency_ms,
        )
        return session_payload

    def _decode_session(self, row: dict[str, Any]) -> dict[str, Any]:
        session: dict[str, Any] = {}
        session_token = row.get("session_token")
        if isinstance(session_token, str) and session_token:
            session["token"] = session_token

        raw_data = row.get("session_data")
        if isinstance(raw_data, str) and raw_data.strip():
            try:
                decoded = json.loads(raw_data)
                if isinstance(decoded, dict):
                    session.update(decoded)
            except json.JSONDecodeError:
                pass
        return session

    def _is_session_valid(self, session: dict[str, Any]) -> bool:
        token = session.get("token")
        if not isinstance(token, str) or not token:
            return False
        if self.config.crawler_profile != "gofile":
            return True
        wt = session.get("wt")
        return isinstance(wt, str) and bool(wt)

    def _build_request_headers(self, session: dict[str, Any]) -> dict[str, str]:
        if self.config.crawler_profile == "gofile":
            token = str(session.get("token", ""))
            wt = str(session.get("wt", ""))
            return content_request_headers(token, wt)
        token = str(session.get("token", ""))
        return {self.config.session_header_name: token}

    def _classify_request_result(
        self,
        result: RequestResult,
    ) -> tuple[bool, str | None, str | None, bool]:
        api_status: str | None = None
        request_error = result.error
        is_rate_limited = False

        if self.config.crawler_profile == "gofile":
            api_status = parse_content_api_status(result.body)
            if result.status_code == 429 or api_status == "error-rateLimit":
                return False, api_status, "rate_limited", True
            if result.status_code is not None and 200 <= result.status_code < 400:
                return True, api_status, None, False
            if request_error is None:
                request_error = f"request returned {result.status_code}"
            return False, api_status, request_error, False

        if result.ok:
            return True, None, None, False
        return False, None, request_error, is_rate_limited

    def _record_success(self, *, proxy_id: int, kind: str, latency_ms: int) -> None:
        now_ts = time.time()
        self.db.mark_proxy_outcome(
            proxy_id=proxy_id,
            ok=True,
            kind=kind,
            new_state="ACTIVE",
            consecutive_failures=0,
            cooldown_until=0.0,
            next_healthcheck_at=now_ts + self.config.active_healthcheck_interval_sec,
            error=None,
            latency_ms=latency_ms,
            now_ts=now_ts,
        )

    def _record_rate_limited(self, *, proxy_id: int, kind: str, latency_ms: int) -> None:
        now_ts = time.time()
        self.db.mark_proxy_outcome(
            proxy_id=proxy_id,
            ok=True,
            kind=kind,
            new_state="ACTIVE",
            consecutive_failures=0,
            cooldown_until=now_ts + self.config.gofile_rate_limit_cooldown_sec,
            next_healthcheck_at=now_ts + self.config.active_healthcheck_interval_sec,
            error="rate_limited",
            latency_ms=latency_ms,
            now_ts=now_ts,
        )

    def _record_failure(
        self,
        *,
        proxy_id: int,
        kind: str,
        error: str | None,
        latency_ms: int,
        prefer_checking_state: bool,
    ) -> None:
        now_ts = time.time()
        proxy = self.db.get_proxy(proxy_id)
        if proxy is None:
            return

        consecutive_failures = int(proxy["consecutive_failures"]) + 1
        recent_failures, recent_total = self.db.recent_failure_stats(
            proxy_id,
            self.policy.failure_rate_window,
        )
        recent_failures += 1
        recent_total += 1
        isolate = self.policy.should_isolate(
            consecutive_failures=consecutive_failures,
            recent_failures=recent_failures,
            recent_total=recent_total,
        )
        if isolate:
            new_state = "ISOLATED"
        elif prefer_checking_state:
            new_state = "CHECKING"
        else:
            new_state = "ACTIVE"

        cooldown_until = now_ts + self.policy.cooldown_after_failure(consecutive_failures)
        self.db.mark_proxy_outcome(
            proxy_id=proxy_id,
            ok=False,
            kind=kind,
            new_state=new_state,
            consecutive_failures=consecutive_failures,
            cooldown_until=cooldown_until,
            next_healthcheck_at=now_ts + self.config.checking_healthcheck_interval_sec,
            error=error,
            latency_ms=latency_ms,
            now_ts=now_ts,
        )

    def _next_available_key(self) -> str:
        for _ in range(self.config.max_key_collision_retries):
            key = self.key_stream.next_key()
            if not self.db.request_key_exists(key):
                return key
        raise RuntimeError("failed to allocate unique request key")

    def _build_request_url(self, base_url: str, key: str) -> str:
        parsed = urlsplit(base_url)
        path = parsed.path.rstrip("/")
        new_path = f"{path}/{key}" if path else f"/{key}"
        query = parsed.query

        if self.config.crawler_profile == "gofile":
            query_pairs = dict(parse_qsl(parsed.query, keep_blank_values=True))
            query_pairs.setdefault("page", str(self.config.gofile_page))
            query_pairs.setdefault("pageSize", str(self.config.gofile_page_size))
            query = urlencode(query_pairs)

        return urlunsplit((parsed.scheme, parsed.netloc, new_path, query, parsed.fragment))
