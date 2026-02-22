"""SQLite persistence layer."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from .proxy_parser import ParsedProxy


def _now() -> float:
    return time.time()


class Database:
    def __init__(self, db_path: str | Path) -> None:
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._init_schema()
        self._migrate_schema()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _init_schema(self) -> None:
        schema = """
        CREATE TABLE IF NOT EXISTS proxies (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            proxy_url TEXT NOT NULL UNIQUE,
            scheme TEXT NOT NULL,
            host TEXT NOT NULL,
            port INTEGER NOT NULL,
            username TEXT,
            password TEXT,
            max_rps REAL NOT NULL DEFAULT 1.0,
            state TEXT NOT NULL DEFAULT 'CHECKING',
            consecutive_failures INTEGER NOT NULL DEFAULT 0,
            total_successes INTEGER NOT NULL DEFAULT 0,
            total_failures INTEGER NOT NULL DEFAULT 0,
            cooldown_until REAL NOT NULL DEFAULT 0,
            next_allowed_at REAL NOT NULL DEFAULT 0,
            next_healthcheck_at REAL NOT NULL DEFAULT 0,
            last_checked_at REAL,
            last_success_at REAL,
            last_failure_at REAL,
            last_used_at REAL,
            isolated_at REAL,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS proxy_outcomes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            proxy_id INTEGER NOT NULL REFERENCES proxies(id) ON DELETE CASCADE,
            ok INTEGER NOT NULL,
            kind TEXT NOT NULL,
            error TEXT,
            latency_ms INTEGER,
            created_at REAL NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_proxy_outcomes_proxy_id
            ON proxy_outcomes(proxy_id, id DESC);

        CREATE TABLE IF NOT EXISTS proxy_sessions (
            proxy_id INTEGER PRIMARY KEY REFERENCES proxies(id) ON DELETE CASCADE,
            session_token TEXT NOT NULL,
            session_data TEXT,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            base_url TEXT NOT NULL,
            total_requests INTEGER NOT NULL,
            signup_url TEXT,
            status TEXT NOT NULL DEFAULT 'QUEUED',
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS requests (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            proxy_id INTEGER NOT NULL REFERENCES proxies(id) ON DELETE CASCADE,
            request_key TEXT NOT NULL UNIQUE,
            request_url TEXT NOT NULL,
            status_code INTEGER,
            success INTEGER NOT NULL,
            api_status TEXT,
            response_body TEXT,
            error TEXT,
            latency_ms INTEGER,
            created_at REAL NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_requests_job_id
            ON requests(job_id, id DESC);
        """
        with self._lock:
            self._conn.executescript(schema)

    def _migrate_schema(self) -> None:
        self._ensure_column("requests", "api_status TEXT")

    def _ensure_column(self, table_name: str, column_def: str) -> None:
        column_name = column_def.split()[0]
        with self._lock:
            rows = self._conn.execute(f"PRAGMA table_info({table_name})").fetchall()
            existing = {str(row["name"]) for row in rows}
            if column_name in existing:
                return
            self._conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {column_def}")

    @staticmethod
    def _as_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        return dict(row)

    def upsert_proxies(self, proxies: list[ParsedProxy]) -> int:
        if not proxies:
            return 0
        now = _now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                for proxy in proxies:
                    self._conn.execute(
                        """
                        INSERT INTO proxies (
                            proxy_url, scheme, host, port, username, password,
                            max_rps, state, consecutive_failures,
                            cooldown_until, next_allowed_at, next_healthcheck_at,
                            created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'CHECKING', 0, 0, 0, 0, ?, ?)
                        ON CONFLICT(proxy_url) DO UPDATE SET
                            scheme=excluded.scheme,
                            host=excluded.host,
                            port=excluded.port,
                            username=excluded.username,
                            password=excluded.password,
                            max_rps=excluded.max_rps,
                            state='CHECKING',
                            next_healthcheck_at=0,
                            updated_at=excluded.updated_at
                        """,
                        (
                            proxy.proxy_url,
                            proxy.scheme,
                            proxy.host,
                            proxy.port,
                            proxy.username,
                            proxy.password,
                            proxy.max_rps,
                            now,
                            now,
                        ),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return len(proxies)

    def list_proxies(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM proxies ORDER BY id ASC",
            ).fetchall()
        return [dict(row) for row in rows]

    def get_proxy(self, proxy_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM proxies WHERE id = ?",
                (proxy_id,),
            ).fetchone()
        return self._as_dict(row)

    def claim_proxy_for_request(self, now_ts: float | None = None) -> dict[str, Any] | None:
        now_ts = _now() if now_ts is None else now_ts
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    """
                    SELECT *
                    FROM proxies
                    WHERE state = 'ACTIVE'
                      AND cooldown_until <= ?
                      AND next_allowed_at <= ?
                    ORDER BY next_allowed_at ASC, COALESCE(last_used_at, 0) ASC, id ASC
                    LIMIT 1
                    """,
                    (now_ts, now_ts),
                ).fetchone()
                if row is None:
                    self._conn.execute("COMMIT")
                    return None

                proxy = dict(row)
                interval_sec = 1.0 / max(float(proxy["max_rps"]), 0.0001)
                next_allowed_at = now_ts + interval_sec
                self._conn.execute(
                    """
                    UPDATE proxies
                    SET next_allowed_at = ?, last_used_at = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (next_allowed_at, now_ts, now_ts, proxy["id"]),
                )
                self._conn.execute("COMMIT")
                return proxy
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def claim_proxy_for_session_bootstrap(
        self,
        now_ts: float | None = None,
    ) -> dict[str, Any] | None:
        now_ts = _now() if now_ts is None else now_ts
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    """
                    SELECT p.*
                    FROM proxies AS p
                    LEFT JOIN proxy_sessions AS s ON s.proxy_id = p.id
                    WHERE p.state = 'ACTIVE'
                      AND p.cooldown_until <= ?
                      AND (
                        s.proxy_id IS NULL OR
                        s.session_token IS NULL OR
                        s.session_token = ''
                      )
                    ORDER BY COALESCE(p.last_used_at, 0) ASC, p.id ASC
                    LIMIT 1
                    """,
                    (now_ts,),
                ).fetchone()
                if row is None:
                    self._conn.execute("COMMIT")
                    return None

                proxy = dict(row)
                self._conn.execute(
                    "UPDATE proxies SET last_used_at = ?, updated_at = ? WHERE id = ?",
                    (now_ts, now_ts, proxy["id"]),
                )
                self._conn.execute("COMMIT")
                return proxy
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def min_proxy_wait_seconds(self, now_ts: float | None = None) -> float:
        now_ts = _now() if now_ts is None else now_ts
        with self._lock:
            row = self._conn.execute(
                """
                SELECT MIN(MAX(cooldown_until, next_allowed_at)) AS ready_at
                FROM proxies
                WHERE state = 'ACTIVE'
                """,
            ).fetchone()
        if row is None or row["ready_at"] is None:
            return 0.5
        wait_sec = float(row["ready_at"]) - now_ts
        return max(wait_sec, 0.01)

    def proxies_due_for_healthcheck(
        self,
        now_ts: float | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        now_ts = _now() if now_ts is None else now_ts
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT *
                FROM proxies
                WHERE next_healthcheck_at <= ?
                ORDER BY next_healthcheck_at ASC, id ASC
                LIMIT ?
                """,
                (now_ts, limit),
            ).fetchall()
        return [dict(row) for row in rows]

    def recent_failure_stats(self, proxy_id: int, window: int) -> tuple[int, int]:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT
                    COALESCE(SUM(CASE WHEN ok = 0 THEN 1 ELSE 0 END), 0) AS failures,
                    COUNT(*) AS total
                FROM (
                    SELECT ok
                    FROM proxy_outcomes
                    WHERE proxy_id = ?
                    ORDER BY id DESC
                    LIMIT ?
                )
                """,
                (proxy_id, window),
            ).fetchone()
        failures = int(row["failures"]) if row else 0
        total = int(row["total"]) if row else 0
        return failures, total

    def mark_proxy_outcome(
        self,
        *,
        proxy_id: int,
        ok: bool,
        kind: str,
        new_state: str,
        consecutive_failures: int,
        cooldown_until: float,
        next_healthcheck_at: float,
        error: str | None,
        latency_ms: int | None,
        now_ts: float | None = None,
    ) -> None:
        now_ts = _now() if now_ts is None else now_ts
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO proxy_outcomes (
                        proxy_id, ok, kind, error, latency_ms, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (proxy_id, 1 if ok else 0, kind, error, latency_ms, now_ts),
                )

                if ok:
                    self._conn.execute(
                        """
                        UPDATE proxies
                        SET
                            state = ?,
                            consecutive_failures = ?,
                            total_successes = total_successes + 1,
                            cooldown_until = ?,
                            next_healthcheck_at = ?,
                            last_checked_at = ?,
                            last_success_at = ?,
                            isolated_at = CASE WHEN ? = 'ACTIVE' THEN NULL ELSE isolated_at END,
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (
                            new_state,
                            consecutive_failures,
                            cooldown_until,
                            next_healthcheck_at,
                            now_ts,
                            now_ts,
                            new_state,
                            now_ts,
                            proxy_id,
                        ),
                    )
                else:
                    self._conn.execute(
                        """
                        UPDATE proxies
                        SET
                            state = ?,
                            consecutive_failures = ?,
                            total_failures = total_failures + 1,
                            cooldown_until = ?,
                            next_healthcheck_at = ?,
                            last_checked_at = ?,
                            last_failure_at = ?,
                            isolated_at = CASE
                                WHEN ? = 'ISOLATED' THEN COALESCE(isolated_at, ?)
                                ELSE isolated_at
                            END,
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (
                            new_state,
                            consecutive_failures,
                            cooldown_until,
                            next_healthcheck_at,
                            now_ts,
                            now_ts,
                            new_state,
                            now_ts,
                            now_ts,
                            proxy_id,
                        ),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_proxy_session(self, proxy_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM proxy_sessions WHERE proxy_id = ?",
                (proxy_id,),
            ).fetchone()
        return self._as_dict(row)

    def upsert_proxy_session(
        self,
        proxy_id: int,
        session_token: str,
        session_data: dict[str, Any] | None = None,
    ) -> None:
        now_ts = _now()
        payload = json.dumps(session_data or {}, ensure_ascii=True, sort_keys=True)
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO proxy_sessions (
                    proxy_id, session_token, session_data, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(proxy_id) DO UPDATE SET
                    session_token=excluded.session_token,
                    session_data=excluded.session_data,
                    updated_at=excluded.updated_at
                """,
                (proxy_id, session_token, payload, now_ts, now_ts),
            )

    def create_job(self, base_url: str, total_requests: int, signup_url: str | None = None) -> int:
        if total_requests <= 0:
            raise ValueError("total_requests must be > 0")
        now_ts = _now()
        with self._lock:
            cursor = self._conn.execute(
                """
                INSERT INTO jobs (base_url, total_requests, signup_url, status, created_at, updated_at)
                VALUES (?, ?, ?, 'QUEUED', ?, ?)
                """,
                (base_url, total_requests, signup_url, now_ts, now_ts),
            )
        return int(cursor.lastrowid)

    def claim_job_with_remaining(self) -> dict[str, Any] | None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                rows = self._conn.execute(
                    """
                    SELECT *
                    FROM jobs
                    WHERE status IN ('QUEUED', 'RUNNING')
                    ORDER BY id ASC
                    """,
                ).fetchall()

                for row in rows:
                    completed = int(
                        self._conn.execute(
                            "SELECT COUNT(*) AS c FROM requests WHERE job_id = ?",
                            (row["id"],),
                        ).fetchone()["c"],
                    )
                    if completed >= int(row["total_requests"]):
                        self._conn.execute(
                            """
                            UPDATE jobs
                            SET status = 'DONE', updated_at = ?
                            WHERE id = ? AND status != 'DONE'
                            """,
                            (_now(), row["id"]),
                        )
                        continue

                    if row["status"] == "QUEUED":
                        self._conn.execute(
                            "UPDATE jobs SET status = 'RUNNING', updated_at = ? WHERE id = ?",
                            (_now(), row["id"]),
                        )

                    job = dict(row)
                    job["status"] = "RUNNING"
                    job["completed_requests"] = completed
                    self._conn.execute("COMMIT")
                    return job

                self._conn.execute("COMMIT")
                return None
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def mark_job_done_if_complete(self, job_id: int) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT total_requests, status FROM jobs WHERE id = ?",
                (job_id,),
            ).fetchone()
            if row is None:
                return False
            completed = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS c FROM requests WHERE job_id = ?",
                    (job_id,),
                ).fetchone()["c"],
            )
            if completed < int(row["total_requests"]):
                return False
            self._conn.execute(
                "UPDATE jobs SET status = 'DONE', updated_at = ? WHERE id = ?",
                (_now(), job_id),
            )
            return True

    def mark_job_failed(self, job_id: int) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE jobs SET status = 'FAILED', updated_at = ? WHERE id = ?",
                (_now(), job_id),
            )

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM jobs WHERE id = ?",
                (job_id,),
            ).fetchone()
            if row is None:
                return None

            completed = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS c FROM requests WHERE job_id = ?",
                    (job_id,),
                ).fetchone()["c"],
            )
            succeeded = int(
                self._conn.execute(
                    "SELECT COUNT(*) AS c FROM requests WHERE job_id = ? AND success = 1",
                    (job_id,),
                ).fetchone()["c"],
            )
            failed = completed - succeeded
        payload = dict(row)
        payload["completed_requests"] = completed
        payload["succeeded_requests"] = succeeded
        payload["failed_requests"] = failed
        return payload

    def list_jobs(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT * FROM jobs ORDER BY id ASC").fetchall()
        return [dict(row) for row in rows]

    def insert_request(
        self,
        *,
        job_id: int,
        proxy_id: int,
        request_key: str,
        request_url: str,
        status_code: int | None,
        success: bool,
        api_status: str | None,
        response_body: str | None,
        error: str | None,
        latency_ms: int | None,
    ) -> int:
        now_ts = _now()
        with self._lock:
            cursor = self._conn.execute(
                """
                INSERT INTO requests (
                    job_id, proxy_id, request_key, request_url,
                    status_code, success, api_status, response_body, error, latency_ms, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    proxy_id,
                    request_key,
                    request_url,
                    status_code,
                    1 if success else 0,
                    api_status,
                    response_body,
                    error,
                    latency_ms,
                    now_ts,
                ),
            )
        return int(cursor.lastrowid)

    def request_key_exists(self, request_key: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM requests WHERE request_key = ? LIMIT 1",
                (request_key,),
            ).fetchone()
        return row is not None

    def list_proxy_stats(self, recent_window: int = 20) -> list[dict[str, Any]]:
        proxies = self.list_proxies()
        stats: list[dict[str, Any]] = []
        for proxy in proxies:
            recent_failures, recent_total = self.recent_failure_stats(proxy["id"], recent_window)
            failure_rate = (recent_failures / recent_total) if recent_total else 0.0
            stats.append(
                {
                    "id": proxy["id"],
                    "proxy_url": proxy["proxy_url"],
                    "state": proxy["state"],
                    "max_rps": proxy["max_rps"],
                    "consecutive_failures": proxy["consecutive_failures"],
                    "total_successes": proxy["total_successes"],
                    "total_failures": proxy["total_failures"],
                    "recent_window": recent_window,
                    "recent_total": recent_total,
                    "recent_failures": recent_failures,
                    "recent_failure_rate": failure_rate,
                    "cooldown_until": proxy["cooldown_until"],
                    "next_allowed_at": proxy["next_allowed_at"],
                    "next_healthcheck_at": proxy["next_healthcheck_at"],
                    "last_checked_at": proxy["last_checked_at"],
                    "last_success_at": proxy["last_success_at"],
                    "last_failure_at": proxy["last_failure_at"],
                    "isolated_at": proxy["isolated_at"],
                }
            )
        return stats
