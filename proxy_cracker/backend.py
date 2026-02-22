"""Backend-facing service methods."""

from __future__ import annotations

from urllib.parse import urlsplit

from .db import Database
from .discovery import DiscoveryOptions, discover_proxies, proxies_to_import_text
from .proxy_parser import parse_proxy_text


class BackendService:
    def __init__(self, db: Database) -> None:
        self.db = db

    def import_proxies(self, proxy_text: str, default_rps: float = 1.0) -> dict[str, int]:
        parsed = parse_proxy_text(proxy_text, default_rps=default_rps)
        count = self.db.upsert_proxies(parsed)
        return {"imported": count}

    def discover_and_import_proxies(
        self,
        *,
        default_rps: float = 1.0,
        timeout_sec: float = 20.0,
        geonode_pages: int = 3,
        max_proxies: int = 300,
        shuffle: bool = True,
    ) -> dict:
        options = DiscoveryOptions(
            timeout_sec=timeout_sec,
            geonode_pages=geonode_pages,
            max_proxies=max_proxies,
            shuffle=shuffle,
        )
        result = discover_proxies(options)
        import_text = proxies_to_import_text(result.proxies, default_rps=default_rps)
        imported = self.import_proxies(import_text, default_rps=default_rps)["imported"] if import_text else 0
        return {
            "discovered": len(result.proxies),
            "imported": imported,
            "source_added": result.source_added,
            "source_errors": result.source_errors,
            "proxies": result.proxies,
        }

    def create_job(self, base_url: str, total_requests: int, signup_url: str | None = None) -> int:
        self._validate_http_url(base_url, "base_url")
        if signup_url:
            self._validate_http_url(signup_url, "signup_url")
        return self.db.create_job(base_url=base_url, total_requests=total_requests, signup_url=signup_url)

    def get_job(self, job_id: int) -> dict | None:
        return self.db.get_job(job_id)

    def list_jobs(self) -> list[dict]:
        return self.db.list_jobs()

    def proxy_stats(self, recent_window: int = 20) -> list[dict]:
        return self.db.list_proxy_stats(recent_window=recent_window)

    @staticmethod
    def _validate_http_url(url: str, field_name: str) -> None:
        parsed = urlsplit(url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError(f"{field_name} must be a valid http/https URL")
