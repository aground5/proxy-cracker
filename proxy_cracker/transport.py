"""Network transport abstraction backed by httpx."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import httpx
from httpx_socks import SyncProxyTransport

from .gofile_profile import extract_website_token, parse_account_create_response


@dataclass(frozen=True)
class RequestResult:
    ok: bool
    status_code: int | None
    body: str
    error: str | None
    latency_ms: int


SOCKS_PROXY_SCHEMES = {"socks4", "socks4a", "socks5", "socks5h"}


def _proxy_scheme(proxy_url: str) -> str:
    return urlsplit(proxy_url).scheme.strip().lower()


def _build_sync_proxy_client(
    *,
    proxy_url: str,
    timeout_sec: float,
    follow_redirects: bool,
    insecure_tls: bool,
) -> httpx.Client:
    scheme = _proxy_scheme(proxy_url)
    common = {
        "verify": not insecure_tls,
        "follow_redirects": follow_redirects,
        "timeout": httpx.Timeout(timeout_sec),
        "trust_env": False,
    }
    if scheme in SOCKS_PROXY_SCHEMES:
        transport = SyncProxyTransport.from_url(proxy_url)
        return httpx.Client(transport=transport, **common)
    return httpx.Client(proxy=proxy_url, **common)


class HttpxTransport:
    def __init__(
        self,
        max_body_chars: int = 2000,
        insecure_tls: bool = True,
    ) -> None:
        self.max_body_chars = max_body_chars
        self.insecure_tls = insecure_tls

    def health_check(self, url: str, proxy_url: str, timeout_sec: float) -> RequestResult:
        started = time.perf_counter()
        try:
            with _build_sync_proxy_client(
                proxy_url=proxy_url,
                timeout_sec=timeout_sec,
                follow_redirects=True,
                insecure_tls=self.insecure_tls,
            ) as client:
                response = client.request("GET", url)
        except Exception as exc:
            latency_ms = int((time.perf_counter() - started) * 1000)
            return RequestResult(
                ok=False,
                status_code=None,
                body="",
                error=f"{type(exc).__name__}: {exc}",
                latency_ms=latency_ms,
            )

        latency_ms = int((time.perf_counter() - started) * 1000)
        status_code = int(response.status_code)
        ok = status_code is not None and 200 <= status_code < 400
        error = None if ok else f"healthcheck returned {status_code}"
        return RequestResult(
            ok=ok,
            status_code=status_code,
            body="",
            error=error,
            latency_ms=latency_ms,
        )

    def request(
        self,
        *,
        url: str,
        proxy_url: str,
        timeout_sec: float,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        cookies: dict[str, str] | None = None,
        data: str | None = None,
        follow_redirects: bool = True,
    ) -> RequestResult:
        started = time.perf_counter()
        try:
            with _build_sync_proxy_client(
                proxy_url=proxy_url,
                timeout_sec=timeout_sec,
                follow_redirects=follow_redirects,
                insecure_tls=self.insecure_tls,
            ) as client:
                response = client.request(
                    method=method.upper(),
                    url=url,
                    headers=headers,
                    cookies=cookies,
                    content=data,
                )
        except Exception as exc:
            latency_ms = int((time.perf_counter() - started) * 1000)
            return RequestResult(
                ok=False,
                status_code=None,
                body="",
                error=f"{type(exc).__name__}: {exc}",
                latency_ms=latency_ms,
            )

        latency_ms = int((time.perf_counter() - started) * 1000)
        status_code = int(response.status_code)
        body = response.text[: self.max_body_chars]
        ok = status_code is not None and 200 <= status_code < 400
        error = None if ok else f"request returned {status_code}"
        return RequestResult(
            ok=ok,
            status_code=status_code,
            body=body,
            error=error,
            latency_ms=latency_ms,
        )

    def fetch(
        self,
        *,
        url: str,
        proxy_url: str,
        timeout_sec: float,
        headers: dict[str, str] | None = None,
    ) -> RequestResult:
        return self.request(
            url=url,
            proxy_url=proxy_url,
            timeout_sec=timeout_sec,
            method="GET",
            headers=headers,
            cookies=None,
            data=None,
            follow_redirects=True,
        )

    def create_gofile_account(
        self,
        *,
        proxy_url: str,
        timeout_sec: float,
        headers: dict[str, str],
    ) -> tuple[RequestResult, dict[str, Any] | None]:
        result = self.request(
            url="https://api.gofile.io/accounts",
            proxy_url=proxy_url,
            timeout_sec=timeout_sec,
            method="POST",
            headers=headers,
            cookies=None,
            data="",
            follow_redirects=False,
        )
        if not result.ok:
            return result, None
        data = parse_account_create_response(result.body)
        if data is None:
            return result, None
        token = data.get("token")
        if not isinstance(token, str) or not token:
            return result, None
        return result, data

    def get_gofile_website_token(
        self,
        *,
        proxy_url: str,
        account_token: str,
        timeout_sec: float,
        headers: dict[str, str],
    ) -> tuple[RequestResult, str | None]:
        result = self.request(
            url="https://gofile.io/dist/js/config.js",
            proxy_url=proxy_url,
            timeout_sec=timeout_sec,
            method="GET",
            headers=headers,
            cookies={"accountToken": account_token},
            data=None,
            follow_redirects=True,
        )
        if not result.ok:
            return result, None
        return result, extract_website_token(result.body)


# Backward-compatible alias for older imports.
CurlTransport = HttpxTransport
