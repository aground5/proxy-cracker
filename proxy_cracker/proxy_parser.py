"""Proxy text parsing utilities."""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlsplit, urlunsplit

SUPPORTED_SCHEMES = {"http", "https", "socks4", "socks5", "socks5h"}


class ProxyParseError(ValueError):
    """Raised when proxy parsing fails."""


@dataclass(frozen=True)
class ParsedProxy:
    proxy_url: str
    scheme: str
    host: str
    port: int
    username: str | None
    password: str | None
    max_rps: float


def parse_proxy_text(text: str, default_rps: float = 1.0) -> list[ParsedProxy]:
    if default_rps <= 0:
        raise ProxyParseError("default_rps must be > 0")

    proxies: list[ParsedProxy] = []
    seen: set[str] = set()

    for lineno, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue

        url_text, rps = _split_url_and_rps(line, default_rps, lineno)
        parsed = _parse_single(url_text, rps, lineno)
        if parsed.proxy_url in seen:
            continue
        seen.add(parsed.proxy_url)
        proxies.append(parsed)

    return proxies


def _split_url_and_rps(line: str, default_rps: float, lineno: int) -> tuple[str, float]:
    if " rps=" in line:
        url_part, rps_part = line.split(" rps=", 1)
        return url_part.strip(), _parse_rps(rps_part.strip(), lineno)

    if "," in line:
        maybe_url, maybe_rps = line.rsplit(",", 1)
        if "://" in maybe_url:
            return maybe_url.strip(), _parse_rps(maybe_rps.strip(), lineno)

    return line, default_rps


def _parse_rps(raw: str, lineno: int) -> float:
    try:
        rps = float(raw)
    except ValueError as exc:
        raise ProxyParseError(f"line {lineno}: invalid rps value '{raw}'") from exc
    if rps <= 0:
        raise ProxyParseError(f"line {lineno}: rps must be > 0")
    return rps


def _parse_single(url_text: str, rps: float, lineno: int) -> ParsedProxy:
    try:
        parsed = urlsplit(url_text)
    except ValueError as exc:
        raise ProxyParseError(f"line {lineno}: invalid URL '{url_text}'") from exc

    scheme = parsed.scheme.lower()
    if scheme not in SUPPORTED_SCHEMES:
        raise ProxyParseError(
            f"line {lineno}: unsupported scheme '{parsed.scheme}' "
            f"(allowed: {', '.join(sorted(SUPPORTED_SCHEMES))})"
        )
    if parsed.hostname is None:
        raise ProxyParseError(f"line {lineno}: proxy host is missing")
    if parsed.port is None:
        raise ProxyParseError(f"line {lineno}: proxy port is missing")

    username = parsed.username
    password = parsed.password

    host = parsed.hostname
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"

    userinfo = ""
    if username is not None:
        userinfo = username
        if password is not None:
            userinfo = f"{userinfo}:{password}"
        userinfo += "@"

    netloc = f"{userinfo}{host}:{parsed.port}"
    normalized = urlunsplit((scheme, netloc, "", "", ""))

    return ParsedProxy(
        proxy_url=normalized,
        scheme=scheme,
        host=parsed.hostname,
        port=parsed.port,
        username=username,
        password=password,
        max_rps=rps,
    )
