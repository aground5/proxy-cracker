"""Online proxy discovery utilities."""

from __future__ import annotations

import json
import random
import re
import socket
from dataclasses import dataclass
from typing import Iterable
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

SUPPORTED_SCHEMES = {"http", "https", "socks4", "socks5"}


@dataclass(frozen=True)
class DiscoveryOptions:
    timeout_sec: float = 20.0
    geonode_pages: int = 3
    max_proxies: int = 300
    shuffle: bool = True
    github_sources: list[dict[str, object]] | None = None


@dataclass(frozen=True)
class DiscoveryResult:
    proxies: list[str]
    source_added: dict[str, int]
    source_errors: dict[str, str]


def discover_proxies(options: DiscoveryOptions) -> DiscoveryResult:
    if options.timeout_sec <= 0:
        raise ValueError("timeout_sec must be > 0")
    if options.geonode_pages < 0:
        raise ValueError("geonode_pages must be >= 0")
    if options.max_proxies <= 0:
        raise ValueError("max_proxies must be > 0")

    proxies: list[str] = []
    seen: set[str] = set()
    source_added: dict[str, int] = {}
    source_errors: dict[str, str] = {}

    if options.geonode_pages > 0:
        name = "geonode"
        try:
            before = len(proxies)
            for url in _geonode_urls(options.geonode_pages):
                payload = _fetch_json(url, timeout_sec=options.timeout_sec)
                data = payload.get("data", [])
                if not isinstance(data, list):
                    continue
                for item in data:
                    for proxy_url in _iter_geonode_item(item):
                        if proxy_url in seen:
                            continue
                        seen.add(proxy_url)
                        proxies.append(proxy_url)
                        if len(proxies) >= options.max_proxies:
                            break
                    if len(proxies) >= options.max_proxies:
                        break
                if len(proxies) >= options.max_proxies:
                    break
            source_added[name] = len(proxies) - before
        except Exception as exc:
            source_errors[name] = str(exc)
            source_added[name] = 0

    if len(proxies) < options.max_proxies:
        configured_sources = options.github_sources if options.github_sources is not None else _github_sources()
        for raw_source in configured_sources:
            name = str(raw_source.get("name", "")).strip() or "unnamed-source"
            try:
                before = len(proxies)
                added_any = False
                last_error: str | None = None
                kind = str(raw_source.get("kind", "http")).strip().lower()
                if kind not in {"mixed", "http", "https", "socks4", "socks5"}:
                    source_added[name] = 0
                    source_errors[name] = f"unsupported source kind: {kind}"
                    continue
                raw_urls = raw_source.get("urls", [])
                if isinstance(raw_urls, str):
                    raw_urls = [raw_urls]
                urls = [str(url).strip() for url in raw_urls if str(url).strip()]
                if not urls:
                    source_added[name] = 0
                    source_errors[name] = "no urls configured"
                    continue
                for url in urls:
                    try:
                        text = _fetch_text(url, timeout_sec=options.timeout_sec)
                    except Exception as exc:
                        last_error = str(exc)
                        continue
                    default_scheme = "http" if kind == "mixed" else kind
                    for proxy_url in _iter_proxy_urls_from_text(text, default_scheme=default_scheme):
                        if proxy_url in seen:
                            continue
                        seen.add(proxy_url)
                        proxies.append(proxy_url)
                        if len(proxies) >= options.max_proxies:
                            break
                    if len(proxies) >= options.max_proxies:
                        break
                    added_any = True
                    break

                source_added[name] = len(proxies) - before
                if not added_any and source_added[name] == 0 and last_error:
                    source_errors[name] = last_error
            except Exception as exc:
                source_errors[name] = str(exc)
                source_added[name] = 0

            if len(proxies) >= options.max_proxies:
                break

    if options.shuffle:
        random.shuffle(proxies)

    return DiscoveryResult(
        proxies=proxies[: options.max_proxies],
        source_added=source_added,
        source_errors=source_errors,
    )


def proxies_to_import_text(proxies: Iterable[str], default_rps: float) -> str:
    if default_rps <= 0:
        raise ValueError("default_rps must be > 0")
    lines = [f"{proxy} rps={default_rps}" for proxy in proxies]
    return "\n".join(lines)


def _geonode_urls(pages: int) -> list[str]:
    urls: list[str] = []
    base = "https://proxylist.geonode.com/api/proxy-list"
    for page in range(1, pages + 1):
        urls.append(
            f"{base}?limit=500&page={page}&sort_by=lastChecked&sort_type=desc"
        )
    return urls


def _iter_geonode_item(item: object) -> Iterable[str]:
    if not isinstance(item, dict):
        return
    ip = str(item.get("ip") or "").strip()
    port_raw = str(item.get("port") or "").strip()
    if not _is_valid_host(ip):
        return
    if not port_raw.isdigit():
        return
    port = int(port_raw)
    if port < 1 or port > 65535:
        return

    protocols = item.get("protocols")
    chosen: list[str] = []
    if isinstance(protocols, list):
        lowered = [str(p).strip().lower() for p in protocols]
        for candidate in ("socks5", "socks4", "https", "http"):
            if candidate in lowered:
                chosen.append(candidate)
                break
    if not chosen:
        chosen = ["http"]

    for scheme in chosen:
        normalized = _normalize_scheme(scheme)
        if normalized:
            yield f"{normalized}://{ip}:{port}"


def _github_sources() -> list[dict[str, object]]:
    return default_discovery_sources()


def default_discovery_sources() -> list[dict[str, object]]:
    return [
        {
            "name": "iplocate-mixed",
            "kind": "mixed",
            "urls": [
                "https://raw.githubusercontent.com/iplocate/free-proxy-list/main/all-proxies.txt",
                "https://raw.githubusercontent.com/iplocate/free-proxy-list/refs/heads/main/all-proxies.txt",
                "https://cdn.jsdelivr.net/gh/iplocate/free-proxy-list@main/all-proxies.txt",
            ],
        },
        {
            "name": "speedx-socks5",
            "kind": "socks5",
            "urls": [
                "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks5.txt",
                "https://cdn.jsdelivr.net/gh/TheSpeedX/SOCKS-List@master/socks5.txt",
            ],
        },
        {
            "name": "speedx-socks4",
            "kind": "socks4",
            "urls": [
                "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks4.txt",
                "https://cdn.jsdelivr.net/gh/TheSpeedX/SOCKS-List@master/socks4.txt",
            ],
        },
        {
            "name": "speedx-http",
            "kind": "http",
            "urls": [
                "https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/http.txt",
                "https://cdn.jsdelivr.net/gh/TheSpeedX/SOCKS-List@master/http.txt",
            ],
        },
        {
            "name": "monosans-http",
            "kind": "http",
            "urls": [
                "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
                "https://cdn.jsdelivr.net/gh/monosans/proxy-list@main/proxies/http.txt",
            ],
        },
        {
            "name": "monosans-socks4",
            "kind": "socks4",
            "urls": [
                "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks4.txt",
                "https://cdn.jsdelivr.net/gh/monosans/proxy-list@main/proxies/socks4.txt",
            ],
        },
        {
            "name": "monosans-socks5",
            "kind": "socks5",
            "urls": [
                "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks5.txt",
                "https://cdn.jsdelivr.net/gh/monosans/proxy-list@main/proxies/socks5.txt",
            ],
        },
        {
            "name": "hookzof-socks5",
            "kind": "socks5",
            "urls": [
                "https://raw.githubusercontent.com/hookzof/socks5_list/master/proxy.txt",
                "https://cdn.jsdelivr.net/gh/hookzof/socks5_list@master/proxy.txt",
            ],
        },
    ]


def _iter_proxy_urls_from_text(text: str, default_scheme: str) -> Iterable[str]:
    normalized_default = _normalize_scheme(default_scheme)
    if not normalized_default:
        normalized_default = "http"

    for token in re.split(r"[\s,;]+", text):
        token = token.strip().strip("\"'").strip("[](){}<>")
        if not token or token.startswith("#"):
            continue
        token = token.split("#", 1)[0].strip().rstrip(",;")
        if not token:
            continue

        if "://" in token:
            parsed = urlsplit(token)
            scheme = _normalize_scheme(parsed.scheme)
            host = parsed.hostname
            port = parsed.port
            if not scheme or not host or not port:
                continue
            if not _is_valid_host(host):
                continue
            if port < 1 or port > 65535:
                continue
            yield f"{scheme}://{host}:{port}"
            continue

        if ":" not in token:
            continue
        host, port_text = token.rsplit(":", 1)
        host = host.strip().strip("[]")
        if not _is_valid_host(host):
            continue
        if not port_text.isdigit():
            continue
        port = int(port_text)
        if port < 1 or port > 65535:
            continue
        yield f"{normalized_default}://{host}:{port}"


def _normalize_scheme(raw: str) -> str | None:
    scheme = str(raw).strip().lower()
    if scheme == "socks5h":
        scheme = "socks5"
    if scheme in SUPPORTED_SCHEMES:
        return scheme
    return None


def _is_valid_host(host: str) -> bool:
    host = str(host).strip()
    if not host:
        return False
    if len(host) > 255:
        return False
    try:
        socket.inet_aton(host)
        return True
    except OSError:
        pass
    allowed = re.compile(r"^[A-Za-z0-9.-]+$")
    return bool(allowed.match(host))


def _fetch_text(url: str, timeout_sec: float) -> str:
    req = Request(
        url=url,
        headers={
            "User-Agent": "Mozilla/5.0 (compatible; proxy-cracker/1.0)",
            "Accept": "text/plain,application/json,*/*",
            "Cache-Control": "no-cache",
        },
    )
    try:
        with urlopen(req, timeout=timeout_sec) as resp:
            body = resp.read()
    except URLError as exc:
        raise RuntimeError(f"failed to fetch {url}: {exc}") from exc
    return body.decode("utf-8", errors="replace")


def _fetch_json(url: str, timeout_sec: float) -> dict:
    text = _fetch_text(url, timeout_sec=timeout_sec)
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"invalid json from {url}") from exc
    if not isinstance(payload, dict):
        raise RuntimeError(f"invalid json object from {url}")
    return payload
