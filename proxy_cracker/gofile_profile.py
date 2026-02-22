"""Gofile-specific session and response helpers."""

from __future__ import annotations

import json
import re
from typing import Any

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/144.0.0.0 Safari/537.36"
)


def account_create_headers() -> dict[str, str]:
    return {
        "accept": "*/*",
        "accept-language": "ko-KR,ko;q=0.9",
        "cache-control": "no-cache",
        "origin": "https://gofile.io",
        "pragma": "no-cache",
        "priority": "u=1, i",
        "referer": "https://gofile.io/",
        "sec-ch-ua": '"Not(A:Brand";v="8", "Chromium";v="144", "Google Chrome";v="144"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"macOS"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
        "user-agent": DEFAULT_USER_AGENT,
    }


def config_js_headers() -> dict[str, str]:
    return {
        "accept": "*/*",
        "accept-language": "ko-KR,ko;q=0.9",
        "cache-control": "no-cache",
        "pragma": "no-cache",
        "priority": "u=1",
        "referer": "https://gofile.io/",
        "sec-ch-ua": '"Not(A:Brand";v="8", "Chromium";v="144", "Google Chrome";v="144"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"macOS"',
        "sec-fetch-dest": "script",
        "sec-fetch-mode": "no-cors",
        "sec-fetch-site": "same-origin",
        "user-agent": DEFAULT_USER_AGENT,
    }


def content_request_headers(account_token: str, website_token: str) -> dict[str, str]:
    return {
        "accept": "*/*",
        "accept-language": "ko-KR,ko;q=0.9",
        "authorization": f"Bearer {account_token}",
        "cache-control": "no-cache",
        "origin": "https://gofile.io",
        "pragma": "no-cache",
        "priority": "u=1, i",
        "referer": "https://gofile.io/",
        "sec-ch-ua": '"Not(A:Brand";v="8", "Chromium";v="144", "Google Chrome";v="144"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"macOS"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
        "user-agent": DEFAULT_USER_AGENT,
        "x-website-token": website_token,
    }


def parse_account_create_response(body: str) -> dict[str, Any] | None:
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        return None

    if payload.get("status") != "ok":
        return None
    data = payload.get("data")
    if not isinstance(data, dict):
        return None
    if not data.get("token"):
        return None
    return data


def extract_website_token(config_js_text: str) -> str | None:
    match = re.search(r'appdata\.wt\s*=\s*"([^"]+)"', config_js_text)
    if not match:
        return None
    return match.group(1)


def parse_content_api_status(body: str) -> str | None:
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        return None
    status = payload.get("status")
    if isinstance(status, str) and status:
        return status
    return None
