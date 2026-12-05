"""极简 HTTP 管理端调用（标准库 urllib，避免额外依赖）。"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any


class AdminAPIError(RuntimeError):
    pass


def _request(method: str, base_url: str, path: str, payload: dict[str, Any] | None = None,
             timeout: float = 5.0) -> dict[str, Any]:
    url = base_url.rstrip("/") + path
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise AdminAPIError(f"{method} {url} -> HTTP {exc.code}: {body[:500]}") from exc
    except (urllib.error.URLError, OSError) as exc:
        raise AdminAPIError(f"{method} {url} 不可达: {exc!r}") from exc


def admin_post(base_url: str, path: str, payload: dict[str, Any]) -> dict[str, Any]:
    return _request("POST", base_url, path, payload)


def admin_get(base_url: str, path: str) -> dict[str, Any]:
    return _request("GET", base_url, path)
