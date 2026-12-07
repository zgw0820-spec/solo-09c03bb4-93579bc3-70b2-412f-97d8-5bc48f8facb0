"""网页后端 -> 转发器控制 HTTP 的薄封装（标准库 urllib，在线程中调用）。"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any


def post_json(url: str, payload: dict[str, Any], timeout: float = 3.0) -> dict[str, Any]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url.rstrip("/") + "/fault",
        data=body,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {"ok": True}
    except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"转发器控制请求失败 {url}: {exc}") from exc


def reset_fault(base_url: str, timeout: float = 2.0) -> None:
    """演练结束后尽力复位；失败不影响结果返回。"""
    body = b"{}"
    req = urllib.request.Request(
        base_url.rstrip("/") + "/reset",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout):
            pass
    except (urllib.error.URLError, OSError):
        pass
