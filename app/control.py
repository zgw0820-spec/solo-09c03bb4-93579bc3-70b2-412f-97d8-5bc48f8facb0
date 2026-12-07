"""网页后端 -> 转发器/回声端控制 HTTP 的薄封装（标准库 urllib，在线程中调用）。"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any


def _request(url: str, payload: dict[str, Any] | None, timeout: float,
             method: str = "POST") -> dict[str, Any]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else b"{}"
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8")
        return json.loads(raw) if raw else {"ok": True}


def post_json(url: str, payload: dict[str, Any], timeout: float = 3.0) -> dict[str, Any]:
    try:
        return _request(url.rstrip("/") + "/fault", payload, timeout)
    except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"转发器控制请求失败 {url}: {exc}") from exc


def reset_fault(base_url: str, timeout: float = 2.0) -> None:
    """演练结束后尽力复位；失败不影响结果返回。"""
    try:
        _request(base_url.rstrip("/") + "/reset", {}, timeout)
    except (urllib.error.URLError, OSError):
        pass


def close_generation(base_url: str, run_id: str, timeout: float = 2.0) -> None:
    """通知转发器关闭指定轮次：该轮回程路由标记关闭，旧轮回包此后不再转发。

    尽力而为，失败不影响演练结果（路由 TTL 清扫定时器仍会兜底回收）。
    """
    try:
        _request(base_url.rstrip("/") + "/generation/close", {"run": run_id}, timeout)
    except (urllib.error.URLError, OSError, json.JSONDecodeError):
        pass


def arm_generation(base_url: str, run_id: str, timeout: float = 2.0) -> None:
    """演练开跑前开放本轮轮次：只有该轮探测才会建立/刷新回程路由。"""
    try:
        _request(base_url.rstrip("/") + "/generation/arm", {"run": run_id}, timeout)
    except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"转发器轮次开放请求失败 {base_url}: {exc}") from exc


def get_json(url: str, timeout: float = 2.0) -> dict[str, Any]:
    try:
        return _request(url, None, timeout, method="GET")
    except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"控制面查询失败 {url}: {exc}") from exc


# ---- 回声端扣包控制（仅本地样例/演练使用，默认不启用） ---------------------


def echo_hold(base_url: str, seqs: list[int] | None = None, hold_all: bool = False,
              timeout: float = 3.0) -> dict[str, Any]:
    try:
        return _request(base_url.rstrip("/") + "/hold",
                        {"seqs": seqs or [], "hold_all": hold_all}, timeout)
    except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"回声端扣包配置失败 {base_url}: {exc}") from exc


def echo_release(base_url: str, timeout: float = 3.0) -> dict[str, Any]:
    try:
        return _request(base_url.rstrip("/") + "/release", {}, timeout)
    except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"回声端补发请求失败 {base_url}: {exc}") from exc


def echo_reset_hold(base_url: str, timeout: float = 2.0) -> None:
    try:
        _request(base_url.rstrip("/") + "/reset", {}, timeout)
    except (urllib.error.URLError, OSError):
        pass
