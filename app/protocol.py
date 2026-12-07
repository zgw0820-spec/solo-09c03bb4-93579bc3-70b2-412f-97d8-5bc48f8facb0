"""探测包的 UDP 线格式。

每个探测包是一个 UTF-8 JSON 数据报，回声端原样回显，转发器据此识别编号并
把回包送回探测发起方。包体保持很小（< 256 字节），避免 IP 分片。
"""

from __future__ import annotations

import json
import time
from typing import Any

PROTOCOL_VERSION = 1


def encode_probe(seq: int, path: str, run_id: str, ts: float | None = None) -> bytes:
    """构造一个带编号的探测数据报。

    ``ts`` 为发送方的 ``time.time()`` 墙钟秒，仅用于页面展示；
    时限判定一律使用各进程内的 ``loop.time()`` 单调钟。
    """
    payload: dict[str, Any] = {
        "v": PROTOCOL_VERSION,
        "seq": int(seq),
        "path": path,
        "run": run_id,
        "ts": time.time() if ts is None else ts,
    }
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def decode_probe(data: bytes) -> dict[str, Any] | None:
    """解析探测/回显数据报；非本协议或损坏时返回 None。"""
    try:
        obj = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(obj, dict) or "seq" not in obj:
        return None
    try:
        obj["seq"] = int(obj["seq"])
    except (TypeError, ValueError):
        return None
    return obj
