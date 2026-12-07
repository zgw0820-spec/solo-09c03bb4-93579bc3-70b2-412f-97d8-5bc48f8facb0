"""共享 UDP 回声端。

两路转发器都把探测包转发到这里；回声端不做任何路径相关处理，
收到什么就原样发回来源地址（即转发器的监听套接字）。

可选扣包控制面（默认关闭，仅用于本地/演练样例）
------------------------------------------------
另起一个 HTTP 控制端口（``ECHO_CONTROL_PORT``，默认 8091），支持：

- ``POST /hold``  ``{"seqs": [1, 2], "hold_all": false}``：
  命中的探测包**不立即回显**，原样扣留在回声端，按来源转发器地址分别暂存；
- ``POST /release``：立即把所有扣留包按各自来源地址补发；
- ``POST /reset``：清空扣包配置并丢弃已扣留包。

关键语义：当一个被扣留编号的探测**再次从另一个轮次（不同 ``run``）到达**时，
回声端先把旧轮扣留的旧包补发给来源转发器，再照常回显本轮新包——以此复现
「回声端在下一轮发出同号探测后才返回旧包」。旧包带着旧轮次号，转发器与
引擎都不会把它记入新一轮（见 ``app/forwarder.py`` 与 ``app/engine.py``）。

未配置任何扣包规则时，行为与纯回声端完全一致。

另有一个仅含标准库的 HTTP 健康端口，供 Docker Compose healthcheck 使用
（UDP 本身没有可靠的健康探针语义）。
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ECHO_HOST = os.environ.get("ECHO_HOST", "0.0.0.0")
ECHO_PORT = int(os.environ.get("ECHO_PORT", "9000"))
HEALTH_HOST = os.environ.get("HEALTH_HOST", "0.0.0.0")
HEALTH_PORT = int(os.environ.get("HEALTH_PORT", "8090"))
CONTROL_HOST = os.environ.get("CONTROL_HOST", "0.0.0.0")
CONTROL_PORT = int(os.environ.get("ECHO_CONTROL_PORT", "8091"))
# 单个来源转发器最多扣留多少个包，防止异常配置下内存无界增长。
MAX_HELD_PER_PEER = int(os.environ.get("ECHO_MAX_HELD", "128"))


class HoldConfig:
    """扣包规则；控制线程写、asyncio 线程读，整对象替换 + 锁取快照。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.hold_seqs: frozenset[int] = frozenset()
        self.hold_all: bool = False

    def snapshot(self) -> tuple[frozenset[int], bool]:
        with self._lock:
            return self.hold_seqs, self.hold_all

    def apply(self, seqs: set[int], hold_all: bool) -> None:
        with self._lock:
            self.hold_seqs = frozenset(seqs)
            self.hold_all = hold_all

    def reset(self) -> None:
        with self._lock:
            self.hold_seqs = frozenset()
            self.hold_all = False


class EchoStats:
    def __init__(self) -> None:
        self.packets = 0
        self.bytes_in = 0
        self.held = 0
        self.held_released = 0
        self.held_dropped_overflow = 0
        self._lock = threading.Lock()

    def account(self, size: int) -> None:
        with self._lock:
            self.packets += 1
            self.bytes_in += size

    def bump(self, name: str) -> None:
        with self._lock:
            setattr(self, name, getattr(self, name) + 1)

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                "echo_packets": self.packets,
                "echo_bytes": self.bytes_in,
                "held": self.held,
                "held_released": self.held_released,
                "held_dropped_overflow": self.held_dropped_overflow,
            }


def start_health_http(stats: EchoStats, hold: HoldConfig, held_box: dict[object, object],
                      port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args: object) -> None:  # 安静一点
            return

        def _send(self, code: int, body: dict[str, object]) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:  # noqa: N802
            if self.path.rstrip("/") in ("/health", "/"):
                seqs, hold_all = hold.snapshot()
                self._send(200, {
                    "ok": True,
                    "service": "echo",
                    **stats.snapshot(),
                    "hold": {"hold_all": hold_all, "seqs": sorted(seqs),
                             "held_total": sum(len(v) for v in held_box.values())},
                })
            else:
                self._send(404, {"ok": False, "error": "not found"})

    server = ThreadingHTTPServer((HEALTH_HOST, port), Handler)
    thread = threading.Thread(target=server.serve_forever, name="echo-health", daemon=True)
    thread.start()
    return server


def start_control_http(stats: EchoStats, hold: HoldConfig,
                       held_box: dict[tuple[str, int], list[tuple[bytes, int, str]]],
                       transport_box: dict[str, object], port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args: object) -> None:
            return

        def _json(self, code: int, body: dict[str, object]) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:  # noqa: N802
            if self.path.rstrip("/") in ("/health", "/"):
                seqs, hold_all = hold.snapshot()
                self._json(200, {"ok": True, "service": "echo-control",
                                 **stats.snapshot(),
                                 "hold": {"hold_all": hold_all, "seqs": sorted(seqs),
                                          "held_total": sum(len(v) for v in held_box.values())}})
            else:
                self._json(404, {"ok": False, "error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0].rstrip("/")
            length = int(self.headers.get("Content-Length", "0") or "0")
            raw_body = self.rfile.read(length) if length else b"{}"
            try:
                payload = json.loads(raw_body.decode("utf-8") or "{}")
            except json.JSONDecodeError:
                self._json(400, {"ok": False, "error": "invalid JSON"})
                return
            if not isinstance(payload, dict):
                payload = {}
            if path == "/hold":
                seqs = {int(x) for x in payload.get("seqs", []) if _is_int(x)}
                hold_all = bool(payload.get("hold_all", False))
                hold.apply(seqs, hold_all)
                print(f"[echo] hold config -> hold_all={hold_all} seqs={sorted(seqs)}", flush=True)
                self._json(200, {"ok": True, "hold_all": hold_all, "seqs": sorted(seqs)})
            elif path == "/release":
                count = _release_all(transport_box, held_box, stats)
                self._json(200, {"ok": True, "released": count})
            elif path == "/reset":
                dropped = sum(len(v) for v in held_box.values())
                held_box.clear()
                hold.reset()
                print(f"[echo] hold reset, dropped {dropped} held packets", flush=True)
                self._json(200, {"ok": True, "dropped_held": dropped})
            else:
                self._json(404, {"ok": False, "error": "not found"})

    server = ThreadingHTTPServer((CONTROL_HOST, port), Handler)
    thread = threading.Thread(target=server.serve_forever, name="echo-control", daemon=True)
    thread.start()
    return server


def _is_int(value: object) -> bool:
    try:
        int(value)  # type: ignore[arg-type]
        return True
    except (TypeError, ValueError):
        return False


def _release_all(transport_box: dict[str, object],
                 held_box: dict[tuple[str, int], list[tuple[bytes, int, str]]],
                 stats: EchoStats) -> int:
    transport = transport_box.get("transport")
    count = 0
    # 快照后逐项补发；全部来自同一个控制线程，无需再加锁。
    for peer, items in list(held_box.items()):
        while items:
            data, _seq, _run = items.pop(0)
            if transport is not None:
                transport.sendto(data, peer)  # type: ignore[attr-defined]
                count += 1
                stats.bump("held_released")
    held_box.clear()
    if count:
        print(f"[echo] manual release {count} held packets", flush=True)
    return count


class EchoProtocol(asyncio.DatagramProtocol):
    def __init__(
        self,
        stats: EchoStats,
        hold: HoldConfig,
        held_box: dict[tuple[str, int], list[tuple[bytes, int, str]]],
        transport_box: dict[str, object],
    ) -> None:
        self.stats = stats
        self.hold = hold
        # peer(转发器地址) -> 扣留队列 [(data, seq, run)]
        self.held_box = held_box
        self.transport_box = transport_box
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:  # type: ignore[override]
        self.transport = transport  # type: ignore[assignment]
        self.transport_box["transport"] = transport
        print(f"[echo] UDP echo listening on {ECHO_HOST}:{ECHO_PORT}", flush=True)

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:  # type: ignore[override]
        self.stats.account(len(data))
        if self.transport is None:
            return

        from .protocol import decode_probe  # 本地导入避免循环依赖
        probe = decode_probe(data)
        seq = int(probe["seq"]) if probe and "seq" in probe else -1
        run_id = str(probe["run"]) if probe and probe.get("run") else ""
        hold_seqs, hold_all = self.hold.snapshot()
        should_hold = hold_all or seq in hold_seqs

        if not should_hold:
            # 原样回显：转发器收到的回包与探测包字节完全一致，编号自然保留。
            self.transport.sendto(data, addr)
            return

        queue = self.held_box.setdefault(addr, [])
        # 同号旧包仍被扣着、新一轮同号探测已到：先补发该来源的同号旧包，
        # 再回显本轮新包，精确复现“下一轮同号探测发出后旧包才返回”。
        same_seq_old = [i for i, item in enumerate(queue) if item[1] == seq and item[2] != run_id]
        if same_seq_old:
            for idx in reversed(same_seq_old):
                old_data, old_seq, old_run = queue.pop(idx)
                self.transport.sendto(old_data, addr)
                self.stats.bump("held_released")
                print(
                    f"[echo] 同号探测再次到达 seq={seq} run={run_id}，"
                    f"先补发旧轮扣留包 old_run={old_run} -> {addr}",
                    flush=True,
                )
            # 本轮新包正常回显（不扣留），让新一轮按原时限正常结算。
            self.transport.sendto(data, addr)
            print(f"[echo] 本轮同号新包正常回显 seq={seq} run={run_id} -> {addr}", flush=True)
            return

        if len(queue) >= MAX_HELD_PER_PEER:
            # 有界保护：超量丢弃最旧的扣留包并计数，内存不随未回探测数增长。
            queue.pop(0)
            self.stats.bump("held_dropped_overflow")
        queue.append((data, seq, run_id))
        self.stats.bump("held")
        print(f"[echo] HOLD seq={seq} run={run_id} from={addr}（held={len(queue)} for peer）", flush=True)


async def run_async() -> None:
    stats = EchoStats()
    hold = HoldConfig()
    held_box: dict[tuple[str, int], list[tuple[bytes, int, str]]] = {}
    transport_box: dict[str, object] = {}
    health = start_health_http(stats, hold, held_box, HEALTH_PORT)
    control = start_control_http(stats, hold, held_box, transport_box, CONTROL_PORT)
    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(
        lambda: EchoProtocol(stats, hold, held_box, transport_box),
        local_addr=(ECHO_HOST, ECHO_PORT),
    )
    print(
        f"[echo] health HTTP on {HEALTH_HOST}:{HEALTH_PORT}/health ; "
        f"control HTTP on {CONTROL_HOST}:{CONTROL_PORT} (hold API, default off)",
        flush=True,
    )
    try:
        await asyncio.Event().wait()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        health.shutdown()
        control.shutdown()


def main() -> None:
    try:
        asyncio.run(run_async())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
