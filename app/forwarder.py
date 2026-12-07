"""两路 UDP 转发器（旧路 / 新路各一个进程）。

职责：
1. 接收演练网页后端发来的编号探测包；
2. 原样转发给同一个 UDP 回声端；
3. 收到回声端的回包后，按包内编号找到发起方地址并转回。

故障注入（由网页后端在每次演练前通过控制 HTTP 下发，演练后复位）：
- ``latency_ms`` + ``latency_seqs``：对指定编号的“回包转发”附加延迟，
  用来模拟旧路慢回（延迟超过单包等待时限即被判超时）；
- ``drop_seqs`` / ``drop_first_n``：直接丢弃指定探测包，
  用来模拟新路短时丢包（回声端收不到，发起方按超时判定）。

控制端口仅暴露在 Compose 内网，不发布到宿主机。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import socket
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .protocol import decode_probe


@dataclass
class FaultConfig:
    latency_ms: int = 0
    latency_seqs: list[int] | None = None
    drop_seqs: list[int] | None = None
    drop_first_n: int = 0

    def public(self) -> dict[str, Any]:
        return {
            "latency_ms": self.latency_ms,
            "latency_seqs": list(self.latency_seqs) if self.latency_seqs else None,
            "drop_seqs": list(self.drop_seqs) if self.drop_seqs else None,
            "drop_first_n": self.drop_first_n,
        }


class FaultState:
    """控制线程写、asyncio 线程读；整对象替换 + 锁保证一致快照。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cfg = FaultConfig()
        self.first_n_seen = 0
        self.probes = 0
        self.forwarded = 0
        self.replies_relayed = 0
        self.delayed_relayed = 0
        self.dropped = 0
        self.orphan_replies = 0

    def snapshot(self) -> FaultConfig:
        with self._lock:
            return self._cfg

    def apply(self, raw: dict[str, Any]) -> FaultConfig:
        cfg = FaultConfig(
            latency_ms=max(0, int(raw.get("latency_ms", 0) or 0)),
            latency_seqs=_seq_list(raw.get("latency_seqs")),
            drop_seqs=_seq_list(raw.get("drop_seqs")),
            drop_first_n=max(0, int(raw.get("drop_first_n", 0) or 0)),
        )
        with self._lock:
            self._cfg = cfg
            self.first_n_seen = 0  # 新故障配置意味着新一轮演练
        return cfg

    def reset(self) -> FaultConfig:
        return self.apply({})

    def bump(self, name: str) -> None:
        with self._lock:
            setattr(self, name, getattr(self, name) + 1)

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "probes": self.probes,
                "forwarded": self.forwarded,
                "replies_relayed": self.replies_relayed,
                "delayed_relayed": self.delayed_relayed,
                "dropped": self.dropped,
                "orphan_replies": self.orphan_replies,
                "drop_first_n_seen": self.first_n_seen,
            }


def _seq_list(value: Any) -> list[int] | None:
    if not value:
        return None
    out: list[int] = []
    for item in value:
        try:
            out.append(int(item))
        except (TypeError, ValueError):
            continue
    return out or None


class RelayProtocol(asyncio.DatagramProtocol):
    def __init__(
        self,
        name: str,
        echo_addrs: set[tuple[str, int]],
        echo_addr: tuple[str, int],
        state: FaultState,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        self.name = name
        self.echo_addrs = echo_addrs
        self.echo_addr = echo_addr
        self.state = state
        self.loop = loop
        self.transport: asyncio.DatagramTransport | None = None
        # seq -> (发起方地址, 登记单调时间)
        self.pending: dict[int, tuple[tuple[str, int], float]] = {}

    def connection_made(self, transport: asyncio.BaseTransport) -> None:  # type: ignore[override]
        self.transport = transport  # type: ignore[assignment]
        print(
            f"[fwd-{self.name}] relay socket up, echo={self.echo_addr}, "
            f"echo_route_addrs={sorted(self.echo_addrs)}",
            flush=True,
        )

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:  # type: ignore[override]
        if addr in self.echo_addrs:
            self._on_echo_reply(data, addr)
        else:
            self._on_probe(data, addr)

    # ---- 探测包：网页后端 -> 转发器 -> 回声端 ---------------------------
    def _on_probe(self, data: bytes, client_addr: tuple[str, int]) -> None:
        probe = decode_probe(data)
        seq = probe["seq"] if probe else None
        self.state.bump("probes")
        cfg = self.state.snapshot()

        if self._is_dropped(cfg, seq):
            self.state.bump("dropped")
            print(f"[fwd-{self.name}] DROP seq={seq} from={client_addr}", flush=True)
            return

        if seq is not None:
            self.pending[seq] = (client_addr, time.monotonic())
            self._schedule_pending_cleanup(seq)

        if self.transport is None:
            return
        self.transport.sendto(data, self.echo_addr)
        self.state.bump("forwarded")
        if cfg.latency_ms:
            match = cfg.latency_seqs is None or (seq is not None and seq in cfg.latency_seqs)
            if match:
                print(
                    f"[fwd-{self.name}] forward seq={seq} -> echo "
                    f"(reply delay {cfg.latency_ms}ms)",
                    flush=True,
                )
            else:
                print(f"[fwd-{self.name}] forward seq={seq} -> echo", flush=True)
        else:
            print(f"[fwd-{self.name}] forward seq={seq} -> echo", flush=True)

    def _is_dropped(self, cfg: FaultConfig, seq: int | None) -> bool:
        if seq is not None and cfg.drop_seqs and seq in cfg.drop_seqs:
            return True
        if cfg.drop_first_n > 0:
            with self.state._lock:
                self.state.first_n_seen += 1
                seen = self.state.first_n_seen
            if seen <= cfg.drop_first_n:
                return True
        return False

    # ---- 回包：回声端 -> 转发器 -> 网页后端 -----------------------------
    def _on_echo_reply(self, data: bytes, echo_addr: tuple[str, int]) -> None:
        probe = decode_probe(data)
        seq = probe["seq"] if probe else None
        if seq is None or seq not in self.pending:
            self.state.bump("orphan_replies")
            print(f"[fwd-{self.name}] orphan reply seq={seq} from={echo_addr}", flush=True)
            return

        client_addr, _born = self.pending.pop(seq)
        cfg = self.state.snapshot()
        delay_ms = 0
        if cfg.latency_ms > 0:
            if cfg.latency_seqs is None or seq in cfg.latency_seqs:
                delay_ms = cfg.latency_ms

        if delay_ms > 0:
            self.loop.create_task(self._delayed_relay(data, client_addr, seq, delay_ms))
        else:
            self._relay(data, client_addr, seq, delayed=False)

    def _relay(
        self, data: bytes, client_addr: tuple[str, int], seq: int | None, *, delayed: bool
    ) -> None:
        if self.transport is None:
            return
        self.transport.sendto(data, client_addr)
        self.state.bump("delayed_relayed" if delayed else "replies_relayed")
        tag = " delayed" if delayed else ""
        print(f"[fwd-{self.name}] relay reply seq={seq}{tag} -> {client_addr}", flush=True)

    async def _delayed_relay(
        self, data: bytes, client_addr: tuple[str, int], seq: int | None, delay_ms: int
    ) -> None:
        await asyncio.sleep(delay_ms / 1000.0)
        self._relay(data, client_addr, seq, delayed=True)

    def _schedule_pending_cleanup(self, seq: int) -> None:
        # 每条登记都安排一次惰性清理；TTL 30s，避免异常编号长期占表。
        self.loop.call_later(30.0, self._cleanup_pending, seq)

    def _cleanup_pending(self, seq: int) -> None:
        item = self.pending.get(seq)
        if item is not None and time.monotonic() - item[1] >= 29.5:
            self.pending.pop(seq, None)


def start_control_http(name: str, port: int, state: FaultState) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args: object) -> None:
            return

        def _json(self, code: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0].rstrip("/")
            if path in ("/health", ""):
                self._json(
                    200,
                    {"ok": True, "service": "forwarder", "name": name,
                     "fault": state.snapshot().public(), "stats": state.stats()},
                )
            elif path == "/stats":
                self._json(200, {"ok": True, "name": name, "stats": state.stats()})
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
            if path == "/fault":
                cfg = state.apply(payload if isinstance(payload, dict) else {})
                print(f"[fwd-{name}] fault config -> {cfg.public()}", flush=True)
                self._json(200, {"ok": True, "name": name, "fault": cfg.public()})
            elif path == "/reset":
                cfg = state.reset()
                print(f"[fwd-{name}] fault reset", flush=True)
                self._json(200, {"ok": True, "name": name, "fault": cfg.public()})
            else:
                self._json(404, {"ok": False, "error": "not found"})

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    thread = threading.Thread(target=server.serve_forever, name=f"fwd-{name}-ctrl", daemon=True)
    thread.start()
    return server


async def resolve_echo_addrs(host: str, port: int) -> set[tuple[str, int]]:
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(host, port, type=socket.SOCK_DGRAM)
    addrs: set[tuple[str, int]] = set()
    for _family, socktype, _proto, _canon, sockaddr in infos:
        if socktype == socket.SOCK_DGRAM:
            addrs.add((sockaddr[0], port))
    if not addrs:  # 兜底
        addrs.add((host, port))
    return addrs


async def run_async(args: argparse.Namespace) -> None:
    state = FaultState()
    control = start_control_http(args.name, args.control_port, state)
    echo_addrs = await resolve_echo_addrs(args.echo_host, args.echo_port)
    echo_addr = sorted(echo_addrs)[0]

    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(
        lambda: RelayProtocol(args.name, echo_addrs, echo_addr, state, loop),
        local_addr=("0.0.0.0", args.listen_port),
    )
    print(
        f"[fwd-{args.name}] listening UDP 0.0.0.0:{args.listen_port} -> "
        f"echo {args.echo_host}:{args.echo_port} ; control HTTP :{args.control_port}",
        flush=True,
    )
    try:
        await asyncio.Event().wait()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        control.shutdown()


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="UDP probe forwarder with fault injection")
    p.add_argument("--name", required=True, choices=["old", "new"])
    p.add_argument("--listen-port", type=int, default=9101)
    p.add_argument("--echo-host", default="echo")
    p.add_argument("--echo-port", type=int, default=9000)
    p.add_argument("--control-port", type=int, default=8081)
    return p


def main() -> None:
    args = build_parser().parse_args()
    try:
        asyncio.run(run_async(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
