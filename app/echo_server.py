"""共享 UDP 回声端。

两路转发器都把探测包转发到这里；回声端不做任何路径相关处理，
收到什么就原样发回来源地址（即转发器的监听套接字）。

另起一个仅含标准库的 HTTP 健康端口，供 Docker Compose healthcheck 使用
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


class EchoStats:
    def __init__(self) -> None:
        self.packets = 0
        self.bytes_in = 0
        self._lock = threading.Lock()

    def account(self, size: int) -> None:
        with self._lock:
            self.packets += 1
            self.bytes_in += size

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {"echo_packets": self.packets, "echo_bytes": self.bytes_in}


def start_health_http(stats: EchoStats, port: int) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args: object) -> None:  # 安静一点
            return

        def _send(self, code: int, body: dict[str, object]) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:  # noqa: N802
            if self.path.rstrip("/") in ("/health", "/"):
                self._send(200, {"ok": True, "service": "echo", **stats.snapshot()})
            else:
                self._send(404, {"ok": False, "error": "not found"})

    server = ThreadingHTTPServer((HEALTH_HOST, port), Handler)
    thread = threading.Thread(target=server.serve_forever, name="echo-health", daemon=True)
    thread.start()
    return server


class EchoProtocol(asyncio.DatagramProtocol):
    def __init__(self, stats: EchoStats) -> None:
        self.stats = stats
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:  # type: ignore[override]
        self.transport = transport  # type: ignore[assignment]
        print(f"[echo] UDP echo listening on {ECHO_HOST}:{ECHO_PORT}", flush=True)

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:  # type: ignore[override]
        self.stats.account(len(data))
        if self.transport is not None:
            # 原样回显：转发器收到的回包与探测包字节完全一致，编号自然保留。
            self.transport.sendto(data, addr)


async def run_async() -> None:
    stats = EchoStats()
    health = start_health_http(stats, HEALTH_PORT)
    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(
        lambda: EchoProtocol(stats), local_addr=(ECHO_HOST, ECHO_PORT)
    )
    print(f"[echo] health HTTP on {HEALTH_HOST}:{HEALTH_PORT}/health", flush=True)
    try:
        await asyncio.Event().wait()
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        health.shutdown()


def main() -> None:
    try:
        asyncio.run(run_async())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
