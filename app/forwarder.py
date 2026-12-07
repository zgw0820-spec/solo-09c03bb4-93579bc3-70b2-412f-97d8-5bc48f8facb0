"""两路 UDP 转发器（旧路 / 新路各一个进程）。

职责：
1. 接收演练网页后端发来的编号探测包；
2. 原样转发给同一个 UDP 回声端；
3. 收到回声端的回包后，按**轮次号（探测包内的 ``run`` 字段）**找到该轮
   发起方地址并转回。

固定开销的回程定位（本次改造重点）
----------------------------------
旧实现为每笔未回探测在 ``pending: dict[seq]`` 里登记一条回程地址，并对每笔
调用一次 ``loop.call_later`` 安排清理：回声端停答时，两路转发器保留的回程
状态与清理定时器数量都会随未回探测数线性增长。

现实现改为按**轮次**定位回程：

- 同一次演练（同一 ``run`` 轮次号）的探测全部来自引擎的同一个 UDP 端点，
  因此每轮只需保留 **1 条**回程路由（轮次号 -> 发起方地址 + 最近活动时间），
  与该轮发了多少笔、多少笔没回完全无关；
- 清理只用 **1 个**周期清扫定时器（``call_later`` 自续期，全进程常量数量），
  按 TTL 淘汰过期轮次的路由与已关闭轮次号，不随探测数增长；
- 轮次结束（演练完成/取消）后网页后端会下发 ``POST /generation/close``
  显式关闭该轮；路由本身仍保留一个 TTL 宽限期，期间到达的迟到回包照常转回
  （由引擎按原时限判迟到），但一旦收到**已关闭轮次**或**未知轮次**的回包，
  绝不转发，从转发器层面杜绝「旧轮回包撞上新一轮同号探测被误记」；
- UDP 探测包线格式（JSON，含 ``v/seq/path/run/ts``）保持不变，回声端继续
  原样回显。

故障注入（由网页后端在每次演练前通过控制 HTTP 下发，演练后复位）：
- ``latency_ms`` + ``latency_seqs``：对指定编号的“回包转发”附加延迟，
  用来模拟旧路慢回（延迟超过单包等待时限即被判超时）；
- ``drop_seqs`` / ``drop_first_n``：直接丢弃指定探测包，
  用来模拟新路短时丢包（回声端收不到，发起方按超时判定）。

控制端口仅暴露在 Compose 内网，不发布到宿主机（compose 另把回环口映射出来
仅供本机验收）。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import socket
import threading
import time
from collections import deque
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .protocol import decode_probe

# 回程路由在轮次结束/最后一笔活动后的保留时长：覆盖慢回故障的最长延迟窗口，
# 宽限期内迟到回包仍能转回引擎（由引擎按原时限判迟到，不计成功）。
ROUTE_TTL_S = 30.0
# 单个周期清扫定时器的扫描间隔；与探测数无关，全进程就这一个定时器。
SWEEP_INTERVAL_S = 5.0
# 已关闭轮次号最多记多少个（仅用于把回包归类为 stale_generation，超量丢弃
# 最旧的）；同样由唯一的清扫定时器按 TTL 裁剪，内存有界。
CLOSED_HISTORY_MAX = 16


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
        self.stale_generation_replies = 0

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
                "stale_generation_replies": self.stale_generation_replies,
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


@dataclass
class ReturnRoute:
    """一轮探测的唯一回程路由（固定 1 条/轮，与该轮探测笔数无关）。"""

    run_id: str
    client_addr: tuple[str, int]
    born_mono: float
    last_seen_mono: float
    probes_seen: int = 0
    closed: bool = False

    def public(self) -> dict[str, Any]:
        return {
            "run": self.run_id,
            "client": f"{self.client_addr[0]}:{self.client_addr[1]}",
            "probes_seen": self.probes_seen,
            "age_ms": int((time.monotonic() - self.born_mono) * 1000),
            "idle_ms": int((time.monotonic() - self.last_seen_mono) * 1000),
            "closed": self.closed,
        }


class GenerationRouter:
    """按轮次号定位回程地址的有界路由表。

    规模上限只与「仍在 TTL 窗口内的轮次数」有关（演练台同一时刻只允许一个
    活跃演练，正常稳态为 1 条；取消后立即重开、旧轮尚在宽限期时最多 2 条），
    与未回探测数无关。清理定时器全进程只有 1 个（周期自续期）。
    """

    def __init__(self, loop: asyncio.AbstractEventLoop, ttl_s: float = ROUTE_TTL_S,
                 sweep_s: float = SWEEP_INTERVAL_S) -> None:
        self.loop = loop
        self.ttl_s = ttl_s
        self.sweep_s = sweep_s
        self._lock = threading.Lock()
        # run_id -> ReturnRoute
        self._routes: dict[str, ReturnRoute] = {}
        # 已关闭轮次号的有界历史：(run_id, 关闭时单调时刻)
        self._closed: deque[tuple[str, float]] = deque()
        # 唯一的周期清扫定时器句柄；定时器数量恒为 1。
        self._sweep_handle: asyncio.TimerHandle | None = None

    # ---- 生命周期 -------------------------------------------------------
    def start(self) -> None:
        self._schedule_sweep()

    def stop(self) -> None:
        if self._sweep_handle is not None:
            self._sweep_handle.cancel()
            self._sweep_handle = None

    def _schedule_sweep(self) -> None:
        # 单个 call_later 自续期：无论发多少笔探测，清理定时器数量恒为 1。
        self._sweep_handle = self.loop.call_later(self.sweep_s, self._sweep)

    def _sweep(self) -> None:
        now = time.monotonic()
        with self._lock:
            expired = [
                run_id for run_id, route in self._routes.items()
                if now - route.last_seen_mono >= self.ttl_s
            ]
            for run_id in expired:
                self._routes.pop(run_id, None)
            while self._closed and now - self._closed[0][1] >= self.ttl_s:
                self._closed.popleft()
            # 双保险：历史长度再设硬上限，防止异常轮次号把内存撑大。
            while len(self._closed) > CLOSED_HISTORY_MAX:
                self._closed.popleft()
        if expired:
            print(f"[router] sweep 淘汰过期回程路由 {expired}", flush=True)
        self._schedule_sweep()

    # ---- 探测方向：登记/刷新回程路由 ------------------------------------
    def register_probe(self, run_id: str, client_addr: tuple[str, int]) -> bool:
        """登记一轮探测的回程路由；仅对已显式开放（arm）的轮次生效。

        返回 False 表示该轮次未开放（非本演练台引擎发出的数据报），调用方
        应直接丢弃，避免外部/旧轮伪造包借回声端回显建立回程状态。
        """
        now = time.monotonic()
        with self._lock:
            route = self._routes.get(run_id)
            if route is None:
                return False
            # 同一轮的探测应来自同一端点；若源地址变化（引擎重启换端口），
            # 以最新地址为准并刷新活动时间，仍然只有一条路由。
            route.client_addr = client_addr
            route.last_seen_mono = now
            route.probes_seen += 1
            return True

    def arm_generation(self, run_id: str) -> None:
        """演练开跑前由 web 经控制面显式开放本轮轮次（只建空壳，不占回程地址）。

        路由条目在首笔探测到达时才记录发起方地址；未开放轮次的数据报一律
        不登记、不转发，确保回程状态只来自真实演练轮次。
        """
        now = time.monotonic()
        with self._lock:
            existed = self._routes.get(run_id)
            if existed is None:
                self._routes[run_id] = ReturnRoute(
                    run_id=run_id,
                    client_addr=("0.0.0.0", 0),
                    born_mono=now,
                    last_seen_mono=now,
                    probes_seen=0,
                )
            # 若同名轮次仍在（极小概率的 run_id 复用），解除关闭态重新开放。
            else:
                existed.closed = False

    # ---- 回包方向：按轮次号取回程地址 -----------------------------------
    def resolve_reply(self, run_id: str) -> tuple[str, tuple[str, int] | None]:
        """返回 (归类, 回程地址)；归类为 ok / stale_generation / unknown。"""
        with self._lock:
            route = self._routes.get(run_id)
            if route is not None:
                if route.closed:
                    return "stale_generation", None
                return "ok", route.client_addr
            if any(run_id == item[0] for item in self._closed):
                return "stale_generation", None
            return "unknown", None

    def close_generation(self, run_id: str) -> bool:
        """轮次结束（done/canceled）时显式关闭：此后该轮回包一律不再转发。"""
        now = time.monotonic()
        with self._lock:
            route = self._routes.get(run_id)
            existed = route is not None
            if route is not None:
                route.closed = True
            if not any(run_id == item[0] for item in self._closed):
                self._closed.append((run_id, now))
            while len(self._closed) > CLOSED_HISTORY_MAX:
                self._closed.popleft()
        return existed

    # ---- 可观测性 -------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        now = time.monotonic()
        with self._lock:
            return {
                "route_count": len(self._routes),
                "cleanup_timer_count": 1 if self._sweep_handle is not None else 0,
                "sweep_interval_s": self.sweep_s,
                "route_ttl_s": self.ttl_s,
                "closed_generation_count": len(self._closed),
                "routes": [
                    {
                        **route.public(),
                        "ttl_remaining_s": round(
                            max(0.0, self.ttl_s - (now - route.last_seen_mono)), 2
                        ),
                    }
                    for route in self._routes.values()
                ],
            }


class RelayProtocol(asyncio.DatagramProtocol):
    def __init__(
        self,
        name: str,
        echo_addrs: set[tuple[str, int]],
        echo_addr: tuple[str, int],
        state: FaultState,
        router: GenerationRouter,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        self.name = name
        self.echo_addrs = echo_addrs
        self.echo_addr = echo_addr
        self.state = state
        self.router = router
        self.loop = loop
        self.transport: asyncio.DatagramTransport | None = None
        # 在途的慢回延迟任务数（故障注入用，非清理定时器；仅用于页面观测）。
        self.delayed_tasks = 0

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
        run_id = str(probe["run"]) if probe and probe.get("run") else ""
        self.state.bump("probes")
        cfg = self.state.snapshot()

        if not run_id:
            # 缺轮次号的数据报无法归属到任何演练轮次，直接丢弃不建状态。
            self.state.bump("orphan_replies")
            print(f"[fwd-{self.name}] reject probe without run seq={seq}", flush=True)
            return

        # 仅接受 web 已显式开放（arm）的演练轮次；未登记轮次（外部/旧轮
        # 伪造包）一律不登记回程、不转发，回声端停答也不会产生额外状态。
        if not self.router.register_probe(run_id, client_addr):
            self.state.bump("orphan_replies")
            print(
                f"[fwd-{self.name}] reject un-armed probe run={run_id} seq={seq} "
                f"from={client_addr}（非本轮演练，丢弃）",
                flush=True,
            )
            return

        if self._is_dropped(cfg, seq):
            self.state.bump("dropped")
            print(f"[fwd-{self.name}] DROP run={run_id} seq={seq} from={client_addr}", flush=True)
            return

        if self.transport is None:
            return
        self.transport.sendto(data, self.echo_addr)
        self.state.bump("forwarded")
        if cfg.latency_ms:
            match = cfg.latency_seqs is None or (seq is not None and seq in cfg.latency_seqs)
            if match:
                print(
                    f"[fwd-{self.name}] forward run={run_id} seq={seq} -> echo "
                    f"(reply delay {cfg.latency_ms}ms)",
                    flush=True,
                )
            else:
                print(f"[fwd-{self.name}] forward run={run_id} seq={seq} -> echo", flush=True)
        else:
            print(f"[fwd-{self.name}] forward run={run_id} seq={seq} -> echo", flush=True)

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
        run_id = str(probe["run"]) if probe and probe.get("run") else ""
        if not run_id:
            # 不符合本协议/缺轮次号的回包没有可靠回程依据，按孤儿包丢弃。
            self.state.bump("orphan_replies")
            print(f"[fwd-{self.name}] orphan reply(no-run) seq={seq} from={echo_addr}", flush=True)
            return

        kind, client_addr = self.router.resolve_reply(run_id)
        if kind != "ok" or client_addr is None:
            if kind == "stale_generation":
                # 旧轮次回包：该轮已关闭（演练完成/取消后重开），绝不转发，
                # 因而不可能撞上新一轮的同号探测被误记。
                self.state.bump("stale_generation_replies")
                print(
                    f"[fwd-{self.name}] stale-generation reply run={run_id} seq={seq} "
                    f"dropped（旧轮已关闭，不转发）",
                    flush=True,
                )
            else:
                self.state.bump("orphan_replies")
                print(
                    f"[fwd-{self.name}] orphan reply run={run_id} seq={seq} "
                    f"from={echo_addr}（无回程路由）",
                    flush=True,
                )
            return

        cfg = self.state.snapshot()
        delay_ms = 0
        if cfg.latency_ms > 0:
            if cfg.latency_seqs is None or seq in cfg.latency_seqs:
                delay_ms = cfg.latency_ms

        if delay_ms > 0:
            self.loop.create_task(self._delayed_relay(data, client_addr, run_id, seq, delay_ms))
        else:
            self._relay(data, client_addr, run_id, seq, delayed=False)

    def _relay(
        self,
        data: bytes,
        client_addr: tuple[str, int],
        run_id: str,
        seq: int | None,
        *,
        delayed: bool,
    ) -> None:
        if self.transport is None:
            return
        self.transport.sendto(data, client_addr)
        self.state.bump("delayed_relayed" if delayed else "replies_relayed")
        tag = " delayed" if delayed else ""
        print(
            f"[fwd-{self.name}] relay reply run={run_id} seq={seq}{tag} -> {client_addr}",
            flush=True,
        )

    async def _delayed_relay(
        self,
        data: bytes,
        client_addr: tuple[str, int],
        run_id: str,
        seq: int | None,
        delay_ms: int,
    ) -> None:
        self.delayed_tasks += 1
        try:
            await asyncio.sleep(delay_ms / 1000.0)
            # 延迟期间轮次可能已被显式关闭：关闭后不再转发旧轮回包。
            kind, _addr = self.router.resolve_reply(run_id)
            if kind != "ok":
                self.state.bump("stale_generation_replies")
                print(
                    f"[fwd-{self.name}] delayed reply run={run_id} seq={seq} 丢弃"
                    f"（延迟期间轮次已关闭）",
                    flush=True,
                )
                return
            self._relay(data, client_addr, run_id, seq, delayed=True)
        finally:
            self.delayed_tasks -= 1


def start_control_http(
    name: str,
    port: int,
    state: FaultState,
    router: GenerationRouter,
    protocol_holder: dict[str, RelayProtocol],
) -> ThreadingHTTPServer:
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
                proto = protocol_holder.get("proto")
                self._json(
                    200,
                    {
                        "ok": True,
                        "service": "forwarder",
                        "name": name,
                        "fault": state.snapshot().public(),
                        "stats": state.stats(),
                        "router": router.snapshot(),
                        "delayed_tasks": proto.delayed_tasks if proto else 0,
                    },
                )
            elif path == "/stats":
                proto = protocol_holder.get("proto")
                self._json(
                    200,
                    {
                        "ok": True,
                        "name": name,
                        "stats": state.stats(),
                        "router": router.snapshot(),
                        "delayed_tasks": proto.delayed_tasks if proto else 0,
                    },
                )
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
            elif path == "/generation/close":
                # 演练结束/取消后由 web 下发：关闭指定轮次，旧轮回包此后不再转发。
                run_id = str(payload.get("run", "")) if isinstance(payload, dict) else ""
                if not run_id:
                    self._json(400, {"ok": False, "error": "missing run"})
                    return
                existed = router.close_generation(run_id)
                print(f"[fwd-{name}] generation close run={run_id} existed={existed}", flush=True)
                self._json(200, {"ok": True, "name": name, "run": run_id, "existed": existed})
            elif path == "/generation/arm":
                # 演练开跑前由 web 下发：开放本轮轮次，未开放轮次的探测会被拒绝。
                run_id = str(payload.get("run", "")) if isinstance(payload, dict) else ""
                if not run_id:
                    self._json(400, {"ok": False, "error": "missing run"})
                    return
                router.arm_generation(run_id)
                print(f"[fwd-{name}] generation arm run={run_id}", flush=True)
                self._json(200, {"ok": True, "name": name, "run": run_id})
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
    loop = asyncio.get_running_loop()
    router = GenerationRouter(loop)
    router.start()
    protocol_holder: dict[str, RelayProtocol] = {}
    control = start_control_http(args.name, args.control_port, state, router, protocol_holder)
    echo_addrs = await resolve_echo_addrs(args.echo_host, args.echo_port)
    echo_addr = sorted(echo_addrs)[0]

    transport, proto = await loop.create_datagram_endpoint(
        lambda: RelayProtocol(args.name, echo_addrs, echo_addr, state, router, loop),
        local_addr=("0.0.0.0", args.listen_port),
    )
    protocol_holder["proto"] = proto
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
        router.stop()
        control.shutdown()
        transport.close()


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="UDP probe forwarder with fixed-cost return routing")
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
