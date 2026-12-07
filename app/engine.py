"""探测演练引擎（纯 asyncio + 标准库，便于脱离 Web 框架单独实测）。

时间模型
--------
- ``t0`` 为引擎启动的单调钟时刻；页面上的相对时间均从 t0 起算。
- 开测后 ``switch_s`` 时刻切换路径：此前只按固定间隔从**旧路**发，
  到点后的第一个槽位起只从**新路**发（两路各自的槽位编号全局连续）。
- 每个探测的判定截止时刻为
  ``min(发送时刻 + wait_ms, t0 + total_s)``：
  既遵守“单包等待时限”，也遵守“回包须赶在总时限内”。
- 到点切换时旧路在途的包不撤销，回包仍按其原编号在上述截止时刻内判定。

分析结论
--------
- 旧路最后一笔成功 = 旧路所有成功记录中发送时刻（编号）最大者；
- 新路第一笔成功 = 新路所有成功记录中发送时刻（编号）最小者；
- 两者之间编号区间内所有未成功记录即“断流候选探测号”；
- 任一侧没有成功证据时，结论为 ``pending``（待确认）。
"""

from __future__ import annotations

import asyncio
import socket
import time
import traceback
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from .protocol import encode_probe

# 与 docker-compose 中服务名/端口对应；本地裸进程实测时用环境变量覆盖。
DEFAULT_OLD_HOST = "fwd-old"
DEFAULT_OLD_PORT = 9101
DEFAULT_NEW_HOST = "fwd-new"
DEFAULT_NEW_PORT = 9102

DEFAULT_PARAMS: dict[str, float | int] = {
    "switch_after_s": 4.0,
    "total_s": 12.0,
    "old_cap": 12,
    "new_cap": 12,
    "wait_ms": 700,
    "interval_ms": 500,
}


@dataclass(frozen=True)
class RunConfig:
    switch_after_s: float
    total_s: float
    old_cap: int
    new_cap: int
    wait_ms: int
    interval_ms: int

    @property
    def interval_s(self) -> float:
        return self.interval_ms / 1000.0

    @property
    def wait_s(self) -> float:
        return self.wait_ms / 1000.0

    def public(self) -> dict[str, Any]:
        return {
            "switch_after_s": self.switch_after_s,
            "total_s": self.total_s,
            "old_cap": self.old_cap,
            "new_cap": self.new_cap,
            "wait_ms": self.wait_ms,
            "interval_ms": self.interval_ms,
        }


@dataclass(frozen=True)
class PlannedSlot:
    seq: int
    path: str  # "old" | "new"
    t_s: float  # 相对 t0 的计划发送时刻


def plan_slots(cfg: RunConfig) -> list[PlannedSlot]:
    """确定性地预排发送槽位，使故障注入的编号区间与实际发包编号严格一致。

    旧路槽位 ``k*interval`` 且严格早于切换时刻（切换点本身归新路首包）；
    新路槽位 ``switch + k*interval`` 且严格早于总时长；各自受发包上限约束。
    """
    slots: list[PlannedSlot] = []
    seq = 0

    old_sent = 0
    k = 0
    while old_sent < cfg.old_cap:
        t = k * cfg.interval_s
        if t >= cfg.switch_after_s - 1e-9:
            break
        seq += 1
        slots.append(PlannedSlot(seq=seq, path="old", t_s=t))
        old_sent += 1
        k += 1

    new_sent = 0
    k = 0
    while new_sent < cfg.new_cap:
        t = cfg.switch_after_s + k * cfg.interval_s
        if t >= cfg.total_s - 1e-9:
            break
        seq += 1
        slots.append(PlannedSlot(seq=seq, path="new", t_s=t))
        new_sent += 1
        k += 1

    return slots


def wall_hmss(ts: float) -> str:
    return datetime.fromtimestamp(ts).strftime("%H:%M:%S.") + f"{int(ts * 1000) % 1000:03d}"


class ProbeDatagramProtocol(asyncio.DatagramProtocol):
    """引擎侧 UDP 端点：把收到的回包放入队列，由接收协程消费。

    使用 DatagramProtocol/transport 而非 ``loop.sock_sendto``，
    以同时兼容标准 asyncio 循环与 uvicorn[standard] 默认启用的 uvloop
    （uvloop 的 ``sock_sendto`` 会抛 NotImplementedError）。
    """

    def __init__(self, inbox: "asyncio.Queue[tuple[bytes, tuple[str, int]]]") -> None:
        self.inbox = inbox
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:  # type: ignore[override]
        self.transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:  # type: ignore[override]
        self.inbox.put_nowait((data, addr))

    def error_received(self, exc: BaseException) -> None:  # type: ignore[override]
        # 例如对端不可达产生的 ICMP 错误；UDP 演练中忽略即可，
        # 对应探测会由超时检查器按原时限判失败。
        self.last_error = repr(exc)


@dataclass
class ProbeRecord:
    seq: int
    path: str
    send_mono: float
    send_wall: float
    send_rel_ms: int
    deadline_mono: float
    deadline_kind: str  # "wait" | "total"
    wait_ms: int
    status: str = "sent"  # sent | ok | timeout | canceled
    rtt_ms: float | None = None
    reply_rel_ms: int | None = None
    late_rtt_ms: float | None = None
    fail_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "path": self.path,
            "send_rel_ms": self.send_rel_ms,
            "send_wall": wall_hmss(self.send_wall),
            "deadline_kind": self.deadline_kind,
            "wait_ms": self.wait_ms,
            "status": self.status,
            "rtt_ms": self.rtt_ms,
            "reply_rel_ms": self.reply_rel_ms,
            "late_rtt_ms": self.late_rtt_ms,
            "fail_reason": self.fail_reason,
        }


def analyze(records: dict[int, ProbeRecord], cfg: RunConfig) -> dict[str, Any]:
    """计算边界成功标记与区间内未成功探测号。"""
    old_ok = [r for r in records.values() if r.path == "old" and r.status == "ok"]
    new_ok = [r for r in records.values() if r.path == "new" and r.status == "ok"]

    old_last = max(old_ok, key=lambda r: (r.send_mono, r.seq)) if old_ok else None
    new_first = min(new_ok, key=lambda r: (r.send_mono, r.seq)) if new_ok else None

    pending_reasons: list[str] = []
    if old_last is None:
        old_total = sum(1 for r in records.values() if r.path == "old")
        pending_reasons.append(
            f"旧路缺少成功证据（已发 {old_total} 笔，无一笔在时限内收到回包）"
        )
    if new_first is None:
        new_total = sum(1 for r in records.values() if r.path == "new")
        pending_reasons.append(
            f"新路缺少成功证据（已发 {new_total} 笔，无一笔在时限内收到回包）"
        )

    def marker(r: ProbeRecord) -> dict[str, Any]:
        return {
            "seq": r.seq,
            "path": r.path,
            "send_rel_ms": r.send_rel_ms,
            "send_wall": wall_hmss(r.send_wall),
            "rtt_ms": r.rtt_ms,
        }

    between: list[dict[str, Any]] = []
    gap_ms: int | None = None
    if old_last is not None and new_first is not None:
        gap_ms = new_first.send_rel_ms - old_last.send_rel_ms
        for seq in range(old_last.seq + 1, new_first.seq):
            rec = records.get(seq)
            if rec is None:
                # 计划中存在但尚未发出/记录的编号（演练进行中）。
                between.append(
                    {"seq": seq, "path": "?", "send_rel_ms": None,
                     "status": "pending_send", "fail_reason": "尚未发送"}
                )
            elif rec.status != "ok":
                between.append(rec.to_dict())

    def path_stats(path: str) -> dict[str, Any]:
        rs = [r for r in records.values() if r.path == path]
        oks = [r for r in rs if r.status == "ok" and r.rtt_ms is not None]
        rtts = [r.rtt_ms for r in oks if r.rtt_ms is not None]
        return {
            "sent": len(rs),
            "ok": len(oks),
            "failed": sum(1 for r in rs if r.status in ("timeout", "canceled")),
            "timeout": sum(1 for r in rs if r.status == "timeout"),
            "rtt_min_ms": round(min(rtts), 1) if rtts else None,
            "rtt_avg_ms": round(sum(rtts) / len(rtts), 1) if rtts else None,
            "rtt_max_ms": round(max(rtts), 1) if rtts else None,
        }

    return {
        "verdict": "confirmed" if not pending_reasons else "pending",
        "pending_reasons": pending_reasons,
        "old_last_ok": marker(old_last) if old_last else None,
        "new_first_ok": marker(new_first) if new_first else None,
        "gap_ms": gap_ms,
        "between": between,
        "stats": {
            "total_sent": len(records),
            "old": path_stats("old"),
            "new": path_stats("new"),
        },
    }


class ProbeRun:
    """一次演练的完整生命周期。"""

    def __init__(
        self,
        run_id: str,
        cfg: RunConfig,
        slots: list[PlannedSlot],
        endpoints: dict[str, tuple[str, int]],
    ) -> None:
        self.id = run_id
        self.cfg = cfg
        self.slots = slots
        # endpoints: {"old": (host, port), "new": (host, port)}
        self.endpoints = endpoints

        self.state: str = "created"  # created | running | done | canceled | error
        self.t0_wall: float | None = None
        self.t0_mono: float | None = None
        self.finished_wall: float | None = None
        self.error: str | None = None
        self.error_traceback: str | None = None

        self.records: dict[int, ProbeRecord] = {}
        self.events: list[dict[str, Any]] = []
        self._event_idx = 0

        self.cancel_event = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._transport: asyncio.DatagramTransport | None = None
        self._protocol: ProbeDatagramProtocol | None = None
        self._inbox: asyncio.Queue[tuple[bytes, tuple[str, int]]] | None = None
        self._recv_task: asyncio.Task[None] | None = None
        self._check_task: asyncio.Task[None] | None = None
        self._analysis: dict[str, Any] | None = None

    # ---- 事件与序列化 ---------------------------------------------------
    def add_event(
        self,
        kind: str,
        *,
        seq: int | None = None,
        path: str | None = None,
        message: str = "",
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        assert self.t0_mono is not None and self._loop is not None
        ev = {
            "i": self._event_idx,
            "t_ms": int((self._loop.time() - self.t0_mono) * 1000),
            "kind": kind,
            "seq": seq,
            "path": path,
            "message": message,
        }
        if extra:
            ev.update(extra)
        self._event_idx += 1
        self.events.append(ev)
        return ev

    def elapsed_ms(self) -> int:
        if self.t0_wall is None:
            return 0
        end = self.finished_wall or time.time()
        return int((end - self.t0_wall) * 1000)

    def to_dict(self) -> dict[str, Any]:
        analysis = self._analysis or analyze(self.records, self.cfg)
        return {
            "id": self.id,
            "state": self.state,
            "error": self.error,
            "params": self.cfg.public(),
            "endpoints": {k: {"host": h, "port": p} for k, (h, p) in self.endpoints.items()},
            "t0_wall": datetime.fromtimestamp(self.t0_wall).strftime("%Y-%m-%d %H:%M:%S")
            if self.t0_wall
            else None,
            "elapsed_ms": self.elapsed_ms(),
            "records": [self.records[s.seq].to_dict() for s in self.slots if s.seq in self.records],
            "events": list(self.events),
            "analysis": analysis,
        }

    def request_cancel(self) -> None:
        self.cancel_event.set()

    # ---- 主流程 ---------------------------------------------------------
    async def execute(self) -> None:
        self._loop = asyncio.get_running_loop()
        self.t0_mono = self._loop.time()
        self.t0_wall = time.time()
        self.state = "running"
        self.add_event(
            "run_start",
            message=f"演练开始：切换={self.cfg.switch_after_s:g}s，"
            f"总时长={self.cfg.total_s:g}s，等待={self.cfg.wait_ms}ms，"
            f"间隔={self.cfg.interval_ms}ms",
        )

        # 引擎自己的 UDP 端点（随机源端口）；回包由 ProbeDatagramProtocol 入队。
        self._inbox = asyncio.Queue()
        self._transport, self._protocol = await self._loop.create_datagram_endpoint(
            lambda: ProbeDatagramProtocol(self._inbox),
            local_addr=("0.0.0.0", 0),
        )

        try:
            addrs = await self._resolve_endpoints()
            self._recv_task = asyncio.create_task(self._receive_loop())
            self._check_task = asyncio.create_task(self._timeout_checker())

            switch_logged = False
            for slot in self.slots:
                await self._sleep_until(slot.t_s)
                if self.cancel_event.is_set():
                    break
                if slot.path == "new" and not switch_logged:
                    switch_logged = True
                    self.add_event(
                        "switch",
                        message=f"到达切换时刻 {self.cfg.switch_after_s:g}s：停止旧路发送，"
                        f"此后仅经新路（旧路在途回包继续按原编号/时限判定）",
                    )
                await self._send_slot(slot, addrs[slot.path])

            self.add_event("sending_done", message="全部计划槽位发送完毕，等待在途回包收敛")
            await self._drain()

            if self.cancel_event.is_set() and self.state == "running":
                for rec in self.records.values():
                    if rec.status == "sent":
                        rec.status = "canceled"
                        rec.fail_reason = "run_canceled"
                self.state = "canceled"
                self.add_event("run_canceled", message="演练被手动取消")
            else:
                self.state = "done"
                self.add_event("run_done", message="观察时长结束，判定完成")
        except Exception as exc:  # noqa: BLE001 - 演练任务不能把异常抛进事件循环
            self.state = "error"
            self.error = f"{type(exc).__name__}: {exc}"
            self.error_traceback = traceback.format_exc()
            self.add_event("run_error", message=self.error)
        finally:
            self.finished_wall = time.time()
            for task in (self._recv_task, self._check_task):
                if task is not None:
                    task.cancel()
            for task in (self._recv_task, self._check_task):
                if task is not None:
                    try:
                        await task
                    except (asyncio.CancelledError, Exception):  # noqa: BLE001
                        pass
            if self._transport is not None:
                self._transport.close()
                self._transport = None
            self._analysis = analyze(self.records, self.cfg)

    async def _resolve_endpoints(self) -> dict[str, tuple[str, int]]:
        assert self._loop is not None
        resolved: dict[str, tuple[str, int]] = {}
        for path in ("old", "new"):
            host, port = self.endpoints[path]
            infos = await self._loop.getaddrinfo(host, port, type=socket.SOCK_DGRAM)
            af, _st, _proto, _canon, sockaddr = infos[0]
            resolved[path] = (sockaddr[0], port)
            if af == socket.AF_INET6:  # pragma: no cover -  Compose 默认 IPv4
                resolved[path] = (sockaddr[0].split("%")[0], port)
        return resolved

    async def _sleep_until(self, target_s: float) -> None:
        assert self._loop is not None and self.t0_mono is not None
        target_mono = self.t0_mono + target_s
        while True:
            rem = target_mono - self._loop.time()
            if rem <= 0:
                return
            try:
                await asyncio.wait_for(self.cancel_event.wait(), timeout=min(rem, 0.1))
            except asyncio.TimeoutError:
                if self.cancel_event.is_set():
                    return
            else:
                return  # cancel_event 被置位

    async def _send_slot(self, slot: PlannedSlot, addr: tuple[str, int]) -> None:
        assert self._loop is not None and self.t0_mono is not None
        assert self._transport is not None
        now_mono = self._loop.time()
        send_rel_ms = int((now_mono - self.t0_mono) * 1000)
        send_wall = time.time()
        deadline_mono = min(
            now_mono + self.cfg.wait_s,
            self.t0_mono + self.cfg.total_s,
        )
        deadline_kind = "total" if deadline_mono == self.t0_mono + self.cfg.total_s else "wait"

        record = ProbeRecord(
            seq=slot.seq,
            path=slot.path,
            send_mono=now_mono,
            send_wall=send_wall,
            send_rel_ms=send_rel_ms,
            deadline_mono=deadline_mono,
            deadline_kind=deadline_kind,
            wait_ms=self.cfg.wait_ms,
        )
        self.records[slot.seq] = record
        payload = encode_probe(slot.seq, slot.path, self.id, ts=send_wall)
        # DatagramTransport.sendto 为同步调用，asyncio 与 uvloop 均支持。
        self._transport.sendto(payload, addr)
        self.add_event(
            "send",
            seq=slot.seq,
            path=slot.path,
            message=f"#{slot.seq} 经{('旧路' if slot.path == 'old' else '新路')}发出 "
            f"t={send_rel_ms}ms -> {addr[0]}:{addr[1]}",
            extra={"bytes": len(payload), "deadline_kind": deadline_kind},
        )

    async def _receive_loop(self) -> None:
        assert self._loop is not None and self._inbox is not None
        from .protocol import decode_probe

        while True:
            try:
                data, _addr = await self._inbox.get()
            except asyncio.CancelledError:
                raise
            if not data:
                continue
            probe = decode_probe(data)
            if probe is None:
                continue
            # 防御层：回包必须属于本轮演练。转发器已按轮次号隔离回程
            # （旧轮关闭后不再转发），这里再校验一次，确保即使旧轮回包
            # 因网络/配置异常到达引擎，也绝不会凭同号被记入新一轮。
            reply_run = str(probe.get("run") or "")
            if reply_run != self.id:
                self.add_event(
                    "reply_stale_generation",
                    seq=int(probe.get("seq", -1)),
                    message=f"收到外轮回包 run={reply_run}（本轮={self.id}），丢弃不参与判定",
                )
                continue
            seq = int(probe["seq"])
            rec = self.records.get(seq)
            if rec is None:
                self.add_event("reply_unknown", seq=seq, message=f"收到未知编号 #{seq} 的回包")
                continue
            now = self._loop.time()
            rtt_ms = round((now - rec.send_mono) * 1000, 1)
            rec.reply_rel_ms = int((now - (self.t0_mono or now)) * 1000)
            if rec.status == "sent" and now <= rec.deadline_mono + 1e-6:
                rec.status = "ok"
                rec.rtt_ms = rtt_ms
                self.add_event(
                    "reply_ok",
                    seq=seq,
                    path=rec.path,
                    message=f"#{seq} 回包命中，RTT={rtt_ms}ms（限 {rec.wait_ms}ms）",
                    extra={"rtt_ms": rtt_ms},
                )
            else:
                rec.late_rtt_ms = rtt_ms
                if rec.status == "sent":
                    # 超时检查器尚未扫到，这里先落判，避免重复计数。
                    rec.status = "timeout"
                    rec.fail_reason = rec.deadline_kind
                self.add_event(
                    "reply_late",
                    seq=seq,
                    path=rec.path,
                    message=f"#{seq} 回包迟到 RTT={rtt_ms}ms，超出判定时限，仍记为未成功",
                    extra={"rtt_ms": rtt_ms, "fail_reason": rec.fail_reason},
                )

    async def _timeout_checker(self) -> None:
        assert self._loop is not None
        while True:
            now = self._loop.time()
            for rec in list(self.records.values()):
                if rec.status == "sent" and now >= rec.deadline_mono:
                    rec.status = "timeout"
                    rec.fail_reason = rec.deadline_kind
                    reason = "总观察时限" if rec.deadline_kind == "total" else f"单包等待 {rec.wait_ms}ms"
                    self.add_event(
                        "timeout",
                        seq=rec.seq,
                        path=rec.path,
                        message=f"#{rec.seq} 超时未回（{reason}），判定未成功",
                    )
            await asyncio.sleep(0.02)

    async def _drain(self) -> None:
        while True:
            pending = [r for r in self.records.values() if r.status == "sent"]
            if not pending:
                return
            if self.cancel_event.is_set():
                return
            await asyncio.sleep(0.05)


def new_run_id() -> str:
    return f"run-{time.strftime('%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
