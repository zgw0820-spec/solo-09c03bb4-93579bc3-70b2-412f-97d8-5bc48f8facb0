"""FastAPI 演练台：页面路由 + 演练 API + 运行管理。

启动（容器内）：
    uvicorn app.main:app --host 0.0.0.0 --port 8000

本地裸进程实测时可用环境变量把两个转发器指向 127.0.0.1：
    FWD_OLD_HOST=127.0.0.1 FWD_OLD_PORT=9101 \\
    FWD_OLD_CTRL=http://127.0.0.1:8081 ...
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, model_validator

from . import control
from .engine import (
    DEFAULT_PARAMS,
    ProbeRun,
    RunConfig,
    new_run_id,
    plan_slots,
)

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

FWD_OLD_HOST = os.environ.get("FWD_OLD_HOST", "fwd-old")
FWD_OLD_PORT = int(os.environ.get("FWD_OLD_PORT", "9101"))
FWD_OLD_CTRL = os.environ.get("FWD_OLD_CTRL", "http://fwd-old:8081")
FWD_NEW_HOST = os.environ.get("FWD_NEW_HOST", "fwd-new")
FWD_NEW_PORT = int(os.environ.get("FWD_NEW_PORT", "9102"))
FWD_NEW_CTRL = os.environ.get("FWD_NEW_CTRL", "http://fwd-new:8082")
# 回声端扣包控制面（仅本地样例使用；不配也不影响正常演练）。
ECHO_CTRL = os.environ.get("ECHO_CTRL", "http://echo:8091")


# ---------------------------------------------------------------------------
# 请求模型
# ---------------------------------------------------------------------------


class OldSlowFault(BaseModel):
    enabled: bool = False
    # 附加在“回包转发”方向的延迟；默认 950ms > 默认等待 700ms，稳定制造超时。
    slow_delay_ms: int = Field(default=950, ge=50, le=5000)
    # 只作用于旧路末尾 N 个探测（保留前面的成功证据，用于圈定窗口）。
    slow_tail_count: int = Field(default=3, ge=0, le=100)


class NewLossFault(BaseModel):
    enabled: bool = False
    # 丢弃新路开头 N 个探测，模拟切换后短时丢包。
    loss_burst_count: int = Field(default=3, ge=0, le=100)


class RunRequest(BaseModel):
    switch_after_s: float = Field(default=4.0, ge=0.2, le=60)
    total_s: float = Field(default=12.0, ge=1.0, le=180)
    old_cap: int = Field(default=12, ge=1, le=100)
    new_cap: int = Field(default=12, ge=1, le=100)
    wait_ms: int = Field(default=700, ge=50, le=10000)
    interval_ms: int = Field(default=500, ge=50, le=5000)
    old_slow: OldSlowFault = Field(default_factory=OldSlowFault)
    new_loss: NewLossFault = Field(default_factory=NewLossFault)

    @model_validator(mode="after")
    def _check_timing(self) -> "RunRequest":
        if self.total_s <= self.switch_after_s + 0.2:
            raise ValueError("总观察时长必须比切换时刻至少晚 0.2 秒")
        return self

    def to_config(self) -> RunConfig:
        return RunConfig(
            switch_after_s=self.switch_after_s,
            total_s=self.total_s,
            old_cap=self.old_cap,
            new_cap=self.new_cap,
            wait_ms=self.wait_ms,
            interval_ms=self.interval_ms,
        )


# ---------------------------------------------------------------------------
# 运行管理（演练台为单操作者场景：同一时刻只允许一个活跃演练，
# 因为转发器故障配置是全局的）
# ---------------------------------------------------------------------------


class RunManager:
    def __init__(self) -> None:
        self.runs: dict[str, ProbeRun] = {}
        self.active_id: str | None = None

    def add(self, run: ProbeRun) -> None:
        self.runs[run.id] = run
        self.active_id = run.id
        # 只保留最近 30 次，避免长期运行内存增长。
        if len(self.runs) > 30:
            for old_id in list(self.runs.keys())[:-30]:
                self.runs.pop(old_id, None)

    def get(self, run_id: str) -> ProbeRun | None:
        return self.runs.get(run_id)

    def clear_active(self, run_id: str) -> None:
        if self.active_id == run_id:
            self.active_id = None

    def summary(self) -> list[dict[str, Any]]:
        out = []
        for run in list(self.runs.values())[-15:][::-1]:
            analysis = run._analysis or {}
            out.append(
                {
                    "id": run.id,
                    "state": run.state,
                    "elapsed_ms": run.elapsed_ms(),
                    "verdict": analysis.get("verdict"),
                    "params": run.cfg.public(),
                }
            )
        return out


app = FastAPI(title="UDP 割接探测演练台", version="1.0.0")
manager = RunManager()

if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/api/health")
async def health() -> dict[str, Any]:
    return {"ok": True, "service": "udp-cutover-drill", "version": app.version}


@app.get("/api/defaults")
async def defaults() -> dict[str, Any]:
    return {
        "params": dict(DEFAULT_PARAMS),
        "old_slow": {"enabled": False, "slow_delay_ms": 950, "slow_tail_count": 3},
        "new_loss": {"enabled": False, "loss_burst_count": 3},
        "endpoints": {
            "old": {"host": FWD_OLD_HOST, "port": FWD_OLD_PORT, "ctrl": FWD_OLD_CTRL},
            "new": {"host": FWD_NEW_HOST, "port": FWD_NEW_PORT, "ctrl": FWD_NEW_CTRL},
        },
        "scenarios": {
            "baseline": {
                "label": "基线对照（无故障）",
                "params": dict(DEFAULT_PARAMS),
                "old_slow": {"enabled": False, "slow_delay_ms": 950, "slow_tail_count": 3},
                "new_loss": {"enabled": False, "loss_burst_count": 3},
            },
            "old_slow": {
                "label": "试跑：旧路慢回",
                "params": dict(DEFAULT_PARAMS),
                "old_slow": {"enabled": True, "slow_delay_ms": 950, "slow_tail_count": 3},
                "new_loss": {"enabled": False, "loss_burst_count": 3},
            },
            "new_loss": {
                "label": "试跑：新路短时丢包",
                "params": dict(DEFAULT_PARAMS),
                "old_slow": {"enabled": False, "slow_delay_ms": 950, "slow_tail_count": 3},
                "new_loss": {"enabled": True, "loss_burst_count": 3},
            },
            "combined": {
                "label": "组合：旧路慢回 + 新路丢包",
                "params": dict(DEFAULT_PARAMS),
                "old_slow": {"enabled": True, "slow_delay_ms": 950, "slow_tail_count": 3},
                "new_loss": {"enabled": True, "loss_burst_count": 3},
            },
        },
    }


@app.get("/api/runs")
async def list_runs() -> dict[str, Any]:
    return {"runs": manager.summary(), "active_id": manager.active_id}


@app.post("/api/runs", status_code=201)
async def create_run(req: RunRequest) -> dict[str, str]:
    if manager.active_id is not None:
        active = manager.get(manager.active_id)
        if active is not None and active.state == "running":
            raise HTTPException(
                status_code=409,
                detail=f"已有演练 {active.id} 正在进行，请先等待结束或取消",
            )
        manager.active_id = None

    cfg = req.to_config()
    slots = plan_slots(cfg)
    old_seqs = [s.seq for s in slots if s.path == "old"]
    new_seqs = [s.seq for s in slots if s.path == "new"]

    # 把用户选择的故障现象翻译成转发器的编号级配置（编号来自同一份排期）。
    old_fault: dict[str, Any] = {
        "latency_ms": req.old_slow.slow_delay_ms if req.old_slow.enabled else 0,
        "latency_seqs": old_seqs[-req.old_slow.slow_tail_count:]
        if req.old_slow.enabled and req.old_slow.slow_tail_count > 0
        else None,
        "drop_seqs": None,
        "drop_first_n": 0,
    }
    new_fault: dict[str, Any] = {
        "latency_ms": 0,
        "latency_seqs": None,
        "drop_seqs": new_seqs[: req.new_loss.loss_burst_count]
        if req.new_loss.enabled and req.new_loss.loss_burst_count > 0
        else None,
        "drop_first_n": 0,
    }

    try:
        await asyncio.to_thread(control.post_json, FWD_OLD_CTRL, old_fault)
        await asyncio.to_thread(control.post_json, FWD_NEW_CTRL, new_fault)
    except RuntimeError as exc:
        await asyncio.to_thread(control.reset_fault, FWD_OLD_CTRL)
        await asyncio.to_thread(control.reset_fault, FWD_NEW_CTRL)
        raise HTTPException(status_code=502, detail=str(exc)) from exc

    run = ProbeRun(
        run_id=new_run_id(),
        cfg=cfg,
        slots=slots,
        endpoints={"old": (FWD_OLD_HOST, FWD_OLD_PORT), "new": (FWD_NEW_HOST, FWD_NEW_PORT)},
    )
    # 开放本轮轮次：两路转发器只接受该轮探测建立回程路由，未登记轮次
    # （外部/旧轮伪造数据报）一律拒绝，回程状态不被异常流量污染。
    try:
        await asyncio.to_thread(control.arm_generation, FWD_OLD_CTRL, run.id)
        await asyncio.to_thread(control.arm_generation, FWD_NEW_CTRL, run.id)
    except RuntimeError as exc:
        await asyncio.to_thread(control.reset_fault, FWD_OLD_CTRL)
        await asyncio.to_thread(control.reset_fault, FWD_NEW_CTRL)
        raise HTTPException(status_code=502, detail=str(exc)) from exc

    manager.add(run)
    task = asyncio.create_task(run.execute())

    async def _reset_faults() -> None:
        # 演练结果已在 execute 的 finally 中定格；复位放在线程里做，避免阻塞循环。
        # 先显式关闭两路转发器上本轮的回程路由：旧轮回包此后一律不再转发，
        # 取消后立即重开也不会把旧轮回包记进新一轮；再复位故障配置。
        await asyncio.to_thread(control.close_generation, FWD_OLD_CTRL, run.id)
        await asyncio.to_thread(control.close_generation, FWD_NEW_CTRL, run.id)
        await asyncio.to_thread(control.reset_fault, FWD_OLD_CTRL)
        await asyncio.to_thread(control.reset_fault, FWD_NEW_CTRL)

    def _on_done(_task: asyncio.Task[None]) -> None:
        manager.clear_active(run.id)
        asyncio.create_task(_reset_faults())

    task.add_done_callback(_on_done)
    return {"id": run.id}


@app.get("/api/forwarders")
async def forwarder_status() -> dict[str, Any]:
    """两路转发器的实时回程状态（供页面核对固定开销：路由数/清理定时器数）。"""

    async def _one(label: str, base_url: str) -> dict[str, Any]:
        try:
            data = await asyncio.to_thread(control.get_json, base_url.rstrip("/") + "/stats")
            return {"name": label, "ok": True, **data}
        except RuntimeError as exc:
            return {"name": label, "ok": False, "error": str(exc)}

    old_status, new_status = await asyncio.gather(
        _one("old", FWD_OLD_CTRL),
        _one("new", FWD_NEW_CTRL),
    )
    return {"forwarders": [old_status, new_status]}


@app.get("/api/runs/{run_id}")
async def get_run(run_id: str) -> dict[str, Any]:
    run = manager.get(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"演练 {run_id} 不存在")
    return run.to_dict()


@app.post("/api/runs/{run_id}/cancel")
async def cancel_run(run_id: str) -> dict[str, Any]:
    run = manager.get(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"演练 {run_id} 不存在")
    run.request_cancel()
    return run.to_dict()


@app.get("/")
async def index() -> FileResponse:
    index_file = STATIC_DIR / "index.html"
    if not index_file.is_file():
        raise HTTPException(status_code=404, detail="index.html 缺失")
    return FileResponse(str(index_file), media_type="text/html; charset=utf-8")
