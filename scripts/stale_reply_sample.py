#!/usr/bin/env python3
"""固定开销回程路由 + 跨轮次旧包隔离 的本地样例（仅用标准库）。

前置：先启动整套服务
    Docker Compose：docker compose up --build -d
        然后：docker compose --profile sample run --rm stale-sample
    本机裸进程：  bash scripts/serve_stack.sh（另开终端执行本脚本）

它通过 web 的演练 API 与回声端/转发器控制面完成三件事：

1. 高未回量压力核对：让回声端扣住一整轮探测包（模拟回声端停答），
   一轮发出 40 笔探测后断言：两路转发器的「回程路由数」与「清理定时器数」
   都不随未回探测数增长（清理定时器恒为 1；每路回程路由只按轮次计，
   数量与探测笔数无关，稳态为 1，宽限期内最多叠加少量近期轮次）。
2. 跨轮次旧包隔离（题目指定场景）：第一轮只扣 #1 一个包，第一轮结算后
   立即重开第二轮；回声端在第二轮发出**同号 #1 探测**后才把第一轮旧包
   补发。断言旧包带着旧轮次号被转发器记为 stale_generation 丢弃、引擎
   不参与判定；第二轮 20 笔探测全部按原时限正常成功。
3. 复位后再跑一轮基线，证明取消/异常后可直接重开、链路恢复。

退出码 0 表示全部通过。
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

WEB = os.environ.get("WEB_BASE", "http://127.0.0.1:8000")
ECHO_CTRL = os.environ.get("ECHO_CTRL", "http://127.0.0.1:8091")
FWD = {
    "old": os.environ.get("FWD_OLD_CTRL", "http://127.0.0.1:8081"),
    "new": os.environ.get("FWD_NEW_CTRL", "http://127.0.0.1:8082"),
}
# 路由 TTL 宽限期（30s）内允许并存的近期轮次上限；只与“近期轮次数”有关，
# 与每轮探测笔数/未回探测数无关，属有界常量。这里取一个明显宽松的上界。
ROUTE_BOUND = 12

results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    results.append((name, bool(ok), detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    return bool(ok)


def http_json(method: str, url: str, body: dict | None = None, timeout: float = 10):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url, data=data,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", "replace")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"_raw": raw}


def wait_health(url: str, timeout_s: float = 30.0) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            status, _ = http_json("GET", url, timeout=3)
            if status == 200:
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


def wait_run(run_id: str, timeout_s: float = 60.0) -> dict:
    deadline = time.time() + timeout_s
    run: dict = {}
    while time.time() < deadline:
        status, run = http_json("GET", f"{WEB}/api/runs/{run_id}")
        if status == 200 and run.get("state") in ("done", "canceled", "error"):
            return run
        time.sleep(0.25)
    raise RuntimeError(f"run {run_id} did not finish in {timeout_s}s; last={run.get('state')}")


def start_run(payload: dict) -> str:
    status, data = http_json("POST", f"{WEB}/api/runs", payload)
    assert status == 201, f"POST /api/runs failed: {status} {data}"
    return data["id"]


def fwd_snapshot() -> dict[str, dict]:
    out = {}
    for name, base in FWD.items():
        status, data = http_json("GET", base + "/stats")
        assert status == 200, f"{name} /stats failed: {status}"
        out[name] = data
    return out


def base_payload(**overrides) -> dict:
    p = {
        "switch_after_s": 4.0,
        "total_s": 12.0,
        "old_cap": 12,
        "new_cap": 12,
        "wait_ms": 700,
        "interval_ms": 500,
        "old_slow": {"enabled": False, "slow_delay_ms": 950, "slow_tail_count": 3},
        "new_loss": {"enabled": False, "loss_burst_count": 3},
    }
    p.update(overrides)
    return p


def assert_fixed_overhead(tag: str, snaps: dict[str, dict]) -> None:
    """核对两路转发器的回程状态/清理定时器为固定开销。"""
    for name, data in snaps.items():
        router = data.get("router", {})
        rc = router.get("route_count")
        tc = router.get("cleanup_timer_count")
        check(f"[{tag}] fwd-{name} 清理定时器恒为 1（实际 {tc}）", tc == 1, str(router))
        check(
            f"[{tag}] fwd-{name} 回程路由数只按轮次有界 ≤{ROUTE_BOUND}（实际 {rc}，"
            f"与未回探测数无关）",
            isinstance(rc, int) and rc <= ROUTE_BOUND,
            str([r["run"] for r in router.get("routes", [])]),
        )


def main() -> int:
    print(f"== 固定开销回程 + 跨轮次旧包隔离样例: web={WEB} ==")

    print("\n[0] 服务可达性")
    check("web 健康", wait_health(f"{WEB}/api/health"))
    check("echo 控制面可达", wait_health(f"{ECHO_CTRL}/health", timeout_s=5))
    for name, base in FWD.items():
        check(f"fwd-{name} 可达", wait_health(base + "/health", timeout_s=5))

    # 清理上一次样例可能残留的扣包配置
    http_json("POST", f"{ECHO_CTRL}/reset")

    # ------------------------------------------------------------------
    # 1. 高未回量压力：回声端停答（扣住全部包），路由/定时器不得随未回数增长
    #    时序：切换 6s、总时长 16s、间隔 500ms
    #    旧路窗口 [0,6) 可发 12 笔；新路窗口 [6,16) 可发 20 笔 -> 共 32 笔
    # ------------------------------------------------------------------
    print("\n[1] 回声端停答压力：一轮 32 笔探测全部被扣（hold_all）")
    status, _ = http_json("POST", f"{ECHO_CTRL}/hold", {"hold_all": True, "seqs": []})
    check("回声端进入 hold_all", status == 200)

    stress_payload = base_payload(
        switch_after_s=6.0, total_s=16.0, interval_ms=500,
        old_cap=12, new_cap=20,
    )
    rid1 = start_run(stress_payload)

    # 等发包进行到一半，采集一次“进行中”快照
    mid: dict[str, dict] = {}
    deadline = time.time() + 9
    while time.time() < deadline:
        _, run = http_json("GET", f"{WEB}/api/runs/{rid1}")
        if len(run.get("records", [])) >= 16:
            mid = fwd_snapshot()
            break
        time.sleep(0.3)
    check("压力轮进行中已发出 ≥16 笔", bool(mid), f"records={len(run.get('records', []))}")
    if mid:
        assert_fixed_overhead("压力轮进行中", mid)

    run1 = wait_run(rid1)
    sent1 = len(run1["records"])
    check("压力轮发送 32 笔", sent1 == 32, f"actual={sent1}")
    check("压力轮全部未成功（回声端停答）",
          all(r["status"] in ("timeout", "canceled") for r in run1["records"])
          and not any(r["status"] == "ok" for r in run1["records"]),
          f"ok={sum(1 for r in run1['records'] if r['status'] == 'ok')}")
    end_snap = fwd_snapshot()
    assert_fixed_overhead("压力轮结束", end_snap)
    # 关键核对：该轮每条路径只有 1 条路由，但累计了该路径全部探测笔数
    for name, data in end_snap.items():
        routes = [r for r in data["router"]["routes"] if r["run"] == rid1]
        check(f"[压力轮结束] fwd-{name} 本轮仅 1 条路由承载全部该路探测",
              len(routes) == 1 and routes[0]["probes_seen"] >= 12,
              f"routes={json.dumps(routes, ensure_ascii=False)}")

    _, echo_health = http_json("GET", f"{ECHO_CTRL}/health")
    held_total = echo_health.get("hold", {}).get("held_total", 0)
    check(f"回声端扣留包数量可观（held_total={held_total}，≥30）", held_total >= 30,
          str(echo_health.get("hold")))

    # ------------------------------------------------------------------
    # 2. 题目指定场景：第一轮只扣 #1；第二轮发出同号 #1 后旧包才返回
    # ------------------------------------------------------------------
    print("\n[2] 第一轮仅扣 #1，第二轮同号 #1 发出后回声端补发旧包")
    # 切换为“只扣 seq=1”：第一轮的 #1 继续扣留，其余包正常回显；
    # 第二轮 #1 到达时回声端先补发第一轮旧 #1，再正常回显本轮新 #1。
    status, _ = http_json("POST", f"{ECHO_CTRL}/hold", {"hold_all": False, "seqs": [1]})
    check("回声端切换为仅扣 seq=1", status == 200)

    rid2 = start_run(base_payload())
    run2 = wait_run(rid2)
    check("第二轮正常结束 state=done", run2["state"] == "done", run2.get("state"))
    check("第二轮结论 confirmed（新探测按原时限结算，未受旧包影响）",
          run2["analysis"]["verdict"] == "confirmed",
          str(run2["analysis"].get("pending_reasons")))
    ok2 = sum(1 for r in run2["records"] if r["status"] == "ok")
    check(f"第二轮 20 笔全部 ok（实际 ok={ok2}）", ok2 == 20,
          f"records={len(run2['records'])} ok={ok2}")
    check("第二轮无 reply_unknown（旧包未被当成未知/本轮回包）",
          all(e["kind"] != "reply_unknown" for e in run2["events"]))

    snaps2 = fwd_snapshot()
    assert_fixed_overhead("第二轮", snaps2)
    # seq=1 是旧路探测，同号补发的旧 #1 只可能到达 fwd-old，因此这里强制
    # 核对 fwd-old 把它计为 stale_generation；fwd-new 的跨轮旧包在第 3 步
    # 手动补发压力轮残留时才会到达，随后单独核对。
    stale_old = snaps2["old"]["stats"].get("stale_generation_replies", 0)
    check("[第二轮] fwd-old 把同号旧 #1 回包计为 stale_generation 并丢弃（>0）",
          stale_old > 0, f"stale_generation_replies={stale_old}")
    check("[第二轮] 引擎侧第二轮无任何外轮/未知回包参与判定",
          all(e["kind"] not in ("reply_unknown", "reply_stale_generation")
              for e in run2["events"]),
          "事件中无外轮回包记录")

    # 回声端视角：必须出现“同号探测再次到达 seq=1”后补发旧轮包的日志证据
    _, echo_h = http_json("GET", f"{ECHO_CTRL}/health")
    check("回声端 held_released 计数增长（旧包已在同号探测后补发）",
          echo_h.get("held_released", 0) > 0, str({k: echo_h.get(k) for k in
          ("held", "held_released", "held_dropped_overflow")}))

    # ------------------------------------------------------------------
    # 3. 复位扣包 + 基线复跑：取消/异常后可直接重开，链路恢复
    # ------------------------------------------------------------------
    print("\n[3] 复位回声端扣包后再跑基线，验证可直接重开")
    status, rel = http_json("POST", f"{ECHO_CTRL}/release")
    check("手动补发残留扣留包成功", status == 200, str(rel))
    # 手动补发会把压力轮（已关闭轮次）的旧包送到两路转发器，它们必须全部
    # 按 stale_generation 丢弃；尤其验证新路 fwd-new 的跨轮丢弃也生效。
    snaps_rel = fwd_snapshot()
    for name, data in snaps_rel.items():
        stale = data["stats"].get("stale_generation_replies", 0)
        check(f"[补发残留] fwd-{name} 跨轮旧包全部 stale 丢弃（累计 {stale}>0）",
              stale > 0, f"stale_generation_replies={stale}")
    status, _ = http_json("POST", f"{ECHO_CTRL}/reset")
    check("回声端扣包复位（hold 关闭）", status == 200)
    rid3 = start_run(base_payload())
    run3 = wait_run(rid3)
    check("基线轮 state=done", run3["state"] == "done")
    check("基线轮 20/20 成功",
          len(run3["records"]) == 20 and all(r["status"] == "ok" for r in run3["records"]))
    check("基线轮结论 confirmed", run3["analysis"]["verdict"] == "confirmed")
    assert_fixed_overhead("基线轮", fwd_snapshot())

    # 汇总
    print("\n" + "=" * 64)
    passed = sum(1 for _, ok, _ in results if ok)
    failed = sum(1 for _, ok, _ in results if not ok)
    print(f"样例结果：{passed} 通过 / {failed} 失败，共 {len(results)} 项")
    if failed:
        print("\n失败项：")
        for name, ok, detail in results:
            if not ok:
                print(f"  - {name} :: {detail}")
        return 1
    print("🎉 固定开销回程与跨轮次旧包隔离全部验证通过")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"\n!! 样例脚本异常: {type(exc).__name__}: {exc}")
        raise
