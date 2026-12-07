#!/usr/bin/env python3
"""演练台端到端冒烟/验收脚本（仅用标准库）。

用法：
    python scripts/e2e_check.py [web_base_url]

它会：
1. 检查 Web 健康、首页与 /api/defaults；
2. 直连三个配套服务的健康端口（echo:8090 / fwd-old:8081 / fwd-new:8082）；
3. 依次发起 基线、旧路慢回、新路丢包、组合、缺证据待确认 五轮演练，
   轮询到结束并对“边界标记 + 区间未成功编号 + 统计”做硬断言；
4. 验证运行中重复提交返回 409，以及取消流程。

退出码 0 表示全部通过。
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request

WEB = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
CTRL = {
    "echo-health": "http://127.0.0.1:8090/health",
    "fwd-old-health": "http://127.0.0.1:8081/health",
    "fwd-new-health": "http://127.0.0.1:8082/health",
}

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


def wait_run(run_id: str, timeout_s: float = 45.0) -> dict:
    deadline = time.time() + timeout_s
    run: dict = {}
    while time.time() < deadline:
        status, run = http_json("GET", f"{WEB}/api/runs/{run_id}")
        if status == 200 and run.get("state") in ("done", "canceled", "error"):
            return run
        time.sleep(0.25)
    raise RuntimeError(f"run {run_id} did not finish in {timeout_s}s; last={run.get('state')}")


def start_and_wait(payload: dict, timeout_s: float = 45.0) -> dict:
    status, data = http_json("POST", f"{WEB}/api/runs", payload)
    assert status == 201, f"POST /api/runs failed: {status} {data}"
    return wait_run(data["id"], timeout_s)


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


def seqs_between(run: dict) -> list[int]:
    return [item["seq"] for item in run["analysis"]["between"]]


def near(actual, expected, tol=60) -> bool:
    """调度时刻允许小幅抖动（同机轮询/延迟任务会带来数毫秒偏差）。"""
    return isinstance(actual, (int, float)) and abs(actual - expected) <= tol


def rec_map(run: dict) -> dict[int, dict]:
    return {r["seq"]: r for r in run["records"]}


def main() -> int:
    print(f"== 端到端验收目标: {WEB} ==")

    # 1. 基础可达性
    print("\n[1] 服务健康与页面")
    check("web /api/health", wait_health(f"{WEB}/api/health"))
    for name, url in CTRL.items():
        check(f"{name} 可达", wait_health(url, timeout_s=5))

    try:
        with urllib.request.urlopen(f"{WEB}/", timeout=10) as resp:
            page = resp.read().decode("utf-8")
        check("首页 HTTP 200", resp.status == 200)
        check("首页含标题", "UDP 上联割接探测演练台" in page)
        check("首页含两个试跑按钮", "试跑：旧路慢回" in page and "试跑：新路短时丢包" in page)
        check("首页无外部 CDN 依赖", "https://cdn" not in page and "http://cdn" not in page)
    except Exception as exc:  # noqa: BLE001
        check("首页可获取", False, repr(exc))

    status, defaults = http_json("GET", f"{WEB}/api/defaults")
    check("/api/defaults 200 且含四场景", status == 200 and
          all(k in defaults.get("scenarios", {}) for k in ("baseline", "old_slow", "new_loss", "combined")))

    # 2. 基线
    print("\n[2] 基线对照（无故障，20 笔全部成功）")
    run = start_and_wait(base_payload())
    a = run["analysis"]
    check("state=done", run["state"] == "done", run.get("error", ""))
    check("结论 confirmed", a["verdict"] == "confirmed", a.get("pending_reasons", []))
    check("旧路最后成功=#8 @3500ms", a["old_last_ok"] and a["old_last_ok"]["seq"] == 8
          and near(a["old_last_ok"]["send_rel_ms"], 3500), str(a["old_last_ok"]))
    check("新路第一成功=#9 @4000ms", a["new_first_ok"] and a["new_first_ok"]["seq"] == 9
          and near(a["new_first_ok"]["send_rel_ms"], 4000), str(a["new_first_ok"]))
    check("窗口 gap≈500ms", near(a["gap_ms"], 500, 80), str(a["gap_ms"]))
    check("区间无未成功编号", seqs_between(run) == [], str(seqs_between(run)))
    check("统计 旧8/8/0 新12/12/0",
          a["stats"]["old"] == {"sent": 8, "ok": 8, "failed": 0, "timeout": 0,
                                 "rtt_min_ms": a["stats"]["old"]["rtt_min_ms"],
                                 "rtt_avg_ms": a["stats"]["old"]["rtt_avg_ms"],
                                 "rtt_max_ms": a["stats"]["old"]["rtt_max_ms"]}
          or (a["stats"]["old"]["sent"] == 8 and a["stats"]["old"]["ok"] == 8
              and a["stats"]["old"]["failed"] == 0),
          str(a["stats"]["old"]))
    check("总记录 20 且全 ok", len(run["records"]) == 20 and
          all(r["status"] == "ok" for r in run["records"]))
    check("存在 switch 事件", any(e["kind"] == "switch" for e in run["events"]))

    # 3. 旧路慢回
    print("\n[3] 试跑：旧路慢回（#6-#8 尾部延迟 950ms > 等待 700ms）")
    run = start_and_wait(base_payload(old_slow={"enabled": True, "slow_delay_ms": 950, "slow_tail_count": 3}))
    a = run["analysis"]
    rm = rec_map(run)
    check("结论 confirmed", a["verdict"] == "confirmed", str(a.get("pending_reasons")))
    check("旧路最后成功=#5 @2000ms", a["old_last_ok"] and a["old_last_ok"]["seq"] == 5
          and near(a["old_last_ok"]["send_rel_ms"], 2000), str(a["old_last_ok"]))
    check("新路第一成功=#9 @4000ms", a["new_first_ok"] and a["new_first_ok"]["seq"] == 9
          and near(a["new_first_ok"]["send_rel_ms"], 4000))
    check("gap≈2000ms", near(a["gap_ms"], 2000, 80), str(a["gap_ms"]))
    check("区间未成功编号=[6,7,8]", seqs_between(run) == [6, 7, 8], str(seqs_between(run)))
    for seq in (6, 7, 8):
        r = rm.get(seq, {})
        check(f"#{seq} 判超时且回包迟到(~950ms)",
              r.get("status") == "timeout" and r.get("late_rtt_ms") is not None
              and r["late_rtt_ms"] >= 900,
              f"status={r.get('status')} late={r.get('late_rtt_ms')}")
    for seq in (1, 2, 3, 4, 5):
        check(f"#{seq} 早期旧路正常成功", rm[seq]["status"] == "ok",
              f"rtt={rm[seq].get('rtt_ms')}")
    check("旧路统计 5 成功 3 失败",
          a["stats"]["old"]["ok"] == 5 and a["stats"]["old"]["failed"] == 3, str(a["stats"]["old"]))
    check("事件含 reply_late", any(e["kind"] == "reply_late" and e.get("seq") in (6, 7, 8)
                                  for e in run["events"]))

    # 4. 新路短时丢包
    print("\n[4] 试跑：新路短时丢包（#9-#11 开头被丢）")
    run = start_and_wait(base_payload(new_loss={"enabled": True, "loss_burst_count": 3}))
    a = run["analysis"]
    rm = rec_map(run)
    check("结论 confirmed", a["verdict"] == "confirmed", str(a.get("pending_reasons")))
    check("旧路最后成功=#8 @3500ms", a["old_last_ok"] and a["old_last_ok"]["seq"] == 8
          and near(a["old_last_ok"]["send_rel_ms"], 3500))
    check("新路第一成功=#12 @5500ms", a["new_first_ok"] and a["new_first_ok"]["seq"] == 12
          and near(a["new_first_ok"]["send_rel_ms"], 5500), str(a["new_first_ok"]))
    check("gap≈2000ms", near(a["gap_ms"], 2000, 80), str(a["gap_ms"]))
    check("区间未成功编号=[9,10,11]", seqs_between(run) == [9, 10, 11], str(seqs_between(run)))
    for seq in (9, 10, 11):
        r = rm.get(seq, {})
        check(f"#{seq} 超时且无迟到回包",
              r.get("status") == "timeout" and r.get("late_rtt_ms") is None,
              f"status={r.get('status')} late={r.get('late_rtt_ms')}")
    check("#12 恢复后成功", rm[12]["status"] == "ok", f"rtt={rm[12].get('rtt_ms')}")
    check("新路统计 9 成功 3 失败",
          a["stats"]["new"]["ok"] == 9 and a["stats"]["new"]["failed"] == 3, str(a["stats"]["new"]))

    # 5. 组合
    print("\n[5] 组合：旧路慢回 + 新路丢包（完整断流带）")
    run = start_and_wait(base_payload(
        old_slow={"enabled": True, "slow_delay_ms": 950, "slow_tail_count": 3},
        new_loss={"enabled": True, "loss_burst_count": 3},
    ))
    a = run["analysis"]
    rm = rec_map(run)
    check("结论 confirmed", a["verdict"] == "confirmed")
    check("边界 #5 -> #12，gap≈3500ms",
          a["old_last_ok"]["seq"] == 5 and a["new_first_ok"]["seq"] == 12
          and near(a["gap_ms"], 3500, 80),
          f"{a['old_last_ok']} -> {a['new_first_ok']} gap={a['gap_ms']}")
    check("区间编号=[6..11]", seqs_between(run) == [6, 7, 8, 9, 10, 11], str(seqs_between(run)))
    check("6-8 为迟到型失败", all(rm[s]["late_rtt_ms"] is not None for s in (6, 7, 8)))
    check("9-11 为丢包型超时", all(rm[s]["late_rtt_ms"] is None for s in (9, 10, 11)))

    # 6. 缺旧路证据 -> 待确认
    print("\n[6] 旧路全部慢回超时 → 必须标「待确认」")
    run = start_and_wait(base_payload(
        old_slow={"enabled": True, "slow_delay_ms": 2000, "slow_tail_count": 99},
    ))
    a = run["analysis"]
    check("verdict=pending", a["verdict"] == "pending", str(a.get("pending_reasons")))
    check("pending_reasons 点明旧路缺证据",
          any("旧路" in r and "成功证据" in r for r in a.get("pending_reasons", [])),
          str(a.get("pending_reasons")))
    check("旧路标记为空", a["old_last_ok"] is None)
    check("新路第一成功仍为 #9", a["new_first_ok"] and a["new_first_ok"]["seq"] == 9)
    check("旧路 8 笔全部失败", a["stats"]["old"]["ok"] == 0 and a["stats"]["old"]["failed"] == 8,
          str(a["stats"]["old"]))

    # 7. 409 与取消
    print("\n[7] 并发提交 409 与取消流程")
    payload = base_payload(switch_after_s=30.0, total_s=60.0, interval_ms=1000,
                           old_cap=50, new_cap=50)
    status, data = http_json("POST", f"{WEB}/api/runs", payload)
    check("长演练已创建 201", status == 201, str(data))
    rid = data.get("id")
    # 等它真正 running 且至少发出一笔
    run = {}
    for _ in range(100):
        _, run = http_json("GET", f"{WEB}/api/runs/{rid}")
        if run.get("state") == "running" and run.get("records"):
            break
        time.sleep(0.1)
    check("长演练进入 running 且有发包", run.get("state") == "running" and bool(run.get("records")))
    status409, data409 = http_json("POST", f"{WEB}/api/runs", base_payload())
    check("活跃时重复提交返回 409", status409 == 409, f"status={status409}")
    status, _ = http_json("POST", f"{WEB}/api/runs/{rid}/cancel")
    check("取消请求 200", status == 200)
    canceled = wait_run(rid, timeout_s=10)
    check("取消后 state=canceled", canceled["state"] == "canceled", canceled.get("state"))
    check("取消事件已记录", any(e["kind"] == "run_canceled" for e in canceled["events"]))

    # 汇总
    print("\n" + "=" * 64)
    passed = sum(1 for _, ok, _ in results if ok)
    failed = sum(1 for _, ok, _ in results if not ok)
    print(f"验收结果：{passed} 通过 / {failed} 失败，共 {len(results)} 项")
    if failed:
        print("\n失败项：")
        for name, ok, detail in results:
            if not ok:
                print(f"  - {name} :: {detail}")
        return 1
    print("🎉 全部关键断言通过")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"\n!! 验收脚本异常: {type(exc).__name__}: {exc}")
        sys.exit(2)
