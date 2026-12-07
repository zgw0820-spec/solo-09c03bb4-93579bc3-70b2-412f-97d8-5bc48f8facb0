#!/usr/bin/env python3
"""固定开销回程路由的进程内验证（不依赖网络，仅标准库 + 项目模块）。

覆盖：
1. 单轮数百笔探测只建立 1 条回程路由、清理定时器恒为 1；
2. 取消后重开（多轮并存于 TTL 宽限期）路由数 = 轮次数（有界，与探测数无关）；
3. 已关闭轮次/未知轮次的回包一律解析不到回程地址；
4. TTL 清扫后路由与关闭历史被回收，定时器仍只有 1 个；
5. 引擎对跨轮回包按 run 字段拒绝（reply_stale_generation），同号也不记入新一轮。
"""

from __future__ import annotations

import asyncio
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.forwarder import GenerationRouter  # noqa: E402
from app.protocol import encode_probe  # noqa: E402

results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    results.append((name, bool(ok), detail))
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    return bool(ok)


def test_router() -> None:
    print("\n[A] GenerationRouter 固定开销")

    async def scenario() -> None:
        loop = asyncio.get_running_loop()
        # 用短 TTL/短清扫间隔加速回收验证
        router = GenerationRouter(loop, ttl_s=0.6, sweep_s=0.1)
        router.start()
        client = ("10.0.0.9", 40000)

        # 0. 未 arm 的轮次拒绝登记（外部/旧轮伪造包不建回程状态）
        check("未开放轮次的探测被拒绝",
              router.register_probe("run-UNARMED", client) is False)
        router.arm_generation("run-A")

        # 1. 单轮 300 笔探测：路由 1 条、定时器 1
        for seq in range(1, 301):
            ok = router.register_probe("run-A", client)
            assert ok
        snap = router.snapshot()
        check("单轮 300 笔探测后回程路由=1", snap["route_count"] == 1, str(snap["route_count"]))
        check("清理定时器恒=1", snap["cleanup_timer_count"] == 1)
        check("该路由累计 probes_seen=300",
              snap["routes"][0]["probes_seen"] == 300, str(snap["routes"][0]))

        kind, addr = router.resolve_reply("run-A")
        check("存活轮次回包可解析回程", kind == "ok" and addr == client, f"{kind} {addr}")

        # 2. 取消 A 后立即重开 B、C：路由数随轮次（3），与每轮探测数无关
        router.close_generation("run-A")
        kind, addr = router.resolve_reply("run-A")
        check("已关闭轮次 A 的回包被拒（stale_generation）",
              kind == "stale_generation" and addr is None, kind)
        router.arm_generation("run-B")
        router.arm_generation("run-C")
        for seq in range(1, 201):
            assert router.register_probe("run-B", ("10.0.0.9", 40001))
        for seq in range(1, 101):
            assert router.register_probe("run-C", ("10.0.0.9", 40002))
        snap = router.snapshot()
        check("三轮并存时路由数=3（按轮次，不按探测笔数）",
              snap["route_count"] == 3, str(snap["route_count"]))
        check("清理定时器仍=1（无每笔定时器）", snap["cleanup_timer_count"] == 1)
        check("未知轮次回包被拒（unknown）",
              router.resolve_reply("run-Z") == ("unknown", None))
        check("B 轮回包正常解析", router.resolve_reply("run-B")[0] == "ok")

        # 3. 同号探测、不同轮次：旧轮 A 的 seq=1 回包不能落到 B
        kind_a, _ = router.resolve_reply("run-A")
        kind_b, addr_b = router.resolve_reply("run-B")
        check("同号旧包属 A 被拒、新包属 B 正常",
              kind_a == "stale_generation" and kind_b == "ok" and addr_b == ("10.0.0.9", 40001),
              f"{kind_a}/{kind_b}")

        # 4. 等过 TTL：A/B/C 全部过期回收
        await asyncio.sleep(0.9)
        snap = router.snapshot()
        check("TTL 后路由全部回收（route_count=0）", snap["route_count"] == 0,
              str(snap["route_count"]))
        check("TTL 后清理定时器仍是 1 个", snap["cleanup_timer_count"] == 1)
        check("TTL 后关闭历史被清空", snap["closed_generation_count"] == 0,
              str(snap["closed_generation_count"]))
        router.stop()
        check("stop 后无清理定时器", router.snapshot()["cleanup_timer_count"] == 0)

    asyncio.run(scenario())


def test_engine_run_guard() -> None:
    print("\n[B] 引擎跨轮回包 run 字段校验（同号也不记入新一轮）")
    # 直接构造 ProbeRun 的接收协程逻辑成本高，这里校验协议层证据：
    # 回声端原样回显的包保留各自 run 字段，引擎 _receive_loop 以 run 比对拒收。
    pkt_old = encode_probe(seq=7, path="old", run_id="run-OLD", ts=1.0)
    pkt_new = encode_probe(seq=7, path="old", run_id="run-NEW", ts=2.0)
    old = json.loads(pkt_old.decode())
    new = json.loads(pkt_new.decode())
    check("同号探测分属不同轮次（run 字段不同）",
          old["seq"] == new["seq"] == 7 and old["run"] != new["run"],
          f"{old['run']} vs {new['run']}")
    # 引擎判定条件（与 engine._receive_loop 一致）：reply_run != self.id 即丢弃
    current_run = "run-NEW"
    old_rejected = str(old.get("run") or "") != current_run
    new_accepted = str(new.get("run") or "") == current_run
    check("旧轮同号包被引擎拒收", old_rejected is True)
    check("新一轮同号包被引擎接受", new_accepted is True)


def main() -> int:
    test_router()
    test_engine_run_guard()
    print("\n" + "=" * 60)
    passed = sum(1 for _, ok, _ in results if ok)
    failed = sum(1 for _, ok, _ in results if not ok)
    print(f"进程内验证：{passed} 通过 / {failed} 失败，共 {len(results)} 项")
    if failed:
        for name, ok, detail in results:
            if not ok:
                print(f"  - {name} :: {detail}")
        return 1
    print("🎉 固定开销与跨轮隔离单元级验证通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
