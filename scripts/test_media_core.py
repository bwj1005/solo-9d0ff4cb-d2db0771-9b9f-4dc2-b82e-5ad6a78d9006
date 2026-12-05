#!/usr/bin/env python3
"""app.media 核心台账的无网络单元核对:协议编解码、重复去重、冻结不可变、
跨轮隔离、确定性丢包判定。仅用标准库,可直接 `python3 scripts/test_media_core.py`。"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.media import (  # noqa: E402
    DIR_C2E,
    DIR_E2C,
    MediaHub,
    MediaPacket,
    parse_media,
    sim_drop,
)

FAILURES: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail and not cond else ""))
    if not cond:
        FAILURES.append(name)


def test_protocol_roundtrip() -> None:
    p = MediaPacket("mp001-0001-abc", DIR_C2E, 3, 8, 1234)
    raw = p.encode()
    q = parse_media(raw)
    check("协议编解码往返", q == p, f"got {q!r}")
    check("载荷为单行文本", raw.endswith(b"\n") and b"\n" not in raw[:-1])
    for bad in (b"", b"garbage\n", b"DMP1|r|bad|0|8|1\n", b"DMP1|r|c2e|9|8|1\n",
                b"DMP1|r|c2e|0|0|1\n", b"XXX|r|c2e|0|8|1\n"):
        check(f"非法报文被拒 {bad[:24]!r}", parse_media(bad) is None)


def test_dedup_and_freeze() -> None:
    rx = __import__("app.media", fromlist=["RxRound"]).RxRound("r1", DIR_E2C, total=5, window_ms=1000)
    for seq in (0, 1, 2):
        check(f"r1 new seq={seq}", rx.ingest(MediaPacket("r1", DIR_E2C, seq, 5, 0)) == "new")
    check("重复 seq=1 判 dup", rx.ingest(MediaPacket("r1", DIR_E2C, 1, 5, 0)) == "dup")
    check("重复 seq=1 再次 dup", rx.ingest(MediaPacket("r1", DIR_E2C, 1, 5, 0)) == "dup")
    snap = rx.freeze()
    check("冻结快照收到 3 个不同编号", snap["received_unique_count"] == 3 and snap["received_seqs"] == [0, 1, 2], str(snap))
    check("重复计数=2", snap["duplicate_count"] == 2)
    check("缺失 seq=[3,4]", snap["missing_seqs"] == [3, 4])
    frozen_json_seqs = list(snap["received_seqs"])
    # 冻结后又来旧包
    outcome = rx.ingest(MediaPacket("r1", DIR_E2C, 4, 5, 999))
    check("冻结后包判 late", outcome == "late")
    snap2 = rx.freeze()
    check("重复取快照结果不变", snap2["received_seqs"] == frozen_json_seqs and snap2["received_unique_count"] == 3)
    check("晚到审计记录 seq=4", rx.late_count == 1 and rx.late_seqs == [4], str(rx.late_seqs))
    check("快照拷贝与内部缓存隔离", snap2["received_seqs"].append(99) or rx.final_snapshot["received_seqs"] == [0, 1, 2])


def test_round_isolation_via_hub() -> None:
    async def scenario() -> None:
        hub = MediaHub(name="ut")
        hub.arm("r1", DIR_E2C, window_ms=100_000, total=4)  # 不靠定时器,手动冻结
        hub.arm("r2", DIR_E2C, window_ms=100_000, total=4)
        # r1 收齐 0..3 后冻结出结果
        for s in range(4):
            hub._ingest(MediaPacket("r1", DIR_E2C, s, 4, 0), ("127.0.0.1", 9))
        r1 = hub.snapshot("r1", DIR_E2C)
        check("r1 结果 4/4", r1["received_seqs"] == [0, 1, 2, 3])
        # r2 开始收自己的 0..3;与此同时 r1 的一个晚到包(同 seq 号!)到达
        for s in range(4):
            hub._ingest(MediaPacket("r2", DIR_E2C, s, 4, 0), ("127.0.0.1", 9))
        hub._ingest(MediaPacket("r1", DIR_E2C, 0, 4, 0), ("127.0.0.1", 9))  # r1 晚到
        r2 = hub.snapshot("r2", DIR_E2C)
        r1_after = hub.snapshot("r1", DIR_E2C)
        check("r2 只含 r2 自己的包(编号虽重复也不串轮)", r2["received_seqs"] == [0, 1, 2, 3], str(r2))
        check("r1 已出结果不被晚到包改动", r1_after["received_seqs"] == [0, 1, 2, 3])
        audit = hub.late_audit("r1")[DIR_E2C]
        check("r1 晚到进审计而非结果", audit["late_count"] == 1 and audit["late_seqs"] == [0], str(audit))
        # 无武装轮次的包进 stray
        hub._ingest(MediaPacket("r-unknown", DIR_C2E, 0, 1, 0), ("127.0.0.1", 9))
        check("未知轮次包记 stray", len(hub.stray) == 1 and hub.stray[0]["round_id"] == "r-unknown")

    asyncio.run(scenario())


def test_sim_drop_deterministic() -> None:
    check("pct=0 不丢", all(not sim_drop(s, 0) for s in range(100)))
    check("pct=100 全丢(单向全丢)", all(sim_drop(s, 100) for s in range(100)))
    a = [sim_drop(s, 50) for s in range(20)]
    b = [sim_drop(s, 50) for s in range(20)]
    check("同 seq 判定可复现", a == b)
    dropped = [s for s in range(20) if sim_drop(s, 50)]
    check("pct=50 确定性丢约一半", 5 <= len(dropped) <= 15, f"dropped={dropped}")


if __name__ == "__main__":
    test_protocol_roundtrip()
    test_dedup_and_freeze()
    test_round_isolation_via_hub()
    test_sim_drop_deterministic()
    if FAILURES:
        print(f"\n{len(FAILURES)} 项失败: {FAILURES}")
        sys.exit(1)
    print("\n全部核心台账核对通过 ✅")
