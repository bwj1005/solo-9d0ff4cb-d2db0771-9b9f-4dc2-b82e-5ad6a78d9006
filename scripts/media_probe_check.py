#!/usr/bin/env python3
"""媒体路径探测端到端试跑(仅标准库):

  0. 复位 + 建立一通真实 SIP 呼叫(ext-a 接通),拿到呼叫编号;
  A. 单向全丢:ext-a 按方向把 c2e(控制器→分机)丢包率设 100% →
     c2e 必须给出"实发 N / 时限内收 0"的完整实测;e2c 必须仍实测全收;
  B. 跨轮迟到:打开双向延迟(c2e 1200ms / e2c 1500ms),R1 用短窗口(500ms)
     立即接 R2 用长窗口(2500ms) → R1 结果冻结为 0 收且不再变;R1 晚到包
     落入 R1 自己的 late 审计(控制器侧 e2c、分机侧 c2e 各 6 个),
     R2 收齐自己的 6 包,不被上一轮污染;
  C. 未知标记:关闭分机媒体探测开关 → 两轮?不,一轮探测的两个方向都标 unknown;
     恢复开关与旋钮后再探,两向恢复实测全收。

用法: BASE=http://127.0.0.1:8000 python3 scripts/media_probe_check.py
退出码 0=全部断言通过。
"""
from __future__ import annotations

import json
import os
import socket
import sys
import threading
import time
import urllib.error
import urllib.request

BASE = os.environ.get("BASE", "http://127.0.0.1:8000").rstrip("/")
EXT_A_BASE = os.environ.get("EXT_A_BASE", "http://127.0.0.1:8001").rstrip("/")

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: object = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  [PASS] {name}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} — {detail}")


def req(method: str, path: str, body: dict | None = None, base: str = BASE, timeout: float = 20.0):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            raw = resp.read().decode()
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode()
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"_raw": raw}


def cfg_ext_a(cfg: dict) -> dict:
    st, body = req("POST", "/extensions/ext-a/config", cfg)
    assert st == 200, f"config ext-a 失败 {st}: {body}"
    return body


def probe(call_id: str, **over) -> dict:
    body = {"packets": 8, "interval_ms": 20, "window_ms": 1000, "settle_ms": 300, "note": ""}
    body.update(over)
    st, res = req("POST", f"/calls/{call_id}/media-probe", body, timeout=30)
    assert st == 200, f"probe HTTP {st}: {json.dumps(res, ensure_ascii=False)[:500]}"
    return res


def dirs(res: dict) -> dict:
    return res["directions"]


def brief_block(b: dict) -> dict:
    return {
        "status": b.get("status"), "verdict": b.get("verdict"),
        "sent_count": (b.get("sent") or {}).get("count"),
        "sent_seqs": (b.get("sent") or {}).get("seqs"),
        "recv_unique": (b.get("received") or {}).get("unique_count"),
        "recv_seqs": (b.get("received") or {}).get("seqs"),
        "dup": (b.get("received") or {}).get("duplicate_count"),
        "loss": b.get("loss"),
        "missing_records": b.get("missing_records"),
        "reason": b.get("unknown_reason"),
        "summary": b.get("summary"),
    }


def main() -> int:
    print(f"== 媒体探测端到端试跑 BASE={BASE} EXT_A={EXT_A_BASE} ==")

    # 0) /docs 与 openapi 新路径
    st, spec = req("GET", "/openapi.json")
    paths = set(spec.get("paths", {}))
    check("OpenAPI 含 POST /calls/{call_id}/media-probe",
          "/calls/{call_id}/media-probe" in paths, sorted(p for p in paths if "media" in p))
    try:
        with urllib.request.urlopen(BASE + "/docs", timeout=5) as resp:
            docs_html = resp.read().decode("utf-8", "replace")
        check("/docs 页面可打开", resp.status == 200 and "swagger" in docs_html.lower() or "FastAPI" in docs_html)
    except Exception as exc:  # noqa: BLE001
        check("/docs 页面可打开", False, exc)

    # 清场 + 快速接通 ext-a
    req("POST", "/reset")
    cfg_ext_a({
        "answer_delay_ms": 200, "ok_retransmits": 0, "cancel_race_window_ms": 0,
        "media_loss_c2e_pct": 0, "media_loss_e2c_pct": 0,
        "media_delay_c2e_ms": 0, "media_delay_e2c_ms": 0,
        "media_probe_enabled": True,
    })
    req("POST", "/extensions/ext-b/config", {"answer_delay_ms": 300, "ok_retransmits": 0})
    st, call = req("POST", "/calls", {"stagger_ms": 0, "timeout_ms": 5000, "settle_ms": 100,
                                      "note": "media-check-base"})
    assert st == 200 and call.get("winner") == "ext-a", f"建立呼叫失败: {st} {json.dumps(call, ensure_ascii=False)[:400]}"
    call_id = call["call_id"]
    print(f"  呼叫已接通: {call_id} winner={call['winner']}")
    check("真实 SIP 呼叫接通 ext-a(探测前提)", call["winner"] == "ext-a")

    # ---------- 场景 A:单向全丢(c2e=100% 丢) ----------
    print("\n== 场景 A:ext-a 按方向模拟 c2e 全丢(media_loss_c2e_pct=100) ==")
    cfg_ext_a({"media_loss_c2e_pct": 100})
    a = probe(call_id, packets=8, interval_ms=20, window_ms=800, settle_ms=300, note="A-one-way-total-loss")
    c2e, e2c = dirs(a)["controller_to_extension"], dirs(a)["extension_to_controller"]
    print("  A.c2e:", json.dumps(brief_block(c2e), ensure_ascii=False))
    print("  A.e2c:", json.dumps(brief_block(e2c), ensure_ascii=False))
    check("A c2e 记录齐全 status=measured", c2e["status"] == "measured", c2e.get("unknown_reason"))
    check("A c2e 实发 8 包且编号 0..7", c2e["sent"]["count"] == 8 and c2e["sent"]["seqs"] == list(range(8)))
    check("A c2e 时限内收到 0 包(全丢实测)", c2e["received"]["unique_count"] == 0 and c2e["received"]["seqs"] == [])
    check("A c2e verdict=all_lost", c2e["verdict"] == "all_lost", c2e.get("verdict"))
    check("A c2e loss_ratio=1.0", c2e["loss"]["loss_ratio"] == 1.0 and c2e["loss"]["lost_count"] == 8)
    check("A 另一向 e2c 仍实测 status=measured", e2c["status"] == "measured", e2c.get("unknown_reason"))
    check("A e2c 实发 8 / 收到 8(另一向不受全丢影响)",
          e2c["sent"]["count"] == 8 and e2c["received"]["unique_count"] == 8
          and e2c["received"]["seqs"] == list(range(8)), brief_block(e2c))
    check("A e2c verdict=delivered", e2c["verdict"] == "delivered", e2c.get("verdict"))
    st, ext_a_rec = req("GET", f"/media/probes/{a['round_id']}", base=EXT_A_BASE)
    check("A 分机侧台账可直接取到且 c2e 接收为 0",
          st == 200 and ext_a_rec["receive"]["received_unique_count"] == 0
          and ext_a_rec["knobs"]["media_loss_c2e_pct"] == 100, f"st={st}")

    # ---------- 场景 B:跨轮迟到 ----------
    print("\n== 场景 B:双向延迟(c2e 1200ms / e2c 1500ms),R1 短窗口后紧接 R2 长窗口 ==")
    cfg_ext_a({
        "media_loss_c2e_pct": 0, "media_loss_e2c_pct": 0,
        "media_delay_c2e_ms": 1200, "media_delay_e2c_ms": 1500,
        "media_probe_enabled": True,
    })
    r1 = probe(call_id, packets=6, interval_ms=20, window_ms=500, settle_ms=200, note="B1-old-round-short-window")
    r1id = r1["round_id"]
    print(f"  R1={r1id} 耗时 {r1['duration_ms']}ms")
    print("  R1 c2e:", json.dumps(brief_block(dirs(r1)["controller_to_extension"]), ensure_ascii=False))
    print("  R1 e2c:", json.dumps(brief_block(dirs(r1)["extension_to_controller"]), ensure_ascii=False))
    # 紧接着第二轮(无 reset)
    r2 = probe(call_id, packets=6, interval_ms=20, window_ms=2500, settle_ms=200, note="B2-new-round-long-window")
    r2id = r2["round_id"]
    print(f"  R2={r2id} 耗时 {r2['duration_ms']}ms")
    print("  R2 c2e:", json.dumps(brief_block(dirs(r2)["controller_to_extension"]), ensure_ascii=False))
    print("  R2 e2c:", json.dumps(brief_block(dirs(r2)["extension_to_controller"]), ensure_ascii=False))
    check("两轮 round_id 不同", r1id != r2id)

    r1_c2e, r1_e2c = dirs(r1)["controller_to_extension"], dirs(r1)["extension_to_controller"]
    r2_c2e, r2_e2c = dirs(r2)["controller_to_extension"], dirs(r2)["extension_to_controller"]
    check("R1 短窗口下 c2e 冻结为 0 收(延迟未到)", r1_c2e["received"]["unique_count"] == 0, brief_block(r1_c2e))
    check("R1 短窗口下 e2c 冻结为 0 收(延迟未到)", r1_e2c["received"]["unique_count"] == 0, brief_block(r1_e2c))
    check("R2 长窗口 c2e 收齐自己的 6 包",
          r2_c2e["status"] == "measured" and r2_c2e["received"]["unique_count"] == 6
          and r2_c2e["received"]["seqs"] == list(range(6)), brief_block(r2_c2e))
    check("R2 长窗口 e2c 收齐自己的 6 包(上一轮晚到未计入)",
          r2_e2c["status"] == "measured" and r2_e2c["received"]["unique_count"] == 6
          and r2_e2c["received"]["seqs"] == list(range(6)), brief_block(r2_e2c))

    # 轮询 R1 的晚到审计(控制器侧 e2c + 分机侧 c2e)
    r1_live = r1
    ctrl_late_ok = False
    ext_late_ok = False
    for _ in range(40):  # 最多再等 4s
        st, r1_live = req("GET", f"/media-probes/{r1id}")
        e2c_audit = (r1_live.get("late_audit") or {}).get("e2c", {})
        if e2c_audit.get("late_count", 0) >= 6 and e2c_audit.get("late_seqs") == list(range(6)):
            ctrl_late_ok = True
        st2, ext_r1 = req("GET", f"/media/probes/{r1id}", base=EXT_A_BASE)
        c2e_audit = (ext_r1.get("late_audit") or {}).get("c2e", {}) if st2 == 200 else {}
        if c2e_audit.get("late_count", 0) >= 6 and c2e_audit.get("late_seqs") == list(range(6)):
            ext_late_ok = True
        if ctrl_late_ok and ext_late_ok:
            break
        time.sleep(0.1)
    print("  R1 控制器 late_audit:", json.dumps((r1_live.get("late_audit") or {}).get("e2c"), ensure_ascii=False))
    print("  R1 分机  late_audit:", json.dumps(c2e_audit, ensure_ascii=False))
    check("R1 e2c 六个晚到包在控制器侧进旧轮 late 审计(seq 0..5)", ctrl_late_ok)
    check("R1 c2e 六个晚到包在分机侧进旧轮 late 审计(seq 0..5)", ext_late_ok)

    # 已出结果不可变:隔 1.5s 再取 R1,directions 快照必须逐字节一致
    snap_before = json.dumps(r1_live["directions"], sort_keys=True, ensure_ascii=False)
    time.sleep(1.5)
    st, r1_again = req("GET", f"/media-probes/{r1id}")
    snap_after = json.dumps(r1_again["directions"], sort_keys=True, ensure_ascii=False)
    check("R1 已出结果在晚到包持续到达后保持不变", snap_before == snap_after)
    check("R1 回看结果仍为 c2e/e2c 接收 0(没有被晚到包改写)",
          dirs(r1_again)["controller_to_extension"]["received"]["unique_count"] == 0
          and dirs(r1_again)["extension_to_controller"]["received"]["unique_count"] == 0)
    # R2 自身无晚到(窗口足够)
    check("R2 无冻结后晚到包",
          (r2.get("late_audit") or {}).get("e2c", {}).get("late_count", 0) == 0
          and (r2.get("extension_late_audit") or {}).get("c2e", {}).get("late_count", 0) == 0,
          json.dumps({"ctrl": r2.get("late_audit"), "ext": r2.get("extension_late_audit")}, ensure_ascii=False))
    st, status = req("GET", "/media/status")
    check("控制器媒体状态无 stray(所有包都能归到武装轮次)", status.get("stray_count") == 0,
          f"stray={status.get('stray_count')} malformed={status.get('malformed_count')}")

    # ---------- 场景 C:记录取不到 → unknown ----------
    print("\n== 场景 C:分机媒体探测开关关闭(模拟收发记录取不到)→ 方向标 unknown ==")
    cfg_ext_a({"media_probe_enabled": False})
    c = probe(call_id, packets=4, interval_ms=20, window_ms=500, settle_ms=100, note="C-unknown")
    c2e_c, e2c_c = dirs(c)["controller_to_extension"], dirs(c)["extension_to_controller"]
    print("  C.c2e:", json.dumps(brief_block(c2e_c), ensure_ascii=False))
    print("  C.e2c:", json.dumps(brief_block(e2c_c), ensure_ascii=False))
    check("C c2e 标 unknown", c2e_c["status"] == "unknown" and c2e_c["missing_records"], brief_block(c2e_c))
    check("C e2c 标 unknown", e2c_c["status"] == "unknown" and e2c_c["missing_records"], brief_block(e2c_c))
    check("C unknown 给出中文原因", bool(c2e_c.get("unknown_reason")) and bool(e2c_c.get("unknown_reason")))

    # 恢复:开关打开、延迟/丢包旋钮归零,再探一轮应恢复两向全收
    cfg_ext_a({
        "media_probe_enabled": True, "media_loss_c2e_pct": 0, "media_loss_e2c_pct": 0,
        "media_delay_c2e_ms": 0, "media_delay_e2c_ms": 0,
    })
    d = probe(call_id, packets=5, interval_ms=20, window_ms=800, settle_ms=200, note="D-recovered")
    d2 = dirs(d)
    check("恢复后 c2e 实测 5/5", d2["controller_to_extension"]["status"] == "measured"
          and d2["controller_to_extension"]["received"]["unique_count"] == 5)
    check("恢复后 e2c 实测 5/5", d2["extension_to_controller"]["status"] == "measured"
          and d2["extension_to_controller"]["received"]["unique_count"] == 5)

    # ---------- 场景 E:真实 UDP 链路上的重复包去重(直接向分机固定媒体端口注入) ----------
    print("\n== 场景 E:向 ext-a 媒体端口注入含重复的 c2e 编号包(0/1 各两份)→ 重复只算一次 ==")
    dup_round = f"dup-{int(time.time() * 1000)}"
    st, start = req("POST", "/media/probe", {
        "round_id": dup_round, "packets": 3, "interval_ms": 20,
        "window_ms": 1500, "controller_media": "127.0.0.1:5004",
    }, base=EXT_A_BASE)
    check("E 分机接受客户端自选 round 的探测", st == 200 and bool(start.get("accepted")), f"st={st} {start}")

    def inject_duplicates() -> None:
        time.sleep(0.15)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            for seq, reps in ((0, 2), (1, 2), (2, 1)):  # 共 5 个报文,3 个不同编号
                for _ in range(reps):
                    sock.sendto(f"DMP1|{dup_round}|c2e|{seq}|3|0\n".encode(), ("127.0.0.1", 5064))
                    time.sleep(0.02)
        finally:
            sock.close()

    injector = threading.Thread(target=inject_duplicates)
    injector.start()
    time.sleep(1.9)  # 超过 1500ms 接收时限,台账冻结
    injector.join()
    st, dup_rec = req("GET", f"/media/probes/{dup_round}", base=EXT_A_BASE)
    rx = dup_rec.get("receive") or {}
    print("  E 分机 c2e 台账:", json.dumps(
        {k: rx.get(k) for k in ("finalized", "received_seqs", "received_unique_count",
                                "duplicate_count", "missing_seqs")}, ensure_ascii=False))
    check("E 重复包只算一次:3 个不同编号 [0,1,2]",
          rx.get("received_unique_count") == 3 and rx.get("received_seqs") == [0, 1, 2], rx)
    check("E 重复计数 duplicate_count=2", rx.get("duplicate_count") == 2, rx)

    print(f"\n== 断言合计:PASS={PASS} FAIL={FAIL} ==")
    print("CHECK_RESULT=" + ("PASS" if FAIL == 0 else "FAIL"))
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except AssertionError as exc:
        print(f"脚本中断(前置断言失败): {exc}")
        print("CHECK_RESULT=FAIL")
        sys.exit(2)
