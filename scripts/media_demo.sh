#!/usr/bin/env bash
# 媒体路径探测的 curl 复现脚本(与 /docs 手工操作等价),覆盖:
#   场景 A 单向全丢(c2e 100% 丢 → 该向实测 0 收,另一向 8/8)
#   场景 B 跨轮迟到(双向延迟;R1 短窗口紧接 R2 长窗口 → 旧轮晚到不改性、不串轮)
#   场景 C 记录取不到(关闭分机媒体开关 → 两向 unknown)
# 前提:控制器在 ${BASE:-http://127.0.0.1:8000} 可达
#       (docker compose up --build,或 bash scripts/run_local.sh start)
# 带断言的完整试跑: python3 scripts/media_probe_check.py
set -euo pipefail
BASE="${BASE:-http://127.0.0.1:8000}"
EXT_A="${EXT_A_BASE:-http://127.0.0.1:8001}"

cfg()  { curl -sS -X POST "$BASE/extensions/$1/config" -H 'Content-Type: application/json' -d "$2" >/dev/null; }
probe(){ curl -sS -X POST "$BASE/calls/$1/media-probe" -H 'Content-Type: application/json' -d "$2"; }
jqr()  { jq -r "$1"; }

echo "=== 0. 清场并接通 ext-a(真实 SIP 呼叫,200ms 接听) ==="
curl -sS -X POST "$BASE/reset" >/dev/null
cfg ext-a '{"answer_delay_ms": 200, "ok_retransmits": 0, "cancel_race_window_ms": 0,
            "media_loss_c2e_pct": 0, "media_loss_e2c_pct": 0,
            "media_delay_c2e_ms": 0, "media_delay_e2c_ms": 0, "media_probe_enabled": true}'
cfg ext-b '{"answer_delay_ms": 3000, "ok_retransmits": 0}'
CALL="$(curl -sS -X POST "$BASE/calls" -H 'Content-Type: application/json' \
  -d '{"stagger_ms": 0, "timeout_ms": 5000, "settle_ms": 100, "note": "media-demo"}')"
CID="$(printf '%s' "$CALL" | jq -r '.call_id')"
WINNER="$(printf '%s' "$CALL" | jq -r '.winner')"
echo "呼叫编号=$CID 接通分机=$WINNER"
[ "$WINNER" = "ext-a" ] || { echo "预期 ext-a 接通,实际 $WINNER"; exit 1; }

echo; echo "=== 场景 A:单向全丢(ext-a 模拟 c2e 方向 100% 丢包) ==="
cfg ext-a '{"media_loss_c2e_pct": 100}'
A="$(probe "$CID" '{"packets": 8, "interval_ms": 20, "window_ms": 800, "settle_ms": 300, "note": "A-total-loss"}')"
AID="$(printf '%s' "$A" | jq -r '.round_id')"
printf '%s\n' "$A" | jq '{probe_id, conclusion,
  c2e: .directions.controller_to_extension | {status, verdict, sent: .sent.count, recv: .received.unique_count, seqs: .received.seqs, summary},
  e2c: .directions.extension_to_controller | {status, verdict, sent: .sent.count, recv: .received.unique_count, seqs: .received.seqs, summary}}'
[ "$(printf '%s' "$A" | jq -e '.directions.controller_to_extension.verdict=="all_lost" and .directions.controller_to_extension.received.unique_count==0')" = "true" ]
[ "$(printf '%s' "$A" | jq -e '.directions.extension_to_controller.received.unique_count==8')" = "true" ]
echo "A 断言通过:c2e 全丢有完整实测;e2c 仍 8/8。"

echo; echo "=== 场景 B:跨轮迟到(双向延迟;R1 窗口 500ms,紧接着 R2 窗口 2500ms) ==="
cfg ext-a '{"media_loss_c2e_pct": 0, "media_loss_e2c_pct": 0,
            "media_delay_c2e_ms": 1200, "media_delay_e2c_ms": 1500, "media_probe_enabled": true}'
R1="$(probe "$CID" '{"packets": 6, "interval_ms": 20, "window_ms": 500, "settle_ms": 200, "note": "B1-old"}')"
R1ID="$(printf '%s' "$R1" | jq -r '.round_id')"
echo "R1=$R1ID(短窗口,两向时限内均 0 收,结果已冻结)"
R2="$(probe "$CID" '{"packets": 6, "interval_ms": 20, "window_ms": 2500, "settle_ms": 200, "note": "B2-new"}')"
R2ID="$(printf '%s' "$R2" | jq -r '.round_id')"
printf '%s\n' "$R2" | jq '{R2: .round_id,
  c2e: .directions.controller_to_extension | {status, verdict, recv: .received.unique_count, seqs: .received.seqs},
  e2c: .directions.extension_to_controller | {status, verdict, recv: .received.unique_count, seqs: .received.seqs}}'
[ "$(printf '%s' "$R2" | jq -e '.directions.controller_to_extension.received.unique_count==6 and .directions.extension_to_controller.received.unique_count==6')" = "true" ]
# 等旧轮晚到包落地,再回看 R1
sleep 2
R1BACK="$(curl -sS "$BASE/media-probes/$R1ID")"
EXT_R1="$(curl -sS "$EXT_A/media/probes/$R1ID")"
echo "R1 控制器侧 late 审计: $(printf '%s' "$R1BACK" | jq -c '.late_audit.e2c')"
echo "R1 分机侧   late 审计: $(printf '%s' "$EXT_R1" | jq -c '.late_audit.c2e')"
printf '%s\n' "$R1BACK" | jq '{"R1-frozen": .round_id,
  c2e_recv_seqs: .directions.controller_to_extension.received.seqs,
  e2c_recv_seqs: .directions.extension_to_controller.received.seqs}'
[ "$(printf '%s' "$R1BACK" | jq -e '.directions.extension_to_controller.received.unique_count==0 and (.late_audit.e2c.late_count==6)')" = "true" ]
[ "$(printf '%s' "$EXT_R1" | jq -e '.late_audit.c2e.late_count==6')" = "true" ]
echo "B 断言通过:R1 结果保持 0 收且未被晚到改写;6 个旧包只进 R1 late 审计;R2 收齐自己的 6 包。"

echo; echo "=== 场景 C:记录取不到(关闭 ext-a 媒体探测)→ 两向 unknown ==="
cfg ext-a '{"media_probe_enabled": false}'
C="$(probe "$CID" '{"packets": 4, "interval_ms": 20, "window_ms": 500, "settle_ms": 100, "note": "C-unknown"}')"
printf '%s\n' "$C" | jq '{conclusion,
  c2e: .directions.controller_to_extension | {status, missing_records, unknown_reason},
  e2c: .directions.extension_to_controller | {status, missing_records, unknown_reason}}'
[ "$(printf '%s' "$C" | jq -e '.directions.controller_to_extension.status=="unknown" and .directions.extension_to_controller.status=="unknown"')" = "true" ]
echo "C 断言通过:记录取不到的方向均标 unknown(接口仍返回完整报告而非 5xx)。"

echo; echo "=== 恢复旋钮 ==="
cfg ext-a '{"media_probe_enabled": true, "media_loss_c2e_pct": 0, "media_loss_e2c_pct": 0,
            "media_delay_c2e_ms": 0, "media_delay_e2c_ms": 0}'
echo "全部媒体场景复现完成 ✅(完整带断言试跑见 scripts/media_probe_check.py)"
