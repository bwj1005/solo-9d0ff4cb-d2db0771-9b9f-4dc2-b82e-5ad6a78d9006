#!/usr/bin/env bash
# 依次实测四个场景:抢接(CANCEL 路径)/ 迟到(200 OK 与 CANCEL 交叉)/ 重发 / 错开
# 前提:控制器在 ${BASE:-http://127.0.0.1:8000} 可达(docker compose up 或本地三进程)
set -euo pipefail
BASE="${BASE:-http://127.0.0.1:8000}"

cfg()  { curl -sS -X POST "$BASE/extensions/$1/config" -H 'Content-Type: application/json' -d "$2" >/dev/null; }
call() { curl -sS -X POST "$BASE/calls" -H 'Content-Type: application/json' -d "$1"; }
show() { jq '{call_id, winner, timed_out, branches: (.branches | map_values({role, state, invite_200_ok_received, ack_sent, cancel_sent, cancel_200_ok, final_response_487, bye_sent, bye_200_ok, handling})), events: [.events[] | "\(.t_ms)ms [\(.branch)] \(.event)"]}'; }

echo "=== 场景 1:抢接(同时呼叫,ext-a 1s 接听 / ext-b 3s 接听 → ext-b 被 CANCEL)"
curl -sS -X POST "$BASE/reset" >/dev/null
cfg ext-a '{"answer_delay_ms": 1000, "ok_retransmits": 1, "cancel_race_window_ms": 0}'
cfg ext-b '{"answer_delay_ms": 3000, "ok_retransmits": 1, "cancel_race_window_ms": 0}'
call '{"stagger_ms": 0, "note": "s1-race-cancel"}' | show

echo "=== 场景 2:迟到(两路均 1s 接听 + 竞态窗口 → 落选路 200 OK 与 CANCEL 交叉 → ACK+BYE)"
curl -sS -X POST "$BASE/reset" >/dev/null
cfg ext-a '{"answer_delay_ms": 1000, "ok_retransmits": 1, "cancel_race_window_ms": 500}'
cfg ext-b '{"answer_delay_ms": 1000, "ok_retransmits": 1, "cancel_race_window_ms": 500}'
call '{"stagger_ms": 0, "note": "s2-late-200-crossing"}' | show

echo "=== 场景 3:重发(两路均 1s 接听 + 竞态窗口,200 OK 各补发 2 份 → 重发照回 ACK,BYE 仍一次)"
curl -sS -X POST "$BASE/reset" >/dev/null
cfg ext-a '{"answer_delay_ms": 1000, "ok_retransmits": 2, "ok_retransmit_interval_ms": 300, "cancel_race_window_ms": 500}'
cfg ext-b '{"answer_delay_ms": 1000, "ok_retransmits": 2, "ok_retransmit_interval_ms": 300, "cancel_race_window_ms": 500}'
call '{"stagger_ms": 0, "settle_ms": 1500, "note": "s3-retransmit"}' | show

echo "=== 场景 4:错开(先呼 ext-a 延迟 2.5s;1.2s 后呼 ext-b 延迟 0.4s → ext-b 抢接)"
curl -sS -X POST "$BASE/reset" >/dev/null
cfg ext-a '{"answer_delay_ms": 2500, "ok_retransmits": 0, "cancel_race_window_ms": 0}'
cfg ext-b '{"answer_delay_ms": 400, "ok_retransmits": 0, "cancel_race_window_ms": 0}'
call '{"stagger_ms": 1200, "note": "s4-staggered"}' | show
