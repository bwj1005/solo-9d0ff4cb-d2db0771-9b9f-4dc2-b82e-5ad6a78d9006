#!/usr/bin/env bash
# 本机三进程等价运行(本环境无 Docker 时的实测方式)。
# 环境变量与 docker-compose.yml 对齐;仅把容器内同名端口拆成本机不同端口:
#   controller  HTTP :8000  SIP/UDP 5060  MEDIA/UDP 5004
#   ext-a      HTTP :8001  SIP/UDP 5061  MEDIA/UDP 5064
#   ext-b      HTTP :8002  SIP/UDP 5062  MEDIA/UDP 5065
# 用法: scripts/run_local.sh [start|stop|status|restart]
#   PY=/path/to/python 可指定带 fastapi/uvicorn 的解释器(默认找 .venv / /tmp/dutyvenv / python3)。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="${LOG_DIR:-/tmp/duty-logs}"
PIDFILE_DIR="$LOG_DIR/pids"
mkdir -p "$PIDFILE_DIR"

if [ -z "${PY:-}" ]; then
  if [ -x "$ROOT/.venv/bin/python" ]; then PY="$ROOT/.venv/bin/python";
  elif [ -x "/tmp/dutyvenv/bin/python" ]; then PY="/tmp/dutyvenv/bin/python";
  else PY="python3"; fi
fi

# start_one <name> <http_port> <module> [env assignments...]
start_one() {
  local name="$1" http_port="$2" module="$3"; shift 3
  local pidfile="$PIDFILE_DIR/$name.pid"
  if [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    echo "$name 已在运行(pid $(cat "$pidfile"))"; return 0
  fi
  # 兜底:清掉同模块同端口的旧进程(例如手工启动的基线进程)
  pkill -f "uvicorn app.${module}:app .*--port ${http_port}" 2>/dev/null || true
  nohup env PYTHONPATH="$ROOT" "$@" "$PY" -m uvicorn "app.${module}:app" --host 127.0.0.1 --port "$http_port" \
      </dev/null >"$LOG_DIR/$name.log" 2>&1 &
  echo $! >"$pidfile"
  echo "$name 启动 pid=$! HTTP=:$http_port 日志=$LOG_DIR/$name.log"
}

wait_health() {
  local name="$1" port="$2" n
  for n in $(seq 1 40); do
    if curl -sS -m 2 "http://127.0.0.1:$port/" >/dev/null 2>&1; then
      echo "$name 健康检查通过(:$port)"; return 0
    fi
    sleep 0.5
  done
  echo "$name 未在 20s 内就绪,见 $LOG_DIR/$name.log" >&2
  tail -20 "$LOG_DIR/$name.log" >&2 || true
  return 1
}

cmd="${1:-start}"
case "$cmd" in
  stop)
    for name in controller ext-a ext-b; do
      pf="$PIDFILE_DIR/$name.pid"
      if [ -f "$pf" ]; then kill "$(cat "$pf")" 2>/dev/null || true; rm -f "$pf"; echo "停止 $name"; fi
    done
    pkill -f "uvicorn app.controller:app" 2>/dev/null || true
    pkill -f "uvicorn app.extension:app" 2>/dev/null || true
    sleep 1
    echo "已停止"
    ;;
  status)
    for pair in "controller 8000" "ext-a 8001" "ext-b 8002"; do
      set -- $pair
      code="$(curl -sS -m 2 -o /dev/null -w '%{http_code}' "http://127.0.0.1:$2/" 2>/dev/null || echo DOWN)"
      echo "$1 HTTP :$2 -> ${code:-DOWN}"
    done
    ss -lun 2>/dev/null | grep -E ':(5060|5061|5062|5004|5064|5065)[[:space:]]' || true
    ;;
  start|restart)
    if [ "$cmd" = restart ]; then "$0" stop || true; fi
    start_one controller 8000 controller \
      SIP_BIND=0.0.0.0 SIP_PORT=5060 SIP_ADVERTISE=127.0.0.1:5060 \
      MEDIA_BIND=0.0.0.0 MEDIA_PORT=5004 MEDIA_ADVERTISE=127.0.0.1:5004 \
      EXT_A_SIP=127.0.0.1:5061 EXT_B_SIP=127.0.0.1:5062 \
      EXT_A_HTTP=http://127.0.0.1:8001 EXT_B_HTTP=http://127.0.0.1:8002 \
      EXT_A_MEDIA=127.0.0.1:5064 EXT_B_MEDIA=127.0.0.1:5065
    start_one ext-a 8001 extension \
      EXT_NAME=ext-a EXT_USER=1001 \
      SIP_BIND=0.0.0.0 SIP_PORT=5061 SIP_ADVERTISE=127.0.0.1:5061 \
      MEDIA_BIND=0.0.0.0 MEDIA_PORT=5064 \
      ANSWER_DELAY_MS=1000 OK_RETRANSMITS=1
    start_one ext-b 8002 extension \
      EXT_NAME=ext-b EXT_USER=1001 \
      SIP_BIND=0.0.0.0 SIP_PORT=5062 SIP_ADVERTISE=127.0.0.1:5062 \
      MEDIA_BIND=0.0.0.0 MEDIA_PORT=5065 \
      ANSWER_DELAY_MS=3000 OK_RETRANSMITS=1
    wait_health controller 8000
    wait_health ext-a 8001
    wait_health ext-b 8002
    echo
    echo "三进程就绪。/docs: http://127.0.0.1:8000/docs"
    echo "媒体试跑: python3 scripts/media_probe_check.py"
    ;;
  *)
    echo "用法: $0 [start|stop|status|restart]" >&2; exit 2;;
esac
