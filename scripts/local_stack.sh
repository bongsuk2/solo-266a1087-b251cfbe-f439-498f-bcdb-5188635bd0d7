#!/usr/bin/env bash
# 不依赖 Docker 的本地四进程验证栈（与 docker-compose.yml 相同的四个应用入口）：
#   uplink-a  receiver  : UDP 9001 + HTTP 8081
#   uplink-b  receiver  : UDP 9002 + HTTP 8082
#   diag      receiver  : UDP 9100 + HTTP 8083（旁路采样诊断端，可暂停）
#   forwarder control  : HTTP 8000 + UDP ingest 5000 + ACK 9200
#
# 用法：
#   PYTHON=/tmp/gsbvenv/bin/python scripts/local_stack.sh start
#   scripts/local_stack.sh status
#   scripts/local_stack.sh stop
# 日志与 pid 放在 ${STATE_DIR:-/tmp/gsb-stack}。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PYTHON="${PYTHON:-python3}"
STATE_DIR="${STATE_DIR:-/tmp/gsb-stack}"
mkdir -p "$STATE_DIR"

A_UDP="${A_UDP:-9001}"; A_HTTP="${A_HTTP:-8081}"
B_UDP="${B_UDP:-9002}"; B_HTTP="${B_HTTP:-8082}"
DIAG_UDP="${DIAG_UDP:-9100}"; DIAG_HTTP="${DIAG_HTTP:-8083}"
ACK_PORT="${ACK_PORT:-9200}"
API_PORT="${API_PORT:-8000}"; INGEST_PORT="${INGEST_PORT:-5000}"
IDLE_TIMEOUT="${IDLE_TIMEOUT:-2}"

# 启动一个脱离当前终端/管道的守护进程：
# - setsid 让进程成为新会话/进程组组长，stop 时可整组回收；
# - 三个标准流全部重定向，避免持有调用方管道导致调用方不退出；
# - pidfile 记录 setsid→exec 后的真实服务 PID。
start_one() {
  local name="$1"; shift
  local pidfile="$STATE_DIR/$name.pid"
  local logfile="$STATE_DIR/$name.log"
  if [[ -f "$pidfile" ]] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    echo "$name already running (pid $(cat "$pidfile"))"; return 0
  fi
  setsid "$@" </dev/null >"$logfile" 2>&1 &
  local pid=$!
  echo "$pid" >"$pidfile"
  sleep 0.3
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "$name failed to start; see $logfile" >&2
    tail -20 "$logfile" >&2 || true
    return 1
  fi
  echo "started $name (pid $pid) log=$logfile"
}

stop_one() {
  local name="$1"; local pidfile="$STATE_DIR/$name.pid"
  if [[ -f "$pidfile" ]]; then
    local pid; pid="$(cat "$pidfile" || true)"
    if [[ -n "${pid:-}" ]] && kill -0 "$pid" 2>/dev/null; then
      # 服务是新会话/进程组组长，优先整组终止
      kill -TERM "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null || true
      for _ in $(seq 1 50); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
      kill -KILL "-$pid" 2>/dev/null || kill -KILL "$pid" 2>/dev/null || true
      echo "stopped $name (pid $pid)"
    fi
    rm -f "$pidfile"
  fi
}

status_one() {
  local name="$1"; local pidfile="$STATE_DIR/$name.pid"
  if [[ -f "$pidfile" ]] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    echo "$name RUNNING pid=$(cat "$pidfile")"
  else
    echo "$name STOPPED"
  fi
}

wait_health() {
  local url="$1" tries="${2:-60}"
  for _ in $(seq 1 "$tries"); do
    if "$PYTHON" - "$url" <<'PY'
import json, sys, urllib.request
try:
    with urllib.request.urlopen(sys.argv[1], timeout=1) as r:
        sys.exit(0 if json.loads(r.read()).get("ok", True) else 1)
except Exception:
    sys.exit(1)
PY
    then return 0; fi
    sleep 0.5
  done
  return 1
}

case "${1:-start}" in
  start)
    start_one uplink-a env RECEIVER_LINK=A RECEIVER_UDP_PORT="$A_UDP" \
      "$PYTHON" -m uvicorn app.receiver:app --host 127.0.0.1 --port "$A_HTTP"
    start_one uplink-b env RECEIVER_LINK=B RECEIVER_UDP_PORT="$B_UDP" \
      "$PYTHON" -m uvicorn app.receiver:app --host 127.0.0.1 --port "$B_HTTP"
    start_one diag env RECEIVER_MODE=diag RECEIVER_LINK=DIAG RECEIVER_UDP_PORT="$DIAG_UDP" \
      "$PYTHON" -m uvicorn app.receiver:app --host 127.0.0.1 --port "$DIAG_HTTP"
    wait_health "http://127.0.0.1:$A_HTTP/health" 40 || { echo "uplink-a not healthy"; exit 1; }
    wait_health "http://127.0.0.1:$B_HTTP/health" 40 || { echo "uplink-b not healthy"; exit 1; }
    wait_health "http://127.0.0.1:$DIAG_HTTP/health" 40 || { echo "diag not healthy"; exit 1; }
    start_one forwarder env \
      INGEST_HOST=0.0.0.0 INGEST_PORT="$INGEST_PORT" \
      LINK_A_ID=A LINK_A_HOST=127.0.0.1 LINK_A_UDP_PORT="$A_UDP" LINK_A_HTTP_URL="http://127.0.0.1:$A_HTTP" \
      LINK_B_ID=B LINK_B_HOST=127.0.0.1 LINK_B_UDP_PORT="$B_UDP" LINK_B_HTTP_URL="http://127.0.0.1:$B_HTTP" \
      DIAG_HOST=127.0.0.1 DIAG_UDP_PORT="$DIAG_UDP" DIAG_HTTP_URL="http://127.0.0.1:$DIAG_HTTP" \
      DIAG_ACK_BIND_HOST=127.0.0.1 DIAG_ACK_BIND_PORT="$ACK_PORT" \
      IDLE_TIMEOUT="$IDLE_TIMEOUT" REBALANCE_INTERVAL=0.2 \
      "$PYTHON" -m uvicorn app.control:app --host 127.0.0.1 --port "$API_PORT"
    wait_health "http://127.0.0.1:$API_PORT/health" 60 || { echo "forwarder not healthy"; exit 1; }
    echo
    status_one forwarder; status_one diag; status_one uplink-b; status_one uplink-a
    echo "control API ready: http://127.0.0.1:$API_PORT/docs"
    echo "run e2e: $PYTHON scripts/e2e_test.py --api-base http://127.0.0.1:$API_PORT"
    ;;
  stop)
    stop_one forwarder; stop_one diag; stop_one uplink-b; stop_one uplink-a
    ;;
  status)
    status_one forwarder; status_one diag; status_one uplink-b; status_one uplink-a
    ;;
  *)
    echo "usage: $0 {start|stop|status}"; exit 2
    ;;
esac
