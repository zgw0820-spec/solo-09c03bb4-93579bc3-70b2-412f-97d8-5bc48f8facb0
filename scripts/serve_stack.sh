#!/usr/bin/env bash
# 仅启动四个服务并驻留（用于手工排查/页面试用）；Ctrl-C 或结束任务时清理。
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${VENV_PY:-/tmp/drillvenv/bin/python}"
LOGDIR="${LOGDIR:-/tmp/drill-logs}"
mkdir -p "$LOGDIR"
PIDS=()
cleanup() { kill "${PIDS[@]}" 2>/dev/null || true; }
trap cleanup EXIT INT TERM
cd "$ROOT"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1

ECHO_CONTROL_PORT=8091 "$PY" -m app.echo_server >"$LOGDIR/echo.log" 2>&1 & PIDS+=("$!")
"$PY" -m app.forwarder --name old --listen-port 9101 \
  --echo-host 127.0.0.1 --echo-port 9000 --control-port 8081 >"$LOGDIR/fwd-old.log" 2>&1 & PIDS+=("$!")
"$PY" -m app.forwarder --name new --listen-port 9102 \
  --echo-host 127.0.0.1 --echo-port 9000 --control-port 8082 >"$LOGDIR/fwd-new.log" 2>&1 & PIDS+=("$!")
FWD_OLD_HOST=127.0.0.1 FWD_OLD_PORT=9101 FWD_OLD_CTRL=http://127.0.0.1:8081 \
FWD_NEW_HOST=127.0.0.1 FWD_NEW_PORT=9102 FWD_NEW_CTRL=http://127.0.0.1:8082 \
  "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port 8000 >"$LOGDIR/web.log" 2>&1 & PIDS+=("$!")

echo "stack pids: ${PIDS[*]}"
wait
