#!/usr/bin/env bash
# 在没有 Docker 的环境里，用本机 Python 以与 docker-compose 完全相同的模块
# 启动 echo / fwd-old / fwd-new / web 四个进程，并运行端到端验收脚本。
# 用法：bash scripts/run_local_stack.sh
set -u

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${VENV_PY:-/tmp/drillvenv/bin/python}"
LOGDIR="${LOGDIR:-/tmp/drill-logs}"
mkdir -p "$LOGDIR"

if [ ! -x "$PY" ]; then
  echo "!! 找不到解释器 $PY（可设置 VENV_PY=/path/to/python）"
  exit 2
fi

PIDS=()
cleanup() {
  echo "[runner] 清理进程: ${PIDS[*]:-}"
  kill "${PIDS[@]}" 2>/dev/null || true
  sleep 0.5
  kill -9 "${PIDS[@]}" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

cd "$ROOT"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1

start() {
  local name="$1"; shift
  "$@" >"$LOGDIR/$name.log" 2>&1 &
  local pid=$!
  PIDS+=("$pid")
  echo "[runner] started $name pid=$pid log=$LOGDIR/$name.log"
}

echo "[runner] 启动 echo UDP:9000 + health:8090 + control:8091"
start echo env ECHO_CONTROL_PORT=8091 "$PY" -m app.echo_server

echo "[runner] 启动 fwd-old UDP:9101 ctrl:8081"
start fwd-old "$PY" -m app.forwarder --name old \
  --listen-port 9101 --echo-host 127.0.0.1 --echo-port 9000 --control-port 8081

echo "[runner] 启动 fwd-new UDP:9102 ctrl:8082"
start fwd-new "$PY" -m app.forwarder --name new \
  --listen-port 9102 --echo-host 127.0.0.1 --echo-port 9000 --control-port 8082

echo "[runner] 启动 web FastAPI :8000"
start web env \
  FWD_OLD_HOST=127.0.0.1 FWD_OLD_PORT=9101 FWD_OLD_CTRL=http://127.0.0.1:8081 \
  FWD_NEW_HOST=127.0.0.1 FWD_NEW_PORT=9102 FWD_NEW_CTRL=http://127.0.0.1:8082 \
  "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port 8000

wait_http() {
  local url="$1" i
  for i in $(seq 1 80); do
    if curl -sf -o /dev/null --max-time 2 "$url"; then return 0; fi
    sleep 0.5
  done
  echo "[runner] 等待超时: $url"
  return 1
}

echo "[runner] 等待各服务健康…"
wait_http http://127.0.0.1:8090/health || { tail -40 "$LOGDIR/echo.log"; exit 1; }
wait_http http://127.0.0.1:8081/health || { tail -40 "$LOGDIR/fwd-old.log"; exit 1; }
wait_http http://127.0.0.1:8082/health || { tail -40 "$LOGDIR/fwd-new.log"; exit 1; }
wait_http http://127.0.0.1:8000/api/health || { tail -60 "$LOGDIR/web.log"; exit 1; }
echo "[runner] 全部服务就绪，开始端到端验收"

"$PY" scripts/e2e_check.py http://127.0.0.1:8000
RC=$?

echo
echo "[runner] ===== 转发器/回声关键日志（末尾） ====="
for n in echo fwd-old fwd-new web; do
  echo "----- $n.log -----"
  tail -n 12 "$LOGDIR/$n.log" 2>/dev/null || true
done

exit "$RC"
