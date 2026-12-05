#!/usr/bin/env bash
# 停止 scripts/run_local.sh 启动的三个本地进程。
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PIDS="$ROOT/.localdata/pids"

for name in relay-api gateway-new gateway-old; do
  pidfile="$PIDS/$name.pid"
  if [[ -f "$pidfile" ]]; then
    pid="$(cat "$pidfile")"
    if kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      echo "[stop_local] 已发送 TERM 给 $name (pid $pid)"
      for _ in $(seq 1 20); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.2
      done
      kill -9 "$pid" 2>/dev/null || true
    fi
    rm -f "$pidfile"
  fi
done
echo "[stop_local] 完成"
