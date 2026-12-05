#!/usr/bin/env bash
# 不依赖 Docker，直接用本机 Python 启动整套联调环境（端口与 docker-compose 映射一致）。
#
# 首次使用先安装依赖：
#   python3 -m pip install -r gateway/requirements.txt -r relay/requirements.txt
# （若系统 Python 受 PEP 668 限制，可自建 venv，或用 --target 后通过 PYTHONPATH 注入）
#
# 然后：
#   bash scripts/run_local.sh
#   python3 examples/selftest.py
#   bash scripts/stop_local.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA="$ROOT/.localdata"
LOGS="$DATA/logs"
PIDS="$DATA/pids"
mkdir -p "$LOGS" "$PIDS"

PY="${PYTHON:-python3}"

# 依赖自检
if ! "$PY" -c "import h2, fastapi, uvicorn, pydantic" >/dev/null 2>&1; then
  echo "[run_local] 当前 $PY 缺少依赖，请先执行：" >&2
  echo "  $PY -m pip install -r \"$ROOT/gateway/requirements.txt\" -r \"$ROOT/relay/requirements.txt\"" >&2
  exit 1
fi

start() {
  local name="$1" pkgdir="$2" module="$3"
  shift 3
  local pidfile="$PIDS/$name.pid"
  if [[ -f "$pidfile" ]] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    echo "[run_local] $name 已在运行 (pid $(cat "$pidfile"))，跳过"
    return
  fi
  # shellcheck disable=SC2086
  PYTHONPATH="$pkgdir${PYTHONPATH:+:$PYTHONPATH}" "$PY" -m "$module" "$@" \
    >"$LOGS/$name.log" 2>&1 &
  echo $! > "$pidfile"
  echo "[run_local] 启动 $name (pid $!)，日志 $LOGS/$name.log"
}

# 旧网关：h2c 18443 / admin 18444
export GATEWAY_GENERATION=old H2_HOST=127.0.0.1 H2_PORT=18443 \
  ADMIN_HOST=127.0.0.1 ADMIN_PORT=18444 \
  LEDGER_DB="$DATA/ledger-old.db"
start gateway-old "$ROOT/gateway" gateway_pkg.main

# 新网关：h2c 18446 / admin 18445
export GATEWAY_GENERATION=new H2_HOST=127.0.0.1 H2_PORT=18446 \
  ADMIN_HOST=127.0.0.1 ADMIN_PORT=18445 \
  LEDGER_DB="$DATA/ledger-new.db"
start gateway-new "$ROOT/gateway" gateway_pkg.main

# 联调 API：18080
export RELAY_HOST=127.0.0.1 RELAY_PORT=18080 \
  OLD_H2_URL="http://127.0.0.1:18443" NEW_H2_URL="http://127.0.0.1:18446" \
  OLD_ADMIN_URL="http://127.0.0.1:18444" NEW_ADMIN_URL="http://127.0.0.1:18445" \
  CI_PROBE_TIMEOUT_SECONDS="${CI_PROBE_TIMEOUT_SECONDS:-3.0}" \
  CI_PING_ACK_TTL_SECONDS="${CI_PING_ACK_TTL_SECONDS:-30.0}"
start relay-api "$ROOT/relay" relay_pkg.main

echo
echo "等待健康检查..."
for i in $(seq 1 40); do
  ok=1
  for u in http://127.0.0.1:18444/healthz http://127.0.0.1:18445/healthz http://127.0.0.1:18080/healthz; do
    curl -fsS "$u" >/dev/null 2>&1 || ok=0
  done
  if [[ "$ok" == 1 ]]; then
    echo "[run_local] 全部服务就绪："
    echo "  relay API : http://localhost:18080  (文档 /docs)"
    echo "  old admin : http://localhost:18444/admin/ledger"
    echo "  new admin : http://localhost:18445/admin/ledger"
    echo "自测: python3 examples/selftest.py"
    echo "示例: python3 examples/demo.py"
    exit 0
  fi
  sleep 0.5
done

echo "[run_local] 健康检查超时，请查看 $LOGS/*.log" >&2
exit 1
