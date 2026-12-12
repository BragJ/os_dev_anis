#!/usr/bin/env bash
# ANIS BL11 By-Shutter 记录中枢启动脚本（固定 0.0.0.0:8011）
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

# 加载 EPICS 环境（与 epics_env.py 使用同一份文件）
# epics.env 会在 ${VAR} 上做追加，先补空值以避免 set -u 报错
export PATH="${PATH:-/usr/local/bin:/usr/bin:/bin}"
export LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}"
set -a
# shellcheck disable=SC1091
source "$PROJECT_DIR/epics.env"
set +a

PYTHON="${PYTHON:-$PROJECT_DIR/venv_anis/bin/python}"
LOG_DIR="$PROJECT_DIR/logs"
LOG_FILE="$LOG_DIR/server.log"

mkdir -p "$LOG_DIR"

if [[ "$("$PYTHON" - <<'PY'
import socket
s = socket.socket()
try:
    s.bind(("0.0.0.0", 8011))
except OSError:
    print("busy")
else:
    print("free")
finally:
    s.close()
PY
)" != "free" ]]; then
  echo "[run.sh] 端口 8011 已被占用，拒绝启动" >&2
  exit 2
fi

echo "[run.sh] $(date '+%Y-%m-%d %H:%M:%S') 启动 anis-recorder -> 0.0.0.0:8011"
exec "$PYTHON" -m uvicorn server:app \
  --host 0.0.0.0 \
  --port 8011 \
  --proxy-headers \
  >> "$LOG_FILE" 2>&1
