#!/usr/bin/env bash
set -euo pipefail

APP_DIR="${FAIZ_APP_DIR:-/opt/faiz-reis}"
PYTHON_BIN="${APP_DIR}/.venv/bin/python"

"${APP_DIR}/ops/check_disk.sh"
"${PYTHON_BIN}" "${APP_DIR}/main.py" backup
