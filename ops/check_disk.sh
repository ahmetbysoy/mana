#!/usr/bin/env bash
set -euo pipefail

TARGET_DIR="${FAIZ_DATA_DIR:-/opt/faiz-reis/data}"
WARN_PCT="${FAIZ_DISK_WARN_PERCENT:-85}"

if [[ ! -d "$TARGET_DIR" ]]; then
  TARGET_DIR="."
fi

USED_PCT=$(df -P "$TARGET_DIR" | awk 'NR==2 {gsub(/%/, "", $5); print $5}')

echo "disk_path=${TARGET_DIR} used_pct=${USED_PCT}% warn_pct=${WARN_PCT}%"

if (( USED_PCT >= WARN_PCT )); then
  echo "UYARI: Disk dolulugu %${USED_PCT} esigi (%${WARN_PCT}) asti!" >&2
  exit 1
fi
