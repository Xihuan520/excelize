#!/usr/bin/env bash
set -euo pipefail

ROOT="/home/user/excelize-mirror-20270101"
RUN_ID="${RUN_ID:-$(date +%Y%m%d-%H%M%S)}"
export RUN_ID

mkdir -p "$ROOT/logs"
LOG="$ROOT/logs/run-${RUN_ID}.log"

echo "[run] RUN_ID=${RUN_ID}"
echo "[run] log=${LOG}"
python3 "$ROOT/scripts/excelize_mirror.py" 2>&1 | tee "$LOG"
