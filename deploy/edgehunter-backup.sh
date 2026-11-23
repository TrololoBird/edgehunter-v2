#!/usr/bin/env bash
set -euo pipefail

APP=/opt/edgehunter-v2-live
DST=/var/backups/edgehunter/$(date -u +%Y%m%d)
mkdir -p "$DST"
for db in signals_v2 demo_trades_v2; do
  SRC="$APP/data/$db.db"
  [ -f "$SRC" ] || continue
  "$APP/.venv/bin/python" - "$SRC" "$DST/$db.db" <<'PY'
import sqlite3
import sys

source, destination = sys.argv[1:]
with sqlite3.connect(f"file:{source}?mode=ro", uri=True) as src:
    with sqlite3.connect(destination) as dst:
        src.backup(dst)
PY
  gzip -f "$DST/$db.db"
done
STATE="$APP/data/scanner_state_v2.json"
[ ! -f "$STATE" ] || cp -p "$STATE" "$DST/"
chmod -R go-rwx /var/backups/edgehunter
find /var/backups/edgehunter -mindepth 1 -maxdepth 1 -type d -mtime +7 -exec rm -rf {} +
