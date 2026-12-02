#!/usr/bin/env bash
set -euo pipefail
umask 077

APP=/opt/edgehunter-v2-live
DST=/var/backups/edgehunter/$(date -u +%Y%m%d)
mkdir -p "$DST"
STAGING=$(mktemp -d "$DST/.backup.XXXXXXXX")
trap 'rm -rf -- "$STAGING"' EXIT

"$APP/.venv/bin/python" - "$APP" "$STAGING" <<'PY'
import gzip
import os
import shlex
import shutil
import sqlite3
import subprocess
import sys
from pathlib import Path

app, staging = map(Path, sys.argv[1:])
key = "EDGEHUNTER_V2_DB"
engine_active = subprocess.run(
    ["systemctl", "is-active", "--quiet", "edgehunter-engine.service"], check=False,
).returncode == 0
service = "edgehunter-engine.service" if engine_active else "edgehunter-v2.service"

def service_property(name):
    return subprocess.check_output(
        ["systemctl", "show", service, f"--property={name}", "--value"], text=True
    ).strip()

active = os.environ.get(key)
if not active:
    pid = int(service_property("MainPID"))
    if pid:
        variables = Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
        prefix = key.encode() + b"="
        active = next((os.fsdecode(item[len(prefix):]) for item in variables
                       if item.startswith(prefix)), None)
    if not active:
        assignments = shlex.split(service_property("Environment"))
        active = next((item.split("=", 1)[1] for item in assignments
                       if item.startswith(key + "=")), None)
if not active:
    raise SystemExit(f"Не определён путь активной базы {key}")

active_db = (app / active).resolve(strict=True)
sources = dict.fromkeys((active_db, app / "data/signals_v2.db", app / "data/demo_trades_v2.db"))
for source in sources:
    if source != active_db and not source.exists():
        continue
    destination = staging / source.name
    with sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True) as src:
        with sqlite3.connect(destination) as dst:
            src.backup(dst)
            if dst.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                raise RuntimeError(f"Проверка резервной копии не прошла: {source.name}")
    with destination.open("rb") as stream, gzip.open(destination.with_suffix(".db.gz"), "wb") as archive:
        shutil.copyfileobj(stream, archive)
    destination.unlink()
PY

for archive in "$STAGING"/*.db.gz; do
  gzip -t "$archive"
  mv -f -- "$archive" "$DST/"
done
STATE="$APP/data/scanner_state_v2.json"
[ ! -f "$STATE" ] || cp -p "$STATE" "$DST/"
find /var/backups/edgehunter -mindepth 1 -maxdepth 1 -type d -mtime +7 -exec rm -rf {} +
