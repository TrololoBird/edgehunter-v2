#!/usr/bin/env bash
# Read-only checks against the one running EdgeHunter instance.
set -Eeuo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
PY=${EDGEHUNTER_PYTHON:-"$PWD/.venv/bin/python"}
export PYTHONDONTWRITEBYTECODE=1
trap 'printf "FAIL check_all line=%s status=%s\n" "$LINENO" "$?" >&2' ERR
git ls-files -z -- '*.py' | "$PY" -c '
import pathlib, sys
paths = [x for x in sys.stdin.buffer.read().decode().split("\0") if x]
if not paths:
    raise SystemExit("no tracked Python sources")
for name in paths:
    compile(pathlib.Path(name).read_bytes(), name, "exec")
print(f"OK Python syntax ({len(paths)} tracked files)")
'
node --check delivery/static/app.js
bash -n scripts/check_all.sh
echo 'OK JS and shell syntax'
"$PY" -m pip check
"$PY" - <<'PY'
import importlib.metadata, os, pathlib, sqlite3, subprocess, time, tomllib
import app
from config import VST_BASE_URL, load_runtime_config
from execution.bingx_vst_executor import assert_vst_rest_url as assert_vst_endpoint
assert callable(app.main)
assert_vst_endpoint(VST_BASE_URL)
for name in ("ccxt", "polars", "picows"):
    importlib.metadata.version(name)
for unit in ("edgehunter-engine.service", "edgehunter-delivery.service"):
    pid = int(subprocess.check_output(["systemctl", "show", unit, "-p", "MainPID", "--value"]))
    if pid <= 0:
        raise SystemExit(f"{unit}: no live PID")
    # Extract only the TOML path; never print or source process environment.
    env = pathlib.Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
    cfg = next((os.fsdecode(e.split(b"=", 1)[1]) for e in env if e.startswith(b"EDGEHUNTER_V2_CONFIG=")), None)
    if cfg and not pathlib.Path(cfg).is_file():
        raise SystemExit(f"{unit}: configured TOML missing")
    load_runtime_config(environ={}, config_path=cfg)
print("OK imports, TOML, VST-only endpoint")
dbfile = pathlib.Path("data/edgehunter_v2_clean.db").resolve()
with sqlite3.connect(dbfile.as_uri()+"?mode=ro", uri=True, timeout=4) as db:
    db.execute("PRAGMA query_only=ON")
    deadline = time.monotonic() + 25
    db.set_progress_handler(lambda: time.monotonic() > deadline, 15000)
    mode, = db.execute("PRAGMA journal_mode").fetchone()
    if mode != "wal" or db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
        raise SystemExit("SQLite quick_check or WAL failed")
    required = {"signals": {"signal_id", "state", "formed_at_ms"}, "delivery_outbox": {"state", "created_at_ms"},
                "microstructure_events": {"family", "ts_ms"}, "working_trades": {"state", "source"}}
    for table, spec in required.items():
        actual = {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
        if not spec <= actual:
            raise SystemExit(f"SQLite schema mismatch: {table} {sorted(spec - actual)}")
print("OK SQLite read-only, WAL, quick_check and required schema")
PY
"$PY" -m pytest -q --disable-warnings -p no:cacheprovider tests/test_config_invariants.py
"$PY" - <<'PY'
from tools.live_smoke import endpoint_ok, get_json
probe = get_json("/api/__edgehunter_missing_route_contract__")
if probe["http_status"] != 404 or endpoint_ok("negative_probe", probe):
    raise SystemExit("live smoke must reject the real HTTP 404")
print("OK HTTP 404 rejection")
PY

# Real closed Binance candles observed in the production archive on 2026-12-16.
# Minimal archived counterexamples; no network, synthetic candles or exchange mocks.
"$PY" - <<'PYTP1'
from core.types import Candle
from strategies.course import _post_breakout_extreme, beyond_tp1_progress_limit

cases = (
    ("UNIUSDT", 1796976000000, 1797064085911, 3.798, 3.439,
     Candle(1796977680000, 3.678, 3.683, 3.677, 3.683, 10208.0, 37563.862, 26845.677),
     Candle(1796976000000, 3.66, 3.803, 3.645, 3.78, 2653597.0, 9933715.421, 5338528.794)),
    ("AVAXUSDT", 1796976000000, 1797088513932, 5.631, 5.318,
     Candle(1797002220000, 5.559, 5.559, 5.552, 5.555, 6705.0, 37245.447, 11862.154),
     Candle(1796990400000, 5.638, 5.668, 5.518, 5.641, 1958025.0, 10959294.515, 5173668.292)),
)
for symbol, start, end, entry, tp1, minute, structure in cases:
    probe = _post_breakout_extreme((minute,), (structure,), breakout_ms=start,
                                    as_of_ms=end, width_ms=14_400_000, sign=-1)
    if probe != structure.low or not beyond_tp1_progress_limit(probe, entry, tp1, -1):
        raise SystemExit(f"{symbol}: missing 4h evidence must veto a late limit entry")
    if beyond_tp1_progress_limit(minute.low, entry, tp1, -1):
        raise SystemExit(f"{symbol}: archived counterexample stopped distinguishing the old rule")
    # Move only the evidence boundary, not any market observation.
    partial = _post_breakout_extreme((minute,), (structure,), breakout_ms=structure.ts_ms + 60_000,
                                     as_of_ms=end, width_ms=14_400_000, sign=-1)
    if partial != minute.low:
        raise SystemExit(f"{symbol}: candle straddling the breakout must not be used")
print("OK Course TP1 archived UNI/AVAX limits and breakout boundary")
PYTP1

"$PY" tools/live_smoke.py --health-only
echo CHECK_ALL_OK
