#!/bin/sh
# Fast pre-start gate for the single, root-level EdgeHunter v2 application.
set -eu
cd "$(dirname "$0")/.."
PY=${EDGEHUNTER_PYTHON:-.venv/bin/python}

find app.py config.py soak.py core data delivery engine execution snapshot storage strategies screener \
  -type f -name '*.py' -print0 | xargs -0 "$PY" -m py_compile

"$PY" - <<'PY'
import app
from config import VST_BASE_URL, load_runtime_config
from execution.bingx_vst_adapter import BingXVSTClient, assert_vst_endpoint
from screener.worker import run as run_screener
from tools.farside_flows import main as run_farside
from tools.live_smoke import main as run_smoke

if not all(callable(entry) for entry in (app.main, run_screener, run_farside, run_smoke)):
    raise SystemExit("an EdgeHunter entrypoint is unavailable")
assert_vst_endpoint(VST_BASE_URL)
BingXVSTClient("", "", base_url=VST_BASE_URL)
for endpoint in ("https://open-api.bingx.com", "https://open-api-vst.bingx.com.example.org"):
    try:
        assert_vst_endpoint(endpoint)
    except ValueError:
        continue
    raise SystemExit("BingX VST host invariant failed")
runtime = load_runtime_config(environ={})
if not runtime.bingx_vst_enabled or not runtime.telegram_trade_followup_enabled:
    raise SystemExit("VST and Telegram follow-up must default to enabled")
PY
