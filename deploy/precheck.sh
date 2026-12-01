#!/bin/sh
# Fast pre-start gate for the single, root-level EdgeHunter v2 application.
set -eu
cd "$(dirname "$0")/.."
PY=${EDGEHUNTER_PYTHON:-.venv/bin/python}

find app.py config.py soak.py core data delivery engine execution snapshot storage strategies screener \
  -type f -name '*.py' -print0 | xargs -0 "$PY" -m py_compile

"$PY" - <<'PY'
from urllib.parse import urlsplit

import app
from config import VST_BASE_URL, load_runtime_config
from screener.worker import run as run_screener
from tools.farside_flows import main as run_farside
from tools.live_smoke import main as run_smoke

if not all(callable(entry) for entry in (app.main, run_screener, run_farside, run_smoke)):
    raise SystemExit("an EdgeHunter entrypoint is unavailable")
if urlsplit(VST_BASE_URL).hostname != "open-api-vst.bingx.com":
    raise SystemExit("Unexpected URL in the disabled BingX VST status")
load_runtime_config(environ={})
PY
