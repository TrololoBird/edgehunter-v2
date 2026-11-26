#!/bin/sh
# Fast pre-start gate for the single, root-level EdgeHunter v2 application.
set -eu
cd "$(dirname "$0")/.."
PY=${EDGEHUNTER_PYTHON:-.venv/bin/python}

if [ -x .venv/bin/ruff ]; then
  .venv/bin/ruff check --no-cache --select F,E9 --exclude tests \
    app.py config.py soak.py core data delivery engine execution snapshot storage strategies screener
fi

find app.py config.py soak.py core data delivery engine execution snapshot storage strategies screener \
  -type f -name '*.py' -print0 | xargs -0 "$PY" -m py_compile

"$PY" - <<'PY'
from urllib.parse import urlsplit

import app
from config import load_runtime_config
from execution.bingx_vst import VST_BASE_URL

if not callable(app.main):
    raise SystemExit("root app entrypoint is unavailable")
if urlsplit(VST_BASE_URL).hostname != "open-api-vst.bingx.com":
    raise SystemExit("BingX executor is not pinned to the VST demo host")
load_runtime_config(environ={})
PY

"$PY" -m pip check
