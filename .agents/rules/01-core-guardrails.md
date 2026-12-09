---
description: Core operational guardrails for /opt/edgehunter-v2-live
---

1. **Workspace Isolation**: Work strictly inside `/opt/edgehunter-v2-live`. Never modify or delete `/opt/edgehunter` (v1). Do not leave backup files (`.bak`, `.orig`, ad-hoc copies) in the repository.
2. **Analytics Only**: EdgeHunter v2 produces deterministic analytics, Course plans, Pump/Dump regimes, and Grid/DCA manual presets only. Never introduce real-money auto-trading, ML gating, or post-hoc threshold optimization.
3. **BingX VST Only**: All BingX trade-reconciliation hosts must target `https://open-api-vst.bingx.com` (`VST_BASE_URL`). Verify via `deploy/precheck.sh`.
4. **Live State Safety**: Open `data/edgehunter_v2_clean.db` exclusively with `uri=True` `?mode=ro` and `PRAGMA query_only=ON`. Never run `PRAGMA wal_checkpoint`, `DELETE`, `UPDATE`, or prune `data/parquet/` during audits or tests.
5. **Test & Verification Policy**: Do NOT write unit tests for the sake of tests — strictly forbidden to test private `_`-methods, Telegram card texts, temporary strategy thresholds/filters, or internal mocks (`unittest.mock` / `MagicMock` / `monkeypatch` on core detectors). Keep `tests/` strictly minimal (config, API cache/read-only boundary, DB/Parquet/VST safety invariants only; never write to live DB or send Telegram messages inside `pytest`). Validate changes via `.venv/bin/ruff check .`, `.venv/bin/pyright`, `.venv/bin/python -m compileall -q -x '/\.venv(/|$)' .`, `EDGEHUNTER_PYTHON=.venv/bin/python bash deploy/precheck.sh`, `node --check delivery/static/app.js`, `.venv/bin/pytest -q`, `git diff --check`, and post-restart live verification (`tools/live_smoke.py` + `journalctl` logs).
6. **Secrets Hygiene**: Never log, print, or commit tokens, BingX keys, Caddy password hashes, or `/etc/edgehunter.env` contents.
