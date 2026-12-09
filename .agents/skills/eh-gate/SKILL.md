---
name: eh-gate
description: Run the full EdgeHunter v2 static, typecheck, lint, invariant test, VST precheck, JS syntax, git diff, and live smoke gate.
---

# EdgeHunter Verification Gate

Do NOT write unit tests for the sake of tests (testing private `_`-methods, Telegram card texts, temporary strategy thresholds/filters, or internal mocks is forbidden).

Run all static/invariant checks sequentially and require exit code `0` on every step before committing or deploying:

```bash
.venv/bin/ruff check .
.venv/bin/pyright
.venv/bin/python -m compileall -q -x '/\.venv(/|$)' .
EDGEHUNTER_PYTHON=.venv/bin/python bash deploy/precheck.sh
node --check delivery/static/app.js
.venv/bin/pytest -q
git diff --check
```

After restarting `edgehunter-engine.service` and `edgehunter-delivery.service`, always verify live runtime:

```bash
journalctl -u edgehunter-engine -u edgehunter-delivery --since "1 min ago"
.venv/bin/python tools/live_smoke.py
```

Do not skip or relax failing checks. Confirm invariant test count, log cleanliness, and live smoke output in final report.
