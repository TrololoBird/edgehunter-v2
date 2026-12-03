---
name: eh-gate
description: Run the full EdgeHunter v2 static, lint, test, VST precheck, JS syntax, and git diff cleanliness gate.
---

# EdgeHunter Verification Gate

Run all checks sequentially and require exit code `0` on every step before committing or deploying:

```bash
.venv/bin/python -m compileall -q -x '/\.venv(/|$)' .
.venv/bin/ruff check .
.venv/bin/pytest -q
EDGEHUNTER_PYTHON=.venv/bin/python bash deploy/precheck.sh
node --check delivery/static/app.js
git diff --check
```

Do not skip or relax failing assertions. Confirm test count and warnings accurately in final output.
