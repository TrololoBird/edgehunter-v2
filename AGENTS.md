# Edgehunter v2 live project instructions

- Treat executable code and current runtime evidence as authoritative. Verify behavior from call paths, live state, and logs; do not rely on docstrings, comments, or old notes as proof.
- Do not add offline unit tests based on mocks. For changes, run `python3 -m py_compile` on changed Python files, `git diff --check`, `ruff check` when available, `EDGEHUNTER_PYTHON=python3 ./deploy/precheck.sh`, and the live read-only `python3 tools/live_smoke.py` after an authorized service restart.
- Use Serena for reference searches and focused source edits. Activate `/opt/edgehunter-v2-live` before using its project context. Use Graphify (`$graphify`) for architecture and dependency overviews.
- This is a signal analytics project; live automatic trading is not used. When strategies are added, the demo account is for conditional statistics and chart visualization.
- After changes to the data core, an explicitly authorized clean reset may remove `data/signals_v2.db`, `data/signals_v2.db-wal`, and `data/signals_v2.db-shm`, followed by a restart of `edgehunter-bot.service`, to avoid mixing old invalid rows with new data. Open SQLite read-only for diagnostics and never checkpoint the live WAL as part of inspection.
