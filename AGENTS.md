# EdgeHunter v2 live project instructions

- Treat executable code and current runtime evidence as authoritative. Verify behavior from call paths, live state, and logs; do not rely on docstrings, comments, or old notes as proof.
- Architecture is split into two systemd services in `deploy/` running `python -m app` from `/opt/edgehunter-v2-live`:
  - `edgehunter-engine.service` (`--mode engine`): market data ingestion (WS/REST), gap recovery, Parquet recording, Course/detectors analysis, SignalBook replay, BingX VST reconciliation, and Telegram outbox queuing.
  - `edgehunter-delivery.service` (`--mode delivery`): read-only web/API/WS server on `127.0.0.1:8765` and Telegram delivery from SQLite projections and Parquet (no market REST calls).
  - Legacy `edgehunter-v2.service` (`--mode all`) is superseded by the `engine` + `delivery` pair.
- This is a signal analytics project; live real-money automatic trading is not used. BingX VST (`https://open-api-vst.bingx.com`, `bingx_vst_enabled=True` by default) and Telegram trade follow-up (`telegram_trade_followup_enabled=True`) are enabled for demo reconciliation and analytics, and `deploy/precheck.sh` enforces the VST-only host invariant.
- Do not add offline unit tests based on mocks. Existing tests in `tests/` use temporary SQLite/Parquet fixtures and deterministic synthetic data. For changes, run `python -m compileall -q .`, `ruff check .`, `pytest -q`, `EDGEHUNTER_PYTHON=.venv/bin/python ./deploy/precheck.sh` (or `python3` in local env), and `git diff --check`.
- Use Serena for reference searches and focused source edits. Activate `/opt/edgehunter-v2-live` before using its project context. Use Graphify (`$graphify`) for architecture and dependency overviews.
- Live state lives in `data/edgehunter_v2_clean.db` (SQLite WAL) and `data/parquet/` (compacted daily by `edgehunter-v2-parquet-compact.timer` via `storage.parquet_compact` using `partition_lock`). Open SQLite strictly read-only (`?mode=ro` + `PRAGMA query_only=ON`) for diagnostics and never checkpoint the live WAL or delete history/recorder data without explicit authorization.
- For manual rollout and post-restart verification of the split services, follow `deploy/OVERHAUL_ROLLOUT.md`, or run `tools/live_smoke.py` for a read-only snapshot of both units, SQLite, Parquet, and local HTTP endpoints.
