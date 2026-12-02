# Contributor notes

- Read `README.md`, `AGENTS.md`, and `deploy/OVERHAUL_ROLLOUT.md`, and inspect the current source and tests before changing the running bot.
- The runtime runs as two separate processes (`python -m app --mode engine` and `python -m app --mode delivery`) via `edgehunter-engine.service` and `edgehunter-delivery.service`. Keep engine ingestion/analysis/replay and delivery projection/UI/Telegram responsibilities cleanly separated (delivery must not make market REST calls).
- BingX VST demo execution (`https://open-api-vst.bingx.com`) and Telegram trade follow-up are enabled by default in `config.py` and verified by `deploy/precheck.sh`. Never point execution at production BingX endpoints or enable real-money live trading.
- Do not remove or rewrite SQLite trade history (`data/edgehunter_v2_clean.db`), Parquet market data (`data/parquet/`), recorder output, or user statistics as part of source cleanup. Open live SQLite read-only (`?mode=ro`, `PRAGMA query_only=ON`).
- Do not treat generated analysis artifacts (`audit_docs/`, `docs/`) as current truth without verifying behavior against executable code and tests.
- Run focused tests and the full gate (`python -m compileall -q .`, `ruff check .`, `pytest -q`, and `deploy/precheck.sh`) before reporting a completed change. CI targets Python 3.13 and 3.14; the VPS `.venv` uses Python 3.14.
- Keep credentials in environment variables (`/etc/edgehunter.env`) and local-only settings in the ignored `config.local.toml`.
