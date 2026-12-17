# EdgeHunter v2 — Engineering & Operations Rules

1. **Zero Crutches, Flat Architecture.** Never wrap broken modules in compatibility flags, adapters, or fallback branches. Fix root causes cleanly in place.
2. **Strict Process Split (`engine` vs `delivery`).** Two independent systemd services run `.venv/bin/python -m app --mode engine` and `--mode delivery` from `/opt/edgehunter-v2-live` (never touch `/opt/edgehunter` v1). `--mode all` does not exist. `engine` ingests market data, runs strategies, manages BingX VST execution, and writes SQLite projections + outbox. `delivery` is strictly read-only over SQLite and dispatches Telegram outbox.
3. **Single Source of Truth for Orders (`BingXVSTExecutor`).** `BingXVSTExecutor` is the sole owner of live orders, positions, SL/TP protection, and BingX VST reconciliation (via Private WS + lightweight REST reconcile). `SignalBook` is strictly analytical/read-only and never alters live order state.
4. **No Exchange Mocks or Backtest Theater.** Do NOT write fake exchange simulators, replay harnesses, or mock tests for BingX/Binance. Only write small, pure unit tests for math (position sizing, BingX price/lot rounding, order FSM transitions, Course v26 scoring). Verify live API and order execution against the real BingX VST demo account (`open-api-vst.bingx.com`).
5. **Course v26 Is Unfrozen.** `strategies/course.py:SIGNAL_LOGIC_VERSION = 26` is actively maintained in clean code. Keep filters mathematically sound, non-contradictory, and verified on real Binance candles.
6. **Native Market Data Transport.** Binance USDS-M Futures klines (`1m`, `5m`, `15m`, `1h`, `4h`, `1d`, `1w`) are streamed natively via combined WS shards with targeted REST gap backfill through `VenueBudget`. All CCXT `watch_*` loops have explicit watchdog timeouts.
7. **Full-Repo Pyright & Quality Gate.** Before every commit, run:
   `.venv/bin/pyright && .venv/bin/python -m compileall -q -x '/\.venv(/|$)' . && .venv/bin/pytest -q && git diff --check`
   `pyright` must pass with **0 errors** across the entire repository.
8. **Secrets & Permissions.** Never commit `config.local.toml` or credentials from `/etc/edgehunter*.env`. Keep edited files readable (`0644`) for the `edgehunter` systemd service user. Open live SQLite read-only (`?mode=ro` + `PRAGMA query_only=ON`) for ad-hoc diagnostics.
