# Core Guardrails

- No exchange mocks, replay simulators, or backtest theater. Pure unit tests only (math, rounding, sizing, FSM transitions, strategy scoring).
- Verify order execution, atomic SL/TP, and Private WS against the real BingX VST demo account.
- Single Source of Truth: `BingXVSTExecutor` owns live orders/positions; `SignalBook` is read-only analytics.
- Full-repo `.venv/bin/pyright` must pass with `0 errors`.
- Never commit secrets or `config.local.toml`. Keep file permissions readable (`0644`) for `edgehunter`.
