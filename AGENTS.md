# EdgeHunter v2 live project instructions

- Treat executable code and current runtime evidence as authoritative. Verify behavior from call paths, live state, and logs; do not rely on docstrings, comments, or old notes as proof.
- **Docs-first rule**: Before modifying any integration with `ccxt`, `ccxt.pro`, `picows`, `polars`, or `Caddy`, inspect official documentation and the actual installed package code in `.venv`. Never guess stream URLs or library parameters.
- **Full engine resource checks**: Evaluate `edgehunter-engine` holistically across all 5 metrics (`engine_cpu_pct`, `engine_main_thread_cpu_pct`, `engine_rss_bytes`/`engine_pss_bytes`, `engine_threads`, and `loop_lag_p95_ms`/`loop_lag_max_ms`) — never report `loop_lag` alone.
- Architecture is split into two systemd services in `deploy/` running `.venv/bin/python3 -m app` from `/opt/edgehunter-v2-live` (and never touching `/opt/edgehunter` v1):
  - `edgehunter-engine.service` (`--mode engine`) owns market ingestion, gap recovery, Parquet recording, Course v25, Pump/Dump, MacroRebound, ZoneWatch, SignalBook, watchdog alerts and Telegram outbox production.
  - `edgehunter-delivery.service` (`--mode delivery`) serves public read-only HTTP/WS on `127.0.0.1:8765` through Caddy TLS. `projections_only=True` uses Engine projections and archived data. Non-CORE charts retain a bounded, on-demand Binance REST fallback. Delivery also runs Telegram outbox and follow-up workers under supervision.
  - The split services supersede the legacy `edgehunter-v2.service` monolith. Screener and Grid/DCA are retired.
- `strategies/course.py:SIGNAL_LOGIC_VERSION` is the source of truth for the current Course version. BingX VST demo auto-execution defaults to paused. `deploy/precheck.sh` enforces the VST-only host invariant. Telegram model follow-ups remain independent of VST.
- **No tests for the sake of tests**: Do NOT write unit tests for private `_`-methods, Telegram card texts, temporary strategy thresholds/filters, or internal mocks (`unittest.mock` / `MagicMock` / `monkeypatch` on detectors). Use independent behavioral oracles for lifecycle, numeric, transport, API and storage regressions. For every change, run the verification gate:
  `.venv/bin/ruff check . && .venv/bin/pyright && .venv/bin/python -m compileall -q -x '/\.venv(/|$)' . && EDGEHUNTER_PYTHON=.venv/bin/python bash deploy/precheck.sh && node --check delivery/static/app.js && .venv/bin/pytest -q && git diff --check`
- Wave 4 keeps Course at v25 and records immutable decision and outcome policy IDs. Preserve the trade rules during cohort collection and evaluate each policy separately. For VST, keep execution paused until the blockers and independent acceptance checks in [the system specification](docs/SPEC_V2.md#условия-рассмотрения-разморозки-vst) are closed.
- Candle projections include confirmed 1m bars. Preserve final-over-provisional priority, reporting of missing slots, per-field Parquet ingestion clocks, and OI/mask pairing. Keep Telegram ambiguous sends out of automatic retries and record the acknowledged root route.
- Live state lives in `data/edgehunter_v2_clean.db` (SQLite WAL) and `data/parquet/` (compacted by the external systemd timer by default). Open SQLite strictly read-only (`?mode=ro` + `PRAGMA query_only=ON`) for diagnostics and never checkpoint the live WAL or delete history/recorder data without explicit authorization.
- Workspace rules, skills, MCP skeleton, and the read-only auditor spec live under `.agents/` (`rules/`, `skills/`, `agents/`, `mcp_config.json`).
- For rollout and post-restart verification, follow `deploy/OVERHAUL_ROLLOUT.md`, run `.venv/bin/python3 tools/live_smoke.py`, and inspect live `journalctl -u edgehunter-engine -u edgehunter-delivery` logs for errors/tracebacks.

## Режим критического аудита (Adversarial Audit Protocol)
1. **Игнорируй докстринги, комментарии и README на старте:** формулируй поведение функции только по исполняемому коду. Любое расхождение между комментарием/документацией и фактическим кодом фиксируй как баг.
2. **Данные первичны (Data-First):** при анализе работы системы сначала проверь живые таблицы БД, логи ошибок и статистику исходов (read-only), и только потом переходи к чтению кода.
3. **Ищи способы сломать логику:** для каждого фильтра, цикла и состояния FSM проверяй граничные значения, деление на ноль, математически недостижимые условия, бесконечные зависания и гонки между потоками/таймфреймами.
4. **Торговый скепсис:** оценивай сигналы не по «красоте паттерна», а по исполнимости (fill rate), соотношению MFE/MAE, выживаемости стопа на сквизах и чистому матожиданию после комиссий.
5. **Запрет на комплименты:** не хвали архитектуру и не пиши общих обзоров. Выдавай только факты, номера строк, SQL-цифры и конкретные дефекты.

## Live VPS operating contract (2026-12-16)
- Canonical checkout: /opt/edgehunter-v2-live, branch main, .venv/bin/python.
  Do not alter the historical wave4/v3 worktrees or launch another bot.
- Configuration: systemd EnvironmentFile paths /etc/edgehunter.env and
  /etc/edgehunter-vst-demo.env, plus any configured local TOML from config.py.
  Read/check configuration without displaying credentials or exporting them.
- Code map: app.py orchestrates; data/ owns ingestion; engine/ and strategies/
  produce decisions; execution/ owns SignalBook and BingX Demo; storage/ and
  snapshot/ own state/projections; delivery/ serves web, WebSocket and Telegram.
- Audit: scripts/check_all.sh is the mandatory read-only gate; tools/live_smoke.py
  --health-only validates both units and fresh READY projection by PID and universe
  size. A missing required route, HTTP error or non-ready health cannot pass.
- Inspect: systemctl status edgehunter-{engine,delivery}.service; journalctl -u
  edgehunter-engine -u edgehunter-delivery --since '<restart>'; curl -fsS
  http://127.0.0.1:8765/api/health. SQLite diagnostics must be read-only.
- Release: one defect per commit; first record a clean rollback commit and a hot
  SQLite .backup before any restart or DB mutation. Check backup quick_check.
  Restart only the affected project unit; monitor PID, error log, OOM/restarts,
  health and exchange circuit breakers for at least 60 seconds. Roll back on
  failure; WARMING_UP is transitional, never acceptance. Do not run the installer
  or change sshd, keys, firewall, system SSH access, trading mode or send orders
  for verification. Do not relax tests or use mock exchange calls.

### Course late-limit check

Use confirmed minutes after the breakout; only fully closed structural candles whose entire interval is after the breakout may supply missing minute evidence. Do not ignore structural extrema just because some minute bars exist, or use a structural candle that straddles the breakout. Keep the real UNI/AVAX checks in scripts/check_all.sh.
