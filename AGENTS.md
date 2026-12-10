# EdgeHunter v2 live project instructions

- Treat executable code and current runtime evidence as authoritative. Verify behavior from call paths, live state, and logs; do not rely on docstrings, comments, or old notes as proof.
- **Docs-first rule**: Before modifying any integration with `ccxt`, `ccxt.pro`, `picows`, `polars`, or `Caddy`, inspect official documentation and the actual installed package code in `.venv`. Never guess stream URLs or library parameters.
- **Full engine resource checks**: Evaluate `edgehunter-engine` holistically across all 5 metrics (`engine_cpu_pct`, `engine_main_thread_cpu_pct`, `engine_rss_bytes`/`engine_pss_bytes`, `engine_threads`, and `loop_lag_p95_ms`/`loop_lag_max_ms`) — never report `loop_lag` alone.
- Architecture is split into two systemd services in `deploy/` running `.venv/bin/python3 -m app` from `/opt/edgehunter-v2-live` (and never touching `/opt/edgehunter` v1):
  - `edgehunter-engine.service` (`--mode engine`): market data ingestion (WS/REST), gap recovery, Parquet recording, Course v21 (`SIGNAL_LOGIC_VERSION = 21`) / PumpDump (`BSE-SHORT` shadow) / ZoneWatch analysis, SignalBook replay, BingX VST reconciliation, `screener.worker` subprocess, Watchdog & Grid Kill-Switch alerts, and Telegram outbox queuing.
  - `edgehunter-delivery.service` (`--mode delivery`): public read-only web/API/WS server on `127.0.0.1:8765` (`projections_only=True`, no market REST calls, Caddy `basic_auth` intentionally disabled, strictly `GET`/`WS` routes only) and Telegram outbox delivery.
  - Legacy `edgehunter-v2.service` (`--mode all`) is superseded by the `engine` + `delivery` pair.
- This is a signal analytics project; live real-money automatic trading is not used. BingX VST (`https://open-api-vst.bingx.com`, `bingx_vst_enabled=True`) and Telegram trade follow-up (`telegram_trade_followup_enabled=True`) run for demo reconciliation only, and `deploy/precheck.sh` enforces the VST-only host invariant.
- **No tests for the sake of tests**: Do NOT write unit tests for private `_`-methods, Telegram card texts, temporary strategy thresholds/filters, or internal mocks (`unittest.mock` / `MagicMock` / `monkeypatch` on detectors). Keep `tests/` strictly limited to core config, API cache/read-only safety, and DB/Parquet/VST storage invariants. For every change, run the verification gate:
  `.venv/bin/ruff check . && .venv/bin/pyright && .venv/bin/python -m compileall -q -x '/\.venv(/|$)' . && EDGEHUNTER_PYTHON=.venv/bin/python bash deploy/precheck.sh && node --check delivery/static/app.js && .venv/bin/pytest -q && git diff --check`
- Live state lives in `data/edgehunter_v2_clean.db` (SQLite WAL) and `data/parquet/` (compacted daily via `storage.parquet_compact`). Open SQLite strictly read-only (`?mode=ro` + `PRAGMA query_only=ON`) for diagnostics and never checkpoint the live WAL or delete history/recorder data without explicit authorization.
- Workspace rules, skills, MCP skeleton, and the read-only auditor spec live under `.agents/` (`rules/`, `skills/`, `agents/`, `mcp_config.json`).
- For rollout and post-restart verification, follow `deploy/OVERHAUL_ROLLOUT.md`, run `.venv/bin/python3 tools/live_smoke.py`, and inspect live `journalctl -u edgehunter-engine -u edgehunter-delivery` logs for errors/tracebacks.

## Режим критического аудита (Adversarial Audit Protocol)
1. **Игнорируй докстринги, комментарии и README на старте:** формулируй поведение функции только по исполняемому коду. Любое расхождение между комментарием/документацией и фактическим кодом фиксируй как баг.
2. **Данные первичны (Data-First):** при анализе работы системы сначала проверь живые таблицы БД, логи ошибок и статистику исходов (read-only), и только потом переходи к чтению кода.
3. **Ищи способы сломать логику:** для каждого фильтра, цикла и состояния FSM проверяй граничные значения, деление на ноль, математически недостижимые условия, бесконечные зависания и гонки между потоками/таймфреймами.
4. **Торговый скепсис:** оценивай сигналы не по «красоте паттерна», а по исполнимости (fill rate), соотношению MFE/MAE, выживаемости стопа на сквизах и чистому матожиданию после комиссий.
5. **Запрет на комплименты:** не хвали архитектуру и не пиши общих обзоров. Выдавай только факты, номера строк, SQL-цифры и конкретные дефекты.
