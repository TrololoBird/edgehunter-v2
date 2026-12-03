---
description: Core operational guardrails for /opt/edgehunter-v2-live
---

1. **Workspace Isolation**: Work strictly inside `/opt/edgehunter-v2-live`. Never modify or delete `/opt/edgehunter` (v1). Do not leave backup files (`.bak`, `.orig`, ad-hoc copies) in the repository.
2. **Analytics Only**: EdgeHunter v2 produces deterministic analytics, Course plans, Pump/Dump regimes, and Grid/DCA manual presets only. Never introduce real-money auto-trading, ML gating, or post-hoc threshold optimization.
3. **BingX VST Only**: All BingX trade-reconciliation hosts must target `https://open-api-vst.bingx.com` (`VST_BASE_URL`). Verify via `deploy/precheck.sh`.
4. **Live State Safety**: Open `data/edgehunter_v2_clean.db` exclusively with `uri=True` `?mode=ro` and `PRAGMA query_only=ON`. Never run `PRAGMA wal_checkpoint`, `DELETE`, `UPDATE`, or prune `data/parquet/` during audits or tests.
5. **Test Policy**: Do not add mock-based offline unit tests (`unittest.mock` / `MagicMock` / `monkeypatch` on core detectors). Use `tmp_path` SQLite/Parquet fixtures and synthetic `MarketSnapshot`/`Candle`/`ScreenerMetrics` objects. Never write to live DB or send Telegram messages inside `pytest`.
6. **Secrets Hygiene**: Never log, print, or commit tokens, BingX keys, Caddy password hashes, or `/etc/edgehunter.env` contents.
