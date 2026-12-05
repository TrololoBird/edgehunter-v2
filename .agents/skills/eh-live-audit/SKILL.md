---
name: eh-live-audit
description: Inspect live EdgeHunter v2 services, SQLite projections, Parquet freshness, and loop lag strictly read-only.
---

# EdgeHunter Read-Only Live Audit

1. Check systemd unit state and recent journal entries (read-only):
   ```bash
   systemctl status edgehunter-engine.service edgehunter-delivery.service caddy --no-pager
   journalctl -u edgehunter-engine -u edgehunter-delivery -n 50 --no-pager
   ```
2. Run read-only smoke check and two `/api/health` samples 30s apart:
   ```bash
   .venv/bin/python3 tools/live_smoke.py
   curl -s http://127.0.0.1:8765/api/health
   ```
   Verify `lifecycle_state == "READY"`, `engine_rss_bytes`, `engine_threads`, `engine_cpu_pct`, `engine_main_thread_cpu_pct`, and `loop_lag_p95_ms` / `loop_lag_max_ms`.
3. Check per-thread CPU/RSS of `edgehunter-engine` (`/proc/<pid>/task/*/stat`), `edgehunter-delivery`, and `screener.worker`, plus SQLite `PRAGMA user_version`, `delivery_outbox` counts by status (`SENDING`/`AMBIGUOUS`), and `EXPLAIN QUERY PLAN` via strict read-only URI (`file:data/edgehunter_v2_clean.db?mode=ro` + `PRAGMA query_only=ON`).
4. Never restart services or write to live SQLite unless the user explicitly authorizes a rollout.
