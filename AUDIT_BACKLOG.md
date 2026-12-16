# EdgeHunter v2: verified operating backlog

Baseline 2026-12-16 00:36 UTC, Hostkey. Both services active, READY 70/70; 17 GiB free disk.
SQLite 287 MiB, WAL 4.3 MiB, quick_check ok. No P0 outage at baseline.
Journal keyword counts are occurrences, not independent incidents.

| Priority / ID | Evidence and decision | Status |
|---|---|---|
| P1 / OPS-01 | Existing tools/live_smoke.py treated actual HTTP 404 on a required non-health route as success; old predicate evaluated from source on a live harmless missing-route response. Health also accepted any HTTP 200, including previously captured WARMING_UP. Require successful JSON, READY, full universe and matching service PIDs. | Fixed in this change; smoke gate below. |
| P1 / OPS-02 | Live Delivery had a real 45-second watchdog timeout earlier on Dec 15 UTC. Root cause of that event was not established by the logs; don't raise watchdog or tune it blindly. The 12 PermissionError traces in the last 24 h belong to the separate earlier rollout, corrected by restoring source read permissions. | BLOCKED: need next event with event-loop / sd_notify timing; add read-only diagnostics in next cycle. |
| P2 / CHART-01 | BNB 4h took 7.226 s even after rollout. Prior timeout and this successful sample establish latency, not a universal p95 or proof of mechanism for this URL. Archive work profiling is required before changing cache or loop behavior. | Open. |
| P2 / OPS-03 | Weekly dependency unit is marked failed from cffi 2.0.0 vs ccxt requiring 2.1.1. Installed cffi is now 2.1.1 and pip check passed; this is a historical systemd result, not a current dependency incompatibility. | Observe next scheduled unit run. |
| P2 / SIGNAL-01 | Latest saved Course formation was about 28 h 37 min old at the baseline. READY and a quiet strategy are compatible; no evidence yet that bypassing a filter is justified. | Inspect real near-miss decisions and trace the first new signal through Telegram/demo separately. |
| P1 / COURSE-TP1-01 | Incomplete 1m evidence masked closed post-breakout 4h extrema. Real UNIUSDT and AVAXUSDT archived limits cross the 35% TP1 gate once the missing interval is covered. | Fixed by covering gaps with fully closed structure candles; release gate includes both recorded cases. |
