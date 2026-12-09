---
description: Course signal versioning, admission invariants, and diagnostics rules
---

1. **Logic Version Cohorts**: `SIGNAL_LOGIC_VERSION` in `strategies/course.py` (currently `17`) governs signal IDs (`v{version}:...`), SignalBook active monitoring, and `/api/stats` default cohort filtering. Bump `SIGNAL_LOGIC_VERSION` whenever signal geometry, admission filters, or soft/hard gate semantics change.
2. **Active Symbol Policy**: `storage/repos/signals.py` (`_superseded_pending`) enforces at most one active `Course` signal per symbol (`COURSE_ACTIVE_SYMBOL`), allowing strictly higher timeframes (`TF_RANK[new] > TF_RANK[old]`) to supersede an unfilled lower-TF `PENDING` setup (`SUPERSEDED_BY_HTF`). Do not allow lower-TF setups to cancel already-admitted HTF `PENDING` signals.
3. **Adverse Flush & Admission Semantics (v17)**:
   - Configure OI/CVD flush percentage via `course_adverse_flush_oi_pct` (`EDGEHUNTER_COURSE_ADVERSE_FLUSH_OI_PCT`, default `1.5`).
   - `4h` `limit` and `1h` `FRESH`/`DOUBLE_TRAP` `limit` candidates record `ADVERSE_FLUSH_CONTEXT` (`geometry["adverse_flush_context"] = True`) instead of blocking admission.
   - `15m` setups and `next_open` entries hard-reject with `COURSE_ADVERSE_FLUSH`.
   - Entry distance bounds (`COURSE_ENTRY_TOO_FAR`) are `2.0 ATR` (`15m`), `4.0 ATR` (`1h`), and `5.0 ATR` (`4h`).
   - `limit` entries reject with `COURSE_TOO_CLOSE_TO_TP1` when progress toward `TP1` exceeds `35%` (`beyond_tp1_progress_limit`).
   - `BASE_ON_BASE` buffer is capped at `min(0.05 * entry, 0.15 * W)`.
4. **Structured Reject Telemetry**: Always populate `z_30m`, `price_z_age_s`, `adverse_price_z`, `adverse_oi_cvd`, `adverse_btc`, `btc_dp15`, `btc_dp30`, and `session_tag` in `strategies/diagnostics.py` (`data/course_rejections.jsonl`).
