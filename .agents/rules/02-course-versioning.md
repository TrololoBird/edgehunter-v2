---
description: Course signal versioning, admission invariants, and diagnostics rules
---

1. **Logic Version Cohorts**: `SIGNAL_LOGIC_VERSION` in `strategies/course.py` (currently `21`) governs signal IDs (`v{version}:...`), SignalBook active monitoring, and `/api/stats` default cohort filtering. Bump `SIGNAL_LOGIC_VERSION` whenever signal geometry, admission filters, or soft/hard gate semantics change.
2. **Active Symbol Policy**: `storage/repos/signals.py` (`_superseded_pending`) enforces at most one active `Course` signal per symbol (`COURSE_ACTIVE_SYMBOL`), allowing strictly higher timeframes (`TF_RANK[new] > TF_RANK[old]`) to supersede an unfilled lower-TF `PENDING` setup (`SUPERSEDED_BY_HTF`). Do not allow lower-TF setups to cancel already-admitted HTF `PENDING` signals.
3. **Admission and execution**: Use the [Course v21 specification](../../docs/COURSE_V21_SPEC.md) for current geometry, admission, virtual tracks and VST execution. Verify changes against the executable paths cited there.
4. **Structured Reject Telemetry**: Always populate `z_30m`, `price_z_age_s`, `adverse_price_z`, `adverse_oi_cvd`, `adverse_btc`, `btc_dp15`, `btc_dp30`, and `session_tag` in `strategies/diagnostics.py` (`data/course_rejections.jsonl`).
