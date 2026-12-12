---
description: Course signal versioning, admission invariants, and diagnostics rules
---

1. **Logic version.** `strategies/course.py:SIGNAL_LOGIC_VERSION` is the source of truth. The current cohort is v25. Signal IDs and the default stats cohort use that value. Add a new cohort only when the release explicitly changes the version.
2. **Active symbol policy.** `storage/repos/signals.py` checks active and duplicate plans during admission. A strictly higher timeframe may supersede a junior unfilled `PENDING` plan. Preserve the explicit distant 4h pending exception for a 1h candidate.
3. **Admission and model outcomes.** Follow the [Course v25 specification](../../docs/COURSE_V25_SPEC.md) and verify the executable paths. The 15m cache holds bar geometry and score. Live vetoes are reevaluated. BingX VST demo auto-execution defaults to paused.
4. **Reject telemetry.** Keep `logic_version`, `z_30m`, `price_z_age_s`, `adverse_price_z`, `adverse_oi_cvd`, `adverse_btc`, `btc_dp15`, `btc_dp30` and `session_tag` in the Course JSONL trail. Use null for unavailable values.
