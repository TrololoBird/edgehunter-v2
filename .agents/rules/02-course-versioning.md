---
description: Course signal versioning, admission invariants, and diagnostics rules
---

1. **Logic Version Cohorts**: `SIGNAL_LOGIC_VERSION` in `strategies/course.py` (currently `20`) governs signal IDs (`v{version}:...`), SignalBook active monitoring, and `/api/stats` default cohort filtering. Bump `SIGNAL_LOGIC_VERSION` whenever signal geometry, admission filters, or soft/hard gate semantics change.
2. **Active Symbol Policy**: `storage/repos/signals.py` (`_superseded_pending`) enforces at most one active `Course` signal per symbol (`COURSE_ACTIVE_SYMBOL`), allowing strictly higher timeframes (`TF_RANK[new] > TF_RANK[old]`) to supersede an unfilled lower-TF `PENDING` setup (`SUPERSEDED_BY_HTF`). Do not allow lower-TF setups to cancel already-admitted HTF `PENDING` signals.
3. **Adverse Flush & Admission Semantics (v20)**:
   - Configure OI/CVD flush percentage via `course_adverse_flush_oi_pct` (`EDGEHUNTER_COURSE_ADVERSE_FLUSH_OI_PCT`, default `1.5`).
   - `LONG` setups never get soft flush bypass: active `adverse_flush_flags` always hard-reject `LONG` with `COURSE_ADVERSE_FLUSH`.
   - `SHORT` `4h` `limit` and `SHORT` `1h` `FRESH`/`DOUBLE_TRAP` `limit` candidates record `ADVERSE_FLUSH_CONTEXT` (`geometry["adverse_flush_context"] = True`) instead of blocking admission; `15m` setups and `next_open` entries hard-reject with `COURSE_ADVERSE_FLUSH`.
   - `PP_EARLY` forbids blind `limit` orders (`COURSE_PP_EARLY_REQUIRES_CONFIRMATION`) and is admitted only on confirmed `next_open` reaction.
   - Standalone `15m` zones allow `limit` orders only for `DOUBLE_TRAP`; `FRESH` `15m` zones reject `limit` with `COURSE_WATCH_CONFIRMATION` until confirmed `next_open` retest.
   - `BASE_ON_BASE` protection (`short_stop_warning`) applies to all zone types: shifts `sl` to `bob["sl"]` (buffer capped at `min(0.05 * entry, 0.15 * W)`) or rejects with `COURSE_UNDER_STRONG_BASE` if risk/RR limits fail.
   - `mtf_refined_entry` (`15m` POC inside `1h`/`4h` zone) is applied on `limit` plans when it passes admission/stop limits and improves `rr_net` (`applied: True`).
   - Minimum net R is `2.0` (`TARGET_NET_R_REDUCED`) for `counter_trend` (with `1d` always factored in for `1h`) and `RANGE` box-boundary targets (`target_kind == "range"`), and `3.0` (`TARGET_NET_R`) for trend setups.
   - Entry distance bounds (`COURSE_ENTRY_TOO_FAR`) are `2.0 ATR` (`15m`), `4.0 ATR` (`1h`), and `5.0 ATR` (`4h`).
   - `limit` entries reject with `COURSE_TOO_CLOSE_TO_TP1` when progress toward `TP1` exceeds `35%` (`beyond_tp1_progress_limit`).
   - Pre-level consolidation filter (`COURSE_PRE_LEVEL_CONSOLIDATION`): blind `limit` entries (excluding `next_open` and `DOUBLE_TRAP`) are rejected if `abs(price - entry) < 0.35 * atr` or the last `3` closed working-TF bars consolidate within `<= 1.0 * atr` range with all `close` values `< 0.75 * atr` from `entry`.
   - Sawed level guard (`COURSE_LEVEL_SAWED`, `v20+`): non-`RANGE` zones (`POC`, `FLIP_POC`, `STOP_VOLUME`, `PP_*`) with `zone.touches >= 3` or `>= 3` closed-bar close-side flips across `meta.poc` in the last `16` closed working-TF bars after `breakout_at_ms` are hard-rejected for both `limit` and `next_open` entries.
   - Portfolio same-side limit (`bingx_vst_max_same_side`, default `4`, `0` = unlimited): `BingXVSTAdapter` rejects new candidates with `VST_MAX_SAME_SIDE_LIMIT` when active same-direction trades/pending limits reach the cap (except senior-TF replacement of a same-side junior limit).
   - Breakout trap → breakeven retest (`TRAP_BE_EXIT` / `TRAP_BE_ARMED`, `v18+`): after `2` consecutive closed working-TF bars close beyond the protected level (`entry` for `POC`/`FLIP_POC`/`STOP_VOLUME`/`PP_*`, box boundary for `RANGE`) toward stop without hitting SL, `SignalBook` arms `trap_breakeven` and exits on retest of `entry + cost_pct` (`TRAP_BE_EXIT`), and `BingXVSTAdapter` cancels far `TP1`/`TP2` and places a single `reduceOnly` TP at `entry` ± `0.1%` commission while keeping original `SL`.
4. **Structured Reject Telemetry**: Always populate `z_30m`, `price_z_age_s`, `adverse_price_z`, `adverse_oi_cvd`, `adverse_btc`, `btc_dp15`, `btc_dp30`, and `session_tag` in `strategies/diagnostics.py` (`data/course_rejections.jsonl`).
