> **STATUS: HISTORICAL ARCHIVE — устарело; актуальные спецификации: docs/SPEC_V2.md и docs/COURSE_V21_SPEC.md**
> Все ограничения, настройки и планы ниже относятся к описанному периоду. Действующие документы — [SPEC_V2.md](./SPEC_V2.md) и [COURSE_V21_SPEC.md](./COURSE_V21_SPEC.md).
> Ограничения и предложения для Course v15/v16 и read-only dry-run относятся к тому аудиту.

# Course v16 Engineering Specification & Overnight Dry-Run

> **Status:** Design & Read-Only Dry-Run (no changes to `strategies/course.py`, `SIGNAL_LOGIC_VERSION = 15` remains active).
> **Evidence Base:** Overnight crash (`2026-12-04 13:30 UTC` – `2026-12-05 04:45 UTC`), Audit A (`signals` v12–v15 + `439` active `zones`), and `Prizrak_Trade` methodology.

---

## 1. Empirical Context (Why `v15` Was Silent Overnight & Why `v15` Trades Lost)

1. **Overnight Crash (`2026-12-04 22:48–23:09 UTC` bottom):**
   - `BTCUSDT`: `52,775 → 41,689.5 (-21.01%)`, `max15m = -9.61%`, `max1h = -14.36%`, bounce `+8.80%` (`reclaim = 59.4%`).
   - CORE Alts: `-28%` to `-50.76%` (`XPLUSDT -50.76%`, `COMPUSDT -49.94%`, `MARSCOINUSDT -40.70%`, `PORTALUSDT -38.69%`).
   - `edgehunter-engine` was continuously `READY (70/70)` from `21:47:06 UTC` to `04:24:20 UTC`.
2. **`course_rejections.jsonl` (18h, `11,110` rows across `920` unique zones):**
   - `COURSE_ADVERSE_FLUSH`: `4,484` (`40.4%` rows / `55.7%` zones; `4,260` `SHORT`, `254` `LONG`)
   - `COURSE_ENTRY_TOO_FAR`: `1,964` (`17.7%` / `33.2%` zones)
   - `COURSE_USED_LEVEL`: `1,703` (`15.3%` / `31.5%` zones)
   - `COURSE_PUMP_DUMP_REGIME`: `704` (`6.3%` / `18.9%` zones)
   - `COURSE_HTF_CONFLICT`: `631` (`5.7%` / `21.2%` zones)
   - `STOP_TOO_WIDE`: `566` (`5.1%` / `10.7%` zones)
3. **Historical `v15` Losses (`PAXGUSDT` & `XAUTUSDT` `4h LONG`):**
   - Both were `PP_EARLY` (`3`-touch early structure) with `base_on_base` pointing to a `1h PP_TRUE` zone right below (`short_stop_warning=True`), placing `SL` directly above the `1h PP_TRUE` `POC`. Both hit `SL` (`-1.0 R`, `MFE = 0.07–0.086 R`).

---

## 2. Seven-Point Specification for `Course v16`

### Point 1 — `profile_method` Propagation (`poc_source` / `volume_method`)
- **Root Cause Found:** `engine/course_structure.py` (`base_profile`, L149–155) already computes and stores `profile_method` (`"typical_price_1m_quote_volume"` vs `"body70_wicks30"`) in `StructureLevel` and `zones.structure_json` (`45` vs `44` among active POC zones = `50.6%` `1m_profile`). However, `strategies/course.py` does not copy `meta.profile_method` into `setup_json` (`context_snapshot.geometry`), causing `live_smoke.py` `lifecycle_cohorts` to show `profile_method: null`.
- **v16 Change:** Propagate `profile_method: meta.profile_method` into `geometry` in `strategies/course.py` and `storage/repos/signals.py`.
- **Risk:** Zero behavioral risk (telemetry only). Enables cohort-level comparison of `1m_profile` vs `body70_wicks30` fill/win rates.

### Point 2 — `PP_EARLY` Discipline + `base_on_base` (`strategies/course.py`)
- **Problem:** `PP_EARLY` accounts for `54.9%` (`241/439`) of active zones and `100%` (`2/2`) of `v15` `SL` losses (`PAXGUSDT`, `XAUTUSDT`).
- **v16 Rule:**
  - When `setup_kind == "PP_EARLY"` and `base_on_base` detects an underlying `PP_TRUE` / `POC` zone with `short_stop_warning == True` (i.e. `SL` of `PP_EARLY` sits `< 0.5 ATR` above the underlying `POC`/`VA`):
    - **Reject `PP_EARLY` standalone entry** (`COURSE_PP_EARLY_UNDER_BASE`) or **switch entry/SL to the underlying `PP_TRUE`/`POC` base** (`entry = base.poc`, `sl = base.sl`) if `RR_net >= 3.0` and `risk_atr <= 3.0`.
  - Additionally, require `PP_EARLY` to have `1h` or `4h` HTF alignment (no counter-trend `PP_EARLY`).
- **Risk:** Reduces signal frequency on `PP_EARLY`, directly eliminating the `PAXG`/`XAUT` liquidity-stop trap.

### Point 3 — Freshness FSM (`FRESH → WEAKENED → USED`) Aligned with `Prizrak_Trade`
- **Problem:** `COURSE_USED_LEVEL` rejected `290` unique zones (`31.5%`) overnight, including `OPUSDT 1h POC LONG` which hit `TP1 (+2.01 R)` in the dry-run. Currently (`engine/course_structure.py` + `strategies/course.py:247,319`), a shallow wick touching the outer boundary (`zone.high_price` for support) can mark a zone `WEAKENED`/`USED` without ever entering the volume core (`[value_low, value_high]` / `POC`).
- **v16 Rule:**
  - **Core-entry test:** A zone transitions `FRESH → WEAKENED` only if price penetrates into the volume core (`low <= value_high` for `LONG` or `high >= value_low` for `SHORT` — or `>= 35%` into `[base_low, base_high]` for wick zones). Outer-edge front-runs (`< 0.15 * W` penetration) keep `FRESH`.
  - **Confirmed `USED`:** `WEAKENED → USED` requires a meaningful reaction (`>= 1.0 * ATR` or `>= 1.5 * risk_distance` bounce away from the zone) after the core test, rather than micro-noise.
- **Risk:** Moderate. Must keep `WEAKENED` requiring `WATCH` confirmation (`confirmed_watch`) so dead/broken zones are not re-entered blindly.

### Point 4 — Decouple `COURSE_ACTIVE_SYMBOL` (`4h` Far Limit vs `1h` Working Setup)
- **Problem:** `strategies/fsm.py` (`COURSE_ACTIVE_SYMBOL`) blocks a closer `1h` setup whenever a distant `4h` `PENDING` limit order (`> 3.0 ATR` away) already exists on the same symbol.
- **v16 Rule:**
  - Allow `1` active `1h` setup alongside a `4h` `PENDING` limit if:
    1. `abs(price - 4h_entry) / 4h_atr >= 3.0`, AND
    2. `1h_tp1` does not cross `4h_entry` (or `1h` is in the same direction and finishes before `4h` fills).
  - Maximum concurrent exposure per symbol remains `1` `IN_TRADE` position (if `1h` fills, cancel/suspend the `4h` `PENDING` limit; if `4h` fills first, cancel `1h`).
- **Risk:** Low, provided mutual exclusion on `IN_TRADE` is strictly enforced.

### Point 5 — Calibration of `COURSE_ADVERSE_FLUSH` and `COURSE_HTF_CONFLICT`
- **Problem & Empirical Proof from Overnight Dry-Run:**
  - `COURSE_ADVERSE_FLUSH` was the #1 rejection (`40.4%` rows): `4,260` `SHORT` rejections (during sharp bounces) and `254` `LONG` rejections (during crashes).
  - **Critical finding:** In the overnight dry-run, **`5/5` (`100%`)** of `1h LONG` zones that were rejected by `COURSE_ADVERSE_FLUSH` and simulated anyway **stopped out at `-1.0 R` (`SL`)**!
- **v16 Rule:**
  - **Do NOT relax `COURSE_ADVERSE_FLUSH` for `LONG`s during active crash (`z_30m <= -3.0` or `adverse_btc`)** — `Prizrak_Trade` explicitly forbids catching falling knives without a pause/reclaim.
  - **Only allow `WATCH` / post-flush admission** once `z_30m` normalizes (`> -2.0`) or `15m` prints a higher-low / reclaim bar.
  - For **`COURSE_HTF_CONFLICT`**: keep blocking `15m` counter-trend; on `1h`/`4h`, allow `COUNTER_TREND` only for `POC`/`PP_TRUE` with `RR_net >= 3.5` and explicit `COUNTER_TREND` tag (see Point 6).

### Point 6 — `COUNTER_TREND` Mode & Breakeven (`BE`) Telemetry
- **v16 Rule:**
  - Tag setups opposing `1d`/`4h` trend as `COUNTER_TREND` in `setup_json` and Telegram cards.
  - Add a third theoretical outcome track `TRACK_C_BE_1R` (move `SL → entry` after `+1.0 R` MFE) alongside `TRACK_A_BE` and `TRACK_B_HOLD` to measure whether `Prizrak_Trade` early BE management improves expectancy.
- **Risk:** Zero live risk (telemetry & tagging only).

### Point 7 — Stop Sizing (`0.15 * W`, `3 * ATR` cap) and `45%` to `TP1`
- **Finding:** `STOP_TOO_WIDE` (`566` rejections, `10.7%` zones) and `COURSE_STOP_TOO_TIGHT` (`108` rejections) acted appropriately during `-30%..-50%` alt volatility where `1h` ATR expanded sharply.
- **v16 Decision:** **Keep unchanged** (`0.15 * W` buffer, `3 * ATR` max stop, `45%` to `TP1`). No empirical evidence justifies loosening stop caps during crash spikes.

---

## 3. Read-Only Dry-Run Replay on Overnight Dump (`v15` vs `v16`)

Simulated on `94` unique `1h`/`4h` strong zones (`POC`, `PP_TRUE`, `FLIP_POC`, `RANGE`) rejected overnight by `COURSE_ADVERSE_FLUSH` / `COURSE_USED_LEVEL` / `COURSE_HTF_CONFLICT`, replayed bar-by-bar on `1m` Parquet candles:

| Metric | Actual `Course v15` | Projected `v16` (all 94 relaxed) | Projected `v16` (Recommended: keep `ADVERSE_FLUSH` on `LONG`) |
|---|---|---|---|
| **Admitted `1h`/`4h` plans** | `0` | `94` | `~28` (`USED_LEVEL` + `HTF_CONFLICT`) |
| **`NOT_FILLED`** | — | `87` | `~27` |
| **Filled** | `0` | `7` | `1` (`OPUSDT 1h POC LONG`) |
| **Outcomes** | — | `1 TP1 (+2.01R)`, `6 SL (-1.0R)` | **`1 TP1 (+2.01R)`, `0 SL`** |

### Concrete Overnight Examples from Dry-Run
| Symbol | TF | Kind | Side | `v15` Reject Reason | Entry | SL | TP1 | Outcome | MFE |
|---|---|---|---|---|---|---|---|---|---|
| `OPUSDT` | `1h` | `POC` | `LONG` | `COURSE_USED_LEVEL` | `0.068785` | `0.068379` | `0.069597` | **`TP1`** | `2.01R` |
| `ZECUSDT` | `1h` | `PP_TRUE` | `LONG` | `COURSE_ADVERSE_FLUSH` | `929.34` | `904.99` | `978.03` | `SL` | `0.97R` |
| `ZECUSDT` | `1h` | `PP_TRUE` | `LONG` | `COURSE_ADVERSE_FLUSH` | `811.33` | `807.17` | `819.66` | `SL` | `0.58R` |
| `NEARUSDT` | `1h` | `FLIP_POC` | `LONG` | `COURSE_ADVERSE_FLUSH` | `3.0318` | `3.0145` | `3.0665` | `SL` | `0.36R` |
| `ALGOUSDT` | `1h` | `POC` | `LONG` | `COURSE_ADVERSE_FLUSH` | `0.097443` | `0.094989` | `0.10235` | `SL` | `0.05R` |
| `NEARUSDT` | `1h` | `POC` | `LONG` | `COURSE_ADVERSE_FLUSH` | `3.1209` | `3.0304` | `3.3021` | `SL` | `0.01R` |

### Release Recommendation for `Course v16`
- **Include in `v16`:** Points **1** (`profile_method` propagation), **2** (`PP_EARLY` + `base_on_base` guard), **3** (core-touch `FRESH → WEAKENED → USED`), **4** (`4h`/`1h` `COURSE_ACTIVE_SYMBOL` decoupling), **6** (`COUNTER_TREND` + `TRACK_C_BE_1R` telemetry).
- **Reject / Keep `v15` strict:** Do **NOT** relax `COURSE_ADVERSE_FLUSH` for `LONG` knives (Point 5) and do **NOT** loosen `3 * ATR` stop limits (Point 7).
