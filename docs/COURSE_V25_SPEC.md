# Course v25

Version 25 applies to newly admitted Course plans. Historical rows retain their original geometry and model history. BingX VST auto-execution is paused by default. The previous rules are documented in [Course v24](COURSE_V24_SPEC.md).

## Scoring and admission

The score is the sum of the base, HTF alignment, structure, flow, base OI, indicators, TP1 and context penalties, clamped to 0–100. Admission requires 75 on 15m and 70 on 1h/4h. Scores from 50 to one point below the threshold become WATCH. Both the terminal and Telegram include all nonzero factors and the clamp adjustment when applicable.

- **Flow.** Sign CVD in the trade direction and divide perpetual CVD by the greater of 15m quote turnover and 100,000 USDT. Turnover uses 15 consecutive closed 1m candles when available, with the latest closed 15m candle as fallback. The signed ratio is neutral at absolute values up to 0.02. Between 0.02 and 0.14, the magnitude rises linearly to 11 for positive flow or 10 for negative flow. When Binance Spot is available, a positive signed spot CVD ratio adds up to four points. It uses spot turnover or perpetual turnover with a 50,000 USDT floor and interpolates between 0.03 and 0.14. Round the result to an integer. An adverse-flush warning caps the result at −5.
- **Base OI.** Use local Binance quantity samples, with local USD OI divided by contemporaneous mark price before direct quantity history begins. Require coverage near both ends of the base and a current observation, with a 20-minute tolerance. Measure buildup as peak minus initial OI, divided by initial OI. For buildup of at least 1.5%, retained OI is current minus initial divided by peak minus initial. At retention of at least 40%, add 2–8 points using the lesser of the two linear ramps towards 4% buildup and 65% retention. Fully unwound buildup or a net decline of at least 2% without meaningful buildup subtracts up to five points. On the decline path, the reported base change is the closing OI change. Neutral or insufficient data contributes zero.
- **Cadence.** Higher-timeframe limit plans anchor their geometry to the closed 15m bar. The reusable cache contains closed-bar profile nodes. Scoring, diagnostics and admission are recalculated for each evaluation. Flow and base OI are evaluated at the bar close. Each evaluation rechecks the current quote, distance to entry and targets, macro window, Pump/Dump regime and current Binance funding. SQLite rechecks active and duplicate signals, including when the same bar is evaluated after a previous trade closes. Next-open entries and 15m setups retain their own cadence.
- **Diagnostics.** Course persists `flow_perp_ratio`, `quote_vol_15m`, `base_oi_build_pct`, `trapped_oi_ratio` and `oi_context` for decisions and rejections. The rejection log includes `logic_version` and, where applicable, `limit_bar_close_ms` for cached-family limit evaluations.

## Targets and limit entry

Trend plans use `split_50_50`. Their TP1 must sit between 1.0R and 1.85R and precede TP2 by at least the greater of one tick and 0.15 ATR. Candidate order is the nearest opposing Course zone, the directional liquidation magnet, the most prominent eligible TAP+VAP HVN, then a structural midpoint constrained to the valid corridor. The magnet requires the greater of 15,000 USDT and 5% of 15m quote turnover, with a buffer before the magnet of at least one tick and otherwise the smaller of 0.05 ATR and 0.1% of its price. The final target selection uses the final stop and any HTF-capped TP2. HVN candidates and selection diagnostics remain available.

Counter-trend plans use `tp1_full`. TP1 must satisfy net R of at least 1.8 after costs and may coincide with the main structural target. The plan records TP1 net R as its primary and executable R and stores TP2 net R for reference. SignalBook reads `setup_json.geometry.exit_policy` and falls back to the historical `counter_trend` flag.

For `PP_EARLY`, `PP_TRUE` and `RANGE` limits, consider working-timeframe HVNs in prominence order followed by the previous UTC day’s POC. A tick-rounded candidate must sit inside the first 40% of base depth from the breakout edge and improve the entry price while staying on the valid side of the bar reference price for cached geometry. Re-evaluate the entire geometry and admission for the candidate, including stop bounds, TP1/TP2, HTF barrier and net reward/risk. Keep the original plan if the candidate fails, worsens net R or weakens the original stop protection. Persist applied refinement in `geometry.entry_refinement`.

Zone compactness, the macro window, bidirectional LEVEL_SAWED and the 70 CORE cap still apply. Binance funding vetoes use Binance rates and intervals. The cross-venue rate is separate telemetry.

## Model outcomes and publication

A model result is FLAT when `abs(pnl_r) < 0.005`. Win and loss include the boundaries at +0.005 R and −0.005 R respectively. Win rate uses decisive outcomes as its denominator. Expectancy includes every evaluated result.

Track C arms breakeven after the gross Entry–SL distance. A candle that first arms breakeven and touches both breakeven and the target can yield an ambiguous breakeven outcome when tick order is unavailable. A gap fill at a different price retains its actual model PnL. Sent trade events retain their published timestamp, price and reason. Updated outcomes carry a revision and a data watermark.

Publication before first touch requires two timestamps and sufficient evidence of their order. Acknowledgements inside the candle used as a touch bound are unknown. Missing touches are tracked separately. Expired pending plans with unavailable entry data close with `UNVERIFIABLE_DATA_GAP`.


## Волна 4

New Course decisions are stamped `course_v25_w4`. New SignalBook outcomes are stamped `signal_book_w4`. Historical identifiers remain nullable. `/api/stats` selects the Wave 4 policy for current v25 by default and exposes the policy cohorts and explicit filters. Plan RR, model R from fill and BingX VST demo execution have separate fields.

The actual admission timestamp is a lower bound for both market and limit model fills. An entered trade whose minute history remains unresolved at its holding deadline receives the terminal reason `CENSORED_AFTER_ENTRY`. Verified track exits may remain available and unresolved tracks have no invented return. For limit fills, the journal distinguishes confirmed aggregate trades, a two-tick trade-through in OHLC and touch-only evidence. Markouts use the first confirmed minute closes at or after 1, 5 and 15 minutes from fill.

For 1h and 4h Course models, the journal stores historical Binance settlement carry by track, weighted by the fraction still open at each settlement. Funding-inclusive net R sits beside trading net R. A missing settlement history produces a null carry. Ambiguous model returns use bounds from the actual fill, stop, target, costs and Track B risk scale. `episode_count` reports the number of overlapping-exposure episodes.

While collecting the Wave 4 cohort, freeze setup families, thresholds, execution assumptions and outcome definitions. Archive outside the cohort any later policy change with a new identifier. Evaluate evidence coverage, fills, ACK and touch ordering, MFE/MAE and net expectancy after costs per cohort. VST stays paused pending the independent release criteria in the [system specification](SPEC_V2.md#условия-рассмотрения-разморозки-vst).

### Контрольный протокол офлайн-экспериментов

Окно подбора — с 14 декабря 2026 00:00 UTC до 11 января 2027 00:00 UTC. Контрольное окно — с 11 января до 8 февраля 2027 00:00 UTC. Правая граница исключается. Исходы можно дочитать после конца окна по закреплённому сроку модели.

Эксперименты `range_half` и `no_score` сравниваются по отдельности с `baseline`. Цены восстанавливаются из входов Engine. Контрфактический тест использует время оценки и текущую оценку торговых издержек Course. Траектория A учитывает реальные доли модельных выходов с TP, SL и BE. Издержки модели включают принятую комиссию и спред. Архив минутных свечей оставляет без оценки очередь ордера, фактическое проскальзывание и funding carry. Ветку после реальной публикации считать только по сохранённому Telegram ACK.

Для вывода об улучшении требуется совпадение baseline по полным входам, покрытие не ниже 80%, не менее 100 сопоставимых пар на 20 UTC-днях и нижняя граница 95%-го интервала разницы net R строго выше нуля. Интервал строится повторной выборкой UTC-дней. Неисполненный план с проверенным сроком оценивается в 0R, пропуски данных и неоднозначные исходы исключаются из сравнимой выборки. Итоги каждого варианта публикуются вместе со знаменателями, fill rate, долей неоднозначных и MFE/MAE.

Контрольная зона имеет ту же ширину и направление и отличается по расстоянию до рынка не более чем на 0,25 ATR. Точное равенство расстояний на той же стороне дублировало бы исходную зону. Касание ищется в пределах шести часов, реакция — в пределах 60 минут с порогом 0,5 ATR за границей зоны. Реакции на одной свече с неизвестным порядком выделяются отдельно.
