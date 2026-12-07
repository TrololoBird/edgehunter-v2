"""Evaluate live Course signals and persist zones and observed anomalies."""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from dataclasses import replace
from typing import Any

from core.math_utils import round_to_tick
from core.types import AnomalyEvent
from data.market_feed import MarketFeed
from engine.liq_map import stop_liquidation_magnet
from engine.market_diagnostics import primary_book_checklist, thin_book_metrics
from engine.coin_state import build_coin_state, plan_liquidity
from engine.levels import LevelEngine
from engine.microstructure import detect_market_anomalies
from storage.repos.runtime import CoinAnalysisSnapshot
from storage.sqlite_repo import SQLiteRepo
from strategies.course import STRATEGIES as COURSE_STRATEGIES
from strategies.course import course_decisions, course_zone_tier
from strategies.course_context import (
    _btc_changes, cme_weekend, course_admission_context, daily_keltner, indicator_context,
    market_indicator_context, session_tag_utc,
)
from strategies.diagnostics import record_course_rejection
from strategies.market_context import flow_confirmation
from strategies.post_impulse import snapshot_post_impulse
from snapshot.store import TIMEFRAME_MS


async def analyze_market(snapshot: Any, feed: MarketFeed, external: Any, repo: SQLiteRepo,
                   *, phase_context=None, admit_course=None, retire_pending=None,
                   coin_states=None, level_engine=None, publish_snapshot=None) -> dict[str, Any]:
    positions = getattr(external, "hyperliquid_positions", external)
    data_gaps = feed.incomplete_signal_data(snapshot.symbol, snapshot.as_of_ms)
    selection = (level_engine or LevelEngine()).build(snapshot)
    await asyncio.sleep(0)
    snapshot = replace(snapshot, zones=selection.zones)
    if repo is not None:
        await repo.replace_active_zones(snapshot.symbol, selection.zones)
    oi_samples = feed.pump_dump_oi(snapshot.symbol)
    anomalies = detect_market_anomalies(snapshot, selection.zones, oi_samples)
    if repo is not None:
        for anomaly in anomalies:
            if anomaly.nearest_zone_id is not None:
                nearest_zone = next((zone for zone in selection.zones
                                     if zone.zone_id == anomaly.nearest_zone_id), None)
                if nearest_zone is not None:
                    await repo.upsert_zone(nearest_zone)
            await repo.write_anomaly(AnomalyEvent(
                anomaly.event_id, anomaly.symbol, anomaly.ts_ms, anomaly.kind,
                anomaly.z_score, anomaly.value_usd, anomaly.nearest_zone_id,
                anomaly.nearest_zone_label, anomaly.in_zone, anomaly.zone_distance_atr, anomaly.context,
            ))
    derivatives = feed.store.derivatives(snapshot.symbol, as_of_ms=snapshot.as_of_ms)
    strategy_results: Counter[str] = Counter()
    strategy_results_by_strategy: dict[str, Counter[str]] = {}
    state = build_coin_state(snapshot, feed=feed, samples=oi_samples, positions=positions,
                             phase=phase_context, trends=selection.structure_trends, zones=selection.zones,
                             coin_states=coin_states, data_gaps=data_gaps,
                             hl_wallet_coverage=getattr(external, "hl_wallet_coverage", None))
    tags = state.context_tags
    events = (getattr(external, "macro", {}) or {}).get("macro_calendar") or ()
    macro_window = any(isinstance(row, dict) and isinstance(row.get("ts_ms"), (int, float))
                       and -15 * 60_000 <= row["ts_ms"] - snapshot.as_of_ms <= 30 * 60_000 for row in events)
    weekend, cme_closed = cme_weekend(snapshot.as_of_ms)
    keltner = daily_keltner(snapshot)
    tags = {
        **tags, "macro_window": macro_window, "btc_change_15m": _btc_changes(snapshot, feed.store)[0],
        "weekend_cme_cohort": weekend, "weekend_cme_closed": cme_closed,
        "session_tag": session_tag_utc(snapshot.as_of_ms),
        "daily_keltner": keltner,
        "course_htf": {tf: trend for tf, trend in (selection.structure_trends or {}).items()
                       if tf in {"1h", "4h", "1d"}},
    }
    state = replace(state, context_tags=tags)
    if coin_states is not None:
        state = coin_states.publish(state)
        breadth = coin_states.core_breadth(feed.symbols, snapshot.as_of_ms)
        state = replace(state, context_tags={**tags, "core_breadth": breadth})

    async def publish(decisions):
        if publish_snapshot is None:
            return
        flows = feed.store.flow_points(snapshot.symbol, as_of_ms=snapshot.as_of_ms, max_items=500)
        bid, ask = (snapshot.bids or ((0, 0),))[0][0], (snapshot.asks or ((0, 0),))[0][0]
        spread = 20_000 * (ask - bid) / (ask + bid) if 0 < bid <= ask else None
        live = {
            tf: {
                "ts_ms": bar.ts_ms, "open": bar.open, "high": bar.high, "low": bar.low,
                "close": bar.close, "volume": bar.volume,
                "quote_volume": bar.quote_volume, "taker_buy_quote": bar.taker_buy_quote,
            }
            for tf in TIMEFRAME_MS
            if (bar := feed.live_candle(snapshot.symbol, tf)) is not None
            and bar.ts_ms <= snapshot.as_of_ms < bar.ts_ms + TIMEFRAME_MS[tf]
        }
        trade_minutes, books = feed.diagnostic_market_inputs(snapshot.symbol, snapshot.as_of_ms)
        stop_risks = {}
        if repo is not None and state.liquidation.bins:
            for row in await repo.active_signals(snapshot.symbol):
                setup = json.loads(row["setup_json"] or "{}")
                magnet = stop_liquidation_magnet(
                    row["direction"], row["sl_price"], setup.get("structure_atr"), state.liquidation.bins,
                )
                if magnet is not None:
                    stop_risks[row["signal_id"]] = magnet

        context = flow_confirmation(snapshot, flows, oi_qty_samples=oi_samples)
        impulse = snapshot_post_impulse(snapshot)
        thin_book = thin_book_metrics(snapshot.candles_1m or (), trade_minutes, books, as_of_ms=snapshot.as_of_ms)
        orderbook_ok, wide_spread = primary_book_checklist(snapshot.bids, snapshot.asks)
        has_oi = (
            (derivatives or {}).get("oi_usd") is not None
            or bool(oi_samples)
            or any(f.oi_usd is not None or f.oi_agg_usd is not None for f in flows[-10:])
        )
        market = {
            **thin_book, "orderbook_wide_spread": wide_spread,
            "risk_tags": ["THIN_BOOK_RISK"] if thin_book["thin_book_risk"] else [],
            "stop_liquidation_magnets": stop_risks,
            "spread_bps": spread, "derivatives": derivatives, "live_candles": live,
            "price_ts_ms": snapshot.price_ts_ms, "flow_anchor_issues": context.anchor_issues,
            "latest_anomaly": max(anomalies, key=lambda item: item.ts_ms) if anomalies else None,
            "checklist": {"price": snapshot.price is not None, "atr": snapshot.atr_15m is not None,
                          "atr_by_tf": {
                              "15m": snapshot.atr_15m is not None,
                              "1h": snapshot.atr_1h is not None,
                              "4h": snapshot.atr_4h is not None,
                          },
                          "orderbook": "wide_spread" if wide_spread else orderbook_ok,
                          "oi": has_oi},
            "universe": {"symbol_contour": state.universe},
            "backside_short_plan": (phase_context or {}).get("backside_short_plan"),
            "continuation_long_plan": (phase_context or {}).get("continuation_long_plan"),
            "pump_trade_plan": (phase_context or {}).get("pump_trade_plan"),
        }
        market["coin_state"] = {
            **state.market_context(),
            **({
                "macro_invalidation": phase_context.get("macro_invalidation"),
                "local_invalidation": phase_context.get("local_invalidation"),
                "local_hl_5m": phase_context.get("local_hl_5m"),
                "backside_short_plan": phase_context.get("backside_short_plan"),
                "continuation_long_plan": phase_context.get("continuation_long_plan"),
                "pump_trade_plan": phase_context.get("pump_trade_plan"),
            } if isinstance(phase_context, dict) else {}),
        }
        if snapshot.symbol in feed.symbols:
            market["indicator_context"] = {
                **market_indicator_context(snapshot, "15m", None),
                "timeframe": "15m", "anchor": "price",
            }
        chart_flows = feed.store.chart_flow_points(snapshot.symbol, as_of_ms=snapshot.as_of_ms)
        await publish_snapshot(CoinAnalysisSnapshot.from_analysis(
            snapshot, state, selection, decisions, chart_flows, rvol=context.rvol, post_impulse=impulse, market=market,
        ))

    if state.data_gaps:
        await publish([])
        strategies = tuple(dict.fromkeys(COURSE_STRATEGIES.values()))
        return {
            "zone_count": len(selection.zones),
            "structure_levels": selection.structure_levels,
            "anomaly_count": len(anomalies),
            "strategy_results": {"DATA_DEGRADED": len(strategies)},
            "strategy_results_by_strategy": {strategy: {"DATA_DEGRADED": 1} for strategy in strategies},
            "degraded_fields_by_strategy": {
                strategy: dict.fromkeys(state.data_gaps, 1) for strategy in strategies
            },
        }

    def context(plan, zone):
        geometry = diagnostics[zone.zone_id]["geometry"]
        target_zones = {}
        long = plan.direction == "LONG"
        for target in ("tp1", "tp2"):
            source = geometry[f"{target}_source"]
            if source["kind"] != "zone":
                continue
            candidates = [level for level in selection.structure_levels
                          if level.is_active and level.structure.timeframe == source["tf"]
                          and level.side == ("resistance" if long else "support")
                          and round_to_tick(level.low if long else level.high, snapshot.tick_size,
                                            "floor" if long else "ceil") == getattr(plan, target)]
            if candidates:
                match = min(candidates, key=lambda level: level.low if long else -level.high)
                target_zones[target] = (match.low, match.high)
        return {
            **state.market_context(),
            **indicator_context(snapshot, plan, zone.structure),
            "geometry": geometry,
            "target_zones": target_zones,
            "liquidity": plan_liquidity(snapshot, plan, state),
            "funding_8h": (derivatives or {}).get("funding_8h"),
        }

    diagnostics = {}
    evaluation = []
    if snapshot.symbol in feed.symbols and snapshot.has_spot_market is True:
        admission_context = await course_admission_context(snapshot, feed.store, state, repo)
        evaluation = course_decisions(
            snapshot, list(selection.structure_levels),
            selection.structure_trends or {}, diagnostics=diagnostics, phase_context=phase_context,
            **admission_context,
        )
        await asyncio.sleep(0)
    if retire_pending is not None:
        await retire_pending(snapshot, evaluation, selection.structure_levels)
    snapshot_decisions = []
    for zone, plan, reason in evaluation:
        strategy = COURSE_STRATEGIES[zone.structure.kind]
        if plan is not None and repo is not None:
            admit = admit_course or repo.admit_signal
            reason = await admit(zone, plan, snapshot.as_of_ms, lambda: context(plan, zone))
        metrics = diagnostics.get(zone.zone_id, {})
        if plan is not None and reason:
            metrics["zone_tier"] = course_zone_tier(reason)
            if isinstance(metrics.get("geometry"), dict):
                metrics["geometry"]["zone_tier"] = metrics["zone_tier"]
        if reason:
            record_course_rejection(snapshot, zone, strategy, reason, metrics)
        snapshot_decisions.append({
            "zone_id": zone.zone_id, "direction": zone.structure.direction,
            "strategy_id": strategy, "reject_reason": reason,
            "matched": reason is None, "signal_id": plan.signal_id if plan and reason is None else None,
            "freshness": zone.structure.freshness,
            "zone_tier": metrics.get("zone_tier"),
            "geometry": metrics.get("geometry"),
            "watch_confirmation": metrics.get("watch_confirmation"),
        })
        code = reason or "MATCHED"
        strategy_results[code] += 1
        strategy_results_by_strategy.setdefault(strategy, Counter())[code] += 1
    await publish(snapshot_decisions)
    return {
        "zone_count": len(selection.zones),
        "structure_levels": selection.structure_levels,
        "anomaly_count": len(anomalies),
        "strategy_results": dict(strategy_results),
        "strategy_results_by_strategy": {
            strategy: dict(counts) for strategy, counts in strategy_results_by_strategy.items()
        },
        "degraded_fields_by_strategy": {},
        "structure_decisions": snapshot_decisions,
    }
