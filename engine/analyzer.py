"""Evaluate live Course signals and persist zones and observed anomalies."""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, replace
from typing import Any

from core.math_utils import round_to_tick
from core.types import AnomalyEvent, MarketSnapshot
from data.market_feed import MarketFeed
from engine.detectors.pump_dump import daily_volume_reference
from engine.coin_state import CoinStates, build_coin_state, plan_liquidity
from engine.levels import LevelEngine
from engine.liq_map import stop_liquidation_magnet
from engine.market_diagnostics import primary_book_checklist, thin_book_metrics
from engine.microstructure import detect_market_anomalies
from snapshot.store import TIMEFRAME_MS
from storage.repos.runtime import CoinAnalysisSnapshot
from storage.sqlite_repo import SQLiteRepo
from strategies.course import STRATEGIES as COURSE_STRATEGIES
from strategies.course import course_decisions, course_zone_tier
from strategies.course_context import (
    _btc_changes,
    cme_weekend,
    daily_keltner,
    indicator_context,
    market_indicator_context,
    session_tag_utc,
    structure_telemetry,
)
from strategies.diagnostics import record_course_rejection
from strategies.market_context import flow_confirmation

_SNAPSHOT_SEQ_FIELDS = (
    "candles_1m", "candles_5m", "candles_15m", "candles_1h", "candles_4h",
    "candles_1d", "candles_1w", "zones", "anomalies", "liq_levels", "bids", "asks",
)


def _freeze_seq(value: Any) -> Any:
    if value is None or isinstance(value, tuple):
        return value
    if isinstance(value, Iterable) and not isinstance(value, (str, bytes, dict)):
        return tuple(value)
    return value


def _freeze_snapshot(snapshot: Any) -> Any:
    if not isinstance(snapshot, MarketSnapshot):
        return snapshot
    changes: dict[str, Any] = {}
    for field in _SNAPSHOT_SEQ_FIELDS:
        val = getattr(snapshot, field, None)
        if val is not None and not isinstance(val, tuple):
            changes[field] = _freeze_seq(val)
    return replace(snapshot, **changes) if changes else snapshot


def _shallow_derivatives(raw: dict[str, Any] | None) -> dict[str, Any] | None:
    if raw is None:
        return None
    out = dict(raw)
    venues = raw.get("venues")
    if isinstance(venues, dict):
        out["venues"] = {k: dict(v) if isinstance(v, dict) else v for k, v in venues.items()}
    return out


@dataclass(frozen=True, slots=True)
class _DetachedStoreView:
    derivatives_snapshot: dict[str, Any] | None

    def derivatives(self, _symbol: str, **_snapshot_context: Any) -> dict[str, Any] | None:
        """Return the value already captured for the detached evaluation."""
        return self.derivatives_snapshot


@dataclass(frozen=True, slots=True)
class _DetachedFeedView:
    store: _DetachedStoreView
    leverage: float | None
    mmr: float
    ls_ratios_val: Any
    spot_act_val: str | None
    univ_status_val: dict[str, Any]
    premium_hist_val: tuple[tuple[int, float], ...]
    mark_basis_hist_val: tuple[tuple[int, float], ...]
    mark_idx_val: dict[str, Any] | None
    funding_hist_val: tuple[Any, ...]
    pred_fund_val: dict[str, Any]
    hlp_pos_val: float | None
    data_gaps_val: tuple[str, ...]

    def leverage_tier(self, _symbol: str) -> tuple[float | None, float]:
        return self.leverage, self.mmr

    def long_short_ratios(self, _symbol: str) -> Any:
        return self.ls_ratios_val

    def spot_activity(self, _symbol: str, _as_of_ms: int) -> str | None:
        return self.spot_act_val

    def universe_status(self, _symbol: str) -> dict[str, Any]:
        return self.univ_status_val

    def premium_index_history(self, _symbol: str) -> tuple[tuple[int, float], ...]:
        return self.premium_hist_val

    def mark_index_basis_history(self, _symbol: str) -> tuple[tuple[int, float], ...]:
        return self.mark_basis_hist_val

    def breakout_mark_index(self, _symbol: str, _stamp: int) -> dict[str, Any] | None:
        return self.mark_idx_val

    def funding_history(self, _symbol: str) -> tuple[Any, ...]:
        return self.funding_hist_val

    def predicted_fundings(self, _symbol: str) -> dict[str, Any]:
        return self.pred_fund_val

    def hlp_position_usd(self, _symbol: str) -> float | None:
        return self.hlp_pos_val


@dataclass(frozen=True, slots=True)
class _DetachedCoinStatesView:
    walls: tuple[dict[str, Any], ...]

    def book_walls(self, _snapshot: Any, _feed: Any) -> tuple[dict[str, Any], ...]:
        return self.walls


def _compute_analysis_stage1(
    snapshot: Any,
    level_engine: LevelEngine | None,
    detached_feed: _DetachedFeedView,
    detached_coin_states: _DetachedCoinStatesView,
    oi_samples: tuple[Any, ...],
    positions: Any,
    phase_copy: dict[str, Any] | None,
    data_gaps: tuple[str, ...],
    hl_wallet_coverage: dict[str, Any] | None,
    macro_events: tuple[Any, ...],
    btc_dp15: float | None,
    btc_dp30: float | None,
) -> tuple[Any, Any, tuple[Any, ...], Any]:
    engine = level_engine if level_engine is not None else LevelEngine()
    selection = engine.build(snapshot)
    snapshot_with_zones = replace(snapshot, zones=selection.zones)
    anomalies = tuple(detect_market_anomalies(snapshot_with_zones, selection.zones, oi_samples))
    state = build_coin_state(
        snapshot_with_zones,
        feed=detached_feed,
        samples=oi_samples,
        positions=positions,
        phase=phase_copy,
        trends=selection.structure_trends,
        zones=selection.zones,
        coin_states=detached_coin_states,
        data_gaps=data_gaps,
        hl_wallet_coverage=hl_wallet_coverage,
    )
    # The limit-entry embargo applies only to market-moving USD calendar events.
    macro_window = any(
        isinstance(row, dict)
        and row.get("currency") == "USD"
        and row.get("impact") in ("High", "Medium")
        and isinstance(row.get("ts_ms"), (int, float))
        and -30 * 60_000 <= row["ts_ms"] - snapshot_with_zones.as_of_ms <= 30 * 60_000
        for row in macro_events
    )
    weekend, cme_closed = cme_weekend(snapshot_with_zones.as_of_ms)
    keltner = daily_keltner(snapshot_with_zones)
    tags = {
        **state.context_tags,
        "macro_window": macro_window,
        "btc_change_15m": btc_dp15,
        "btc_dp15": btc_dp15,
        "btc_dp30": btc_dp30,
        "weekend_cme_cohort": weekend,
        "weekend_cme_closed": cme_closed,
        "session_tag": session_tag_utc(snapshot_with_zones.as_of_ms),
        "daily_keltner": keltner,
        "course_htf": {
            tf: trend for tf, trend in (selection.structure_trends or {}).items()
            if tf in {"1h", "4h", "1d"}
        },
    }
    state = replace(state, context_tags=tags)
    return selection, snapshot_with_zones, anomalies, state


def _compute_course_stage(
    snapshot: Any,
    selection: Any,
    phase_copy: dict[str, Any] | None,
    admission_context: dict[str, Any],
) -> tuple[list[Any], dict[str, Any]]:
    diagnostics: dict[str, Any] = {}
    evaluation = course_decisions(
        snapshot,
        list(selection.structure_levels),
        dict(selection.structure_trends or {}),
        diagnostics=diagnostics,
        phase_context=phase_copy,
        **admission_context,
    )
    return evaluation, diagnostics


def _plan_target_zones(snapshot, selection, plan, geometry, long):
    target_zones = {}
    for target in ("tp1", "tp2"):
        source = geometry[f"{target}_source"]
        if source["kind"] != "zone":
            continue
        candidates = [
            level for level in selection.structure_levels
            if level.is_active and level.structure.timeframe == source["tf"]
            and level.side == ("resistance" if long else "support")
            and round_to_tick(
                level.low if long else level.high, snapshot.tick_size,
                "floor" if long else "ceil",
            ) == getattr(plan, target)
        ]
        if candidates:
            match = min(candidates, key=lambda level: level.low if long else -level.high)
            target_zones[target] = (match.low, match.high)
    return target_zones


def _build_plan_context(
    snapshot: Any,
    selection: Any,
    state: Any,
    diagnostics: dict[str, Any],
    plan: Any,
    zone: Any,
) -> dict[str, Any]:
    geometry = diagnostics[zone.zone_id]["geometry"]
    flipped_from = next((level.structure for level in selection.structure_levels
                         if level.zone_id == zone.structure.flipped_from), None)
    long = plan.direction == "LONG"
    target_zones = _plan_target_zones(snapshot, selection, plan, geometry, long)
    base_interval_extreme = None
    if zone.structure.profile_method == "pivot_wick":
        base_interval_extreme = zone.structure.wick_low if long else zone.structure.wick_high
    return {
        **state.market_context(),
        **indicator_context(snapshot, plan, zone.structure),
        **structure_telemetry(snapshot, zone.structure, flipped_from),
        "base_interval_extreme": base_interval_extreme,
        "pre_base_swing_extreme": geometry.get("pre_base_swing_extreme"),
        **{name: geometry[name] for name in (
            "flow_perp_ratio", "quote_vol_15m", "base_oi_build_pct", "trapped_oi_ratio", "oi_context",
        )},
        "geometry": geometry,
        "course_score": geometry["course_score"],
        "score_breakdown": geometry["score_breakdown"],
        "target_zones": target_zones,
        "liquidity": plan_liquidity(snapshot, plan, state),
        "funding_8h": state.context_tags.get("binance_funding_8h"),
    }


@dataclass(frozen=True, slots=True)
class _SnapshotFlows:
    observations: tuple[Any, ...]
    chart: tuple[Any, ...]
    oi_samples: tuple[Any, ...]


def _stop_magnet_risks(bins, active_signal_rows):
    stop_risks = {}
    if bins:
        for row in active_signal_rows:
            setup = json.loads(row["setup_json"] or "{}")
            magnet = stop_liquidation_magnet(
                row["direction"], row["sl_price"], setup.get("structure_atr"), bins,
            )
            if magnet is not None:
                stop_risks[row["signal_id"]] = magnet
    return stop_risks


def _build_coin_snapshot_payload(
    snapshot: Any,
    state: Any,
    selection: Any,
    decisions: list[dict[str, Any]],
    flow_evidence: _SnapshotFlows,
    live_candles: dict[str, dict[str, Any]],
    books: dict[str, Any],
    active_signal_rows: tuple[dict[str, Any], ...],
    anomalies: tuple[Any, ...],
    derivatives: dict[str, Any] | None,
    phase_copy: dict[str, Any] | None,
    in_core: bool,
) -> CoinAnalysisSnapshot:
    bid, ask = (snapshot.bids or ((0, 0),))[0][0], (snapshot.asks or ((0, 0),))[0][0]
    spread = 20_000 * (ask - bid) / (ask + bid) if 0 < bid <= ask else None
    stop_risks = _stop_magnet_risks(state.liquidation.bins, active_signal_rows)
    context = flow_confirmation(snapshot, flow_evidence.observations, oi_qty_samples=flow_evidence.oi_samples)
    thin_book = thin_book_metrics(snapshot.candles_1m or (), None, books, as_of_ms=snapshot.as_of_ms)
    orderbook_ok, wide_spread = primary_book_checklist(snapshot.bids, snapshot.asks)
    has_oi = (
        (derivatives or {}).get("oi_usd") is not None
        or bool(flow_evidence.oi_samples)
        or any(f.oi_usd is not None or f.oi_agg_usd is not None for f in flow_evidence.observations[-10:])
    )
    market: dict[str, Any] = {
        **thin_book,
        **daily_volume_reference(snapshot),
        "orderbook_wide_spread": wide_spread,
        "risk_tags": ["THIN_BOOK_RISK"] if thin_book["thin_book_risk"] else [],
        "stop_liquidation_magnets": stop_risks,
        "spread_bps": spread,
        "derivatives": derivatives,
        "live_candles": live_candles,
        "price_ts_ms": snapshot.price_ts_ms,
        "flow_anchor_issues": context.anchor_issues,
        "latest_anomaly": max(anomalies, key=lambda item: item.ts_ms) if anomalies else None,
        "checklist": {
            "price": snapshot.price is not None,
            "atr": snapshot.atr_15m is not None,
            "atr_by_tf": {
                "15m": snapshot.atr_15m is not None,
                "1h": snapshot.atr_1h is not None,
                "4h": snapshot.atr_4h is not None,
            },
            "orderbook": "wide_spread" if wide_spread else orderbook_ok,
            "oi": has_oi,
        },
        "universe": {"symbol_contour": state.universe},
        "backside_short_plan": (phase_copy or {}).get("backside_short_plan"),
        "continuation_long_plan": (phase_copy or {}).get("continuation_long_plan"),
        "pump_trade_plan": (phase_copy or {}).get("pump_trade_plan"),
    }
    market["coin_state"] = {
        **state.market_context(),
        **({
            "macro_invalidation": phase_copy.get("macro_invalidation"),
            "local_invalidation": phase_copy.get("local_invalidation"),
            "local_hl_5m": phase_copy.get("local_hl_5m"),
            "backside_short_plan": phase_copy.get("backside_short_plan"),
            "continuation_long_plan": phase_copy.get("continuation_long_plan"),
            "pump_trade_plan": phase_copy.get("pump_trade_plan"),
        } if isinstance(phase_copy, dict) else {}),
    }
    if in_core:
        market["indicator_context"] = {
            **market_indicator_context(snapshot, "15m", None),
            "timeframe": "15m",
            "anchor": "price",
        }
    return CoinAnalysisSnapshot.from_analysis(
        snapshot, state, selection, decisions, flow_evidence.chart,
        rvol=context.rvol, post_impulse=None, market=market,
    )


async def admit_course_candidate(repo, zone, plan, reason, as_of_ms, build_context, *, admit=None):
    if plan is None:
        return reason
    if reason == "COURSE_SCORE_WATCH":
        return await repo.signal_blocker(zone, plan) or reason
    if reason is not None:
        return reason
    blocker = await repo.signal_blocker(zone, plan)
    if blocker is not None:
        return blocker
    ctx = await asyncio.to_thread(build_context)
    return await (admit or repo.admit_signal)(zone, plan, as_of_ms, lambda: ctx)


def _detach_coin_states(snapshot, feed, coin_states):
    walls_raw = (coin_states if coin_states is not None else CoinStates()).book_walls(snapshot, feed)
    walls = tuple(dict(w) for w in (walls_raw or ()))
    return _DetachedCoinStatesView(walls=walls)


def _leverage_tier(feed, symbol):
    tier_fn = getattr(feed, "leverage_tier", None)
    if callable(tier_fn):
        leverage, mmr = tier_fn(symbol)
    else:
        leverage = getattr(feed, "maximum_leverage", lambda _: None)(symbol)
        mmr = 0.005
    return leverage, mmr


def _detach_feed(feed, symbol, as_of_ms, derivatives, data_gaps):
    leverage, mmr = _leverage_tier(feed, symbol)
    raw_ls = getattr(feed, "long_short_ratios", lambda _: None)(symbol)
    ls_ratios = dict(raw_ls) if isinstance(raw_ls, dict) else raw_ls
    spot_act = getattr(feed, "spot_activity", lambda *_: None)(symbol, as_of_ms)
    univ_status = dict(getattr(feed, "universe_status", lambda _: {})(symbol) or {})
    premium_hist = getattr(feed, "premium_index_history", lambda _: ())(symbol)
    mark_basis_hist = getattr(feed, "mark_index_basis_history", lambda _: ())(symbol)
    mark_idx_raw = getattr(feed, "breakout_mark_index", lambda *_: None)(symbol, as_of_ms)
    mark_idx = dict(mark_idx_raw) if isinstance(mark_idx_raw, dict) else None
    funding_hist = tuple(getattr(feed, "funding_history", lambda _: ())(symbol) or ())
    pred_fund = dict(getattr(feed, "predicted_fundings", lambda _: {})(symbol) or {})
    hlp_pos = getattr(feed, "hlp_position_usd", lambda _: None)(symbol)
    detached_feed = _DetachedFeedView(
        store=_DetachedStoreView(derivatives),
        leverage=leverage,
        mmr=mmr,
        ls_ratios_val=ls_ratios,
        spot_act_val=spot_act,
        univ_status_val=univ_status,
        premium_hist_val=premium_hist,
        mark_basis_hist_val=mark_basis_hist,
        mark_idx_val=mark_idx,
        funding_hist_val=funding_hist,
        pred_fund_val=pred_fund,
        hlp_pos_val=hlp_pos,
        data_gaps_val=data_gaps,
    )
    return detached_feed


def _detach_external_context(external):
    raw_positions = getattr(external, "hyperliquid_positions", external)
    if isinstance(raw_positions, tuple):
        positions: Any = raw_positions
    elif isinstance(raw_positions, dict):
        positions = dict(raw_positions)
    elif isinstance(raw_positions, Iterable) and not isinstance(raw_positions, (str, bytes)):
        positions = tuple(raw_positions)
    else:
        positions = raw_positions
    raw_hl_cov = getattr(external, "hl_wallet_coverage", None)
    hl_wallet_coverage = dict(raw_hl_cov) if isinstance(raw_hl_cov, dict) else raw_hl_cov
    raw_macro = (getattr(external, "macro", {}) or {}).get("macro_calendar") or ()
    macro_events = tuple(dict(r) if isinstance(r, dict) else r for r in raw_macro)
    return positions, hl_wallet_coverage, macro_events


def _nearest_anomaly_zone(selection, zone_id):
    if zone_id is None:
        return None
    return next((zone for zone in selection.zones if zone.zone_id == zone_id), None)


async def _persist_market_structure(repo, symbol, selection, anomalies):
    if repo is None:
        return
    await repo.replace_active_zones(symbol, selection.zones)
    for anomaly in anomalies:
        nearest_zone = _nearest_anomaly_zone(selection, anomaly.nearest_zone_id)
        if nearest_zone is not None:
            await repo.upsert_zone(nearest_zone)
        await repo.write_anomaly(AnomalyEvent(
            anomaly.event_id, anomaly.symbol, anomaly.ts_ms, anomaly.kind,
            anomaly.z_score, anomaly.value_usd, anomaly.nearest_zone_id,
            anomaly.nearest_zone_label, anomaly.in_zone, anomaly.zone_distance_atr, anomaly.context,
        ))


def _publish_coin_state(coin_states, feed, as_of_ms, state):
    if coin_states is not None:
        state = coin_states.publish(state)
        breadth = coin_states.core_breadth(feed.symbols, as_of_ms)
        state = replace(state, context_tags={**state.context_tags, "core_breadth": breadth})
    return state


@dataclass(frozen=True, slots=True)
class _AnalysisProjection:
    snapshot: Any
    state: Any
    selection: Any
    oi_samples: tuple[Any, ...]
    anomalies: tuple[Any, ...]
    derivatives: dict[str, Any] | None
    phase: dict[str, Any] | None
    in_core: bool


def _active_live_candles(feed, symbol, as_of_ms):
    return {
        tf: {
            "ts_ms": bar.ts_ms, "open": bar.open, "high": bar.high, "low": bar.low,
            "close": bar.close, "volume": bar.volume,
            "quote_volume": bar.quote_volume, "taker_buy_quote": bar.taker_buy_quote,
        }
        for tf in TIMEFRAME_MS
        if (bar := feed.live_candle(symbol, tf)) is not None
        and bar.ts_ms <= as_of_ms < bar.ts_ms + TIMEFRAME_MS[tf]
    }


async def _publish_analysis(publish_snapshot, feed, repo, projection, decisions):
    if publish_snapshot is None:
        return
    snapshot, state = projection.snapshot, projection.state
    symbol, as_of_ms = snapshot.symbol, snapshot.as_of_ms
    flows = tuple(feed.store.flow_points(symbol, as_of_ms=as_of_ms, max_items=500) or ())
    chart_flows = tuple(feed.store.chart_flow_points(symbol, as_of_ms=as_of_ms) or ())
    live_candles = _active_live_candles(feed, symbol, as_of_ms)
    _, raw_books = feed.diagnostic_market_inputs(symbol, as_of_ms, include_trades=False)
    books = {venue: dict(frame) if isinstance(frame, dict) else frame for venue, frame in raw_books.items()}
    active_rows: tuple[dict[str, Any], ...] = ()
    if repo is not None and state.liquidation.bins:
        active_rows = tuple(dict(r) for r in await repo.active_signals(symbol))
    coin_snap = await asyncio.to_thread(
        _build_coin_snapshot_payload,
        snapshot,
        state,
        projection.selection,
        list(decisions),
        _SnapshotFlows(flows, chart_flows, projection.oi_samples),
        live_candles,
        books,
        active_rows,
        projection.anomalies,
        projection.derivatives,
        projection.phase,
        projection.in_core,
    )
    await publish_snapshot(coin_snap)


def _course_affected_tfs(selection):
    return tuple(
        tf for tf in ("15m", "1h", "4h") if any(
            z.is_active and z.structure.timeframe == tf and z.structure.kind in COURSE_STRATEGIES
            for z in selection.structure_levels
        )
    )


def _archive_degraded(archive_decisions, projection, univ_status):
    snapshot, selection, state = projection.snapshot, projection.selection, projection.state
    anomalies, in_core = projection.anomalies, projection.in_core
    if archive_decisions is not None:
        archive_decisions(snapshot, selection, projection.phase, None, (), (), univ_status, state.data_gaps)
    strategies = tuple(dict.fromkeys(COURSE_STRATEGIES.values()))
    return {
        "zone_count": len(selection.zones),
        "structure_levels": selection.structure_levels,
        "anomaly_count": len(anomalies),
        "course_data_gaps": state.data_gaps if in_core else (),
        "course_structure_counts": selection.structure_counts if in_core else {},
        "course_affected_tfs": _course_affected_tfs(selection) if in_core else (),
        "strategy_results": {"DATA_DEGRADED": len(strategies)},
        "strategy_results_by_strategy": {strategy: {"DATA_DEGRADED": 1} for strategy in strategies},
        "degraded_fields_by_strategy": {
            strategy: dict.fromkeys(state.data_gaps, 1) for strategy in strategies
        },
    }


def _spot_turnover_at(spot_points, stamp):
    latest = next((p for p in reversed(spot_points) if p.ts_ms <= stamp), None)
    anchor = next((p for p in reversed(spot_points) if p.ts_ms <= stamp - 900_000), None)
    if latest and anchor and stamp - latest.ts_ms <= 60_000 and stamp - anchor.ts_ms <= 960_000:
        return max(0.0, (latest.spot_quote_volume or 0) - (anchor.spot_quote_volume or 0))
    return 0.0


def _course_flow_at_close(snapshot, store, symbol, as_of_ms, spot_points):
    bar_flow = None
    if quarter_bars := snapshot.candles_15m:
        quarter_close = quarter_bars[-1].ts_ms + TIMEFRAME_MS["15m"]
        if quarter_close <= as_of_ms:
            flow_at_close = store.course_entry_flow(symbol, as_of_ms=quarter_close)
            bar_flow = (
                flow_at_close["spot_cvd"]["delta_15m"], flow_at_close["futures_cvd"]["delta_15m"],
                _spot_turnover_at(spot_points, quarter_close),
            )
    return bar_flow


def _estimated_oi(store, symbol, as_of_ms, oi_samples):
    estimated_oi = {
        p.ts_ms: p.oi_usd / p.mark_price for p in store.chart_flow_points(symbol, as_of_ms=as_of_ms)
        if p.oi_usd is not None and p.mark_price and p.mark_price > 0
    }
    # Prefer the direct quantity series throughout its coverage to avoid switching units inside a base.
    if oi_samples:
        estimated_oi = {ts: qty for ts, qty in estimated_oi.items() if ts < oi_samples[0][0]}
    estimated_oi.update(oi_samples)
    return estimated_oi


def _copy_course_events(rows):
    return tuple(dict(row) if isinstance(row, dict) else row for row in (rows or ()))


async def _course_admission_context(snapshot, state, repo, feed, oi_samples, bar_decisions, btc_dp15, btc_dp30):
    symbol, as_of_ms = snapshot.symbol, snapshot.as_of_ms
    recent_anom, recent_brk = await repo.recent_course_events(symbol, as_of_ms) if repo else ((), ())
    flow_points = feed.store.flow_points(symbol, as_of_ms=as_of_ms)
    spot_points = [p for p in flow_points if p.spot_quote_volume is not None]

    bar_flow = _course_flow_at_close(snapshot, feed.store, symbol, as_of_ms, spot_points)
    estimated_oi = _estimated_oi(feed.store, symbol, as_of_ms, oi_samples)
    return {
        "bar_decisions": bar_decisions,
        "oi_quantities": tuple(sorted(estimated_oi.items())),
        "spot_quote_vol_15m": _spot_turnover_at(spot_points, as_of_ms),
        "bar_flow": bar_flow,
        "recent_anomalies": _copy_course_events(recent_anom),
        "recent_breakouts": _copy_course_events(recent_brk),
        "spot_cvd_15m": state.spot_cvd_15m,
        "futures_cvd_15m": state.futures_cvd_15m,
        "oi_chg_15m": state.oi_chg_15m,
        "btc_dp15": btc_dp15,
        "btc_dp30": btc_dp30,
        "orderbook_walls": state.orderbook_walls,
        "macro_window": bool(state.context_tags.get("macro_window")),
        "liquidation_bins": state.liquidation.bins,
        "top_magnet": state.liquidation.top_magnet,
        "bottom_magnet": state.liquidation.bottom_magnet,
    }


async def _evaluate_course(in_core, snapshot, state, selection, phase_copy, repo, feed,
                           oi_samples, bar_decisions, btc_dp15, btc_dp30):
    if not in_core:
        return [], {}, phase_copy, None
    admission_context = await _course_admission_context(
        snapshot, state, repo, feed, oi_samples, bar_decisions, btc_dp15, btc_dp30,
    )
    course_phase = {
        **(phase_copy or {}),
        "funding_24h": state.context_tags.get("funding_cum_24h"),
        "funding_crowded_tag": state.context_tags.get("funding_crowded_tag"),
    }
    evaluation, diagnostics = await asyncio.to_thread(
        _compute_course_stage, snapshot, selection, course_phase, admission_context,
    )
    return evaluation, diagnostics, course_phase, admission_context


def _record_decision_rejection(snapshot, zone, plan, strategy, reason, metrics):
    if plan is not None and reason:
        metrics["zone_tier"] = course_zone_tier(reason)
        if isinstance(metrics.get("geometry"), dict):
            metrics["geometry"]["zone_tier"] = metrics["zone_tier"]
    if reason:
        record_course_rejection(snapshot, zone, strategy, reason, metrics)


async def _course_decision_record(decision, snapshot, state, selection, diagnostics, repo, as_of_ms, admit_course):
    zone, plan, reason = decision.zone, decision.plan, decision.final_reason
    await asyncio.sleep(0)
    strategy = COURSE_STRATEGIES[zone.structure.kind]
    metrics = diagnostics.get(zone.zone_id, {})
    admission_status = "not_evaluated"
    if repo is not None and decision.evaluation_status != "not_evaluated":
        reason = await admit_course_candidate(
            repo, zone, plan, reason, as_of_ms,
            lambda plan=plan, zone=zone: _build_plan_context(snapshot, selection, state, diagnostics, plan, zone),
            admit=admit_course,
        )
        if decision.final_reason is None:
            admission_status = "rejected" if reason else "passed"
    _record_decision_rejection(snapshot, zone, plan, strategy, reason, metrics)
    return _decision_payload(decision, zone, plan, reason, admission_status, strategy, metrics)


def _decision_payload(decision, zone, plan, reason, admission_status, strategy, metrics):
    return {
        "zone_id": zone.zone_id,
        "tf": zone.structure.timeframe,
        "geometry_result": decision.geometry_result,
        "live_veto_codes": decision.live_veto_codes,
        "evaluation_status": decision.evaluation_status,
        "admission_status": admission_status,
        "admission_reason": reason if admission_status == "rejected" else None,
        "direction": zone.structure.direction,
        "strategy_id": strategy,
        "reject_reason": reason,
        "matched": reason is None,
        "signal_id": plan.signal_id if plan and reason is None else None,
        "freshness": zone.structure.freshness,
        "zone_tier": metrics.get("zone_tier"),
        "geometry": metrics.get("geometry"),
        "watch_confirmation": metrics.get("watch_confirmation"),
        "course_score": metrics.get("course_score"),
        "score_breakdown": metrics.get("score_breakdown"),
    }


async def _admit_evaluated_decisions(evaluation, snapshot, state, selection, diagnostics, repo, as_of_ms, admit_course):
    strategy_results: Counter[str] = Counter()
    strategy_results_by_strategy: dict[str, Counter[str]] = {}
    snapshot_decisions: list[dict[str, Any]] = []
    for decision in evaluation:
        record = await _course_decision_record(
            decision, snapshot, state, selection, diagnostics, repo, as_of_ms, admit_course,
        )
        snapshot_decisions.append(record)
        code = record["reject_reason"] or "MATCHED"
        strategy = record["strategy_id"]
        strategy_results[code] += 1
        strategy_results_by_strategy.setdefault(strategy, Counter())[code] += 1
    return snapshot_decisions, strategy_results, strategy_results_by_strategy


async def analyze_market(
    snapshot: Any,
    feed: MarketFeed,
    external: Any,
    repo: SQLiteRepo,
    *,
    phase_context=None,
    admit_course=None,
    retire_pending=None,
    coin_states=None,
    level_engine=None,
    publish_snapshot=None,
    bar_decisions=None,
    archive_decisions=None,
) -> dict[str, Any]:
    # Capture mutable inputs on the event loop before doing analysis in a worker.
    snapshot = _freeze_snapshot(snapshot)
    symbol, as_of_ms = snapshot.symbol, snapshot.as_of_ms
    in_core = symbol in feed.symbols
    data_gaps = tuple(feed.incomplete_signal_data(symbol, as_of_ms) or ())
    oi_samples = tuple(feed.pump_dump_oi(symbol) or ())
    derivatives = _shallow_derivatives(feed.store.derivatives(symbol, as_of_ms=as_of_ms))
    btc_dp15, btc_dp30 = _btc_changes(snapshot, feed.store)
    detached_coin_states = _detach_coin_states(snapshot, feed, coin_states)
    detached_feed = _detach_feed(feed, symbol, as_of_ms, derivatives, data_gaps)
    positions, hl_wallet_coverage, macro_events = _detach_external_context(external)
    phase_copy = dict(phase_context) if isinstance(phase_context, dict) else None

    selection, snapshot, anomalies, state = await asyncio.to_thread(
        _compute_analysis_stage1,
        snapshot,
        level_engine,
        detached_feed,
        detached_coin_states,
        oi_samples,
        positions,
        phase_copy,
        data_gaps,
        hl_wallet_coverage,
        macro_events,
        btc_dp15,
        btc_dp30,
    )

    await _persist_market_structure(repo, symbol, selection, anomalies)
    state = _publish_coin_state(coin_states, feed, as_of_ms, state)
    projection = _AnalysisProjection(snapshot, state, selection, oi_samples, anomalies, derivatives, phase_copy, in_core)
    univ_status = detached_feed.univ_status_val

    if state.data_gaps:
        await _publish_analysis(publish_snapshot, feed, repo, projection, [])
        return _archive_degraded(archive_decisions, projection, univ_status)

    evaluation, diagnostics, course_phase, admission_context = await _evaluate_course(
        in_core, snapshot, state, selection, phase_copy, repo, feed,
        oi_samples, bar_decisions, btc_dp15, btc_dp30,
    )
    if retire_pending is not None:
        await retire_pending(snapshot, evaluation, selection.structure_levels)

    snapshot_decisions, strategy_results, strategy_results_by_strategy = await _admit_evaluated_decisions(
        evaluation, snapshot, state, selection, diagnostics, repo, as_of_ms, admit_course,
    )
    if archive_decisions is not None:
        archive_decisions(snapshot, selection, course_phase, admission_context, evaluation, snapshot_decisions, univ_status, ())
    await _publish_analysis(publish_snapshot, feed, repo, projection, snapshot_decisions)
    return {
        "zone_count": len(selection.zones),
        "structure_levels": selection.structure_levels,
        "anomaly_count": len(anomalies),
        "course_structure_counts": selection.structure_counts if in_core else {},
        "strategy_results": dict(strategy_results),
        "strategy_results_by_strategy": {
            strategy: dict(counts) for strategy, counts in strategy_results_by_strategy.items()
        },
        "degraded_fields_by_strategy": {},
        "structure_decisions": snapshot_decisions,
    }
