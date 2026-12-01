"""Closed-bar structure signal geometry and admission."""

from __future__ import annotations

import math

from core.math_utils import round_to_tick
from core.types import MarketSnapshot, SignalPlan, Zone
from engine.course_structure import TF_RANK, atr14, closed_series, confirmed_pivots, senior_timeframes, structure_bounds
from snapshot.store import TIMEFRAME_MS

SIGNAL_LOGIC_VERSION = 9
TRADE_TFS = ("15m", "1h", "4h")
TP2_MAX_FRACTION = {"15m": .15, "1h": .25, "4h": .30}
TARGET_NET_R = 3.0
STRATEGIES = {
    "POC": "TREND_BREAKOUT",
    "FLIP_POC": "TREND_BREAKOUT",
    "TRIANGLE": "PATTERN_EXPANSION",
    "FLAG": "PATTERN_EXPANSION",
    "WEDGE": "PATTERN_EXPANSION",
    "STOP_VOLUME": "TREND_BREAKOUT",
    "RANGE": "ABSORPTION_BOUNCE",
    "PP_EARLY": "SFP_REVERSAL",
    "PP_TRUE": "SFP_REVERSAL",
}


def higher_context(zone, levels, trends, market_price=None):
    meta = zone.structure
    seniors = senior_timeframes(meta.timeframe)
    if not seniors:
        return None
    tf = seniors[0]
    prices = (meta.poc,) if market_price is None else (meta.poc, market_price)
    enclosing = [z.structure for z in levels if z.is_active and z.structure is not None
                 and z.structure.timeframe == tf
                 and z.structure.kind in {"RANGE", "POC", "STOP_VOLUME", "FLIP_POC", "PP_EARLY", "PP_TRUE"}
                 and any(z.structure.base_low <= price <= z.structure.base_high for price in prices)]
    opposing = [level for level in enclosing if level.direction != meta.direction]
    if opposing:
        latest = max(opposing, key=lambda level: level.breakout_at_ms)
        return {"tf": tf, "direction": latest.direction, "source": latest.kind}
    trend = trends.get(tf, 0)
    if trend and ("LONG" if trend > 0 else "SHORT") != meta.direction:
        return {"tf": tf, "direction": "LONG" if trend > 0 else "SHORT", "source": "trend"}
    if enclosing:
        latest = max(enclosing, key=lambda level: level.breakout_at_ms)
        return {"tf": tf, "direction": latest.direction, "source": latest.kind}
    return {"tf": tf, "direction": meta.direction, "source": "trend"} if trend else None


def _targets(zone, levels, bars, entry, sign, *, stop, tick, rounding):
    meta = zone.structure
    intermediate, main = [], []
    for other in levels:
        t = other.structure
        if t is None or not other.is_active or t.direction == meta.direction:
            continue
        price = other.low if sign > 0 else other.high
        gap = TF_RANK[t.timeframe] - TF_RANK[meta.timeframe]
        if sign * (price - entry) <= 0:
            continue
        if 0 <= gap <= 1:
            main.append((price, t.timeframe, "zone"))
        elif gap == -1:
            intermediate.append((price, t.timeframe, "zone"))
    if meta.kind == "RANGE":
        bound = meta.base_high if sign > 0 else meta.base_low
        if sign * (bound - entry) > 0:
            main.append((bound, meta.timeframe, "range"))
    if not main:
        for pivot in confirmed_pivots(bars):
            if pivot.side != sign or sign * (pivot.price - entry) <= 0:
                continue
            if any((b.high >= pivot.price if sign > 0 else b.low <= pivot.price) for b in bars[pivot.index+1:]):
                continue
            main.append((pivot.price, meta.timeframe, "swing"))
    main.sort(key=lambda candidate: abs(candidate[0] - entry))
    risk = sign * (entry - stop)
    if risk > 0 and entry > 0:
        for candidate in main:
            target = round_to_tick(candidate[0], tick, rounding)
            reward = sign * (target - entry)
            if target > 0 and reward / entry <= TP2_MAX_FRACTION[meta.timeframe] and reward / risk >= TARGET_NET_R:
                return intermediate, candidate
    return intermediate, main[0] if main else None


def price_admission(snapshot: MarketSnapshot, plan: SignalPlan) -> str | None:
    price = snapshot.price
    if price is None or not math.isfinite(price) or price <= 0:
        return "DATA_DEGRADED"
    sign = 1 if plan.direction == "LONG" else -1
    if sign * (price - plan.sl) <= 0:
        return "STOP_ALREADY_REACHED"
    if sign * (price - plan.tp1) >= 0:
        return "TP1_ALREADY_REACHED"
    if plan.entry_mode == "next_open":
        risk = sign * (price - plan.sl)
        reward = sign * (plan.tp2 - price)
        if risk <= 0 or reward / risk < TARGET_NET_R:
            return "CHASE_REJECTED"
    return None


def course_decisions(snapshot: MarketSnapshot, levels: list[Zone], trends: dict[str, int], *,
                     diagnostics: dict | None = None, phase_context: dict | None = None
                     ) -> list[tuple[Zone, SignalPlan | None, str | None]]:
    grouped = {tf: closed_series(snapshot, tf) for tf in TRADE_TFS}
    atrs = {tf: atr14(bars) for tf, bars in grouped.items()}
    tick, price = snapshot.tick_size, snapshot.price
    daily = closed_series(snapshot, "1d", lookback=1)
    decisions = []
    regime = phase_context or {}

    def evaluate(zone):
        if (regime.get("phase") in {"IGNITION", "EXPANSION", "SHAKEOUT", "CLIMAX", "DUMP"}
                or abs(regime.get("move_24h_pct") or 0) >= 30
                or regime.get("funding_hours") == 1 or abs(regime.get("funding_8h") or 0) >= 0.0008):
            return None, "COURSE_PUMP_DUMP_REGIME"
        meta = zone.structure
        tf = meta.timeframe
        bars, atr = grouped[tf], atrs[tf]
        metrics = diagnostics.setdefault(zone.zone_id, {}) if diagnostics is not None else {}
        if not tick or tick <= 0 or not math.isfinite(tick) or not atr:
            return None, "DATA_DEGRADED"
        if (not price or not math.isfinite(price) or price <= 0 or snapshot.price_ts_ms is None
                or not 0 <= snapshot.as_of_ms - snapshot.price_ts_ms <= 60_000):
            return None, "COURSE_STALE_PRICE"
        sign = 1 if meta.direction == "LONG" else -1
        close = bars[-1].ts_ms + TIMEFRAME_MS[tf]
        htf = higher_context(zone, levels, trends, price)
        if htf and htf["direction"] != meta.direction:
            return None, "COURSE_HTF_CONFLICT"
        is_pp = meta.kind.startswith("PP_")
        mode = "next_open" if is_pp and meta.retest_at_ms == close else "limit"
        if mode == "limit" and zone.touches and (is_pp or meta.kind in {"POC", "FLIP_POC"}):
            return None, "COURSE_USED_LEVEL"
        entry = round_to_tick(bars[-1].close if mode == "next_open" else meta.poc, tick, "nearest")
        metrics["entry_dist_atr"] = abs(price - entry) / atr
        if mode == "limit":
            entry_limit = (3 if tf in {"1h", "4h"} else 2) * atr
            if meta.kind == "RANGE" and abs(price - entry) > min(entry_limit, (meta.base_high - meta.base_low) / 4):
                return None, "COURSE_RANGE_TOO_FAR"
            if abs(price - entry) > entry_limit:
                return None, "COURSE_ENTRY_TOO_FAR"
            if meta.reacted:
                return None, "COURSE_USED_LEVEL"
            if sign * (price - entry) <= 0:
                return None, "COURSE_LEVEL_CROSSED"
        low, high = structure_bounds(meta)
        boundary = low if sign > 0 else high
        protection_source = meta.setup_origin or "structure"
        if is_pp:
            bases = [other.structure for other in levels if other.is_active and other.structure is not None
                     and other.structure.kind in {"STOP_VOLUME", "RANGE"}
                     and other.structure.direction == meta.direction
                     and other.structure.timeframe == tf
                     and other.structure.started_at_ms >= meta.started_at_ms
                     and other.structure.base_low <= meta.poc <= other.structure.base_high]
            tighter = [(structure_bounds(base)[0 if sign > 0 else 1], base.kind) for base in bases]
            boundary, protection_source = max(
                ((price, source) for price, source in [(boundary, protection_source), *tighter]
                 if 0 < sign * (entry - price)), key=lambda item: sign * item[0], default=(boundary, protection_source))
            low, high = (boundary, high) if sign > 0 else (low, boundary)
        buffer = .25 * atr
        rounding = "floor" if sign > 0 else "ceil"
        stop = round_to_tick(boundary - sign * buffer, tick, rounding)
        intermediate, target = _targets(zone, levels, bars, entry, sign, stop=stop, tick=tick, rounding=rounding)
        if target is None:
            return None, "COURSE_NO_STRUCTURAL_TARGET"
        target_price, target_tf, target_kind = target
        metrics.update(target_price=target_price, target_source_tf=target_tf, target_kind=target_kind)
        tp2 = round_to_tick(target_price, tick, rounding)
        if min(entry, stop, tp2) <= 0 or sign * (entry - stop) <= 0:
            return None, "COURSE_INVALID_GEOMETRY"
        distance_fraction = abs(tp2 - entry) / entry
        if distance_fraction > TP2_MAX_FRACTION[tf]:
            return None, "COURSE_TP2_TOO_FAR"
        risk = sign * (entry - stop)
        rr = sign * (tp2 - entry) / risk
        metrics["rr_gross"] = rr
        if rr < TARGET_NET_R:
            return None, "COURSE_RR_BELOW_3"
        target1, tf1, kind1 = min(
            (item for item in intermediate if 0 < sign * (item[0] - entry) < sign * (tp2 - entry)),
            key=lambda item: abs(item[0] - entry), default=(entry + sign * 1.5 * risk, None, "1.5R"),
        )
        tp1 = round_to_tick(target1, tick, rounding)
        if not 0 < sign * (tp1 - entry) < sign * (tp2 - entry):
            return None, "COURSE_INVALID_TP1"
        target_distance = abs(tp2 - entry) / atr
        metrics["geometry"] = {
            "value_low": zone.low, "value_high": zone.high, "protective_boundary": boundary,
            "protection_source": protection_source, "stop_buffer_atr": .25, "stop_buffer": buffer,
            "tp1_source": {"kind": kind1, "tf": tf1}, "tp1_rr": abs(tp1-entry) / risk,
            "tp2_source": {"kind": target_kind, "tf": target_tf}, "tp2_dist_atr": target_distance,
            "tp2_dist_pct": 100 * distance_fraction,
            "rr": rr, "swing_extended": tf in {"5m", "15m"} and target_distance > 12,
            "htf_context": htf, "entry_revision_ms": meta.entry_revision_ms,
        }
        key = f"v{SIGNAL_LOGIC_VERSION}:{zone.zone_id}:{meta.kind}:{meta.entry_revision_ms or (close if mode == 'next_open' else meta.breakout_at_ms)}"
        plan = SignalPlan(key, snapshot.symbol, STRATEGIES[meta.kind], meta.direction, "PENDING",
                          close, close, entry, stop, tp1, tp2, 0.0, rr, zone.zone_id, None,
                          meta.kind, tf, tf, mode, low, high)
        if tf in {"15m", "1h"} and daily:
            bar = daily[-1]
            direction = 1 if plan.direction == "LONG" else -1
            if bar.low <= plan.entry <= bar.high and direction * (bar.close - bar.open) < 0:
                metrics["geometry"]["wick_trap_1d"] = True
        reason = price_admission(snapshot, plan)
        return (None, reason) if reason else (plan, None)

    for zone in levels:
        if zone.is_active and zone.structure is not None and zone.structure.timeframe in TRADE_TFS:
            decisions.append((zone, *evaluate(zone)))
    return sorted(decisions, key=lambda item: (
        item[1] is None, -TF_RANK[item[0].structure.timeframe],
        abs((price or 0) - item[0].structure.poc), -item[0].structure.breakout_at_ms,
    ))
