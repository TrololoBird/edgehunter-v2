"""Closed-bar structure signal geometry and admission."""

from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal
from functools import partial

from core.math_utils import round_to_tick
from core.types import MarketSnapshot, SignalPlan, Zone, course_exit_policy
from engine.volume_profile import hybrid_profile_nodes
from engine.liq_map import LiquidationMagnet, stop_liquidation_magnet
from engine.detectors.pump_dump import daily_volume_reference
from engine.course_structure import (
    TF_RANK,
    atr14,
    closed_series,
    compact_zone,
    is_level_sawed,
    range_wick_intact,
    structure_bounds,
)
from snapshot.store import TIMEFRAME_MS
from strategies.course_decision import CourseDecision
from strategies.course_context import (
    cme_weekend, course_score_route, indicator_context, normalized_flow_score, score_course, session_tag_utc,
    trapped_open_interest,
)

SIGNAL_LOGIC_VERSION = 25
DECISION_POLICY_ID = "course_v25_w4"
TRADE_TFS = ("15m", "1h", "4h")
MTF_OF = {"15m": "5m", "1h": "15m", "4h": "1h"}
ENTRY_DIST_ATR_LIMIT = {"15m": 2.0, "1h": 4.0, "4h": 5.0}
TP2_MAX_FRACTION = {"15m": .15, "1h": .25, "4h": .30}
TP2_MAX_ATR = {"15m": 8.0, "1h": 10.0, "4h": 12.0}
TARGET_NET_R = 2.0
TARGET_NET_R_REDUCED = 1.8
TARGET_NET_R_COUNTER_TREND = 1.8
MIN_STOP_ATR = 0.75
MAX_STOP_ATR = 3.0
MAX_STOP_ATR_BY_TF = {"15m": 4.0, "1h": 4.8, "4h": 4.8}
MIN_STOP_PCT = {"15m": 0.005, "1h": 0.008, "4h": 0.012}
MAX_STOP_PCT = {"15m": 0.035, "1h": 0.065, "4h": 0.065}
CONTEXT_TFS = {"15m": ("1h", "4h"), "1h": ("4h", "1d"), "4h": ("1d",)}
STRATEGIES = {
    "POC": "TREND_BREAKOUT",
    "FLIP_POC": "TREND_BREAKOUT",
    "STOP_VOLUME": "TREND_BREAKOUT",
    "RANGE": "ABSORPTION_BOUNCE",
    "PP_EARLY": "SFP_REVERSAL",
    "PP_TRUE": "SFP_REVERSAL",
}


COURSE_ADMITTED_KINDS = ("POC", "FLIP_POC", "PP_EARLY", "PP_TRUE", "RANGE", "STOP_VOLUME")


def min_target_net_r(*, counter_trend: bool = False, setup_kind: str | None = None) -> float:
    if counter_trend:
        return TARGET_NET_R_COUNTER_TREND
    if setup_kind == "RANGE":
        return TARGET_NET_R_REDUCED
    return TARGET_NET_R


def _has_mtf_break_confirm(zone: Zone, levels: list[Zone], close_ms: int) -> bool:
    meta = zone.structure
    if meta is None or meta.freshness_at_ms is None:
        return False
    mtf_tf = MTF_OF.get(meta.timeframe)
    if not mtf_tf:
        return False
    for other in levels:
        event = other.structure
        if (other.is_active and event is not None and event.timeframe == mtf_tf
                and event.direction == meta.direction and event.kind in {"PP_TRUE", "PP_EARLY"}
                and meta.freshness_at_ms < event.breakout_at_ms <= close_ms
                and (other.structure_confirmed_at is None
                     or other.structure_confirmed_at <= close_ms)):
            return True
    return False


def _structural_stop_anchor(zone: Zone, levels: list[Zone], sign: int, entry: float, boundary: float) -> tuple[float, str]:
    meta = zone.structure
    if meta is None:
        return boundary, "structure"
    mtf_tf = MTF_OF.get(meta.timeframe)
    default_source = meta.setup_origin or "structure"
    if not mtf_tf or entry <= 0:
        return boundary, default_source
    candidates: list[tuple[float, float]] = []
    for other in levels:
        om = other.structure
        if (other.zone_id == zone.zone_id or not other.is_active or om is None
                or om.timeframe != mtf_tf or om.direction != meta.direction
                or om.kind != "STOP_VOLUME"):
            continue
        outer = structure_bounds(om)[0 if sign > 0 else 1]
        dist = sign * (boundary - outer)
        if 0.0 <= dist <= 0.05 * entry:
            candidates.append((dist, outer))
    if candidates:
        _, outer = min(candidates, key=lambda item: item[0])
        return outer, "tf_minus_1_stop_volume"
    return boundary, default_source


def _is_counter_trend(tf: str, htf: list[dict], trends: dict[str, int], direction: str) -> bool:
    if any(item.get("direction") and item["direction"] != direction for item in htf):
        return True
    if tf == "1h":
        trend_1d = trends.get("1d", 0)
        if (direction == "LONG" and trend_1d < 0) or (direction == "SHORT" and trend_1d > 0):
            return True
    return False


def higher_context(zone, levels, trends, market_price=None):
    meta = zone.structure
    prices = (meta.poc,) if market_price is None else (meta.poc, market_price)
    context = []
    for tf in CONTEXT_TFS.get(meta.timeframe, ()):
        enclosing = [z.structure for z in levels if z.is_active and z.structure is not None
                     and z.structure.timeframe == tf and z.structure.kind in STRATEGIES
                     and any(z.structure.base_low <= price <= z.structure.base_high for price in prices)]
        opposing = [level for level in enclosing if level.direction != meta.direction]
        trend = trends.get(tf, 0)
        direction = None
        if trend > 0:
            direction = "LONG"
        elif trend < 0:
            direction = "SHORT"
        source = "trend" if trend else None
        if opposing or (enclosing and direction in (None, meta.direction)):
            level = max(opposing or enclosing, key=lambda item: item.breakout_at_ms)
            direction, source = level.direction, level.kind
        context.append({"tf": tf, "direction": direction, "source": source, "trend": trend})
    return context


def _range_trap_wick(meta, bars, sign):
    base_wick = meta.wick_low if sign > 0 else meta.wick_high
    if meta.kind != "RANGE" or meta.freshness != "DOUBLE_TRAP" or not bars:
        return base_wick
    width = TIMEFRAME_MS[meta.timeframe]
    end_ms = meta.freshness_at_ms
    trap_bars = [
        b for b in bars
        if b.ts_ms >= meta.breakout_at_ms - width
        and (end_ms is None or b.ts_ms + width <= end_ms)
    ]
    if not trap_bars:
        return base_wick
    if sign > 0:
        extreme = min(b.low for b in trap_bars)
        return extreme if base_wick is None else min(base_wick, extreme)
    extreme = max(b.high for b in trap_bars)
    return extreme if base_wick is None else max(base_wick, extreme)


def _swing_wick_target(bars, index, meta, sign):
    bar = bars[index]
    neighbors = (index - 2, index - 1, index + 1, index + 2)
    if sign < 0:
        lows = [bars[j].low for j in neighbors]
        if bar.low > min(lows) or bar.low >= max(lows):
            return None
        beyond_base = meta.base_low is None or bar.low <= meta.base_low
        body = min(bar.open, bar.close)
        return (bar.low, body, body - bar.low, beyond_base)
    highs = [bars[j].high for j in neighbors]
    if bar.high < max(highs) or bar.high <= min(highs):
        return None
    beyond_base = meta.base_high is None or bar.high >= meta.base_high
    body = max(bar.open, bar.close)
    return (bar.high, body, bar.high - body, beyond_base)


def _fallback_swing_levels(bars, meta, sign, atr):
    for i in range(2, len(bars) - 2):
        candidate = _swing_wick_target(bars, i, meta, sign)
        if candidate is None:
            continue
        raw_level, body_level, wick, beyond_base = candidate
        if bars[i].ts_ms < meta.breakout_at_ms and not beyond_base:
            continue
        is_spike = atr is not None and atr > 0 and wick > 1.5 * atr
        level = body_level if is_spike else raw_level
        if meta.base_low < level < meta.base_high:
            continue
        yield level, is_spike


def _fallback_target_in_range(level, entry, sign, min_dist):
    if sign * (level - entry) <= 0:
        return False
    if min_dist > 0 and abs(level - entry) < min_dist:
        return False
    return True


def _fallback_target(zone, bars, entry, sign, atr, *, viable):
    meta = zone.structure
    bound = meta.base_low if sign < 0 else meta.base_high
    clean, clamped = [], []
    min_dist = atr if (atr is not None and atr > 0) else 0.0

    def is_viable(level):
        return _fallback_target_in_range(level, entry, sign, min_dist) and viable(level)

    if bound is not None and math.isfinite(bound) and is_viable(bound):
        clean.append((bound, meta.timeframe, "base"))
    for level, is_spike in _fallback_swing_levels(bars, meta, sign, atr):
        if is_viable(level):
            target_list = clamped if is_spike else clean
            target_list.append((level, meta.timeframe, "swing"))
    return min(clean or clamped, key=lambda candidate: abs(candidate[0] - entry), default=None)


def _structural_target_pools(meta, levels, entry, sign):
    intermediate, same_tf_main, htf_main = [], [], []
    for other in levels:
        t = other.structure
        if (t is None or not other.is_active or t.direction == meta.direction
                or t.kind not in STRATEGIES):
            continue
        price = other.low if sign > 0 else other.high
        gap = TF_RANK[t.timeframe] - TF_RANK[meta.timeframe]
        if sign * (price - entry) <= 0:
            continue
        is_fresh = t.freshness in (None, "FRESH", "DOUBLE_TRAP")
        if gap == 0:
            same_tf_main.append((price, t.timeframe, "zone", is_fresh))
            intermediate.append((price, t.timeframe, "zone"))
        elif gap == 1:
            htf_main.append((price, t.timeframe, "zone", is_fresh))
        elif gap == -1:
            intermediate.append((price, t.timeframe, "zone"))
    _append_range_target(meta, entry, sign, same_tf_main)
    return intermediate, same_tf_main, htf_main


def _append_range_target(meta, entry, sign, targets):
    if meta.kind != "RANGE":
        return
    bound = meta.base_high if sign > 0 else meta.base_low
    if sign * (bound - entry) > 0:
        targets.append((bound, meta.timeframe, "range", True))


def _profile_target(profile, timeframe, sign, entry, viable):
    senior = CONTEXT_TFS[timeframe][0]
    for tf in (senior, timeframe):
        target = next(((p, tf, "hvn_profile") for p in profile(tf)
                       if sign * (p - entry) > 0 and viable(p)), None)
        if target is not None:
            return target
    return None


def _ordered_structural_targets(pool):
    return [candidate[:3] for candidate in pool if candidate[3]] or [candidate[:3] for candidate in pool]


def _target_geometry_viable(price, entry, stop, sign, cost, tick, meta, counter_trend, max_atr_dist):
    rounded = round_to_tick(price, tick, "floor" if sign > 0 else "ceil")
    required_r = min_target_net_r(counter_trend=counter_trend, setup_kind=meta.kind)
    if rounded <= 0 or abs(rounded - entry) / entry > TP2_MAX_FRACTION[meta.timeframe]:
        return False
    if max_atr_dist is not None and abs(rounded - entry) > max_atr_dist:
        return False
    return net_reward_risk(entry, stop, rounded, sign, cost) >= required_r


def _choose_course_target(zone, bars, entry, sign, atr, viable, same_pool, htf_pool, distance):
    target = min((candidate for candidate in same_pool if viable(candidate[0])), key=distance, default=None)
    if target is None:
        target = min((candidate for candidate in htf_pool if viable(candidate[0])), key=distance, default=None)
    if target is None:
        target = _fallback_target(zone, bars, entry, sign, atr, viable=viable)
    return target


def _targets(zone, levels, entry, sign, bars, atr, *, stop, cost, tick, counter_trend: bool = False, profile=None):
    meta = zone.structure
    intermediate, same_tf_main, htf_main = _structural_target_pools(meta, levels, entry, sign)
    max_atr_dist = (TP2_MAX_ATR.get(meta.timeframe, 10.0) * atr) if (atr is not None and atr > 0) else None

    def viable(price):
        return _target_geometry_viable(price, entry, stop, sign, cost, tick, meta, counter_trend, max_atr_dist)

    def distance(candidate):
        return abs(candidate[0] - entry)

    same_pool = _ordered_structural_targets(same_tf_main)
    htf_pool = _ordered_structural_targets(htf_main)
    target = _choose_course_target(zone, bars, entry, sign, atr, viable, same_pool, htf_pool, distance)
    if profile is not None:
        if target is None:
            target = _profile_target(profile, meta.timeframe, sign, entry, viable)
        if target is not None:
            intermediate.extend((p, meta.timeframe, "hvn_profile") for p in profile(meta.timeframe))
    if target is None:
        # Keep the rejected geometry available for diagnostics.
        target = min(same_pool or htf_pool, key=distance, default=None)
    return intermediate, target


def _nearest_htf_target_barrier(levels, timeframe, direction, entry, target, sign):
    nearest = None
    for zone in levels:
        meta = zone.structure
        if (not zone.is_active or meta is None or meta.direction == direction
                or meta.timeframe not in {"1h", "4h", "1d"}
                or TF_RANK[meta.timeframe] <= TF_RANK[timeframe]):
            continue
        edge = zone.low if sign > 0 else zone.high
        if 0 < sign * (edge - entry) <= sign * (target - entry):
            if nearest is None or sign * (edge - nearest[0]) < 0:
                nearest = (edge, meta.timeframe, zone.zone_id)
    return nearest


def _cap_htf_targets(entry, stop, tp1, tp2, edge, atr, tick, sign, cost, minimum_rr, counter_trend):
    rounding = "floor" if sign > 0 else "ceil"
    cap = round_to_tick(edge - sign * 0.15 * atr, tick, rounding)
    far = min(tp2, cap) if sign > 0 else max(tp2, cap)
    near_limit = far if counter_trend else round_to_tick(
        float(Decimal(str(far)) - sign * Decimal(str(tick))), tick, rounding,
    )
    near = min(tp1, near_limit) if sign > 0 else max(tp1, near_limit)
    rr = net_reward_risk(entry, stop, near if counter_trend else far, sign, cost)
    if (min(near, far) <= 0 or not _ordered_targets(entry, near, far, sign, counter_trend)
            or rr < minimum_rr):
        return None
    if near != tp1 or counter_trend:
        minimum_tp1_rr = 1.8 if counter_trend else 1.5
        if (sign * (near - entry) < sign * (entry - stop)
                or net_reward_risk(entry, stop, near, sign, cost) < minimum_tp1_rr):
            return None
    return near, far, rr


def _ordered_targets(entry, tp1, tp2, sign, counter_trend):
    return sign * (tp1 - entry) > 0 and (sign * (tp2 - tp1) > 0 or counter_trend and tp1 == tp2)


def _tp1_corridor_check(px, entry, stop, risk, upper, sign, cost, tolerance, counter_trend):
    return (px > 0 and risk - tolerance <= sign * (px - entry) <= upper + tolerance
            and (not counter_trend or net_reward_risk(entry, stop, px, sign, cost) >= TARGET_NET_R_COUNTER_TREND))


def _first_viable_profile_node(hvns, tick, rounding, viable):
    for price, tf, kind in hvns:
        px = round_to_tick(price, tick, rounding)
        if viable(px):
            return px, tf, kind
    return None


def _liquidation_tp1(magnet, turnover, atr, sign, tick, rounding, viable):
    if not (magnet is not None and magnet.notional_usd >= max(15_000, .05 * turnover)):
        return None
    buffer = min(.05 * atr, .001 * magnet.price) if atr > 0 else .001 * magnet.price
    px = round_to_tick(magnet.price - sign * max(tick, buffer), tick, rounding)
    return px if viable(px) else None


def _record_tp1_source(telemetry, hvns, selected):
    if telemetry is not None and hvns:
        telemetry["tp1_hvn_reject_reason"] = selected


def _fallback_tp1(entry, sign, risk, reward, upper, tick, rounding, viable):
    fallback = round_to_tick(entry + sign * min(upper, max(risk, .50 * reward)), tick, rounding)
    if not viable(fallback):
        fallback = round_to_tick(entry + sign * risk, tick, "ceil" if sign > 0 else "floor")
    return fallback if viable(fallback) else entry


@dataclass(frozen=True, slots=True)
class TP1QuoteModel:
    sign: int
    cost: float
    tick: float
    rounding: str


def select_course_tp1(meta, intermediate, entry, stop, tp2, risk, reward, quote: TP1QuoteModel, *,
                      counter_trend: bool = False, telemetry: dict | None = None, atr: float = 0,
                      magnet: LiquidationMagnet | None = None, turnover: float = 0):
    sign, cost, tick, rounding = quote.sign, quote.cost, quote.tick, quote.rounding
    hvns = [item for item in intermediate if item[2] == "hvn_profile"]
    upper = reward if counter_trend else min(1.85 * risk, reward - max(tick, .15 * atr))
    tolerance = tick * 1e-8

    def viable(px):
        return _tp1_corridor_check(px, entry, stop, risk, upper, sign, cost, tolerance, counter_trend)

    if telemetry is not None:
        telemetry.update(tp1_hvn_candidates=[item[0] for item in hvns],
                         tp1_hvn_reject_reason="no_nodes" if not hvns else "outside_corridor")
    zones = [(round_to_tick(px, tick, rounding), tf, kind) for px, tf, kind in intermediate if kind == "zone"]
    zones = [item for item in zones if viable(item[0])]
    if zones:
        _record_tp1_source(telemetry, hvns, "structural_target_selected")
        return min(zones, key=lambda item: abs(item[0] - entry))
    px = _liquidation_tp1(magnet, turnover, atr, sign, tick, rounding, viable)
    if px is not None:
        _record_tp1_source(telemetry, hvns, "liquidation_target_selected")
        return px, meta.timeframe, "liq_magnet"
    node = _first_viable_profile_node(hvns, tick, rounding, viable)
    if node is not None:
        _record_tp1_source(telemetry, hvns, None)
        return node
    if counter_trend:
        return tp2, None, "main_target"
    return _fallback_tp1(entry, sign, risk, reward, upper, tick, rounding, viable), None, "struct_mid"


def internal_entry_nodes(nodes, low, high, raw_entry, market, stop, tick, sign, atr, min_stop_pct):
    edge = high if sign > 0 else low
    result = []
    for source, level in nodes:
        refined = round_to_tick(level, tick, "nearest")
        depth = sign * (edge - refined)
        if (0 < depth <= .40 * (high - low)
                and sign * (raw_entry - refined) > 0 and sign * (market - refined) > 0
                and sign * (refined - stop) >= max(MIN_STOP_ATR * atr, min_stop_pct * refined)):
            result.append((refined, source))
    return result


def course_zone_tier(reason: str | None, *, risk_atr: float | None = None, risk_pct: float | None = None, tf: str = "15m") -> str | None:
    if reason is None:
        return "LIMIT_READY"
    if reason == "COURSE_SCORE_WATCH":
        return "WATCH_BY_FACT"
    if reason == "COURSE_USED_LEVEL":
        return "USED_RETEST"
    if reason in {
        "COURSE_HTF_CONFLICT",
        "COURSE_WATCH_CONFIRMATION",
        "COURSE_WEAKENED_REQUIRES_CONFIRM",
        "COURSE_PP_EARLY_REQUIRES_CONFIRMATION",
        "COURSE_PRE_LEVEL_CONSOLIDATION",
        "COURSE_ADVERSE_FLUSH",
        "COURSE_HTF_REJECTION",
    }:
        return "WATCH_BY_FACT"
    if (reason == "STOP_TOO_WIDE" and risk_atr is not None
            and risk_atr <= MAX_STOP_ATR_BY_TF.get(tf, MAX_STOP_ATR)
            and risk_pct is not None and risk_pct <= 7.0):
        return "WATCH_BY_FACT"
    return None


def _has_htf_conflict(tf, htf, direction):
    directions = {item["tf"]: item["direction"] for item in htf}
    opposite = "SHORT" if direction == "LONG" else "LONG"
    hour1 = directions.get("1h")
    hour4 = directions.get("4h")
    if tf == "15m":
        return hour1 == opposite or hour4 == opposite
    if tf == "1h":
        return hour4 == opposite or (hour4 is None and directions.get("1d") == opposite)
    return directions.get("1d") == opposite


def _estimated_cost(snapshot: MarketSnapshot, mode: str) -> float | None:
    if not snapshot.bids or not snapshot.asks:
        return None
    bid, ask = snapshot.bids[0][0], snapshot.asks[0][0]
    if not (math.isfinite(bid) and math.isfinite(ask) and 0 < bid <= ask):
        return None
    spread = (ask - bid) / (ask / 2 + bid / 2)
    return 0.0007 + 0.5 * spread if mode == "limit" else 0.001 + spread


def net_reward_risk(entry: float, stop: float, target: float, sign: int, cost_pct: float) -> float:
    risk = sign * (entry - stop) / entry + cost_pct
    reward = sign * (target - entry) / entry - cost_pct
    return reward / risk if risk > 0 else 0.0


def _stop_buffer(meta, fraction, bars, entry):
    base_width = meta.base_high - meta.base_low
    if meta.kind == "RANGE":
        intact = range_wick_intact(meta, bars)
        raw = (.12 if intact else .20) * base_width
    else:
        raw = fraction * base_width
    return min(0.02 * entry, max(0.01 * entry, raw))


def _nearest_stacked_base(peers, boundary, sign, atr):
    stacked = []
    for other in peers:
        base = other.structure
        facing = base.base_high if sign > 0 else base.base_low
        if 0 <= sign * (boundary - facing) <= 1.5 * atr:
            stacked.append((abs(boundary - facing), other.zone_id, base))
    return min(stacked) if stacked else None


def _nearest_enclosing_senior_zone(zone, levels, sign, boundary, stop):
    meta = zone.structure
    tf = meta.timeframe
    enclosing = []
    for other in levels:
        base = other.structure
        if (other.zone_id == zone.zone_id or not other.is_active or base is None
                or base.kind not in STRATEGIES or base.direction != meta.direction
                or TF_RANK[base.timeframe] <= TF_RANK[tf]):
            continue
        if not base.base_low <= stop <= base.base_high:
            continue
        outer = structure_bounds(base)[0 if sign > 0 else 1]
        if sign * (boundary - outer) > 0:
            enclosing.append((abs(outer - stop), other.zone_id, base, outer))
    return min(enclosing) if enclosing else None


def _other_timeframe_candidates(meta, peers, sign, entry, atr, tick):
    matches = []
    refined = []
    if meta.freshness not in {"FRESH", "DOUBLE_TRAP"}:
        return matches, refined
    tf = meta.timeframe
    for other in peers:
        base = other.structure
        if TF_RANK[base.timeframe] == TF_RANK[tf]:
            continue
        junior, senior = (base, meta) if TF_RANK[base.timeframe] < TF_RANK[tf] else (meta, base)
        if (senior.timeframe in {"1h", "4h"} and senior.value_low <= junior.poc <= senior.value_high
                and junior.value_low <= senior.poc <= junior.value_high
                and abs(junior.poc - senior.poc) <= max(tick, .15 * atr)):
            matches.append(other)
        if (tf in {"1h", "4h"} and base.timeframe == "15m"
                and meta.value_low <= base.poc <= meta.value_high and sign * (entry - base.poc) > 0):
            refined.append(other)
    return matches, refined


def _stacked_stop_geometry(stacked, sign, atr, tick, fraction, entry, stop, tp2, cost, rounding):
    if stacked is None:
        return None
    distance, zone_id, base = stacked
    outer = structure_bounds(base)[0 if sign > 0 else 1]
    buffer = min(0.05 * entry, min(fraction, 0.15) * (base.base_high - base.base_low))
    protected = round_to_tick(outer - sign * buffer, tick, rounding)
    if not (protected > 0 and sign * (stop - protected) > 0):
        return None
    return {
        "zone_id": zone_id, "sl": protected, "boundary": outer, "distance_atr": distance / atr,
        "poc": base.poc, "short_stop_warning": True,
        "risk_pct": 100 * sign * (entry - protected) / entry,
        "rr_net": net_reward_risk(entry, protected, tp2, sign, cost),
    }


def _senior_stop_geometry(enclosing, sign, tick, fraction, entry, stop, tp2, cost, rounding):
    if enclosing is None:
        return None
    _, htf_zone_id, htf_base, htf_outer = enclosing
    htf_buf = _stop_buffer(htf_base, fraction, (), entry)
    htf_protected = round_to_tick(htf_outer - sign * htf_buf, tick, rounding)
    if not (htf_protected > 0 and sign * (stop - htf_protected) > 0):
        return None
    return {
        "zone_id": htf_zone_id, "sl": htf_protected, "boundary": htf_outer,
        "tf": htf_base.timeframe, "risk_pct": 100 * sign * (entry - htf_protected) / entry,
        "rr_net": net_reward_risk(entry, htf_protected, tp2, sign, cost),
    }


def _refined_mtf_entry(refined, meta, sign, boundary, tick, fraction, entry, stop, tp2, cost, rounding):
    if not refined:
        return None
    other = min(refined, key=lambda item: (sign * item.structure.poc, item.zone_id))
    alternate = round_to_tick(other.structure.poc, tick, "nearest")
    protective = round_to_tick(boundary - sign * _stop_buffer(meta, fraction, (), entry), tick, rounding)
    protective = min(protective, stop) if sign > 0 else max(protective, stop)
    if not (0 < protective and 0 < sign * (alternate - protective) <= .05 * alternate
            and sign * (entry - alternate) > 0):
        return None
    rr = net_reward_risk(alternate, protective, tp2, sign, cost)
    if rr > net_reward_risk(entry, stop, tp2, sign, cost):
        return {"zone_id": other.zone_id, "entry": alternate, "sl": protective, "rr_net": rr}
    return None


def _nested_geometry(zone, levels, sign, atr, tick, fraction, entry, stop, tp2, cost):
    meta = zone.structure
    boundary = structure_bounds(meta)[0 if sign > 0 else 1]
    rounding = "floor" if sign > 0 else "ceil"
    peers = [other for other in levels if other.zone_id != zone.zone_id and other.is_active
             and other.structure is not None and other.structure.kind in STRATEGIES
             and other.structure.direction == meta.direction and other.structure.freshness in {"FRESH", "DOUBLE_TRAP"}]
    result = {}
    stacked = _nearest_stacked_base(peers, boundary, sign, atr)
    if geometry := _stacked_stop_geometry(stacked, sign, atr, tick, fraction, entry, stop, tp2, cost, rounding):
        result["base_on_base"] = geometry
    enclosing = _nearest_enclosing_senior_zone(zone, levels, sign, boundary, stop)
    if geometry := _senior_stop_geometry(enclosing, sign, tick, fraction, entry, stop, tp2, cost, rounding):
        result["enclosing_htf_zone"] = geometry
    matches, refined = _other_timeframe_candidates(meta, peers, sign, entry, atr, tick)
    if matches:
        other = min(matches, key=lambda item: (abs(item.structure.poc - meta.poc), item.zone_id))
        result["sniper_confluence"] = {"zone_id": other.zone_id, "tf": other.structure.timeframe}
    if geometry := _refined_mtf_entry(refined, meta, sign, boundary, tick, fraction, entry, stop, tp2, cost, rounding):
        result["mtf_refined_entry"] = geometry
    return result


def beyond_tp1_progress_limit(price, entry, tp1, sign: int, *, ratio: str | Decimal = Decimal("0.35")) -> bool:
    price, entry, tp1 = (Decimal(str(value)) for value in (price, entry, tp1))
    return sign * (price - entry) > Decimal(str(ratio)) * sign * (tp1 - entry)


def _post_breakout_extreme(minutes, structural_bars, *, breakout_ms: int, as_of_ms: int,
                           width_ms: int, sign: int) -> float | None:
    minute_ms = TIMEFRAME_MS["1m"]
    by_open = {
        bar.ts_ms: value for bar in minutes
        if breakout_ms <= bar.ts_ms <= as_of_ms - minute_ms and bar.ts_ms % minute_ms == 0
        and math.isfinite(value := (bar.high if sign > 0 else bar.low))
    }
    values = list(by_open.values())
    for bar in structural_bars:
        if not breakout_ms <= bar.ts_ms <= as_of_ms - width_ms:
            continue
        # Prefer complete minute evidence; a closed structure bar can cover a missing minute.
        if any(stamp not in by_open for stamp in range(bar.ts_ms, bar.ts_ms + width_ms, minute_ms)):
            value = bar.high if sign > 0 else bar.low
            if math.isfinite(value):
                values.append(value)
    return (max if sign > 0 else min)(values, default=None)


def _limit_price_rejection(plan, price, sign, extreme_price):
    if beyond_tp1_progress_limit(price, plan.entry, plan.tp1, sign):
        return "COURSE_TOO_CLOSE_TO_TP1"
    if extreme_price is not None and math.isfinite(extreme_price) and (
        sign * (extreme_price - plan.tp1) >= 0 or beyond_tp1_progress_limit(extreme_price, plan.entry, plan.tp1, sign)
    ):
        return "COURSE_TOO_CLOSE_TO_TP1"
    return None


def _next_open_rejection(plan, price, sign, min_rr):
    if plan.cost_pct is None or not math.isfinite(plan.cost_pct) or plan.cost_pct < 0:
        return "COURSE_COST_UNAVAILABLE"
    required_rr = min_target_net_r(counter_trend=plan.tp1_full) if min_rr is None else min_rr
    target = plan.tp1 if plan.tp1_full else plan.tp2
    if net_reward_risk(price, plan.sl, target, sign, plan.cost_pct) < required_rr:
        return "CHASE_REJECTED"
    return None


def price_admission(snapshot: MarketSnapshot, plan: SignalPlan, *, min_rr: float | None = None,
                    extreme_price: float | None = None) -> str | None:
    price = snapshot.price
    if price is None or not math.isfinite(price) or price <= 0:
        return "DATA_DEGRADED"
    sign = 1 if plan.direction == "LONG" else -1
    if plan.tp1_full:
        required = TARGET_NET_R_COUNTER_TREND if min_rr is None else min_rr
        if (plan.entry is None or plan.sl is None or plan.tp1 is None or plan.cost_pct is None
                or net_reward_risk(plan.entry, plan.sl, plan.tp1, sign, plan.cost_pct) < required):
            return "COURSE_RR_BELOW_MINIMUM"
    if sign * (price - plan.sl) <= 0:
        return "STOP_ALREADY_REACHED"
    if sign * (price - plan.tp1) >= 0:
        return "TP1_ALREADY_REACHED"
    if plan.entry_mode == "limit":
        return _limit_price_rejection(plan, price, sign, extreme_price)
    if plan.entry_mode == "next_open":
        return _next_open_rejection(plan, price, sign, min_rr)
    return None


def flush_blocks_entry(mode: str, price_z: bool, btc: bool) -> bool:
    return mode == "next_open" and (btc or price_z)


def pre_base_swing_extreme(bars, started_at_ms, entry, boundary, atr, sign):
    prior = tuple(bar for bar in bars if bar.ts_ms < started_at_ms)[-12:]
    candidates = []
    for i in range(1, len(prior) - 1):
        wing = prior[i - 1:i + 2]
        values = [bar.low if sign > 0 else bar.high for bar in wing]
        extreme = values[1]
        if (sign * extreme < min(sign * values[0], sign * values[2])
                and 0 < sign * (boundary - extreme) <= 1.5 * atr
                and abs(extreme - entry) <= .025 * entry):
            candidates.append(extreme)
    return min(candidates, key=lambda value: sign * value, default=None)


class CourseBarDecisions:
    """Closed-bar profile nodes shared by repeat evaluations of a symbol."""

    def __init__(self):
        self.by_symbol: dict[str, tuple[int, dict[str, tuple]]] = {}

    def for_bar(self, symbol: str, closed_15m: int) -> dict:
        stamp, decisions = self.by_symbol.get(symbol, (0, {}))
        if stamp != closed_15m:
            decisions = {}
            self.by_symbol[symbol] = (closed_15m, decisions)
        return decisions

    def prune(self, active_symbols: set[str] | frozenset[str]) -> None:
        for symbol in [sym for sym in self.by_symbol if sym not in active_symbols]:
            self.by_symbol.pop(symbol, None)


def course_decisions(snapshot: MarketSnapshot, levels: list[Zone], trends: dict[str, int], *,
                     diagnostics: dict | None = None, phase_context: dict | None = None,
                     recent_breakouts=(), recent_anomalies=(),
                     spot_cvd_15m: float | None = None, futures_cvd_15m: float | None = None,
                     oi_chg_15m: float | None = None, btc_dp15: float | None = None, btc_dp30: float | None = None,
                     orderbook_walls=(), macro_window: bool = False, liquidation_bins=(),
                     top_magnet: LiquidationMagnet | None = None, bottom_magnet: LiquidationMagnet | None = None,
                     oi_quantities: tuple[tuple[int, float], ...] = (), spot_quote_vol_15m: float = 0,
                     bar_decisions: CourseBarDecisions | None = None,
                     bar_flow: tuple[float | None, float | None, float] | None = None,
                     research_variant: str = "baseline",
                     ) -> list[CourseDecision]:
    if research_variant not in {"baseline", "range_half", "no_score"}:
        raise ValueError(f"Unknown Course research variant {research_variant}")
    range_fraction = .50 if research_variant == "range_half" else .25
    if diagnostics is None:
        diagnostics = {}
    grouped = {tf: closed_series(snapshot, tf) for tf in TRADE_TFS}
    atrs = {tf: atr14(bars) for tf, bars in grouped.items()}
    tick, price = snapshot.tick_size, snapshot.price
    daily = snapshot.live_candle_1d
    decisions = []
    regime = phase_context or {}
    weekend_now, _ = cme_weekend(snapshot.as_of_ms)
    buffer_fraction = max(.10, min(.20, regime.get("stop_buffer_fraction", .15)))
    price_z_events = tuple(
        event for event in recent_anomalies
        if event.get("kind") == "price_z" and event.get("z_score") is not None
        and snapshot.as_of_ms - 1_800_000 <= event["ts_ms"] <= snapshot.as_of_ms
    )
    price_z = tuple(event["z_score"] for event in price_z_events)
    spot = None
    if snapshot.has_spot_market is not False:
        spot = snapshot.spot_cvd_15m if spot_cvd_15m is None else spot_cvd_15m
    futures = snapshot.futures_cvd_15m if futures_cvd_15m is None else futures_cvd_15m
    oi_threshold = max(0.1, float(regime.get("adverse_flush_oi_pct", 1.5)))
    bars_15m = grouped["15m"]
    bar_stamp = bars_15m[-1].ts_ms if bars_15m else None
    bar_close = bar_stamp + TIMEFRAME_MS["15m"] if bar_stamp is not None else None
    cache = bar_decisions.for_bar(snapshot.symbol, bar_stamp) if bar_decisions is not None and bar_stamp is not None else None

    def quote_turnover(cutoff):
        minute_bars = [b for b in (snapshot.candles_1m or ())[-30:] if b.ts_ms + 60_000 <= cutoff][-15:]
        minute_complete = len(minute_bars) == 15 and all(
            bar.ts_ms == cutoff // 60_000 * 60_000 - (15 - i) * 60_000
            and bar.quote_volume is not None and math.isfinite(bar.quote_volume) and bar.quote_volume >= 0
            for i, bar in enumerate(minute_bars)
        )
        if minute_complete:
            turnover = sum(bar.quote_volume or 0 for bar in minute_bars)
        else:
            turnover = (bars_15m[-1].quote_volume or 0) if bars_15m else 0.0
        return turnover if math.isfinite(turnover) and turnover >= 0 else 0.0

    live_turnover = quote_turnover(snapshot.as_of_ms)
    closed_turnover = quote_turnover(bar_close) if bar_close is not None else live_turnover
    profiles: dict[str, tuple[float, ...]] = {}

    def profile(tf):
        if tf not in profiles:
            bars = grouped[tf] if tf in grouped else closed_series(snapshot, tf)
            record = cache.get(tf) if cache is not None else None
            if record is None or record[0] != bars:
                record = bars, hybrid_profile_nodes(bars)
                if cache is not None:
                    cache[tf] = record
            profiles[tf] = record[1]
        return profiles[tf]

    def limit_entry_rejection(meta, entry, atr, sign, bars, freshness, evaluation_price):
        distance = abs(evaluation_price - entry)
        entry_limit = ENTRY_DIST_ATR_LIMIT[meta.timeframe] * atr
        if meta.kind == "RANGE" and distance > min(entry_limit, (meta.base_high - meta.base_low) * range_fraction):
            return "COURSE_RANGE_TOO_FAR"
        elif meta.kind != "RANGE" and distance > entry_limit:
            return "COURSE_ENTRY_TOO_FAR"
        if sign * (evaluation_price - entry) <= 0:
            return "COURSE_LEVEL_CROSSED"
        if freshness != "DOUBLE_TRAP":
            if distance < 0.35 * atr:
                return "COURSE_PRE_LEVEL_CONSOLIDATION"
            if len(bars) >= 3:
                recent3 = bars[-3:]
                corridor = max(b.high for b in recent3) - min(b.low for b in recent3)
                if corridor <= 1.0 * atr and all(abs(b.close - entry) < 0.75 * atr for b in recent3):
                    return "COURSE_PRE_LEVEL_CONSOLIDATION"
        return None

    def entry_mode(zone, bars, atr):
        meta = zone.structure
        close = bars[-1].ts_ms + TIMEFRAME_MS[meta.timeframe]
        freshness = meta.freshness or ("USED" if zone.touches or meta.reacted else "FRESH")
        requires = freshness == "WEAKENED" or (meta.timeframe == "15m" and freshness != "DOUBLE_TRAP")
        confirmed = (requires and meta.retest_at_ms == close and
                     (freshness != "WEAKENED" or _has_mtf_break_confirm(zone, levels, close)))
        retest = meta.kind.startswith("PP_") and meta.retest_at_ms == close
        can_enter_on_open = confirmed if freshness == "WEAKENED" else retest or confirmed
        mode = "next_open" if can_enter_on_open and abs(bars[-1].close - meta.poc) <= .35 * atr else "limit"
        return mode, close, retest, freshness, requires, confirmed

    refinement_kinds = {"PP_EARLY", "PP_TRUE", "RANGE"}
    daily_poc: dict[str, float] | None = None

    def adverse_context(sign, now, current_futures):
        events = [event for event in price_z_events if now - 1_800_000 <= event["ts_ms"] <= now]
        matching = [event for event in events if sign * event["z_score"] <= -3]
        dominant = max(matching or events, key=lambda e: (abs(e["z_score"]), e["ts_ms"]), default=None)
        flags = {
            "price_z": bool(matching),
            "oi_cvd": (oi_chg_15m is not None and sign * oi_chg_15m <= -oi_threshold
                       and current_futures is not None and sign * current_futures < 0),
            "btc": ((btc_dp15 is not None and sign * btc_dp15 <= -.8)
                    or (btc_dp30 is not None and sign * btc_dp30 <= -1.2)),
        }
        return flags, round((now - dominant["ts_ms"]) / 1000, 1) if dominant else None

    def _evaluate_inner(zone, evaluation_price, *, closed_anchor, override_entry=None):
        stamp = bar_close if closed_anchor and bar_close is not None else snapshot.as_of_ms
        bar_spot, bar_futures, bar_spot_turnover = (
            bar_flow if closed_anchor and bar_flow is not None else (spot, futures, spot_quote_vol_15m)
        )
        turnover = closed_turnover if closed_anchor else live_turnover

        meta = zone.structure
        tf = meta.timeframe
        bars, atr = grouped[tf], atrs[tf]
        metrics = diagnostics.setdefault(zone.zone_id, {})
        metrics.update(
            z_30m=max(price_z, key=abs, default=None), oi_delta_15m=oi_chg_15m,
            perp_cvd_15m=bar_futures, spot_cvd_15m=bar_spot, btc_dp15=btc_dp15, btc_dp30=btc_dp30,
        )
        sign = 1 if meta.direction == "LONG" else -1
        signed_spot = sign * bar_spot if snapshot.has_spot_market is True and bar_spot is not None else None
        _, flow_ratio = normalized_flow_score(sign * bar_futures if bar_futures is not None else None, turnover)
        oi_context, build, trapped = trapped_open_interest(
            oi_quantities, meta.started_at_ms, zone.confirmed_at or meta.breakout_at_ms, stamp,
        )
        metrics.update(flow_perp_ratio=flow_ratio, quote_vol_15m=turnover, base_oi_build_pct=build,
                       trapped_oi_ratio=trapped, oi_context=oi_context)
        if not tick or tick <= 0 or not math.isfinite(tick) or not atr:
            return None, "DATA_DEGRADED"
        if _estimated_cost(snapshot, "limit") is None:
            return None, "COURSE_COST_UNAVAILABLE"
        if not zone.is_active or not compact_zone(tf, meta.base_low, meta.base_high, atr):
            return None, "COURSE_ZONE_NOT_COMPACT"
        mode, close, retest_now, freshness, requires_watch_confirmation, confirmed_watch = entry_mode(zone, bars, atr)
        if requires_watch_confirmation:
            if confirmed_watch:
                watch_state = "confirmed" if mode == "next_open" else "retest_too_far"
            elif freshness == "WEAKENED" and meta.retest_at_ms == close:
                watch_state = "awaiting_mtf_break"
            else:
                watch_state = "awaiting_retest"
            metrics["watch_confirmation"] = {
                "state": watch_state,
                "retest_at_ms": meta.retest_at_ms,
            }
        session_tag = session_tag_utc(close)
        flags, price_z_age_s = adverse_context(sign, stamp, bar_futures)
        adverse_flush_flags = [label for label, active in flags.items() if active]
        metrics.update(price_z_age_s=price_z_age_s, session_tag=session_tag, freshness=freshness)
        metrics.update({f"adverse_{label}": active for label, active in flags.items()})
        sawed, poc_flips = is_level_sawed(zone, bars)
        metrics.update(poc_flips=poc_flips, zone_touches=zone.touches)
        if sawed:
            return None, "COURSE_LEVEL_SAWED"
        adverse_flush_context = bool(adverse_flush_flags)
        htf = higher_context(zone, levels, trends, evaluation_price)
        counter_trend = _is_counter_trend(tf, htf, trends, meta.direction) or _has_htf_conflict(tf, htf, meta.direction)
        rsi_div = None
        entry = override_entry
        if entry is None:
            reference_entry = bars[-1].close if mode == "next_open" else meta.poc
            entry = round_to_tick(reference_entry, tick, "nearest")
        low, high = structure_bounds(meta)
        low = min(low, meta.wick_low) if meta.wick_low is not None else low
        high = max(high, meta.wick_high) if meta.wick_high is not None else high
        boundary = low if sign > 0 else high
        boundary, protection_source = _structural_stop_anchor(zone, levels, sign, entry, boundary)
        rounding = "floor" if sign > 0 else "ceil"
        if meta.kind == "RANGE":
            wick = _range_trap_wick(meta, bars, sign)
            outer = meta.base_low if sign > 0 else meta.base_high
            if not math.isfinite(outer) or meta.base_high <= meta.base_low:
                return None, "COURSE_INVALID_GEOMETRY"
            boundary = min((value for value in (boundary, wick, outer)
                            if value is not None and math.isfinite(value)), key=lambda value: sign * value)
        raw_boundary = boundary
        pre_base = pre_base_swing_extreme(bars, meta.started_at_ms, entry, boundary, atr, sign)
        if pre_base is not None:
            boundary = pre_base
            protection_source = "pre_base_swing"
        if freshness == "USED":
            return None, "COURSE_USED_LEVEL"
        buffer = _stop_buffer(meta, buffer_fraction, bars, entry)
        stop = round_to_tick(boundary - sign * buffer, tick, rounding)
        before_pre_base = round_to_tick(raw_boundary - sign * buffer, tick, rounding)
        metrics.update(pre_base_swing_extreme=pre_base,
                       risk_pct_before_pre_base=100 * sign * (entry - before_pre_base) / entry if entry else None)
        if meta.kind == "RANGE" and meta.base_high - meta.base_low >= atr:
            minimum = max(MIN_STOP_ATR * atr, MIN_STOP_PCT[tf] * entry)
            if sign * (entry - stop) < minimum:
                stop = round_to_tick(entry - sign * minimum, tick, rounding)
        risk = sign * (entry - stop)
        if min(entry, stop) <= 0 or risk <= 0:
            return None, "COURSE_INVALID_GEOMETRY"
        metrics.update(risk_pct=100 * risk / entry, risk_atr=risk / atr)
        max_stop_atr = MAX_STOP_ATR_BY_TF.get(tf, MAX_STOP_ATR)
        if risk < max(MIN_STOP_ATR * atr, MIN_STOP_PCT[tf] * entry):
            return None, "COURSE_STOP_TOO_TIGHT"
        if risk > min(max_stop_atr * atr, MAX_STOP_PCT[tf] * entry):
            return None, "COURSE_SL_TOO_WIDE" if meta.profile_method == "pivot_wick" or pre_base is not None else "STOP_TOO_WIDE"
        cost = _estimated_cost(snapshot, mode)
        if cost is None:
            return None, "COURSE_COST_UNAVAILABLE"
        target_magnet = top_magnet if sign > 0 else bottom_magnet

        intermediate, target = _targets(
            zone, levels, entry, sign, bars, atr, stop=stop, cost=cost, tick=tick, counter_trend=counter_trend, profile=profile,
        )
        if target is None:
            return None, "NO_VIABLE_TARGET"
        target_price, target_tf, target_kind = target
        required_rr = min_target_net_r(counter_trend=counter_trend, setup_kind=meta.kind)
        metrics.update(target_price=target_price, target_source_tf=target_tf)
        tp2 = round_to_tick(target_price, tick, rounding)
        if tp2 <= 0:
            return None, "COURSE_INVALID_GEOMETRY"
        distance_fraction = abs(tp2 - entry) / entry
        if distance_fraction > TP2_MAX_FRACTION[tf] or abs(tp2 - entry) > TP2_MAX_ATR[tf] * atr:
            return None, "COURSE_TP2_TOO_FAR"
        reward = sign * (tp2 - entry)
        tp1_diagnostics = {}
        choose_tp1 = partial(
            select_course_tp1, meta, intermediate, quote=TP1QuoteModel(sign, cost, tick, rounding),
            atr=atr, magnet=target_magnet, turnover=turnover, counter_trend=counter_trend,
        )
        tp1, tf1, kind1 = choose_tp1(
            entry, stop, tp2, risk, reward, telemetry=tp1_diagnostics,
        )
        metrics.update(tp1_diagnostics)
        valid_tp1 = _ordered_targets(entry, tp1, tp2, sign, counter_trend)
        if not valid_tp1:
            return None, "COURSE_INVALID_TP1"
        rr_target = tp1 if counter_trend else tp2
        rr = net_reward_risk(entry, stop, rr_target, sign, cost)
        rr_gross = sign * (rr_target - entry) / risk
        metrics.update(rr_gross=rr_gross, rr_net=rr, cost_pct=cost)
        if rr < required_rr:
            barrier = _nearest_htf_target_barrier(levels, tf, meta.direction, entry, tp2, sign)
            if barrier:
                edge, barrier_tf, barrier_zone_id = barrier
                metrics["htf_target_barrier"] = {"price": edge, "tf": barrier_tf, "zone_id": barrier_zone_id}
                return None, "COURSE_HTF_TARGET_BLOCKED"
            return None, "COURSE_RR_BELOW_MINIMUM"
        weekend_formed = cme_weekend(meta.started_at_ms)[0] and cme_weekend(meta.breakout_at_ms)[0]
        weekend_cme_warning = (tf in {"15m", "1h"} and weekend_now) or weekend_formed
        nested = _nested_geometry(zone, levels, sign, atr, tick, buffer_fraction, entry, stop, tp2, cost)
        if (nested.get("base_on_base") or {}).get("short_stop_warning"):
            bob = nested["base_on_base"]
            bob_stop = round_to_tick(min((bob["sl"], stop), key=lambda px: sign * px), tick, rounding)
            bob_risk = sign * (entry - bob_stop)
            if (min(entry, bob_stop) <= 0 or bob_risk <= 0
                    or bob_risk < max(MIN_STOP_ATR * atr, MIN_STOP_PCT[tf] * entry)
                    or bob_risk > min(max_stop_atr * atr, MAX_STOP_PCT[tf] * entry)):
                return None, "COURSE_UNDER_STRONG_BASE"
            bob_tp1, bob_tf1, bob_kind1 = choose_tp1(
                entry, bob_stop, tp2, bob_risk, reward,
            )
            bob_valid_tp1 = _ordered_targets(entry, bob_tp1, tp2, sign, counter_trend)
            if not bob_valid_tp1:
                return None, "COURSE_UNDER_STRONG_BASE"
            bob_rr_target = bob_tp1 if counter_trend else tp2
            bob_rr = net_reward_risk(entry, bob_stop, bob_rr_target, sign, cost)
            if bob_rr < required_rr:
                return None, "COURSE_UNDER_STRONG_BASE"
            stop, risk, rr = bob_stop, bob_risk, bob_rr
            tp1, tf1, kind1 = bob_tp1, bob_tf1, bob_kind1
            boundary, protection_source = bob["boundary"], "base_on_base"
            buffer = abs(boundary - stop)
            low, high = (boundary, high) if sign > 0 else (low, boundary)
            metrics.update(risk_pct=100 * risk / entry, risk_atr=risk / atr,
                           rr_gross=sign * (bob_rr_target - entry) / risk, rr_net=rr)
            nested = _nested_geometry(zone, levels, sign, atr, tick, buffer_fraction, entry, stop, tp2, cost)
            nested["base_on_base"] = {**bob, "short_stop_warning": False, "applied": True,
                                      "risk_pct": metrics["risk_pct"], "rr_net": rr}
        if enc := nested.get("enclosing_htf_zone"):
            enc_stop = round_to_tick(enc["sl"], tick, rounding)
            enc_risk = sign * (entry - enc_stop)
            if (min(entry, enc_stop) <= 0 or enc_risk <= 0
                    or enc_risk < max(MIN_STOP_ATR * atr, MIN_STOP_PCT[tf] * entry)
                    or enc_risk > min(max_stop_atr * atr, MAX_STOP_PCT[tf] * entry)):
                return None, "COURSE_SL_INSIDE_HTF_ZONE"
            enc_tp1, enc_tf1, enc_kind1 = choose_tp1(
                entry, enc_stop, tp2, enc_risk, reward,
            )
            if not _ordered_targets(entry, enc_tp1, tp2, sign, counter_trend):
                return None, "COURSE_SL_INSIDE_HTF_ZONE"
            enc_rr = net_reward_risk(entry, enc_stop, enc_tp1 if counter_trend else tp2, sign, cost)
            if enc_rr < required_rr:
                return None, "COURSE_SL_INSIDE_HTF_ZONE"
            stop, risk, rr = enc_stop, enc_risk, enc_rr
            tp1, tf1, kind1 = enc_tp1, enc_tf1, enc_kind1
            boundary, protection_source = enc["boundary"], "enclosing_htf_zone"
            buffer = abs(boundary - stop)
            low, high = (boundary, high) if sign > 0 else (low, boundary)
            metrics.update(risk_pct=100 * risk / entry, risk_atr=risk / atr,
                           rr_gross=sign * (tp2 - entry) / risk, rr_net=rr)
            nested["enclosing_htf_zone"] = {**enc, "applied": True, "risk_pct": metrics["risk_pct"], "rr_net": rr}
        if mode == "limit" and meta.kind not in refinement_kinds and (refined := nested.get("mtf_refined_entry")):
            ref_entry = refined["entry"]
            ref_stop = min((refined["sl"], stop), key=lambda px: sign * px)
            ref_risk = sign * (ref_entry - ref_stop)
            ref_reward = sign * (tp2 - ref_entry)
            if (limit_entry_rejection(meta, ref_entry, atr, sign, bars, freshness, evaluation_price) is None
                    and min(ref_entry, ref_stop) > 0 and ref_risk > 0 and ref_reward > 0
                    and max(MIN_STOP_ATR * atr, MIN_STOP_PCT[tf] * ref_entry) <= ref_risk <= min(max_stop_atr * atr, MAX_STOP_PCT[tf] * ref_entry)
                    and abs(tp2 - ref_entry) / ref_entry <= TP2_MAX_FRACTION[tf]
                    and abs(tp2 - ref_entry) <= TP2_MAX_ATR[tf] * atr):
                ref_tp1, ref_tf1, ref_kind1 = choose_tp1(
                    ref_entry, ref_stop, tp2, ref_risk, ref_reward,
                )
                ref_valid_tp1 = _ordered_targets(ref_entry, ref_tp1, tp2, sign, counter_trend)
                ref_rr_target = ref_tp1 if counter_trend else tp2
                ref_rr = net_reward_risk(ref_entry, ref_stop, ref_rr_target, sign, cost)
                if ref_valid_tp1 and ref_rr > rr and ref_rr >= required_rr:
                    entry, stop, risk, reward, rr = ref_entry, ref_stop, ref_risk, ref_reward, ref_rr
                    tp1, tf1, kind1 = ref_tp1, ref_tf1, ref_kind1
                    distance_fraction = abs(tp2 - entry) / entry
                    buffer = abs(boundary - stop)
                    metrics.update(risk_pct=100 * risk / entry, risk_atr=risk / atr,
                                   rr_gross=sign * (ref_rr_target - entry) / risk, rr_net=rr)
                    nested["mtf_refined_entry"] = {**refined, "applied": True, "rr_net": rr}
        if liquidation_bins:
            magnet = stop_liquidation_magnet(meta.direction, stop, atr, liquidation_bins)
            if magnet is not None:
                metrics["sl_before_liq_magnet"] = magnet
        barrier = _nearest_htf_target_barrier(levels, tf, meta.direction, entry, tp2, sign)
        if barrier:
            edge, barrier_tf, barrier_zone_id = barrier
            metrics["htf_target_barrier"] = {"price": edge, "tf": barrier_tf, "zone_id": barrier_zone_id}
            capped = _cap_htf_targets(entry, stop, tp1, tp2, edge, atr, tick, sign, cost, required_rr, counter_trend)
            if capped is None:
                return None, "COURSE_HTF_TARGET_BLOCKED"
            capped_tp1, tp2, rr = capped
            if capped_tp1 != tp1:
                tp1, tf1, kind1 = capped_tp1, barrier_tf, "htf_barrier"
            target_tf, target_kind = barrier_tf, "htf_barrier"
            distance_fraction = abs(tp2 - entry) / entry
            metrics.update(rr_gross=sign * (tp2 - entry) / risk, rr_net=rr)
        # Recalculate TP1 after applying the final stop and HTF barrier.
        final_tp1, final_tf, final_kind = choose_tp1(
            entry, stop, tp2, risk, sign * (tp2 - entry), telemetry=tp1_diagnostics,
        )
        if (sign * (final_tp1 - entry) < risk - tick * 1e-8
                or not _ordered_targets(entry, final_tp1, tp2, sign, counter_trend)
                or not counter_trend and sign * (tp2 - final_tp1) < max(tick, .15 * atr) - tick * 1e-8):
            return None, "COURSE_INVALID_TP1"
        if barrier and (kind1 == "htf_barrier" or counter_trend):
            if net_reward_risk(entry, stop, final_tp1, sign, cost) < (1.8 if counter_trend else 1.5):
                return None, "COURSE_HTF_TARGET_BLOCKED"
        tp1, tf1, kind1 = final_tp1, final_tf, final_kind
        if kind1 == "main_target":
            tf1, kind1 = target_tf, target_kind
        tp1_rr_net = net_reward_risk(entry, stop, tp1, sign, cost)
        tp2_rr_net = net_reward_risk(entry, stop, tp2, sign, cost)
        rr = tp1_rr_net if counter_trend else tp2_rr_net
        metrics.update(rr_net=rr, rr_gross=sign * ((tp1 if counter_trend else tp2) - entry) / risk)
        if rr < required_rr:
            return None, "COURSE_RR_BELOW_MINIMUM"
        exit_policy = course_exit_policy(counter_trend)
        metrics.update(tp1_diagnostics)
        opposing_wall = "ask" if sign > 0 else "bid"
        blocking_walls = [wall for wall in orderbook_walls
                          if (wall.get("role") == "target_obstacle"
                              or (wall.get("role") is None and wall.get("side") == opposing_wall))
                          and 0 < sign * (wall["price"] - entry) < sign * (tp1 - entry)]
        if blocking_walls:
            metrics["wall_age_s"] = max((wall.get("age_s", 0) for wall in blocking_walls), default=None)
        wall_warning = (metrics.get("wall_age_s") or 0) >= 90
        target_distance = abs(tp2 - entry) / atr
        metrics["geometry"] = {
            "freshness": freshness,
            "entry": entry,
            "sl": stop,
            "tp1": tp1,
            "tp2": tp2,
            "profile_method": meta.profile_method,
            "minute_coverage_pct": meta.minute_coverage_pct,
            "counter_trend": counter_trend,
            "exit_policy": exit_policy,
            "tp1_rr_net": tp1_rr_net, "tp2_rr_net": tp2_rr_net,
            "executable_rr_net": tp1_rr_net if counter_trend else (tp1_rr_net + tp2_rr_net) / 2,
            "risk_scale": 0.5 if (counter_trend or tf == "15m") else 1.0,
            "rsi_divergence": rsi_div,
            "min_target_r": required_rr,
            **nested,
            "opposing_wall_warning": wall_warning, "wall_age_s": metrics.get("wall_age_s"),
            "weekend_formed": weekend_formed, "weekend_cme_warning": weekend_cme_warning,
            "adverse_flush_context": adverse_flush_context, "adverse_flush_flags": adverse_flush_flags,
            "pre_base_swing_extreme": pre_base,
            "risk_pct_before_pre_base": metrics["risk_pct_before_pre_base"],
            **tp1_diagnostics,
            "session_tag": session_tag,
            "value_low": zone.low, "value_high": zone.high, "protective_boundary": boundary,
            "protection_source": protection_source, "stop_buffer_atr": buffer / atr, "stop_buffer": buffer,
            "risk_pct": metrics["risk_pct"], "risk_atr": metrics["risk_atr"], "structure_atr": atr,
            "htf_target_barrier": metrics.get("htf_target_barrier"),
            "tp1_source": {"kind": kind1, "tf": tf1}, "tp1_rr": abs(tp1-entry) / risk,
            "tp2_source": {"kind": target_kind, "tf": target_tf}, "tp2_dist_atr": target_distance,
            "tp2_dist_pct": 100 * distance_fraction,
            "rr": rr, "rr_gross": metrics["rr_gross"], "cost_pct": cost,
            "swing_extended": tf == "15m" and target_distance > 12,
            "htf_context": next((item for item in htf if item["direction"]), None),
            "htf_contexts": htf, "entry_revision_ms": meta.entry_revision_ms,
        }
        if mode == "next_open":
            revision = close
        else:
            revision = meta.freshness_at_ms if freshness == "DOUBLE_TRAP" else None
        revision = revision or meta.entry_revision_ms or meta.breakout_at_ms
        key = f"v{SIGNAL_LOGIC_VERSION}:{zone.zone_id}:{meta.kind}:{revision}"
        plan = SignalPlan(key, snapshot.symbol, STRATEGIES[meta.kind], meta.direction, "PENDING",
                          close, close, entry, stop, tp1, tp2, cost, rr, zone.zone_id, None,
                          meta.kind, tf, tf, mode, low, high, atr, counter_trend=counter_trend, exit_policy=exit_policy)
        if tf in {"15m", "1h"} and daily and sign * (daily.close - daily.open) < 0:
            in_wick = (daily.low <= entry < min(daily.open, daily.close) if sign > 0
                       else max(daily.open, daily.close) < entry <= daily.high)
            if in_wick:
                metrics["geometry"]["wick_trap_1d"] = True
        indicators = indicator_context(snapshot, plan, meta)
        expected = "bullish" if sign > 0 else "bearish"
        rsi_div = indicators.get("rsi_divergence")
        divergence = any(indicators.get(key) in {expected, f"hidden_{expected}"}
                         for key in ("rsi_divergence", "macd_line_divergence", "macd_hist_divergence"))
        flow, _ = normalized_flow_score(
            sign * bar_futures if bar_futures is not None else None, turnover, signed_spot,
            bar_spot_turnover, adverse=mode == "limit" and adverse_flush_context,
        )
        crowded = "CROWDED_LONGS" if sign > 0 else "CROWDED_SHORTS"
        context_penalties = -10 * (
            bool(metrics["geometry"].get("wick_trap_1d")) + (regime.get("funding_crowded_tag") == crowded)
        )
        score, breakdown = score_course(
            htf_trends=tuple(trends[other] for other in CONTEXT_TFS[tf] if other in trends),
            sign=sign, counter_trend=counter_trend, confirmed_counter=rsi_div == expected or meta.kind == "PP_TRUE",
            freshness=freshness, kind=meta.kind, confirmed=confirmed_watch or retest_now or divergence,
            flow=flow, oi_context=oi_context, context_penalties=context_penalties,
            indicator_confirmed=divergence or (STRATEGIES[meta.kind] == "TREND_BREAKOUT" and bool(indicators["bb_squeeze"])),
            structural_tp1=kind1 != "struct_mid",
        )
        metrics.update(course_score=score, score_breakdown=breakdown)
        metrics["geometry"].update(**{name: metrics[name] for name in (
            "flow_perp_ratio", "quote_vol_15m", "base_oi_build_pct", "trapped_oi_ratio", "oi_context",
        )}, course_score=score, score_breakdown=breakdown, rsi_divergence=rsi_div,
                                   adverse_flush_warn=mode == "limit" and adverse_flush_context)
        route = None if research_variant == "no_score" else course_score_route(tf, score)
        return plan, route

    def evaluate(zone, evaluation_price, *, closed_anchor):
        nonlocal daily_poc
        plan, reason = _evaluate_inner(zone, evaluation_price, closed_anchor=closed_anchor)
        if (plan is not None and plan.entry_mode == "limit" and zone.structure.kind in refinement_kinds
                and evaluation_price is not None and tick):
            if daily_poc is None:
                daily_poc = daily_volume_reference(snapshot)
            meta = zone.structure
            options = [("hvn_profile", node) for node in profile(meta.timeframe)]
            if ppoc := daily_poc.get("ppoc_1d"):
                options.append(("ppoc_1d", ppoc))
            sign = 1 if plan.direction == "LONG" else -1
            raw = plan
            raw_metrics = dict(diagnostics[zone.zone_id])
            for entry, source in internal_entry_nodes(
                options, meta.base_low, meta.base_high, raw.entry, evaluation_price, raw.sl, tick,
                sign, raw.structure_atr, MIN_STOP_PCT[meta.timeframe],
            ):
                diagnostics[zone.zone_id] = {}
                candidate, candidate_reason = _evaluate_inner(zone, evaluation_price, closed_anchor=closed_anchor, override_entry=entry)
                if (candidate is not None and candidate.rr_net >= raw.rr_net
                        and sign * (candidate.sl - raw.sl) <= 0
                        and not (reason is None and candidate_reason is not None)):
                    plan, reason = candidate, candidate_reason
                    diagnostics[zone.zone_id]["geometry"]["entry_refinement"] = {
                        "applied": True, "source": source, "raw_entry": raw.entry,
                        "refined_entry": candidate.entry,
                    }
                    break
            else:
                diagnostics[zone.zone_id] = raw_metrics
        if reason == "COURSE_SCORE_BELOW_THRESHOLD":
            plan = None
        meta = zone.structure
        tf = meta.timeframe
        bars, atr = grouped[tf], atrs[tf]
        metrics = diagnostics.setdefault(zone.zone_id, {})
        tier = course_zone_tier(reason) if reason in {None, "COURSE_USED_LEVEL", "COURSE_SCORE_WATCH"} else None
        metrics["zone_tier"] = tier
        if ("geometry" not in metrics and "revised_entry" not in metrics
                and tick and tick > 0 and math.isfinite(tick) and atr and reason != "COURSE_INVALID_GEOMETRY"):
            sign = 1 if meta.direction == "LONG" else -1
            entry_px = round_to_tick(meta.poc, tick, "nearest")
            low_b, high_b = structure_bounds(meta)
            trap_wick = _range_trap_wick(meta, bars, sign)
            boundary_px = low_b if sign > 0 else high_b
            if trap_wick is not None and math.isfinite(trap_wick):
                boundary_px = min(boundary_px, trap_wick) if sign > 0 else max(boundary_px, trap_wick)
            rounding_dir = "floor" if sign > 0 else "ceil"
            buf = _stop_buffer(meta, buffer_fraction, bars, entry_px)
            stop_px = round_to_tick(boundary_px - sign * buf, tick, rounding_dir)
            risk_px = sign * (entry_px - stop_px)
            if min(entry_px, stop_px) > 0 and risk_px > 0:
                metrics.setdefault("risk_pct", 100 * risk_px / entry_px)
                metrics.setdefault("risk_atr", risk_px / atr)
                cost_px = _estimated_cost(snapshot, "limit")
                tgt = None
                if cost_px is not None:
                    _, tgt = _targets(zone, levels, entry_px, sign, bars, atr, stop=stop_px, cost=cost_px, tick=tick)
                tp2_px = round_to_tick(tgt[0], tick, rounding_dir) if tgt is not None else None
                rr_val = (net_reward_risk(entry_px, stop_px, tp2_px, sign, cost_px)
                          if tp2_px and tp2_px > 0 else None)
                metrics["geometry"] = {
                    "freshness": metrics.get("freshness"),
                    "preview": True,
                    "entry": entry_px,
                    "sl": stop_px,
                    "tp2": tp2_px,
                    "risk_pct": 100 * risk_px / entry_px,
                    "risk_atr": risk_px / atr,
                    "rr": rr_val,
                    "structure_atr": atr,
                    "zone_tier": tier,
                }
                tier = course_zone_tier(reason) if reason in {None, "COURSE_USED_LEVEL", "COURSE_SCORE_WATCH"} else None
                metrics["zone_tier"] = tier
                metrics["geometry"]["zone_tier"] = tier
        elif isinstance(metrics.get("geometry"), dict):
            metrics["geometry"]["zone_tier"] = tier
        return plan, reason

    def live_veto(zone, plan, bar_reason, metrics, codes):
        if (not price or not math.isfinite(price) or price <= 0 or snapshot.price_ts_ms is None
                or not 0 <= snapshot.as_of_ms - snapshot.price_ts_ms <= 60_000):
            return "COURSE_STALE_PRICE"
        if _estimated_cost(snapshot, "limit") is None:
            return "COURSE_COST_UNAVAILABLE"
        meta = zone.structure
        tf = meta.timeframe
        atr = atrs[tf]
        if not tick or tick <= 0 or not math.isfinite(tick) or not atr:
            return bar_reason
        if not compact_zone(tf, meta.base_low, meta.base_high, atr):
            return "COURSE_ZONE_NOT_COMPACT"
        if macro_window:
            return "COURSE_MACRO_WINDOW"
        bars = grouped[tf]
        mode, _, _, freshness, _, confirmed_watch = entry_mode(zone, bars, atr)
        sign = 1 if meta.direction == "LONG" else -1
        flags, price_z_age_s = adverse_context(sign, snapshot.as_of_ms, futures)
        metrics.update(price_z_age_s=price_z_age_s,
                       **{f"adverse_{label}": active for label, active in flags.items()})
        if flush_blocks_entry(mode, flags["price_z"], flags["btc"]):
            return "COURSE_ADVERSE_FLUSH"
        funding_24h = regime.get("funding_24h")
        move_24h, funding_8h = regime.get("move_24h_pct"), regime.get("binance_funding_8h", regime.get("funding_8h"))
        regime_codes = (
            ("PHASE", regime.get("phase") in {"IGNITION", "EXPANSION", "SHAKEOUT", "CLIMAX",
                                            "DUMP_START", "DUMP", "PUMP_QUALIFIED", "DUMP_QUALIFIED"}),
            ("MOVE_24H", move_24h is not None and abs(move_24h) >= 30),
            ("FUNDING_INTERVAL", regime.get("funding_interval_h", regime.get("funding_hours")) == 1),
            ("FUNDING_8H", funding_8h is not None and abs(funding_8h) >= 0.0008),
            ("FUNDING_24H", funding_24h is not None and abs(funding_24h) >= 0.004),
        )
        if any(active for _, active in regime_codes):
            codes.extend(f"COURSE_REGIME_{name}" for name, active in regime_codes if active)
            return "COURSE_PUMP_DUMP_REGIME"
        if freshness == "USED":
            return "COURSE_USED_LEVEL"
        if freshness == "WEAKENED" and (not confirmed_watch or mode != "next_open"):
            return "COURSE_WATCH_CONFIRMATION"
        if plan is None:
            return bar_reason
        if plan.entry is None:
            raise RuntimeError('Course plan passed admission without an entry price')
        distance = abs(price - plan.entry)
        metrics["entry_dist_atr"] = distance / atr
        if mode == "limit":
            entry_limit = ENTRY_DIST_ATR_LIMIT[tf] * atr
            if meta.kind == "RANGE" and distance > min(entry_limit, (meta.base_high - meta.base_low) * range_fraction):
                return "COURSE_RANGE_TOO_FAR"
            if distance > entry_limit:
                return "COURSE_ENTRY_TOO_FAR"
        extreme_price = None
        if mode == "limit":
            extreme_price = _post_breakout_extreme(
                snapshot.candles_1m or (), bars, breakout_ms=meta.breakout_at_ms,
                as_of_ms=snapshot.as_of_ms, width_ms=TIMEFRAME_MS[tf], sign=sign,
            )
        reason = price_admission(
            snapshot, plan, min_rr=(metrics.get("geometry") or {}).get("min_target_r"),
            extreme_price=extreme_price,
        )
        if reason:
            metrics["decision_price"] = snapshot.price
            return reason
        return bar_reason

    for zone in levels:
        if (zone.is_active and zone.structure is not None and zone.structure.timeframe in TRADE_TFS
                and zone.structure.kind in STRATEGIES):
            tf = zone.structure.timeframe
            atr = atrs[tf]
            limit_gated = (bar_decisions is not None and tf in {"1h", "4h"} and atr is not None
                           and entry_mode(zone, grouped[tf], atr)[0] == "limit")
            if limit_gated and cache is None:
                decisions.append(CourseDecision(zone, None, None, (), "COURSE_NO_15M_ANCHOR", "not_evaluated"))
                continue
            evaluation_price = bars_15m[-1].close if limit_gated else price
            if evaluation_price is None or not math.isfinite(evaluation_price) or evaluation_price <= 0:
                evaluation_price = grouped[tf][-1].close if grouped[tf] else zone.structure.poc
            plan, bar_reason = evaluate(zone, evaluation_price, closed_anchor=limit_gated)
            if limit_gated:
                diagnostics[zone.zone_id]["limit_bar_close_ms"] = bar_close
            codes: list[str] = []
            reason = live_veto(zone, plan, bar_reason, diagnostics[zone.zone_id], codes)
            if reason is not None and reason != bar_reason and not codes:
                codes.append(reason)
            decisions.append(CourseDecision(
                zone, plan if reason == bar_reason else None, bar_reason, tuple(codes), reason,
                "passed" if reason is None else "rejected",
            ))
    return sorted(decisions, key=lambda item: (
        item.final_reason is not None, -TF_RANK[item.zone.structure.timeframe],
        abs((price or 0) - item.zone.structure.poc), -item.zone.structure.breakout_at_ms,
    ))
