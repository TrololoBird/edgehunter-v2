"""Deterministic closed-candle strategy rules for the four EdgeHunter setups."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Mapping, Optional, Sequence

from core.friction import FrictionCost, is_viable_target
from core.math_utils import round_to_tick
from core.types import Candle, MarketSnapshot, SignalPlan, Zone
from strategies.patterns import MAX_TRIANGLE_COMPRESSION
from strategies.fsm import REJECT_REASONS_RU
from strategies.market_context import HTFRegime, htf_regime


STRATEGY_PRIORITY = {
    "SFP_REVERSAL": 0,
    "ABSORPTION_BOUNCE": 1,
    "TREND_BREAKOUT": 2,
    "PATTERN_EXPANSION": 3,
}
MAX_TP1_ATR_15M = 4.5
MAX_TP2_ATR_15M = 10.0

_TIMEFRAME_MS = {"5m": 300_000, "15m": 900_000, "1h": 3_600_000, "4h": 14_400_000}


@dataclass(frozen=True, slots=True)
class StrategyContext:
    snapshot: MarketSnapshot
    zone: Zone
    candles: Mapping[str, Sequence[Candle]]
    target_zones: Optional[Sequence[Zone]]
    friction: Optional[FrictionCost]
    rvol: Optional[float] = None
    liq_cascade: Optional[bool] = None
    oi_change_pct: Optional[float] = None
    price_up_oi_down: Optional[bool] = None
    spot_cvd_direction: Optional[int] = None
    futures_cvd_direction: Optional[int] = None
    delta_flip_direction: Optional[int] = None
    l2_absorption_ratio: Optional[float] = None
    macro_event_distance_min: Optional[float] = None
    sweep_extreme: Optional[float] = None
    pattern_type: Optional[str] = None
    pattern_confirmed_at: Optional[int] = None
    pattern_compression: Optional[float] = None
    trend_swing_price: Optional[float] = None
    timeframe: str = "15m"
    fresh_counter_sfp_4h: Optional[bool] = None
    pattern_boundary: Optional[float] = None
    pattern_stop: Optional[float] = None
    use_sfp_limit_entry: bool = False
    pattern_detection_complete: Optional[bool] = None
    has_spot_market: Optional[bool] = None
    regime: Optional[HTFRegime] = None


@dataclass(frozen=True, slots=True)
class StrategyDecision:
    strategy_id: str
    symbol: str
    direction: Optional[str]
    matched: bool
    plan: Optional[SignalPlan] = None
    reject_reason: Optional[str] = None
    reject_reason_ru: Optional[str] = None
    missing_fields: tuple[str, ...] = ()


def _decision(
    strategy: str,
    ctx: StrategyContext,
    direction: Optional[str],
    *,
    matched: bool,
    reason: Optional[str] = None,
    plan: Optional[SignalPlan] = None,
    missing_fields: Sequence[str] = (),
) -> StrategyDecision:
    return StrategyDecision(
        strategy, ctx.snapshot.symbol, direction, matched, plan, reason,
        REJECT_REASONS_RU.get(reason, reason) if reason else None,
        tuple(missing_fields),
    )


def _valid_context(ctx: StrategyContext, timeframe: str) -> tuple[Optional[Candle], Optional[str], tuple[str, ...]]:
    snap, zone = ctx.snapshot, ctx.zone
    if not zone.is_active:
        return None, "DATA_DEGRADED", ("zone.is_active",)
    if zone.symbol != snap.symbol:
        return None, "DATA_DEGRADED", ("zone.symbol",)
    if zone.confirmed_at is None:
        return None, "DATA_DEGRADED", ("zone.confirmed_at",)
    if zone.extreme_ts is None:
        return None, "DATA_DEGRADED", ("zone.extreme_ts",)
    if zone.extreme_ts > zone.confirmed_at:
        return None, "DATA_DEGRADED", ("zone.extreme_ts", "zone.confirmed_at")
    if zone.confirmed_at > snap.as_of_ms:
        return None, "DATA_DEGRADED", ("zone.confirmed_at",)
    tick = snap.tick_size
    if tick is None or not math.isfinite(tick) or tick <= 0:
        return None, "DATA_DEGRADED", ("tick_size",)
    if timeframe not in _TIMEFRAME_MS:
        return None, "DATA_DEGRADED", ("timeframe",)
    atr = snap.atr_15m if timeframe in {"5m", "15m"} else snap.atr_1h
    atr_field = "atr_15m" if timeframe in {"5m", "15m"} else "atr_1h"
    if atr is None or not math.isfinite(atr) or atr <= 0:
        return None, "DATA_DEGRADED", (atr_field,)
    bars = ctx.candles.get(timeframe)
    if not bars:
        return None, "DATA_DEGRADED", (f"candles_{timeframe}",)
    interval = _TIMEFRAME_MS[timeframe]
    closed = [bar for bar in bars if bar.ts_ms + interval <= snap.as_of_ms]
    if not closed:
        return None, "DATA_DEGRADED", (f"candles_{timeframe}_closed",)
    candle = max(closed, key=lambda item: item.ts_ms)
    if (not all(math.isfinite(v) for v in (candle.open, candle.high, candle.low, candle.close))
            or candle.low > min(candle.open, candle.close) or candle.high < max(candle.open, candle.close)):
        return None, "DATA_DEGRADED", (f"candles_{timeframe}_ohlc",)
    return candle, None, ()


def _directional_targets(ctx: StrategyContext, direction: str, entry: float) -> tuple[Optional[float], Optional[float]]:
    if ctx.target_zones is None:
        return None, None
    candidates: set[float] = set()
    tick = ctx.snapshot.tick_size
    assert tick is not None
    rounding = "floor" if direction == "LONG" else "ceil"
    for zone in ctx.target_zones:
        if (not zone.is_active or zone.symbol != ctx.snapshot.symbol or zone.confirmed_at is None
                or zone.extreme_ts is None or zone.extreme_ts > zone.confirmed_at):
            continue
        if zone.confirmed_at > ctx.snapshot.as_of_ms:
            continue
        if (not math.isfinite(zone.low) or not math.isfinite(zone.high)
                or zone.low <= 0 or zone.low > zone.high):
            continue
        price = round_to_tick(zone.low if direction == "LONG" else zone.high, tick, rounding)
        if (direction == "LONG" and price > entry) or (direction == "SHORT" and price < entry):
            candidates.add(price)
    ordered = sorted(candidates, reverse=direction == "SHORT")
    return (ordered[0], ordered[1]) if len(ordered) >= 2 else (None, None)


def _build_plan(
    strategy: str,
    ctx: StrategyContext,
    direction: str,
    candle: Candle,
    stop: float,
    *,
    entry_override: Optional[float] = None,
) -> StrategyDecision:
    snap = ctx.snapshot
    unavailable = tuple(name for name, value in (
        ("friction", ctx.friction), ("target_zones", ctx.target_zones),
        ("tick_size", snap.tick_size),
    ) if value is None)
    if unavailable:
        return _decision(strategy, ctx, direction, matched=True, reason="DATA_DEGRADED",
                          missing_fields=unavailable)
    entry = round_to_tick(entry_override if entry_override is not None else candle.close, snap.tick_size, "nearest")
    tp1, tp2 = _directional_targets(ctx, direction, entry)
    if tp1 is None or tp2 is None:
        return _decision(strategy, ctx, direction, matched=True, reason="DATA_DEGRADED",
                          missing_fields=("target_zones.two_directional_targets",))
    mode = "floor" if direction == "LONG" else "ceil"
    atr = snap.atr_15m if strategy in {"SFP_REVERSAL", "ABSORPTION_BOUNCE"} else snap.atr_1h if ctx.timeframe in {"1h", "4h"} else snap.atr_15m
    if atr is None or atr <= 0:
        atr_field = "atr_15m" if strategy in {"SFP_REVERSAL", "ABSORPTION_BOUNCE"} or ctx.timeframe not in {"1h", "4h"} else "atr_1h"
        return _decision(strategy, ctx, direction, matched=True, reason="DATA_DEGRADED",
                          missing_fields=(atr_field,))
    spread_abs = ctx.friction.spread_pct * entry
    minimum_stop = max(0.45 * atr, 3.0 * spread_abs)
    if abs(entry - stop) < minimum_stop:
        stop = entry - minimum_stop if direction == "LONG" else entry + minimum_stop
    if abs(entry - stop) > 2.5 * atr:
        return _decision(strategy, ctx, direction, matched=True, reason="STOP_TOO_WIDE")
    sl = round_to_tick(stop, snap.tick_size, mode)
    horizon_atr = snap.atr_15m
    if horizon_atr is None or not math.isfinite(horizon_atr) or horizon_atr <= 0:
        return _decision(strategy, ctx, direction, matched=True, reason="DATA_DEGRADED",
                         missing_fields=("atr_15m",))
    if abs(tp1 - entry) > MAX_TP1_ATR_15M * horizon_atr:
        return _decision(strategy, ctx, direction, matched=True, reason="TP1_TOO_FAR")
    if abs(tp2 - entry) > MAX_TP2_ATR_15M * horizon_atr:
        return _decision(strategy, ctx, direction, matched=True, reason="TP2_TOO_FAR")
    viable, reason_ru = is_viable_target(entry, tp1, sl, ctx.friction.total_pct)
    target_floor = max(4.0 * ctx.friction.total_pct, 0.8 * atr / entry)
    if abs(tp1 - entry) / entry < target_floor:
        return _decision(strategy, ctx, direction, matched=True, reason="MICRO_TARGET_COST")
    if not viable:
        reason = "MICRO_TARGET_COST" if reason_ru and "Микро-цель" in reason_ru else "NARROW_CORRIDOR"
        return _decision(strategy, ctx, direction, matched=True, reason=reason)
    viable2, _ = is_viable_target(entry, tp2, sl, ctx.friction.total_pct)
    if not viable2:
        return _decision(strategy, ctx, direction, matched=True, reason="NARROW_CORRIDOR")
    risk = abs(entry - sl) / entry + ctx.friction.total_pct
    rr1 = (abs(tp1 - entry) / entry - ctx.friction.total_pct) / risk if risk > 0 else None
    rr2 = (abs(tp2 - entry) / entry - ctx.friction.total_pct) / risk if risk > 0 else None
    if rr1 is None or rr2 is None or rr1 < 1.2 or rr2 < 1.8:
        return _decision(strategy, ctx, direction, matched=True, reason="NARROW_CORRIDOR")
    plan = SignalPlan(
        signal_id=f"{snap.symbol}:{strategy}:{candle.ts_ms}",
        symbol=snap.symbol,
        strategy_id=strategy,
        direction=direction,
        state="PENDING",
        formed_at_ms=candle.ts_ms + _TIMEFRAME_MS["15m" if strategy in {"SFP_REVERSAL", "ABSORPTION_BOUNCE"} else ctx.timeframe],
        triggered_at_ms=candle.ts_ms + _TIMEFRAME_MS["15m" if strategy in {"SFP_REVERSAL", "ABSORPTION_BOUNCE"} else ctx.timeframe],
        entry=entry,
        sl=sl,
        tp1=tp1,
        tp2=tp2,
        cost_pct=ctx.friction.total_pct,
        rr_net=rr1,
        zone_id=ctx.zone.zone_id,
        reject_reason=None,
    )
    return _decision(strategy, ctx, direction, matched=True, plan=plan)


def evaluate_sfp_reversal(ctx: StrategyContext) -> StrategyDecision:
    candle, error, missing_fields = _valid_context(ctx, "15m")
    if error:
        return _decision("SFP_REVERSAL", ctx, None, matched=False, reason=error,
                         missing_fields=missing_fields)
    assert candle is not None
    atr = ctx.snapshot.atr_15m
    assert atr is not None
    if ctx.zone.score < 5.0:
        return _decision("SFP_REVERSAL", ctx, None, matched=False)
    candidates = []
    if candle.low < ctx.zone.low and candle.close > ctx.zone.low:
        candidates.append("LONG")
    if candle.high > ctx.zone.high and candle.close < ctx.zone.high:
        candidates.append("SHORT")
    if not candidates:
        return _decision("SFP_REVERSAL", ctx, None, matched=False)
    direction = candidates[0]
    amplitude = candle.high - candle.low
    if direction == "SHORT":
        rejection = candle.close < candle.open or (
            candle.high - max(candle.open, candle.close) >= 0.40 * amplitude
            and candle.close - candle.low <= amplitude / 3
        )
    else:
        rejection = candle.close > candle.open or (
            min(candle.open, candle.close) - candle.low >= 0.40 * amplitude
            and candle.high - candle.close <= amplitude / 3
        )
    if not rejection:
        return _decision("SFP_REVERSAL", ctx, direction, matched=True, reason="SFP_NO_REJECTION")
    regime = ctx.regime if ctx.regime is not None else htf_regime(ctx.snapshot)
    if regime.conflicts_with(direction):
        return _decision("SFP_REVERSAL", ctx, direction, matched=True, reason="HTF_TREND_CONFLICT")
    wick = (ctx.zone.low - candle.low) if direction == "LONG" else (candle.high - ctx.zone.high)
    valid_flow = (
        ctx.liq_cascade is True
        or (ctx.oi_change_pct is not None and ctx.oi_change_pct < -0.003)
        or (ctx.rvol is not None and ctx.rvol >= 2.0)
    )
    if not valid_flow:
        missing_flow = ctx.liq_cascade is None and ctx.oi_change_pct is None and ctx.rvol is None
        absent = tuple(name for name, value in (("liq_cascade", ctx.liq_cascade),
                                                 ("oi_change_pct", ctx.oi_change_pct),
                                                 ("rvol", ctx.rvol)) if value is None)
        return _decision("SFP_REVERSAL", ctx, direction, matched=missing_flow,
                         reason="DATA_DEGRADED" if missing_flow else None,
                         missing_fields=absent if missing_flow else ())
    if not 0.15 * atr <= wick <= 1.8 * atr or amplitude <= 0 or wick / amplitude < 0.40:
        return _decision("SFP_REVERSAL", ctx, direction, matched=False)
    extreme = ctx.sweep_extreme
    if extreme is None:
        extreme = candle.low if direction == "LONG" else candle.high
    spread_abs = (ctx.friction.spread_pct * candle.close) if ctx.friction else None
    if spread_abs is None:
        return _decision("SFP_REVERSAL", ctx, direction, matched=True, reason="DATA_DEGRADED",
                         missing_fields=("friction.spread_pct",))
    buffer = max(0.25 * atr, 3 * spread_abs)
    stop = extreme - buffer if direction == "LONG" else extreme + buffer
    entry_limit = None
    if ctx.use_sfp_limit_entry:
        entry_limit = (extreme + 0.35 * wick) if direction == "LONG" else (extreme - 0.35 * wick)
    entry_ref = entry_limit if entry_limit is not None else candle.close
    if abs(entry_ref - stop) > 2.2 * atr:
        return _decision("SFP_REVERSAL", ctx, direction, matched=True, reason="STOP_TOO_WIDE")
    return _build_plan("SFP_REVERSAL", ctx, direction, candle, stop, entry_override=entry_limit)


def evaluate_trend_breakout(ctx: StrategyContext) -> StrategyDecision:
    candle, error, missing_fields = _valid_context(ctx, ctx.timeframe)
    if error:
        return _decision("TREND_BREAKOUT", ctx, None, matched=False, reason=error,
                         missing_fields=missing_fields)
    assert candle is not None
    atr = ctx.snapshot.atr_15m
    assert atr is not None
    direction = "LONG" if candle.close > ctx.zone.high else "SHORT" if candle.close < ctx.zone.low else None
    if direction is None or ctx.zone.score < 4.5:
        return _decision("TREND_BREAKOUT", ctx, direction, matched=False)
    counter_sfp = ctx.fresh_counter_sfp_4h
    if counter_sfp is None:
        bars_4h = [bar for bar in ctx.candles.get("4h", ())
                   if ctx.zone.confirmed_at <= bar.ts_ms
                   and bar.ts_ms + _TIMEFRAME_MS["4h"] <= candle.ts_ms + _TIMEFRAME_MS[ctx.timeframe]]
        if not ctx.candles.get("4h"):
            return _decision("TREND_BREAKOUT", ctx, direction, matched=True, reason="DATA_DEGRADED",
                             missing_fields=("fresh_counter_sfp_4h",))
        counter_sfp = any(
            bar.high > ctx.zone.high and bar.close < ctx.zone.high if direction == "LONG"
            else bar.low < ctx.zone.low and bar.close > ctx.zone.low
            for bar in bars_4h[-3:]
        )
    if counter_sfp:
        return _decision("TREND_BREAKOUT", ctx, direction, matched=False)
    # The close is already outside; the breakout candle may open inside.
    if ctx.price_up_oi_down is None:
        return _decision("TREND_BREAKOUT", ctx, direction, matched=True, reason="DATA_DEGRADED",
                         missing_fields=("price_up_oi_down",))
    if ctx.price_up_oi_down:
        return _decision("TREND_BREAKOUT", ctx, direction, matched=True, reason="OI_UNWIND_ONLY")
    signed = 1 if direction == "LONG" else -1
    if ctx.spot_cvd_direction is None or ctx.futures_cvd_direction is None:
        absent = tuple(name for name, value in (
            ("spot_cvd_direction", ctx.spot_cvd_direction),
            ("futures_cvd_direction", ctx.futures_cvd_direction),
        ) if value is None)
        return _decision("TREND_BREAKOUT", ctx, direction, matched=True, reason="DATA_DEGRADED",
                         missing_fields=absent)
    if ctx.spot_cvd_direction != signed:
        return _decision("TREND_BREAKOUT", ctx, direction, matched=True, reason="NO_SPOT_CONFIRM")
    if ctx.futures_cvd_direction != signed:
        return _decision("TREND_BREAKOUT", ctx, direction, matched=True, reason="NO_FUTURES_CONFIRM")
    if ctx.oi_change_pct is None or ctx.rvol is None:
        absent = tuple(name for name, value in (("oi_change_pct", ctx.oi_change_pct),
                                                 ("rvol", ctx.rvol)) if value is None)
        return _decision("TREND_BREAKOUT", ctx, direction, matched=True, reason="DATA_DEGRADED",
                         missing_fields=absent)
    if ctx.rvol < 1.8 or ctx.oi_change_pct <= 0:
        return _decision("TREND_BREAKOUT", ctx, direction, matched=False)
    if abs(candle.close - (ctx.zone.high if direction == "LONG" else ctx.zone.low)) < 0.15 * atr:
        return _decision("TREND_BREAKOUT", ctx, direction, matched=False)
    entry_limit = None
    if candle.high - candle.low > 2.5 * atr:
        entry_limit = ctx.zone.high if direction == "LONG" else ctx.zone.low
    entry_ref = entry_limit if entry_limit is not None else candle.close
    raw_stop = (
        (ctx.trend_swing_price if ctx.trend_swing_price is not None else ctx.zone.low) - 0.3 * atr
        if direction == "LONG"
        else (ctx.trend_swing_price if ctx.trend_swing_price is not None else ctx.zone.high) + 0.3 * atr
    )
    min_risk, max_risk = 0.8 * atr, 2.5 * atr
    distance = abs(entry_ref - raw_stop)
    if distance > max_risk:
        return _decision("TREND_BREAKOUT", ctx, direction, matched=True, reason="STOP_TOO_WIDE")
    if distance < min_risk:
        raw_stop = entry_ref - min_risk if direction == "LONG" else entry_ref + min_risk
    return _build_plan("TREND_BREAKOUT", ctx, direction, candle, raw_stop, entry_override=entry_limit)


def evaluate_absorption_bounce(ctx: StrategyContext) -> StrategyDecision:
    candle, error, missing_fields = _valid_context(ctx, "15m")
    if error:
        return _decision("ABSORPTION_BOUNCE", ctx, None, matched=False, reason=error,
                         missing_fields=missing_fields)
    assert candle is not None
    atr = ctx.snapshot.atr_15m
    assert atr is not None
    if ctx.zone.side in {"support", "demand"}:
        direction = "LONG" if candle.low <= ctx.zone.high and candle.close >= ctx.zone.low else None
    elif ctx.zone.side in {"resistance", "supply"}:
        direction = "SHORT" if candle.high >= ctx.zone.low and candle.close <= ctx.zone.high else None
    else:
        direction = "LONG" if candle.low <= ctx.zone.high and candle.close >= ctx.zone.low else (
            "SHORT" if candle.high >= ctx.zone.low and candle.close <= ctx.zone.high else None
        )
    if direction is None or ctx.zone.score < 4.5 or ctx.zone.touches > 2:
        return _decision("ABSORPTION_BOUNCE", ctx, direction, matched=False)
    if ctx.macro_event_distance_min is None:
        return _decision("ABSORPTION_BOUNCE", ctx, direction, matched=True, reason="DATA_DEGRADED",
                         missing_fields=("macro_event_distance_min",))
    if abs(ctx.macro_event_distance_min) <= 15:
        return _decision("ABSORPTION_BOUNCE", ctx, direction, matched=False)
    signed = 1 if direction == "LONG" else -1
    point1 = ctx.rvol is not None and ctx.rvol >= 1.6 and ctx.futures_cvd_direction == signed
    point2 = ctx.delta_flip_direction == signed
    point3 = ctx.l2_absorption_ratio is not None and ctx.l2_absorption_ratio >= 1.5
    if ctx.spot_cvd_direction is None:
        missing = "spot_market" if ctx.has_spot_market is False else (
            "spot_market_metadata" if ctx.has_spot_market is None else "spot_cvd_direction"
        )
        return _decision("ABSORPTION_BOUNCE", ctx, direction, matched=True, reason="DATA_DEGRADED",
                         missing_fields=(missing,))
    point4 = ctx.spot_cvd_direction == signed
    if not point1:
        return _decision("ABSORPTION_BOUNCE", ctx, direction, matched=False)
    if ctx.l2_absorption_ratio is None:
        if ctx.delta_flip_direction is None:
            return _decision("ABSORPTION_BOUNCE", ctx, direction, matched=True, reason="DATA_DEGRADED",
                             missing_fields=("delta_flip_direction", "l2_absorption_ratio"))
        checklist_ok = point1 and point2 and point4
    else:
        checklist_ok = sum((point1, point2, point3, point4)) >= 3
    if not checklist_ok:
        return _decision("ABSORPTION_BOUNCE", ctx, direction, matched=False)
    stop = ctx.zone.low - 0.30 * atr if direction == "LONG" else ctx.zone.high + 0.30 * atr
    return _build_plan("ABSORPTION_BOUNCE", ctx, direction, candle, stop)


def evaluate_pattern_expansion(ctx: StrategyContext) -> StrategyDecision:
    candle, error, missing_fields = _valid_context(ctx, ctx.timeframe)
    if error:
        return _decision("PATTERN_EXPANSION", ctx, None, matched=False, reason=error,
                         missing_fields=missing_fields)
    assert candle is not None
    if ctx.zone.score < 4.0:
        return _decision("PATTERN_EXPANSION", ctx, None, matched=False)
    if ctx.pattern_detection_complete is False:
        return _decision("PATTERN_EXPANSION", ctx, None, matched=False, reason="DATA_DEGRADED",
                         missing_fields=("pattern_detector_inputs",))
    if ctx.pattern_detection_complete is True and ctx.pattern_type is None:
        return _decision("PATTERN_EXPANSION", ctx, None, matched=False)
    absent = tuple(name for name, value in (
        ("pattern_type", ctx.pattern_type if ctx.pattern_type in {"flag", "wedge", "triangle", "123"} else None),
        ("pattern_confirmed_at", ctx.pattern_confirmed_at),
        ("pattern_compression", ctx.pattern_compression),
        ("pattern_boundary", ctx.pattern_boundary),
        ("rvol", ctx.rvol),
        ("futures_cvd_direction", ctx.futures_cvd_direction),
    ) if value is None)
    if ctx.pattern_confirmed_at is not None and ctx.pattern_confirmed_at > ctx.snapshot.as_of_ms:
        absent += ("pattern_confirmed_at",)
    if absent:
        return _decision("PATTERN_EXPANSION", ctx, None, matched=False, reason="DATA_DEGRADED",
                         missing_fields=absent)
    if ctx.pattern_type in {"wedge", "triangle"} and ctx.pattern_compression > MAX_TRIANGLE_COMPRESSION:
        return _decision("PATTERN_EXPANSION", ctx, None, matched=False)
    boundary = ctx.pattern_boundary
    direction = "LONG" if candle.close > boundary else "SHORT" if candle.close < boundary else None
    if direction is None:
        return _decision("PATTERN_EXPANSION", ctx, None, matched=False)
    signed = 1 if direction == "LONG" else -1
    if ctx.rvol < 2.0 or ctx.futures_cvd_direction != signed:
        return _decision("PATTERN_EXPANSION", ctx, direction, matched=False)
    if ctx.spot_cvd_direction is not None and ctx.spot_cvd_direction != signed:
        return _decision("PATTERN_EXPANSION", ctx, direction, matched=True, reason="NO_SPOT_CONFIRM")
    atr = ctx.snapshot.atr_15m
    if atr is None:
        return _decision("PATTERN_EXPANSION", ctx, direction, matched=True, reason="DATA_DEGRADED",
                         missing_fields=("atr_15m",))
    stop = ctx.pattern_stop if ctx.pattern_stop is not None else (ctx.zone.low - 0.25 * atr if direction == "LONG" else ctx.zone.high + 0.25 * atr)
    return _build_plan("PATTERN_EXPANSION", ctx, direction, candle, stop)


_EVALUATORS = {
    "SFP_REVERSAL": evaluate_sfp_reversal,
    "TREND_BREAKOUT": evaluate_trend_breakout,
    "ABSORPTION_BOUNCE": evaluate_absorption_bounce,
    "PATTERN_EXPANSION": evaluate_pattern_expansion,
}


def evaluate_strategy(strategy_id: str, context: StrategyContext) -> StrategyDecision:
    try:
        evaluator = _EVALUATORS[strategy_id]
    except KeyError as exc:
        raise ValueError(f"Неизвестная стратегия: {strategy_id}") from exc
    return evaluator(context)


@dataclass(frozen=True, slots=True)
class CrowdingAssessment:
    available: bool
    overheated: Optional[bool]
    tag: Optional[str]
    countertrend_bonus: Optional[float]


def _percentile(values: Sequence[float], probability: float) -> Optional[float]:
    if len(values) < 20 or any(not math.isfinite(value) for value in values):
        return None
    ordered = sorted(values)
    position = probability * (len(ordered) - 1)
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] * (1 - fraction) + ordered[upper] * fraction


def assess_crowding(
    snapshot: MarketSnapshot,
    *,
    ls_history: Optional[Sequence[float]],
    funding_history: Optional[Sequence[float]],
    top_ratio_diverges: Optional[bool],
    price_stalled_at_zone: Optional[bool],
) -> CrowdingAssessment:
    """Treat extreme positioning as a contextual tag; it never gates a breakout alone."""
    if (
        snapshot.ls_global is None or snapshot.funding_rate is None
        or ls_history is None or funding_history is None
        or top_ratio_diverges is None or price_stalled_at_zone is None
    ):
        return CrowdingAssessment(False, None, None, None)
    ls_q95 = _percentile(ls_history, 0.95)
    funding_q95 = _percentile(funding_history, 0.95)
    if ls_q95 is None or funding_q95 is None:
        return CrowdingAssessment(False, None, None, None)
    overheated = (
        snapshot.ls_global > ls_q95 and snapshot.funding_rate > funding_q95
        and top_ratio_diverges and price_stalled_at_zone
    )
    return CrowdingAssessment(
        True,
        overheated,
        "Перегрев плеча / риск сквиза" if overheated else None,
        0.5 if overheated else 0.0,
    )


def resolve_conflicts(decisions: Sequence[StrategyDecision]) -> tuple[StrategyDecision, ...]:
    """Keep only the highest-priority accepted plan per symbol and direction."""
    winners: dict[tuple[str, str], StrategyDecision] = {}
    for decision in decisions:
        if decision.plan is None or decision.direction is None:
            continue
        key = decision.symbol, decision.direction
        current = winners.get(key)
        if current is None or STRATEGY_PRIORITY[decision.strategy_id] < STRATEGY_PRIORITY[current.strategy_id]:
            winners[key] = decision
    return tuple(sorted(winners.values(), key=lambda item: (item.symbol, STRATEGY_PRIORITY[item.strategy_id], item.direction or "")))
