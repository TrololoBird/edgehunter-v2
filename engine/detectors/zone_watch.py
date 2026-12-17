"""Deterministic zone watch detector."""

from __future__ import annotations
import math
from copy import replace
from dataclasses import dataclass
from statistics import median
from core.math_utils import modified_zscore, round_to_tick
from core.trading_rules import INVALIDATION_CONSECUTIVE_CLOSES, is_close_beyond_outer
from core.types import Candle
from snapshot.store import TIMEFRAME_MS
from engine.detectors.minute_impulse import MINUTE


LABELS = {"RECLAIMED": "Ложный пробой", "DISPLACED": "Истинный пробой"}


TERMINAL_ZONE_STATES = frozenset({"RECLAIMED", "DISPLACED", "COMPLETED", "BROKEN"})


COURSE_WATCH_KINDS = frozenset({
    "POC", "FLIP_POC", "STOP_VOLUME", "PP_EARLY", "PP_TRUE", "RANGE",
})


BREAKOUT_WATCH_TFS = frozenset({"15m", "1h", "4h"})


SWEEP_ZONE_BARS = 4


def breakout_level_key(symbol: str, tf: str, side: str, boundary: float, tick_size: float | None):
    if tick_size is not None and math.isfinite(tick_size) and tick_size > 0:
        boundary = round_to_tick(boundary, tick_size)
    return symbol, tf, side, boundary


def same_breakout_level(first, second, atr: float | None) -> bool:
    return first[:3] == second[:3] and abs(first[3] - second[3]) <= 0.35 * (atr or 0)


def breakout_evidence(bar, history, oi_samples):
    """Use closed-minute volume/CVD and causal, distinct Binance OI samples."""
    volumes = [item.quote_volume for item in history if item.quote_volume and item.quote_volume > 0]
    volume_spike = len(volumes) >= 20 and (bar.quote_volume or 0) >= 2 * median(volumes)

    def cvd_delta(item):
        quote, buy = item.quote_volume, item.taker_buy_quote
        return 2 * buy - quote if quote and buy is not None and 0 <= buy <= quote else None

    deltas = [value for item in history if (value := cvd_delta(item)) is not None]
    cvd_anomaly = abs(modified_zscore(cvd_delta(bar), deltas) or 0) >= 3.5
    stamp = bar.ts_ms + MINUTE
    observed = [qty for ts, qty in oi_samples if 0 <= stamp - ts <= 5 * MINUTE and math.isfinite(qty) and qty > 0]
    return volume_spike, observed[-1] if observed else None, cvd_anomaly


@dataclass(frozen=True, slots=True)
class ZoneWatch:
    symbol: str
    zone_id: str
    tf: str
    side: str
    boundary: float
    last_ms: int
    zone_close_ms: int
    status: str = "INTACT"
    sweep_extreme: float | None = None
    sweep_atr: float | None = None
    confirmed_sweep: bool = False
    sweep_deadline_ms: int | None = None
    outer_boundary: float | None = None
    sweep_oi_start: float | None = None
    sweep_start_ms: int | None = None
    consecutive_beyond: int = 0


def _sweep_deadline(tf: str, sweep_close_ms: int) -> int:
    width = TIMEFRAME_MS[tf]
    # Binance weekly candles start on Monday UTC; other Course intervals align to the epoch.
    anchor = 4 * TIMEFRAME_MS["1d"] if tf == "1w" else 0
    start = anchor + (sweep_close_ms - anchor) // width * width
    return start + SWEEP_ZONE_BARS * width


def _expire_sweep(state: ZoneWatch, stamp: int) -> ZoneWatch:
    return replace(state, status="COMPLETED", last_ms=max(stamp, state.last_ms))


@dataclass(frozen=True, slots=True)
class BreakoutUpdate:
    kind: str
    ts_ms: int
    price: float
    support: float
    level_tf: str
    side: str
    direction: str
    zone_id: str
    sweep_extreme: float | None
    atr: float | None
    status: str = "WATCH"
    reclaim_bars: int | None = None
    reclaim_displacement_atr: float | None = None


def _record_sweep_evidence(state, bar_close_ms, atr, sign, extreme, signed_boundary, volume_spike, oi_qty, cvd_anomaly):
    if atr and state.status == "INTACT" and sign * extreme < signed_boundary - .15 * atr:
        state = replace(state, status="SWEEP_PENDING", sweep_extreme=extreme, sweep_atr=atr,
                        sweep_deadline_ms=_sweep_deadline(state.tf, bar_close_ms),
                        sweep_oi_start=oi_qty, sweep_start_ms=bar_close_ms)
    if state.status == "SWEEP_PENDING":
        confirming_sweep = sign * extreme < signed_boundary and (volume_spike or cvd_anomaly)
        extreme = min(state.sweep_extreme, extreme) if sign > 0 else max(state.sweep_extreme, extreme)
        state = replace(state, sweep_extreme=extreme,
                        confirmed_sweep=state.confirmed_sweep or confirming_sweep)
    return state


def _observe_breakout_minute(state, bar, bar_close_ms, *, atr, sign, volume_spike, oi_qty, cvd_anomaly):
    if bar.ts_ms > state.last_ms and state.status == "SWEEP_PENDING":
        # A gap can hide a reclaim or displacement. Do not combine evidence across it.
        state = replace(state, confirmed_sweep=False, sweep_oi_start=None)
    state = replace(state, last_ms=bar_close_ms)
    atr = state.sweep_atr or atr
    extreme = bar.low if sign > 0 else bar.high
    signed_boundary = sign * state.boundary
    signed_close = sign * bar.close
    state = _record_sweep_evidence(state, bar_close_ms, atr, sign, extreme, signed_boundary,
                                   volume_spike, oi_qty, cvd_anomaly)
    recovered = (state.status == "SWEEP_PENDING"
                 and signed_close >= signed_boundary + .10 * state.sweep_atr)
    oi_confirmed = (
        oi_qty is not None and state.sweep_oi_start is not None and abs(oi_qty / state.sweep_oi_start - 1) >= .0025
    )
    confirmed = recovered and (state.confirmed_sweep or oi_confirmed)
    return state, atr, confirmed, signed_close - signed_boundary


def _reclaim_metrics(state, bar_close_ms, reclaim_distance):
    bars = None
    if state.sweep_start_ms is not None and bar_close_ms >= state.sweep_start_ms:
        bars = max(1, (bar_close_ms - state.sweep_start_ms) // MINUTE + 1)
    displacement = None
    if state.sweep_atr and state.sweep_atr > 0:
        displacement = reclaim_distance / state.sweep_atr
    return bars, displacement


def _closed_zone_displacement(state, zone_close, close_ms, atr, sign):
    invalidation = state.outer_boundary if state.outer_boundary is not None else state.boundary
    displacement_atr = atr or state.sweep_atr
    distance = sign * (invalidation - zone_close.close) if zone_close is not None else 0.0
    broken = False
    if zone_close is not None and close_ms > state.zone_close_ms:
        beyond = is_close_beyond_outer(zone_close.close, invalidation, sign)
        count = state.consecutive_beyond + 1 if beyond else 0
        state = replace(state, zone_close_ms=close_ms, consecutive_beyond=count)
        broken = count >= INVALIDATION_CONSECUTIVE_CLOSES
    return state, broken, distance, displacement_atr


def _breakout_extreme(state, zone_broken, zone_close, sign):
    extreme = state.sweep_extreme
    if not zone_broken or zone_close is None:
        return extreme
    bar_extreme = zone_close.low if sign > 0 else zone_close.high
    if extreme is None:
        return bar_extreme
    return min(extreme, bar_extreme) if sign > 0 else max(extreme, bar_extreme)


def _close_unconfirmed_sweep(state, observed_ms, close_ms, bar):
    if (state.status == "SWEEP_PENDING" and state.sweep_deadline_ms is not None
            and observed_ms >= state.sweep_deadline_ms and (close_ms == observed_ms or bar is None)):
        return _expire_sweep(state, observed_ms)
    return state


def _closed_minute_reclaim(state, bar, bar_close_ms, *, atr, sign, volume_spike, oi_qty, cvd_anomaly):
    if bar is None or bar_close_ms <= state.last_ms:
        return state, atr, None
    state, atr, reclaimed, distance = _observe_breakout_minute(
        state, bar, bar_close_ms, atr=atr, sign=sign, volume_spike=volume_spike,
        oi_qty=oi_qty, cvd_anomaly=cvd_anomaly,
    )
    if not reclaimed:
        return state, atr, None
    bars, displacement = _reclaim_metrics(state, bar_close_ms, distance)
    return state, atr, ("RECLAIMED", bar.close, bar_close_ms, bars, displacement)


def observe_breakout(
    state: ZoneWatch, bar: Candle | None, *, atr: float | None,
    volume_spike: bool = False, oi_qty: float | None = None, cvd_anomaly: bool = False,
    zone_close: Candle | None = None,
) -> tuple[ZoneWatch, BreakoutUpdate | None]:
    """Consume one closed minute or one delayed close of the zone timeframe."""
    if state.status in TERMINAL_ZONE_STATES:
        return state, None
    sign = 1 if state.side == "support" else -1
    width = TIMEFRAME_MS[state.tf]
    bar_close_ms = bar.ts_ms + MINUTE if bar else 0
    close_ms = zone_close.ts_ms + width if zone_close else 0
    observed_ms = max(bar_close_ms, close_ms)
    if state.status == "SWEEP_PENDING" and (
        state.sweep_deadline_ms is None or observed_ms > state.sweep_deadline_ms
    ):
        # A legacy pending state has no verifiable sweep start.
        return _expire_sweep(state, state.sweep_deadline_ms or state.last_ms), None
    state, zone_broken, distance, displacement_atr = _closed_zone_displacement(state, zone_close, close_ms, atr, sign)
    state, atr, candidate = _closed_minute_reclaim(
        state, bar, bar_close_ms, atr=atr, sign=sign, volume_spike=volume_spike,
        oi_qty=oi_qty, cvd_anomaly=cvd_anomaly,
    )
    if zone_broken and zone_close is not None:
        disp_ratio = (distance / displacement_atr) if (displacement_atr and displacement_atr > 0) else None
        candidate = "DISPLACED", zone_close.close, close_ms, None, disp_ratio
    if candidate is None:
        return _close_unconfirmed_sweep(state, observed_ms, close_ms, bar), None
    kind, price, stamp, reclaim_bars, reclaim_displacement_atr = candidate
    direction = "LONG" if (sign > 0) == (kind == "RECLAIMED") else "SHORT"
    extreme_val = _breakout_extreme(state, zone_broken, zone_close, sign)
    return replace(state, status=kind), BreakoutUpdate(
        kind, stamp, price, state.boundary, state.tf, state.side, direction,
        state.zone_id, extreme_val, displacement_atr if zone_broken else state.sweep_atr or atr,
        status=kind, reclaim_bars=reclaim_bars, reclaim_displacement_atr=reclaim_displacement_atr,
    )
