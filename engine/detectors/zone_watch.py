"""Deterministic zone watch detector."""

from __future__ import annotations
import math
from dataclasses import dataclass, replace
from statistics import median
from core.math_utils import modified_zscore, round_to_tick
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
    invalidation = state.outer_boundary if state.outer_boundary is not None else state.boundary
    displacement_atr = atr or state.sweep_atr
    distance = sign * (invalidation - zone_close.close) if zone_close is not None else 0.0
    minimum = .25 * displacement_atr if displacement_atr else 0.0
    zone_broken = (zone_close is not None and close_ms > state.zone_close_ms and minimum > 0
                   and (distance >= minimum or math.isclose(distance, minimum, rel_tol=1e-12)))
    if close_ms > state.zone_close_ms:
        state = replace(state, zone_close_ms=close_ms)
    kind = None
    price = None
    stamp = 0
    reclaim_bars = None
    reclaim_displacement_atr = None
    if bar is not None and bar_close_ms > state.last_ms:
        if bar.ts_ms > state.last_ms and state.status == "SWEEP_PENDING":
            # A gap can hide a reclaim or displacement. Do not combine evidence across it.
            state = replace(state, confirmed_sweep=False, sweep_oi_start=None)
        state = replace(state, last_ms=bar_close_ms)
        atr = state.sweep_atr or atr
        extreme = bar.low if sign > 0 else bar.high
        signed_boundary = sign * state.boundary
        signed_close = sign * bar.close
        if atr and state.status == "INTACT" and sign * extreme < signed_boundary - .15 * atr:
            state = replace(state, status="SWEEP_PENDING", sweep_extreme=extreme, sweep_atr=atr,
                            sweep_deadline_ms=_sweep_deadline(state.tf, bar_close_ms),
                            sweep_oi_start=oi_qty, sweep_start_ms=bar_close_ms)
        if state.status == "SWEEP_PENDING":
            confirming_sweep = sign * extreme < signed_boundary and (volume_spike or cvd_anomaly)
            extreme = min(state.sweep_extreme, extreme) if sign > 0 else max(state.sweep_extreme, extreme)
            state = replace(state, sweep_extreme=extreme,
                            confirmed_sweep=state.confirmed_sweep or confirming_sweep)
        recovered = (state.status == "SWEEP_PENDING"
                     and signed_close >= signed_boundary + .10 * state.sweep_atr)
        oi_confirmed = (
            oi_qty is not None and state.sweep_oi_start is not None and abs(oi_qty / state.sweep_oi_start - 1) >= .0025
        )
        if recovered and (state.confirmed_sweep or oi_confirmed):
            kind = "RECLAIMED"
        if kind:
            price, stamp = bar.close, bar_close_ms
            if state.sweep_start_ms is not None and bar_close_ms >= state.sweep_start_ms:
                reclaim_bars = max(1, (bar_close_ms - state.sweep_start_ms) // MINUTE + 1)
            if state.sweep_atr and state.sweep_atr > 0:
                reclaim_displacement_atr = (signed_close - signed_boundary) / state.sweep_atr
    if zone_broken:
        kind, price, stamp = "DISPLACED", zone_close.close, close_ms
        reclaim_bars = None
        if displacement_atr and displacement_atr > 0:
            reclaim_displacement_atr = distance / displacement_atr
    if kind is None:
        if (state.status == "SWEEP_PENDING" and state.sweep_deadline_ms is not None
                and observed_ms >= state.sweep_deadline_ms
                and (close_ms == observed_ms or bar is None)):
            return _expire_sweep(state, observed_ms), None
        return state, None
    direction = ("LONG" if sign > 0 else "SHORT") if kind == "RECLAIMED" else ("SHORT" if sign > 0 else "LONG")
    extreme_val = state.sweep_extreme
    if zone_broken and zone_close is not None:
        bar_extreme = zone_close.low if sign > 0 else zone_close.high
        if extreme_val is None:
            extreme_val = bar_extreme
        else:
            extreme_val = min(extreme_val, bar_extreme) if sign > 0 else max(extreme_val, bar_extreme)
    return replace(state, status=kind), BreakoutUpdate(
        kind, stamp, price, state.boundary, state.tf, state.side, direction,
        state.zone_id, extreme_val, displacement_atr if zone_broken else state.sweep_atr or atr,
        status=kind, reclaim_bars=reclaim_bars, reclaim_displacement_atr=reclaim_displacement_atr,
    )
