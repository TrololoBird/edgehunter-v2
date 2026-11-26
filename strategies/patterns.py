"""Causal, closed-candle pattern context for pattern-expansion rules."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from core.types import MarketSnapshot
from snapshot.store import TIMEFRAME_MS


@dataclass(frozen=True, slots=True)
class PatternFeatures:
    complete: bool
    missing_fields: tuple[str, ...] = ()
    pattern_type: Optional[str] = None
    confirmed_at_ms: Optional[int] = None
    compression: Optional[float] = None
    boundary: Optional[float] = None
    stop: Optional[float] = None


MAX_TRIANGLE_COMPRESSION = 0.75


def detect_pattern_expansion(snapshot: MarketSnapshot) -> PatternFeatures:
    """Detect only a closed 15m triangle/flag breakout; no match is a normal reject."""
    interval = TIMEFRAME_MS["15m"]
    bars = tuple(bar for bar in (snapshot.candles_15m or ())
                 if bar.ts_ms + interval <= snapshot.as_of_ms)
    if len(bars) < 17:
        return PatternFeatures(False, ("candles_15m",))
    atr = snapshot.atr_15m
    if atr is None or atr <= 0:
        return PatternFeatures(False, ("atr_15m",))

    impulse = bars[-17:-9]
    consolidation = bars[-9:-1]
    trigger = bars[-1]
    first, last = consolidation[:4], consolidation[4:]
    first_range = max(bar.high for bar in first) - min(bar.low for bar in first)
    last_range = max(bar.high for bar in last) - min(bar.low for bar in last)
    if first_range <= 0 or last_range < 0:
        return PatternFeatures(False, ("candles_15m_ohlc",))
    compression = last_range / first_range
    upper_first = max(bar.high for bar in first)
    upper_last = max(bar.high for bar in last)
    lower_first = min(bar.low for bar in first)
    lower_last = min(bar.low for bar in last)
    triangle = (compression <= MAX_TRIANGLE_COMPRESSION and upper_last < upper_first and lower_last > lower_first)

    if triangle:
        if trigger.close > upper_last:
            boundary, stop = upper_last, lower_last - 0.25 * atr
        elif trigger.close < lower_last:
            boundary, stop = lower_last, upper_last + 0.25 * atr
        else:
            return PatternFeatures(True)
        return PatternFeatures(True, (), "triangle", trigger.ts_ms + interval,
                               compression, boundary, stop)

    impulse_move = impulse[-1].close - impulse[0].open
    channel_width = max(bar.high for bar in consolidation) - min(bar.low for bar in consolidation)
    if abs(impulse_move) < 2.0 * atr or channel_width > 5.0 * atr:
        return PatternFeatures(True)
    impulse_direction = "LONG" if impulse_move > 0 else "SHORT"
    if impulse_direction == "LONG" and trigger.close > max(bar.high for bar in consolidation):
        return PatternFeatures(True, (), "flag", trigger.ts_ms + interval, compression,
                               max(bar.high for bar in consolidation),
                               min(bar.low for bar in consolidation) - 0.25 * atr)
    if impulse_direction == "SHORT" and trigger.close < min(bar.low for bar in consolidation):
        return PatternFeatures(True, (), "flag", trigger.ts_ms + interval, compression,
                               min(bar.low for bar in consolidation),
                               max(bar.high for bar in consolidation) + 0.25 * atr)
    return PatternFeatures(True)
