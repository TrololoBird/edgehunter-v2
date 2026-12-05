"""Experimental 5m impulse on closed minute bars, with no routing side effects."""

from dataclasses import dataclass
from statistics import median
from typing import Sequence

from core.types import Candle
from engine.detectors.minute_impulse import MINUTE

WIDTH = 5 * MINUTE
HISTORY = 55


@dataclass(frozen=True, slots=True)
class ShadowImpulse:
    ts_ms: int
    direction: str
    price: float
    level: float
    rvol: float
    delta: float


def shadow_impulse_5m(bars: Sequence[Candle], *, min_turnover: float) -> ShadowImpulse | None:
    if len(bars) < HISTORY:
        return None
    window = bars[-HISTORY:]
    stamp = window[-1].ts_ms + MINUTE
    if stamp % WIDTH or any(b.ts_ms - a.ts_ms != MINUTE for a, b in zip(window, window[1:])):
        return None
    volumes = [bar.quote_volume for bar in window]
    if any(v is None or v < 0 for v in volumes):
        return None
    previous, recent = window[:-5], window[-5:]
    turnover = sum(volumes[-5:])
    baseline = median(sum(volumes[i:i+5]) for i in range(0, len(previous), 5))
    if turnover < min_turnover or baseline <= 0 or turnover < 2.5 * baseline or recent[0].open <= 0:
        return None
    buys = [bar.taker_buy_quote for bar in recent]
    if any(buy is None or buy < 0 or buy > vol for buy, vol in zip(buys, volumes[-5:])):
        return None
    close = recent[-1].close
    move = close / recent[0].open - 1
    delta = 2 * sum(buys) / turnover - 1
    support = min(b.low for b in previous[-15:])
    resistance = max(b.high for b in previous[-15:])
    if move <= -.015 and delta <= -.15 and close < support:
        return ShadowImpulse(stamp, "SHORT", close, support, turnover / baseline, delta)
    if move >= .015 and delta >= .18 and close > resistance:
        return ShadowImpulse(stamp, "LONG", close, resistance, turnover / baseline, delta)
    return None
