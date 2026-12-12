"""Numerical helpers for closed market data and tick-aligned prices."""

import math
import statistics
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from typing import Optional, Sequence

from core.types import Candle


def round_to_tick(price: float, tick_size: float, mode: str = "nearest") -> float:
    """Round by tick; use floor for LONG plans and ceil for SHORT plans to stay conservative."""
    if price is None or tick_size is None or not math.isfinite(price) or not math.isfinite(tick_size) or tick_size <= 0:
        raise ValueError("price должен быть конечным, tick_size — конечным и положительным")
    rounding = {"nearest": ROUND_HALF_UP, "floor": ROUND_FLOOR, "ceil": ROUND_CEILING}.get(mode)
    if rounding is None:
        raise ValueError("mode должен быть 'nearest', 'floor' или 'ceil'")
    price_decimal = Decimal(str(price))
    tick_decimal = Decimal(str(tick_size))
    ticks = (price_decimal / tick_decimal).to_integral_value(rounding=rounding)
    return float(ticks * tick_decimal)


def vwap_contribution(bar: Candle) -> tuple[float, float]:
    base = bar.volume
    if not math.isfinite(base) or base <= 0:
        return 0.0, 0.0
    quote = bar.quote_volume
    if quote is None:
        quote = (bar.high + bar.low + bar.close) / 3 * base
    return (quote, base) if math.isfinite(quote) and quote > 0 else (0.0, 0.0)


def volume_weighted_average_price(bars: Sequence[Candle]) -> float | None:
    quote = base = 0.0
    for bar in bars:
        value, volume = vwap_contribution(bar)
        quote += value
        base += volume
    price = quote / base if base > 0 else None
    return price if price is not None and math.isfinite(price) else None


def modified_zscore(
    value: Optional[float], history: Optional[Sequence[float]], min_n: int = 20
) -> Optional[float]:
    """Return a robust z-score, falling back from MAD to IQR for degenerate MADs."""
    if value is None or history is None or min_n < 1 or len(history) < min_n or not math.isfinite(value):
        return None
    if any(item is None for item in history):
        return None
    values = [float(item) for item in history]
    if not all(math.isfinite(item) for item in values):
        return None
    if len(values) < 2:
        return None
    median = statistics.median(values)
    mad = statistics.median(abs(item - median) for item in values)
    delta = value - median
    if mad > 0:
        score = 0.67449 * delta / max(mad, 1e-12)
    else:
        quartiles = statistics.quantiles(values, n=4, method="inclusive")
        iqr_scale = (quartiles[2] - quartiles[0]) / 1.349
        if iqr_scale > 0:
            score = delta / iqr_scale
        else:
            return None
    return score if math.isfinite(score) else None


def wilder_atr(candles: Optional[Sequence[Candle]], period: int = 14) -> Optional[float]:
    """Calculate Wilder ATR from closed candles in chronological order."""
    if period < 1:
        raise ValueError("period должен быть положительным")
    if candles is None or len(candles) < period:
        return None
    true_ranges: list[float] = []
    previous_close: Optional[float] = None
    for candle in candles:
        if candle is None:
            return None
        if not all(math.isfinite(value) for value in (candle.high, candle.low, candle.close)):
            return None
        if candle.high < candle.low:
            raise ValueError("high не может быть ниже low")
        true_range = candle.high - candle.low
        if previous_close is not None:
            true_range = max(
                true_range,
                abs(candle.high - previous_close),
                abs(candle.low - previous_close),
            )
        true_ranges.append(true_range)
        previous_close = candle.close
    atr = sum(true_ranges[:period]) / period
    for true_range in true_ranges[period:]:
        atr = ((period - 1) * atr + true_range) / period
    return atr


def volatility_regime(atr_short: Optional[float], atr_long: Optional[float]) -> Optional[float]:
    """Return the short/long ATR ratio when both measurements are usable."""
    if atr_short is None or atr_long is None or not math.isfinite(atr_short) or not math.isfinite(atr_long):
        return None
    if atr_short < 0 or atr_long <= 0:
        return None
    return atr_short / atr_long
