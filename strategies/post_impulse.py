"""Causal empirical analog statistics after confirmed price impulses."""

from __future__ import annotations

import math
import statistics
from bisect import bisect_right
from dataclasses import dataclass
from typing import Optional, Sequence

from core.types import Candle, MarketSnapshot
from snapshot.store import TIMEFRAME_MS


@dataclass(frozen=True, slots=True)
class ProportionEstimate:
    probability: Optional[float]
    ci_low: Optional[float]
    ci_high: Optional[float]
    successes: int
    n: int


@dataclass(frozen=True, slots=True)
class HorizonStats:
    horizon_hours: float
    n: int
    update_extreme_before_half_retrace: ProportionEstimate
    retrace_382: ProportionEstimate
    retrace_50: ProportionEstimate
    median_hours_to_retrace_382: Optional[float]
    median_hours_to_retrace_50: Optional[float]
    mfe_q25: Optional[float]
    mfe_median: Optional[float]
    mfe_q75: Optional[float]
    mae_q25: Optional[float]
    mae_median: Optional[float]
    mae_q75: Optional[float]


@dataclass(frozen=True, slots=True)
class PostImpulseResult:
    as_of_ms: int
    impulse_ts_ms: int
    direction: str
    volume_regime: str
    trend_1d: str
    sigma_before_impulse: float
    impulse_return: float
    analog_count: int
    horizons: tuple[HorizonStats, ...]
    low_sample_warning: bool


@dataclass(frozen=True, slots=True)
class _Impulse:
    index: int
    direction: str
    volume_regime: str
    trend: str
    move: float
    tier: int


def _robust_sigma(returns: Sequence[float]) -> Optional[float]:
    if len(returns) < 20 or any(not math.isfinite(value) for value in returns):
        return None
    median = statistics.median(returns)
    mad = statistics.median(abs(value - median) for value in returns)
    if mad > 0:
        return 1.4826 * mad
    quartiles = statistics.quantiles(returns, n=4, method="inclusive")
    iqr = quartiles[2] - quartiles[0]
    return iqr / 1.349 if iqr > 0 else None


def wilson_interval(successes: int, n: int, confidence_z: float = 1.959963984540054) -> ProportionEstimate:
    if n < 0 or successes < 0 or successes > n:
        raise ValueError("Требуются 0 <= successes <= n")
    if n == 0:
        return ProportionEstimate(None, None, None, successes, 0)
    p = successes / n
    z2 = confidence_z * confidence_z
    denominator = 1 + z2 / n
    center = (p + z2 / (2 * n)) / denominator
    radius = confidence_z * math.sqrt(p * (1 - p) / n + z2 / (4 * n * n)) / denominator
    return ProportionEstimate(p, max(0.0, center - radius), min(1.0, center + radius), successes, n)


def _quantile(values: Sequence[float], q: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    pos = q * (len(ordered) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo)


def _ordered_closed_candles(candles, as_of_ms, bar_interval_ms):
    ordered = tuple(candles)
    if any(
        not all(math.isfinite(value) for value in (bar.open, bar.high, bar.low, bar.close))
        or bar.close <= 0 or bar.high < bar.low
        for bar in ordered
    ):
        return None
    if any(ordered[i].ts_ms >= ordered[i + 1].ts_ms for i in range(len(ordered) - 1)):
        raise ValueError("Свечи должны быть строго упорядочены по времени")
    closed_count = 0
    for candle in ordered:
        if candle.ts_ms + bar_interval_ms <= as_of_ms:
            closed_count += 1
        else:
            break
    return ordered[:closed_count]


_MINIMUM_HISTORY = 20


def _sample_impulse(ordered, returns, index, *, sample_tier, impulse_bars, bar_interval_ms, rvol, trend_1d):
    if sample_tier not in (1, 2, 3):
        return None
    absolute_floor = 0.025 if sample_tier == 1 else 0.03
    start_index = index - impulse_bars
    if any(ordered[pos].ts_ms - ordered[pos - 1].ts_ms != bar_interval_ms
           for pos in range(start_index + 1, index + 1)):
        return None
    pre_start_returns = returns[max(0, start_index - _MINIMUM_HISTORY * 4) : max(0, start_index - 1)]
    sigma = _robust_sigma(pre_start_returns)
    if sigma is None:
        return None
    start_close, end_close = ordered[start_index].close, ordered[index].close
    if start_close <= 0 or end_close <= 0:
        return None
    impulse_return = math.log(end_close / start_close)
    if abs(impulse_return) < absolute_floor or abs(impulse_return) < 2.2 * sigma:
        return None
    volume = rvol[index]
    trend = trend_1d[index]
    if volume is None or not math.isfinite(volume) or trend not in {"UP", "DOWN", "SIDE"}:
        return None
    return _Impulse(index, "UP" if impulse_return > 0 else "DOWN",
                    "HIGH" if volume >= 2.0 else "NORMAL", trend, abs(impulse_return), sample_tier)


def _impulse_events(ordered, returns, rvol, trend_1d, historical_tiers, tier, impulse_bars, bar_interval_ms):
    events = []
    for index in range(_MINIMUM_HISTORY + impulse_bars + 1, len(ordered)):
        sample_tier = historical_tiers[index] if historical_tiers is not None else tier
        event = _sample_impulse(
            ordered, returns, index, sample_tier=sample_tier, impulse_bars=impulse_bars,
            bar_interval_ms=bar_interval_ms, rvol=rvol, trend_1d=trend_1d,
        )
        if event is not None:
            events.append(event)
    return events


def _followthrough_bar(bar, event_close, sign, retrace38_line, retrace50_line, peak):
    if sign > 0:
        return bar.high - event_close, event_close - bar.low, bar.low <= retrace38_line, bar.low <= retrace50_line, bar.high > peak
    return event_close - bar.low, bar.high - event_close, bar.high >= retrace38_line, bar.high >= retrace50_line, bar.low < peak


def _measure_impulse_followthrough(ordered, event, start_index, end_index, sign):
    start_close = ordered[start_index].close
    event_close = ordered[event.index].close
    impulse_delta = event_close - start_close
    amplitude = abs(impulse_delta)
    if amplitude <= 0:
        return None
    peak = max(ordered[i].high for i in range(start_index, event.index + 1)) if sign > 0 else min(
        ordered[i].low for i in range(start_index, event.index + 1)
    )
    half_line = event_close - sign * amplitude * 0.5
    retrace38_line = event_close - sign * amplitude * 0.382
    retrace50_line = half_line
    hit38: Optional[int] = None
    hit50: Optional[int] = None
    updated_before_50 = False
    mfe = mae = 0.0
    for step, idx in enumerate(range(event.index + 1, end_index + 1), start=1):
        bar = ordered[idx]
        favorable, adverse, retrace38, retrace50, new_extreme = _followthrough_bar(
            bar, event_close, sign, retrace38_line, retrace50_line, peak,
        )
        mfe = max(mfe, favorable / amplitude)
        mae = max(mae, adverse / amplitude)
        # Intrabar order is unknown; if extension and 50% retrace share a bar,
        # resolve conservatively as retrace-first rather than inventing a path.
        if new_extreme and hit50 is None and not retrace50:
            updated_before_50 = True
            peak = bar.high if sign > 0 else bar.low
        if retrace38 and hit38 is None:
            hit38 = step
        if retrace50 and hit50 is None:
            hit50 = step
    return updated_before_50, hit38, hit50, mfe, mae


def _separated_horizon_bounds(ordered, event, horizon_bars, as_of_ms, bar_interval_ms, impulse_bars, previous_end):
    end_index = event.index + horizon_bars
    if end_index >= len(ordered) or ordered[end_index].ts_ms + bar_interval_ms > as_of_ms:
        return None
    if ordered[end_index].ts_ms - ordered[event.index].ts_ms != horizon_bars * bar_interval_ms:
        return None
    start_index = event.index - impulse_bars
    if ordered[start_index].ts_ms < previous_end + 4 * 3_600_000:
        return None
    return start_index, end_index


def _summarize_horizon(ordered, analogs, hours, as_of_ms, bar_interval_ms, impulse_bars, sign):
    horizon_bars = math.ceil(hours * 3_600_000 / bar_interval_ms)
    update_count = retrace_382_count = retrace_50_count = 0
    retrace_382_times: list[float] = []
    retrace_50_times: list[float] = []
    mfes: list[float] = []
    maes: list[float] = []
    sample_count = 0
    previous_end = -math.inf
    used_analogs = set()
    for event in analogs:
        bounds = _separated_horizon_bounds(ordered, event, horizon_bars, as_of_ms, bar_interval_ms,
                                           impulse_bars, previous_end)
        if bounds is None:
            continue
        start_index, end_index = bounds
        measurement = _measure_impulse_followthrough(ordered, event, start_index, end_index, sign)
        if measurement is None:
            continue
        updated_before_50, hit38, hit50, mfe, mae = measurement
        previous_end = ordered[end_index].ts_ms + bar_interval_ms
        sample_count += 1
        used_analogs.add(event.index)
        update_count += int(updated_before_50)
        retrace_382_count += int(hit38 is not None)
        retrace_50_count += int(hit50 is not None)
        if hit38 is not None:
            retrace_382_times.append(hit38 * bar_interval_ms / 3_600_000)
        if hit50 is not None:
            retrace_50_times.append(hit50 * bar_interval_ms / 3_600_000)
        mfes.append(mfe)
        maes.append(mae)
    return HorizonStats(
        float(hours), sample_count,
        wilson_interval(update_count, sample_count),
        wilson_interval(retrace_382_count, sample_count),
        wilson_interval(retrace_50_count, sample_count),
        statistics.median(retrace_382_times) if retrace_382_times else None,
        statistics.median(retrace_50_times) if retrace_50_times else None,
        _quantile(mfes, 0.25), _quantile(mfes, 0.5), _quantile(mfes, 0.75),
        _quantile(maes, 0.25), _quantile(maes, 0.5), _quantile(maes, 0.75),
    ), used_analogs


def _current_impulse_match(ordered, returns, events, impulse_bars):

    current_index = len(ordered) - 1
    current = next((event for event in reversed(events) if event.index == current_index), None)
    if current is None:
        return None
    current_start = current_index - impulse_bars
    current_sigma = _robust_sigma(
        returns[max(0, current_start - _MINIMUM_HISTORY * 4) : max(0, current_start - 1)]
    )
    if current_sigma is None:
        return None
    current_return = math.log(ordered[current_index].close / ordered[current_start].close)
    analogs = [
        event for event in events
        if event.index != current.index
        and (event.direction, event.volume_regime, event.trend, event.tier)
        == (current.direction, current.volume_regime, current.trend, current.tier)
    ]

    return current_index, current, current_sigma, current_return, analogs


def analyze_post_impulse(
    candles: Optional[Sequence[Candle]],
    *,
    as_of_ms: int,
    bar_interval_ms: int,
    impulse_bars: int,
    tier: int,
    rvol: Optional[Sequence[Optional[float]]],
    trend_1d: Optional[Sequence[Optional[str]]],
    horizons_hours: Sequence[int] = (1, 4, 12, 24),
    historical_tiers: Sequence[int | None] | None = None,
) -> Optional[PostImpulseResult]:
    """Match completed historical impulses to the latest closed impulse without lookahead.

    Candle timestamps are bar-open times. The latest impulse is eligible only when its
    closing timestamp is <= as_of_ms; its sigma uses returns strictly before its start.
    """
    if (
        candles is None or rvol is None or trend_1d is None or bar_interval_ms <= 0
        or impulse_bars < 1 or tier not in {1, 2, 3} or not horizons_hours
    ):
        return None
    ordered = _ordered_closed_candles(candles, as_of_ms, bar_interval_ms)
    if ordered is None:
        return None
    if (len(rvol) < len(ordered) or len(trend_1d) < len(ordered)
            or (historical_tiers is not None and len(historical_tiers) < len(ordered))):
        return None
    returns = [math.log(ordered[i].close / ordered[i - 1].close) for i in range(1, len(ordered))]
    if len(ordered) < _MINIMUM_HISTORY + impulse_bars + 2:
        return None
    events = _impulse_events(ordered, returns, rvol, trend_1d, historical_tiers, tier, impulse_bars, bar_interval_ms)
    match = _current_impulse_match(ordered, returns, events, impulse_bars)
    if match is None:
        return None
    current_index, current, current_sigma, current_return, analogs = match

    results: list[HorizonStats] = []
    used_analogs = set()
    sign = 1 if current.direction == "UP" else -1
    for hours in horizons_hours:
        result, used = _summarize_horizon(ordered, analogs, hours, as_of_ms, bar_interval_ms, impulse_bars, sign)
        results.append(result)
        used_analogs.update(used)
    return PostImpulseResult(
        as_of_ms, ordered[current_index].ts_ms, current.direction,
        current.volume_regime, current.trend, current_sigma, current_return,
        len(used_analogs), tuple(results), any(result.n < 25 for result in results),
    )


def _historical_volume_regimes(bars):
    volumes = [bar.quote_volume for bar in bars]
    rvol: list[Optional[float]] = []
    tiers: list[int | None] = []
    for index, volume in enumerate(volumes):
        history = volumes[max(0, index - 96):index]
        adv = sum(history) if len(history) == 96 and all(value is not None for value in history) else None
        if not adv:
            tier = None
        elif adv >= 1_000_000_000:
            tier = 1
        else:
            tier = 2 if adv >= 100_000_000 else 3
        tiers.append(tier)
        rvol.append(volume * 96 / adv if volume is not None and adv else None)
    return rvol, tiers


def _daily_trend_history(snapshot, bars):
    daily = sorted((bar for bar in (snapshot.candles_1d or ())
                    if bar.ts_ms + TIMEFRAME_MS["1d"] <= snapshot.as_of_ms), key=lambda bar: bar.ts_ms)
    daily_close_ms = [row.ts_ms + TIMEFRAME_MS["1d"] for row in daily]
    daily_closes = [row.close for row in daily]
    trends: list[Optional[str]] = []
    for bar in bars:
        closed_count = bisect_right(daily_close_ms, bar.ts_ms + 900_000)
        if closed_count < 3:
            trends.append(None)
            continue
        closes = daily_closes[max(0, closed_count - 5):closed_count]
        mean_close = sum(closes) / len(closes)
        relative = closes[-1] / mean_close - 1 if mean_close > 0 else 0.0
        if relative > 0.005:
            trends.append("UP")
        else:
            trends.append("DOWN" if relative < -0.005 else "SIDE")
    return trends


def snapshot_post_impulse(snapshot: MarketSnapshot) -> Optional[PostImpulseResult]:
    bars = snapshot.candles_15m
    if not bars:
        return None
    rvol, tiers = _historical_volume_regimes(bars)
    trends = _daily_trend_history(snapshot, bars)
    return analyze_post_impulse(bars, as_of_ms=snapshot.as_of_ms, bar_interval_ms=900_000,
                                impulse_bars=4, tier=3, rvol=rvol, trend_1d=trends, historical_tiers=tiers)
