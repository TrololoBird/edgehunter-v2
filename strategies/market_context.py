"""Causal features shared by the live strategy runner and dashboard."""

from __future__ import annotations

import math
from dataclasses import dataclass

from core.types import MarketSnapshot
from snapshot.store import FlowPoint, TIMEFRAME_MS


@dataclass(frozen=True, slots=True)
class FlowConfirmation:
    rvol: float | None = None
    oi_change_pct: float | None = None
    price_up_oi_down: bool | None = None
    spot_cvd_direction: int | None = None
    futures_cvd_direction: int | None = None
    delta_flip_direction: int | None = None
    anchor_issues: tuple[str, ...] = ()
    spot_cvd_change: float | None = None
    futures_cvd_change: float | None = None
    spot_quality: float = 0.0
    futures_quality: float = 0.0


def sampled_oi(
    samples: tuple[tuple[int, float], ...], end_ms: int, step_ms: int, count: int,
) -> tuple[tuple[int, float], ...]:
    """Use distinct, causal Binance quantity samples on a fixed time grid."""
    values = []
    points = iter(reversed(samples))
    point = next(points, None)
    for target in range(end_ms, end_ms - step_ms * count, -step_ms):
        while point is not None and point[0] > target:
            point = next(points, None)
        if point is None or target - point[0] > 240_000 or point[1] <= 0:
            break
        values.append((target, point[1]))
        point = next(points, None)
    return tuple(reversed(values))


def _sign(value: float) -> int:
    return (value > 0) - (value < 0)


def _nearest_flow_points(points, field, edges):
    nearest = [None] * len(edges)
    for point in reversed(points):
        if getattr(point, field) is None:
            continue
        for index, (_, stamp) in enumerate(edges):
            if nearest[index] is None and point.ts_ms <= stamp:
                nearest[index] = point
        if all(point is not None for point in nearest):
            break
    return nearest


def _flow_anchors(points, field, edges, max_age_ms, tolerance_ms, issues):
    nearest = _nearest_flow_points(points, field, edges)
    values, qualities = [], []
    for (label, stamp), point in zip(edges, nearest):
        if point is None:
            issues.append(f"{field}.{label}.no_sample")
            values.append(None)
            qualities.append(0.0)
            continue
        age = stamp - point.ts_ms
        if age > max_age_ms:
            issues.append(f"{field}.{label}.stale")
            values.append(None)
            qualities.append(0.0)
            continue
        values.append(getattr(point, field))
        quality = math.exp(-math.log(2.0) * age / 45_000.0) if 0 <= age <= tolerance_ms else 0.0
        qualities.append(quality)
    return tuple(values), min(qualities) if qualities else 0.0


def _closed_minute_futures_cvd(snapshot, start, end, width):
    minute = TIMEFRAME_MS["1m"]
    closed = {bar.ts_ms: bar for bar in snapshot.candles_1m or ()
              if start <= bar.ts_ms < end and bar.ts_ms + minute <= snapshot.as_of_ms}
    deltas = []
    for stamp in range(start, end, minute):
        bar = closed.get(stamp)
        if bar is None or bar.quote_volume is None or bar.taker_buy_quote is None:
            break
        delta = 2 * bar.taker_buy_quote - bar.quote_volume
        if not math.isfinite(delta):
            break
        deltas.append(delta)
    if len(deltas) != width // minute:
        return None
    return 0.0, sum(deltas[:len(deltas) // 2]), sum(deltas)


def _oi_confirmation(flows, oi_history, oi_qty_samples, edges, end, tolerance_ms, issues):
    if oi_qty_samples is not None:
        oi_points = sampled_oi(oi_qty_samples, end, 300_000, 4)
        if len(oi_points) == 4:
            return oi_points[-1][1] / oi_points[0][1] - 1
        issues.append("oi_qty.window_unavailable")
        return None
    oi_points = flows if oi_history is None else oi_history
    (oi_start, oi_end), _ = _flow_anchors(oi_points, "oi_usd", edges, 300_000, tolerance_ms, issues)
    return (oi_end - oi_start) / oi_start if oi_start and oi_end is not None else None


def _flow_flip(start, mid, end):
    if start is None or mid is None or end is None:
        return None
    first = _sign(mid - start)
    second = _sign(end - mid)
    return second if first * second == -1 else 0


def _relative_quote_volume(bars):
    volume = [c.quote_volume for c in bars[-21:]]
    if len(volume) != 21 or any(v is None for v in volume):
        return None
    avg = sum(volume[:-1]) / 20
    return volume[-1] / avg if avg > 0 else None


def _flow_difference(start, end):
    return end - start if start is not None and end is not None else None


def flow_confirmation(
    snapshot: MarketSnapshot, flows: tuple[FlowPoint, ...], *,
    oi_history: tuple[FlowPoint, ...] | None = None,
    oi_qty_samples: tuple[tuple[int, float], ...] | None = None,
    tolerance_ms: int = 5000,
) -> FlowConfirmation:
    width = TIMEFRAME_MS["15m"]
    bars = tuple(c for c in (snapshot.candles_15m or ()) if c.ts_ms + width <= snapshot.as_of_ms)
    if not bars:
        return FlowConfirmation(anchor_issues=("no_closed_15m",))
    start = bars[-1].ts_ms
    mid, end = start + width // 2, start + width

    issues = []
    edges = (("start", start), ("end", end))
    if snapshot.has_spot_market is False:
        issues.append("spot_cvd.no_spot_market")
        (spot_start, spot_end), spot_q = (None, None), 0.0
    else:
        (spot_start, spot_end), spot_q = _flow_anchors(flows, "spot_cvd", edges, tolerance_ms, tolerance_ms, issues)
    future_edges = (("start", start), ("mid", mid), ("end", end))
    (futures_start, futures_mid, futures_end), fut_q = _flow_anchors(
        flows, "futures_cvd", future_edges, tolerance_ms, tolerance_ms, issues)
    if futures_start is None or futures_end is None:
        fallback = _closed_minute_futures_cvd(snapshot, start, end, width)
        if fallback is not None:
            futures_start, futures_mid, futures_end = fallback
            fut_q = 1.0
            issues.append("futures_cvd.closed_1m_fallback")
    oi = _oi_confirmation(flows, oi_history, oi_qty_samples, edges, end, tolerance_ms, issues)
    spot_change = _flow_difference(spot_start, spot_end)
    futures_change = _flow_difference(futures_start, futures_end)
    return FlowConfirmation(
        _relative_quote_volume(bars), oi,
        (bars[-1].close > bars[-2].close and oi < 0) if len(bars) >= 2 and oi is not None else None,
        _sign(spot_change) if spot_change is not None else None,
        _sign(futures_change) if futures_change is not None else None,
        _flow_flip(futures_start, futures_mid, futures_end), tuple(issues), spot_change, futures_change, spot_q, fut_q,
    )


def _contiguous_cvd_bars(snapshot, window_ms):
    as_of_ms = snapshot.as_of_ms
    minute = TIMEFRAME_MS["1m"]
    bars = [
        bar for bar in (snapshot.candles_1m or ())
        if as_of_ms - window_ms <= bar.ts_ms < as_of_ms
        and bar.ts_ms + minute <= as_of_ms
        and bar.quote_volume is not None and bar.quote_volume > 0
        and bar.taker_buy_quote is not None
        and 0 <= bar.taker_buy_quote <= bar.quote_volume < math.inf
        and math.isfinite(bar.open) and bar.open > 0
        and math.isfinite(bar.close) and bar.close > 0
    ]
    last_open = as_of_ms // minute * minute - minute
    # Keep only the contiguous suffix ending at the expected closed minute.
    suffix = []
    for bar in reversed(bars):
        if bar.ts_ms != last_open - len(suffix) * minute:
            break
        suffix.append(bar)
    return list(reversed(suffix))


def _cvd_absorption(bars, zones):
    recent_15 = bars[-15:]
    deltas_15 = [2.0 * bar.taker_buy_quote - bar.quote_volume for bar in recent_15]
    qvols_15 = sorted(bar.quote_volume for bar in recent_15)
    med_qvol = qvols_15[len(qvols_15) // 2]
    sum_qvol = sum(qvols_15)
    net_15 = sum(deltas_15)
    open_15, close_15 = recent_15[0].open, recent_15[-1].close
    dp_15 = ((close_15 / open_15) - 1.0) * 100.0
    norm_delta = net_15 / sum_qvol
    at_support = any(z.is_active and z.side == "support" and z.low <= close_15 <= z.high * 1.005 for z in zones)
    at_resist = any(z.is_active and z.side == "resistance" and z.low * 0.995 <= close_15 <= z.high for z in zones)
    if med_qvol <= 0:
        return False
    sell_absorbed = net_15 <= -1.5 * med_qvol and norm_delta <= -0.12 and dp_15 >= -0.15 and (at_support or not zones)
    buy_absorbed = net_15 >= 1.5 * med_qvol and norm_delta >= 0.12 and dp_15 <= 0.15 and (at_resist or not zones)
    return sell_absorbed or buy_absorbed


def _cvd_exhaustion(bars, oi_chg_15m):
    prior = bars[:-5]
    tail = bars[-5:]
    prior_open, prior_close = prior[0].open, prior[-1].close
    prior_dp = ((prior_close / prior_open) - 1.0) * 100.0
    prior_cvd = sum(2.0 * bar.taker_buy_quote - bar.quote_volume for bar in prior)
    tail_cvd = sum(2.0 * bar.taker_buy_quote - bar.quote_volume for bar in tail)
    prior_avg_body = sum(abs(b.close - b.open) for b in prior) / len(prior)
    tail_avg_body = sum(abs(b.close - b.open) for b in tail) / len(tail)
    oi_fading = oi_chg_15m is not None and oi_chg_15m < 0.0
    return abs(prior_dp) >= 0.8 and prior_cvd * tail_cvd < 0 and (tail_avg_body < prior_avg_body or oi_fading)


def _oi_round_trip(as_of_ms, oi_qty_samples):
    horizon_samples = [
        (ts, qty) for ts, qty in oi_qty_samples
        if as_of_ms - 26 * 3_600_000 <= ts <= as_of_ms and math.isfinite(qty) and qty > 0
    ]
    if len(horizon_samples) >= 3:
        oi_start = horizon_samples[0][1]
        oi_peak = max(qty for _, qty in horizon_samples)
        oi_now = horizon_samples[-1][1]
        if oi_peak >= oi_start * 1.05 and oi_peak > oi_start:
            raw_rt = 100.0 * (oi_peak - oi_now) / (oi_peak - oi_start)
            return round(max(0.0, min(100.0, raw_rt)), 1)
    return None


def classify_cvd_oi_tags(
    snapshot: MarketSnapshot,
    oi_qty_samples: tuple[tuple[int, float], ...] = (),
    zones: tuple = (),
    *,
    oi_chg_15m: float | None = None,
    window_ms: int = 3_600_000,
) -> dict[str, object]:
    """Derive deterministic 5m-1h CVD exhaustion/absorption tags and 24h OI round-trip."""
    bars = _contiguous_cvd_bars(snapshot, window_ms)
    cvd_pattern = None
    if len(bars) >= 15 and _cvd_absorption(bars, zones):
        cvd_pattern = "CVD_ABSORPTION"
    elif len(bars) >= 20 and _cvd_exhaustion(bars, oi_chg_15m):
        cvd_pattern = "CVD_EXHAUSTION"
    oi_round_trip_pct = _oi_round_trip(snapshot.as_of_ms, oi_qty_samples)
    return {
        "cvd_pattern": cvd_pattern,
        "oi_round_trip_pct": oi_round_trip_pct,
        "oi_round_trip_80": oi_round_trip_pct is not None and oi_round_trip_pct >= 80.0,
    }
