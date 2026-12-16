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

    def _decay(age_ms: int) -> float:
        if age_ms < 0 or age_ms > tolerance_ms:
            return 0.0
        return math.exp(-math.log(2.0) * age_ms / 45_000.0)

    def anchors(
        field: str, max_age_ms: int, points: tuple[FlowPoint, ...] = flows, *,
        edges: tuple[tuple[str, int], ...] = (("start", start), ("end", end)),
        diagnostic: bool = True,
    ) -> tuple[tuple[float | None, ...], float]:
        nearest: list[FlowPoint | None] = [None] * len(edges)
        for point in reversed(points):
            if getattr(point, field) is None:
                continue
            for i, (_, stamp) in enumerate(edges):
                if nearest[i] is None and point.ts_ms <= stamp:
                    nearest[i] = point
            if all(point is not None for point in nearest):
                break
        values = []
        qualities = []
        for (label, stamp), point in zip(edges, nearest):
            if point is None:
                issue = "no_sample"
            else:
                issue = "stale" if stamp - point.ts_ms > max_age_ms else None
            if issue is not None:
                if diagnostic:
                    issues.append(f"{field}.{label}.{issue}")
                values.append(None)
                qualities.append(0.0)
            else:
                values.append(getattr(point, field))
                qualities.append(_decay(stamp - point.ts_ms))
        return tuple(values), (min(qualities) if qualities else 0.0)

    if snapshot.has_spot_market is False:
        issues.append("spot_cvd.no_spot_market")
        (spot_start, spot_end), spot_q = (None, None), 0.0
    else:
        (spot_start, spot_end), spot_q = anchors("spot_cvd", tolerance_ms)
    (futures_start, futures_mid, futures_end), fut_q = anchors(
        "futures_cvd", tolerance_ms, edges=(("start", start), ("mid", mid), ("end", end)))
    if futures_start is None or futures_end is None:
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
        if len(deltas) == width // minute:
            futures_start = 0.0
            futures_mid = sum(deltas[:len(deltas) // 2])
            futures_end = sum(deltas)
            fut_q = 1.0
            issues.append("futures_cvd.closed_1m_fallback")
    if oi_qty_samples is not None:
        oi_points = sampled_oi(oi_qty_samples, end, 300_000, 4)
        oi = oi_points[-1][1] / oi_points[0][1] - 1 if len(oi_points) == 4 else None
        if oi is None:
            issues.append("oi_qty.window_unavailable")
    else:
        oi_points = flows if oi_history is None else oi_history
        (oi_start, oi_end), _ = anchors("oi_usd", 300_000, oi_points)
        oi = (oi_end - oi_start) / oi_start if oi_start and oi_end is not None else None
    if futures_start is not None and futures_mid is not None and futures_end is not None:
        first = _sign(futures_mid - futures_start)
        second = _sign(futures_end - futures_mid)
        flip = second if first * second == -1 else 0
    else:
        flip = None
    volume = [c.quote_volume for c in bars[-21:]]
    rvol = None
    if len(volume) == 21 and all(v is not None for v in volume):
        avg = sum(volume[:-1]) / 20
        if avg > 0:
            rvol = volume[-1] / avg
    return FlowConfirmation(
        rvol, oi, (bars[-1].close > bars[-2].close and oi < 0) if len(bars) >= 2 and oi is not None else None,
        _sign(spot_end - spot_start) if spot_start is not None and spot_end is not None else None,
        _sign(futures_end - futures_start) if futures_start is not None and futures_end is not None else None,
        flip, tuple(issues),
        spot_end - spot_start if spot_start is not None and spot_end is not None else None,
        futures_end - futures_start if futures_start is not None and futures_end is not None else None,
        spot_q,
        fut_q,
    )


def classify_cvd_oi_tags(
    snapshot: MarketSnapshot,
    oi_qty_samples: tuple[tuple[int, float], ...] = (),
    zones: tuple = (),
    *,
    oi_chg_15m: float | None = None,
    window_ms: int = 3_600_000,
) -> dict[str, object]:
    """Derive deterministic 5m-1h CVD exhaustion/absorption tags and 24h OI round-trip."""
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
    bars = list(reversed(suffix))
    cvd_pattern: str | None = None
    if len(bars) >= 15:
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
        if med_qvol > 0:
            sell_absorbed = net_15 <= -1.5 * med_qvol and norm_delta <= -0.12 and dp_15 >= -0.15 and (at_support or not zones)
            buy_absorbed = net_15 >= 1.5 * med_qvol and norm_delta >= 0.12 and dp_15 <= 0.15 and (at_resist or not zones)
            if sell_absorbed or buy_absorbed:
                cvd_pattern = "CVD_ABSORPTION"
        if cvd_pattern is None and len(bars) >= 20:
            prior = bars[:-5]
            tail = bars[-5:]
            prior_open, prior_close = prior[0].open, prior[-1].close
            prior_dp = ((prior_close / prior_open) - 1.0) * 100.0
            prior_cvd = sum(2.0 * bar.taker_buy_quote - bar.quote_volume for bar in prior)
            tail_cvd = sum(2.0 * bar.taker_buy_quote - bar.quote_volume for bar in tail)
            prior_avg_body = sum(abs(b.close - b.open) for b in prior) / len(prior)
            tail_avg_body = sum(abs(b.close - b.open) for b in tail) / len(tail)
            oi_fading = oi_chg_15m is not None and oi_chg_15m < 0.0
            if (abs(prior_dp) >= 0.8
                    and prior_cvd * tail_cvd < 0
                    and (tail_avg_body < prior_avg_body or oi_fading)):
                cvd_pattern = "CVD_EXHAUSTION"

    oi_round_trip_pct: float | None = None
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
            oi_round_trip_pct = round(max(0.0, min(100.0, raw_rt)), 1)

    return {
        "cvd_pattern": cvd_pattern,
        "oi_round_trip_pct": oi_round_trip_pct,
        "oi_round_trip_80": oi_round_trip_pct is not None and oi_round_trip_pct >= 80.0,
    }
