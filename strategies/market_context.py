"""Causal features shared by the live strategy runner and dashboard."""

from __future__ import annotations

from dataclasses import dataclass

from core.types import Candle, MarketSnapshot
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


def _sign(value: float) -> int:
    return (value > 0) - (value < 0)


def flow_confirmation(
    snapshot: MarketSnapshot, flows: tuple[FlowPoint, ...], *,
    oi_history: tuple[FlowPoint, ...] | None = None,
) -> FlowConfirmation:
    width = TIMEFRAME_MS["15m"]
    bars = tuple(c for c in (snapshot.candles_15m or ()) if c.ts_ms + width <= snapshot.as_of_ms)
    if not bars:
        return FlowConfirmation(anchor_issues=("no_closed_15m",))
    start = bars[-1].ts_ms
    mid, end = start + width // 2, start + width

    issues = []

    def anchors(
        field: str, tolerance_ms: int, points: tuple[FlowPoint, ...] = flows, *,
        edges: tuple[tuple[str, int], ...] = (("start", start), ("end", end)),
        diagnostic: bool = True,
    ) -> tuple[float | None, ...]:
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
        for (label, stamp), point in zip(edges, nearest):
            issue = "no_sample" if point is None else "stale" if stamp - point.ts_ms > tolerance_ms else None
            if issue is not None:
                if diagnostic:
                    issues.append(f"{field}.{label}.{issue}")
                values.append(None)
            else:
                values.append(getattr(point, field))
        return tuple(values)

    if snapshot.has_spot_market is False:
        issues.append("spot_cvd.no_spot_market")
    spot_start, spot_end = anchors("spot_cvd", 5000, diagnostic=snapshot.has_spot_market is not False)
    futures_start, futures_mid, futures_end = anchors("futures_cvd", 5000,
        edges=(("start", start), ("mid", mid), ("end", end)))
    # The Binance 5m history has its own retention and a consistent USD basis.
    oi_points = flows if oi_history is None else oi_history
    oi_start, oi_end = anchors("oi_usd", 300_000, oi_points)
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
    )


@dataclass(frozen=True, slots=True)
class HTFRegime:
    trend_1h: int = 0
    trend_4h: int = 0
    local_break: int = 0

    def conflicts_with(self, direction: str) -> bool:
        side = 1 if direction == "LONG" else -1
        dominant_trend = self.trend_4h or self.trend_1h
        return dominant_trend == -side and self.local_break != side


def _closed_bars(snapshot: MarketSnapshot, timeframe: str) -> tuple[Candle, ...]:
    width = TIMEFRAME_MS[timeframe]
    return tuple(sorted(
        (bar for bar in (getattr(snapshot, f"candles_{timeframe}") or ())
         if bar.ts_ms + width <= snapshot.as_of_ms),
        key=lambda bar: bar.ts_ms,
    ))


def _range_trend(bars: tuple[Candle, ...]) -> int:
    if len(bars) < 8:
        return 0
    first, last = bars[-8:-4], bars[-4:]
    shift = _sign(max(x.high for x in last) - max(x.high for x in first))
    if not shift or _sign(min(x.low for x in last) - min(x.low for x in first)) != shift:
        return 0
    typical_range = sum(x.high - x.low for x in bars[-8:]) / 8
    return shift if shift * (last[-1].close - first[-1].close) >= typical_range > 0 else 0


def _confirmed_local_break(bars: tuple[Candle, ...]) -> int:
    prior = bars[-22:-1]
    if len(prior) < 5:
        return 0
    before, close = prior[-1].close, bars[-1].close
    highs, lows = [], []
    for i in range(2, len(prior) - 2):
        pivot = prior[i]
        neighbors = (*prior[i-2:i], *prior[i+1:i+3])
        if pivot.high > max(x.high for x in neighbors):
            highs.append(pivot.high)
        if pivot.low < min(x.low for x in neighbors):
            lows.append(pivot.low)
    if highs and before <= highs[-1] < close:
        return 1
    if lows and close < lows[-1] <= before:
        return -1
    return 0


def htf_regime(snapshot: MarketSnapshot) -> HTFRegime:
    return HTFRegime(
        _range_trend(_closed_bars(snapshot, "1h")),
        _range_trend(_closed_bars(snapshot, "4h")),
        _confirmed_local_break(_closed_bars(snapshot, "15m")),
    )
