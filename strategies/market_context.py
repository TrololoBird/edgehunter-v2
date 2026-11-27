"""Causal features shared by the live strategy runner and dashboard."""

from __future__ import annotations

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


def _sign(value: float) -> int:
    return (value > 0) - (value < 0)


def flow_confirmation(
    snapshot: MarketSnapshot, flows: tuple[FlowPoint, ...], *,
    oi_history: tuple[FlowPoint, ...] | None = None,
) -> FlowConfirmation:
    width = TIMEFRAME_MS["15m"]
    bars = tuple(c for c in (snapshot.candles_15m or ()) if c.ts_ms + width <= snapshot.as_of_ms)
    if not bars:
        return FlowConfirmation()
    start = bars[-1].ts_ms
    mid, end = start + width // 2, start + width

    def anchors(
        field: str, tolerance_ms: int, points: tuple[FlowPoint, ...] = flows,
    ) -> tuple[float | None, ...]:
        stamps = (start, mid, end)
        values: list[float | None] = [None] * len(stamps)
        for point in reversed(points):
            if point.ts_ms < start - tolerance_ms:
                break
            value = getattr(point, field)
            if value is None:
                continue
            for i, stamp in enumerate(stamps):
                if values[i] is None and 0 <= stamp - point.ts_ms <= tolerance_ms:
                    values[i] = value
            if all(v is not None for v in values):
                break
        return tuple(values)

    spot_start, _, spot_end = anchors("spot_cvd", 5000)
    futures_start, futures_mid, futures_end = anchors("futures_cvd", 5000)
    # The Binance 5m history has its own retention and a consistent USD basis.
    oi_points = flows if oi_history is None else oi_history
    oi_start, _, oi_end = anchors("oi_usd", 300_000, oi_points)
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
        flip,
    )
