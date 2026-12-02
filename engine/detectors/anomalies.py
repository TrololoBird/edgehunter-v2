"""Deterministic anomalies detector."""

from __future__ import annotations
import math
from dataclasses import dataclass, replace
from typing import Optional, Sequence
from core.math_utils import modified_zscore
from core.types import MarketSnapshot, Zone
from strategies.market_context import sampled_oi


@dataclass(frozen=True, slots=True)
class AnomalyFrame:
    snapshot: MarketSnapshot
    price_change: Optional[float] = None
    price_history: Optional[tuple[float, ...]] = None
    oi_delta_pct: Optional[float] = None
    oi_history: Optional[tuple[float, ...]] = None
    rush_usd: Optional[float] = None
    rush_history_usd: Optional[tuple[float, ...]] = None
    whale_usd: Optional[float] = None
    whale_history_usd: Optional[tuple[float, ...]] = None
    liq_cascade_usd: Optional[float] = None
    liq_history_usd: Optional[tuple[float, ...]] = None


@dataclass(frozen=True, slots=True)
class DetectedAnomaly:
    event_id: str
    symbol: str
    ts_ms: int
    kind: str
    z_score: float
    value_usd: Optional[float]
    threshold: float
    in_zone: bool
    nearest_zone_id: Optional[str]
    zone_distance_atr: Optional[float]
    zone_map_available: bool
    nearest_zone_label: Optional[str]
    context: Optional[dict] = None


def detect_market_anomalies(snapshot, zones, oi_samples):
    bars = snapshot.candles_1m or ()
    price_end = bars[-1].ts_ms + 60_000 if bars else 0
    returns = tuple((b.close - a.close) / a.close for a, b in zip(bars, bars[1:])
                    if a.close > 0 and b.ts_ms - a.ts_ms == 60_000)
    price_change = (returns[-1] if returns and len(bars) >= 2
                    and bars[-1].ts_ms - bars[-2].ts_ms == 60_000
                    and 0 <= snapshot.as_of_ms - price_end < 120_000 else None)
    step = 300_000
    oi_end = snapshot.as_of_ms // step * step
    points = sampled_oi(oi_samples, oi_end, step, 48)
    changes = tuple(b / a - 1 for (_, a), (_, b) in zip(points, points[1:]))
    oi_change = changes[-1] if len(changes) >= 21 and abs(changes[-1]) >= 0.001 else None
    frame = AnomalyFrame(snapshot, price_change=price_change, price_history=returns[:-1],
                         oi_delta_pct=oi_change, oi_history=changes[:-1])
    detected = AnomalyDetector().detect(frame, zones, price_threshold_ceiling=3.0)
    result = []
    for item in detected:
        stamp = oi_end if item.kind == "oi_z" else price_end
        kind = "oi_qty_5m_z" if item.kind == "oi_z" else item.kind
        context = {
            **(item.context or {}),
            "evaluated_ms": snapshot.as_of_ms,
            "price_close": bars[-1].close if price_change is not None else None,
            "price_change_1m": price_change,
            "oi_change_5m": oi_change,
        }
        result.append(replace(item, event_id=f"{item.symbol}:{stamp}:{kind}", ts_ms=stamp, kind=kind,
                              context=context))
    return tuple(result)


class AnomalyDetector:
    """Detect only robust outliers; dollar flows are standardized to ADV when available."""

    def __init__(self, *, min_history: int = 20, zone_atr_multiple: float = 0.25) -> None:
        if min_history < 2 or zone_atr_multiple < 0:
            raise ValueError("min_history >= 2 и zone_atr_multiple >= 0 обязательны")
        self.min_history = min_history
        self.zone_atr_multiple = zone_atr_multiple

    def threshold(self, snapshot: MarketSnapshot) -> float:
        """Raise the z threshold in high volatility/deep-liquidity regimes, lower it otherwise."""
        threshold = 3.5
        if snapshot.price is not None and snapshot.price > 0 and snapshot.atr_15m is not None:
            volatility = snapshot.atr_15m / snapshot.price
            threshold += min(0.75, max(-0.75, 20.0 * (volatility - 0.02)))
        if snapshot.adv_24h is not None and snapshot.adv_24h > 0:
            liquidity_adjustment = 0.15 * (math.log10(snapshot.adv_24h) - 9.0)
            threshold += min(0.5, max(-0.5, liquidity_adjustment))
        return min(5.0, max(2.0, threshold))

    def detect(
        self,
        frame: AnomalyFrame,
        zones: Optional[Sequence[Zone]] = None,
        *, price_threshold_ceiling: float | None = None,
    ) -> tuple[DetectedAnomaly, ...]:
        snapshot = frame.snapshot
        active_zones = tuple(
            zone for zone in (zones if zones is not None else (snapshot.zones or ()))
            if zone.is_active
            and zone.extreme_ts is not None
            and zone.confirmed_at is not None
            and zone.extreme_ts <= zone.confirmed_at <= snapshot.as_of_ms
        )
        zone_map_available = zones is not None or snapshot.zones is not None
        threshold = self.threshold(snapshot)
        metrics = (
            ("price_z", frame.price_change, frame.price_history, None, False),
            ("oi_z", frame.oi_delta_pct, frame.oi_history, None, False),
            ("rush_z", frame.rush_usd, frame.rush_history_usd, frame.rush_usd, True),
            ("whales", frame.whale_usd, frame.whale_history_usd, frame.whale_usd, True),
            ("liq_cascade", frame.liq_cascade_usd, frame.liq_history_usd, frame.liq_cascade_usd, True),
        )
        results = []
        for kind, current, history, value_usd, normalize_dollars in metrics:
            if current is None or history is None:
                continue
            current_value, history_values = current, history
            adv = snapshot.adv_24h
            if normalize_dollars and adv is not None and math.isfinite(adv) and adv > 0:
                current_value = current / adv
                history_values = tuple(value / adv for value in history)
            z_score = modified_zscore(current_value, history_values, self.min_history)
            cutoff = min(threshold, price_threshold_ceiling) if kind == "price_z" and price_threshold_ceiling is not None else threshold
            if z_score is None or abs(z_score) < cutoff:
                continue
            nearest, distance, in_zone = self._nearest_zone(snapshot.price, snapshot.atr_15m, active_zones)
            results.append(DetectedAnomaly(
                event_id=f"{snapshot.symbol}:{snapshot.as_of_ms}:{kind}",
                symbol=snapshot.symbol,
                ts_ms=snapshot.as_of_ms,
                kind=kind,
                z_score=z_score,
                value_usd=value_usd,
                threshold=cutoff,
                in_zone=in_zone,
                nearest_zone_id=nearest.zone_id if nearest else None,
                zone_distance_atr=distance,
                zone_map_available=zone_map_available,
                nearest_zone_label=" · ".join(nearest.sources) if nearest else None,
                context={"zone_side": nearest.side, "zone_low": nearest.low, "zone_high": nearest.high}
                if nearest else None,
            ))
        return tuple(results)

    def _nearest_zone(
        self,
        price: Optional[float],
        atr: Optional[float],
        zones: Sequence[Zone],
    ) -> tuple[Optional[Zone], Optional[float], bool]:
        if price is None or not math.isfinite(price) or not zones:
            return None, None, False
        def dist(zone: Zone) -> float:
            return max(zone.low - price, 0.0, price - zone.high)
        nearest = min(zones, key=lambda zone: (dist(zone), zone.zone_id))
        raw_distance = dist(nearest)
        distance_atr = raw_distance / atr if atr is not None and math.isfinite(atr) and atr > 0 else None
        tolerance = max((atr or 0.0) * self.zone_atr_multiple, (nearest.high - nearest.low) / 2)
        return nearest, distance_atr, raw_distance <= tolerance
