"""Hybrid liquidation map keeping verified Hyperliquid facts separate from CEX estimates."""

import math
from dataclasses import dataclass, replace
from typing import Optional, Sequence

from v2.core.math_utils import round_to_tick
from v2.core.types import Candle


@dataclass(frozen=True, slots=True)
class HyperliquidPosition:
    position_id: str
    side: str
    liquidation_price: Optional[float]
    notional_usd: Optional[float]
    source_as_of_ms: int
    confirmed_at: Optional[int]


@dataclass(frozen=True, slots=True)
class CexEstimateInput:
    oi_delta_usd: Optional[float]
    reference_price: Optional[float]
    as_of_ms: int
    oi_delta_started_at_ms: Optional[int]
    price_history: Optional[tuple[Candle, ...]]
    price_bar_ms: int = 900_000
    leverage_grid: tuple[tuple[float, float], ...] = (
        (5.0, 0.20), (10.0, 0.30), (20.0, 0.30), (50.0, 0.20),
    )
    maintenance_margin_pct: float = 0.005


@dataclass(frozen=True, slots=True)
class LiqBin:
    price: float
    side: str
    notional_usd: float
    layers: tuple[str, ...]
    source_count: int


@dataclass(frozen=True, slots=True)
class LiquidationMagnet:
    price: float
    notional_usd: float
    side: str
    layers: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class LiquidationLayer:
    layer_id: str
    bins: tuple[LiqBin, ...]
    available: bool
    excluded_unconfirmed: int = 0
    burned_baskets: int = 0
    note: Optional[str] = None


@dataclass(frozen=True, slots=True)
class LiquidationMap:
    as_of_ms: int
    reference_price: Optional[float]
    hyperliquid_fact: Optional[LiquidationLayer]
    cex_est: Optional[LiquidationLayer]
    bins: tuple[LiqBin, ...]
    top_magnet: Optional[LiquidationMagnet]
    bottom_magnet: Optional[LiquidationMagnet]
    cascade_threshold: Optional[float]


class LiquidationMapEngine:
    """Aggregate confirmed on-chain positions and clearly labelled OI/leverage estimates."""

    def __init__(self, *, bin_pct: float = 0.001, cascade_fraction: float = 0.25) -> None:
        if bin_pct <= 0 or not 0 < cascade_fraction <= 1:
            raise ValueError("bin_pct должен быть > 0, cascade_fraction — в диапазоне (0, 1]")
        self.bin_pct = bin_pct
        self.cascade_fraction = cascade_fraction

    def build(
        self,
        *,
        as_of_ms: int,
        reference_price: Optional[float],
        hyperliquid_positions: Optional[Sequence[HyperliquidPosition]],
        cex: Optional[CexEstimateInput],
        tick_size: Optional[float] = None,
    ) -> LiquidationMap:
        if reference_price is not None and (not math.isfinite(reference_price) or reference_price <= 0):
            raise ValueError("reference_price должен быть конечным и положительным или None")
        fact = self._fact_layer(as_of_ms, reference_price, hyperliquid_positions)
        estimate = self._cex_layer(cex, as_of_ms)
        raw_bins = tuple((fact.bins if fact is not None else ())) + tuple(
            estimate.bins if estimate is not None else ()
        )
        step = max(tick_size or 0.0, (reference_price or 0.0) * self.bin_pct)
        bins = self._aggregate(raw_bins, step) if step > 0 else ()
        top = self._magnet(bins, "short")
        bottom = self._magnet(bins, "long")
        cascade = self._cascade(bins, reference_price)
        if tick_size is not None:
            if not math.isfinite(tick_size) or tick_size <= 0:
                raise ValueError("tick_size должен быть конечным и положительным")
            top = replace(top, price=round_to_tick(top.price, tick_size)) if top is not None else None
            bottom = replace(bottom, price=round_to_tick(bottom.price, tick_size)) if bottom is not None else None
            cascade = round_to_tick(cascade, tick_size) if cascade is not None else None
        return LiquidationMap(as_of_ms, reference_price, fact, estimate, bins, top, bottom, cascade)

    def _fact_layer(
        self,
        as_of_ms: int,
        reference_price: Optional[float],
        positions: Optional[Sequence[HyperliquidPosition]],
    ) -> Optional[LiquidationLayer]:
        if positions is None:
            return None
        bins = []
        excluded = 0
        burned = 0
        for position in positions:
            if (
                position.confirmed_at is None
                or position.confirmed_at > as_of_ms
                or position.source_as_of_ms > as_of_ms
                or position.confirmed_at < position.source_as_of_ms
                or position.liquidation_price is None
                or position.notional_usd is None
                or not math.isfinite(position.liquidation_price)
                or not math.isfinite(position.notional_usd)
                or position.liquidation_price <= 0
                or position.notional_usd <= 0
                or position.side not in {"long", "short"}
            ):
                excluded += 1
                continue
            liq_price = position.liquidation_price
            if reference_price is not None and (
                (position.side == "long" and reference_price <= liq_price)
                or (position.side == "short" and reference_price >= liq_price)
            ):
                burned += 1
                continue
            bins.append(LiqBin(liq_price, position.side, position.notional_usd,
                               ("hyperliquid_fact",), 1))
        return LiquidationLayer("Hyperliquid Fact", tuple(bins), True, excluded, burned)

    def _cex_layer(self, source: Optional[CexEstimateInput], as_of_ms: int) -> Optional[LiquidationLayer]:
        if source is None:
            return None
        if (
            source.as_of_ms != as_of_ms
            or source.oi_delta_usd is None
            or source.reference_price is None
            or source.oi_delta_started_at_ms is None
            or source.price_history is None
            or not source.price_history
            or source.oi_delta_started_at_ms > source.as_of_ms
            or source.reference_price <= 0
            or source.price_bar_ms <= 0
            or not math.isfinite(source.oi_delta_usd)
            or not math.isfinite(source.reference_price)
        ):
            return None
        total_weight = sum(weight for _, weight in source.leverage_grid)
        if total_weight <= 0 or any(leverage <= 1 or weight < 0 for leverage, weight in source.leverage_grid):
            raise ValueError("Некорректная сетка плеч")
        if source.oi_delta_usd <= 0:
            return LiquidationLayer(
                "CEX Est", (), True, note="Нет положительной дельты OI: новые корзины не оцениваются"
            )
        bins = []
        burned = 0
        for leverage, weight in source.leverage_grid:
            if weight == 0:
                continue
            allocated = source.oi_delta_usd * weight / total_weight / 2
            long_price = source.reference_price * (1 - 1 / leverage + source.maintenance_margin_pct)
            short_price = source.reference_price * (1 + 1 / leverage - source.maintenance_margin_pct)
            for side, liq_price in (("long", long_price), ("short", short_price)):
                if self._basket_burned(source, side, liq_price):
                    burned += 1
                    continue
                bins.append(LiqBin(liq_price, side, allocated, ("cex_est",), 1))
        return LiquidationLayer("CEX Est", tuple(bins), True, burned_baskets=burned,
                                note="Оценка распределена симметрично по сторонам; это не фактические позиции")

    @staticmethod
    def _basket_burned(source: CexEstimateInput, side: str, liq_price: float) -> bool:
        if source.price_history is None:
            return False
        for candle in source.price_history:
            if candle.ts_ms < source.oi_delta_started_at_ms:
                continue
            if candle.ts_ms + source.price_bar_ms > source.as_of_ms:
                continue
            if side == "long" and candle.low <= liq_price:
                return True
            if side == "short" and candle.high >= liq_price:
                return True
        return False

    @staticmethod
    def _aggregate(bins: Sequence[LiqBin], step: float) -> tuple[LiqBin, ...]:
        grouped: dict[tuple[str, int], list[LiqBin]] = {}
        for item in bins:
            key = item.side, int(round(item.price / step))
            grouped.setdefault(key, []).append(item)
        result = []
        for (side, bucket), rows in grouped.items():
            notional = sum(row.notional_usd for row in rows)
            price = sum(row.price * row.notional_usd for row in rows) / notional
            layers = tuple(sorted({layer for row in rows for layer in row.layers}))
            result.append(LiqBin(price, side, notional, layers, sum(row.source_count for row in rows)))
        return tuple(sorted(result, key=lambda row: (row.price, row.side)))

    @staticmethod
    def _magnet(bins: Sequence[LiqBin], side: str) -> Optional[LiquidationMagnet]:
        candidates = [row for row in bins if row.side == side]
        if not candidates:
            return None
        strongest = max(candidates, key=lambda row: (row.notional_usd, -row.price if side == "long" else row.price))
        return LiquidationMagnet(strongest.price, strongest.notional_usd, side, strongest.layers)

    def _cascade(self, bins: Sequence[LiqBin], reference_price: Optional[float]) -> Optional[float]:
        if not bins or reference_price is None:
            return None
        sides = ("long", "short")
        totals = {side: sum(row.notional_usd for row in bins if row.side == side) for side in sides}
        side = max(sides, key=lambda item: totals[item])
        total = totals[side]
        if total <= 0:
            return None
        direction = 1 if side == "short" else -1
        ordered = sorted(
            (row for row in bins if row.side == side and (row.price - reference_price) * direction > 0),
            key=lambda row: abs(row.price - reference_price),
        )
        accumulated = 0.0
        for row in ordered:
            accumulated += row.notional_usd
            if accumulated >= total * self.cascade_fraction:
                return row.price
        return None
