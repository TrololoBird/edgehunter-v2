"""Hybrid liquidation map keeping verified Hyperliquid facts separate from CEX estimates."""

import math
from dataclasses import dataclass, replace
from typing import Optional, Sequence

from core.math_utils import round_to_tick
from core.types import Candle
from strategies.market_context import sampled_oi

HL_MAX_POSITION_AGE_MS = 40 * 60_000


@dataclass(frozen=True, slots=True)
class HyperliquidPosition:
    position_id: str
    side: str
    liquidation_price: Optional[float]
    notional_usd: Optional[float]
    source_as_of_ms: int
    confirmed_at: Optional[int]
    coin: Optional[str] = None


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
    max_leverage: float | None = None


def cex_input_from_binance_quantity(snapshot, samples, *, max_leverage=None):
    bars = snapshot.candles_15m or ()
    if not bars or not snapshot.price:
        return None
    end = bars[-1].ts_ms + 900_000
    if not 0 <= snapshot.as_of_ms - end < 900_000:
        return None
    points = sampled_oi(samples, end, 900_000, 2)
    if len(points) != 2 or not snapshot.candles_1m:
        return None
    (_, before), (_, after) = points
    return CexEstimateInput(
        (after - before) * bars[-1].close, bars[-1].close, snapshot.as_of_ms, end,
        tuple(snapshot.candles_1m), 60_000, max_leverage=max_leverage,
    )


@dataclass(frozen=True, slots=True)
class LiqBin:
    price: float
    side: str
    notional_usd: float
    layers: tuple[str, ...]
    source_count: int
    hyperliquid_usd: float = 0.0
    cex_est_usd: float = 0.0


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
    excluded_out_of_range: int = 0
    note: Optional[str] = None
    reason: Optional[str] = None
    oldest_age_ms: Optional[int] = None
    newest_age_ms: Optional[int] = None
    wallet_coverage: Optional[dict] = None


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
        atr_1h: Optional[float] = None,
        symbol: Optional[str] = None,
        hl_wallet_coverage: Optional[dict] = None,
    ) -> LiquidationMap:
        if reference_price is not None and (not math.isfinite(reference_price) or reference_price <= 0):
            raise ValueError("reference_price должен быть конечным и положительным или None")
        if atr_1h is not None and (not math.isfinite(atr_1h) or atr_1h < 0):
            raise ValueError("atr_1h должен быть конечным и неотрицательным или None")
        window_radius = (min(6.0 * atr_1h, 0.15 * reference_price)
                         if atr_1h is not None and reference_price is not None else None)
        fact = self._fact_layer(as_of_ms, reference_price, hyperliquid_positions, symbol)
        if fact is not None:
            fact = replace(fact, wallet_coverage=hl_wallet_coverage)
        estimate = self._cex_layer(cex, as_of_ms, reference_price)
        fact = self._clip_layer(fact, reference_price, window_radius)
        estimate = self._clip_layer(estimate, reference_price, window_radius)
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


    @staticmethod
    def _clip_layer(
        layer: Optional[LiquidationLayer], reference_price: Optional[float], radius: Optional[float],
    ) -> Optional[LiquidationLayer]:
        if layer is None:
            return None
        if reference_price is None or radius is None:
            note = layer.note
            reason = "Нет цены или ATR_1h для ограничения окна ±6 ATR (не шире 15%)"
            return replace(layer, bins=(), excluded_out_of_range=layer.excluded_out_of_range + len(layer.bins),
                           note=f"{note}; {reason}" if note else reason)
        kept = tuple(row for row in layer.bins if abs(row.price - reference_price) <= radius)
        excluded = len(layer.bins) - len(kept)
        note = layer.note
        if excluded:
            reason = f"За окном ±{radius:g} цены отброшено корзин: {excluded}"
            note = f"{note}; {reason}" if note else reason
        return replace(layer, bins=kept, excluded_out_of_range=layer.excluded_out_of_range + excluded,
                       note=note)

    def _fact_layer(
        self,
        as_of_ms: int,
        reference_price: Optional[float],
        positions: Optional[Sequence[HyperliquidPosition]],
        symbol: Optional[str],
    ) -> Optional[LiquidationLayer]:
        if positions is None:
            return None
        target_coin = _hyperliquid_coin(symbol) if symbol is not None else None
        bins = []
        excluded = 0
        burned = 0
        ages = []
        for position in positions:
            if target_coin is not None and (position.coin or "").upper() != target_coin:
                continue
            if (
                position.confirmed_at is None
                or position.confirmed_at > as_of_ms
                or not 0 <= as_of_ms - position.source_as_of_ms <= HL_MAX_POSITION_AGE_MS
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
            ages.append(as_of_ms - position.source_as_of_ms)
            liq_price = position.liquidation_price
            if reference_price is not None and (
                (position.side == "long" and reference_price <= liq_price)
                or (position.side == "short" and reference_price >= liq_price)
            ):
                burned += 1
                continue
            bins.append(LiqBin(liq_price, position.side, position.notional_usd,
                               ("hyperliquid_fact",), 1))
        return LiquidationLayer("Hyperliquid Fact", tuple(bins), True, excluded, burned,
                                oldest_age_ms=max(ages, default=None), newest_age_ms=min(ages, default=None))

    def _cex_layer(self, source: Optional[CexEstimateInput], as_of_ms: int, reference_price: Optional[float] = None) -> Optional[LiquidationLayer]:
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
        leverage_grid = tuple((leverage, weight) for leverage, weight in source.leverage_grid
                              if source.max_leverage is None or leverage <= source.max_leverage)
        total_weight = sum(weight for _, weight in leverage_grid)
        if total_weight <= 0:
            return LiquidationLayer("CEX Est", (), False, note="Нет допустимого плеча для расчётной сетки",
                                    reason="no_supported_leverage")
        if any(leverage <= 1 or weight < 0 for leverage, weight in source.leverage_grid):
            raise ValueError("Некорректная сетка плеч")
        if source.oi_delta_usd <= 0:
            return LiquidationLayer(
                "CEX Est", (), True, note="Нет положительной дельты OI: новые корзины не оцениваются"
            )
        bins = []
        burned = 0
        for leverage, weight in leverage_grid:
            if weight == 0:
                continue
            allocated = source.oi_delta_usd * weight / total_weight / 2
            mmr = source.maintenance_margin_pct
            long_price = source.reference_price * (1 - 1 / leverage) / max(1e-6, 1 - mmr)
            short_price = source.reference_price * (1 + 1 / leverage) / (1 + mmr)
            for side, liq_price in (("long", long_price), ("short", short_price)):
                crossed = reference_price is not None and (
                    reference_price <= liq_price if side == "long" else reference_price >= liq_price
                )
                if crossed or self._basket_burned(source, side, liq_price):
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
            fact = sum(row.notional_usd for row in rows if "hyperliquid_fact" in row.layers)
            cex = sum(row.notional_usd for row in rows if "cex_est" in row.layers)
            result.append(LiqBin(price, side, notional, layers,
                                 sum(row.source_count for row in rows), fact, cex))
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
        eligible = [row for row in bins if
                    (row.price - reference_price) * (1 if row.side == "short" else -1) > 0]
        totals = {side: sum(row.notional_usd for row in eligible if row.side == side) for side in sides}
        side = max(sides, key=lambda item: totals[item])
        total = totals[side]
        if total <= 0:
            return None
        ordered = sorted(
            (row for row in eligible if row.side == side),
            key=lambda row: abs(row.price - reference_price),
        )
        accumulated = 0.0
        for row in ordered:
            accumulated += row.notional_usd
            if accumulated >= total * self.cascade_fraction:
                return row.price
        return None


def stop_liquidation_magnet(direction, stop, atr, bins, *, min_cex_usd=10_000):
    """Select the nearest factual cluster, then a material estimated cluster."""
    if direction not in {"LONG", "SHORT"} or not stop or not atr or stop <= 0 or atr <= 0:
        return None
    long = direction == "LONG"
    side = "long" if long else "short"
    lower = stop - (.5 if long else .15) * atr
    upper = stop + (.15 if long else .5) * atr
    candidates = []
    for row in bins:
        if not isinstance(row, dict):
            row = {"price": row.price, "side": row.side,
                   "hyperliquid_usd": row.hyperliquid_usd, "cex_est_usd": row.cex_est_usd}
        price = row["price"]
        if row["side"] != side or not lower <= price <= upper:
            continue
        fact = row.get("hyperliquid_usd", 0)
        estimate = row.get("cex_est_usd", 0)
        if fact > 0 or estimate >= min_cex_usd:
            candidates.append((not fact, abs(price - stop), price, "hyperliquid" if fact else "cex_est"))
    if not candidates:
        return None
    _, _, price, source = min(candidates)
    return {"tag": "SL_BEFORE_LIQ_MAGNET", "price": price, "source": source}


def _hyperliquid_coin(symbol: Optional[str]) -> Optional[str]:
    if not symbol:
        return None
    base = symbol.upper().split(":", 1)[0].split("/", 1)[0]
    return base[:-4] if base.endswith("USDT") else base
