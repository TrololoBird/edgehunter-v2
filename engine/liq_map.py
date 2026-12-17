"""Hybrid liquidation map keeping verified Hyperliquid facts separate from CEX estimates."""

from bisect import bisect_right
import math
from copy import replace
from dataclasses import dataclass
from typing import Mapping, Optional, Sequence

from core.instruments import split_contract_base
from core.math_utils import round_to_tick
from core.types import Candle
from strategies.market_context import sampled_oi

CEX_EST_LAYER_NAME = "CEX Est"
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
    candles_15m: Optional[tuple[Candle, ...]] = None
    oi_samples: Optional[tuple[tuple[int, float], ...]] = None
    candles_1m: Optional[tuple[Candle, ...]] = None
    long_short_ratios: Optional[Mapping[int, float]] = None


def last_binance_oi_delta_usd(source: CexEstimateInput | None) -> float | None:
    if source is None or not source.candles_15m or not source.oi_samples:
        return None
    bar = source.candles_15m[-1]
    end = bar.ts_ms + 900_000
    if not 0 <= source.as_of_ms - end < 900_000:
        return None
    points = sampled_oi(source.oi_samples, end, 900_000, 2)
    if len(points) != 2:
        return None
    (_, before), (_, after) = points
    return (after - before) * bar.close


def _causal_oi_at(
    sample_ts: Sequence[int], sample_vals: Sequence[float], target_ms: int,
    *, tolerance_ms: int = 240_000,
) -> float | None:
    idx = bisect_right(sample_ts, target_ms) - 1
    if idx < 0 or target_ms - sample_ts[idx] > tolerance_ms:
        return None
    val = sample_vals[idx]
    return val if math.isfinite(val) and val > 0 else None


def cex_input_from_binance_quantity(
    snapshot, samples, *, max_leverage=None,
    maintenance_margin_pct: float = 0.005,
    long_short_ratios: Optional[Mapping[int, float]] = None,
):
    bars_15m = tuple(
        bar for bar in (snapshot.candles_15m or ())
        if bar.ts_ms + 900_000 <= snapshot.as_of_ms
    )[-96:]
    if not bars_15m or not snapshot.price or not math.isfinite(snapshot.price) or snapshot.price <= 0:
        return None
    ordered_samples = tuple(sorted((int(ts), float(qty)) for ts, qty in samples if ts <= snapshot.as_of_ms))
    if len(ordered_samples) < 2:
        return None
    end = bars_15m[-1].ts_ms + 900_000
    candles_1m = tuple(snapshot.candles_1m or ())
    mmr = float(maintenance_margin_pct) if (maintenance_margin_pct and 0.0 < maintenance_margin_pct < 0.5) else 0.005
    return CexEstimateInput(
        None, snapshot.price, snapshot.as_of_ms, end,
        candles_1m, 60_000,
        maintenance_margin_pct=mmr,
        max_leverage=max_leverage,
        candles_15m=bars_15m, oi_samples=ordered_samples, candles_1m=candles_1m,
        long_short_ratios=dict(long_short_ratios) if long_short_ratios else None,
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
    binance_wick_crossed: bool = False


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


@dataclass(slots=True)
class _CexBasket:
    created_ts_ms: int
    side: str
    price: float
    notional: float


def _price_crossed(side: str, liq_price: float, value: Optional[float]) -> bool:
    return value is not None and (value <= liq_price if side == "long" else value >= liq_price)


def _clip_radius(reference_price: Optional[float], atr_1h: Optional[float]) -> Optional[float]:
    if reference_price is not None and (not math.isfinite(reference_price) or reference_price <= 0):
        raise ValueError("reference_price должен быть конечным и положительным или None")
    if atr_1h is not None and not math.isfinite(atr_1h):
        raise ValueError("atr_1h должен быть конечным или None")
    if reference_price is None:
        return None
    radius = 0.15 * reference_price
    return min(6.0 * atr_1h, radius) if atr_1h is not None and atr_1h > 0 else radius


def _round_magnet(magnet: Optional[LiquidationMagnet], tick_size: float) -> Optional[LiquidationMagnet]:
    if magnet is None:
        return None
    return replace(magnet, price=round_to_tick(magnet.price, tick_size))


def _confirmed_fact(position: HyperliquidPosition, as_of_ms: int) -> bool:
    confirmed = position.confirmed_at
    if confirmed is None or confirmed > as_of_ms or confirmed < position.source_as_of_ms:
        return False
    return (
        0 <= as_of_ms - position.source_as_of_ms <= HL_MAX_POSITION_AGE_MS
        and position.liquidation_price is not None
        and position.notional_usd is not None
        and math.isfinite(position.liquidation_price)
        and math.isfinite(position.notional_usd)
        and position.liquidation_price > 0
        and position.notional_usd > 0
        and position.side in {"long", "short"}
    )


def _fact_bin(position, liq_price, reference_price, closed_minutes):
    crossed_now = _price_crossed(position.side, liq_price, reference_price)
    crossed_closed = any(
        bar.ts_ms >= position.source_as_of_ms
        and _price_crossed(position.side, liq_price, bar.low if position.side == "long" else bar.high)
        for bar in closed_minutes
    )
    return LiqBin(liq_price, position.side, position.notional_usd,
                  ("hyperliquid_fact",), 1, hyperliquid_usd=position.notional_usd,
                  binance_wick_crossed=crossed_now or crossed_closed)


def _legacy_estimate_input_ok(source: CexEstimateInput) -> bool:
    return not (
        source.oi_delta_usd is None
        or source.reference_price is None
        or source.oi_delta_started_at_ms is None
        or source.price_history is None
        or not source.price_history
        or source.oi_delta_started_at_ms > source.as_of_ms
        or source.reference_price <= 0
        or source.price_bar_ms <= 0
        or not math.isfinite(source.oi_delta_usd)
        or not math.isfinite(source.reference_price)
    )


def _estimate_prices(price, leverage, mmr):
    return (
        ("long", price * (1.0 - 1.0 / leverage) / max(1e-6, 1.0 - mmr)),
        ("short", price * (1.0 + 1.0 / leverage) / (1.0 + mmr)),
    )


def _sweep_baskets(baskets, bar):
    kept = []
    burned = 0
    burned_usd = 0.0
    for basket in baskets:
        extreme = bar.low if basket.side == "long" else bar.high
        if _price_crossed(basket.side, basket.price, extreme):
            burned += 1
            burned_usd += basket.notional
        else:
            kept.append(basket)
    return kept, burned, burned_usd


def _add_delta_baskets(baskets, source, bar, bar_close_ms, delta_qty, leverage_grid, total_weight):
    delta_usd = delta_qty * bar.close
    ratio = _cumulative_long_share(source.long_short_ratios, bar, bar_close_ms)
    long_share = max(0.25, min(0.75, ratio))
    shares = {"long": long_share, "short": 1.0 - long_share}
    for leverage, weight in leverage_grid:
        if weight == 0:
            continue
        gross = delta_usd * weight / total_weight
        for side, price in _estimate_prices(bar.close, leverage, source.maintenance_margin_pct):
            share = shares[side]
            if share > 0 and gross * share > 0:
                baskets.append(_CexBasket(bar_close_ms, side, price, gross * share))


def _scale_baskets(baskets, *, close, delta_qty, burned_usd, q_start):
    burned_qty = burned_usd / close
    remaining_reduction = max(0.0, abs(delta_qty) - burned_qty)
    scale = max(0.0, 1.0 - remaining_reduction / q_start)
    if scale <= 0.0:
        baskets.clear()
    else:
        for basket in baskets:
            basket.notional *= scale


def _final_estimate_bins(baskets, source, last_15m_close, as_of_ms, reference_price):
    trail_1m = [
        c for c in (source.candles_1m or ())
        if c.ts_ms >= last_15m_close and c.ts_ms + 60_000 <= as_of_ms
    ]
    extremes = {
        "long": min((c.low for c in trail_1m if math.isfinite(c.low)), default=None),
        "short": max((c.high for c in trail_1m if math.isfinite(c.high)), default=None),
    }
    final_ref = reference_price if reference_price is not None else source.reference_price
    bins = []
    burned = 0
    for basket in baskets:
        side, price = basket.side, basket.price
        if _price_crossed(side, price, extremes[side]) or _price_crossed(side, price, final_ref):
            burned += 1
            continue
        decay = 0.5 ** (max(0, as_of_ms - basket.created_ts_ms) / 86_400_000)
        decayed = basket.notional * decay
        if decayed > 0 and math.isfinite(decayed):
            bins.append(LiqBin(price, side, decayed, ("cex_est",), 1, cex_est_usd=decayed))
    return tuple(bins), burned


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
        window_radius = _clip_radius(reference_price, atr_1h)
        fact = self._fact_layer(
            as_of_ms, reference_price, hyperliquid_positions, symbol,
            cex.candles_1m if cex is not None else None,
        )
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
            top = _round_magnet(top, tick_size)
            bottom = _round_magnet(bottom, tick_size)
            cascade = round_to_tick(cascade, tick_size) if cascade is not None else None
        return LiquidationMap(as_of_ms, reference_price, fact, estimate, bins, top, bottom, cascade)


    @staticmethod
    def _clip_layer(
        layer: Optional[LiquidationLayer], reference_price: Optional[float], radius: Optional[float],
    ) -> Optional[LiquidationLayer]:
        if layer is None:
            return None
        if reference_price is None:
            note = layer.note
            reason = "Нет цены для ограничения окна ликвидаций"
            return replace(layer, bins=(), excluded_out_of_range=layer.excluded_out_of_range + len(layer.bins),
                           note=f"{note}; {reason}" if note else reason)
        if radius is None or radius <= 0:
            radius = 0.15 * reference_price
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
        candles_1m: Optional[Sequence[Candle]],
    ) -> Optional[LiquidationLayer]:
        if positions is None:
            return None
        target_coin, target_multiplier = _hyperliquid_coin(symbol)
        # Cross-venue wick telemetry starts at the position observation.
        closed_minutes = tuple(
            bar for bar in (candles_1m or ())
            if as_of_ms - HL_MAX_POSITION_AGE_MS <= bar.ts_ms <= as_of_ms - 60_000
        )
        bins = []
        excluded = 0
        ages = []
        for position in positions:
            coin, multiplier = _hyperliquid_coin(position.coin)
            if target_coin is not None and coin != target_coin:
                continue
            if not _confirmed_fact(position, as_of_ms):
                excluded += 1
                continue
            ages.append(as_of_ms - position.source_as_of_ms)
            # Convert prices into the Binance contract's units before checking the sweep.
            liq_price = position.liquidation_price
            if liq_price is None:
                continue
            if target_coin is not None:
                liq_price *= target_multiplier / multiplier
            bins.append(_fact_bin(position, liq_price, reference_price, closed_minutes))
        return LiquidationLayer("Hyperliquid Fact", tuple(bins), True, excluded,
                                oldest_age_ms=max(ages, default=None), newest_age_ms=min(ages, default=None))

    def _cex_layer(self, source: Optional[CexEstimateInput], as_of_ms: int, reference_price: Optional[float] = None) -> Optional[LiquidationLayer]:
        if source is None or source.as_of_ms != as_of_ms:
            return None
        if any(leverage <= 1 or weight < 0 for leverage, weight in source.leverage_grid):
            raise ValueError("Некорректная сетка плеч")
        mmr = source.maintenance_margin_pct
        # At high MMR the liquidation level can cross the entry price.
        leverage_grid = tuple(
            (leverage, weight) for leverage, weight in source.leverage_grid
            if mmr < 0.85 / leverage and (source.max_leverage is None or leverage <= source.max_leverage)
        )
        total_weight = sum(weight for _, weight in leverage_grid)
        if total_weight <= 0:
            return LiquidationLayer(CEX_EST_LAYER_NAME, (), False, note="Нет допустимого плеча для расчётной сетки",
                                    reason="no_supported_leverage")

        if source.candles_15m is not None:
            return self._cex_cumulative_24h_layer(
                source, as_of_ms, reference_price, leverage_grid, total_weight,
            )

        if not _legacy_estimate_input_ok(source):
            return None
        return self._legacy_cex_layer(source, reference_price, leverage_grid, total_weight)

    def _legacy_cex_layer(self, source, reference_price, leverage_grid, total_weight):
        if source.oi_delta_usd <= 0:
            return LiquidationLayer(
                CEX_EST_LAYER_NAME, (), True, note="Нет активных расчётных корзин CEX (24ч)"
            )
        bins = []
        burned = 0
        for leverage, weight in leverage_grid:
            if weight == 0:
                continue
            allocated = source.oi_delta_usd * weight / total_weight / 2
            for side, liq_price in _estimate_prices(source.reference_price, leverage, source.maintenance_margin_pct):
                if _price_crossed(side, liq_price, reference_price) or self._basket_burned(source, side, liq_price):
                    burned += 1
                    continue
                bins.append(LiqBin(liq_price, side, allocated, ("cex_est",), 1, cex_est_usd=allocated))
        return LiquidationLayer(CEX_EST_LAYER_NAME, tuple(bins), True, burned_baskets=burned,
                                note="Оценка распределена симметрично по сторонам; это не фактические позиции")

    def _cex_cumulative_24h_layer(
        self,
        source: CexEstimateInput,
        as_of_ms: int,
        reference_price: Optional[float],
        leverage_grid: tuple[tuple[float, float], ...],
        total_weight: float,
    ) -> Optional[LiquidationLayer]:
        bars_15m = tuple(
            bar for bar in (source.candles_15m or ())
            if bar.ts_ms + 900_000 <= as_of_ms
        )[-96:]
        samples = source.oi_samples or ()
        if not bars_15m or len(samples) < 2:
            return None
        sample_ts = [item[0] for item in samples]
        sample_vals = [item[1] for item in samples]
        baskets: list[_CexBasket] = []
        burned = 0

        for bar in bars_15m:
            # Sweep this candle before adding new flow.
            baskets, swept, burned_usd = _sweep_baskets(baskets, bar)
            burned += swept
            bar_close_ms = bar.ts_ms + 900_000
            q_start = _causal_oi_at(sample_ts, sample_vals, bar.ts_ms)
            q_end = _causal_oi_at(sample_ts, sample_vals, bar_close_ms)
            if q_start is None or q_end is None or not math.isfinite(bar.close) or bar.close <= 0:
                continue
            delta_qty = q_end - q_start
            if delta_qty > 0:
                _add_delta_baskets(baskets, source, bar, bar_close_ms, delta_qty, leverage_grid, total_weight)
            elif delta_qty < 0 and baskets:
                # Remove swept exposure from the OI reduction before scaling surviving baskets.
                _scale_baskets(baskets, close=bar.close, delta_qty=delta_qty, burned_usd=burned_usd, q_start=q_start)

        last_15m_close = bars_15m[-1].ts_ms + 900_000
        bins, swept = _final_estimate_bins(baskets, source, last_15m_close, as_of_ms, reference_price)
        burned += swept
        if not bins:
            return LiquidationLayer(
                CEX_EST_LAYER_NAME, (), True, burned_baskets=burned,
                note="Нет активных расчётных корзин CEX (24ч)",
            )
        return LiquidationLayer(
            CEX_EST_LAYER_NAME, tuple(bins), True, burned_baskets=burned,
            note="Накопительная 24ч оценка Binance с направленным перекосом, sweep и decay; это не фактические позиции",
        )

    @staticmethod
    def _basket_burned(source: CexEstimateInput, side: str, liq_price: float) -> bool:
        if source.price_history is None or source.oi_delta_started_at_ms is None:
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
        for (side, _), rows in grouped.items():
            notional = sum(row.notional_usd for row in rows)
            price = sum(row.price * row.notional_usd for row in rows) / notional
            layers = tuple(sorted({layer for row in rows for layer in row.layers}))
            fact = sum(row.hyperliquid_usd for row in rows)
            cex = sum(row.cex_est_usd for row in rows)
            # Legacy single-layer rows can lack a breakdown.
            for row in rows:
                if row.hyperliquid_usd == row.cex_est_usd == 0:
                    if row.layers == ("hyperliquid_fact",):
                        fact += row.notional_usd
                    elif row.layers == ("cex_est",):
                        cex += row.notional_usd
            result.append(LiqBin(price, side, notional, layers,
                                 sum(row.source_count for row in rows), fact, cex,
                                 any(row.binance_wick_crossed for row in rows)))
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


def _stop_magnet_candidate(row, side, stop, lower, upper, min_cex_usd, min_hl_usd):
    if not isinstance(row, dict):
        row = {"price": row.price, "side": row.side,
               "hyperliquid_usd": row.hyperliquid_usd, "cex_est_usd": row.cex_est_usd}
    price = row["price"]
    if row["side"] != side or not lower - 1e-9 <= price <= upper + 1e-9:
        return None
    fact = row.get("hyperliquid_usd", 0)
    estimate = row.get("cex_est_usd", 0)
    material_fact = fact >= min_hl_usd
    if material_fact or estimate >= min_cex_usd:
        return not material_fact, abs(price - stop), price, "hyperliquid" if material_fact else "cex_est"
    return None


def stop_liquidation_magnet(direction, stop, atr, bins, *, min_cex_usd=10_000, min_hl_usd: float = 5_000.0):
    """Select the nearest factual cluster, then a material estimated cluster."""
    if direction not in {"LONG", "SHORT"} or not stop or not atr or stop <= 0 or atr <= 0:
        return None
    long = direction == "LONG"
    side = "long" if long else "short"
    # Only the risk side of the stop qualifies, with a float rounding tolerance.
    lower = stop - 0.5 * atr if long else stop
    upper = stop if long else stop + 0.5 * atr
    candidates = (
        candidate for row in bins
        if (candidate := _stop_magnet_candidate(row, side, stop, lower, upper, min_cex_usd, min_hl_usd)) is not None
    )
    best = min(candidates, default=None)
    if best is None:
        return None
    _, _, price, source = best
    return {"tag": "SL_BEFORE_LIQ_MAGNET", "price": price, "source": source,
            "distance_atr": abs(stop - price) / atr}


def _cumulative_long_share(ratios, bar: Candle, bar_close_ms: int) -> float:
    lsr_map = ratios or {}
    ratio = lsr_map.get(bar.ts_ms)
    if ratio is None:
        ratio = lsr_map.get(bar_close_ms)
    if ratio is not None and math.isfinite(ratio) and 0.0 <= ratio <= 1.0:
        return ratio
    qv, tbq = bar.quote_volume, bar.taker_buy_quote
    if (qv is not None and math.isfinite(qv) and qv > 0
            and tbq is not None and math.isfinite(tbq) and 0 <= tbq <= qv):
        return tbq / qv
    if bar.close > bar.open:
        return 0.55
    if bar.close < bar.open:
        return 0.45
    return 0.50


def _hyperliquid_coin(symbol: Optional[str]) -> tuple[Optional[str], int]:
    if not symbol:
        return None, 1
    base = symbol.upper().split(":", 1)[0].split("/", 1)[0]
    base = base.removesuffix("USDT").removesuffix("-")
    if base.startswith("K"):
        asset, multiplier = split_contract_base(f"1000{base[1:]}")
        if multiplier == 1000:
            return asset, multiplier
    return split_contract_base(base)
