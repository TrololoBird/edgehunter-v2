"""Deterministic data sufficiency, market classification and OI screening."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from decimal import Decimal
from html import escape
from typing import Optional, Sequence

import polars as pl
from ccxt.base.errors import ExchangeError

from screener.indicators import FOUR_HOURS_MS, calculate_indicators
from screener.presets import DcaPreset, GridPreset, build_dca_preset, evaluate_grid_preset
from screener.public_feeds import (
    BinanceOpenInterestPoint,
    BinancePublicFeed,
    BingXPublicFeed,
)
from core.instruments import PerpetualSymbolPair, canonical_asset_key, intersect_perpetual_symbols

logger = logging.getLogger(__name__)

POST_DUMP_LOOKBACK_4H = 42


def _scaled_price(value: object, scale: Decimal) -> Optional[float]:
    if value is None:
        return None
    try:
        result = float(value) * float(scale)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None

@dataclass(frozen=True, slots=True)
class ScreenerConfig:
    min_volume_24h_usdt: Decimal = Decimal("30000000")
    max_spread_pct: Decimal = Decimal("0.05")
    max_leverage_cap: int = 5
    dca_base_order_usdt: Decimal = Decimal("10.0")
    history_hours: int = 72
    max_symbols_per_cycle: int = 100
    http_concurrency: int = 4
    oi_max_age_ms: int = 8 * 60 * 60 * 1000
    oi_baseline_tolerance_ms: int = 8 * 60 * 60 * 1000
    funding_max_age_ms: int = 8 * 60 * 60 * 1000
    high_wick_spike_pct: float = 6.0
    maker_fee_pct: float = 0.02
    range_pad_ratio: float = 0.03
    post_dump_min_bars: int = 6
    post_dump_natr_cool_ratio: float = 0.60


@dataclass(frozen=True, slots=True)
class MarketCandidate:
    asset_key: str
    binance_symbol: str
    volume_24h_usdt: Optional[Decimal]
    spread_pct: Optional[Decimal]


@dataclass(frozen=True, slots=True)
class OIChange:
    pct: Optional[float]
    status: str


@dataclass(frozen=True, slots=True)
class ScreenerMetrics:
    asset_key: str
    as_of_ms: int
    candle_count: int
    close: Optional[float]
    atr: Optional[float]
    natr: Optional[float]
    er: Optional[float]
    adx: Optional[float]
    range_low: Optional[float]
    range_high: Optional[float]
    range_pos_pct: Optional[float]
    max_wick_pct: Optional[float]
    volume_24h_usdt: Optional[Decimal]
    spread_pct: Optional[Decimal]
    bingx_funding_rate: Optional[float]
    bingx_funding_as_of_ms: Optional[int]
    oi_change_24h_pct: Optional[float]
    oi_status: str = "OK"
    bingx_tick_size: Optional[Decimal] = None
    bingx_min_notional_usdt: Optional[Decimal] = None
    bingx_max_leverage: Optional[Decimal] = None
    stale_fields: tuple[str, ...] = ()
    bingx_min_qty: Optional[Decimal] = None
    bingx_contract_size: Optional[Decimal] = None
    ema21: Optional[float] = None
    change_24h_pct: Optional[float] = None
    funding_hours: Optional[float] = None
    phase: Optional[str] = None
    funding_8h: Optional[float] = None
    dump_peak_natr_4h: Optional[float] = None
    dump_low_price: Optional[float] = None
    bars_since_dump_low: Optional[int] = None
    pump_dump_tags: tuple[str, ...] = ()


RANGE_POS_BOUNDS: dict[str, tuple[float, float]] = {
    "NEUTRAL": (25.0, 75.0),
    "LONG": (15.0, 45.0),
    "SHORT": (55.0, 85.0),
}


def _range_pos_in_bounds(direction: str, range_pos: float) -> bool:
    low, high = RANGE_POS_BOUNDS.get(direction, RANGE_POS_BOUNDS["NEUTRAL"])
    return low <= range_pos <= high


def _post_dump_stabilized(metrics: ScreenerMetrics, natr: float, config: ScreenerConfig) -> bool:
    if metrics.dump_peak_natr_4h is None and metrics.bars_since_dump_low is None:
        return True
    bars_ok = (metrics.bars_since_dump_low is not None
               and metrics.bars_since_dump_low >= config.post_dump_min_bars)
    natr_ok = (metrics.dump_peak_natr_4h is None
               or natr <= config.post_dump_natr_cool_ratio * metrics.dump_peak_natr_4h)
    return bars_ok and natr_ok


def detect_post_dump_state(
    bars_4h: Sequence[dict[str, object]],
    *,
    lookback_bars: int = POST_DUMP_LOOKBACK_4H,
    atr_period: int = 14,
) -> tuple[Optional[float], Optional[float], Optional[int]]:
    """Detect recent 4h selloffs and return (peak_natr_4h, dump_low, bars_since_low)."""
    ordered = sorted(bars_4h, key=lambda row: int(row["ts_ms"]))
    if len(ordered) < atr_period + 2:
        return None, None, None
    natrs: list[Optional[float]] = [None] * len(ordered)
    trs: list[float] = []
    prev_atr = 0.0
    for idx in range(1, len(ordered)):
        cur, prev = ordered[idx], ordered[idx - 1]
        tr = max(float(cur["high"]) - float(cur["low"]),
                 abs(float(cur["high"]) - float(prev["close"])),
                 abs(float(cur["low"]) - float(prev["close"])))
        trs.append(tr)
        if len(trs) == atr_period:
            prev_atr = sum(trs) / atr_period
        elif len(trs) > atr_period:
            prev_atr = prev_atr + (tr - prev_atr) / atr_period
        else:
            continue
        close = float(cur["close"])
        if close > 0:
            natrs[idx] = prev_atr / close * 100.0
    start = max(0, len(ordered) - lookback_bars)
    recent = ordered[start:]
    recent_natrs = natrs[start:]
    peak_high = float(recent[0]["high"])
    dump_start: Optional[int] = None
    for idx, bar in enumerate(recent):
        o, h, l, c = float(bar["open"]), float(bar["high"]), float(bar["low"]), float(bar["close"])
        peak_high = max(peak_high, h)
        drawdown = (peak_high - l) / peak_high if peak_high > 0 else 0.0
        bar_drop = (o - c) / o if o > 0 else 0.0
        if drawdown >= 0.15 or bar_drop >= 0.08:
            dump_start = idx if dump_start is None else min(dump_start, idx)
    if dump_start is None:
        return None, None, None
    dump_low = min(float(bar["low"]) for bar in recent[dump_start:])
    last_low_idx = max(idx for idx in range(dump_start, len(recent)) if float(recent[idx]["low"]) == dump_low)
    bars_since_low = (len(recent) - 1) - last_low_idx
    valid_natrs = [val for val in recent_natrs[dump_start:] if val is not None]
    peak_natr = max(valid_natrs) if valid_natrs else None
    return peak_natr, dump_low, bars_since_low


@dataclass(frozen=True, slots=True)
class ScreenerResult:
    asset_key: str
    as_of_ms: int
    classification: str
    warning_flags: tuple[str, ...]
    reject_reasons: tuple[str, ...]
    grid_preset: Optional[GridPreset]
    dca_preset: Optional[DcaPreset]
    direction: str = "NEUTRAL"
    grid_tier: Optional[str] = None
    size_mult: Optional[float] = None


def classify_direction(metrics: ScreenerMetrics) -> str:
    """Deterministic 4h regime direction: NEUTRAL, LONG, or SHORT."""
    adx, er, range_pos = metrics.adx, metrics.er, metrics.range_pos_pct
    if (adx is not None and er is not None and range_pos is not None
            and 25.0 <= range_pos <= 75.0
            and ((adx <= 25.0 and er < 0.25) or (adx <= 30.0 and er <= 0.18))):
        return "NEUTRAL"
    ema_trend = metrics.ema21
    if metrics.close is not None and ema_trend is not None:
        if metrics.close > ema_trend:
            return "LONG"
        if metrics.close < ema_trend:
            return "SHORT"
    return "NEUTRAL"


_KILL_SWITCH_REASONS = frozenset({
    "PUMP_DUMP_REGIME", "RE_IGNITION_WATCH", "POST_PUMP_BLEED", "FUNDING_1H_CAP",
    "GRID_ADX", "GRID_ER", "GRID_OI_CHANGE",
})
_GRID_READY = {"GRID_READY", "BOTH_READY"}


def _grid_value(row, name, default):
    value = row.get(name)
    if value is None and row.get(name + "_json"):
        try:
            value = json.loads(str(row[name + "_json"]))
        except (TypeError, ValueError):
            return default
    return default if value is None else value


def _grid_range_position(row):
    metrics = _grid_value(row, "metrics", {})
    return metrics.get("range_pos_pct") if isinstance(metrics, dict) else None


def _grid_price_bounds(row) -> tuple[float | None, float | None, float | None]:
    metrics = _grid_value(row, "metrics", {})
    if not isinstance(metrics, dict):
        return None, None, None
    return metrics.get("close"), metrics.get("range_low"), metrics.get("range_high")


_GRID_CLASS_LABELS = {
    "BOTH_READY": "Grid + DCA",
    "GRID_READY": "Grid",
    "DCA_READY": "DCA",
    "SKIP": "Остановлен",
    "DATA_INSUFFICIENT": "Недостаточно данных",
    "SCAN_MISSING": "Выпал из скана",
    "PUMP_DUMP_REGIME": "Режим памп/дамп",
}

_GRID_DIR_LABELS = {
    "LONG": "Лонг",
    "SHORT": "Шорт",
    "NEUTRAL": "Нейтральный",
}

_GRID_REASON_LABELS = {
    "SCAN_MISSING": "пара выпала из скана",
    "RANGE_POS_OUT_OF_BOUNDS": "цена вышла за границы рабочего диапазона",
    "GRID_NATR": "волатильность (NATR) вне коридора",
    "GRID_ER": "слишком направленный рынок (ER)",
    "GRID_ADX": "сильный тренд (ADX)",
    "GRID_FUNDING": "экстремальный фандинг",
    "GRID_OI": "резкое изменение OI",
    "GRID_WICK": "слишком длинные тени",
    "POST_DUMP_UNSTABILIZED": "рынок ещё не стабилизировался после пролива",
    "IGNITION": "резкий импульс (Ignition)",
    "EXPANSION": "фаза активного пампа",
    "SHAKEOUT": "вытряхивание",
    "CLIMAX": "кульминация роста",
    "DUMP": "активный слив",
    "POST_PUMP_BLEED": "сползание после пампа",
    "RE_IGNITION_WATCH": "риск повторного пампа",
}


def detect_grid_kill_switches(
    previous_rows: Sequence[Mapping[str, object]],
    current_rows: Sequence[Mapping[str, object]],
) -> list[dict[str, object]]:
    current = {row["symbol"]: row for row in current_rows}
    events = []
    for previous in previous_rows:
        symbol = previous.get("symbol")
        if not symbol or previous.get("classification") not in _GRID_READY:
            continue
        row = current.get(symbol, {})
        classification = row.get("classification") or "SCAN_MISSING"
        if classification in _GRID_READY:
            continue
        reasons = _grid_value(row, "reject_reasons", []) or [classification]
        direction = row.get("direction") or previous.get("direction") or "NEUTRAL"
        risk = classification in {"SKIP", "DCA_READY"} and (
            bool(_KILL_SWITCH_REASONS.intersection(reasons))
            or (previous.get("direction") is not None and direction != previous.get("direction"))
        )
        position = _grid_range_position(row)
        previous_position = _grid_range_position(previous) if position is None else None
        price, r_low, r_high = _grid_price_bounds(row)
        if price is None:
            price, r_low, r_high = _grid_price_bounds(previous)
        events.append({
            "symbol": symbol, "previous_classification": previous.get("classification"),
            "current_classification": classification, "reasons": reasons,
            "as_of_ms": row.get("as_of_ms"), "direction": direction,
            "price": price, "range_low": r_low, "range_high": r_high,
            "range_pos_pct": position if position is not None else previous_position,
            "range_pos_from_scan": previous_position is not None,
            "level": "KILL_SWITCH" if risk else "GRID_WARN",
        })
    return events


def format_grid_kill_switch_alert(event: Mapping[str, object]) -> str:
    symbol = escape(str(event.get("symbol") or ""))
    prev_raw = str(event.get("previous_classification") or "GRID_READY")
    curr_raw = str(event.get("current_classification") or "SKIP")
    prev = escape(_GRID_CLASS_LABELS.get(prev_raw, prev_raw))
    curr = escape(_GRID_CLASS_LABELS.get(curr_raw, curr_raw))
    reasons = ", ".join(escape(_GRID_REASON_LABELS.get(str(r), str(r)))
                        for r in (event.get("reasons") or ()))
    critical = event.get("level") == "KILL_SWITCH"
    title = "🛑 Стоп-сигнал Grid" if critical else "⚠️ Предупреждение Grid"
    dir_raw = str(event.get("direction") or "NEUTRAL")
    dir_label = _GRID_DIR_LABELS.get(dir_raw, dir_raw)
    lo, hi = RANGE_POS_BOUNDS.get(dir_raw, RANGE_POS_BOUNDS["NEUTRAL"])
    position = event.get("range_pos_pct")
    display = f"{position:.1f}%" if isinstance(position, (int, float)) else "нет свежих данных"
    source = " (посл. скан)" if event.get("range_pos_from_scan") else ""
    price = event.get("price")
    r_low, r_high = event.get("range_low"), event.get("range_high")
    price_line = f"Цена: <code>{price:.6g}</code> · Направление: {dir_label}" if isinstance(price, (int, float)) else f"Направление: {dir_label}"
    if isinstance(r_low, (int, float)) and isinstance(r_high, (int, float)):
        price_line += f" · Диапазон {r_low:.6g}–{r_high:.6g}"
    return (
        f"{title} · <b>{symbol}</b>\n"
        f"Статус: {prev} → <b>{curr}</b>\n"
        f"{price_line}\n"
        f"Причина: {reasons or curr}\n"
        f"Позиция в диапазоне: {display}{source} (допустимо {lo:g}–{hi:g}%)"
    )


def prefilter_candidates(
    candidates: Sequence[MarketCandidate], config: ScreenerConfig = ScreenerConfig()
) -> tuple[MarketCandidate, ...]:
    """Keep only pairs meeting volume and spread thresholds before OI calls."""
    return tuple(
        item for item in candidates
        if item.volume_24h_usdt is not None and item.spread_pct is not None
        and item.volume_24h_usdt >= config.min_volume_24h_usdt
        and item.spread_pct <= config.max_spread_pct
    )


async def fetch_candidate_open_interest(
    feed: BinancePublicFeed,
    candidates: Sequence[MarketCandidate],
    *,
    config: ScreenerConfig = ScreenerConfig(),
    concurrency: int = 4,
    on_error: Optional[object] = None,
) -> dict[str, list[BinanceOpenInterestPoint]]:
    """Fetch OI only for candidates that pass volume and spread prefilters."""
    eligible = prefilter_candidates(candidates, config)
    semaphore = asyncio.Semaphore(max(1, concurrency))

    async def fetch(item: MarketCandidate) -> tuple[str, list[BinanceOpenInterestPoint]]:
        async with semaphore:
            points = await feed.open_interest_history_4h(item.binance_symbol, limit=7)
        return item.asset_key, points

    responses = await asyncio.gather(*(fetch(item) for item in eligible), return_exceptions=True)
    result: dict[str, list[BinanceOpenInterestPoint]] = {}
    for candidate, response in zip(eligible, responses):
        if isinstance(response, BaseException):
            logger.warning("Binance OI unavailable for %s (%s)",
                           candidate.binance_symbol, type(response).__name__)
            if callable(on_error) and not isinstance(response, ExchangeError):
                on_error("oi_history", response)
            continue
        asset_key, points = response
        result[asset_key] = points
    return result


def calculate_oi_change_24h(
    points: Sequence[BinanceOpenInterestPoint],
    *,
    as_of_ms: int,
    max_age_ms: int = 8 * 60 * 60 * 1000,
    baseline_tolerance_ms: int = 8 * 60 * 60 * 1000,
) -> OIChange:
    """Compare causal OI quantities near now and 24 hours earlier."""
    usable = sorted(
        (point for point in points
         if point.timestamp_ms is not None and point.timestamp_ms <= as_of_ms
         and point.open_interest_quantity is not None
         and point.open_interest_quantity.is_finite()
         and point.open_interest_quantity > 0),
        key=lambda point: point.timestamp_ms or 0,
    )
    if not usable:
        return OIChange(None, "MISSING")
    latest = usable[-1]
    if as_of_ms - latest.timestamp_ms > max_age_ms:
        return OIChange(None, "STALE")
    target = as_of_ms - 24 * 60 * 60 * 1000
    baselines = [point for point in usable if point.timestamp_ms <= target]
    if not baselines:
        return OIChange(None, "MISSING")
    baseline = baselines[-1]
    if target - baseline.timestamp_ms > baseline_tolerance_ms:
        return OIChange(None, "STALE")
    assert latest.open_interest_quantity is not None
    assert baseline.open_interest_quantity is not None
    if baseline.open_interest_quantity <= 0:
        return OIChange(None, "MISSING")
    pct = float(
        (latest.open_interest_quantity / baseline.open_interest_quantity - Decimal(1))
        * Decimal(100)
    )
    return OIChange(pct if math.isfinite(pct) else None, "OK" if math.isfinite(pct) else "MISSING")


def classify_metrics(
    metrics: ScreenerMetrics,
    config: ScreenerConfig = ScreenerConfig(),
) -> ScreenerResult:
    """Apply fixed thresholds; no model fitting or inferred missing values."""
    warnings: list[str] = []
    if metrics.max_wick_pct is not None and metrics.max_wick_pct > config.high_wick_spike_pct:
        warnings.append("HIGH_WICK_SPIKE")
    if metrics.range_pos_pct is not None and not 20.0 <= metrics.range_pos_pct <= 80.0:
        warnings.append("NEAR_RANGE_EDGE")

    regime = None
    if metrics.funding_hours == 1:
        regime = "FUNDING_1H_CAP"
    elif (metrics.phase in {"IGNITION", "EXPANSION", "SHAKEOUT", "CLIMAX", "DUMP", "POST_PUMP_BLEED"}
          or "RE_IGNITION_WATCH" in metrics.pump_dump_tags
          or abs(metrics.change_24h_pct or 0) >= 25 or abs(metrics.funding_8h or 0) >= 0.0008):
        regime = "RE_IGNITION_WATCH" if "RE_IGNITION_WATCH" in metrics.pump_dump_tags else (
            "POST_PUMP_BLEED" if metrics.phase == "POST_PUMP_BLEED" else "PUMP_DUMP_REGIME"
        )
    if regime:
        return ScreenerResult(metrics.asset_key, metrics.as_of_ms, "SKIP", tuple(warnings), (regime,), None, None)

    if metrics.volume_24h_usdt is None or metrics.spread_pct is None:
        return ScreenerResult(
            metrics.asset_key, metrics.as_of_ms, "DATA_INSUFFICIENT", tuple(warnings),
            tuple(f"MISSING:{field}" for field in ("volume_24h_usdt", "spread_pct")
                  if getattr(metrics, field) is None), None, None,
        )
    if metrics.volume_24h_usdt < config.min_volume_24h_usdt:
        return ScreenerResult(metrics.asset_key, metrics.as_of_ms, "SKIP", tuple(warnings),
                              ("LOW_VOLUME_24H",), None, None)
    if metrics.spread_pct > config.max_spread_pct:
        return ScreenerResult(metrics.asset_key, metrics.as_of_ms, "SKIP", tuple(warnings),
                              ("WIDE_SPREAD",), None, None)

    missing = [
        name for name in (
            "close", "atr", "natr", "er", "adx", "range_low", "range_high",
            "range_pos_pct", "max_wick_pct", "volume_24h_usdt", "spread_pct",
            "bingx_funding_rate", "oi_change_24h_pct", "bingx_tick_size",
            "bingx_funding_as_of_ms",
        ) if getattr(metrics, name) is None
    ]
    for name in ("bingx_tick_size", "bingx_min_notional_usdt", "bingx_contract_size"):
        value = getattr(metrics, name)
        if value is None:
            if name not in missing:
                missing.append(name)
        elif not value.is_finite() or value <= 0:
            missing.append(f"INVALID:{name}")
    leverage = metrics.bingx_max_leverage
    if leverage is not None and (not leverage.is_finite() or leverage < 1):
        missing.append("INVALID:bingx_max_leverage")
    stale = list(metrics.stale_fields)
    if (metrics.bingx_funding_as_of_ms is not None
            and (metrics.bingx_funding_as_of_ms > metrics.as_of_ms
                 or metrics.as_of_ms - metrics.bingx_funding_as_of_ms > config.funding_max_age_ms)):
        stale.append("BINGX_FUNDING")
    if metrics.oi_status != "OK":
        stale.append(f"OI_{metrics.oi_status}")
    if metrics.candle_count < POST_DUMP_LOOKBACK_4H:
        missing.append(f"closed_4h_candles_lt_{POST_DUMP_LOOKBACK_4H}")
    if missing or stale:
        reasons = tuple([*(f"MISSING:{field}" for field in missing),
                         *(f"STALE:{field}" for field in stale)])
        return ScreenerResult(metrics.asset_key, metrics.as_of_ms, "DATA_INSUFFICIENT",
                              tuple(warnings), reasons, None, None)

    funding = metrics.bingx_funding_rate
    oi = metrics.oi_change_24h_pct
    assert funding is not None and oi is not None
    natr, er, adx, range_pos = metrics.natr, metrics.er, metrics.adx, metrics.range_pos_pct
    assert natr is not None and er is not None and adx is not None and range_pos is not None
    direction = classify_direction(metrics)
    if direction == "NEUTRAL" and (
        range_pos < 32.0 or range_pos > 68.0 or metrics.max_wick_pct >= 3.5
    ):
        warnings.append("NEUTRAL_BREAKOUT_RISK")
    range_pos_ok = _range_pos_in_bounds(direction, range_pos)
    post_dump_ok = _post_dump_stabilized(metrics, natr, config)
    bleed_or_reign = (
        "RE_IGNITION_WATCH" in metrics.pump_dump_tags
        or "POST_PUMP_BLEED" in metrics.pump_dump_tags
        or metrics.phase == "POST_PUMP_BLEED"
    )
    grid_ok = (
        2.0 <= natr <= 7.0 and er <= 0.30 and adx <= 25.0
        and abs(funding) <= 0.0003 and abs(oi) <= 15.0
        and range_pos_ok and post_dump_ok and not bleed_or_reign
    )
    dca_ok = (
        2.5 <= natr <= 9.0 and er <= 0.45 and adx <= 30.0
        and abs(funding) <= 0.0005 and abs(oi) <= 20.0
        and range_pos_ok
    )
    if grid_ok and dca_ok:
        classification = "BOTH_READY"
    elif grid_ok:
        classification = "GRID_READY"
    elif dca_ok:
        classification = "DCA_READY"
    else:
        classification = "SKIP"

    grid_preset: Optional[GridPreset] = None
    grid_preset_reasons: tuple[str, ...] = ()
    if classification in {"BOTH_READY", "GRID_READY"}:
        grid_preset, grid_preset_reasons = evaluate_grid_preset(
            close=metrics.close, atr=metrics.atr, natr=natr,
            range_low=metrics.range_low, range_high=metrics.range_high,
            tick_size=metrics.bingx_tick_size,
            min_notional_usdt=metrics.bingx_min_notional_usdt,
            bingx_max_leverage=metrics.bingx_max_leverage,
            max_leverage_cap=config.max_leverage_cap,
            min_qty=metrics.bingx_min_qty,
            contract_size=metrics.bingx_contract_size,
            direction=direction,
            spread_pct=float(metrics.spread_pct),
            maker_fee_pct=config.maker_fee_pct,
            range_pad_ratio=config.range_pad_ratio,
        )
        if grid_preset is None:
            classification = "DCA_READY" if dca_ok else "SKIP"
    dca_preset = build_dca_preset(
        natr=natr, min_notional_usdt=metrics.bingx_min_notional_usdt,
        bingx_max_leverage=metrics.bingx_max_leverage,
        dca_base_order_usdt=config.dca_base_order_usdt,
        max_leverage_cap=config.max_leverage_cap,
        direction=direction,
        close=metrics.close,
        tick_size=metrics.bingx_tick_size,
        min_qty=metrics.bingx_min_qty,
        contract_size=metrics.bingx_contract_size,
    ) if classification in {"BOTH_READY", "DCA_READY"} else None
    absent = tuple(name for name, required, value in (
        ("DCA_PRESET", classification in {"BOTH_READY", "DCA_READY"}, dca_preset),
    ) if required and value is None)
    if absent:
        return ScreenerResult(metrics.asset_key, metrics.as_of_ms, "DATA_INSUFFICIENT",
                              tuple(warnings), tuple(f"PRESET_UNAVAILABLE:{name}" for name in absent),
                              None, None, direction)

    reasons: tuple[str, ...] = ()
    if classification == "SKIP":
        reasons = tuple(dict.fromkeys([*_rejected_conditions(metrics, config), *grid_preset_reasons]))
    else:
        extra = [*grid_preset_reasons]
        if classification == "DCA_READY" and not grid_ok:
            extra.extend(r for r in _rejected_conditions(metrics, config) if r.startswith("GRID_") or r in _KILL_SWITCH_REASONS)
        if not post_dump_ok:
            extra.append("POST_DUMP_COOLING")
        if extra:
            reasons = tuple(dict.fromkeys(extra))
    grid_tier: Optional[str] = None
    size_mult: Optional[float] = None
    if grid_preset is not None:
        tier_a = 2.5 <= natr <= 5.5 and er <= 0.25 and adx <= 22.0
        grid_tier = "GRID_TIER_A" if tier_a else "GRID_TIER_B"
        size_mult = 1.0 if tier_a else 0.5
    if leverage is None and (grid_preset is not None or dca_preset is not None):
        warnings.append("BINGX_LEVERAGE_UNVERIFIED_PRESET_CAP")
    return ScreenerResult(metrics.asset_key, metrics.as_of_ms, classification, tuple(warnings),
                          reasons, grid_preset, dca_preset, direction, grid_tier, size_mult)


def _rejected_conditions(metrics: ScreenerMetrics, config: ScreenerConfig = ScreenerConfig()) -> list[str]:
    reasons: list[str] = []
    natr, er, adx, range_pos = metrics.natr, metrics.er, metrics.adx, metrics.range_pos_pct
    funding, oi = metrics.bingx_funding_rate, metrics.oi_change_24h_pct
    direction = classify_direction(metrics)
    if natr is not None and not 2.0 <= natr <= 7.0:
        reasons.append("GRID_NATR")
    if er is not None and er > 0.30:
        reasons.append("GRID_ER")
    if adx is not None and adx > 25.0:
        reasons.append("GRID_ADX")
    if funding is not None and abs(funding) > 0.0003:
        reasons.append("GRID_FUNDING")
    if oi is not None and abs(oi) > 15.0:
        reasons.append("GRID_OI_CHANGE")
    if range_pos is not None and not _range_pos_in_bounds(direction, range_pos):
        reasons.append("RANGE_POS_OUT_OF_BOUNDS")
    if natr is not None and not _post_dump_stabilized(metrics, natr, config):
        reasons.append("POST_DUMP_COOLING")
    if natr is not None and not 2.5 <= natr <= 9.0:
        reasons.append("DCA_NATR")
    if er is not None and er > 0.45:
        reasons.append("DCA_ER")
    if adx is not None and adx > 30.0:
        reasons.append("DCA_ADX")
    if funding is not None and abs(funding) > 0.0005:
        reasons.append("DCA_FUNDING")
    if oi is not None and abs(oi) > 20.0:
        reasons.append("DCA_OI_CHANGE")
    return reasons


class GridDcaScreener:
    """One serial, cancellable market scan using public venue data only."""

    def __init__(
        self,
        *,
        config: ScreenerConfig,
        interval_minutes: int,
        feed: object,
        repository: object,
        on_error: Optional[object] = None,
    ) -> None:
        if not 15 <= interval_minutes <= 30:
            raise ValueError("interval_minutes должен быть от 15 до 30")
        self.config = config
        self.interval_minutes = interval_minutes
        self.feed = feed
        self.repository = repository
        self.on_error = on_error
        self._stop = asyncio.Event()
        self._cycle_lock = asyncio.Lock()
        self.last_cycle_stats: dict[str, object] = {}
        self._cycle_http_errors = 0
        self._cycle_http_429 = 0
        self._binance = BinancePublicFeed(feed.transport)
        self._bingx = BingXPublicFeed(feed.transport)

    def stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        while not self._stop.is_set():
            await self._scheduled_cycle()
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.interval_minutes * 60)
            except TimeoutError:
                pass

    async def run_cycle(self) -> list[ScreenerResult]:
        async with self._cycle_lock:
            return await self._run_cycle_locked()

    async def _scheduled_cycle(self) -> None:
        started = time.perf_counter()
        try:
            await self.run_cycle()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception(
                "Grid/DCA cycle failed after %.1fs; HTTP errors=%d 429=%d: %s",
                time.perf_counter() - started,
                self._cycle_http_errors, self._cycle_http_429,
                exc,
            )
            self._log_error("cycle", exc)
            raise

    async def _run_cycle_locked(self) -> list[ScreenerResult]:
        cycle_started = time.perf_counter()
        self._cycle_http_errors = 0
        self._cycle_http_429 = 0
        as_of_ms = time.time_ns() // 1_000_000
        cycle_started_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(as_of_ms / 1000))
        logger.info("Grid/DCA cycle started at=%s", cycle_started_at)
        binance_contracts, tickers, books, bingx_contracts, funding_rates = await asyncio.gather(
            self._binance.active_perpetuals(), self._binance.tickers_24h(),
            self._binance.book_tickers(), self._bingx.contract_specs(),
            self._bingx.funding_rates(),
        )
        pairs = intersect_perpetual_symbols(
            (contract.symbol for contract in binance_contracts.values()),
            (contract.symbol for contract in bingx_contracts.values()),
        )
        binance_by_asset = {pair.asset_key: pair for pair in pairs}
        market_candidates = [
            MarketCandidate(
                pair.asset_key, pair.binance_symbol,
                tickers[pair.asset_key].quote_volume_usdt if pair.asset_key in tickers else None,
                books[pair.asset_key].spread_pct if pair.asset_key in books else None,
            ) for pair in pairs
        ]
        eligible = {item.asset_key: item for item in prefilter_candidates(market_candidates, self.config)}
        connected = []
        for symbol in getattr(self.feed, "symbols", ()):
            try:
                key = canonical_asset_key(symbol)
            except ValueError:
                continue
            if key in binance_by_asset and key not in connected:
                connected.append(key)
        extra = sorted(
            (item for item in eligible.values() if item.asset_key not in connected),
            key=lambda item: item.volume_24h_usdt or Decimal(0), reverse=True,
        )
        ordered_assets = list(dict.fromkeys([*connected, *(i.asset_key for i in extra)]))
        selected_assets = ordered_assets[:self.config.max_symbols_per_cycle]
        selected_eligible = [eligible[key] for key in selected_assets if key in eligible]

        # The helper rechecks both market gates, so OI is never fetched for a
        # low-volume or wide-spread symbol, even when it is in the WS top-70.
        oi_task = asyncio.create_task(fetch_candidate_open_interest(
            self._binance, selected_eligible, config=self.config,
            concurrency=self.config.http_concurrency,
            on_error=self._log_error,
        ))
        try:
            rows_by_asset, failed_symbols = await self._collect_candles(
                selected_assets, binance_by_asset, as_of_ms,
            )
            try:
                oi_histories = await oi_task
            except Exception as exc:
                self._log_error("oi_history", exc)
                oi_histories = {}
        finally:
            if not oi_task.done():
                oi_task.cancel()
                await asyncio.gather(oi_task, return_exceptions=True)

        candle_rows = [row for asset in selected_assets for row in rows_by_asset.get(asset, ())]
        frame = pl.DataFrame(candle_rows) if candle_rows else pl.DataFrame(
            schema={"symbol": pl.String, "ts_ms": pl.Int64, "open": pl.Float64,
                    "high": pl.Float64, "low": pl.Float64, "close": pl.Float64}
        )
        features = await asyncio.to_thread(
            calculate_indicators, frame, as_of_ms=as_of_ms,
        )
        feature_rows = {row["symbol"]: row for row in features.to_dicts()}
        phases = await self.repository.pump_dump_phases()
        tags_loader = getattr(self.repository, "pump_dump_tags", None)
        pd_tags = await tags_loader() if callable(tags_loader) else {}
        metrics: list[ScreenerMetrics] = []
        results: list[ScreenerResult] = []
        database_rows: list[dict[str, object]] = []
        for asset in selected_assets:
            pair = binance_by_asset[asset]
            ticker = tickers.get(asset)
            book = books.get(asset)
            spec = bingx_contracts.get(asset)
            funding = funding_rates.get(asset)
            feature = feature_rows.get(pair.binance_symbol, {})
            price_scale = pair.price_scale_to_bingx
            dump_peak_natr, dump_low, bars_since_dump = detect_post_dump_state(rows_by_asset.get(asset, ()))
            oi = calculate_oi_change_24h(
                oi_histories.get(asset, ()), as_of_ms=as_of_ms,
                max_age_ms=self.config.oi_max_age_ms,
                baseline_tolerance_ms=self.config.oi_baseline_tolerance_ms,
            )
            snapshot_metrics = ScreenerMetrics(
                asset_key=asset, as_of_ms=as_of_ms,
                candle_count=int(feature.get("candle_count") or 0),
                close=_scaled_price(feature.get("close"), price_scale),
                atr=_scaled_price(feature.get("atr"), price_scale), natr=feature.get("natr"),
                er=feature.get("er"), adx=feature.get("adx"),
                range_low=_scaled_price(feature.get("range_low"), price_scale),
                range_high=_scaled_price(feature.get("range_high"), price_scale),
                range_pos_pct=feature.get("range_pos_pct"), max_wick_pct=feature.get("max_wick_pct"),
                volume_24h_usdt=ticker.quote_volume_usdt if ticker else None,
                spread_pct=book.spread_pct if book else None,
                bingx_funding_rate=float(funding.rate) if funding and funding.rate is not None else None,
                bingx_funding_as_of_ms=funding.observed_at_ms if funding else None,
                oi_change_24h_pct=oi.pct, oi_status=oi.status,
                bingx_tick_size=spec.tick_size if spec else None,
                bingx_min_notional_usdt=spec.min_notional_usdt if spec else None,
                bingx_max_leverage=spec.max_leverage if spec else None,
                stale_fields=("KLINES_REST_FAILED",) if pair.binance_symbol in failed_symbols else (),
                ema21=_scaled_price(feature.get("ema21"), price_scale),
                bingx_min_qty=spec.min_qty if spec else None,
                bingx_contract_size=spec.contract_size if spec else None,
                phase=phases.get(pair.binance_symbol),
                change_24h_pct=(float(ticker.change_24h_pct)
                                if ticker and ticker.change_24h_pct is not None else None),
                funding_hours=float(funding.interval_hours) if funding and funding.interval_hours else None,
                funding_8h=(float(funding.rate * 8 / funding.interval_hours)
                            if funding and funding.rate is not None and funding.interval_hours else None),
                dump_peak_natr_4h=dump_peak_natr,
                dump_low_price=(_scaled_price(dump_low, price_scale) if dump_low is not None else None),
                bars_since_dump_low=bars_since_dump,
                pump_dump_tags=tuple(pd_tags.get(pair.binance_symbol, ())),
            )
            result = classify_metrics(snapshot_metrics, self.config)
            metrics.append(snapshot_metrics)
            results.append(result)
            database_rows.append(_screener_db_row(snapshot_metrics, result))

        await self.repository.save_screener_cycle(
            database_rows, now_ms=as_of_ms, history_hours=self.config.history_hours,
            interval_minutes=self.interval_minutes,
        )
        await self.repository.prune_screener_history(
            now_ms=as_of_ms, history_hours=self.config.history_hours,
        )
        status_counts = {name: 0 for name in (
            "BOTH_READY", "GRID_READY", "DCA_READY", "SKIP", "DATA_INSUFFICIENT",
        )}
        for result in results:
            status_counts[result.classification] = status_counts.get(result.classification, 0) + 1
        ready_metrics = [item for item, result in zip(metrics, results, strict=True)
                         if result.classification in {"BOTH_READY", "GRID_READY", "DCA_READY"}]
        central_ready = sum(item.range_pos_pct is not None and 30 <= item.range_pos_pct <= 70
                            for item in ready_metrics)
        self.last_cycle_stats = {
            "as_of_ms": as_of_ms, "started_at": cycle_started_at,
            "universe_pairs": len(pairs),
            "prefilter_passed": len(eligible), "scanned_symbols": len(selected_assets),
            "classification_counts": status_counts,
            "shadow_central_range": {"ready": len(ready_metrics), "kept": central_ready},
            "http_errors": self._cycle_http_errors,
            "http_429": self._cycle_http_429,
            "duration_sec": time.perf_counter() - cycle_started,
        }
        logger.info(
            "Grid/DCA cycle completed started_at=%s duration_sec=%.1f pairs=%d prefilter=%d "
            "scanned=%d statuses=%s errors=%d http_429=%d shadow_central_range=%d/%d",
            cycle_started_at, self.last_cycle_stats["duration_sec"], len(pairs), len(eligible),
            len(selected_assets), status_counts, self._cycle_http_errors, self._cycle_http_429,
            central_ready, len(ready_metrics),
        )
        # Drop per-cycle buffers as soon as SQLite and watchlist processing finish.
        del frame, features, feature_rows, candle_rows, rows_by_asset, database_rows
        return results

    async def _collect_candles(
        self,
        selected_assets: Sequence[str],
        pairs: dict[str, PerpetualSymbolPair],
        as_of_ms: int,
    ) -> tuple[dict[str, list[dict[str, object]]], set[str]]:
        width = FOUR_HOURS_MS
        expected_open = as_of_ms // width * width - width
        connected = set(getattr(self.feed, "symbols", ())) | set(getattr(self.feed.store, "symbols", ()))
        semaphore = asyncio.Semaphore(max(1, self.config.http_concurrency))

        def latest_window(rows):
            ordered = sorted(rows, key=lambda row: row["ts_ms"])[-60:]
            suffix = []
            for i, row in enumerate(reversed(ordered)):
                if row["ts_ms"] != expected_open - i * width:
                    break
                o, h, low, close = (row[key] for key in ("open", "high", "low", "close"))
                if not (all(math.isfinite(v) and v > 0 for v in (o, h, low, close))
                        and low <= min(o, close) <= max(o, close) <= h):
                    break
                suffix.append(row)
            if len(suffix) < POST_DUMP_LOOKBACK_4H:
                return None
            return suffix[::-1]

        async def fetch(asset):
            symbol = pairs[asset].binance_symbol
            async with semaphore:
                if symbol in connected:
                    candles = await asyncio.to_thread(
                        self.feed.store.candles, symbol, "4h", as_of_ms=as_of_ms,
                        max_items=61, require_taker_buy_quote=False,
                    )
                    archive = latest_window(_candle_row(symbol, candle) for candle in candles
                                            if candle.ts_ms <= expected_open)
                    if archive is not None:
                        return archive
                candles = await self._binance.klines_4h(symbol, limit=61)
                rows = []
                for bar in candles:
                    stamp = int(bar[0])
                    if stamp > expected_open:
                        continue
                    o, h, low, close = map(float, bar[1:5])
                    rows.append({"symbol": symbol, "ts_ms": stamp, "open": o,
                                 "high": h, "low": low, "close": close})
                window = latest_window(rows)
                if window is None:
                    raise ValueError(f"Missing current contiguous 4h window: {symbol}")
                return window

        responses = await asyncio.gather(*(fetch(asset) for asset in selected_assets), return_exceptions=True)
        rows_by_asset = {}
        failed = set()
        for asset, response in zip(selected_assets, responses, strict=True):
            if isinstance(response, asyncio.CancelledError):
                raise response
            if isinstance(response, Exception):
                failed.add(pairs[asset].binance_symbol)
                self._log_error(f"klines:{pairs[asset].binance_symbol}", response)
            else:
                rows_by_asset[asset] = response
        return rows_by_asset, failed

    def _log_error(self, source: str, exc: BaseException) -> None:
        self._cycle_http_errors += 1
        if "HTTP 429" in str(exc):
            self._cycle_http_429 += 1
        if callable(self.on_error):
            try:
                self.on_error(source, exc)
                return
            except Exception:
                pass
        logger.error("Grid/DCA %s failed (%s)", source, type(exc).__name__)


def _candle_row(symbol: str, candle: object) -> dict[str, object]:
    return {
        "symbol": symbol, "ts_ms": candle.ts_ms, "open": candle.open,
        "high": candle.high, "low": candle.low, "close": candle.close,
    }


def _screener_db_row(metrics: ScreenerMetrics, result: ScreenerResult) -> dict[str, object]:
    return {
        "symbol": metrics.asset_key, "as_of_ms": metrics.as_of_ms,
        "classification": result.classification,
        "direction": result.direction,
        "warning_flags": result.warning_flags, "reject_reasons": result.reject_reasons,
        "metrics": {
            **asdict(metrics), "oi_basis": "binance_quantity",
            "grid_tier": result.grid_tier, "size_mult": result.size_mult,
        }, "grid_preset": result.grid_preset,
        "dca_preset": result.dca_preset, "updated_at_ms": metrics.as_of_ms,
    }
