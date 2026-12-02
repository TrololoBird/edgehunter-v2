"""Deterministic data sufficiency, market classification and OI screening."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from dataclasses import asdict, dataclass
from decimal import Decimal
from typing import Optional, Sequence

import polars as pl

from screener.indicators import calculate_indicators
from screener.presets import DcaPreset, GridPreset, build_dca_preset, build_grid_preset
from screener.public_feeds import (
    BinanceOpenInterestPoint,
    BinancePublicFeed,
    BingXPublicFeed,
)
from screener.symbols import PerpetualSymbolPair, canonical_asset_key, intersect_perpetual_symbols
from screener.watchlist import process_watchlist_cycle, run_periodic

logger = logging.getLogger(__name__)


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
    requests_per_minute_binance: int = 120
    requests_per_minute_bingx: int = 120
    oi_max_age_ms: int = 8 * 60 * 60 * 1000
    oi_baseline_tolerance_ms: int = 8 * 60 * 60 * 1000
    funding_max_age_ms: int = 8 * 60 * 60 * 1000
    high_wick_spike_pct: float = 6.0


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
    ema50: Optional[float] = None
    bingx_min_qty: Optional[Decimal] = None
    bingx_contract_size: Optional[Decimal] = None
    ema21: Optional[float] = None
    change_24h_pct: Optional[float] = None
    funding_hours: Optional[float] = None
    phase: Optional[str] = None
    funding_8h: Optional[float] = None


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


def classify_direction(metrics: ScreenerMetrics) -> str:
    """Deterministic 4h regime direction: NEUTRAL, LONG, or SHORT."""
    adx, er, range_pos = metrics.adx, metrics.er, metrics.range_pos_pct
    if (adx is not None and er is not None and range_pos is not None
            and adx < 20.0 and er < 0.20 and 25.0 <= range_pos <= 75.0):
        return "NEUTRAL"
    ema_trend = metrics.ema21 if metrics.ema21 is not None else metrics.ema50
    if metrics.close is not None and ema_trend is not None:
        if metrics.close > ema_trend:
            return "LONG"
        if metrics.close < ema_trend:
            return "SHORT"
    return "NEUTRAL"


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
            if callable(on_error):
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
    elif (metrics.phase in {"IGNITION", "EXPANSION", "SHAKEOUT", "CLIMAX", "DUMP"}
          or abs(metrics.change_24h_pct or 0) >= 25 or abs(metrics.funding_8h or 0) >= 0.0008):
        regime = "PUMP_DUMP_REGIME"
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
    stale = list(metrics.stale_fields)
    if (metrics.bingx_funding_as_of_ms is not None
            and (metrics.bingx_funding_as_of_ms > metrics.as_of_ms
                 or metrics.as_of_ms - metrics.bingx_funding_as_of_ms > config.funding_max_age_ms)):
        stale.append("BINGX_FUNDING")
    if metrics.oi_status != "OK":
        stale.append(f"OI_{metrics.oi_status}")
    if metrics.candle_count < 60:
        missing.append("closed_4h_candles_lt_60")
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
    dca_side = "SHORT" if direction == "SHORT" else "LONG"
    grid_ok = (
        2.0 <= natr <= 7.0 and er <= 0.30 and adx <= 25.0
        and abs(funding) <= 0.0003 and abs(oi) <= 15.0
        and 20.0 <= range_pos <= 80.0
    )
    dca_range_ok = range_pos <= 80.0 if dca_side == "LONG" else range_pos >= 20.0
    dca_ok = (
        2.5 <= natr <= 9.0 and er <= 0.45 and adx <= 30.0
        and abs(funding) <= 0.0005 and abs(oi) <= 20.0
        and dca_range_ok
    )
    if grid_ok and dca_ok:
        classification = "BOTH_READY"
    elif grid_ok:
        classification = "GRID_READY"
    elif dca_ok:
        classification = "DCA_READY"
    else:
        classification = "SKIP"

    grid_preset = build_grid_preset(
        close=metrics.close, atr=metrics.atr, natr=natr,
        range_low=metrics.range_low, range_high=metrics.range_high,
        tick_size=metrics.bingx_tick_size,
        min_notional_usdt=metrics.bingx_min_notional_usdt,
        bingx_max_leverage=metrics.bingx_max_leverage,
        max_leverage_cap=config.max_leverage_cap,
        min_qty=metrics.bingx_min_qty,
        contract_size=metrics.bingx_contract_size,
        direction=direction,
    ) if classification in {"BOTH_READY", "GRID_READY"} else None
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
        ("GRID_PRESET", classification in {"BOTH_READY", "GRID_READY"}, grid_preset),
        ("DCA_PRESET", classification in {"BOTH_READY", "DCA_READY"}, dca_preset),
    ) if required and value is None)
    if absent:
        return ScreenerResult(metrics.asset_key, metrics.as_of_ms, "DATA_INSUFFICIENT",
                              tuple(warnings), tuple(f"PRESET_UNAVAILABLE:{name}" for name in absent),
                              None, None, direction)

    reasons: tuple[str, ...] = ()
    if classification == "SKIP":
        reasons = tuple(_rejected_conditions(metrics))
    return ScreenerResult(metrics.asset_key, metrics.as_of_ms, classification, tuple(warnings),
                          reasons, grid_preset, dca_preset, direction)


def _rejected_conditions(metrics: ScreenerMetrics) -> list[str]:
    reasons: list[str] = []
    natr, er, adx, range_pos = metrics.natr, metrics.er, metrics.adx, metrics.range_pos_pct
    funding, oi = metrics.bingx_funding_rate, metrics.oi_change_24h_pct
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
    if range_pos is not None and not 20.0 <= range_pos <= 80.0:
        reasons.append("GRID_RANGE_POSITION")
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
    if range_pos is not None:
        dca_side = "SHORT" if classify_direction(metrics) == "SHORT" else "LONG"
        if (dca_side == "LONG" and range_pos > 80.0) or (dca_side == "SHORT" and range_pos < 20.0):
            reasons.append("DCA_RANGE_EXTREME")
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
        telegram_bot: Optional[object] = None,
        on_error: Optional[object] = None,
        watchlist_enabled: bool = True,
    ) -> None:
        if not 15 <= interval_minutes <= 30:
            raise ValueError("interval_minutes должен быть от 15 до 30")
        self.config = config
        self.interval_minutes = interval_minutes
        self.feed = feed
        self.repository = repository
        self.telegram_bot = telegram_bot
        self.on_error = on_error
        self.watchlist_enabled = watchlist_enabled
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
        await run_periodic(
            self._scheduled_cycle, self._stop,
            interval_seconds=self.interval_minutes * 60,
        )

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
        active_bots = await self.repository.list_active_manual_bots() if self.watchlist_enabled else ()
        bot_priority: list[str] = []
        for bot in active_bots:
            try:
                key = canonical_asset_key(str(bot["symbol"]))
            except ValueError:
                continue
            if key in binance_by_asset and key not in bot_priority:
                bot_priority.append(key)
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
        ordered_assets = list(dict.fromkeys([*bot_priority, *connected, *(i.asset_key for i in extra)]))
        selected_assets = ordered_assets[:self.config.max_symbols_per_cycle]
        selected_eligible = [eligible[key] for key in selected_assets if key in eligible]

        # The helper rechecks both market gates, so OI is never fetched for a
        # low-volume or wide-spread symbol, even when it is in the WS top-70.
        oi_task = asyncio.create_task(fetch_candidate_open_interest(
            self._binance, selected_eligible, config=self.config,
            concurrency=self.config.http_concurrency,
            on_error=self._log_error,
        ))
        rows_by_asset, failed_symbols = await self._collect_candles(
            selected_assets, binance_by_asset, as_of_ms,
        )
        try:
            oi_histories = await oi_task
        except Exception as exc:
            self._log_error("oi_history", exc)
            oi_histories = {}

        candle_rows = [row for asset in selected_assets for row in rows_by_asset.get(asset, ())]
        frame = pl.DataFrame(candle_rows) if candle_rows else pl.DataFrame(
            schema={"symbol": pl.String, "ts_ms": pl.Int64, "open": pl.Float64,
                    "high": pl.Float64, "low": pl.Float64, "close": pl.Float64}
        )
        features = await asyncio.to_thread(
            calculate_indicators, frame, as_of_ms=as_of_ms,
        )
        feature_rows = {row["symbol"]: row for row in features.to_dicts()}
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
                change_24h_pct=(float(ticker.change_24h_pct)
                                if ticker and ticker.change_24h_pct is not None else None),
                funding_hours=float(funding.interval_hours) if funding and funding.interval_hours else None,
                funding_8h=(float(funding.rate * 8 / funding.interval_hours)
                            if funding and funding.rate is not None and funding.interval_hours else None),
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
        if self.watchlist_enabled:
            await process_watchlist_cycle(
                self.repository, metrics, now_ms=as_of_ms, telegram_bot=self.telegram_bot,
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
        rows_by_asset: dict[str, list[dict[str, object]]] = {}
        failed: set[str] = set()
        connected_symbols = set(getattr(self.feed, "symbols", ())) | set(getattr(self.feed.store, "symbols", ()))
        external: list[tuple[str, str]] = []
        for asset in selected_assets:
            pair = pairs[asset]
            need_external = pair.binance_symbol not in connected_symbols
            if not need_external:
                candles = self.feed.store.candles(
                    pair.binance_symbol, "4h", as_of_ms=as_of_ms,
                    # Reserve one ring slot for the currently forming bar;
                    # snapshot() filters it after applying max_items.
                    max_items=61, require_taker_buy_quote=False,
                )
                if len(candles) >= 60:
                    rows_by_asset[asset] = [
                        _candle_row(pair.binance_symbol, candle) for candle in candles[-60:]
                    ]
                    continue
                logger.debug(
                    "Grid/DCA %s has %d closed 4h candles in feed; fetching 60 from Binance REST",
                    pair.binance_symbol, len(candles),
                )
                need_external = True
            if need_external:
                external.append((asset, pair.binance_symbol))

        semaphore = asyncio.Semaphore(max(1, self.config.http_concurrency))

        async def fetch(asset: str, symbol: str) -> tuple[str, list[list[object]]]:
            async with semaphore:
                return asset, await self._binance.klines_4h(symbol, limit=61)

        responses = await asyncio.gather(
            *(fetch(asset, symbol) for asset, symbol in external), return_exceptions=True,
        )
        for (asset, symbol), response in zip(external, responses):
            if isinstance(response, BaseException):
                failed.add(symbol)
                self._log_error("external_klines", response)
                rows_by_asset[asset] = []
                continue
            _, candles = response
            closed_rows = [
                {"symbol": symbol, "ts_ms": int(bar[0]), "open": float(bar[1]),
                 "high": float(bar[2]), "low": float(bar[3]), "close": float(bar[4])}
                for bar in candles
                if int(bar[0]) + 4 * 60 * 60 * 1000 <= as_of_ms
            ]
            rows_by_asset[asset] = closed_rows[-60:]
            if len(rows_by_asset[asset]) < 60:
                logger.warning(
                    "Grid/DCA %s returned only %d closed 4h candles from Binance REST",
                    symbol, len(rows_by_asset[asset]),
                )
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
        "metrics": {**asdict(metrics), "oi_basis": "binance_quantity"}, "grid_preset": result.grid_preset,
        "dca_preset": result.dca_preset, "updated_at_ms": metrics.as_of_ms,
    }
