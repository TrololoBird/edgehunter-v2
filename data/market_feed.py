"""CCXT-backed market ingestion and the Binance strategy snapshot projection."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import Counter, deque
from dataclasses import asdict, dataclass, replace

from core.math_utils import wilder_atr
from core.types import Candle, MarketSnapshot
from data.binance_ws import BinanceGlobalStream, BinanceMinuteFirehose
from data.ccxt_transport import (
    DerivativePoint,
    MultiExchangeTransport,
    aggregate_derivatives,
)
from engine.microstructure import (
    MinuteAlertConfig,
    MinuteBaseline,
    detect_creeping_impulse,
    liquidity_rejection,
)
from snapshot.store import TIMEFRAME_MS, AssetMetadata, SnapshotStore

logger = logging.getLogger(__name__)
BINANCE = "binanceusdm"
ALERT_OI_HISTORY_TTL_MS = 420_000
MINUTE_MS = TIMEFRAME_MS["1m"]
FLOW_FRESH_MAX_AGE_MS = 180_000
CORE_ROTATION_SECONDS = 4 * 3600
HOT_CAPACITY = 30
MIN_RADAR_TURNOVER = 5_000_000
MIN_CORE_TURNOVER = 12_000_000
MAX_CORE_SPREAD_FRACTION = 0.001
NON_STRUCTURAL_BASES = {
    "USDT", "USDC", "FDUSD", "USDE", "USD1", "USDP", "TUSD", "BUSD", "DAI",
    "USDS", "USDG", "RLUSD", "USDD", "USDX", "SUSD", "PYUSD", "GUSD",
    "BTCDOM", "DEFI", "ALL",
}
EVENT_QUEUE_MAXSIZE = 5_000


def put_drop_oldest(queue: asyncio.Queue, item: object) -> int:
    """Return the number of dropped items when the event queue reaches capacity."""
    dropped = 0
    if queue.full():
        queue.get_nowait()
        queue.task_done()
        dropped = 1
    queue.put_nowait(item)
    return dropped


def alert_oi_deltas(history, stamp, current):
    points = sorted((ts, qty) for ts, qty in history if ts <= stamp and qty > 0)
    if not points or stamp - points[-1][0] > ALERT_OI_HISTORY_TTL_MS:
        raise ValueError("устаревший 5м-бакет")
    result = [(current / points[-1][1] - 1) * 100]
    for horizon in (900_000, 3_600_000):
        target = stamp - horizon
        ts, qty = min(points, key=lambda point: abs(point[0] - target))
        if abs(ts - target) > 300_000:
            raise ValueError("неполная история OI")
        result.append((current / qty - 1) * 100)
    return tuple(result)


@dataclass(frozen=True, slots=True)
class SignalCandleWindow:
    candles: tuple[Candle, ...] = ()
    recovered: tuple[Candle, ...] = ()


@dataclass(frozen=True, slots=True)
class FeedStats:
    symbols_loaded: int
    ws_connections: int
    ws_messages: int
    decode_errors: int
    invalid_candles: int
    oi_history_errors: int
    latest_ws_delay_ms: int | None
    ws_uptime_s: float | None
    ws_reconnects: int = 0
    ws_stream_errors: int = 0
    rest_poll_errors: int = 0
    spot_symbols_loaded: int = 0
    spot_symbols_missing: int = 0


class MarketFeed:
    def __init__(self, *, transport: MultiExchangeTransport | None = None, top_n: int = 70,
                 on_demand: bool = False, minute_alert_config: MinuteAlertConfig | None = None) -> None:
        self.transport = transport
        self._owns_transport = transport is None
        self.store = SnapshotStore()
        self.top_n = top_n
        self.on_demand = on_demand
        self.minute_alert_config = minute_alert_config or MinuteAlertConfig()
        self.symbols: tuple[str, ...] = ()
        self.spot_symbols: tuple[str, ...] = ()
        self.spot_market_symbols: dict[str, str] = {}
        self._stop = asyncio.Event()
        self._futures_cvd: dict[str, float] = {}
        self._futures_cvd_trade_ts: dict[str, int] = {}
        self._futures_trade_streams: dict[str, str] = {}
        self._spot_cvd: dict[str, float] = {}
        self._spot_cvd_trade_ts: dict[str, int] = {}
        self._spot_turnover: dict[str, float] = {}
        self._spot_trade_streams: dict[str, str] = {}
        self._stream_updates: dict[str, int] = {}
        self.binance_oi_cycle_ms: int | None = None
        self._spot_seed_cutoffs: dict[str, int] = {}
        self._unseeded_spot_minutes: dict[str, dict[int, tuple[float, float]]] = {}
        self._spot_flow: dict[str, deque[tuple[int, float, float]]] = {}
        self._binance_oi_qty: dict[str, dict[int, float]] = {}
        self._messages = 0
        self._stream_errors = 0
        self._rest_errors = 0
        self._reconnects = 0
        self._latest_ws_delay = None
        self._ticker_updates: dict[str, int] = {}
        self.last_binance_trade_ms: int | None = None
        self._started = None
        self.received: Counter = Counter()
        self._cvd_seed_cutoffs: dict[str, int] = {}
        self._unseeded_trade_minutes: dict[str, dict[int, float]] = {}
        self.minute_symbols: dict[str, str] = {}
        self._minute_history: dict[str, deque] = {}
        self._minute_baselines: dict[str, MinuteBaseline] = {}
        self._minute_seen: dict[tuple, int] = {}
        self.minute_events = asyncio.Queue(maxsize=EVENT_QUEUE_MAXSIZE)
        self.phase_closes = asyncio.Queue(maxsize=EVENT_QUEUE_MAXSIZE)
        self.structure_closes: asyncio.Queue[str] = asyncio.Queue(maxsize=EVENT_QUEUE_MAXSIZE)
        self.minute_counts = Counter()
        self.queue_drops_total = 0
        self._minute_quote_24h = {}
        self._move_24h: dict[str, float] = {}
        self._radar_funding: dict[str, tuple[int, float, float | None, int | None]] = {}
        self._all_spot_markets: dict[str, str] = {}
        self._alert_live_oi = {}
        self._alert_history = {}
        self._alert_oi_locks = {}
        self._alert_oi_tasks = {}
        self._invalid_candles = 0
        self._stream_keys: set[str] = set()
        self._trade_cursors: dict[tuple[str, str], tuple[int, set]] = {}
        self._last_book: dict[tuple[str, str], float] = {}
        self._secondary_market: dict[tuple[str, str, str], object] = {}
        self._on_demand_at: dict[str, int] = {}
        self._on_demand_tasks: dict[str, asyncio.Task[MarketSnapshot]] = {}
        self._live_candles: dict[tuple[str, str], Candle] = {}
        self._mark_index: dict[str, tuple[int, float, float]] = {}
        self.hot_symbols: dict[str, float] = {}
        self._minute_gaps: dict[str, tuple[int, int]] = {}
        self._gap_pending = asyncio.Event()
        self._gap_inflight: str | None = None
        self.on_recovered_candles = None
        self.on_binance_oi_update = None
        self._direct_streams = ()
        self._direct_reconnects = 0
        self._direct_errors = 0
        self._prime_done = asyncio.Event()
        self._core_warming: set[str] = set()

    @property
    def stats(self) -> FeedStats:
        reconnects = self._direct_reconnects + sum(stream.errors for stream in self._direct_streams)
        stream_errors = self._direct_errors + sum(stream.errors + stream.message_errors for stream in self._direct_streams)
        return FeedStats(len(self.symbols), len(self._stream_keys), self._messages, 0, self._invalid_candles, 0,
                         self._latest_ws_delay,
                         time.monotonic() - self._started if self._started is not None else None,
                         self._reconnects + reconnects, self._stream_errors + stream_errors, self._rest_errors,
                         len(self.spot_symbols), len(self.symbols) - len(self.spot_symbols))

    def ticker_updated_at(self, symbol: str) -> int | None:
        return self._ticker_updates.get(symbol)

    def fresh_ticker_count(self, as_of_ms: int) -> int:
        return sum(
            0 <= as_of_ms - self._ticker_updates[symbol] <= 120_000
            for symbol in self.symbols if symbol in self._ticker_updates
        )

    def flow_coverage(self, as_of_ms: int) -> dict:
        spot_expected = set(self.spot_symbols)
        futures_missing = []
        spot_missing = []
        candles_missing = []
        minute_history_incomplete = []
        oi_stale = []
        futures_trade_stale = []
        spot_trade_stale = []
        spot_feed_stale = []
        for symbol in self.symbols:
            futures_live = self._trade_stream_live(BINANCE, symbol, as_of_ms)
            spot_live = self._trade_stream_live("binance-spot", symbol, as_of_ms)
            if not futures_live or symbol not in self._futures_cvd:
                futures_missing.append(symbol)
            if symbol in spot_expected and (
                    not spot_live or symbol not in self._spot_cvd):
                spot_missing.append(symbol)
            if not futures_live:
                futures_trade_stale.append(symbol)
            if symbol in spot_expected and not spot_live:
                spot_trade_stale.append(symbol)
            if symbol in spot_expected and not self.spot_feed_live(symbol, as_of_ms):
                spot_feed_stale.append(symbol)
            candle = self.store.latest_candle(symbol, "1m", as_of_ms=as_of_ms)
            if candle is None or as_of_ms - candle.ts_ms > 180_000:
                candles_missing.append(symbol)
            base = self._minute_baselines.get(symbol)
            if base is None or as_of_ms - base.end_ms > 75_000 or (
                symbol in self._minute_gaps or symbol == self._gap_inflight
            ):
                minute_history_incomplete.append(symbol)
            latest_oi_ms = max(self._binance_oi_qty.get(symbol, ()), default=0)
            if not 0 <= as_of_ms - latest_oi_ms <= 300_000:
                oi_stale.append(symbol)
        core_ready, core_total = self.core_signal_readiness(as_of_ms)
        return {"course_signal_ready": core_ready, "course_signal_total": core_total,
                "futures_missing": futures_missing, "spot_missing": spot_missing,
                "minute_candles_missing": candles_missing, "minute_history_incomplete": minute_history_incomplete,
                "binance_oi_stale": oi_stale, "spot_expected": len(spot_expected),
                "futures_trade_stale": futures_trade_stale, "spot_trade_stale": spot_trade_stale,
                "spot_feed_stale": spot_feed_stale, "binance_oi_cycle_ms": self.binance_oi_cycle_ms}

    def spot_feed_live(self, symbol: str, as_of_ms: int) -> bool:
        return self._trade_stream_live("binance-spot", symbol, as_of_ms)

    def _trade_stream_live(self, venue: str, symbol: str, as_of_ms: int) -> bool:
        """Keep quiet pairs fresh while their subscribed trade stream is alive."""
        streams = self._spot_trade_streams if venue == "binance-spot" else self._futures_trade_streams
        key = streams.get(symbol)
        return bool(key and key in self._stream_keys
                    and 0 <= as_of_ms - self._stream_updates.get(key, 0) <= FLOW_FRESH_MAX_AGE_MS)

    def spot_activity(self, symbol: str, as_of_ms: int) -> str | None:
        if symbol not in self.spot_market_symbols:
            return None
        if not self.spot_feed_live(symbol, as_of_ms):
            return "feed_stale"
        trade = self._trade_cursors.get(("binance-spot", symbol), (0, None))[0]
        return "quiet" if as_of_ms - trade > FLOW_FRESH_MAX_AGE_MS else "active"

    def incomplete_signal_data(self, symbol: str, stamp: int, *, allow_hot: bool = False) -> tuple[str, ...]:
        if allow_hot and self.hot_symbols.get(symbol, 0) > time.monotonic() and symbol not in self.symbols:
            missing = []
            if not 0 <= stamp - self._ticker_updates.get(symbol, 0) <= 60_000:
                missing.append("last_price")
            for tf in ("1m", "15m"):
                bars = self.store.candles(symbol, tf, as_of_ms=stamp, max_items=2,
                                          require_taker_buy_quote=False)
                width = TIMEFRAME_MS[tf]
                if (len(bars) != 2 or bars[-1].ts_ms - bars[0].ts_ms != width
                        or not 0 <= stamp - bars[-1].ts_ms - width < width):
                    missing.append(tf)
            if not any(0 <= stamp - t <= 180_000 for t in self._binance_oi_qty.get(symbol, {})):
                missing.append("binance_oi")
            return tuple(missing)
        if symbol not in self.symbols:
            return ("outside_core",)
        missing = []
        if symbol in self._core_warming:
            missing.append("history_warmup")
        if not 0 <= stamp - self._ticker_updates.get(symbol, 0) <= 60_000:
            missing.append("last_price")
        for tf, width in TIMEFRAME_MS.items():
            candle = self.store.latest_candle(symbol, tf, as_of_ms=stamp, require_taker_buy_quote=False)
            if candle is None or not 0 <= stamp - candle.ts_ms - width < width:
                missing.append(tf)
        book = self.store.latest_book(symbol, as_of_ms=stamp, max_age_ms=30_000)
        if (book is None or not book.bids or not book.asks
                or time.monotonic() - self._last_book.get((BINANCE, symbol), 0) > 30):
            missing.append("orderbook")
        if (not self._trade_stream_live(BINANCE, symbol, stamp)
                or self.store.latest_cvd(symbol, "futures_cvd", as_of_ms=stamp) is None):
            missing.append("futures_flow")
        if symbol in self.spot_market_symbols and (
                not self._trade_stream_live("binance-spot", symbol, stamp)
                or self.store.latest_cvd(symbol, "spot_cvd", as_of_ms=stamp) is None):
            missing.append("spot_flow")
        anchor = stamp // 300_000 * 300_000
        history = self._binance_oi_qty.get(symbol, {})
        if (not any(anchor - 600_000 <= t <= anchor - 300_000 for t in history)
                or not any(0 <= stamp - t <= 180_000 for t in history)):
            missing.append("binance_oi")
        return tuple(missing)

    def core_signal_readiness(self, stamp: int) -> tuple[int, int]:
        core = self.symbols
        return sum(not self.incomplete_signal_data(symbol, stamp) for symbol in core), len(core)

    def secondary_market(self, symbol: str) -> dict:
        result = {}
        for (venue, name, kind), value in self._secondary_market.items():
            if name == symbol:
                result.setdefault(venue, {})[kind] = value
        return result

    def venue_stats(self) -> dict:
        result = {}
        for name, instruments in self.transport.instruments.items():
            result[name] = {
                "markets": len(instruments),
                "received": {key: value for (venue, key), value in self.received.items() if venue == name},
                "liquidations_supported": bool(self.transport.clients[name].has.get("watchLiquidations")),
                "http_429": self.transport.clients[name].budget.http_429,
            }
        return result

    async def __aenter__(self):
        if self.transport is None:
            self.transport = MultiExchangeTransport()
            await self.transport.__aenter__()
        try:
            await self.discover_symbols()
        except BaseException:
            if self._owns_transport:
                await self.transport.close()
            raise
        return self

    async def __aexit__(self, *_):
        await self.stop()
        if self._owns_transport and self.transport is not None:
            await self.transport.close()

    async def discover_symbols(self) -> None:
        rows, books, spot = await asyncio.gather(
            self.transport.rest(BINANCE, "fetch_tickers", weight=40, interactive=True),
            self.transport.rest(BINANCE, "fapiPublicGetTickerBookTicker", weight=5, interactive=True),
            self.transport.binance_spot(),
        )
        instruments = self.transport.instruments[BINANCE]
        client = self.transport.clients[BINANCE]
        book_by_symbol = {row["symbol"]: row for row in books}
        stamp = now_ms()
        catalog = {}
        candidates = []
        spot_markets = {}
        for name, inst in instruments.items():
            market = client.market(inst.symbol)
            info = market["info"]
            if (not name.endswith("USDT") or market.get("active") is not True
                    or info.get("status") != "TRADING" or info.get("contractType") != "PERPETUAL"
                    or name.removesuffix("USDT") in NON_STRUCTURAL_BASES
                    or number(info.get("deliveryDate")) is not None
                    and float(info["deliveryDate"]) <= stamp + 4 * 3600_000):
                continue
            ticker = rows.get(inst.symbol, {})
            volume = number(ticker.get("quoteVolume")) or 0.0
            move = number(ticker.get("percentage"))
            if move is not None:
                self._move_24h[name] = move
            code = f"{spot.safe_currency_code(inst.asset.base)}/USDT"
            spot_market = spot.markets.get(code)
            if spot_market and spot_market.get("spot") and spot_market.get("active") is True:
                spot_markets[name] = code
            if volume >= MIN_RADAR_TURNOVER:
                catalog[name] = inst.symbol
                self._minute_quote_24h[name] = (stamp, volume)
            book = book_by_symbol.get(name, {})
            bid, ask = number(book.get("bidPrice")), number(book.get("askPrice"))
            if (name in spot_markets and name in catalog and move is not None and abs(move) < 40
                    and bid is not None and ask is not None and 0 < bid <= ask
                    and (ask - bid) / ((ask + bid) / 2) <= MAX_CORE_SPREAD_FRACTION):
                candidates.append((name, volume))
        candidates.sort(key=lambda item: (-item[1], item[0]))
        # Rank by turnover so the radar range supplies only places left by standard core candidates.
        # A spot market can seed only one core contract's trade flow.
        core_list = []
        used_spot = set()
        radar_reserve = 0
        for name, volume in candidates:
            if len(core_list) >= self.top_n:
                break
            code = spot_markets[name]
            if code in used_spot:
                continue
            used_spot.add(code)
            core_list.append(name)
            radar_reserve += volume < MIN_CORE_TURNOVER
        core = tuple(core_list)
        if not core:
            raise RuntimeError("Binance COURSE_CORE is empty")
        new_spot = {name: spot_markets[name] for name in core}
        self._core_warming.intersection_update(core)
        self._core_warming.update(name for name in core if self.spot_market_symbols.get(name) != new_spot[name])
        self.symbols = core
        self.minute_symbols = catalog
        self._all_spot_markets = spot_markets
        self.spot_market_symbols = new_spot
        self.spot_symbols = core
        for name in core:
            self._metadata(name, self._minute_quote_24h[name][1])
        for name in tuple(self.hot_symbols):
            if name not in catalog or name in core:
                self.hot_symbols.pop(name)
        logger.info("Universe COURSE_CORE=%d PUMP_DUMP_RADAR=%d HOT_TRACKED=%d CORE_RADAR_RESERVE=%d",
                    len(core), len(catalog), len(self.hot_symbols), radar_reserve)

    def pump_regime(self, symbol: str) -> dict:
        stamp = now_ms()
        funding = self._radar_funding.get(symbol)
        if funding and stamp - funding[0] <= 16 * 60_000:
            _, hours, rate, _ = funding
        else:
            venue = (self.store.derivatives(symbol, as_of_ms=stamp) or {}).get("venues", {}).get(BINANCE, {})
            fresh = stamp - (venue.get("funding_observed_at_ms") or 0) <= 300_000
            hours, rate = (venue.get("funding_hours"), venue.get("funding")) if fresh else (None, None)
        return {"move_24h_pct": self._move_24h.get(symbol), "funding_hours": hours,
                "funding_8h": rate * 8 / hours if rate is not None and hours else None}

    async def scan_pump_radar(self) -> list[str]:
        rates, intervals = await asyncio.gather(
            self.transport.rest(BINANCE, "fetch_funding_rates", weight=10),
            self.transport.rest(BINANCE, "fetch_funding_intervals"),
        )
        stamp = now_ms()
        scores = []
        for name, unified in self.minute_symbols.items():
            quote_ts, quote = self._minute_quote_24h.get(name, (0, 0))
            if stamp - quote_ts > 120_000 or (quote or 0) < MIN_RADAR_TURNOVER:
                continue
            rate = rates.get(unified, {})
            hours = funding_hours(intervals.get(unified, {})) or funding_hours(rate) or 8.0
            raw = number(rate.get("fundingRate"))
            next_funding = number((rate.get("info") or {}).get("nextFundingTime"))
            self._radar_funding[name] = (stamp, hours, raw, int(next_funding) if next_funding else None)
            move = abs(self._move_24h.get(name, 0))
            normalized = abs(raw or 0) * 8 / hours
            if move >= 18 or hours == 1 or normalized >= 0.0005:
                scores.append((max(move / 18, 1.0 if hours == 1 else 0, normalized / 0.0005), name))
        return [name for _, name in sorted(scores, reverse=True)]

    def phase_derivatives(self, symbol: str, stamp: int) -> dict:
        data = self.store.derivatives(symbol, as_of_ms=stamp) or {}
        radar = self._radar_funding.get(symbol)
        if radar is None or not 0 <= stamp - radar[0] <= 16 * 60_000:
            return data
        observed, hours, rate, next_funding = radar
        venues = dict(data.get("venues", {}))
        venue = venues.get(BINANCE, {})
        if observed >= (venue.get("funding_observed_at_ms") or 0):
            venues[BINANCE] = {**venue, "funding_hours": hours, "funding": rate,
                               "funding_observed_at_ms": observed, "next_funding_ms": next_funding,
                               "funding_max_age_ms": 16 * 60_000}
        return {**data, "venues": venues}

    async def warm_hot_history(self, symbol: str) -> None:
        _, volume = self._minute_quote_24h.get(symbol, (0, None))
        self._metadata(symbol, volume, has_spot=symbol in self._all_spot_markets)
        await asyncio.gather(
            self._load_one(symbol, "1m", 120), self._load_one(symbol, "15m", 160),
            self._load_one(symbol, "1h", 120), self._load_oi(symbol),
        )
        await self._live_alert_oi(symbol, interactive=False)

    def _metadata(self, symbol: str, volume: float | None = None, *, has_spot: bool | None = None) -> None:
        instrument = self.transport.instruments[BINANCE][symbol]
        market = self.transport.clients[BINANCE].market(instrument.symbol)
        spot_flag = (symbol in self.spot_symbols) if has_spot is None else has_spot
        self.store.set_metadata(AssetMetadata(
            symbol, number(market["precision"].get("price")),
            number(market["precision"].get("amount")),
            number(market["limits"]["cost"].get("min")), volume, now_ms(),
            spot_flag))

    async def _load_one(self, symbol: str, timeframe: str, limit: int, *, interactive=False) -> None:
        rows = await self.transport.binance_klines(symbol, timeframe, limit, interactive=interactive)
        self._ingest_klines(symbol, timeframe, rows, as_of_ms=now_ms())

    async def signal_candles(self, symbol: str, *, start_ms: int, end_ms: int) -> SignalCandleWindow:
        width = TIMEFRAME_MS["1m"]
        opens = range(start_ms, end_ms, width)
        if not opens:
            return SignalCandleWindow()
        by_open = {c.ts_ms: c for c in self.store.candles(
            symbol, "1m", as_of_ms=end_ms, require_taker_buy_quote=False
        )}
        missing = set(opens) - by_open.keys()
        recovered: tuple[Candle, ...] = ()
        if missing:
            first, end = min(missing), max(missing) + width
            chunk_width = 499 * width
            for chunk_start in range(first, end, chunk_width):
                chunk_end = min(chunk_start + chunk_width, end)
                if not any(stamp in missing for stamp in range(chunk_start, chunk_end, width)):
                    continue
                rows = await self.transport.binance_klines(
                    symbol, "1m", limit=(chunk_end - chunk_start) // width,
                    start_ms=chunk_start, end_ms=chunk_end,
                )
                for candle in self._ingest_klines(symbol, "1m", rows, as_of_ms=chunk_end):
                    by_open[candle.ts_ms] = candle
            recovered = tuple(by_open[stamp] for stamp in sorted(missing & by_open.keys()))
        return SignalCandleWindow(tuple(by_open[stamp] for stamp in opens if stamp in by_open), recovered)

    def _ingest_klines(self, symbol, timeframe, rows, *, as_of_ms, install=True):
        candles = []
        for row in rows:
            try:
                candle = Candle(int(row[0]), *map(float, row[1:6]), float(row[7]), float(row[10]))
                values = (candle.open, candle.high, candle.low, candle.close, candle.volume)
                if (not all(math.isfinite(v) for v in values) or candle.ts_ms < 0
                        or candle.high < max(candle.open, candle.close, candle.low)
                        or candle.low > min(candle.open, candle.close)):
                    raise ValueError("Некорректный диапазон свечи")
                if int(row[6]) < as_of_ms:
                    candles.append(candle)
                elif install and timeframe in TIMEFRAME_MS:
                    previous = self._live_candles.get((symbol, timeframe))
                    if previous is None or previous.ts_ms < candle.ts_ms:
                        self._live_candles[(symbol, timeframe)] = candle
            except (IndexError, TypeError, ValueError, OverflowError) as exc:
                self._invalid_candles += 1
                logger.warning("Skipping invalid CCXT candle %s %s: %s", symbol, timeframe, exc)
        if candles and install:
            self.store.merge_candles(symbol, timeframe, candles)

        return candles

    def pump_dump_oi(self, symbol: str) -> tuple[tuple[int, float], ...]:
        return tuple(sorted(self._binance_oi_qty.get(symbol, {}).items()))

    async def _live_alert_oi(self, symbol, *, interactive):
        lock = self._alert_oi_locks.setdefault(symbol, asyncio.Lock())
        async with lock:
            stamp, qty = self._alert_live_oi.get(symbol, (0, None))
            if qty is None or now_ms() - stamp >= 55_000:
                row = await self.transport.rest(
                    BINANCE, "fapiPublicGetOpenInterest", {"symbol": symbol},
                    interactive=interactive, weight=1,
                )
                qty = number(row.get("openInterest"))
                if qty is None or qty <= 0:
                    raise ValueError("некорректное количество контрактов")
                stamp = now_ms()
                self._alert_live_oi[symbol] = stamp, qty
                self._append_binance_oi_qty(symbol, stamp, qty)
            return stamp, qty

    async def minute_alert_oi(self, symbol):
        task = self._alert_oi_tasks.get(symbol)
        if task is None:
            task = asyncio.create_task(self._refresh_minute_alert_oi(symbol))
            self._alert_oi_tasks[symbol] = task
            task.add_done_callback(lambda finished: self._clear_alert_oi_task(symbol, finished))
        return await asyncio.shield(task)

    def _clear_alert_oi_task(self, symbol, task):
        self._alert_oi_tasks.pop(symbol, None)
        if not task.cancelled():
            task.exception()

    async def _refresh_minute_alert_oi(self, symbol):
        async with asyncio.timeout(5):
            _, qty = await self._live_alert_oi(symbol, interactive=True)
            return await self._minute_alert_oi_history(symbol, qty)

    async def _minute_alert_oi_history(self, symbol, qty):
        lock = self._alert_oi_locks.setdefault(symbol, asyncio.Lock())
        async with lock:
            stamp = now_ms()
            try:
                return alert_oi_deltas(self._alert_history.get(symbol, ()), stamp, qty)
            except ValueError:
                rows = await self.transport.rest(
                    BINANCE, "fapiDataGetOpenInterestHist",
                    {"symbol": symbol, "period": "5m", "limit": 13},
                    interactive=True, weight=1,
                )
                history = tuple((int(row["timestamp"]), float(row["sumOpenInterest"])) for row in rows)
                self._alert_history[symbol] = history
                return alert_oi_deltas(history, now_ms(), qty)

    async def refresh_hot_alert_oi(self):
        while not self._stop.is_set():
            started = time.monotonic()
            for symbol, expires in tuple(self.hot_symbols.items()):
                if expires < started:
                    del self.hot_symbols[symbol]
            active = [s for s, expires in self.hot_symbols.items() if expires >= started]
            for result in await asyncio.gather(*(
                self._live_alert_oi(s, interactive=False) for s in active
            ), return_exceptions=True):
                if isinstance(result, Exception):
                    self.minute_counts["hot_oi_error"] += 1
            await asyncio.sleep(max(0, 60 - (time.monotonic() - started)))

    def pump_dump_spot_flow(self, symbol: str) -> tuple[tuple[int, float, float], ...]:
        return tuple(self._spot_flow.get(symbol, ()))

    def _append_binance_oi_qty(self, symbol: str, stamp: int, amount: float | None) -> None:
        if amount is None or not math.isfinite(amount) or amount <= 0:
            return
        series = self._binance_oi_qty.setdefault(symbol, {})
        if series.get(stamp) == amount:
            return
        series[stamp] = amount
        cutoff = max(series) - 5 * 3_600_000
        for old in tuple(series):
            if old < cutoff:
                del series[old]
        if self.on_binance_oi_update is not None:
            self.on_binance_oi_update(symbol, stamp)

    async def _load_oi(self, symbol: str, *, interactive: bool = False) -> None:
        instrument = self.transport.instruments[BINANCE][symbol]
        history = await self.transport.open_interest_history(instrument, "5m", 200, interactive=interactive)
        for row in history:
            value, stamp = number(row.get("openInterestValue")), row.get("timestamp")
            if value is not None and stamp is not None:
                self.store.append_flow(symbol, stamp, spot_cvd=None, futures_cvd=None, oi_usd=value)
                self.store.append_oi(symbol, stamp, value)
            if stamp is not None:
                raw = row.get("info") or {}
                amount = number(raw.get("sumOpenInterest"))
                if amount is None:
                    amount = number(row.get("openInterestAmount"))
                self._append_binance_oi_qty(symbol, stamp, amount)

    async def prime_history(self, *, limit: int = 499, symbols: tuple[str, ...] | None = None) -> None:
        symbols = self.symbols if symbols is None else symbols
        semaphore = asyncio.Semaphore(8)
        stamp = now_ms()

        async def load(symbol, tf):
            async with semaphore:
                try:
                    if tf == "oi":
                        await self._load_oi(symbol)
                    else:
                        width = TIMEFRAME_MS[tf]
                        existing = self.store.candles(symbol, tf, as_of_ms=stamp, max_items=limit,
                                                      require_taker_buy_quote=False)
                        req_limit = limit
                        if existing and tf != "1m":
                            missing = (stamp - existing[-1].ts_ms) // width
                            if missing <= 0 and len(existing) >= min(limit, 50):
                                return
                            if len(existing) >= min(limit, 120):
                                req_limit = min(limit, max(2, int(missing) + 2))
                        elif existing and tf == "1m" and len(existing) >= 240:
                            missing = (stamp - existing[-1].ts_ms) // width
                            if missing <= 0:
                                return
                        await self._load_one(symbol, tf, req_limit)
                except Exception as exc:
                    self._rest_errors += 1
                    logger.warning("CCXT prime %s %s failed: %s", symbol, tf, exc)

        await asyncio.gather(*(load(s, tf) for tf in (*TIMEFRAME_MS, "oi") for s in symbols))
        spot_sem = asyncio.Semaphore(6)

        async def seed_spot(symbol: str) -> None:
            spot_code = self.spot_market_symbols.get(symbol)
            if not spot_code:
                return
            async with spot_sem:
                await self._seed_spot_cvd_from_1m(symbol, spot_code, as_of_ms=now_ms())

        await asyncio.gather(*(seed_spot(s) for s in symbols), return_exceptions=True)
        end_ms = now_ms()
        for symbol in symbols:
            self._seed_futures_cvd_from_closed_1m(symbol, as_of_ms=end_ms)
            if symbol not in self._minute_baselines:
                bars = self.store.candles(symbol, "1m", as_of_ms=end_ms, max_items=60,
                                          require_taker_buy_quote=True)
                if bars:
                    history = deque(bars[-60:], maxlen=60)
                    baseline = MinuteBaseline.from_bars(tuple(history))
                    if baseline is not None:
                        self._minute_history[symbol] = history
                        self._minute_baselines[symbol] = baseline
        self._core_warming.difference_update(symbols)
        self._prime_done.set()

    def resolve_symbol(self, symbol: str) -> str:
        clean = symbol.upper().replace("/", "").replace(":USDT", "").replace("-", "").strip()
        if clean and not clean.endswith("USDT"):
            clean = f"{clean}USDT"
        instruments = self.transport.instruments.get(BINANCE, {}) if self.transport else {}
        if clean in instruments:
            return clean
        for prefix in ("1000", "1000000"):
            prefixed = f"{prefix}{clean}"
            if prefixed in instruments:
                return prefixed
        raise ValueError(f"Пара {clean} не найдена на Binance USD-M Futures")

    def needs_on_demand_refresh(self, symbol: str, *, as_of_ms: int) -> bool:
        if symbol not in self.store.symbols or self.store.asset_metadata(symbol) is None:
            return True
        for tf in ("15m", "1h", "4h"):
            bars = self.store.candles(symbol, tf, as_of_ms=as_of_ms, max_items=14)
            if len(bars) < 14 or as_of_ms - bars[-1].ts_ms >= 2 * TIMEFRAME_MS[tf]:
                return True
        age = as_of_ms - self._on_demand_at.get(symbol, 0)
        if symbol not in self.symbols and age > 45_000:
            return True
        if symbol in self.symbols and self.store.latest_book(symbol, as_of_ms=as_of_ms) is None and age > 45_000:
            return True
        return False

    async def on_demand_rest(self, symbol: str, *, limit: int = 499) -> MarketSnapshot:
        symbol = self.resolve_symbol(symbol)
        task = self._on_demand_tasks.get(symbol)
        if task is None:
            task = asyncio.create_task(self._fetch_on_demand(symbol, limit=limit))
            self._on_demand_tasks[symbol] = task
            task.add_done_callback(lambda done: self._finish_on_demand(symbol, done))
        return await asyncio.shield(task)

    def _finish_on_demand(self, symbol: str, task: asyncio.Task[MarketSnapshot]) -> None:
        if self._on_demand_tasks.get(symbol) is task:
            del self._on_demand_tasks[symbol]
        if not task.cancelled():
            task.exception()

    async def _fetch_on_demand(self, symbol: str, *, limit: int = 499) -> MarketSnapshot:
        tfs = tuple(TIMEFRAME_MS)
        kline_results = await asyncio.gather(
            *(self._load_one(symbol, tf, limit, interactive=True) for tf in tfs),
            return_exceptions=True,
        )
        stamp = now_ms()
        core = {tf: self.store.candles(symbol, tf, as_of_ms=stamp, max_items=14)
                for tf in ("15m", "1h", "4h")}
        core_ok = all(
            len(bars) >= 14 and 0 <= stamp - bars[-1].ts_ms - TIMEFRAME_MS[tf] < TIMEFRAME_MS[tf]
            for tf, bars in core.items()
        )
        if not core_ok:
            fallback = await self._load_secondary_ohlcv(symbol, limit=min(limit, 300))
            if fallback is not None:
                return fallback
            errors = [res for res in kline_results if isinstance(res, Exception)]
            diag = {tf: (len(b), stamp - b[-1].ts_ms - TIMEFRAME_MS[tf] if b else None) for tf, b in core.items()}
            raise RuntimeError(f"Не удалось получить свежие 15m, 1h и 4h свечи: {diag} errs={[repr(e) for e in errors[:2]]}") from (
                errors[0] if errors else None
            )

        has_spot = symbol in self.spot_symbols
        spot_code: str | None = None
        if not has_spot and self.transport._spot is not None:
            spot_client = self.transport._spot
            candidate = f"{spot_client.safe_currency_code(symbol.removesuffix('USDT'))}/USDT"
            if candidate in spot_client.markets:
                has_spot = True
                spot_code = candidate
        metadata = self.store.asset_metadata(symbol)
        ticker_ms, volume = self._minute_quote_24h.get(symbol, (0, None))
        if now_ms() - ticker_ms > 120_000:
            volume = metadata.adv_24h if metadata else None
        self._metadata(symbol, volume, has_spot=has_spot)

        instrument = self.transport.instruments[BINANCE][symbol]
        extras = await asyncio.gather(
            self.transport.rest(BINANCE, "fetch_order_book", instrument.symbol, 20,
                                interactive=True, weight=2),
            self.transport.rest(BINANCE, "fetch_ticker", instrument.symbol,
                                interactive=True, weight=2),
            self._load_oi(symbol, interactive=True),
            return_exceptions=True,
        )
        book_res, ticker_res, oi_res = extras
        if isinstance(book_res, dict) and book_res.get("bids") and book_res.get("asks"):
            bids = tuple(map(tuple, book_res["bids"][:20]))
            asks = tuple(map(tuple, book_res["asks"][:20]))
            self.store.append_book(symbol, book_res.get("timestamp") or now_ms(), bids, asks)
        price = number(ticker_res.get("last")) if isinstance(ticker_res, dict) else None
        if price is not None:
            old = self.store.latest_market(symbol) or (0, None, None, None, None)
            self.store.set_market_values(symbol, ts_ms=now_ms(), price=price,
                                         funding_rate=old[2], ls_global=old[3], top_ratio=old[4])
        if isinstance(oi_res, Exception):
            logger.debug("On-demand OI %s skipped: %s", symbol, oi_res)
        self._seed_futures_cvd_from_closed_1m(symbol, as_of_ms=now_ms())
        if has_spot and spot_code and symbol not in self.symbols:
            await self._seed_spot_cvd_from_1m(symbol, spot_code, as_of_ms=now_ms())
        self._on_demand_at[symbol] = now_ms()
        return self.store.build_snapshot(symbol, as_of_ms=now_ms())

    async def _load_secondary_ohlcv(self, symbol: str, *, limit: int = 300) -> MarketSnapshot | None:
        instrument = self.transport.instruments[BINANCE][symbol]
        candidates = [i for i in self.transport.by_asset.get(instrument.asset, ())
                      if i.venue in ("bybit", "okx", "bingx")]
        for alt in candidates:
            client = self.transport.clients.get(alt.venue)
            if client is None or not client.has.get("fetchOHLCV"):
                continue
            results = await asyncio.gather(
                *(self.transport.rest(alt.venue, "fetch_ohlcv", alt.symbol, tf, None, limit,
                                      interactive=True, weight=2)
                  for tf in TIMEFRAME_MS),
                return_exceptions=True,
            )
            stamp = now_ms()
            store = SnapshotStore((symbol,))
            for tf, rows in zip(TIMEFRAME_MS, results):
                if isinstance(rows, Exception) or not rows:
                    continue
                width = TIMEFRAME_MS[tf]
                for row in rows:
                    try:
                        ts = int(row[0])
                        if ts + width <= stamp:
                            o, h, l, c, v = map(float, row[1:6])
                            scale = instrument.multiplier / alt.multiplier
                            store.append_candle(symbol, tf, Candle(
                                ts, o * scale, h * scale, l * scale, c * scale, v / scale,
                            ))
                    except (IndexError, TypeError, ValueError):
                        continue
            snapshot = store.build_snapshot(symbol, as_of_ms=stamp)
            if snapshot.price and all(
                len(bars or ()) >= 14 and 0 <= stamp - bars[-1].ts_ms - TIMEFRAME_MS[tf] < TIMEFRAME_MS[tf]
                for tf, bars in (("15m", snapshot.candles_15m), ("1h", snapshot.candles_1h),
                                 ("4h", snapshot.candles_4h))
            ):
                logger.info("On-demand %s chart loaded via %s", symbol, alt.venue)
                return replace(snapshot, source_venue=alt.venue)
        return None

    async def _seed_spot_cvd_from_1m(self, symbol: str, spot_code: str, *, as_of_ms: int) -> None:
        spot = self.transport._spot
        if spot is None:
            return
        try:
            market = spot.market(spot_code)
            rows = await spot.public_get_klines({"symbol": market["id"], "interval": "1m", "limit": 240})
        except Exception as exc:
            logger.debug("Spot 1m seed %s failed: %s", symbol, exc)
            return
        if symbol in self._spot_seed_cutoffs:
            return
        cumulative = turnover = 0.0
        cutoff = 0
        for row in rows or ():
            try:
                close_ts = int(row[6]) + 1
                quote, buy = float(row[7]), float(row[10])
            except (IndexError, TypeError, ValueError):
                continue
            if close_ts > as_of_ms or not 0 <= buy <= quote < math.inf:
                continue
            cumulative += 2 * buy - quote
            self.store.append_flow(symbol, close_ts, spot_cvd=cumulative, futures_cvd=None, oi_usd=None)
            turnover += quote
            cutoff = max(cutoff, close_ts)
        if cutoff:
            self._spot_seed_cutoffs[symbol] = cutoff
            pending = self._unseeded_spot_minutes.pop(symbol, {})
            for minute, (delta, quote) in pending.items():
                if minute >= cutoff:
                    cumulative += delta
                    turnover += quote
            self._spot_cvd[symbol] = cumulative
            self._spot_turnover[symbol] = turnover

    def _on_minute_update(self, row, event_ms):
        symbol = row["s"]
        if symbol not in self.minute_symbols:
            return
        opened = int(row["t"])
        closed = row.get("x") is True
        history = self._minute_history.get(symbol, ())
        if history and history[-1].ts_ms >= opened:
            return
        received = now_ms()
        stamp = opened + 60_000 if closed else int(event_ms or received)
        base = self._minute_baselines.get(symbol)
        # Most open-candle updates cannot meet even the turnover gate.
        if not closed and (not base or base.end_ms != opened or
                           float(row["q"]) < max(10_000, 8 * base.turnover)):
            return
        candle = Candle(opened, *(float(row[k]) for k in ("o", "h", "l", "c", "v", "q", "Q")))
        candidates = []
        if base and base.end_ms == opened and 0 <= received - stamp < 60_000:
            def enqueue(candidate):
                opens = {bar.ts_ms: bar.open for bar in tuple(history)[-14:]}
                opens[opened] = candle.open
                prices = [opens.get(opened - (minutes - 1) * 60_000) for minutes in (1, 5, 15)]
                dp1, dp5, dp15 = [(candle.close / price - 1) * 100 if price else None for price in prices]
                ticker_ms, quote_24h = self._minute_quote_24h.get(symbol, (0, None))
                impulse_bars = (*tuple(history)[-14:], candle) if candidate.kind.startswith("CREEPING_") else (candle,)
                candidate = replace(
                    candidate, quote_1m=candle.quote_volume,
                    quote_24h=quote_24h if received - ticker_ms <= 120_000 else None,
                    trades=int(row["n"]) if row.get("n") is not None else None,
                    dp1=dp1, dp5=dp5, dp15=dp15,
                    high=max(bar.high for bar in impulse_bars), low=min(bar.low for bar in impulse_bars),
                )
                reason = liquidity_rejection(asdict(candidate), self.minute_alert_config)
                key = symbol, candidate.direction, candidate.kind, closed, reason
                if self._minute_seen.get(key) != opened:
                    self._minute_seen[key] = opened
                    if closed and candidate.kind == "BREAKOUT" and symbol not in self.symbols:
                        self.store.merge_candles(symbol, "1m", (candle,))
                    candidates.append((candidate, reason))

            event = base.evaluate(symbol, candle, stamp, closed)
            if closed:
                btc_hist = self._minute_history.get("BTCUSDT")
                btc_ret15 = None
                if btc_hist and len(btc_hist) >= 15 and btc_hist[-15].open > 0:
                    btc_window = tuple(b for b in btc_hist if opened - 15 * 60_000 <= b.ts_ms < opened)
                    if len(btc_window) == 15 and btc_window[0].open > 0:
                        btc_ret15 = btc_window[-1].close / btc_window[0].open - 1.0
                creep = detect_creeping_impulse(
                    symbol, self._minute_history.get(symbol, ()), candle, stamp, base.turnover,
                    btc_return_15m=btc_ret15,
                )
                if creep is not None:
                    enqueue(creep)
            if event:
                enqueue(event)
        if closed or candidates:
            atr = wilder_atr(tuple(history)) if closed and candidates else None
            self.queue_drops_total += put_drop_oldest(self.minute_events, (symbol, candle, closed, candidates, received, now_ms(), atr))
        if closed:
            history = self._minute_history.setdefault(symbol, deque(maxlen=60))
            if history and history[-1].ts_ms >= opened:
                return
            if history and history[-1].ts_ms + 60_000 != opened:
                self.minute_counts["gaps"] += 1
                self._queue_minute_gap(symbol, history[-1].ts_ms + MINUTE_MS, opened)
            history.append(candle)
            window = tuple(b for b in history if opened - b.ts_ms <= 65 * 60_000)
            baseline = MinuteBaseline.from_bars(window)
            if not baseline and symbol in self.symbols and len(history) < 60:
                prior = self.store.candles(symbol, "1m", as_of_ms=opened, max_items=59)
                baseline = MinuteBaseline.from_bars((*prior, candle))
                if baseline:
                    history.clear()
                    history.extend((*prior, candle))
            if baseline:
                self._minute_baselines[symbol] = baseline
            else:
                self._minute_baselines.pop(symbol, None)
            self.minute_counts["closed"] += 1

    async def _warm_minute_history(self, symbols):
        try:
            await asyncio.wait_for(self._prime_done.wait(), timeout=45.0)
        except asyncio.TimeoutError:
            pass
        sem = asyncio.Semaphore(6)

        async def warm_one(symbol: str) -> None:
            if self._stop.is_set() or symbol in self._minute_baselines:
                return
            async with sem:
                try:
                    rows = await self.transport.binance_klines(symbol, "1m", 64)
                    cutoff = now_ms()
                    bars = {int(r[0]): Candle(int(r[0]), *map(float, r[1:6]), float(r[7]), float(r[10]))
                            for r in rows if int(r[0]) + 60_000 <= cutoff}
                    bars.update({b.ts_ms: b for b in self._minute_history.get(symbol, ())})
                    history = deque((bars[t] for t in sorted(bars)[-60:]), maxlen=60)
                    baseline = MinuteBaseline.from_bars(tuple(history))
                    if baseline:
                        self._minute_history[symbol] = history
                        self._minute_baselines[symbol] = baseline
                except Exception as exc:
                    self.minute_counts["warm_errors"] += 1
                    logger.warning("Minute warmup %s: %s", symbol, type(exc).__name__)
                await asyncio.sleep(0.08)

        for _pass in range(2):
            pending = [s for s in symbols if s not in self._minute_baselines]
            if not pending or self._stop.is_set():
                return
            await asyncio.gather(*(warm_one(s) for s in pending))
            if _pass == 0 and any(s not in self._minute_baselines for s in symbols):
                await asyncio.sleep(30)

    def prune_hot(self) -> None:
        stamp = time.monotonic()
        for symbol, expiry in tuple(self.hot_symbols.items()):
            if expiry <= stamp:
                del self.hot_symbols[symbol]

    def promote_hot(self, symbol: str, *, ttl_sec: float = CORE_ROTATION_SECONDS) -> bool:
        self.prune_hot()
        ticker_ms, turnover = self._minute_quote_24h.get(symbol, (0, None))
        if (symbol in self.symbols or symbol not in self.minute_symbols
                or now_ms() - ticker_ms > 120_000 or (turnover or 0) < MIN_RADAR_TURNOVER):
            return False
        if symbol in self.hot_symbols:
            self.hot_symbols[symbol] = time.monotonic() + ttl_sec
            return False
        if len(self.hot_symbols) >= HOT_CAPACITY:
            return False
        self.hot_symbols[symbol] = time.monotonic() + ttl_sec
        return True

    def universe_status(self, symbol: str | None = None) -> dict:
        stamp = time.monotonic()
        hot = tuple(sorted(name for name, expiry in self.hot_symbols.items() if expiry > stamp))
        return {
            "course_core_count": len(self.symbols), "course_core": self.symbols,
            "pump_dump_radar_count": len(self.minute_symbols), "pump_dump_radar": tuple(sorted(self.minute_symbols)),
            "hot_tracked_count": len(hot), "hot_tracked": hot,
            "symbol_contour": ("COURSE_CORE" if symbol in self.symbols else "HOT_RADAR" if symbol in hot
                               else "PUMP_DUMP_RADAR" if symbol in self.minute_symbols else None),
        }

    def minute_status(self):
        cutoff = now_ms() - 75_000
        return {"subscribed": len(self.minute_symbols),
                "ready": sum(b.end_ms >= cutoff for b in self._minute_baselines.values()),
                "hot": len(self.hot_symbols),
                "queue": self.minute_events.qsize(), "pending_gap_symbols": len(self._minute_gaps) + int(
                    self._gap_inflight is not None and self._gap_inflight not in self._minute_gaps
                ), **self.minute_counts}

    def _on_firehose_kline(self, row: dict, event_ms: int | None) -> None:
        self._messages += 1
        if row.get("x") is True:
            stamp = int(row["t"])
            symbol = row["s"]
            previous = self.store.latest_candle(symbol, "1m", as_of_ms=stamp, require_taker_buy_quote=False)
            if previous is not None and stamp - previous.ts_ms > MINUTE_MS:
                self._queue_minute_gap(symbol, previous.ts_ms + MINUTE_MS, stamp)
            self._on_closed_candle(row)
        else:
            self._on_live_candle(row)
        self._observe_minute(row, event_ms)

    def _observe_minute(self, row: dict, event_ms: int | None) -> None:
        try:
            self._on_minute_update(row, event_ms)
        except Exception:
            self.minute_counts["minute_processing_errors"] += 1
            count = self.minute_counts["minute_processing_errors"]
            if count & (count - 1) == 0:
                logger.exception("Minute analytics failed for %s at %s (%d)", row["s"], row["t"], count)
            if row.get("x") is True:
                stamp = int(row["t"])
                self._queue_minute_gap(row["s"], stamp, stamp + MINUTE_MS)

    def _on_live_candle(self, row: dict) -> None:
        symbol, timeframe = row.get("s"), row.get("i")
        if not symbol or timeframe not in TIMEFRAME_MS:
            return
        if symbol in self.symbols or symbol in self._on_demand_at or symbol in self.hot_symbols or timeframe == "1m":
            try:
                live = Candle(
                    int(row["t"]), *(float(row[k]) for k in ("o", "h", "l", "c", "v", "q", "Q")))
            except (KeyError, TypeError, ValueError):
                return
            self._live_candles[(symbol, timeframe)] = live
            if timeframe == "1m" and (symbol in self.symbols or symbol in self.hot_symbols):
                self.store.set_live_minute(symbol, live, observed_ms=now_ms())
                for tf in ("5m", "15m", "1h", "4h"):
                    width = TIMEFRAME_MS[tf]
                    bucket_ts = (live.ts_ms // width) * width
                    prior = tuple(b for b in self.store.candles(
                        symbol, "1m", as_of_ms=live.ts_ms, max_items=width // MINUTE_MS,
                        require_taker_buy_quote=False) if b.ts_ms >= bucket_ts)
                    bars = (*prior, live)
                    quote = sum(b.quote_volume for b in bars) if all(b.quote_volume is not None for b in bars) else None
                    buy = sum(b.taker_buy_quote for b in bars) if all(b.taker_buy_quote is not None for b in bars) else None
                    self._live_candles[(symbol, tf)] = Candle(
                        bucket_ts, bars[0].open, max(b.high for b in bars), min(b.low for b in bars),
                        live.close, sum(b.volume for b in bars), quote, buy,
                    )

    def live_candle(self, symbol: str, timeframe: str) -> Candle | None:
        if timeframe == "1d":
            return self.store.build_snapshot(symbol, as_of_ms=now_ms()).live_candle_1d
        candle = self._live_candles.get((symbol, timeframe))
        if candle is None:
            return None
        width = TIMEFRAME_MS.get(timeframe)
        if width is None or now_ms() >= candle.ts_ms + width:
            return None
        return candle

    def restore_breakout_candle(self, symbol: str, close_ms: int) -> None:
        opened = close_ms // MINUTE_MS * MINUTE_MS - MINUTE_MS
        bars = tuple(b for b in self._minute_history.get(symbol, ()) if b.ts_ms >= opened)
        if bars and bars[0].ts_ms == opened:
            self.store.merge_candles(symbol, "1m", bars)

    def _publish_structure_close(self, symbol: str, timeframe: str, close_ms: int) -> None:
        self.queue_drops_total += put_drop_oldest(self.structure_closes, symbol)
        if timeframe == "15m":
            self.queue_drops_total += put_drop_oldest(self.phase_closes, (symbol, close_ms))

    def _on_closed_candle(self, row: dict) -> None:
        symbol, timeframe = row["s"], row["i"]
        if (symbol in self.symbols or symbol in self.hot_symbols) and timeframe in TIMEFRAME_MS:
            ts = int(row["t"])
            candle = Candle(ts, *(float(row[k]) for k in ("o", "h", "l", "c", "v", "q", "Q")))
            inserted = self.store.append_candle(symbol, timeframe, candle)
            live = self._live_candles.get((symbol, timeframe))
            if live is not None and live.ts_ms <= ts:
                self._live_candles.pop((symbol, timeframe), None)
            if timeframe == "1m" and inserted:
                rolled = self.store.rollup_from_1m(symbol, candle)
                close_ms = ts + MINUTE_MS
                for tf in rolled:
                    r_live = self._live_candles.get((symbol, tf))
                    if r_live is not None and r_live.ts_ms <= ts:
                        self._live_candles.pop((symbol, tf), None)
                    if tf == "15m":
                        self.queue_drops_total += put_drop_oldest(self.phase_closes, (symbol, close_ms))
                if rolled:
                    self.queue_drops_total += put_drop_oldest(self.structure_closes, symbol)
            elif inserted and timeframe != "1m":
                self._publish_structure_close(symbol, timeframe, ts + TIMEFRAME_MS[timeframe])

    async def _hot_refresh_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=35.0)
                return
            except asyncio.TimeoutError:
                pass
            self.prune_hot()
            active = [s for s in self.hot_symbols if s not in self.symbols]
            for symbol in active:
                if self._stop.is_set():
                    return
                instrument = self.transport.instruments.get(BINANCE, {}).get(symbol)
                if instrument is None:
                    continue
                try:
                    book_res = await self.transport.rest(
                        BINANCE, "fetch_order_book", instrument.symbol, 20, weight=2,
                    )
                    if isinstance(book_res, dict) and book_res.get("bids") and book_res.get("asks"):
                        self.store.append_book(
                            symbol, book_res.get("timestamp") or now_ms(),
                            tuple(map(tuple, book_res["bids"][:20])),
                            tuple(map(tuple, book_res["asks"][:20])),
                        )
                except Exception as exc:
                    logger.debug("Hot refresh %s skipped: %s", symbol, exc)
                await asyncio.sleep(0.15)

    def _queue_minute_gap(self, symbol: str, start_ms: int, end_ms: int) -> None:
        previous = self._minute_gaps.get(symbol)
        if previous:
            start_ms, end_ms = min(start_ms, previous[0]), max(end_ms, previous[1])
        self._minute_gaps[symbol] = (start_ms, end_ms)
        self._gap_pending.set()

    async def _repair_minute_gap(self, symbol: str, start_ms: int, end_ms: int) -> int:
        tracked = symbol in self.symbols or symbol in self.hot_symbols
        if not tracked:
            # Other subscriptions only need their rolling minute alert history.
            start_ms = max(start_ms, now_ms() // MINUTE_MS * MINUTE_MS - 60 * MINUTE_MS)
        if start_ms >= end_ms:
            return end_ms
        chunk_end = min(end_ms, start_ms + 99 * MINUTE_MS)
        rows = await self.transport.binance_klines(
            symbol, "1m", limit=(chunk_end - start_ms) // MINUTE_MS, start_ms=start_ms, end_ms=chunk_end,
        )
        by_stamp = {
            bar.ts_ms: bar for bar in self._ingest_klines(symbol, "1m", rows, as_of_ms=chunk_end, install=False)
            if start_ms <= bar.ts_ms < chunk_end and bar.ts_ms % MINUTE_MS == 0
            and bar.quote_volume is not None and bar.taker_buy_quote is not None
            and 0 <= bar.taker_buy_quote <= bar.quote_volume < math.inf and bar.low > 0 and bar.volume >= 0
        }
        recovered = tuple(by_stamp[ts] for ts in sorted(by_stamp))
        if tracked and recovered:
            self.store.merge_candles(symbol, "1m", recovered)
            if self.on_recovered_candles is not None:
                await self.on_recovered_candles(symbol, "1m", recovered)
            for tf, group in self.store.repair_rollups_from_1m(symbol, recovered, as_of_ms=now_ms()).items():
                if self.on_recovered_candles is not None:
                    await self.on_recovered_candles(symbol, tf, group)
                for bar in group:
                    self._publish_structure_close(symbol, tf, bar.ts_ms + TIMEFRAME_MS[tf])
        merged = dict(by_stamp)
        if tracked:
            merged.update({bar.ts_ms: bar for bar in self.store.candles(
                symbol, "1m", as_of_ms=now_ms(), max_items=60,
            )})
        merged.update({bar.ts_ms: bar for bar in self._minute_history.get(symbol, ())})
        history = deque((merged[ts] for ts in sorted(merged)[-60:]), maxlen=60)
        if history:
            self._minute_history[symbol] = history
            baseline = MinuteBaseline.from_bars(tuple(history))
            if baseline is not None:
                self._minute_baselines[symbol] = baseline
            else:
                self._minute_baselines.pop(symbol, None)
        first_missing = next((ts for ts in range(start_ms, chunk_end, MINUTE_MS) if ts not in by_stamp), chunk_end)
        if first_missing < chunk_end:
            self.minute_counts["gap_partial_responses"] += 1
        self.minute_counts["gap_rest_candles"] += len(recovered)
        return first_missing

    async def _gap_recovery_loop(self) -> None:
        retries: dict[str, tuple[float, int]] = {}
        while not self._stop.is_set():
            self._gap_pending.clear()
            clock = time.monotonic()
            symbol = next((s for s in self._minute_gaps if retries.get(s, (0, 0))[0] <= clock), None)
            if symbol is None:
                delay = min((retries[s][0] - clock for s in self._minute_gaps), default=None)
                try:
                    await asyncio.wait_for(self._gap_pending.wait(), timeout=delay)
                except TimeoutError:
                    pass
                continue
            start, end = self._minute_gaps.pop(symbol)
            self._gap_inflight = symbol
            try:
                advanced = await self._repair_minute_gap(symbol, start, end)
            except Exception as exc:
                self._rest_errors += 1
                self.minute_counts["gap_retry_errors"] += 1
                logger.warning("1m gap recovery failed for %s: %s", symbol, exc)
                advanced = start
            finally:
                self._gap_inflight = None
            if advanced < end:
                count = retries.get(symbol, (0, 0))[1] + 1 if advanced <= start else 0
                retries[symbol] = (time.monotonic() + min(60, 2 ** min(count, 6)) if count else 0, count)
                self._queue_minute_gap(symbol, advanced, end)
            else:
                retries.pop(symbol, None)
                self.minute_counts["gaps_recovered"] += 1
            await asyncio.sleep(0.05)

    def _seed_futures_cvd_from_closed_1m(self, symbol: str, *, as_of_ms: int) -> int:
        """Seed causal Futures CVD history from closed REST candles before WS deltas."""
        bars = self.store.candles(symbol, "1m", as_of_ms=as_of_ms, max_items=500,
                                  require_taker_buy_quote=True)
        if not bars:
            return 0
        cutoff = bars[-1].ts_ms + TIMEFRAME_MS["1m"]
        if symbol in self._cvd_seed_cutoffs:
            return 0
        pending = self._unseeded_trade_minutes.pop(symbol, {})
        live_delta = sum(delta for minute, delta in pending.items() if minute >= cutoff)
        self._cvd_seed_cutoffs[symbol] = cutoff
        cumulative = 0.0
        written = 0
        for candle in bars:
            if candle.quote_volume is None or candle.taker_buy_quote is None:
                continue
            delta = 2.0 * candle.taker_buy_quote - candle.quote_volume
            if not math.isfinite(delta):
                continue
            cumulative += delta
            close_ts_ms = candle.ts_ms + TIMEFRAME_MS["1m"]
            if close_ts_ms <= as_of_ms:
                self.store.append_flow(symbol, close_ts_ms, spot_cvd=None,
                                       futures_cvd=cumulative, oi_usd=None)
                written += 1
        if written:
            self._futures_cvd[symbol] = cumulative + live_delta
            if live_delta != 0.0:
                self.store.append_flow(symbol, as_of_ms, spot_cvd=None,
                                       futures_cvd=self._futures_cvd[symbol], oi_usd=None)
        return written

    async def stop(self) -> None:
        self._stop.set()

    async def _watch(self, venue, kind, key, method, args, consume):
        delay = 1.0
        while not self._stop.is_set():
            try:
                result = await method(*args)
                self._stream_keys.add(key)
                self._stream_updates[key] = now_ms()
                self.received[venue, kind] += 1
                self._messages += 1
                consume(result)
                delay = 1.0
            except asyncio.CancelledError:
                self._stream_keys.discard(key)
                raise
            except Exception as exc:
                self._stream_errors += 1
                self._reconnects += 1
                self._stream_keys.discard(key)
                logger.warning("CCXT %s %s failed (%s): %s", venue, kind, type(exc).__name__, str(exc)[:180])
                await asyncio.sleep(delay)
                delay = min(30, delay * 2)

    def _trades(self, venue, rows, names):
        for row in rows:
            symbol = names.get(row.get("symbol"))
            stamp = row.get("timestamp")
            side, value = row.get("side"), number(row.get("cost"))
            if value is None:
                price, amount = number(row.get("price")), number(row.get("amount"))
                value = price * amount if price is not None and amount is not None else None
            if not symbol or stamp is None or value is None or side not in {"buy", "sell"}:
                continue
            key = venue, symbol
            last, seen = self._trade_cursors.get(key, (0, set()))
            identity = row.get("id") or (side, row.get("price"), row.get("amount"))
            if stamp < last or (stamp == last and identity in seen):
                continue
            if stamp > last:
                seen = set()
            seen.add(identity)
            self._trade_cursors[key] = (stamp, seen)
            self._latest_ws_delay = max(0, now_ms() - stamp)
            if venue == BINANCE:
                self.last_binance_trade_ms = max(self.last_binance_trade_ms or 0, stamp)
            totals = self._spot_cvd if venue == "binance-spot" else self._futures_cvd
            signed = value if side == "buy" else -value
            if venue == BINANCE:
                cutoff = self._cvd_seed_cutoffs.get(symbol)
                if cutoff is not None and stamp < cutoff:
                    continue
                if cutoff is None:
                    pending = self._unseeded_trade_minutes.setdefault(symbol, {})
                    minute = stamp // 60_000 * 60_000
                    pending[minute] = pending.get(minute, 0.0) + signed
                    if len(pending) > 120:
                        del pending[min(pending)]
            if venue == "binance-spot":
                cutoff = self._spot_seed_cutoffs.get(symbol)
                if cutoff is not None and stamp < cutoff:
                    continue
                if cutoff is None:
                    pending = self._unseeded_spot_minutes.setdefault(symbol, {})
                    minute = stamp // 60_000 * 60_000
                    delta, quote = pending.get(minute, (0., 0.))
                    pending[minute] = delta + signed, quote + value
                    if len(pending) > 120:
                        del pending[min(pending)]
                    continue
            totals[symbol] = totals.get(symbol, 0.0) + signed
            if venue == "binance-spot":
                self._spot_turnover[symbol] = self._spot_turnover.get(symbol, 0.0) + value
                self._spot_cvd_trade_ts[symbol] = max(self._spot_cvd_trade_ts.get(symbol, 0), stamp)
            elif venue == BINANCE:
                self._futures_cvd_trade_ts[symbol] = max(self._futures_cvd_trade_ts.get(symbol, 0), stamp)

    def _book(self, venue, book, names):
        name = names.get(book.get("symbol"))
        if not name:
            return
        key = venue, name
        current = time.monotonic()
        if current - self._last_book.get(key, 0) < 0.35:
            return
        self._last_book[key] = current
        bids, asks = tuple(map(tuple, book["bids"][:20])), tuple(map(tuple, book["asks"][:20]))
        stamp = book.get("timestamp") or now_ms()
        if venue == BINANCE:
            self.store.append_book(name, stamp, bids, asks)
        else:
            self._secondary_market[venue, name, "book"] = {"ts_ms": stamp, "bids": bids, "asks": asks}

    def _on_global_tickers(self, rows: list[dict]) -> None:
        stamp = now_ms()
        for row in rows:
            name = row.get("s")
            quote = number(row.get("q"))
            if name in self.minute_symbols and quote is not None:
                self._minute_quote_24h[name] = (stamp, quote)
                move = number(row.get("P"))
                if move is not None:
                    self._move_24h[name] = move
            if not name or (name not in self.symbols and name not in self.hot_symbols):
                continue
            price = number(row.get("c"))
            if price is not None:
                self._ticker_updates[name] = stamp
                old = self.store.latest_market(name) or (0, None, None, None, None)
                self.store.set_market_values(name, ts_ms=stamp, price=price,
                                             funding_rate=old[2], ls_global=old[3], top_ratio=old[4])

    def breakout_mark_index(self, symbol: str, as_of_ms: int) -> dict | None:
        item = self._mark_index.get(symbol)
        if item is None or not 0 <= as_of_ms - item[0] <= 15_000:
            return None
        stamp, mark, index = item
        return {"ts_ms": stamp, "mark": mark, "index": index}

    def _on_global_marks(self, rows: list[dict]) -> None:
        stamp = now_ms()
        for row in rows:
            name = row.get("s")
            if not name or (name not in self.symbols and name not in self.hot_symbols):
                continue
            funding = number(row.get("r"))
            mark, index = number(row.get("p")), number(row.get("i"))
            if mark is not None and index is not None and mark > 0 and index > 0:
                self._mark_index[name] = (stamp, mark, index)
            if funding is not None:
                old = self.store.latest_market(name) or (0, None, None, None, None)
                self.store.set_market_values(
                    name, ts_ms=stamp,
                    price=None, update_last=False,
                    funding_rate=funding, ls_global=old[3], top_ratio=old[4],
                )

    def _tickers(self, rows, names):
        for symbol, row in rows.items():
            name = names.get(symbol)
            price = number(row.get("last"))
            if name and price is not None:
                self._ticker_updates[name] = now_ms()
                old = self.store.latest_market(name) or (0, None, None, None, None)
                self.store.set_market_values(name, ts_ms=now_ms(), price=price,
                                             funding_rate=old[2], ls_global=old[3], top_ratio=old[4])

    def _liquidations(self, venue, rows, names):
        for event in self.transport.new_liquidations(venue, rows):
            name = names.get(event.instrument.symbol)
            if name:
                market = self.transport.instruments[BINANCE][name]
                price = event.price / event.instrument.multiplier * market.multiplier
                self.store.append_liquidation(name, ts_ms=event.ts_ms, price=price,
                                              notional_usd=event.notional_usd, side=event.side, venue=venue)
                self.received[venue, "liquidation_events"] += 1

    async def _poll_derivatives(self, venue, instruments, names):
        limit = asyncio.Semaphore(8)
        while not self._stop.is_set():
            cycle_start = time.monotonic()
            try:
                rates = await self.transport.rest(venue, "fetch_funding_rates", weight=10)
            except Exception as exc:
                rates = {}
                self._rest_errors += 1
                logger.warning("CCXT %s funding failed: %s", venue, str(exc)[:180])
            rates_observed_at = now_ms()
            intervals = None
            bulk_oi = None
            try:
                if venue == BINANCE:
                    intervals = await self.transport.rest(venue, "fetch_funding_intervals")
                if venue in {"hyperliquid", "okx"}:
                    bulk_oi = await self.transport.rest(
                        venue, "fetch_open_interests", [i.symbol for i in instruments], weight=20)
            except Exception as exc:
                self._rest_errors += 1
                logger.warning("CCXT %s derivatives metadata failed: %s", venue, str(exc)[:180])
            async def fetch_oi(instrument):
                async with limit:
                    try:
                        return await self._live_alert_oi(instrument.native_id, interactive=False)
                    except Exception as exc:
                        return exc

            live_oi = {}
            if venue == BINANCE:
                points = await asyncio.gather(*(fetch_oi(i) for i in instruments))
                live_oi = dict(zip(instruments, points))
                self.binance_oi_cycle_ms = round((time.monotonic() - cycle_start) * 1000)

            async def publish(instrument):
                try:
                    rate = rates.get(instrument.symbol, {})
                    if venue == "bybit":
                        # fetchFundingRates uses the current V5 tickers, while
                        # fetchOpenInterest is backed by historical OI buckets.
                        raw = rate.get("info") or {}
                        row = {"openInterestValue": raw.get("openInterestValue"),
                               "openInterestAmount": raw.get("openInterest"),
                               "timestamp": rate.get("timestamp") or rates_observed_at}
                    elif venue == BINANCE:
                        point = live_oi[instrument]
                        if isinstance(point, Exception):
                            raise point
                        stamp, qty = point
                        row = {"openInterestAmount": qty, "timestamp": stamp}
                    elif bulk_oi is None:
                        row = await self.transport.rest(venue, "fetch_open_interest", instrument.symbol)
                    else:
                        row = bulk_oi.get(instrument.symbol, {})
                    oi = number(row.get("openInterestValue"))
                    if oi is None:
                        amount = number(row.get("openInterestAmount"))
                        mark = number(rate.get("markPrice"))
                        if amount is not None and mark is not None:
                            oi = amount * mark
                    stamp = row.get("timestamp") or now_ms()
                    hours = funding_hours(rate)
                    if venue == BINANCE and hours is None and intervals is not None:
                        hours = funding_hours(intervals.get(instrument.symbol, {}))
                        if hours is None and instrument.symbol not in intervals:
                            hours = 8.0
                    next_funding = number((rate.get("info") or {}).get("nextFundingTime"))
                    if not next_funding:
                        next_funding = number(rate.get("nextFundingTimestamp"))
                    point = DerivativePoint(stamp, oi, number(rate.get("fundingRate")), hours,
                                            rates_observed_at if rate else None,
                                            int(next_funding) if next_funding else None)
                    self.transport.record_derivative(instrument, point)
                    name = names[instrument.symbol]
                    self._publish_derivatives(name, instrument.asset)
                    self.received[venue, "oi"] += oi is not None
                    self.received[venue, "funding"] += point.funding_rate is not None
                    if venue != BINANCE:
                        deriv = self.store.derivatives(name, as_of_ms=now_ms())
                        if deriv and deriv.get("oi_usd") is not None:
                            self.store.append_flow(name, now_ms(), spot_cvd=None, futures_cvd=None, oi_usd=deriv["oi_usd"])
                    if venue == BINANCE:
                        amount = number((row.get("info") or {}).get("openInterest"))
                        if amount is None:
                            amount = number(row.get("openInterestAmount"))
                        self._append_binance_oi_qty(name, stamp, amount)
                        if oi is not None:
                            self.store.append_oi(name, stamp, oi)
                        self.store.set_market_values(
                            name, ts_ms=now_ms(), price=None, update_last=False,
                            funding_rate=point.funding_rate, ls_global=None, top_ratio=None)
                except Exception as exc:
                    self._rest_errors += 1
                    logger.warning("CCXT %s OI %s failed: %s", venue, instrument.native_id, str(exc)[:180])
            async def bounded_publish(instrument):
                async with limit:
                    await publish(instrument)

            if venue == BINANCE:
                await asyncio.gather(*(bounded_publish(i) for i in instruments))
            else:
                for instrument in instruments:
                    await publish(instrument)
            for symbol in self.symbols:
                stamp = now_ms()
                deriv = self.store.derivatives(symbol, as_of_ms=stamp)
                agg_oi = deriv.get("oi_usd") if deriv else None
                if agg_oi is not None:
                    self.store.append_flow(symbol, stamp, spot_cvd=None, futures_cvd=None, oi_usd=agg_oi)
            await asyncio.sleep(max(0, 60 - (time.monotonic() - cycle_start)))

    def _publish_derivatives(self, symbol, asset):
        now = now_ms()
        baseline = now - 86_400_000
        current = {}
        previous = {}
        for instrument in self.transport.by_asset[asset]:
            series = self.transport.oi_samples.get(instrument)
            if not series:
                continue
            key = instrument.venue
            if key in current:
                continue
            current[key] = series[-1]
            for point in reversed(series):
                if point.ts_ms <= baseline:
                    previous[key] = point
                    break
        oi, change, funding = aggregate_derivatives(
            current, previous, now_ms=now, max_age_ms=300_000, previous_as_of_ms=baseline)
        fresh = {key: point for key, point in current.items()
                 if 0 <= now - point.ts_ms <= 300_000 and point.oi_usd is not None and point.oi_usd > 0}
        funding_venues = [key for key, point in fresh.items()
                          if point.funding_hours and point.funding_rate is not None]
        self.store.set_derivatives(symbol, {
            "as_of_ms": now,
            "oi_venues": sorted(fresh), "funding_venues": sorted(funding_venues),
            "oi_usd": oi, "oi_change_24h_pct": change, "funding_8h": funding,
            "venues": {key: {"ts_ms": point.ts_ms, "oi_usd": point.oi_usd,
                             "funding": point.funding_rate, "funding_hours": point.funding_hours,
                             "funding_observed_at_ms": point.funding_observed_at_ms,
                             "next_funding_ms": point.next_funding_ms}
                       for key, point in current.items()},
        })

    async def _supervise_flow(self) -> None:
        while not self._stop.is_set():
            try:
                await self._flush_flow()
            except Exception:
                logger.exception("Flow sampler failed; retrying")
                await asyncio.sleep(2)

    async def _flush_flow(self):
        while not self._stop.is_set():
            for symbol in self.symbols:
                futures_cvd = self._futures_cvd.get(symbol) if symbol in self._cvd_seed_cutoffs else None
                stamp = now_ms()
                spot_cvd = self._spot_cvd.get(symbol)
                futures_live = self._trade_stream_live(BINANCE, symbol, stamp)
                spot_live = self._trade_stream_live("binance-spot", symbol, stamp)
                self.store.set_flow_cvd_freshness(symbol, spot_live=spot_live, futures_live=futures_live)
                if not futures_live:
                    futures_cvd = None
                if not spot_live:
                    spot_cvd = None
                self.store.append_flow(symbol, stamp, spot_cvd=spot_cvd,
                                       futures_cvd=futures_cvd, oi_usd=None)
                if spot_cvd is not None:
                    self._spot_flow.setdefault(symbol, deque(maxlen=1800)).append(
                        (stamp, spot_cvd, self._spot_turnover.get(symbol, 0.0)))
            await asyncio.sleep(1)

    async def run(self, *, duration_s=None, rotation_interval_s: float = CORE_ROTATION_SECONDS):
        if rotation_interval_s <= 0:
            raise ValueError("rotation_interval_s must be positive")
        self._started = time.monotonic()
        deadline = self._started + duration_s if duration_s is not None else math.inf
        rotate_at = self._started + rotation_interval_s
        added = ()
        while not self._stop.is_set() and time.monotonic() < deadline:
            current = (self.symbols, frozenset(self.minute_symbols), self.spot_market_symbols.copy())
            refresh = asyncio.create_task(self._rotate_universe(rotate_at, current, rotation_interval_s))
            self.transport.catalog_updated.clear()
            streams = asyncio.create_task(self._run_subscriptions(added))
            catalog = asyncio.create_task(self.transport.catalog_updated.wait())
            try:
                done, _ = await asyncio.wait((streams, refresh, catalog), return_when=asyncio.FIRST_COMPLETED,
                                             timeout=max(0, deadline - time.monotonic()) if duration_s is not None else None)
                if streams in done:
                    streams.result()
                if refresh in done:
                    added = refresh.result()
                    rotate_at = time.monotonic() + rotation_interval_s
                elif catalog in done:
                    added = ()
                else:
                    return
            finally:
                for task in (refresh, streams, catalog):
                    task.cancel()
                await asyncio.gather(refresh, streams, catalog, return_exceptions=True)
            clients = (*self.transport.clients.values(), await self.transport.binance_spot())
            await asyncio.gather(*(client.close_ws_clients() for client in clients))
            for client in clients:
                client.orderbooks.clear()
            self._futures_trade_streams.clear()
            self._spot_trade_streams.clear()
            self._stream_keys.clear()
            self._stream_updates.clear()
            self._last_book.clear()
            for symbol in added:
                self._reset_cvd_seed(symbol)

    def _reset_cvd_seed(self, symbol: str) -> None:
        for cache in (self._spot_seed_cutoffs, self._cvd_seed_cutoffs, self._spot_cvd, self._futures_cvd,
                      self._unseeded_spot_minutes, self._unseeded_trade_minutes, self._spot_turnover,
                      self._spot_flow, self._spot_cvd_trade_ts, self._futures_cvd_trade_ts):
            cache.pop(symbol, None)
        for venue in (BINANCE, "binance-spot"):
            self._trade_cursors.pop((venue, symbol), None)
        self.store.reset_cvd(symbol)

    async def _rotate_universe(self, rotate_at, current, interval_s):
        while True:
            await asyncio.sleep(max(0, rotate_at - time.monotonic()))
            try:
                await self.transport.reload_binance_catalog()
                await self.discover_symbols()
            except Exception:
                logger.exception("Universe rotation failed")
                rotate_at = time.monotonic() + 900
                continue
            updated = (self.symbols, frozenset(self.minute_symbols), self.spot_market_symbols)
            added = tuple(symbol for symbol in self.symbols
                          if current[2].get(symbol) != self.spot_market_symbols[symbol])
            removed = tuple(symbol for symbol in current[0] if symbol not in updated[0])
            if added or removed or current[1] != updated[1]:
                logger.info("Universe WS rotation: core added=%s removed=%s radar=%d", added, removed, len(updated[1]))
                return added
            logger.info("Universe rotation checked: unchanged subscriptions, core=%d radar=%d",
                        len(updated[0]), len(updated[1]))
            rotate_at = time.monotonic() + interval_s

    async def _run_subscriptions(self, added):
        jobs = []
        if added:
            jobs.append(asyncio.create_task(self.prime_history(symbols=added)))

        def start(venue, kind, method, args, consume):
            key = f"{venue}:{kind}:{len(jobs)}"
            jobs.append(asyncio.create_task(self._watch(venue, kind, key, method, args, consume)))
            return key

        binance = self.transport.clients[BINANCE]
        binance.on_closed_candle = self._on_closed_candle
        binance.on_live_candle = self._on_live_candle
        binance.on_minute_update = self._observe_minute
        refs = {self.transport.instruments[BINANCE][s].asset: s for s in reversed(self.symbols)}
        try:
            for venue, client in self.transport.clients.items():
                instruments = []
                for asset, ref in refs.items():
                    rows = [i for i in self.transport.by_asset[asset] if i.venue == venue]
                    if venue == BINANCE:
                        rows = [self.transport.instruments[BINANCE][ref]]
                    if len(rows) == 1:
                        instruments.append(rows[0])
                if venue == BINANCE:
                    instruments = [self.transport.instruments[BINANCE][symbol] for symbol in self.symbols]
                    names = {i.symbol: i.native_id for i in instruments}
                else:
                    names = {i.symbol: refs[i.asset] for i in instruments}
                symbols = list(names)
                if not symbols:
                    continue
                jobs.append(asyncio.create_task(self._poll_derivatives(venue, instruments, names)))
                if client.has.get("watchLiquidationsForSymbols"):
                    start(venue, "liquidations", client.watch_liquidations_for_symbols, (symbols,),
                          lambda rows, v=venue, n=names: self._liquidations(v, rows, n))
                elif client.has.get("watchLiquidations"):
                    for symbol in symbols:
                        start(venue, "liquidations", client.watch_liquidations, (symbol,),
                              lambda rows, v=venue, n=names: self._liquidations(v, rows, n))
                if venue == BINANCE:
                    for start_at in range(0, len(symbols), 20):
                        shard = symbols[start_at:start_at + 20]
                        pairs = [[sym, tf] for sym in shard for tf in ("1d", "1w")]
                        start(venue, "candles", client.watch_ohlcv_for_symbols, (pairs,), lambda _: None)
                        trade_key = start(venue, "trades", client.watch_trades_for_symbols, (shard,),
                                           lambda rows, n=names: self._trades(BINANCE, rows, n))
                        self._futures_trade_streams.update((names[code], trade_key) for code in shard)
                        start(venue, "books", client.watch_order_book_for_symbols, (shard, 20, {"watchOrderBookRate": "500"}),
                              lambda book, n=names: self._book(BINANCE, book, n))
                else:
                    # Canary subscriptions bound the cost of four secondary feeds.
                    self._start_secondary(start, venue, client, symbols[:3], names)
            firehose = BinanceMinuteFirehose(
                sorted(self.minute_symbols),
                on_kline=self._on_firehose_kline,
                chunk_size=180,
            )
            global_stream = BinanceGlobalStream(
                on_mark_prices=self._on_global_marks,
                on_tickers=self._on_global_tickers,
            )
            self._direct_streams = (firehose, global_stream)
            jobs.append(asyncio.create_task(firehose.run()))
            jobs.append(asyncio.create_task(global_stream.run()))
            jobs.append(asyncio.create_task(self._gap_recovery_loop()))
            jobs.append(asyncio.create_task(self._hot_refresh_loop()))
            extra = [s for s in self.minute_symbols if s not in self.symbols]
            jobs.append(asyncio.create_task(self._warm_minute_history(extra)))
            spot = await self.transport.binance_spot()
            spot_names = {code: native for native, code in self.spot_market_symbols.items()}
            all_spot = list(spot_names)
            for start_at in range(0, len(all_spot), 20):
                shard = all_spot[start_at:start_at + 20]
                key = start("binance-spot", "trades", spot.watch_trades_for_symbols, (shard,),
                            lambda rows: self._trades("binance-spot", rows, spot_names))
                self._spot_trade_streams.update((spot_names[code], key) for code in shard)
            jobs.append(asyncio.create_task(self._supervise_flow()))
            await self._stop.wait()
        finally:
            for stream in self._direct_streams:
                stream.stop()
                self._direct_reconnects += stream.errors
                self._direct_errors += stream.errors + stream.message_errors
            self._direct_streams = ()
            binance.on_minute_update = None
            binance.on_closed_candle = None
            binance.on_live_candle = None
            for job in jobs:
                job.cancel()
            await asyncio.gather(*jobs, return_exceptions=True)

    def _start_secondary(self, start, venue, client, symbols, names):
        def put(symbol, kind, data):
            if symbol in names:
                self._secondary_market[venue, names[symbol], kind] = data

        if client.has.get("watchOrderBookForSymbols"):
            start(venue, "books", client.watch_order_book_for_symbols, (symbols,),
                  lambda book: self._book(venue, book, names))
        if client.has.get("watchTradesForSymbols"):
            def put_trades(rows):
                for row in rows:
                    put(row.get("symbol"), "trades", row)
            start(venue, "trades", client.watch_trades_for_symbols, (symbols,), put_trades)
        if client.has.get("watchOHLCVForSymbols"):
            def put_candles(rows):
                for symbol, candles in rows.items():
                    put(symbol, "candles", candles)
            start(venue, "candles", client.watch_ohlcv_for_symbols,
                  ([[symbol, "1m"] for symbol in symbols],), put_candles)
        for symbol in symbols:
            if not client.has.get("watchOrderBookForSymbols"):
                start(venue, "books", client.watch_order_book, (symbol,),
                      lambda book: self._book(venue, book, names))
            if not client.has.get("watchTradesForSymbols"):
                start(venue, "trades", client.watch_trades, (symbol,),
                      lambda rows, sym=symbol: put(sym, "trades", rows[-1]) if rows else None)
            if not client.has.get("watchOHLCVForSymbols"):
                start(venue, "candles", client.watch_ohlcv, (symbol, "1m"),
                      lambda rows, sym=symbol: put(sym, "candles", rows))
            start(venue, "ticker", client.watch_ticker, (symbol,),
                  lambda row, sym=symbol: put(sym, "ticker", row))


def funding_hours(rate):
    value = rate.get("interval")
    if isinstance(value, str) and value.endswith("h"):
        return number(value[:-1])
    info = rate.get("info") or {}
    return number(info.get("fundingIntervalHours"))


def number(value):
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def now_ms():
    return time.time_ns() // 1_000_000
