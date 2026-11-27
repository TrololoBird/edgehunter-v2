"""CCXT-backed market ingestion and the Binance strategy snapshot projection."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections import Counter
from dataclasses import dataclass

from core.types import Candle, MarketSnapshot
from data.ccxt_transport import DerivativePoint, MultiExchangeTransport, aggregate_derivatives
from snapshot.store import AssetMetadata, SnapshotStore, TIMEFRAME_MS

logger = logging.getLogger(__name__)
BINANCE = "binanceusdm"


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
                 on_demand: bool = False) -> None:
        self.transport = transport
        self._owns_transport = transport is None
        self.store = SnapshotStore()
        self.top_n = top_n
        self.on_demand = on_demand
        self.symbols: tuple[str, ...] = ()
        self.spot_symbols: tuple[str, ...] = ()
        self.spot_market_symbols: dict[str, str] = {}
        self._stop = asyncio.Event()
        self._futures_cvd: dict[str, float] = {}
        self._spot_cvd: dict[str, float] = {}
        self._messages = 0
        self._stream_errors = 0
        self._rest_errors = 0
        self._reconnects = 0
        self._latest_ws_delay = None
        self._started = None
        self.received: Counter = Counter()
        self._cvd_seed_cutoffs: dict[str, int] = {}
        self._unseeded_trade_minutes: dict[str, dict[int, float]] = {}
        self._invalid_candles = 0
        self._stream_keys: set[str] = set()
        self._trade_cursors: dict[tuple[str, str], tuple[int, set]] = {}
        self._last_book: dict[tuple[str, str], float] = {}
        self._secondary_market: dict[tuple[str, str, str], object] = {}

    @property
    def stats(self) -> FeedStats:
        return FeedStats(len(self.symbols), len(self._stream_keys), self._messages, 0, self._invalid_candles, 0,
                         self._latest_ws_delay,
                         time.monotonic() - self._started if self._started is not None else None,
                         self._reconnects, self._stream_errors, self._rest_errors,
                         len(self.spot_symbols), len(self.symbols) - len(self.spot_symbols))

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
        rows = await self.transport.rest(BINANCE, "fetch_tickers", weight=40, interactive=True)
        instruments = self.transport.instruments[BINANCE]
        client = self.transport.clients[BINANCE]
        perpetuals = (i for i in instruments.values()
                      if client.market(i.symbol)["info"].get("contractType") == "PERPETUAL")
        ranked = sorted(perpetuals,
                        key=lambda i: number(rows.get(i.symbol, {}).get("quoteVolume")) or 0,
                        reverse=True)
        self.symbols = tuple(i.native_id for i in ranked[:self.top_n])
        if not self.symbols:
            raise RuntimeError("Binance USD-M market catalog is empty")
        spot = await self.transport.binance_spot()
        self.spot_market_symbols = {
            i.native_id: f"{spot.safe_currency_code(i.native_id.removesuffix('USDT'))}/USDT"
            for i in ranked[:self.top_n]
            if f"{spot.safe_currency_code(i.native_id.removesuffix('USDT'))}/USDT" in spot.markets
        }
        self.spot_symbols = tuple(self.spot_market_symbols)
        for i in ranked[:self.top_n]:
            self._metadata(i.native_id, number(rows.get(i.symbol, {}).get("quoteVolume")))

    def _metadata(self, symbol: str, volume: float | None = None) -> None:
        instrument = self.transport.instruments[BINANCE][symbol]
        market = self.transport.clients[BINANCE].market(instrument.symbol)
        self.store.set_metadata(AssetMetadata(
            symbol, number(market["precision"].get("price")),
            number(market["precision"].get("amount")),
            number(market["limits"]["cost"].get("min")), volume, now_ms(),
            symbol in self.spot_symbols))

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
            rows = await self.transport.binance_klines(
                symbol, "1m", limit=(end - first) // width, start_ms=first, end_ms=end,
            )
            for candle in self._ingest_klines(symbol, "1m", rows, as_of_ms=end):
                by_open[candle.ts_ms] = candle
            recovered = tuple(by_open[stamp] for stamp in sorted(missing & by_open.keys()))
        return SignalCandleWindow(tuple(by_open[stamp] for stamp in opens if stamp in by_open), recovered)

    def _ingest_klines(self, symbol, timeframe, rows, *, as_of_ms):
        candles = []
        for row in rows:
            try:
                if int(row[6]) < as_of_ms:
                    candle = Candle(int(row[0]), *map(float, row[1:6]), float(row[7]), float(row[10]))
                    self.store.append_candle(symbol, timeframe, candle)
                    candles.append(candle)
            except (IndexError, TypeError, ValueError, OverflowError) as exc:
                self._invalid_candles += 1
                logger.warning("Skipping invalid CCXT candle %s %s: %s", symbol, timeframe, exc)

        return candles

    async def _load_oi(self, symbol: str) -> None:
        instrument = self.transport.instruments[BINANCE][symbol]
        history = await self.transport.open_interest_history(instrument, "5m", 200)
        for row in history:
            value, stamp = number(row.get("openInterestValue")), row.get("timestamp")
            if value is not None and stamp is not None:
                self.store.append_flow(symbol, stamp, spot_cvd=None, futures_cvd=None, oi_usd=value)
                self.store.append_oi(symbol, stamp, value)

    async def prime_history(self, *, limit: int = 499) -> None:
        semaphore = asyncio.Semaphore(8)

        async def load(symbol, tf):
            async with semaphore:
                try:
                    if tf == "oi":
                        await self._load_oi(symbol)
                    else:
                        await self._load_one(symbol, tf, limit)
                except Exception as exc:
                    self._rest_errors += 1
                    logger.warning("CCXT prime %s %s failed: %s", symbol, tf, exc)

        await asyncio.gather(*(load(s, tf) for tf in (*TIMEFRAME_MS, "oi") for s in self.symbols))
        for symbol in self.symbols:
            self._seed_futures_cvd_from_closed_1m(symbol, as_of_ms=now_ms())

    async def on_demand_rest(self, symbol: str, *, limit: int = 499) -> MarketSnapshot:
        symbol = symbol.upper().replace("/", "").replace(":USDT", "").replace("-", "")
        if symbol not in self.transport.instruments[BINANCE]:
            raise ValueError(f"Unknown Binance USD-M market: {symbol}")
        if symbol not in self.store.symbols:
            self._metadata(symbol)
            await asyncio.gather(*(self._load_one(symbol, tf, limit, interactive=True) for tf in TIMEFRAME_MS))
            await self._load_oi(symbol)
            self._seed_futures_cvd_from_closed_1m(symbol, as_of_ms=now_ms())
        return self.store.build_snapshot(symbol, as_of_ms=now_ms())

    def _on_closed_candle(self, row: dict) -> None:
        symbol, timeframe = row["s"], row["i"]
        if symbol in self.symbols and timeframe in TIMEFRAME_MS:
            self.store.append_candle(symbol, timeframe, Candle(
                int(row["t"]), *(float(row[k]) for k in ("o", "h", "l", "c", "v", "q", "Q"))))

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
                self.received[venue, kind] += 1
                self._messages += 1
                consume(result)
                delay = 1.0
            except asyncio.CancelledError:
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
            totals[symbol] = totals.get(symbol, 0.0) + signed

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

    def _tickers(self, rows, names):
        for symbol, row in rows.items():
            name = names.get(symbol)
            price = number(row.get("last"))
            if name and price is not None:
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
        while not self._stop.is_set():
            try:
                rates = await self.transport.rest(venue, "fetch_funding_rates", weight=10)
            except Exception as exc:
                rates = {}
                self._rest_errors += 1
                logger.warning("CCXT %s funding failed: %s", venue, str(exc)[:180])
            rates_observed_at = now_ms()
            intervals = {}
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
            for instrument in instruments:
                try:
                    rate = rates.get(instrument.symbol, {})
                    if venue == "bybit":
                        # fetchFundingRates uses the current V5 tickers, while
                        # fetchOpenInterest is backed by historical OI buckets.
                        raw = rate.get("info") or {}
                        row = {"openInterestValue": raw.get("openInterestValue"),
                               "openInterestAmount": raw.get("openInterest"),
                               "timestamp": rate.get("timestamp") or rates_observed_at}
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
                    if venue == BINANCE and hours is None:
                        hours = funding_hours(intervals.get(instrument.symbol, {}))
                        if hours is None and intervals and instrument.symbol not in intervals:
                            hours = 8.0
                    point = DerivativePoint(stamp, oi, number(rate.get("fundingRate")), hours)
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
                        if oi is not None:
                            self.store.append_oi(name, stamp, oi)
                        try:
                            g, t = await asyncio.gather(*(
                                self.transport.rest(BINANCE, method, {
                                    "symbol": name, "period": "5m", "limit": 1,
                                }) for method in ("fapiDataGetGlobalLongShortAccountRatio",
                                                    "fapiDataGetTopLongShortPositionRatio")
                            ))
                            ls_global = number(g[-1].get("longShortRatio")) if g else None
                            top_ratio = number(t[-1].get("longShortRatio")) if t else None
                        except Exception:
                            ls_global = top_ratio = None
                            self._rest_errors += 1
                        old = self.store.latest_market(name)
                        self.store.set_market_values(
                            name, ts_ms=now_ms(),
                            price=old[1] if old and old[1] is not None else number(rate.get("markPrice")),
                            funding_rate=point.funding_rate, ls_global=ls_global, top_ratio=top_ratio)
                except Exception as exc:
                    self._rest_errors += 1
                    logger.warning("CCXT %s OI %s failed: %s", venue, instrument.native_id, str(exc)[:180])
            for symbol in self.symbols:
                stamp = now_ms()
                deriv = self.store.derivatives(symbol, as_of_ms=stamp)
                agg_oi = deriv.get("oi_usd") if deriv else None
                if agg_oi is not None:
                    self.store.append_flow(symbol, stamp, spot_cvd=None, futures_cvd=None, oi_usd=agg_oi)
            await asyncio.sleep(60)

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
                             "funding": point.funding_rate, "funding_hours": point.funding_hours}
                       for key, point in current.items()},
        })

    async def _flush_flow(self):
        while not self._stop.is_set():
            for symbol in self.symbols:
                futures_cvd = self._futures_cvd.get(symbol) if symbol in self._cvd_seed_cutoffs else None
                self.store.append_flow(symbol, now_ms(), spot_cvd=self._spot_cvd.get(symbol),
                                       futures_cvd=futures_cvd, oi_usd=None)
            await asyncio.sleep(1)

    async def run(self, *, duration_s=None):
        self._started = time.monotonic()
        jobs = []

        def start(venue, kind, method, args, consume):
            jobs.append(asyncio.create_task(self._watch(venue, kind, f"{venue}:{kind}:{len(jobs)}",
                                                        method, args, consume)))

        binance = self.transport.clients[BINANCE]
        binance.on_closed_candle = self._on_closed_candle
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
                        pairs = [[sym, tf] for sym in shard for tf in TIMEFRAME_MS]
                        start(venue, "candles", client.watch_ohlcv_for_symbols, (pairs,), lambda _: None)
                        start(venue, "ticker", client.watch_tickers, (shard,),
                              lambda rows, n=names: self._tickers(rows, n))
                        start(venue, "trades", client.watch_trades_for_symbols, (shard,),
                              lambda rows, n=names: self._trades(BINANCE, rows, n))
                        start(venue, "books", client.watch_order_book_for_symbols, (shard, 20, {"watchOrderBookRate": "500"}),
                              lambda book, n=names: self._book(BINANCE, book, n))
                else:
                    # Canary subscriptions bound the cost of four secondary feeds.
                    self._start_secondary(start, venue, client, symbols[:3], names)
            spot = await self.transport.binance_spot()
            spot_names = {code: native for native, code in self.spot_market_symbols.items()}
            all_spot = list(spot_names)
            for start_at in range(0, len(all_spot), 20):
                start("binance-spot", "trades", spot.watch_trades_for_symbols,
                      (all_spot[start_at:start_at + 20],),
                      lambda rows: self._trades("binance-spot", rows, spot_names))
            jobs.append(asyncio.create_task(self._flush_flow()))
            if duration_s is None:
                await self._stop.wait()
            else:
                await asyncio.wait_for(self._stop.wait(), duration_s)
        except asyncio.TimeoutError:
            pass
        finally:
            binance.on_closed_candle = None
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
