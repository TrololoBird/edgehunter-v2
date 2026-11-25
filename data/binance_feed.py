"""Async Binance USD-M/spot market feed backed by aiohttp REST and picows WS."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import threading
import time
from dataclasses import dataclass
from typing import Any, Optional, Sequence

import aiohttp
import picows

from core.types import Candle, MarketSnapshot
from snapshot.store import AssetMetadata, SnapshotStore, TIMEFRAME_MS


FUTURES_REST = "https://fapi.binance.com"
SPOT_REST = "https://api.binance.com"
FUTURES_WS = "wss://fstream.binance.com/stream"
SPOT_WS = "wss://stream.binance.com:9443/stream"
TIMEFRAMES = tuple(TIMEFRAME_MS)
logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class FeedStats:
    symbols_loaded: int
    ws_connections: int
    ws_messages: int
    decode_errors: int
    invalid_candles: int
    oi_history_errors: int
    latest_ws_delay_ms: Optional[int]
    ws_uptime_s: Optional[float]
    ws_reconnects: int = 0
    ws_stream_errors: int = 0
    rest_poll_errors: int = 0
    spot_symbols_loaded: int = 0
    spot_symbols_missing: int = 0


class _Listener(picows.WSListener):
    def __init__(self, owner: "BinanceFeed", *, spot: bool) -> None:
        self.owner = owner
        self.spot = spot

    def on_ws_connected(self, transport: picows.WSTransport) -> None:
        self.owner._connected += 1
        self.owner._ws_connected()

    def on_ws_frame(self, transport: picows.WSTransport, frame: picows.WSFrame) -> None:
        # picows frame storage is ephemeral; decode/copy synchronously in this callback.
        try:
            payload = frame.get_payload_as_utf8_text()
            message = json.loads(payload)
            self.owner._handle_message(message, spot=self.spot)
            self.owner._messages += 1
        except (UnicodeError, ValueError, TypeError, KeyError, IndexError, OverflowError):
            self.owner._decode_errors += 1

    def on_ws_disconnected(self, transport: picows.WSTransport) -> None:
        self.owner._ws_disconnected()


class BinanceFeed:
    """Owns data buffers, REST priming and single-loop picows stream tasks."""

    def __init__(
        self,
        *,
        store: Optional[SnapshotStore] = None,
        top_n: int = 70,
        rest_base: str = FUTURES_REST,
        spot_base: str = SPOT_REST,
        futures_ws: str = FUTURES_WS,
        spot_ws: str = SPOT_WS,
        request_timeout_s: float = 12.0,
        stream_shard_size: int = 100,
        on_demand: bool = False,
    ) -> None:
        if top_n < 1 or stream_shard_size < 1:
            raise ValueError("top_n и stream_shard_size должны быть положительными")
        self.store = store or SnapshotStore()
        self.top_n = top_n
        self.rest_base = rest_base.rstrip("/")
        self.spot_base = spot_base.rstrip("/")
        self.futures_ws = futures_ws
        self.spot_ws = spot_ws
        self.timeout = aiohttp.ClientTimeout(total=request_timeout_s)
        self.stream_shard_size = stream_shard_size
        self.on_demand = on_demand
        self.symbols: tuple[str, ...] = ()
        self.spot_symbols: tuple[str, ...] = ()
        self.exchange_info: dict[str, dict[str, Any]] = {}
        self._session: Optional[aiohttp.ClientSession] = None
        self._stop = asyncio.Event()
        self._connected = 0
        self._ws_reconnects = 0
        self._ws_stream_errors = 0
        self._rest_poll_errors = 0
        self._active_connections = 0
        self._ws_started_monotonic: Optional[float] = None
        self._messages = 0
        self._decode_errors = 0
        self._invalid_candles = 0
        self._oi_history_errors = 0
        self._latest_ws_delay: Optional[int] = None
        self._futures_cvd: dict[str, float] = {}
        self._spot_cvd: dict[str, float] = {}
        self._flow_changed: set[str] = set()
        self._flow_task: Optional[asyncio.Task[None]] = None
        self._loop_thread_id: Optional[int] = None

    @property
    def stats(self) -> FeedStats:
        return FeedStats(len(self.symbols), self._connected, self._messages,
                         self._decode_errors, self._invalid_candles, self._oi_history_errors,
                         self._latest_ws_delay, self.ws_uptime_s, self._ws_reconnects,
                         self._ws_stream_errors, self._rest_poll_errors,
                         len(self.spot_symbols), max(0, len(self.symbols) - len(self.spot_symbols)))

    @property
    def ws_uptime_s(self) -> Optional[float]:
        if not self._active_connections or self._ws_started_monotonic is None:
            return None
        return max(0.0, time.monotonic() - self._ws_started_monotonic)

    def _ws_connected(self) -> None:
        if self._active_connections == 0:
            self._ws_started_monotonic = time.monotonic()
        self._active_connections += 1

    def _ws_disconnected(self) -> None:
        self._active_connections = max(0, self._active_connections - 1)
        if self._active_connections == 0:
            self._ws_started_monotonic = None

    async def __aenter__(self) -> "BinanceFeed":
        self._loop_thread_id = threading.get_ident()
        self._session = aiohttp.ClientSession(timeout=self.timeout)
        try:
            await self.discover_symbols()
            return self
        except BaseException:
            await self._session.close()
            self._session = None
            raise

    async def __aexit__(self, *_: object) -> None:
        await self.stop()
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def _get_json(self, base: str, path: str, params: Optional[dict[str, Any]] = None) -> Any:
        if self._session is None:
            raise RuntimeError("BinanceFeed должен быть открыт через async with")
        async with self._session.get(f"{base}{path}", params=params) as response:
            response.raise_for_status()
            return await response.json(loads=json.loads)

    async def discover_symbols(self) -> tuple[str, ...]:
        info, tickers, spot_info = await asyncio.gather(
            self._get_json(self.rest_base, "/fapi/v1/exchangeInfo"),
            self._get_json(self.rest_base, "/fapi/v1/ticker/24hr"),
            self._get_json(self.spot_base, "/api/v3/exchangeInfo"),
        )
        eligible = {
            row["symbol"]: row for row in info.get("symbols", [])
            if row.get("status") == "TRADING" and row.get("contractType") == "PERPETUAL"
            and row.get("quoteAsset") == "USDT"
        }
        volumes: list[tuple[float, str]] = []
        for row in tickers:
            symbol = row.get("symbol")
            if symbol in eligible:
                try:
                    volumes.append((float(row["quoteVolume"]), symbol))
                except (KeyError, ValueError, TypeError):
                    continue
        volumes.sort(reverse=True)
        self.symbols = tuple(symbol for _, symbol in volumes[:self.top_n])
        spot_available = {
            row["symbol"] for row in spot_info.get("symbols", [])
            if row.get("status") == "TRADING" and row.get("quoteAsset") == "USDT"
        }
        self.spot_symbols = tuple(symbol for symbol in self.symbols if symbol in spot_available)
        for row in info.get("symbols", []):
            if row.get("symbol") in self.symbols:
                self.exchange_info[row["symbol"]] = row
                filters = {item.get("filterType"): item for item in row.get("filters", [])}
                price = filters.get("PRICE_FILTER", {}).get("tickSize")
                lot = filters.get("LOT_SIZE", {})
                minimum = filters.get("MIN_NOTIONAL", {}).get("notional")
                ticker = next((item for item in tickers if item.get("symbol") == row["symbol"]), None)
                adv = _float(ticker.get("quoteVolume")) if ticker else None
                self.store.set_metadata(AssetMetadata(
                    row["symbol"], _float(price), _float(lot.get("stepSize")),
                    _float(minimum), adv, _now_ms(), row["symbol"] in spot_available,
                ))
        if len(self.symbols) != self.top_n and not self.on_demand:
            raise RuntimeError(f"Ожидалось {self.top_n} USDT-M пар, Binance вернул {len(self.symbols)}")
        return self.symbols

    async def prime_history(self, *, limit: int = 500) -> None:
        if not self.symbols:
            await self.discover_symbols()
        semaphore = asyncio.Semaphore(12)

        async def load(symbol: str, timeframe: str) -> None:
            async with semaphore:
                payload = await self._get_json(
                    self.rest_base, "/fapi/v1/klines",
                    {"symbol": symbol, "interval": timeframe, "limit": min(limit, 1500)},
                )
            interval = TIMEFRAME_MS[timeframe]
            for row in payload:
                # REST kline: quote volume at 7, taker-buy quote volume at 10.
                if len(row) <= 10 or int(row[0]) + interval > _now_ms():
                    continue
                try:
                    candle = Candle(int(row[0]), float(row[1]), float(row[2]), float(row[3]),
                                    float(row[4]), float(row[5]), float(row[7]), float(row[10]))
                    self.store.append_candle(symbol, timeframe, candle)
                except (TypeError, ValueError, OverflowError):
                    self._invalid_candles += 1

        await asyncio.gather(*(load(symbol, tf) for symbol in self.symbols for tf in TIMEFRAMES))

        await asyncio.gather(*(self._load_open_interest_history(symbol, semaphore=semaphore)
                               for symbol in self.symbols))
        seed_as_of = _now_ms()
        for symbol in self.symbols:
            self._seed_futures_cvd_from_closed_1m(symbol, as_of_ms=seed_as_of)

    def _seed_futures_cvd_from_closed_1m(self, symbol: str, *, as_of_ms: int) -> int:
        """Seed causal Futures CVD history from closed REST candles before WS deltas."""
        bars = self.store.candles(symbol, "1m", as_of_ms=as_of_ms, max_items=500,
                                  require_taker_buy_quote=True)
        if not bars:
            return 0
        live_delta = self._futures_cvd.get(symbol, 0.0)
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

    async def _load_open_interest_history(
        self, symbol: str, *, semaphore: Optional[asyncio.Semaphore] = None, limit: int = 200,
    ) -> None:
        async def fetch() -> Any:
            try:
                return await self._get_json(
                    self.rest_base, "/futures/data/openInterestHist",
                    {"symbol": symbol, "period": "5m", "limit": min(max(limit, 1), 500)},
                )
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                self._oi_history_errors += 1
                return None

        if semaphore is None:
            rows = await fetch()
        else:
            async with semaphore:
                rows = await fetch()
        if not isinstance(rows, list):
            self._oi_history_errors += 1
            return
        for row in rows:
            stamp = row.get("timestamp")
            value = _float(row.get("sumOpenInterestValue"))
            if stamp is None or value is None:
                continue
            try:
                self.store.append_flow(symbol, int(stamp), spot_cvd=None,
                                       futures_cvd=None, oi_usd=value)
            except (TypeError, ValueError, OverflowError):
                self._oi_history_errors += 1

    def _stream_names(self, symbols: Sequence[str], *, spot: bool) -> list[str]:
        result = []
        for symbol in symbols:
            lower = symbol.lower()
            if spot:
                result.append(f"{lower}@aggTrade")
                continue
            result.extend(f"{lower}@kline_{tf}" for tf in TIMEFRAMES)
            result.extend((f"{lower}@aggTrade", f"{lower}@depth20@100ms",
                           f"{lower}@forceOrder", f"{lower}@markPrice@1s"))
        return result

    async def run(self, *, duration_s: Optional[float] = None) -> None:
        """Run streams with 23-hour planned reconnects and bounded retry backoff."""
        if self._loop_thread_id is not None and threading.get_ident() != self._loop_thread_id:
            raise RuntimeError("picows и буферы должны работать в одном asyncio-потоке")
        if not self.symbols:
            await self.discover_symbols()
        self._stop.clear()
        self._flow_task = asyncio.create_task(self._flush_flow())
        timer = asyncio.create_task(asyncio.sleep(duration_s)) if duration_s is not None else None
        shards = self._shards()
        jobs = [asyncio.create_task(self._reconnect_loop(url)) for url in shards]
        poller = asyncio.create_task(self._poll_derivatives())
        tasks = jobs + [poller]
        try:
            if timer is not None:
                await timer
            else:
                await self._stop.wait()
        finally:
            self._stop.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if timer is not None:
                timer.cancel()
            if self._flow_task is not None:
                self._flow_task.cancel()
                await asyncio.gather(self._flow_task, return_exceptions=True)

    def _shards(self) -> list[str]:
        urls = []
        for streams, base in (
            (self._stream_names(self.symbols, spot=False), self.futures_ws),
            (self._stream_names(self.spot_symbols, spot=True), self.spot_ws),
        ):
            for i in range(0, len(streams), self.stream_shard_size):
                names = "/".join(streams[i:i + self.stream_shard_size])
                urls.append(f"{base}?streams={names}")
        return urls

    async def _reconnect_loop(self, url: str) -> None:
        delay = 1.0
        connected_once = False
        while not self._stop.is_set():
            try:
                is_spot = url.startswith(self.spot_ws)
                transport, _ = await picows.ws_connect(
                    lambda: _Listener(self, spot=is_spot), url, enable_auto_ping=True
                )
                if connected_once:
                    self._ws_reconnects += 1
                connected_once = True
                planned = asyncio.create_task(asyncio.sleep(23 * 60 * 60))
                disconnect = asyncio.create_task(transport.wait_disconnected())
                done, pending = await asyncio.wait((planned, disconnect), return_when=asyncio.FIRST_COMPLETED)
                for task in pending:
                    task.cancel()
                if planned in done and not transport.is_disconnected:
                    transport.disconnect(graceful=True)
                await asyncio.gather(*pending, return_exceptions=True)
                if disconnect in done:
                    disconnect.result()
                delay = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._ws_stream_errors += 1
                logger.exception("Binance WebSocket stream failed", exc_info=exc)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30.0)

    async def _flush_flow(self) -> None:
        while not self._stop.is_set():
            await asyncio.sleep(1.0)
            stamp = _now_ms() // 1000 * 1000
            for symbol in tuple(self._flow_changed):
                self.store.append_flow(
                    symbol, stamp,
                    spot_cvd=self._spot_cvd.get(symbol),
                    futures_cvd=self._futures_cvd.get(symbol), oi_usd=None,
                )
            self._flow_changed.clear()

    async def _poll_derivatives(self) -> None:
        if self._session is None:
            return
        semaphore = asyncio.Semaphore(8)
        async def poll(symbol: str) -> None:
            async with semaphore:
                results = await asyncio.gather(
                    self._get_json(self.rest_base, "/fapi/v1/openInterest", {"symbol": symbol}),
                    self._get_json(self.rest_base, "/fapi/v1/premiumIndex", {"symbol": symbol}),
                    self._get_json(self.rest_base, "/futures/data/globalLongShortAccountRatio",
                                   {"symbol": symbol, "period": "5m", "limit": 1}),
                    self._get_json(self.rest_base, "/futures/data/topLongShortPositionRatio",
                                   {"symbol": symbol, "period": "5m", "limit": 1}),
                    return_exceptions=True,
                )
            failures = [result for result in results if isinstance(result, BaseException)]
            if failures:
                self._rest_poll_errors += len(failures)
                logger.warning("Derivative REST poll failed for %s (%d request errors)",
                               symbol, len(failures))
            oi = _float(results[0].get("openInterest")) if isinstance(results[0], dict) else None
            premium = results[1] if isinstance(results[1], dict) else {}
            price = _float(premium.get("markPrice")) or self.store.build_snapshot(symbol, as_of_ms=_now_ms()).price
            oi_usd = oi * price if oi is not None and price is not None else None
            ls = _float(results[2][-1].get("longShortRatio")) if isinstance(results[2], list) and results[2] else None
            ratio = _float(results[3][-1].get("longShortRatio")) if isinstance(results[3], list) and results[3] else None
            self.store.set_market_values(symbol, ts_ms=_now_ms(), price=price,
                                         funding_rate=_float(premium.get("lastFundingRate")),
                                         ls_global=ls, top_ratio=ratio)
            self.store.append_flow(symbol, _now_ms(), spot_cvd=None, futures_cvd=None, oi_usd=oi_usd)
        while not self._stop.is_set():
            results = await asyncio.gather(*(poll(symbol) for symbol in self.symbols), return_exceptions=True)
            failures = [result for result in results if isinstance(result, BaseException)]
            if failures:
                self._rest_poll_errors += len(failures)
                logger.warning("Derivative polling cycle had %d symbol errors", len(failures))
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=300)
            except TimeoutError:
                pass

    def _handle_message(self, message: dict[str, Any], *, spot: bool = False) -> None:
        data = message.get("data", message)
        event = data.get("e")
        symbol = data.get("s")
        if not symbol:
            return
        self._latest_ws_delay = max(0, _now_ms() - int(data.get("E", _now_ms())))
        if event == "kline":
            kline = data["k"]
            if not kline.get("x"):
                return
            tf = kline["i"]
            if tf in TIMEFRAMES:
                self.store.append_candle(symbol, tf, Candle(
                    int(kline["t"]), float(kline["o"]), float(kline["h"]),
                    float(kline["l"]), float(kline["c"]), float(kline["v"]),
                    float(kline["q"]), float(kline["Q"]),
                ))
        elif event == "aggTrade":
            quote = float(data["q"]) * float(data["p"])
            sign = -1.0 if data.get("m") else 1.0
            target = self._spot_cvd if spot else self._futures_cvd
            target[symbol] = target.get(symbol, 0.0) + sign * quote
            self._flow_changed.add(symbol)
        elif event == "depthUpdate":
            self.store.append_book(symbol, int(data["E"]), data.get("b", ()), data.get("a", ()))
        elif event == "forceOrder":
            order = data["o"]
            price, qty = float(order.get("ap") or order["p"]), float(order["z"])
            self.store.append_liquidation(symbol, ts_ms=int(data["E"]), price=price,
                                          notional_usd=price * qty,
                                          side="long" if order["S"] == "SELL" else "short")
        elif event == "markPriceUpdate":
            mark, funding = _float(data.get("p")), _float(data.get("r"))
            self.store.set_market_values(symbol, ts_ms=int(data["E"]), price=mark,
                                         funding_rate=funding, ls_global=None, top_ratio=None)

    async def on_demand_rest(self, symbol: str, *, limit: int = 500) -> MarketSnapshot:
        """Fetch a causal one-off snapshot for an arbitrary Binance USD-M symbol."""
        symbol = symbol.replace("/", "").replace(":USDT", "").upper()
        if not symbol.endswith("USDT") or len(symbol) <= 4:
            raise ValueError("Ожидается пара USDT-M, например WIFUSDT")
        if symbol not in self.store.symbols:
            self.store.ensure_symbol(symbol)
            info = await self._get_json(self.rest_base, "/fapi/v1/exchangeInfo")
            row = next((item for item in info["symbols"] if item["symbol"] == symbol), None)
            if row is None or row.get("status") != "TRADING":
                raise ValueError(f"Binance Futures не торгует {symbol}")
            self.exchange_info[symbol] = row
            filters = {item.get("filterType"): item for item in row.get("filters", [])}
            self.store.set_metadata(AssetMetadata(symbol,
                _float(filters.get("PRICE_FILTER", {}).get("tickSize")),
                _float(filters.get("LOT_SIZE", {}).get("stepSize")),
                _float(filters.get("MIN_NOTIONAL", {}).get("notional")), None, _now_ms()))
            await asyncio.gather(*(self._load_one(symbol, tf, limit) for tf in TIMEFRAMES))
            await self._load_open_interest_history(symbol, limit=200)
            self._seed_futures_cvd_from_closed_1m(symbol, as_of_ms=_now_ms())
        return self.store.build_snapshot(symbol, as_of_ms=_now_ms())

    async def _load_one(self, symbol: str, timeframe: str, limit: int) -> None:
        payload = await self._get_json(self.rest_base, "/fapi/v1/klines",
                                       {"symbol": symbol, "interval": timeframe, "limit": min(limit, 1500)})
        for row in payload:
            if len(row) > 10 and int(row[0]) + TIMEFRAME_MS[timeframe] <= _now_ms():
                try:
                    candle = Candle(int(row[0]), float(row[1]), float(row[2]), float(row[3]),
                                    float(row[4]), float(row[5]), float(row[7]), float(row[10]))
                    self.store.append_candle(symbol, timeframe, candle)
                except (TypeError, ValueError, OverflowError):
                    self._invalid_candles += 1

    async def stop(self) -> None:
        self._stop.set()


def _float(value: Any) -> Optional[float]:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _now_ms() -> int:
    return time.time_ns() // 1_000_000
