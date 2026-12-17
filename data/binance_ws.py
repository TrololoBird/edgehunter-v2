"""Unified direct picows + meteorjson Binance WebSocket client with 23h Blue-Green rotation."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Callable, Sequence

import meteorjson
import picows

from core.retry_delay import jitter_uniform

logger = logging.getLogger(__name__)

_FSTREAM_MARKET_WS = "wss://fstream.binance.com/market/ws"
_FSTREAM_PUBLIC_WS = "wss://fstream.binance.com/public/ws"
_SPOT_WS = "wss://stream.binance.com:9443/ws"
_ROTATE_AFTER_S = 23 * 3600.0
_OVERLAP_S = 10.0
MAX_STREAMS_PER_SOCKET = 180
_MAX_MESSAGE_BYTES = 4 * 1024 * 1024


def binance_ws_url(stream_name: str, *, market: str = "futures") -> str:
    """Route Binance streams to the documented public (/public/ws) or market (/market/ws) endpoint."""
    if market == "spot":
        return _SPOT_WS
    lower = stream_name.lower()
    if "@depth" in lower or "@rpidepth" in lower or "@bookticker" in lower:
        return _FSTREAM_PUBLIC_WS
    return _FSTREAM_MARKET_WS


class _WSListener(picows.WSListener):
    def __init__(
        self,
        on_message: Callable[[object], None],
        on_error: Callable[[str], None],
        on_data_frame: Callable[[], None] | None = None,
        *, timestamp_messages: bool = False,
    ) -> None:
        self._on_message = on_message
        self._timestamp_messages = timestamp_messages
        self._on_error = on_error
        self._on_data_frame = on_data_frame
        self._buf = bytearray()
        self._received_ms = None
        self._discard_fragments = False
        self._acknowledgements: dict[int, asyncio.Future] = {}

    async def subscribe(self, transport, params: Sequence[str], request_id: int, method: str = "SUBSCRIBE") -> None:
        ack = asyncio.get_running_loop().create_future()
        self._acknowledgements[request_id] = ack
        try:
            transport.send(picows.WSMsgType.TEXT, meteorjson.dumps({
                "method": method, "params": list(params), "id": request_id,
            }))
            async with asyncio.timeout(30):
                await ack
        finally:
            self._acknowledgements.pop(request_id, None)

    def on_ws_frame(self, transport: picows.WSTransport, frame: picows.WSFrame) -> None:
        if frame.msg_type == picows.WSMsgType.CLOSE:
            transport.send_close(frame.get_close_code(), frame.get_close_message())
            transport.disconnect()
            return
        if frame.msg_type in (picows.WSMsgType.PING, picows.WSMsgType.PONG):
            return
        if frame.msg_type not in (picows.WSMsgType.TEXT, picows.WSMsgType.BINARY, picows.WSMsgType.CONTINUATION):
            return
        raw = self._message_payload(frame)
        if raw is None:
            return
        try:
            msg = meteorjson.loads(raw)
        except meteorjson.JSONDecodeError:
            self._on_error("decode")
            return
        finally:
            self._buf.clear()
        if not self._consume_acknowledgement(msg):
            self._dispatch_message(msg)

    def _message_payload(self, frame):
        continuation = frame.msg_type == picows.WSMsgType.CONTINUATION
        if not continuation:
            self._buf.clear()
            self._discard_fragments = False
            self._received_ms = time.time_ns() // 1_000_000 if self._timestamp_messages else None
        if self._discard_fragments:
            return None
        payload = frame.get_payload_as_memoryview()
        if len(self._buf) + len(payload) > _MAX_MESSAGE_BYTES:
            self._buf.clear()
            self._discard_fragments = not frame.fin
            self._on_error("oversized_message")
            return None
        if not frame.fin:
            self._buf.extend(payload)
            return None
        if continuation:
            self._buf.extend(payload)
            raw = self._buf
        else:
            raw = payload
        return raw

    def _consume_acknowledgement(self, msg):
        if isinstance(msg, dict) and isinstance(msg.get("id"), int):
            ack = self._acknowledgements.get(msg["id"])
            if ack is not None and not ack.done():
                if "result" in msg and msg["result"] is None:
                    ack.set_result(None)
                else:
                    ack.set_exception(RuntimeError(f"Binance subscription rejected: {msg.get('code', msg.get('error'))}"))
            return True
        return False

    def _dispatch_message(self, msg):
        try:
            if self._on_data_frame is not None:
                self._on_data_frame()
            if self._received_ms is not None and isinstance(msg, dict):
                msg["_edgehunter_received_ms"] = self._received_ms
            self._on_message(msg)
        except Exception:
            self._on_error("callback")


async def _close_socket(transport: picows.WSTransport) -> None:
    try:
        transport.send_close(picows.WSCloseCode.GOING_AWAY)
        async with asyncio.timeout(1):
            await transport.wait_disconnected()
    except TimeoutError:
        logger.debug("Binance WS close handshake timed out")
    except Exception:
        logger.debug("Binance WS transport closed with an error", exc_info=True)
    finally:
        transport.disconnect(graceful=False)


async def _retire_socket(transport, delay: float, on_close: Callable[[], None] | None = None) -> None:
    try:
        await asyncio.sleep(delay)
    finally:
        try:
            await _close_socket(transport)
        finally:
            if on_close is not None:
                on_close()


async def _subscribe_batched(listener: _WSListener, transport, params: Sequence[str]) -> None:
    for idx in range(0, len(params), 40):
        await listener.subscribe(transport, params[idx:idx + 40], idx // 40 + 1)
        if idx + 40 < len(params):
            await asyncio.sleep(0.25)


def _listener_factory(listener):
    def listener_for_connection():
        return listener
    return listener_for_connection


async def _run_socket(
    stream: BinanceShardedWS,
    params: Sequence[str],
    description: str,
    *,
    url: str,
    shard_key: str | None = None,
    on_message: Callable[[object], None],
    on_data_frame: Callable[[], None] | None = None,
    on_connected: Callable[[], None] | None = None,
    on_disconnected: Callable[[], None] | None = None,
) -> None:
    delay = 1.0
    retiring: set[asyncio.Task[None]] = set()
    predecessor = None
    predecessor_connected = False
    try:
        while not stream._stop.is_set():
            transport = None
            connected = False
            started = asyncio.get_running_loop().time()
            tasks: tuple[asyncio.Task, ...] = ()
            try:
                listener = _WSListener(
                    on_message, stream._message_failed, on_data_frame=on_data_frame,
                    timestamp_messages=isinstance(stream, BinanceMinuteFirehose),
                )
                updates = stream._subscription_updates.get(shard_key or "")
                desired = stream._desired_params.get(shard_key or "", tuple(params))
                connection_url = binance_ws_url(desired[0], market=stream._market) if updates is not None else url
                async with asyncio.timeout(15):
                    transport, _ = await picows.ws_connect(
                        _listener_factory(listener), connection_url, enable_auto_ping=True,
                        auto_ping_idle_timeout=15.0, auto_ping_reply_timeout=10.0,
                        auto_ping_strategy=picows.WSAutoPingStrategy.PING_WHEN_IDLE,
                    )
                stream.connections += 1
                disconnect = asyncio.create_task(transport.wait_disconnected())
                stop = asyncio.create_task(stream._stop.wait())
                subscription = asyncio.create_task(_subscribe_batched(listener, transport, desired))
                tasks = (disconnect, stop, subscription)
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                if stop in done:
                    return
                if disconnect not in done:
                    async with asyncio.timeout(30):
                        await subscription
                    if on_connected is not None:
                        on_connected()
                        connected = True
                    if predecessor is not None:
                        prev_cb = on_disconnected if predecessor_connected else None
                        task = asyncio.create_task(_retire_socket(predecessor, stream._overlap_s, prev_cb))
                        retiring.add(task)
                        task.add_done_callback(retiring.discard)
                        predecessor = None
                        predecessor_connected = False
                    watchers = (disconnect, stop)
                    if updates is not None:
                        async def reconcile():
                            current = set(desired)
                            request_id = 1000
                            while True:
                                updates.clear()
                                target = set(stream._desired_params[shard_key or ""])
                                for method, delta in (("UNSUBSCRIBE", current - target), ("SUBSCRIBE", target - current)):
                                    if delta:
                                        request_id += 1
                                        async with asyncio.timeout(10):
                                            await listener.subscribe(transport, sorted(delta), request_id, method)
                                current = target
                                await updates.wait()

                        update_task = asyncio.create_task(reconcile())
                        tasks += (update_task,)
                        watchers += (update_task,)
                    done, _ = await asyncio.wait(
                        watchers, timeout=stream._rotate_after_s,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                if stop in done:
                    return
                if disconnect in done:
                    await disconnect
                    raise ConnectionError("Binance WebSocket closed")
                if updates is not None and update_task in done:
                    await update_task
                predecessor = transport
                predecessor_connected = connected
                transport = None
                connected = False
                delay = 1.0
            except Exception as exc:
                stream.errors += 1
                logger.warning("picows %s: %s: %s", description, type(exc).__name__, exc)
            finally:
                if connected and on_disconnected is not None:
                    on_disconnected()
                if transport is not None:
                    await _close_socket(transport)
                for task in tasks:
                    if not task.done():
                        task.cancel()
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)  # type: ignore[call-overload]
            if transport is not None or not tasks:
                if asyncio.get_running_loop().time() - started >= 60:
                    delay = 1.0
                try:
                    await asyncio.wait_for(stream._stop.wait(), timeout=delay + jitter_uniform(0, delay / 4))
                except TimeoutError:
                    delay = min(30.0, delay * 2)
    finally:
        if predecessor is not None:
            await _close_socket(predecessor)
            if predecessor_connected and on_disconnected is not None:
                on_disconnected()
        for task in retiring:
            task.cancel()
        await asyncio.gather(*retiring, return_exceptions=True)


class BinanceShardedWS:
    """Configurable sharded picows client for Binance USD-M (/ws, /market/ws) and Spot (/ws)."""

    def __init__(
        self,
        items: Sequence[str],
        *,
        market: str = "futures",
        stream_prefix: str = "binance",
        chunk_size: int = MAX_STREAMS_PER_SOCKET,
        max_chunk_size: int = MAX_STREAMS_PER_SOCKET,
        shard_keys: Sequence[str] | None = None,
        on_connected: Callable[[str], None] | None = None,
        on_disconnected: Callable[[str], None] | None = None,
        on_data_frame: Callable[[str], None] | None = None,
        rotate_after_s: float = _ROTATE_AFTER_S,
        overlap_s: float = _OVERLAP_S,
    ) -> None:
        self._market = market
        self._stream_prefix = stream_prefix
        self._on_connected = on_connected
        self._on_disconnected = on_disconnected
        self._on_data_frame = on_data_frame
        self._chunk_size = max(1, min(chunk_size, max_chunk_size))
        self._rotate_after_s = rotate_after_s
        self._overlap_s = overlap_s
        self.shards = [tuple(items[i:i + self._chunk_size]) for i in range(0, len(items), self._chunk_size)]
        self.shard_keys = tuple(shard_keys) if shard_keys is not None else tuple(
            f"{stream_prefix}:{idx}" for idx in range(len(self.shards))
        )
        self._stop = asyncio.Event()
        self._desired_params: dict[str, tuple[str, ...]] = {}
        self._subscription_updates: dict[str, asyncio.Event] = {}
        self.messages = 0
        self.errors = 0
        self.connections = 0
        self.message_errors = 0
        self.decode_errors = 0
        self._errors_by_stage: dict[str, int] = {}

    def _message_failed(self, stage: str) -> None:
        self.message_errors += 1
        self.decode_errors += stage == "decode"
        count = self._errors_by_stage.get(stage, 0) + 1
        self._errors_by_stage[stage] = count
        if count & (count - 1) == 0:
            logger.warning("Binance %s WS %s failed (%d)", self._stream_prefix, stage, count,
                           exc_info=stage in {"decode", "callback"})

    def stop(self) -> None:
        self._stop.set()

    def update_trade_members(self, shard_key: str, members: dict[str, str]) -> None:
        if isinstance(self, BinanceSpotTradesStream):
            self.spot_id_to_native = {instrument: symbol for symbol, instrument in members.items()}
        desired = tuple(self._build_params(tuple(members.values())))
        self._desired_params[shard_key] = desired
        self._subscription_updates.setdefault(shard_key, asyncio.Event()).set()

    def _build_params(self, shard: Sequence[str]) -> list[str]:
        return list(shard)

    def _dispatch_message(self, shard_key: str, msg: object) -> None:
        raise NotImplementedError

    async def _run_shard(self, shard_key: str, shard: Sequence[str]) -> None:
        params = self._build_params(shard)
        url = binance_ws_url(params[0], market=self._market)
        on_df = self._on_data_frame
        on_conn = self._on_connected
        on_disc = self._on_disconnected
        await _run_socket(
            self,
            params,
            f"{self._stream_prefix} shard {shard_key} ({len(params)} streams)",
            url=url,
            shard_key=shard_key,
            on_message=lambda msg, k=shard_key: self._dispatch_message(k, msg),
            on_data_frame=(lambda k=shard_key: on_df(k)) if on_df is not None else None,
            on_connected=(lambda k=shard_key: on_conn(k)) if on_conn is not None else None,
            on_disconnected=(lambda k=shard_key: on_disc(k)) if on_disc is not None else None,
        )

    async def run(self) -> None:
        if not self.shards:
            await self._stop.wait()
            return
        tasks = [asyncio.create_task(self._run_shard(key, shard)) for key, shard in zip(self.shard_keys, self.shards)]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


class BinanceMinuteFirehose(BinanceShardedWS):
    """Sharded direct WebSocket client for Binance USD-M 1m klines."""

    def __init__(self, symbols: Sequence[str], *, on_kline: Callable[[dict, int | None, int | None], None],
                 chunk_size: int = MAX_STREAMS_PER_SOCKET, **kw) -> None:
        self.symbols = tuple(dict.fromkeys(s.upper() for s in symbols if s))
        self._on_kline = on_kline
        self._seen_closed: dict[str, int] = {}
        super().__init__(self.symbols, market="futures", stream_prefix="binanceusdm:minute",
                         chunk_size=chunk_size, max_chunk_size=190, **kw)

    def _build_params(self, shard: Sequence[str]) -> list[str]:
        return [f"{sym.lower()}@kline_1m" for sym in shard]

    def _dispatch_message(self, shard_key: str, msg: object) -> None:
        data = msg.get("data") if isinstance(msg, dict) and "data" in msg else msg
        row = data.get("k") if isinstance(data, dict) else None
        if not isinstance(row, dict):
            return
        symbol, opened = row.get("s"), row.get("t")
        if not symbol or opened is None:
            return
        ts = int(opened)
        if self._seen_closed.get(symbol, -1) >= ts:
            return
        self._on_kline(
            row,
            data.get("E") if isinstance(data, dict) else None,
            msg.get("_edgehunter_received_ms") if isinstance(msg, dict) else None,
        )
        if row.get("x") is True:
            self._seen_closed[symbol] = ts
        self.messages += 1


class BinanceGlobalStream(BinanceShardedWS):
    """Direct picows client for Binance !markPrice@arr@1s, !ticker@arr, and !forceOrder@arr."""

    def __init__(self, *, on_mark_prices: Callable[[list[dict], int], None] | None = None,
                 on_tickers: Callable[[list[dict], int], None] | None = None,
                 on_force_order: Callable[[dict], None] | None = None, **kw) -> None:
        self._on_mark_prices = on_mark_prices
        self._on_tickers = on_tickers
        self._on_force_order = on_force_order
        params = ["!markPrice@arr@1s", "!ticker@arr"]
        if on_force_order is not None:
            params.append("!forceOrder@arr")
        super().__init__(params, market="futures", stream_prefix="binanceusdm:global", chunk_size=len(params), **kw)

    def _dispatch_message(self, shard_key: str, msg: object) -> None:
        if isinstance(msg, dict) and "data" in msg:
            msg = msg["data"]
        if isinstance(msg, dict):
            if msg.get("e") == "forceOrder" and self._on_force_order is not None:
                self.messages += 1
                self._on_force_order(msg)
            return
        if not isinstance(msg, list):
            return
        rows = [row for row in msg if isinstance(row, dict) and row.get("st") in (None, 1)]
        if not rows:
            return
        ev = rows[0].get("e")
        received_ms = time.time_ns() // 1_000_000
        self.messages += 1
        if ev == "markPriceUpdate" and self._on_mark_prices is not None:
            self._on_mark_prices(rows, received_ms)
        elif ev == "24hrTicker" and self._on_tickers is not None:
            self._on_tickers(rows, received_ms)


class BinanceFuturesHotStream(BinanceShardedWS):
    """Direct sharded picows client for Binance USD-M @aggTrade on /market/ws."""

    def __init__(self, symbols: Sequence[str], *,
                 on_agg_trade: Callable[[str, str, int, int, float, float, str], None],
                 chunk_size: int = MAX_STREAMS_PER_SOCKET, **kw) -> None:
        self.symbols = tuple(dict.fromkeys(s.upper() for s in symbols if s))
        self._on_agg_trade = on_agg_trade
        super().__init__(self.symbols, market="futures", stream_prefix="binanceusdm:hot",
                         chunk_size=chunk_size, **kw)

    def _build_params(self, shard: Sequence[str]) -> list[str]:
        return [f"{sym.lower()}@aggTrade" for sym in shard]

    def _dispatch_message(self, shard_key: str, msg: object) -> None:
        data = msg.get("data") if isinstance(msg, dict) and "data" in msg else msg
        if not isinstance(data, dict) or data.get("e") != "aggTrade":
            return
        symbol, agg_id, ts_ms = data.get("s"), data.get("a"), data.get("T")
        if not symbol or agg_id is None or ts_ms is None:
            return
        self.messages += 1
        self._on_agg_trade(
            shard_key, symbol, int(ts_ms), int(agg_id),
            float(data["p"]), float(data["q"]), "sell" if data.get("m") else "buy",
        )


class BinanceFuturesDepthStream(BinanceShardedWS):
    """Direct sharded picows client for Binance USD-M @depth20 on public /ws."""

    def __init__(self, symbols: Sequence[str], *,
                 on_depth20: Callable[[str, int, tuple[tuple[float, float], ...], tuple[tuple[float, float], ...]], None],
                 chunk_size: int = MAX_STREAMS_PER_SOCKET, depth_rate_ms: int = 500, **kw) -> None:
        self.symbols = tuple(dict.fromkeys(s.upper() for s in symbols if s))
        self._on_depth20 = on_depth20
        self._depth_rate_ms = depth_rate_ms
        super().__init__(self.symbols, market="futures", stream_prefix="binanceusdm:depth",
                         chunk_size=chunk_size, **kw)

    def _build_params(self, shard: Sequence[str]) -> list[str]:
        return [f"{sym.lower()}@depth20@{self._depth_rate_ms}ms" for sym in shard]

    def _dispatch_message(self, shard_key: str, msg: object) -> None:
        data = msg.get("data") if isinstance(msg, dict) and "data" in msg else msg
        if not isinstance(data, dict) or data.get("e") != "depthUpdate":
            return
        symbol, raw_bids, raw_asks = data.get("s"), data.get("b"), data.get("a")
        if not symbol or raw_bids is None or raw_asks is None:
            return
        ts_ms = int(data.get("T") or data.get("E") or 0)
        bids = tuple((float(p), float(q)) for p, q in raw_bids[:20])
        asks = tuple((float(p), float(q)) for p, q in raw_asks[:20])
        self.messages += 1
        self._on_depth20(symbol, ts_ms, bids, asks)


NATIVE_KLINE_TIMEFRAMES = ("5m", "15m", "1h", "4h", "1d", "1w")


class BinanceMacroKlinesStream(BinanceShardedWS):
    """Direct sharded picows client for Binance USD-M native klines (5m, 15m, 1h, 4h, 1d, 1w)."""

    def __init__(self, symbols: Sequence[str], *, on_kline: Callable[[dict, int | None], None],
                 timeframes: Sequence[str] = NATIVE_KLINE_TIMEFRAMES,
                 chunk_size: int = 30, **kw) -> None:
        self.symbols = tuple(dict.fromkeys(s.upper() for s in symbols if s))
        self.timeframes = tuple(timeframes)
        self._on_kline = on_kline
        self._seen_closed: dict[tuple[str, str], int] = {}
        max_symbols = max(1, 200 // max(1, len(self.timeframes)))
        effective_chunk = min(chunk_size, max_symbols)
        super().__init__(self.symbols, market="futures", stream_prefix="binanceusdm:native_klines",
                         chunk_size=effective_chunk, max_chunk_size=max_symbols, **kw)

    def _build_params(self, shard: Sequence[str]) -> list[str]:
        return [f"{sym.lower()}@kline_{tf}" for sym in shard for tf in self.timeframes]

    def _dispatch_message(self, shard_key: str, msg: object) -> None:
        data = msg.get("data") if isinstance(msg, dict) and "data" in msg else msg
        row = data.get("k") if isinstance(data, dict) else None
        if not isinstance(row, dict):
            return
        symbol, tf, opened = row.get("s"), row.get("i"), row.get("t")
        if not symbol or not tf or opened is None:
            return
        ts = int(opened)
        key = (symbol, tf)
        if self._seen_closed.get(key, -1) >= ts:
            return
        self._on_kline(row, data.get("E") if isinstance(data, dict) else None)
        if row.get("x") is True:
            self._seen_closed[key] = ts
        self.messages += 1


BinanceNativeKlinesStream = BinanceMacroKlinesStream


class BinanceSpotTradesStream(BinanceShardedWS):
    """Direct sharded picows client for Binance Spot @aggTrade streams."""

    def __init__(self, spot_id_to_native: dict[str, str], *,
                 on_agg_trade: Callable[[str, str, int, int, float, float, str], None],
                 chunk_size: int = MAX_STREAMS_PER_SOCKET, **kw) -> None:
        self.spot_id_to_native = {k.upper(): v for k, v in spot_id_to_native.items() if k and v}
        self._spot_ids = sorted(self.spot_id_to_native)
        self._on_agg_trade = on_agg_trade
        super().__init__(self._spot_ids, market="spot", stream_prefix="binance-spot:trades",
                         chunk_size=chunk_size, **kw)

    def _build_params(self, shard: Sequence[str]) -> list[str]:
        return [f"{spot_id.lower()}@aggTrade" for spot_id in shard]

    def _dispatch_message(self, shard_key: str, msg: object) -> None:
        data = msg.get("data") if isinstance(msg, dict) and "data" in msg else msg
        if not isinstance(data, dict) or data.get("e") != "aggTrade":
            return
        spot_id, agg_id, ts_ms = data.get("s"), data.get("a"), data.get("T")
        native = self.spot_id_to_native.get(spot_id) if spot_id else None
        if not native or agg_id is None or ts_ms is None:
            return
        self.messages += 1
        self._on_agg_trade(
            shard_key, native, int(ts_ms), int(agg_id),
            float(data["p"]), float(data["q"]), "sell" if data.get("m") else "buy",
        )
