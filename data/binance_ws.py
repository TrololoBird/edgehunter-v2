"""Direct picows + orjson Binance USD-M 1m kline firehose with 23h Blue-Green rotation."""

from __future__ import annotations

import asyncio
import logging
import random
from typing import Callable, Sequence

import orjson
import picows

logger = logging.getLogger(__name__)

_FSTREAM_WS = "wss://fstream.binance.com/market/ws"
_FSTREAM_DEPTH_WS = "wss://fstream.binance.com/ws"
_SPOT_WS = "wss://stream.binance.com:9443/ws"
_ROTATE_AFTER_S = 23 * 3600.0
_OVERLAP_S = 10.0


class _KlineListener(picows.WSListener):
    def __init__(
        self,
        on_message: Callable[[object], None],
        on_error: Callable[[], None],
        on_heartbeat: Callable[[], None] | None = None,
    ) -> None:
        self._on_message = on_message
        self._on_error = on_error
        self._on_heartbeat = on_heartbeat
        self._buf = bytearray()
        self._acknowledgements: dict[int, asyncio.Future] = {}

    async def subscribe(self, transport, params, request_id: int) -> None:
        ack = asyncio.get_running_loop().create_future()
        self._acknowledgements[request_id] = ack
        try:
            transport.send(picows.WSMsgType.TEXT, orjson.dumps({
                "method": "SUBSCRIBE", "params": params, "id": request_id,
            }))
            async with asyncio.timeout(30):
                await ack
        finally:
            self._acknowledgements.pop(request_id, None)

    def on_ws_frame(self, transport: picows.WSTransport, frame: picows.WSFrame) -> None:
        if frame.msg_type in (picows.WSMsgType.PING, picows.WSMsgType.PONG):
            if self._on_heartbeat is not None:
                self._on_heartbeat()
            return
        if frame.msg_type not in (picows.WSMsgType.TEXT, picows.WSMsgType.BINARY, picows.WSMsgType.CONTINUATION):
            return
        payload = frame.get_payload_as_bytes()
        if not frame.fin:
            self._buf.extend(payload)
            return
        if self._buf:
            self._buf.extend(payload)
            payload = bytes(self._buf)
            self._buf.clear()
        try:
            msg = orjson.loads(payload)
            if isinstance(msg, dict) and isinstance(msg.get("id"), int):
                ack = self._acknowledgements.get(msg["id"])
                if ack is not None and not ack.done():
                    if "result" in msg and msg["result"] is None:
                        ack.set_result(None)
                    else:
                        ack.set_exception(RuntimeError(f"Binance subscription rejected: {msg.get('code', msg.get('error'))}"))
                return
            if self._on_heartbeat is not None:
                self._on_heartbeat()
            self._on_message(msg)
        except Exception:
            self._on_error()


async def _retire_socket(transport, delay: float, on_close: Callable[[], None] | None = None) -> None:
    try:
        await asyncio.sleep(delay)
    finally:
        transport.disconnect()
        if on_close is not None:
            on_close()


async def _run_socket(
    stream,
    subscribe,
    description: str,
    *,
    url: str = _FSTREAM_WS,
    on_message: Callable[[object], None] | None = None,
    on_heartbeat: Callable[[], None] | None = None,
    on_connected: Callable[[], None] | None = None,
    on_disconnected: Callable[[], None] | None = None,
) -> None:
    delay = 1.0
    retiring = set()
    predecessor = None
    predecessor_connected = False
    dispatch = on_message or stream._dispatch
    try:
        while not stream._stop.is_set():
            transport = None
            connected = False
            started = asyncio.get_running_loop().time()
            tasks = ()
            try:
                listener = _KlineListener(dispatch, stream._message_failed, on_heartbeat=on_heartbeat)
                transport, _ = await picows.ws_connect(
                    lambda: listener, url, enable_auto_ping=True,
                    auto_ping_idle_timeout=15.0, auto_ping_reply_timeout=10.0,
                    auto_ping_strategy=picows.WSAutoPingStrategy.PING_WHEN_IDLE,
                )
                stream.connections += 1
                disconnect = asyncio.create_task(transport.wait_disconnected())
                stop = asyncio.create_task(stream._stop.wait())
                subscription = asyncio.create_task(subscribe(listener, transport))
                tasks = disconnect, stop, subscription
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
                    done, _ = await asyncio.wait(
                        (disconnect, stop), timeout=stream._rotate_after_s,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                if stop in done:
                    return
                if disconnect in done:
                    await disconnect
                    raise ConnectionError("Binance WebSocket closed")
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
                    transport.disconnect()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)
            if transport is not None or not tasks:
                if asyncio.get_running_loop().time() - started >= 60:
                    delay = 1.0
                try:
                    await asyncio.wait_for(stream._stop.wait(), timeout=delay + random.uniform(0, delay / 4))
                except TimeoutError:
                    delay = min(30.0, delay * 2)
    finally:
        if predecessor is not None:
            predecessor.disconnect()
            if predecessor_connected and on_disconnected is not None:
                on_disconnected()
        for task in retiring:
            task.cancel()
        await asyncio.gather(*retiring, return_exceptions=True)


class BinanceMinuteFirehose:
    """Sharded direct WebSocket client for all Binance USD-M 1m klines."""

    def __init__(
        self,
        symbols: Sequence[str],
        *,
        on_kline: Callable[[dict, int | None], None],
        chunk_size: int = 180,
        rotate_after_s: float = _ROTATE_AFTER_S,
        overlap_s: float = _OVERLAP_S,
    ) -> None:
        self.symbols = tuple(dict.fromkeys(s.upper() for s in symbols if s))
        self._on_kline = on_kline
        self._chunk_size = max(1, min(chunk_size, 190))
        self._rotate_after_s = rotate_after_s
        self._overlap_s = overlap_s
        self._stop = asyncio.Event()
        self._seen_closed: dict[str, int] = {}
        self.messages = 0
        self.errors = 0
        self.connections = 0
        self.message_errors = 0

    def _message_failed(self) -> None:
        self.message_errors += 1
        if self.message_errors & (self.message_errors - 1) == 0:
            logger.exception("Binance WebSocket message processing failed (%d)", self.message_errors)

    def stop(self) -> None:
        self._stop.set()

    def _dispatch(self, msg: object) -> None:
        if not isinstance(msg, dict):
            return
        data = msg.get("data") if "data" in msg else msg
        if not isinstance(data, dict):
            return
        row = data.get("k")
        if not isinstance(row, dict):
            return
        symbol = row.get("s")
        opened = row.get("t")
        if not symbol or opened is None:
            return
        ts = int(opened)
        if self._seen_closed.get(symbol, -1) >= ts:
            return
        self._on_kline(row, data.get("E"))
        if row.get("x") is True:
            self._seen_closed[symbol] = ts
        self.messages += 1

    async def _run_shard(self, shard: Sequence[str]) -> None:
        async def subscribe(listener, transport):
            params = [f"{symbol.lower()}@kline_1m" for symbol in shard]
            for idx in range(0, len(params), 40):
                await listener.subscribe(transport, params[idx:idx + 40], idx // 40 + 1)
                if idx + 40 < len(params):
                    await asyncio.sleep(0.25)

        await _run_socket(self, subscribe, f"minute shard ({len(shard)} symbols)")

    async def run(self) -> None:
        if not self.symbols:
            await self._stop.wait()
            return
        shards = [self.symbols[i:i + self._chunk_size] for i in range(0, len(self.symbols), self._chunk_size)]
        tasks = [asyncio.create_task(self._run_shard(shard)) for shard in shards]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


class BinanceGlobalStream:
    """Direct picows client for Binance !markPrice@arr@1s, !ticker@arr, and !forceOrder@arr."""

    def __init__(
        self,
        *,
        on_mark_prices: Callable[[list[dict]], None] | None = None,
        on_tickers: Callable[[list[dict]], None] | None = None,
        on_force_order: Callable[[dict], None] | None = None,
        rotate_after_s: float = _ROTATE_AFTER_S,
        overlap_s: float = _OVERLAP_S,
    ) -> None:
        self._on_mark_prices = on_mark_prices
        self._on_tickers = on_tickers
        self._on_force_order = on_force_order
        self._rotate_after_s = rotate_after_s
        self._overlap_s = overlap_s
        self._stop = asyncio.Event()
        self.messages = 0
        self.errors = 0
        self.connections = 0
        self.message_errors = 0

    def _message_failed(self) -> None:
        self.message_errors += 1
        if self.message_errors & (self.message_errors - 1) == 0:
            logger.exception("Binance WebSocket message processing failed (%d)", self.message_errors)

    def stop(self) -> None:
        self._stop.set()

    def _dispatch(self, msg: object) -> None:
        if isinstance(msg, dict) and "data" in msg:
            msg = msg["data"]
        if isinstance(msg, dict):
            if msg.get("e") == "forceOrder" and self._on_force_order is not None:
                self.messages += 1
                self._on_force_order(msg)
            return
        if not isinstance(msg, list):
            return
        msg = [row for row in msg if isinstance(row, dict) and row.get("st") in (None, 1)]
        if not msg:
            return
        ev = msg[0].get("e")
        self.messages += 1
        if ev == "markPriceUpdate" and self._on_mark_prices is not None:
            self._on_mark_prices(msg)
        elif ev == "24hrTicker" and self._on_tickers is not None:
            self._on_tickers(msg)

    async def run(self) -> None:
        params = ["!markPrice@arr@1s", "!ticker@arr"]
        if self._on_force_order is not None:
            params.append("!forceOrder@arr")

        async def subscribe(listener, transport):
            await listener.subscribe(transport, params, 1)

        await _run_socket(self, subscribe, "global stream")


async def _subscribe_batched(listener, transport, params: Sequence[str]) -> None:
    for idx in range(0, len(params), 40):
        await listener.subscribe(transport, list(params[idx:idx + 40]), idx // 40 + 1)
        if idx + 40 < len(params):
            await asyncio.sleep(0.25)


class BinanceFuturesHotStream:
    """Direct sharded picows client for Binance USD-M @aggTrade on /market/ws."""

    def __init__(
        self,
        symbols: Sequence[str],
        *,
        on_agg_trade: Callable[[str, str, int, int, float, float, str], None],
        on_connected: Callable[[str], None] | None = None,
        on_disconnected: Callable[[str], None] | None = None,
        on_heartbeat: Callable[[str], None] | None = None,
        shard_keys: Sequence[str] | None = None,
        chunk_size: int = 70,
        rotate_after_s: float = _ROTATE_AFTER_S,
        overlap_s: float = _OVERLAP_S,
    ) -> None:
        self.symbols = tuple(dict.fromkeys(s.upper() for s in symbols if s))
        self._on_agg_trade = on_agg_trade
        self._on_connected = on_connected
        self._on_disconnected = on_disconnected
        self._on_heartbeat = on_heartbeat
        self._chunk_size = max(1, min(chunk_size, 180))
        self._rotate_after_s = rotate_after_s
        self._overlap_s = overlap_s
        self.shards = [self.symbols[i:i + self._chunk_size] for i in range(0, len(self.symbols), self._chunk_size)]
        self.shard_keys = tuple(shard_keys) if shard_keys is not None else tuple(
            f"binanceusdm:hot:{idx}" for idx in range(len(self.shards))
        )
        self._stop = asyncio.Event()
        self.messages = 0
        self.errors = 0
        self.connections = 0
        self.message_errors = 0

    def _message_failed(self) -> None:
        self.message_errors += 1
        if self.message_errors & (self.message_errors - 1) == 0:
            logger.exception("Binance futures hot WS processing failed (%d)", self.message_errors)

    def stop(self) -> None:
        self._stop.set()

    def _dispatch_message(self, shard_key: str, msg: object) -> None:
        if not isinstance(msg, dict):
            return
        data = msg.get("data") if "data" in msg else msg
        if not isinstance(data, dict) or data.get("e") != "aggTrade":
            return
        symbol = data.get("s")
        agg_id = data.get("a")
        ts_ms = data.get("T")
        if not symbol or agg_id is None or ts_ms is None:
            return
        price = float(data["p"])
        qty = float(data["q"])
        side = "sell" if data.get("m") else "buy"
        self.messages += 1
        self._on_agg_trade(shard_key, symbol, int(ts_ms), int(agg_id), price, qty, side)

    def _dispatch(self, msg: object) -> None:
        self._dispatch_message(self.shard_keys[0] if self.shard_keys else "binanceusdm:hot:0", msg)

    async def _run_shard(self, shard_key: str, shard: Sequence[str]) -> None:
        params = [f"{sym.lower()}@aggTrade" for sym in shard]

        async def subscribe(listener, transport):
            await _subscribe_batched(listener, transport, params)

        await _run_socket(
            self,
            subscribe,
            f"futures hot shard {shard_key} ({len(shard)} symbols)",
            url=_FSTREAM_WS,
            on_message=lambda msg, k=shard_key: self._dispatch_message(k, msg),
            on_heartbeat=(lambda k=shard_key: self._on_heartbeat(k)) if self._on_heartbeat is not None else None,
            on_connected=(lambda k=shard_key: self._on_connected(k)) if self._on_connected is not None else None,
            on_disconnected=(lambda k=shard_key: self._on_disconnected(k)) if self._on_disconnected is not None else None,
        )

    async def run(self) -> None:
        if not self.shards:
            await self._stop.wait()
            return
        tasks = [
            asyncio.create_task(self._run_shard(key, shard))
            for key, shard in zip(self.shard_keys, self.shards)
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


class BinanceFuturesDepthStream:
    """Direct sharded picows client for Binance USD-M @depth20 on /ws."""

    def __init__(
        self,
        symbols: Sequence[str],
        *,
        on_depth20: Callable[[str, int, tuple[tuple[float, float], ...], tuple[tuple[float, float], ...]], None],
        on_connected: Callable[[str], None] | None = None,
        on_disconnected: Callable[[str], None] | None = None,
        on_heartbeat: Callable[[str], None] | None = None,
        shard_keys: Sequence[str] | None = None,
        chunk_size: int = 35,
        depth_rate_ms: int = 500,
        rotate_after_s: float = _ROTATE_AFTER_S,
        overlap_s: float = _OVERLAP_S,
    ) -> None:
        self.symbols = tuple(dict.fromkeys(s.upper() for s in symbols if s))
        self._on_depth20 = on_depth20
        self._on_connected = on_connected
        self._on_disconnected = on_disconnected
        self._on_heartbeat = on_heartbeat
        self._chunk_size = max(1, min(chunk_size, 180))
        self._depth_rate_ms = depth_rate_ms
        self._rotate_after_s = rotate_after_s
        self._overlap_s = overlap_s
        self.shards = [self.symbols[i:i + self._chunk_size] for i in range(0, len(self.symbols), self._chunk_size)]
        self.shard_keys = tuple(shard_keys) if shard_keys is not None else tuple(
            f"binanceusdm:depth:{idx}" for idx in range(len(self.shards))
        )
        self._stop = asyncio.Event()
        self.messages = 0
        self.errors = 0
        self.connections = 0
        self.message_errors = 0

    def _message_failed(self) -> None:
        self.message_errors += 1
        if self.message_errors & (self.message_errors - 1) == 0:
            logger.exception("Binance futures depth WS processing failed (%d)", self.message_errors)

    def stop(self) -> None:
        self._stop.set()

    def _dispatch(self, msg: object) -> None:
        if not isinstance(msg, dict):
            return
        data = msg.get("data") if "data" in msg else msg
        if not isinstance(data, dict) or data.get("e") != "depthUpdate":
            return
        symbol = data.get("s")
        raw_bids = data.get("b")
        raw_asks = data.get("a")
        if not symbol or raw_bids is None or raw_asks is None:
            return
        ts_ms = int(data.get("T") or data.get("E") or 0)
        bids = tuple((float(p), float(q)) for p, q in raw_bids[:20])
        asks = tuple((float(p), float(q)) for p, q in raw_asks[:20])
        self.messages += 1
        self._on_depth20(symbol, ts_ms, bids, asks)

    async def _run_shard(self, shard_key: str, shard: Sequence[str]) -> None:
        params = [f"{sym.lower()}@depth20@{self._depth_rate_ms}ms" for sym in shard]

        async def subscribe(listener, transport):
            await _subscribe_batched(listener, transport, params)

        await _run_socket(
            self,
            subscribe,
            f"futures depth shard {shard_key} ({len(shard)} symbols)",
            url=_FSTREAM_DEPTH_WS,
            on_heartbeat=(lambda k=shard_key: self._on_heartbeat(k)) if self._on_heartbeat is not None else None,
            on_connected=(lambda k=shard_key: self._on_connected(k)) if self._on_connected is not None else None,
            on_disconnected=(lambda k=shard_key: self._on_disconnected(k)) if self._on_disconnected is not None else None,
        )

    async def run(self) -> None:
        if not self.shards:
            await self._stop.wait()
            return
        tasks = [
            asyncio.create_task(self._run_shard(key, shard))
            for key, shard in zip(self.shard_keys, self.shards)
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


class BinanceMacroKlinesStream:
    """Direct sharded picows client for Binance USD-M 1d & 1w klines."""

    def __init__(
        self,
        symbols: Sequence[str],
        *,
        on_kline: Callable[[dict, int | None], None],
        on_connected: Callable[[str], None] | None = None,
        on_disconnected: Callable[[str], None] | None = None,
        shard_keys: Sequence[str] | None = None,
        chunk_size: int = 90,
        rotate_after_s: float = _ROTATE_AFTER_S,
        overlap_s: float = _OVERLAP_S,
    ) -> None:
        self.symbols = tuple(dict.fromkeys(s.upper() for s in symbols if s))
        self._on_kline = on_kline
        self._on_connected = on_connected
        self._on_disconnected = on_disconnected
        self._chunk_size = max(1, min(chunk_size, 95))
        self._rotate_after_s = rotate_after_s
        self._overlap_s = overlap_s
        self.shards = [self.symbols[i:i + self._chunk_size] for i in range(0, len(self.symbols), self._chunk_size)]
        self.shard_keys = tuple(shard_keys) if shard_keys is not None else tuple(
            f"binanceusdm:macro_klines:{idx}" for idx in range(len(self.shards))
        )
        self._seen_closed: dict[tuple[str, str], int] = {}
        self._stop = asyncio.Event()
        self.messages = 0
        self.errors = 0
        self.connections = 0
        self.message_errors = 0

    def _message_failed(self) -> None:
        self.message_errors += 1
        if self.message_errors & (self.message_errors - 1) == 0:
            logger.exception("Binance macro kline WS processing failed (%d)", self.message_errors)

    def stop(self) -> None:
        self._stop.set()

    def _dispatch(self, msg: object) -> None:
        if not isinstance(msg, dict):
            return
        data = msg.get("data") if "data" in msg else msg
        if not isinstance(data, dict):
            return
        row = data.get("k")
        if not isinstance(row, dict):
            return
        symbol, tf, opened = row.get("s"), row.get("i"), row.get("t")
        if not symbol or not tf or opened is None:
            return
        ts = int(opened)
        key = (symbol, tf)
        if self._seen_closed.get(key, -1) >= ts:
            return
        self._on_kline(row, data.get("E"))
        if row.get("x") is True:
            self._seen_closed[key] = ts
        self.messages += 1

    async def _run_shard(self, shard_key: str, shard: Sequence[str]) -> None:
        params = [f"{sym.lower()}@kline_{tf}" for sym in shard for tf in ("1d", "1w")]

        async def subscribe(listener, transport):
            await _subscribe_batched(listener, transport, params)

        await _run_socket(
            self,
            subscribe,
            f"macro klines shard {shard_key} ({len(shard)} symbols)",
            url=_FSTREAM_WS,
            on_connected=(lambda k=shard_key: self._on_connected(k)) if self._on_connected is not None else None,
            on_disconnected=(lambda k=shard_key: self._on_disconnected(k)) if self._on_disconnected is not None else None,
        )

    async def run(self) -> None:
        if not self.shards:
            await self._stop.wait()
            return
        tasks = [
            asyncio.create_task(self._run_shard(key, shard))
            for key, shard in zip(self.shard_keys, self.shards)
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


class BinanceSpotTradesStream:
    """Direct sharded picows client for Binance Spot @aggTrade streams."""

    def __init__(
        self,
        spot_id_to_native: dict[str, str],
        *,
        on_agg_trade: Callable[[str, str, int, int, float, float, str], None],
        on_connected: Callable[[str], None] | None = None,
        on_disconnected: Callable[[str], None] | None = None,
        on_heartbeat: Callable[[str], None] | None = None,
        shard_keys: Sequence[str] | None = None,
        chunk_size: int = 90,
        rotate_after_s: float = _ROTATE_AFTER_S,
        overlap_s: float = _OVERLAP_S,
    ) -> None:
        self.spot_id_to_native = {k.upper(): v for k, v in spot_id_to_native.items() if k and v}
        self._spot_ids = sorted(self.spot_id_to_native)
        self._on_agg_trade = on_agg_trade
        self._on_connected = on_connected
        self._on_disconnected = on_disconnected
        self._on_heartbeat = on_heartbeat
        self._chunk_size = max(1, min(chunk_size, 180))
        self._rotate_after_s = rotate_after_s
        self._overlap_s = overlap_s
        self.shards = [self._spot_ids[i:i + self._chunk_size] for i in range(0, len(self._spot_ids), self._chunk_size)]
        self.shard_keys = tuple(shard_keys) if shard_keys is not None else tuple(
            f"binance-spot:trades:{idx}" for idx in range(len(self.shards))
        )
        self._stop = asyncio.Event()
        self.messages = 0
        self.errors = 0
        self.connections = 0
        self.message_errors = 0

    def _message_failed(self) -> None:
        self.message_errors += 1
        if self.message_errors & (self.message_errors - 1) == 0:
            logger.exception("Binance spot WS processing failed (%d)", self.message_errors)

    def stop(self) -> None:
        self._stop.set()

    def _dispatch_message(self, shard_key: str, msg: object) -> None:
        if not isinstance(msg, dict):
            return
        data = msg.get("data") if "data" in msg else msg
        if not isinstance(data, dict) or data.get("e") != "aggTrade":
            return
        spot_id = data.get("s")
        native = self.spot_id_to_native.get(spot_id) if spot_id else None
        agg_id = data.get("a")
        ts_ms = data.get("T")
        if not native or agg_id is None or ts_ms is None:
            return
        price = float(data["p"])
        qty = float(data["q"])
        side = "sell" if data.get("m") else "buy"
        self.messages += 1
        self._on_agg_trade(shard_key, native, int(ts_ms), int(agg_id), price, qty, side)

    def _dispatch(self, msg: object) -> None:
        self._dispatch_message(self.shard_keys[0] if self.shard_keys else "binance-spot:trades:0", msg)

    async def _run_shard(self, shard_key: str, shard: Sequence[str]) -> None:
        params = [f"{spot_id.lower()}@aggTrade" for spot_id in shard]

        async def subscribe(listener, transport):
            await _subscribe_batched(listener, transport, params)

        await _run_socket(
            self,
            subscribe,
            f"spot trades shard {shard_key} ({len(shard)} symbols)",
            url=_SPOT_WS,
            on_message=lambda msg, k=shard_key: self._dispatch_message(k, msg),
            on_heartbeat=(lambda k=shard_key: self._on_heartbeat(k)) if self._on_heartbeat is not None else None,
            on_connected=(lambda k=shard_key: self._on_connected(k)) if self._on_connected is not None else None,
            on_disconnected=(lambda k=shard_key: self._on_disconnected(k)) if self._on_disconnected is not None else None,
        )

    async def run(self) -> None:
        if not self.shards:
            await self._stop.wait()
            return
        tasks = [
            asyncio.create_task(self._run_shard(key, shard))
            for key, shard in zip(self.shard_keys, self.shards)
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
