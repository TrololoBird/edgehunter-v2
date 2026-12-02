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
_ROTATE_AFTER_S = 23 * 3600.0
_OVERLAP_S = 10.0


class _KlineListener(picows.WSListener):
    def __init__(self, on_message: Callable[[object], None], on_error: Callable[[], None]) -> None:
        self._on_message = on_message
        self._on_error = on_error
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
            self._on_message(msg)
        except Exception:
            self._on_error()


async def _retire_socket(transport, delay: float) -> None:
    try:
        await asyncio.sleep(delay)
    finally:
        transport.disconnect()


async def _run_socket(stream, subscribe, description: str) -> None:
    delay = 1.0
    retiring = set()
    predecessor = None
    try:
        while not stream._stop.is_set():
            transport = None
            started = asyncio.get_running_loop().time()
            tasks = ()
            try:
                listener = _KlineListener(stream._dispatch, stream._message_failed)
                transport, _ = await picows.ws_connect(
                    lambda: listener, _FSTREAM_WS, enable_auto_ping=True,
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
                    if predecessor is not None:
                        task = asyncio.create_task(_retire_socket(predecessor, stream._overlap_s))
                        retiring.add(task)
                        task.add_done_callback(retiring.discard)
                        predecessor = None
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
                transport = None
                delay = 1.0
            except Exception as exc:
                stream.errors += 1
                logger.warning("picows %s: %s: %s", description, type(exc).__name__, exc)
            finally:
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
    """Direct picows client for Binance !markPrice@arr@1s and !ticker@arr."""

    def __init__(
        self,
        *,
        on_mark_prices: Callable[[list[dict]], None] | None = None,
        on_tickers: Callable[[list[dict]], None] | None = None,
        rotate_after_s: float = _ROTATE_AFTER_S,
        overlap_s: float = _OVERLAP_S,
    ) -> None:
        self._on_mark_prices = on_mark_prices
        self._on_tickers = on_tickers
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
        async def subscribe(listener, transport):
            await listener.subscribe(transport, ["!markPrice@arr@1s", "!ticker@arr"], 1)

        await _run_socket(self, subscribe, "global stream")
