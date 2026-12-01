"""Read closed spot candles for a Binance perpetual breakout update."""

import asyncio
import math
import re

import aiohttp

from engine.microstructure import MINUTE


async def spot_closes(session: aiohttp.ClientSession, symbol: str, close_ms: int) -> dict[str, dict]:
    if not re.fullmatch(r"[A-Z0-9]+USDT", symbol):
        return {}
    start = close_ms - MINUTE
    gate_pair = symbol.removesuffix("USDT") + "_USDT"
    sources = {
        "gate": ("https://api.gateio.ws/api/v4/spot/candlesticks",
                 {"currency_pair": gate_pair, "interval": "1m", "limit": 5}),
        "mexc": ("https://api.mexc.com/api/v3/klines",
                 {"symbol": symbol, "interval": "1m", "limit": 5}),
    }

    async def read(venue, url, params):
        try:
            async with session.get(url, params=params) as response:
                response.raise_for_status()
                bars = await response.json()
            for row in bars:
                if venue == "gate":
                    if int(row[0]) * 1000 != start or str(row[7]).lower() != "true":
                        continue
                    close, low, quote = float(row[2]), float(row[4]), float(row[1])
                else:
                    if int(row[0]) != start or int(row[6]) > close_ms:
                        continue
                    close, low, quote = float(row[4]), float(row[3]), float(row[7])
                if all(math.isfinite(v) and v > 0 for v in (close, low, quote)):
                    return venue, {"close": close, "low": low, "quote_volume": quote, "ts_ms": close_ms}
        except (aiohttp.ClientError, TimeoutError, ValueError, TypeError, KeyError, IndexError):
            pass
        return venue, None

    rows = await asyncio.gather(*(read(venue, url, params) for venue, (url, params) in sources.items()))
    return {venue: row for venue, row in rows if row is not None}
