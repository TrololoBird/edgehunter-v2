"""Exercise the real ingestion, RAM, ASGI and Parquet paths with synthetic input."""

import asyncio
import time

from fastapi.testclient import TestClient

from core.types import Candle
from data.ccxt_transport import DerivativePoint, MultiExchangeTransport
from data.instruments import AssetId, InstrumentId
from data.market_feed import BINANCE, MarketFeed
from delivery.web_api import create_app
from storage.parquet_recorder import ParquetRecorder


def test_multivenue_events_and_oi_reach_api_and_parquet(tmp_path):
    transport = MultiExchangeTransport()
    feed = MarketFeed(transport=transport)
    symbol = "BTCUSDT"
    feed.symbols = (symbol,)
    asset = AssetId("BTC")
    primary = InstrumentId(BINANCE, symbol, "BTC/USDT:USDT", asset, "USDT", "USDT", 1, 1)
    bybit = InstrumentId("bybit", symbol, "BTC/USDT:USDT", asset, "USDT", "USDT", 1, 1)
    transport.instruments.update({BINANCE: {symbol: primary}, "bybit": {symbol: bybit}})
    transport.by_asset[asset].extend((primary, bybit))
    now = time.time_ns() // 1_000_000 - 100
    feed._liquidations("bybit", [{"symbol": bybit.symbol, "timestamp": now, "side": "sell",
                                  "price": 100.0, "contracts": 3}], {bybit.symbol: symbol})
    transport.record_derivative(primary, DerivativePoint(now, 800.0, 0.001, 8))
    transport.record_derivative(bybit, DerivativePoint(now, 200.0, 0.002, 4))
    feed._publish_derivatives(symbol, asset)
    feed.store.append_flow(symbol, now + 1, spot_cvd=12, futures_cvd=20, oi_usd=None)
    archived = feed.store.latest_archival_flow(symbol, as_of_ms=time.time_ns() // 1_000_000)
    assert archived is not None

    async def write():
        recorder = ParquetRecorder(tmp_path / "parquet")
        await recorder.record_flow(symbol, archived)
        await recorder.close()

    asyncio.run(write())
    file, = (tmp_path / "parquet").rglob("*.parquet")
    row = ParquetRecorder.read(file).row(0, named=True)
    assert (row["spot_cvd"], row["futures_cvd"], row["oi_usd"]) == (12, 20, 1000)

    with TestClient(create_app(db_path=tmp_path / "test.db", feed=feed)) as client:
        liq = client.get("/api/liquidations", params={"symbol": symbol}).json()
        coin = client.get("/api/coin", params={"symbol": symbol}).json()
    assert liq["observed_events"] == coin["liquidation"]["observed_events"] == [{
        "ts_ms": now, "venue": "bybit", "side": "long", "price": 100.0, "notional_usd": 300.0,
    }]
    assert coin["derivatives"]["oi_usd"] == 1000
    assert coin["derivatives"]["funding_8h"] == 0.0016
    assert coin["derivatives"]["oi_venues"] == ["binanceusdm", "bybit"]


def test_cvd_seed_excludes_overlapping_trades_and_bad_candle_does_not_abort():
    feed = MarketFeed()
    symbol = "BTCUSDT"
    ccxt_symbol = "BTC/USDT:USDT"
    feed._ingest_klines(symbol, "1m", [
        [0, 10, 1, 8, 10, 5, 59999, 100, 1, 2, 60, 0],
        [60000, 10, 11, 8, 10, 5, 119999, 100, 1, 2, 60, 0],
    ], as_of_ms=120001)
    assert feed.stats.invalid_candles == 1
    assert feed.store.candles(symbol, "1m", as_of_ms=120000) == (
        Candle(60000, 10, 11, 8, 10, 5, 100, 60),)
    feed._trades(BINANCE, [
        {"symbol": ccxt_symbol, "timestamp": 119999, "cost": 7., "side": "buy"},
        {"symbol": ccxt_symbol, "timestamp": 120000, "cost": 5., "side": "buy"},
    ], {ccxt_symbol: symbol})
    assert feed._seed_futures_cvd_from_closed_1m(symbol, as_of_ms=120001) == 1
    assert feed._futures_cvd[symbol] == 25
