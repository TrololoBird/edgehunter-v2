import json

from core.types import Candle, MarketSnapshot
from data.binance_ws import (
    BinanceFuturesDepthStream,
    BinanceFuturesHotStream,
    BinanceGlobalStream,
    BinanceMacroKlinesStream,
    BinanceSpotTradesStream,
    binance_ws_url,
)
from data.feed_values import now_ms
from data.market_feed import MarketFeed
from engine.coin_state import CoinStates, build_coin_state
from engine.levels import LevelEngine
from snapshot.store import FlowPoint, TIMEFRAME_MS
from storage.repos.runtime import CoinAnalysisSnapshot


def test_picows_futures_hot_stream_parses_agg_trade_and_depth20():
    trades = []
    books = []
    stream = BinanceFuturesHotStream(
        ["BTCUSDT", "ETHUSDT"],
        on_agg_trade=lambda key, sym, ts, agg_id, px, qty, side: trades.append(
            (key, sym, ts, agg_id, px, qty, side)
        ),
        chunk_size=1,
    )
    depth_stream = BinanceFuturesDepthStream(
        ["BTCUSDT", "ETHUSDT"],
        on_depth20=lambda sym, ts, bids, asks: books.append((sym, ts, bids, asks)),
        chunk_size=1,
    )
    assert stream.shard_keys == ("binanceusdm:hot:0", "binanceusdm:hot:1")
    assert depth_stream.shard_keys == ("binanceusdm:depth:0", "binanceusdm:depth:1")
    stream._dispatch_message("binanceusdm:hot:0", {
        "e": "aggTrade", "s": "BTCUSDT", "a": 42, "p": "95000.5", "q": "0.25", "T": 1700000000100, "m": True,
    })
    stream._dispatch_message("binanceusdm:hot:1", {
        "e": "aggTrade", "s": "ETHUSDT", "a": 43, "p": "3500.0", "q": "2.0", "T": 1700000000200, "m": False,
    })
    assert trades == [
        ("binanceusdm:hot:0", "BTCUSDT", 1700000000100, 42, 95000.5, 0.25, "sell"),
        ("binanceusdm:hot:1", "ETHUSDT", 1700000000200, 43, 3500.0, 2.0, "buy"),
    ]

    raw_bids = [[f"{95000 - i}", f"{1.0 + i}"] for i in range(25)]
    raw_asks = [[f"{95001 + i}", f"{2.0 + i}"] for i in range(25)]
    depth_stream._dispatch_message("binanceusdm:depth:0", {
        "e": "depthUpdate", "s": "BTCUSDT", "T": 1700000000500, "b": raw_bids, "a": raw_asks,
    })
    assert len(books) == 1
    sym, ts, bids, asks = books[0]
    assert sym == "BTCUSDT" and ts == 1700000000500
    assert len(bids) == 20 and len(asks) == 20
    assert bids[0] == (95000.0, 1.0)
    assert asks[19] == (95020.0, 21.0)


def test_picows_spot_macro_and_global_force_order():
    spot_trades = []
    spot = BinanceSpotTradesStream(
        {"PEPEUSDT": "1000PEPEUSDT", "BTCUSDT": "BTCUSDT"},
        on_agg_trade=lambda key, sym, ts, agg_id, px, qty, side: spot_trades.append(
            (key, sym, ts, agg_id, px, qty, side)
        ),
    )
    spot._dispatch_message("binance-spot:trades:0", {
        "e": "aggTrade", "s": "PEPEUSDT", "a": 77, "p": "0.00002", "q": "1000000", "T": 1700000000300, "m": False,
    })
    assert spot_trades == [
        ("binance-spot:trades:0", "1000PEPEUSDT", 1700000000300, 77, 0.00002, 1000000.0, "buy"),
    ]

    force_orders = []
    global_stream = BinanceGlobalStream(on_force_order=force_orders.append)
    global_stream._dispatch_message("binanceusdm:global:0", {
        "e": "forceOrder", "E": 1700000000400,
        "o": {"s": "BTCUSDT", "S": "SELL", "p": "95100", "ap": "95000", "z": "0.5", "T": 1700000000399},
    })
    assert len(force_orders) == 1 and force_orders[0]["o"]["s"] == "BTCUSDT"

    klines = []
    macro = BinanceMacroKlinesStream(["BTCUSDT"], on_kline=lambda row, ev: klines.append((row["i"], row["x"])))
    macro._dispatch_message("binanceusdm:macro_klines:0", {"k": {"s": "BTCUSDT", "i": "1d", "t": 1700000000000, "x": False}})
    macro._dispatch_message("binanceusdm:macro_klines:0", {"k": {"s": "BTCUSDT", "i": "1d", "t": 1700000000000, "x": True}})
    macro._dispatch_message("binanceusdm:macro_klines:0", {"k": {"s": "BTCUSDT", "i": "1d", "t": 1700000000000, "x": True}})
    assert klines == [("1d", False), ("1d", True)]


def test_market_feed_picows_ingestion_and_blue_green_refcounting():
    feed = MarketFeed(top_n=2)
    stamp = now_ms()
    feed.symbols = ("BTCUSDT",)
    feed.spot_symbols = ("BTCUSDT",)
    feed.spot_market_symbols = {"BTCUSDT": "BTC/USDT"}
    feed._scheduled_stream_keys = {"binanceusdm:hot:0", "binance-spot:trades:0"}
    feed._futures_trade_streams = {"BTCUSDT": "binanceusdm:hot:0"}
    feed._spot_trade_streams = {"BTCUSDT": "binance-spot:trades:0"}
    feed._cvd_seed_cutoffs["BTCUSDT"] = stamp - 60_000
    feed._spot_seed_cutoffs["BTCUSDT"] = stamp - 60_000
    feed._futures_cvd["BTCUSDT"] = 0.0
    feed._spot_cvd["BTCUSDT"] = 0.0

    # Blue-green overlap: 2 active sockets on same key -> 1st disconnect preserves stream active
    feed._picows_connected("binanceusdm:hot:0")
    feed._picows_connected("binance-spot:trades:0")
    feed._picows_connected("binance-spot:trades:0")
    feed._picows_disconnected("binance-spot:trades:0")
    assert "binance-spot:trades:0" in feed._stream_keys
    assert feed.spot_feed_live("BTCUSDT", now_ms())

    # Ingest picows futures trade, spot trade, depth20, and forceOrder (with dedupe)
    feed._on_picows_futures_trade("binanceusdm:hot:0", "BTCUSDT", stamp, 1001, 95_000.0, 0.5, "buy")
    feed._on_picows_futures_trade("binanceusdm:hot:0", "BTCUSDT", stamp, 1001, 95_000.0, 0.5, "buy")
    assert feed._futures_cvd["BTCUSDT"] == 47_500.0

    feed._on_picows_spot_trade("binance-spot:trades:0", "BTCUSDT", stamp, 2001, 95_000.0, 0.2, "sell")
    assert feed.spot_freshness(now_ms())[0] == 0
    assert feed._spot_cvd["BTCUSDT"] == -19_000.0
    assert feed._spot_turnover["BTCUSDT"] == 19_000.0

    bids = tuple((95_000.0 - i, 1.0) for i in range(20))
    asks = tuple((95_001.0 + i, 1.0) for i in range(20))
    feed._on_picows_depth20("BTCUSDT", stamp, bids, asks)
    book = feed.store.latest_book("BTCUSDT", as_of_ms=stamp)
    assert book is not None and book.bids[0][0] == 95_000.0

    feed._on_picows_force_order({
        "e": "forceOrder", "E": stamp,
        "o": {"s": "BTCUSDT", "S": "SELL", "p": "95000", "ap": "94900", "z": "1.0", "T": stamp},
    })
    feed._on_picows_force_order({
        "e": "forceOrder", "E": stamp,
        "o": {"s": "BTCUSDT", "S": "SELL", "p": "95000", "ap": "94900", "z": "1.0", "T": stamp},
    })
    liqs = feed.store.liquidation_points("BTCUSDT", as_of_ms=stamp)
    assert len(liqs) == 1
    assert liqs[0].side == "long" and liqs[0].notional_usd == 94_900.0

    # Final disconnect marks spot stale
    feed._picows_disconnected("binance-spot:trades:0")
    assert feed.spot_freshness(stamp)[0] == 1


def test_coin_analysis_snapshot_orjson_serializes_dataclasses():
    bar_ms = TIMEFRAME_MS["15m"]
    candles = tuple(
        Candle(i * bar_ms, 100.0, 102.0, 99.0, 101.0, 50.0, 5000.0, 2600.0)
        for i in range(30)
    )
    snap = MarketSnapshot(
        symbol="BTCUSDT",
        as_of_ms=30 * bar_ms,
        price=101.0,
        price_ts_ms=30 * bar_ms,
        tick_size=0.1,
        atr_15m=1.5,
        live_candle_1d=candles[-1],
        candles_15m=candles,
    )
    sel = LevelEngine().build(snap)
    state = build_coin_state(
        snap,
        feed=MarketFeed(),
        samples=(),
        positions=None,
        phase={"phase": "NEUTRAL", "pump_pct": 0.0},
        trends=sel.structure_trends,
        zones=sel.zones,
        coin_states=CoinStates(),
    )
    flows = (FlowPoint(30 * bar_ms, 1000.0, -500.0, 1_000_000.0),)
    out = CoinAnalysisSnapshot.from_analysis(snap, state, sel, [], flows)
    decoded = json.loads(out.payload_json)
    assert decoded["symbol"] == "BTCUSDT"
    assert decoded["live_candle_1d"]["close"] == 101.0
    assert decoded["flows"][0]["spot_cvd"] == 1000.0


def test_binance_ws_url_routes_public_vs_market_and_packs_densely():
    # Depth streams MUST go to public /ws, never /market/ws
    assert binance_ws_url("btcusdt@depth20@500ms") == "wss://fstream.binance.com/ws"
    assert binance_ws_url("btcusdt@depth@100ms") == "wss://fstream.binance.com/ws"
    assert binance_ws_url("btcusdt@rpiDepth@500ms") == "wss://fstream.binance.com/ws"
    # Market streams go to /market/ws
    assert binance_ws_url("btcusdt@aggTrade") == "wss://fstream.binance.com/market/ws"
    assert binance_ws_url("btcusdt@kline_1m") == "wss://fstream.binance.com/market/ws"
    assert binance_ws_url("!markPrice@arr@1s") == "wss://fstream.binance.com/market/ws"
    # Spot goes to spot /ws
    assert binance_ws_url("btcusdt@aggTrade", market="spot") == "wss://stream.binance.com:9443/ws"

    # 70 CORE pairs pack into 1 socket per stream group (<= 180 streams)
    syms = [f"SYM{i}USDT" for i in range(70)]
    assert len(BinanceFuturesHotStream(syms, on_agg_trade=lambda *a: None).shards) == 1
    assert len(BinanceFuturesDepthStream(syms, on_depth20=lambda *a: None).shards) == 1
    assert len(BinanceMacroKlinesStream(syms, on_kline=lambda *a: None).shards) == 1
