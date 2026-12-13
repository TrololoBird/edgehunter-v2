import asyncio
import time
from collections import deque

from core.instruments import InstrumentId
from data.ccxt_transport import MultiExchangeTransport
from data.market_feed import MarketFeed, funding_hours, next_funding_time


def test_idle_eviction_also_clears_basis_and_chart_flow():
    feed = MarketFeed()
    symbol = "BTCUSDT"
    feed.store.append_flow(symbol, 60_000, spot_cvd=1, futures_cvd=2, oi_binance_usd=100)
    feed._mark_index_basis_history[symbol] = deque([(60_000, 0.1)])
    feed._premium_index_history[symbol] = {60_000: 0.2}
    feed._outside_universe_since[symbol] = time.monotonic() - 7201

    assert feed.store.chart_flow_points(symbol, as_of_ms=120_000)
    feed.evict_idle_symbols()
    assert feed.mark_index_basis_history(symbol) == ()
    assert feed.premium_index_history(symbol) == ()
    assert feed.store.chart_flow_points(symbol, as_of_ms=120_000) == ()


def test_ccxt_adapters_deliver_whole_liquidation_frames_and_deduplicate_replay():
    async def exercise():
        transport = MultiExchangeTransport(("bybit", "okx"), include_spot=False)

        class Receiver:
            def resolve(self, rows, key):
                resolved[key] = rows

        resolved = {}
        try:
            for venue in ("bybit", "okx"):
                adapter = transport.clients[venue]
                markets = []
                for base in ("BTC", "ETH"):
                    native = f"{base}USDT" if venue == "bybit" else f"{base}-USDT-SWAP"
                    market = {"id": native, "symbol": f"{base}/USDT:USDT", "base": base,
                              "quote": "USDT", "settle": "USDT", "active": True,
                              "type": "swap", "spot": False, "swap": True, "linear": True, "contract": True,
                              "contractSize": 1}
                    markets.append(market)
                adapter.set_markets(markets)
                transport.instruments[venue] = {
                    m["id"]: InstrumentId.from_market(venue, m) for m in markets
                }
                events = []
                adapter.on_liquidation_frame = lambda rows, v=venue: events.extend(transport.new_liquidations(v, rows))
                if venue == "bybit":
                    row = {"s": "BTCUSDT", "T": 60_000, "S": "Buy", "v": "2", "p": "25"}
                    frame = {"topic": "allLiquidation.BTCUSDT", "data": [row, row, {**row, "S": "Sell"}]}
                else:
                    detail = {"ts": "60000", "side": "sell", "sz": "2", "bkPx": "25"}
                    frame = {"arg": {"channel": "liquidation-orders", "instType": "SWAP"}, "data": [
                        {"instId": "BTC-USDT-SWAP", "details": [detail, detail]},
                        {"instId": "ETH-USDT-SWAP", "details": [{**detail, "side": "buy"}]},
                    ]}
                adapter.handle_message(Receiver(), frame)
                adapter.handle_message(Receiver(), frame)
                adapter.handle_message(Receiver(), {**frame, "data": list(reversed(frame["data"]))})
                assert len(resolved["liquidations"]) == 3
                assert len(events) == 3
                assert [(e.side, e.price_kind, e.notional_usd) for e in events] == [
                    ("long", "bankruptcy", 50), ("long", "bankruptcy", 50), ("short", "bankruptcy", 50),
                ]
        finally:
            await transport.close()

    asyncio.run(exercise())


def test_current_venue_funding_interval_and_hyperliquid_settlement():
    assert funding_hours({"interval": "8h", "info": {"fundingIntervalHour": "4"}}, venue="bybit") == 4
    assert next_funding_time({"fundingTimestamp": 3_600_000}, venue="hyperliquid") == 3_600_000


def test_hyperliquid_predicted_funding_expires():
    feed = MarketFeed()
    feed._hl_predicted_fundings = {"BTC": {"HlPerp": 0.0004}}
    feed._hl_predicted_fundings_at = time.monotonic()
    assert feed.predicted_fundings("BTCUSDT") == {"HlPerp": 0.0004}
    feed._hl_predicted_fundings_at -= 361
    assert feed.predicted_fundings("BTCUSDT") == {}


def test_phase_oi_can_be_requeued_after_watchlist_eviction(tmp_path):
    from app import EdgeHunterApp

    app = EdgeHunterApp(db_path=tmp_path / "app.db", parquet_path=tmp_path)
    app.feed = MarketFeed()
    app.feed.phase_closes = asyncio.Queue(maxsize=1)
    app.feed.on_phase_close_dropped = app._phase_close_dropped
    app._phase_waiting_oi["BTCUSDT"] = (900_000, {}, (False, False))
    app._phase_oi_updated("BTCUSDT", 900_001)
    app.feed.enqueue_phase_close("ETHUSDT")
    assert app.feed.phase_closes.get_nowait() == "ETHUSDT"
    app.feed.phase_closes.task_done()
    app._phase_oi_updated("BTCUSDT", 900_002)
    assert app.feed.phase_closes.get_nowait() == ("BTCUSDT", 900_000, True)


def test_minute_firehose_processes_close_before_worker_starts():
    feed = MarketFeed()
    feed.minute_symbols["BTCUSDT"] = None
    feed.symbols = ("BTCUSDT",)
    candle = {"s": "BTCUSDT", "i": "1m", "t": 60_000, "T": 119_999, "x": True,
              "o": "100", "h": "101", "l": "99", "c": "100", "v": "1", "q": "100", "Q": "50"}
    feed._on_firehose_kline(candle, 120_000, received_ms=120_000)
    assert feed.store.latest_candle("BTCUSDT", "1m", as_of_ms=120_000) is not None
    assert feed.minute_counts["minute_processing_errors"] == 0
