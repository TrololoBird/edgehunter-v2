import asyncio
from decimal import Decimal
from types import SimpleNamespace

import pytest

from data.ccxt_transport import MultiExchangeTransport
from data.market_feed import MarketFeed
from screener.grid_dca import GridDcaScreener, ScreenerConfig


def test_transport_include_spot_false_skips_spot_breaker():
    transport = MultiExchangeTransport(("binanceusdm", "bingx"), include_spot=False)
    assert "binance-spot" not in transport.rest_breakers
    assert set(transport.clients) == {"binanceusdm", "bingx"}


def test_grid_screener_cancels_oi_task_on_collect_candles_failure(tmp_path):
    cancelled = False

    entered = False

    class FakeBinance:
        async def active_perpetuals(self):
            return {"BTC": SimpleNamespace(symbol="BTCUSDT")}

        async def tickers_24h(self):
            return {"BTC": SimpleNamespace(quote_volume_usdt=Decimal("100000000"), change_24h_pct=1.0)}

        async def book_tickers(self):
            return {"BTC": SimpleNamespace(spread_pct=Decimal("0.01"))}

        async def open_interest_history_4h(self, symbol, limit=7):
            nonlocal cancelled, entered
            entered = True
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                cancelled = True
                raise
            return []

    class FakeBingx:
        async def contract_specs(self):
            return {"BTC": SimpleNamespace(
                symbol="BTC-USDT", tick_size=Decimal("0.1"), min_notional_usdt=Decimal("5"),
                max_leverage=Decimal("20"), min_qty=Decimal("0.001"), contract_size=Decimal("1"),
            )}

        async def funding_rates(self):
            return {}

    class FailingScreener(GridDcaScreener):
        async def _collect_candles(self, *args, **kwargs):
            for _ in range(10):
                if entered:
                    break
                await asyncio.sleep(0.01)
            raise RuntimeError("boom")

    screener = FailingScreener(
        config=ScreenerConfig(), interval_minutes=20,
        feed=SimpleNamespace(symbols=("BTCUSDT",), store=SimpleNamespace(symbols=("BTCUSDT",)), transport=None),
        repository=SimpleNamespace(),
    )
    screener._binance = FakeBinance()
    screener._bingx = FakeBingx()
    with pytest.raises(RuntimeError, match="boom"):
        asyncio.run(screener._run_cycle_locked())
    assert cancelled is True


def test_market_feed_stats_and_bingx_book_freshness_15s():
    feed = MarketFeed()
    feed._scheduled_stream_keys.update({"a", "b"})
    feed._stream_keys.add("a")
    stats = feed.stats
    assert stats.ws_streams_scheduled == 2
    assert stats.ws_streams_active == 1

    feed.store.append_book("BTCUSDT", 100_000, ((100.0, 1.0),), ((101.0, 1.0),))
    feed._secondary_market[("bingx", "BTCUSDT", "book")] = {
        "ts_ms": 90_000, "bids": ((100.0, 1.0),), "asks": ((101.0, 1.0),),
    }
    _, books = feed.diagnostic_market_inputs("BTCUSDT", 100_000)
    assert "binance" in books
    assert "bingx" in books
