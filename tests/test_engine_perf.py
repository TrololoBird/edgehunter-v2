from core.types import Candle
from data.market_feed import MarketFeed
from snapshot.store import CandleRingBuffer, TIMEFRAME_MS


def test_candle_ring_slice_first_and_revision_cache():
    ring = CandleRingBuffer(64)
    for i in range(40):
        ring.append(Candle(i * 60_000, 100.0, 101.0, 99.0, 100.5, 10.0, 1000.0, 500.0))
    rev1 = ring.revision
    tail = ring.snapshot(as_of_ms=40 * 60_000, interval_ms=60_000, require_taker_buy_quote=False, max_items=5)
    assert [c.ts_ms for c in tail] == [35 * 60_000, 36 * 60_000, 37 * 60_000, 38 * 60_000, 39 * 60_000]
    full1 = ring.snapshot(as_of_ms=40 * 60_000, interval_ms=60_000, require_taker_buy_quote=False)
    full2 = ring.snapshot(as_of_ms=40 * 60_000, interval_ms=60_000, require_taker_buy_quote=False)
    assert full1 is full2
    assert len(full1) == 40
    ring.append(Candle(40 * 60_000, 100.5, 102.0, 100.0, 101.0, 12.0, 1200.0, 600.0))
    assert ring.revision > rev1
    full3 = ring.snapshot(as_of_ms=41 * 60_000, interval_ms=60_000, require_taker_buy_quote=False)
    assert len(full3) == 41


def test_incremental_live_candle_aggregator_matches_full_rebuild():
    feed = MarketFeed()
    feed.symbols = ("BTCUSDT",)
    store = feed.store
    store.ensure_symbol("BTCUSDT")
    base = 1_800_000_000_000 - (1_800_000_000_000 % TIMEFRAME_MS["4h"])
    # Seed 3 closed 1m bars in the bucket [base, base + 3*60s)
    for i in range(3):
        store.append_candle("BTCUSDT", "1m", Candle(base + i * 60_000, 100 + i, 105 + i, 99 - i, 101 + i, 10.0, 1000.0, 600.0))

    # Open tick on minute 3 (multiple ticks within same minute)
    feed._on_live_candle({"s": "BTCUSDT", "i": "1m", "t": str(base + 3 * 60_000),
                          "o": "103", "h": "110", "l": "95", "c": "104", "v": "5", "q": "500", "Q": "250"})
    feed._on_live_candle({"s": "BTCUSDT", "i": "1m", "t": str(base + 3 * 60_000),
                          "o": "103", "h": "112", "l": "94", "c": "106", "v": "7", "q": "700", "Q": "350"})
    agg_5m = feed._live_candles[("BTCUSDT", "5m")]
    assert agg_5m.ts_ms == base
    assert agg_5m.open == 100.0
    assert agg_5m.high == 112.0
    assert agg_5m.low == 94.0
    assert agg_5m.close == 106.0
    assert agg_5m.volume == 37.0
    assert agg_5m.quote_volume == 3700.0
    assert agg_5m.taker_buy_quote == 2150.0

    # Minute 3 closes -> rev bumps; minute 4 opens
    store.append_candle("BTCUSDT", "1m", Candle(base + 3 * 60_000, 103.0, 112.0, 94.0, 106.0, 7.0, 700.0, 350.0))
    feed._on_live_candle({"s": "BTCUSDT", "i": "1m", "t": str(base + 4 * 60_000),
                          "o": "106", "h": "108", "l": "102", "c": "107", "v": "3", "q": "300", "Q": "150"})
    agg_5m_2 = feed._live_candles[("BTCUSDT", "5m")]
    assert agg_5m_2.volume == 40.0
    assert agg_5m_2.close == 107.0

    # Bucket rolls at base + 5*60_000
    feed._on_live_candle({"s": "BTCUSDT", "i": "1m", "t": str(base + 5 * 60_000),
                          "o": "107", "h": "109", "l": "106", "c": "108", "v": "4", "q": "400", "Q": "200"})
    next_5m = feed._live_candles[("BTCUSDT", "5m")]
    assert next_5m.ts_ms == base + 5 * 60_000
    assert next_5m.open == 107.0
    assert next_5m.volume == 4.0
