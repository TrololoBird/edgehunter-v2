import asyncio

from data.market_feed import MarketFeed
from engine.market_diagnostics import thin_book_metrics


def test_bingx_coverage_distinguishes_unsubscribed_missing_stale_and_empty():
    feed = MarketFeed()
    feed.symbols = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "TAOUSDT")
    feed._bingx_book_symbols = frozenset(feed.symbols[:3])
    now = 100_000
    bids = [(99.99 - i * .01, 1.0) for i in range(20)]
    asks = [(100.01 + i * .01, 1.0) for i in range(20)]
    feed._secondary_market["bingx", "BTCUSDT", "book"] = {
        "ts_ms": now - 15_001, "bids": bids, "asks": asks,
    }
    feed._secondary_market["bingx", "SOLUSDT", "book"] = {
        "ts_ms": now, "bids": [], "asks": asks,
    }

    checks = {}
    for symbol in feed.symbols:
        trades, books = feed.diagnostic_market_inputs(symbol, now)
        checks[symbol] = thin_book_metrics((), trades, books)["book_checks"]["bingx"]
    assert checks == {
        "BTCUSDT": "stale_book", "ETHUSDT": "missing_book", "SOLUSDT": "empty_side",
        "BNBUSDT": "not_subscribed", "TAOUSDT": "not_subscribed",
    }
    feed._secondary_market["bingx", "SOLUSDT", "book"]["bids"] = bids
    assert feed.bingx_book_health(now) == {
        "core": 5, "subscribed": 3, "healthy": 1,
        "statuses": {"stale_book": 1, "missing_book": 1, "ok": 1, "not_subscribed": 2},
    }


def test_queue_drops_are_counted_independently():
    feed = MarketFeed()
    queues = {name: asyncio.Queue(maxsize=1) for name in ("minute_events", "phase_closes", "structure_closes")}
    for name, queue in queues.items():
        setattr(feed, name, queue)
        feed._enqueue(name, 1)
    feed._enqueue("minute_events", 2)
    feed._enqueue("structure_closes", 2)
    assert feed.queue_drops_total == 2
    assert feed.queue_drops_by_queue == {"minute_events": 1, "phase_closes": 0, "structure_closes": 1}


def test_binance_admission_validates_top_and_warns_on_wide_spread():
    from engine.market_diagnostics import primary_book_checklist

    assert primary_book_checklist(((99, 1),), ((101, 1),)) == (True, True)
    assert primary_book_checklist(((101, 1),), ((101, 1),)) == (False, False)
    assert primary_book_checklist(((99, 1),), ((float("inf"), 1),)) == (False, False)
    assert primary_book_checklist(None, ((101, 1),)) == (False, False)
