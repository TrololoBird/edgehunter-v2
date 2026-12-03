import asyncio

from ccxt.base.errors import NetworkError, NotSupported

from data.ccxt_transport import RestBreaker, batch_oi_allows_fallback
from data.market_feed import MarketFeed
from engine.loop_lag import LoopLag


def test_watch_oi_reads_cache_while_lock_is_held():
    async def exercise():
        from data.feed_values import now_ms
        feed = MarketFeed()
        stamp = now_ms()
        feed._alert_live_oi["BTCUSDT"] = (stamp, 110)
        feed._alert_history["BTCUSDT"] = tuple((stamp - age, 100) for age in (3_600_000, 900_000, 300_000))
        lock = feed._alert_oi_locks.setdefault("BTCUSDT", asyncio.Lock())
        async with lock:
            result = await feed.minute_alert_oi("BTCUSDT")
        assert result.deltas is not None
        assert not result.oi_stale
        assert not feed._alert_oi_tasks

    asyncio.run(exercise())


def test_batch_fallback_and_breaker():
    assert not batch_oi_allows_fallback(NetworkError("offline"))
    assert batch_oi_allows_fallback(NotSupported("batch"))
    breaker = RestBreaker("fixture")
    for stamp in range(3):
        assert breaker.allow(stamp)
        breaker.finish(stamp, network_failure=True)
    assert not breaker.allow(31)
    assert breaker.allow(32)
    assert not breaker.allow(32)
    breaker.finish(32)
    assert breaker.allow(33)
    assert breaker.openings == 1


def test_loop_lag_window():
    lag = LoopLag()
    lag.observe(1, 1.01)
    lag.observe(2, 2.03)
    assert lag.metrics(2.1) == {"loop_lag_max_ms": 30.0, "loop_lag_p95_ms": 30.0}
    assert lag.metrics(63) == {"loop_lag_max_ms": None, "loop_lag_p95_ms": None}
