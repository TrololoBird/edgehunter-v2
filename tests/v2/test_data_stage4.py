"""Stage 4 buffer, causality, unavailable-source, and Parquet checks."""

import asyncio

from core.types import Candle
from data.market_feed import MarketFeed
from data.external_feeds import HyperliquidFeed, MacroFeed
from snapshot.store import CandleRingBuffer, SnapshotStore
from storage.parquet_recorder import ParquetRecord, ParquetRecorder


def candle(ts: int, *, quote: float | None = 100.0, taker: float | None = 50.0) -> Candle:
    return Candle(ts, 10.0, 11.0, 9.0, 10.5, 20.0, quote, taker)


def test_ring_is_fixed_and_snapshot_values_survive_wraparound() -> None:
    ring = CandleRingBuffer(2)
    ring.append(candle(0))
    ring.append(candle(60_000))
    frozen = ring.snapshot(as_of_ms=180_000, interval_ms=60_000)
    ring.append(candle(120_000))
    assert len(ring) == 2
    assert [row.ts_ms for row in frozen] == [0, 60_000]
    assert frozen[0] == candle(0)


def test_snapshot_filters_unclosed_and_incomplete_candles() -> None:
    store = SnapshotStore(("BTCUSDT",), candle_capacity={"1m": 5})
    store.append_candle("BTCUSDT", "1m", candle(0))
    store.append_candle("BTCUSDT", "1m", candle(60_000))
    store.append_candle("BTCUSDT", "1m", candle(120_000, taker=None))
    store.append_flow("BTCUSDT", 60_000, spot_cvd=0.0, futures_cvd=12.0, oi_usd=None)
    store.append_flow("BTCUSDT", 90_000, spot_cvd=None, futures_cvd=None, oi_usd=0.0)
    snapshot = store.build_snapshot("BTCUSDT", as_of_ms=119_999)
    assert snapshot.candles_1m == (candle(0),)
    assert snapshot.price == 10.5
    assert snapshot.spot_cvd == 0.0
    assert snapshot.futures_cvd == 12.0
    assert snapshot.oi_usd == 0.0


def test_unconfigured_external_feeds_preserve_none() -> None:
    async def check() -> None:
        macro = await MacroFeed({}).fetch()
        assert macro and all(value is None for value in macro.values())
        feed = HyperliquidFeed(
            ("0x" + "1" * 40,),
            min_poll_interval_s=0,
        )
        assert await feed.fetch_positions() is None
        assert feed.error_count == 0
    asyncio.run(check())


def test_flow_updates_merge_missing_fields_and_allow_causal_backfill() -> None:
    store = SnapshotStore()
    store.append_flow("BTCUSDT", 200, spot_cvd=None, futures_cvd=20.0, oi_usd=None)
    store.append_flow("BTCUSDT", 100, spot_cvd=None, futures_cvd=10.0, oi_usd=None)
    store.append_flow("BTCUSDT", 150, spot_cvd=None, futures_cvd=None, oi_usd=5.0)
    store.append_flow("BTCUSDT", 150, spot_cvd=None, futures_cvd=0.0, oi_usd=None)
    rows = store.flow_points("BTCUSDT", as_of_ms=200)
    assert [(row.ts_ms, row.futures_cvd, row.oi_usd) for row in rows] == [
        (100, 10.0, None), (150, 0.0, 5.0), (200, 20.0, None),
    ]


def test_futures_cvd_primes_from_only_closed_complete_rest_bars() -> None:
    feed = MarketFeed(top_n=1, on_demand=True)
    feed.store.append_candle("BTCUSDT", "1m", candle(0, quote=100.0, taker=60.0))
    feed.store.append_candle("BTCUSDT", "1m", candle(60_000, quote=120.0, taker=40.0))
    feed.store.append_candle("BTCUSDT", "1m", candle(120_000, quote=200.0, taker=190.0))
    feed.store.append_candle("BTCUSDT", "1m", candle(180_000, quote=None, taker=20.0))
    written = feed._seed_futures_cvd_from_closed_1m("BTCUSDT", as_of_ms=170_000)
    rows = feed.store.flow_points("BTCUSDT", as_of_ms=170_000)
    assert written == 2
    assert [(row.ts_ms, row.futures_cvd) for row in rows] == [
        (60_000, 20.0), (120_000, -20.0),
    ]
    assert feed._futures_cvd["BTCUSDT"] == -20.0


def test_hyperliquid_wallet_batches_rotate_with_a_hundred_wallet_cap() -> None:
    wallets = tuple(f"0x{index:040x}" for index in range(200))
    feed = HyperliquidFeed(wallets, wallet_batch_size=100)
    first = feed._next_wallet_batch()
    second = feed._next_wallet_batch()
    third = feed._next_wallet_batch()
    assert len(first) == len(second) == len(third) == 100
    assert set(first).isdisjoint(second) and set(second).isdisjoint(third)
    assert first == third


def test_parquet_batch_round_trip(tmp_path) -> None:
    async def check() -> None:
        recorder = ParquetRecorder(tmp_path, batch_size=2)
        await recorder.record_candle("BTC/USDT:USDT", "1m", candle(1_760_000_000_000))
        await recorder.record(ParquetRecord("BTC/USDT:USDT", "flow", 1_760_000_001_000,
                                             spot_cvd=0.0, futures_cvd=None, oi_usd=10.0))
        await recorder.close()
        files = list(tmp_path.rglob("*.parquet"))
        assert len(files) == 2
        frame = recorder.read(next(path for path in files if path.parent.name == "flow"))
        assert frame.height == 1
        flow_row = frame.filter(frame["timeframe"] == "flow").row(0, named=True)
        assert flow_row["spot_cvd"] == 0.0
        assert flow_row["futures_cvd"] is None
    asyncio.run(check())


def test_parquet_bulk_write_groups_seed_records_once(tmp_path) -> None:
    async def check() -> None:
        recorder = ParquetRecorder(tmp_path, batch_size=2)
        records = [
            ParquetRecord("BTC/USDT:USDT", "1m", 1_760_000_000_000 + i * 60_000,
                          open=10.0, high=11.0, low=9.0, close=10.5)
            for i in range(5)
        ]
        await recorder.record_batch(records)
        files = list(tmp_path.rglob("*.parquet"))
        assert len(files) == 1
        assert recorder.read(files[0]).height == 5
        await recorder.close()
    asyncio.run(check())


def test_parquet_backfill_preserves_old_keys_before_and_after_compaction(tmp_path):
    from storage.parquet_compact import compact

    async def check():
        now = 1_760_000_000_000

        def row(offset, value):
            return ParquetRecord("BTCUSDT", "flow", now + offset, oi_usd=value)

        recorder = ParquetRecorder(tmp_path)
        await recorder.record_batch([row(0, 10), row(2000, 12)])
        await recorder.record_batch([row(1000, 11), row(2000, 99)])
        assert compact(tmp_path, before_ms=now + 2000) == (1, 0, 1, 1)
        assert compact(tmp_path, before_ms=now + 4000) == (1, 1, 3, 3)
        await recorder.close()

        restarted = ParquetRecorder(tmp_path)
        await restarted.record_batch([row(0, 99), row(500, 10.5), row(1000, 99)])
        await restarted.close()
        assert compact(tmp_path, before_ms=now + 4000) == (1, 1, 4, 4)
        assert compact(tmp_path, before_ms=now + 4000) == (0, 0, 0, 0)
        path, = tmp_path.rglob("*.parquet")
        result = ParquetRecorder.read(path)
        assert result["ts_ms"].to_list() == [now, now + 500, now + 1000, now + 2000]
        assert result["oi_usd"].to_list() == [10, 10.5, 11, 12]

    asyncio.run(check())


def test_candle_limits_apply_after_causal_and_quality_filters():
    ring = CandleRingBuffer(4)
    ring.append(candle(0))
    ring.append(candle(60_000))
    ring.append(candle(120_000, taker=None))
    ring.append(candle(180_000))
    assert ring.snapshot(as_of_ms=179_999, interval_ms=60_000, max_items=1) == (candle(60_000),)
    assert ring.snapshot(as_of_ms=180_000, interval_ms=60_000, max_items=1) == (candle(60_000),)
    assert ring.snapshot(as_of_ms=180_000, interval_ms=60_000, max_items=0) == ()
    assert ring.latest_closed(as_of_ms=180_000, interval_ms=60_000) == candle(60_000)
    assert ring.latest_closed(as_of_ms=180_000, interval_ms=60_000,
                              require_taker_buy_quote=False) == candle(120_000, taker=None)


def test_parquet_queue_reports_real_filesystem_failure_without_hanging(tmp_path):
    import pytest

    async def check():
        root = tmp_path / "not-a-directory"
        root.write_text("regular file")
        recorder = ParquetRecorder(root, batch_size=1, queue_size=1)
        await recorder.start()
        tick = ParquetRecord("BTCUSDT", "flow", 1_760_000_000_000, oi_usd=1.0)
        await recorder.record(tick)
        with pytest.raises(OSError):
            await asyncio.wait_for(recorder.flush(), timeout=2)
        with pytest.raises(OSError):
            await asyncio.wait_for(recorder.record(tick), timeout=2)
        with pytest.raises(OSError):
            await asyncio.wait_for(recorder.close(), timeout=2)

    asyncio.run(check())
