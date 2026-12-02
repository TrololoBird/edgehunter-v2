import asyncio
import json
import sqlite3
import threading
from dataclasses import asdict, replace

import polars as pl
import pytest

from core.types import Zone
from execution.signal_book import SignalBook
from storage.parquet_compact import compact
from storage.parquet_recorder import ParquetRecorder, read_closed_candles, read_flow
from snapshot.store import FlowPoint


def test_parquet_keeps_complete_rows_and_replaces_equal_quality(tmp_path, candle):
    legacy = tmp_path / "BTCUSDT" / "1m"
    legacy.mkdir(parents=True)
    pl.DataFrame([{"symbol": "BTCUSDT", "timeframe": "1m", **asdict(candle), "spot_cvd": None}]).write_parquet(
        legacy / "1970-01.parquet",
    )

    async def write():
        recorder = ParquetRecorder(tmp_path)
        try:
            missing = replace(candle, close=102, quote_volume=None, taker_buy_quote=None)
            await recorder.record_candle("BTCUSDT", "1m", missing)
            assert recorder.watermarks == {}
            await recorder.flush()
            assert recorder.watermarks == {("BTCUSDT", "1m"): candle.ts_ms}
            assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 120_000) == (candle,)
            await recorder.record_candles("BTCUSDT", "1m", [replace(candle, close=104)])
            await recorder.record_candles("ETHUSDT", "1m", [candle])
            await recorder.record_flow_points("BTCUSDT", [FlowPoint(70_000, 2.0, None, 700.0)])
        finally:
            await recorder.close()

    asyncio.run(write())
    assert len(list((tmp_path / "candles").rglob("*.parquet"))) == 1
    assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 120_000) == (replace(candle, close=104),)
    assert read_flow(tmp_path, "BTCUSDT", 0, 120_000) == (FlowPoint(70_000, 2.0, None, 700.0),)
    compact(tmp_path, before_ms=86_400_000)
    assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 120_000) == (replace(candle, close=104),)


def test_writer_drains_cancelled_commit(repo):
    entered, proceed = threading.Event(), threading.Event()

    def write():
        with repo._connection() as db:
            db.execute("INSERT INTO service_state VALUES ('cancelled_write', 'completed')")
            entered.set()
            assert proceed.wait(5)

    async def exercise():
        task = asyncio.create_task(repo._run_write(write))
        try:
            assert await asyncio.to_thread(entered.wait, 5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        finally:
            proceed.set()
        await repo.close()

    asyncio.run(exercise())
    with sqlite3.connect(repo.db_path) as db:
        assert db.execute("SELECT value FROM service_state WHERE key='cancelled_write'").fetchone() == ("completed",)


def test_vst_snapshot_heartbeat_does_not_skip_fills(repo):
    stamp = 4 * 86_400_000
    first = {"fill_id": "f1", "order_id": "synthetic-order", "symbol": "BTC-USDT", "side": "BUY",
             "ts_ms": stamp, "price": 100, "qty": 1, "pnl": None, "fee": -0.05, "raw": {}}
    second = {**first, "fill_id": "f2"}

    async def exercise():
        await repo.save_vst_snapshot(1, [], [], 0, [])
        await repo.save_vst_snapshot(stamp, [], [], 0, [first])
        await repo.save_vst_snapshot(stamp + 1, [], [], 0, [second])
        await repo.save_vst_snapshot(stamp + 300_000, [], [], 0, [])

    asyncio.run(exercise())
    with sqlite3.connect(repo.db_path) as db:
        assert db.execute("SELECT observed_at_ms FROM vst_reconcile_snapshots ORDER BY id").fetchall() == [
            (stamp,), (stamp + 300_000,),
        ]
        assert db.execute("SELECT count(*) FROM vst_fills").fetchone() == (2,)


def test_replay_accepts_legacy_nested_atr(repo, plan, candle):
    async def exercise():
        await repo.admit_signal(Zone("fixture", plan.symbol, 99, 101, "support", 1, (), (), 0, None, None, True),
                                plan, 60_000)
        row, = await repo.active_signals()
        row["setup_json"] = json.dumps({
            "structure_tf": "15m", "setup_kind": "POC", "entry_mode": "limit",
            "context_snapshot": {"geometry": {"structure_atr": 5.0}}, "zone_bounds": [98, 101],
        })
        await SignalBook(repo).replay_active(row, [replace(candle, low=101, high=120)], as_of_ms=120_000)

    asyncio.run(exercise())
    with sqlite3.connect(repo.db_path) as db:
        assert db.execute("""
            SELECT json_extract(details_json, '$.min_gap_to_entry_atr') FROM trade_events WHERE kind='MISSED'
        """).fetchone() == (0.2,)


def test_runtime_snapshot_rejects_older_publications(repo):
    async def exercise():
        await repo.publish_runtime_snapshot("coin", "BTCUSDT", 100, '{"price":15}')
        await repo.publish_runtime_snapshot("coin", "BTCUSDT", 90, '{"price":10}')

    asyncio.run(exercise())
    with sqlite3.connect(repo.db_path.as_uri() + "?mode=ro", uri=True) as db:
        db.execute("PRAGMA query_only=ON")
        assert db.execute("SELECT as_of_ms,json_extract(payload_json,'$.price') FROM runtime_snapshots").fetchone() == (
            100, 15,
        )


def test_vst_reconciles_legacy_snapshot_with_nonfinite_values(repo):
    stamp = 4 * 86_400_000
    with sqlite3.connect(repo.db_path) as db:
        db.execute(
            "INSERT INTO vst_reconcile_snapshots "
            "(observed_at_ms,positions_json,open_orders_json,orders_count,fills_count) VALUES (?,?,?,?,?)",
            (stamp, '[{"size":NaN}]', '[]', 0, 0),
        )
    fill = {"fill_id": "new-fill", "order_id": "synthetic-order", "symbol": "BTC-USDT", "side": "BUY",
            "ts_ms": stamp + 1, "price": 100, "qty": 1, "pnl": None, "fee": -0.05, "raw": {}}

    asyncio.run(repo.save_vst_snapshot(stamp + 1, [{"size": float("inf")}], [], 0, [fill]))

    with sqlite3.connect(repo.db_path) as db:
        assert db.execute("SELECT count(*) FROM vst_reconcile_snapshots").fetchone() == (1,)
        assert db.execute("SELECT count(*) FROM vst_fills").fetchone() == (1,)


def test_history_recovery_requests_only_missing_closed_candles(tmp_path, candle):
    from snapshot.history_provider import CandleHistoryProvider
    from snapshot.store import SnapshotStore

    store = SnapshotStore()
    store.merge_candles("BTCUSDT", "1m", [candle])
    provider = CandleHistoryProvider(tmp_path, store)
    calls = []

    async def fetch(symbol, timeframe, start, end):
        calls.append((symbol, timeframe, start, end))
        return [replace(candle, ts_ms=start), replace(candle, ts_ms=end)]

    rows, recovered = asyncio.run(provider.recover_window(
        "BTCUSDT", "1m", start_ms=60_000, end_ms=180_000, fetch=fetch,
    ))

    assert calls == [("BTCUSDT", "1m", 120_000, 180_000)]
    assert [bar.ts_ms for bar in rows] == [60_000, 120_000]
    assert [bar.ts_ms for bar in recovered] == [120_000]


def test_reader_waits_for_compaction_in_the_same_partition(tmp_path, candle):
    from concurrent.futures import ThreadPoolExecutor, TimeoutError

    from storage.parquet_compact import partition_lock

    async def seed():
        recorder = ParquetRecorder(tmp_path)
        try:
            await recorder.record_candles("BTCUSDT", "1m", [candle])
        finally:
            await recorder.close()

    asyncio.run(seed())
    folder = tmp_path / "candles" / "1m" / "1970-01-01"
    started = threading.Event()

    def read():
        started.set()
        return read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 120_000)

    with ThreadPoolExecutor(max_workers=1) as pool:
        with partition_lock(folder / "day.parquet"):
            result = pool.submit(read)
            assert started.wait(3)
            with pytest.raises(TimeoutError):
                result.result(timeout=.15)
        assert result.result(timeout=3) == (candle,)
