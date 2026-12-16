"""Core storage, Parquet, and VST DB safety invariants."""

from __future__ import annotations

import asyncio
import sqlite3
from stat import S_IMODE
import threading
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from dataclasses import asdict, replace

import polars as pl
import pytest

from snapshot.store import FlowPoint
from storage.parquet_compact import compact, partition_lock
from storage.parquet_recorder import ParquetRecorder, read_closed_candles, read_flow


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
            assert recorder.last_write_ms is None
            await recorder.flush()
            assert recorder.pending_records == 0
            assert recorder.last_write_ms is not None
            assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 120_000) == (candle,)
            await recorder.record_candles("BTCUSDT", "1m", [replace(candle, close=104)])
            await recorder.record_candles("ETHUSDT", "1m", [candle])
            await recorder.record_flow_points("BTCUSDT", [FlowPoint(70_000, 2.0, None, 700.0)])
        finally:
            await recorder.close()

    asyncio.run(write())
    staged = list((tmp_path / "candles").rglob("stage-*.parquet"))
    assert len(staged) == 3
    assert all(S_IMODE(path.stat().st_mode) == 0o600 for path in staged)
    assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 120_000) == (replace(candle, close=104),)
    assert read_flow(tmp_path, "BTCUSDT", 0, 120_000) == (FlowPoint(70_000, 2.0, None, 700.0, None, None),)
    compact(tmp_path, before_ms=86_400_000)
    candle_day, = (tmp_path / "candles").rglob("day.parquet")
    flow_day, = (tmp_path / "flow").rglob("day.parquet")
    assert all(S_IMODE(path.stat().st_mode) == 0o600 for path in (candle_day, flow_day))
    assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 120_000) == (replace(candle, close=104),)


def test_vst_snapshot_heartbeat_does_not_skip_fills(repo):
    stamp = 4 * 86_400_000
    first = {"fill_id": "f1", "order_id": "synthetic-order", "symbol": "BTC-USDT", "side": "BUY",
             "ts_ms": stamp, "price": 100, "qty": 1, "pnl": None, "fee": -0.05, "raw": {}}
    second = {**first, "fill_id": "f2"}

    async def exercise():
        await repo.save_vst_snapshot(1, [], [], 0, [])
        await repo.save_vst_snapshot(stamp, [], [], 0, [first])
        await repo.save_vst_snapshot(stamp + 1, [], [], 0, [second])
        await repo.save_vst_snapshot(stamp + 900_000, [], [], 0, [])
        assert await repo.prune_vst_snapshots(stamp) == 1

    asyncio.run(exercise())
    with sqlite3.connect(repo.db_path) as db:
        assert db.execute("SELECT observed_at_ms FROM vst_reconcile_snapshots ORDER BY id").fetchall() == [
            (stamp,), (stamp + 900_000,),
        ]
        assert db.execute("SELECT count(*) FROM vst_fills").fetchone() == (2,)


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


def test_reader_waits_for_compaction_in_the_same_partition(tmp_path, candle):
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


def test_parquet_append_only_staging_read_and_scheduled_compaction(tmp_path, candle):
    c1 = candle
    c2 = replace(candle, ts_ms=120_000, close=105.0)
    c1_dup = replace(candle, close=103.5)

    async def write_and_compact():
        recorder = ParquetRecorder(tmp_path, compact_interval_s=0.0)
        try:
            await recorder.record_candles("BTCUSDT", "1m", [c1])
            await recorder.record_candles("BTCUSDT", "1m", [c1_dup, c2])
            folder = tmp_path / "candles" / "1m" / "1970-01-01"
            assert not (folder / "day.parquet").exists()
            assert len(list(folder.glob("stage-*.parquet"))) == 2
            assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 180_000) == (c1_dup, c2)

            result = await recorder.compact_partitions(include_open_days=True)
            partitions, removed, rows_after = result.partitions, result.files_removed, result.rows_after
            assert not result.errors
            assert partitions == 1
            assert removed == 1
            assert rows_after == 2
            assert (folder / "day.parquet").exists()
            assert list(folder.glob("stage-*.parquet")) == []
            assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 180_000) == (c1_dup, c2)
        finally:
            await recorder.close()

    asyncio.run(write_and_compact())


def test_trade_shard_assignment_preserves_routes_on_three_pair_rotation():
    from data.market_feed import assign_trade_shards

    anchors = ("BTCUSDT", "ETHUSDT", "BNBUSDT")
    original = {symbol: symbol for symbol in (*anchors, *(f"PAIR{i}USDT" for i in range(67)))}
    for venue in ("binanceusdm:hot", "binance-spot:trades"):
        before = assign_trade_shards({}, original, venue)
        desired = {symbol: symbol for symbol in original if symbol not in {"PAIR5USDT", "PAIR17USDT", "PAIR65USDT"}}
        desired.update({f"NEW{i}USDT": f"NEW{i}USDT" for i in range(3)})
        after = assign_trade_shards(before, desired, venue)
        before_routes = {symbol: shard for shard, members in before.items() for symbol in members}
        after_routes = {symbol: shard for shard, members in after.items() for symbol in members}
        assert set(after_routes) == set(desired)
        assert len(after_routes) == 70
        assert all(before_routes[symbol] == after_routes[symbol] for symbol in original.keys() & desired.keys())
def test_closed_vst_pnl_counts_each_execution_fee_once():
    from execution.bingx_vst_adapter import closed_position_pnl

    for gross, entry, exit, expected in (
        (-5.977120, -0.071303, -0.068360, -6.116783),
        (-10.361280, -0.122163, -0.127280, -10.610723),
    ):
        actual, source = closed_position_pnl(gross, entry, exit)
        assert round(actual, 6) == expected
        assert source == "computed_net_with_fees"
        for reported in (gross, gross + exit, gross + entry + exit):
            actual, source = closed_position_pnl(gross, entry, exit, reported)
            assert round(actual, 6) == expected
            assert source == "exchange_reported"

def test_vst_snapshot_writes_only_structural_changes_and_heartbeat(repo):
    stamp = 4 * 86_400_000
    position = {"symbol": "BTC-USDT", "positionSide": "LONG", "positionAmt": "1", "avgPrice": "100",
                "liquidationPrice": "90", "markPrice": "103", "unrealizedProfit": "3", "updateTime": stamp}
    order = {"symbol": "BTC-USDT", "orderId": "a", "stopPrice": "93", "status": "NEW", "origQty": "1"}

    async def exercise():
        await repo.save_vst_snapshot(stamp, [position], [order], 0, [])
        revalued = {**position, "liquidationPrice": "91", "markPrice": "104", "unrealizedProfit": "4",
                    "updateTime": stamp + 5000}
        await repo.save_vst_snapshot(stamp + 5000, [revalued], [{**order, "updateTime": stamp + 5000}], 0, [])
        await repo.save_vst_snapshot(stamp + 600_000, [revalued], [order], 0, [])
        await repo.save_vst_snapshot(stamp + 900_000, [revalued], [order], 0, [])
        await repo.save_vst_snapshot(stamp + 900_001, [{**revalued, "positionAmt": "0.5"}], [order], 0, [])

    asyncio.run(exercise())
    with sqlite3.connect(repo.db_path) as db:
        assert db.execute("SELECT observed_at_ms FROM vst_reconcile_snapshots ORDER BY id").fetchall() == [
            (stamp,), (stamp + 900_000,), (stamp + 900_001,),
        ]


def test_flow_compaction_preserves_each_fields_conflict_order(tmp_path):
    v2 = tmp_path / "flow" / "1970-01-01"
    v2.mkdir(parents=True)
    legacy = tmp_path / "BTCUSDT" / "flow"
    legacy.mkdir(parents=True)
    base = {"symbol": "BTCUSDT", "ts_ms": 70_000}
    pl.DataFrame([{**base, "spot_cvd": 10.0, "ingested_ns": 1}]).write_parquet(v2 / "stage-1-0001.parquet")
    pl.DataFrame([{**base, "perp_cvd": None, "futures_cvd": 30.0, "ingested_ns": 3}]).write_parquet(v2 / "stage-3-0002.parquet")
    pl.DataFrame([{**base, "spot_cvd": 20.0, "ingested_ns": 2}]).write_parquet(legacy / "1970-01.parquet")

    before = read_flow(tmp_path, "BTCUSDT", 0, 120_000)
    assert (before[0].spot_cvd, before[0].futures_cvd) == (20.0, 30.0)
    assert not compact(tmp_path, before_ms=86_400_000).errors
    assert read_flow(tmp_path, "BTCUSDT", 0, 120_000) == before


def test_flow_bucket_keeps_latest_oi_with_its_unknown_mask(tmp_path):
    from storage.parquet_recorder import read_flow_bucketed

    async def write():
        recorder = ParquetRecorder(tmp_path)
        try:
            await recorder.record_flow_points("BTCUSDT", [
                FlowPoint(61_000, None, None, None, oi_agg_usd=100, oi_venues_mask=3),
                FlowPoint(62_000, None, None, None, oi_agg_usd=200, oi_venues_mask=None),
            ])
        finally:
            await recorder.close()

    asyncio.run(write())
    point, = read_flow_bucketed(tmp_path, "BTCUSDT", 60_000, 60_000, 120_000)
    assert (point.oi_agg_usd, point.oi_venues_mask) == (200.0, None)


def test_writer_keeps_valid_records_when_one_row_has_invalid_mask(tmp_path):
    async def write():
        recorder = ParquetRecorder(tmp_path)
        try:
            await recorder.record_flow("BADUSDT", FlowPoint(61_000, None, None, None, 10, -2))
            await recorder.record_flow("BTCUSDT", FlowPoint(62_000, None, None, None, 200, 3))
            await asyncio.wait_for(recorder.flush(), timeout=2)
            assert recorder.status()["failed_records"] == 1
            assert recorder.status()["worker_running"]
            bars = read_flow(tmp_path, "BTCUSDT", 60_000, 120_000)
            assert [(b.oi_agg_usd, b.oi_venues_mask) for b in bars] == [(200.0, 3)]
        finally:
            await recorder.close()

    asyncio.run(write())


def test_parquet_flush_retries_unpublished_partition(tmp_path, candle):
    async def scenario():
        blocked = tmp_path / "candles"
        blocked.touch()
        recorder = ParquetRecorder(tmp_path)
        second = replace(candle, ts_ms=candle.ts_ms + 60_000)
        try:
            await recorder.record_candle("BTCUSDT", "1m", candle)
            await recorder.record_candle("BTCUSDT", "1m", second)
            assert await recorder.flush() is False
            assert recorder.status()["retrying"]
            assert recorder.status()["failed_records"] == 0
            blocked.unlink()
            assert await recorder.flush() is True
            assert not recorder.status()["retrying"]
            assert read_closed_candles(tmp_path, "BTCUSDT", "1m", candle.ts_ms, second.ts_ms + 60_000) == (candle, second)
        finally:
            await recorder.close()

    asyncio.run(scenario())


def test_late_sparse_flow_across_hour_boundary_survives_recompaction(tmp_path):
    folder = tmp_path / "flow" / "1970-01-01"
    folder.mkdir(parents=True)
    for sequence, value in enumerate((10., 20.), 1):
        rows = [
            {"symbol": "X", "ts_ms": ts, "ingested_ns": sequence, "oi_agg_usd": value,
             "oi_venues_mask": 3 if sequence == 1 else None, "spot_cvd": 7. if sequence == 1 else None}
            for ts in (3_600_000, 3_599_999, 7_200_000)
        ]
        pl.DataFrame(rows).write_parquet(folder / f"stage-{sequence}-0001.parquet")
        result = compact(tmp_path, before_ms=86_400_000)
        assert not result.errors
        assert result.rows_after == 3
    rows = read_flow(tmp_path, "X", 0, 8_000_000)
    assert [r.ts_ms for r in rows] == [3_599_999, 3_600_000, 7_200_000]
    assert all((r.oi_agg_usd, r.oi_venues_mask, r.spot_cvd) == (20., None, 7.) for r in rows)


def test_chart_flow_resolves_timestamp_then_field_ingestion_and_paired_mask(tmp_path):
    from storage.parquet_recorder import read_flow_bucketed

    folder = tmp_path / "flow" / "1970-01-01"
    folder.mkdir(parents=True)
    pl.DataFrame([
        dict(symbol="X", ts_ms=61_000, ingested_ns=999, oi_agg_usd=30., oi_venues_mask=3, spot_cvd=12.),
        dict(symbol="X", ts_ms=62_000, ingested_ns=7, oi_agg_usd=10., oi_venues_mask=None, spot_cvd=None),
        dict(symbol="X", ts_ms=62_000, ingested_ns=6, oi_agg_usd=20., oi_venues_mask=1, spot_cvd=None),
        dict(symbol="X", ts_ms=63_000, ingested_ns=10, oi_agg_usd=float("nan"), oi_venues_mask=5, spot_cvd=None),
    ]).write_parquet(folder / "stage-1-0001.parquet")
    expected = FlowPoint(63_000, 12., None, None, oi_agg_usd=10., oi_venues_mask=None,
                         oi_agg_ts_ms=62_000, spot_cvd_ts_ms=61_000)
    assert read_flow_bucketed(tmp_path, "X", 60_000, 60_000, 120_000) == (expected,)
    assert not compact(tmp_path, before_ms=86_400_000).errors
    assert read_flow_bucketed(tmp_path, "X", 60_000, 60_000, 120_000) == (expected,)
