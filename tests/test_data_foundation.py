import asyncio
import json
import sqlite3
import threading
from dataclasses import asdict, replace

import polars as pl
import pytest

from core.types import MarketSnapshot, StructureLevel, Zone
from data.market_feed import MarketFeed
from execution.signal_book import SignalBook
from storage.parquet_compact import compact
from storage.parquet_recorder import ParquetRecorder, read_closed_candles, read_flow
from snapshot.store import FlowPoint
from strategies.diagnostics import record_course_rejection


def test_spot_heartbeat_can_be_read_at_snapshot_time():
    feed = MarketFeed()
    feed.symbols = ("BTCUSDT",)
    feed.spot_market_symbols = {"BTCUSDT": "BTC/USDT"}
    feed._spot_trade_streams = {"BTCUSDT": "spot-shard"}
    feed._stream_conn_counts["spot-shard"] = 1
    feed._trade_cursors[("binance-spot", "BTCUSDT")] = (1_000, 1)
    feed._record_stream_update("spot-shard", 1_000)
    assert feed.spot_feed_live("BTCUSDT", 1_500)
    assert feed.spot_freshness(1_500) == (0, [])
    assert not feed.spot_feed_live("BTCUSDT", 999)
    assert feed.spot_freshness(183_000) == (1, ["BTCUSDT"])
    feed._record_stream_update("spot-shard", 2_001)
    feed._stream_conn_counts.clear()
    assert feed.spot_freshness(2_001) == (1, ["BTCUSDT"])


def test_course_rejection_deduplicates_alternating_reasons(tmp_path, monkeypatch):
    import logging

    monkeypatch.chdir(tmp_path)
    (tmp_path / "data").mkdir()
    structure = StructureLevel("15m", "POC", "LONG", 0, 60_000, 95, 104, 100, 99, 101, 4, .7, "fixture")
    zone = Zone("dedup-fixture", "BTCUSDT", 99, 101, "support", 1, (), (), 0, 0, 60_000, True,
                structure=structure)
    logger = logging.getLogger("edgehunter.course_rejections")
    try:
        for stamp, reason in ((1_000, "A"), (2_000, "B"), (3_000, "A"), (1_801_000, "A")):
            record_course_rejection(MarketSnapshot("BTCUSDT", stamp), zone, "SFP_REVERSAL", reason, {})
        rows = [json.loads(line) for line in (tmp_path / "data/course_rejections.jsonl").read_text().splitlines()]
        assert [(r["ts_ms"], r["reject_reason"]) for r in rows] == [
            (1_000, "A"), (2_000, "B"), (1_801_000, "A"),
        ]
    finally:
        for handler in tuple(logger.handlers):
            logger.removeHandler(handler)
            handler.close()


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
            assert recorder.pending_records == 0 and recorder.last_write_ms is not None
            assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 120_000) == (candle,)
            await recorder.record_candles("BTCUSDT", "1m", [replace(candle, close=104)])
            await recorder.record_candles("ETHUSDT", "1m", [candle])
            await recorder.record_flow_points("BTCUSDT", [FlowPoint(70_000, 2.0, None, 700.0)])
        finally:
            await recorder.close()

    asyncio.run(write())
    assert len(list((tmp_path / "candles").rglob("stage-*.parquet"))) == 3
    assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 120_000) == (replace(candle, close=104),)
    assert read_flow(tmp_path, "BTCUSDT", 0, 120_000) == (FlowPoint(70_000, 2.0, None, 700.0, None, None),)
    compact(tmp_path, before_ms=86_400_000)
    assert len(list((tmp_path / "candles").rglob("*.parquet"))) == 1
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


def test_vst_snapshot_ignores_valuation_only_for_positions(repo):
    stamp = 4 * 86_400_000
    position = {"symbol": "BTC-USDT", "positionSide": "LONG", "positionAmt": "1",
                "avgPrice": "100", "leverage": "3", "markPrice": "110", "unrealizedProfit": "10",
                "margin": "33", "positionValue": "110", "pnlRatio": "0.3"}
    moved = {**position, "markPrice": "120", "unrealizedProfit": "20", "margin": "35",
             "positionValue": "120", "pnlRatio": "0.6"}
    order = {"orderId": "synthetic-order", "markPrice": "110"}

    async def exercise():
        await repo.save_vst_snapshot(stamp, [position], [order], 1, [])
        await repo.save_vst_snapshot(stamp + 1, [moved], [order], 1, [])
        await repo.save_vst_snapshot(stamp + 300_000, [moved], [order], 1, [])
        resized = {**moved, "positionAmt": "2"}
        await repo.save_vst_snapshot(stamp + 300_001, [resized], [order], 1, [])
        await repo.save_vst_snapshot(stamp + 300_002, [resized], [{**order, "markPrice": "120"}], 1, [])

    asyncio.run(exercise())
    with sqlite3.connect(repo.db_path) as db:
        assert db.execute("""
            SELECT observed_at_ms, json_extract(positions_json, '$[0].markPrice')
            FROM vst_reconcile_snapshots ORDER BY id
        """).fetchall() == [
            (stamp, "110"), (stamp + 300_000, "120"), (stamp + 300_001, "120"), (stamp + 300_002, "120"),
        ]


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

            partitions, removed, _, rows_after = await recorder.compact_partitions(include_open_days=True)
            assert partitions == 1
            assert removed == 1
            assert rows_after == 2
            assert (folder / "day.parquet").exists()
            assert list(folder.glob("stage-*.parquet")) == []
            assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 180_000) == (c1_dup, c2)
        finally:
            await recorder.close()

    asyncio.run(write_and_compact())


def test_macro_feed_reads_local_etf_flows_json_before_http(tmp_path):
    from data.external_feeds import MacroFeed, _load_local_etf_flows

    flows_file = tmp_path / "etf_flows.json"
    assert _load_local_etf_flows(flows_file) is None

    flows_file.write_text("{broken json", encoding="utf-8")
    assert _load_local_etf_flows(flows_file) is None

    flows_file.write_text('{"2026-12-07": 214.0, "2026-12-08": 418.2, "bad-date": 1.0}', encoding="utf-8")
    assert _load_local_etf_flows(flows_file) == {"date": "2026-12-08", "net_flow_usd_m": 418.2}

    async def exercise():
        feed = MacroFeed(
            endpoints={"ETF_flows": "http://127.0.0.1:0/should-not-be-called"},
            etf_flows_path=flows_file,
        )
        try:
            result = await feed.fetch()
            assert result["ETF_flows"] == {"date": "2026-12-08", "net_flow_usd_m": 418.2}
            assert feed.error_count == 0
            assert "ETF_flows" in feed.fetched_at_ms
        finally:
            await feed.close()

    asyncio.run(exercise())
