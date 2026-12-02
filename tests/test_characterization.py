import asyncio
import sqlite3
from dataclasses import replace

import pytest

from core.types import Zone
from snapshot.store import FlowPoint
from execution.bingx_vst_adapter import AccountView, BingXVSTAdapter, leg_client_id
from execution.signal_book import SignalBook
from storage.parquet_compact import compact
from storage.parquet_recorder import ParquetRecorder, read_closed_candles
from strategies.course import _has_htf_conflict


def test_initialization_repairs_legacy_macro_events(repo):
    with sqlite3.connect(repo.db_path) as db:
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        db.execute("ALTER TABLE macro_events DROP COLUMN notified_at_ms")
        db.execute("PRAGMA user_version=0")
    asyncio.run(repo.initialize())
    asyncio.run(repo.initialize())
    with sqlite3.connect(repo.db_path) as db:
        columns = [row[1] for row in db.execute("PRAGMA table_info(macro_events)")]
        assert columns.count("notified_at_ms") == 1
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)


def test_pending_retire_persists_and_terminal_state_cannot_reopen(repo, plan):
    async def exercise():
        zone = Zone("synthetic-zone", plan.symbol, 99, 101, "support", 1, (), (), 0, None, None, True)
        course = replace(plan, zone_id=zone.zone_id, setup_kind="POC", structure_tf="15m")
        assert await repo.admit_signal(zone, course, 60_000, lambda: {"data_complete": True}) is None
        await repo.invalidate_pending_course(plan.signal_id, cutoff=120_000, reason="COURSE_USED_LEVEL")
        with pytest.raises(ValueError):
            await repo.update_signal_state(plan.signal_id, "IN_TRADE", entered_at_ms=180_000)

    asyncio.run(exercise())
    with sqlite3.connect(repo.db_path) as db:
        assert db.execute("SELECT state, reject_reason, closed_at_ms FROM signals").fetchone() == (
            "INVALIDATED", "COURSE_USED_LEVEL", 120_000,
        )


def test_signal_book_replay_respects_closed_bars_and_gaps(repo, plan, candle):
    async def exercise():
        await repo.admit_signal(Zone("fixture", plan.symbol, 99, 101, "support", 1, (), (), 0, None, None, True),
                                plan, 60_000)
        row, = await repo.active_signals()
        book = SignalBook(repo)
        await book.replay_active(row, [candle], as_of_ms=119_999)
        assert (await repo.active_signals())[0]["state"] == "PENDING"
        await book.replay_active(row, [candle], as_of_ms=120_000)
        assert (await repo.active_signals())[0]["state"] == "IN_TRADE"

    asyncio.run(exercise())


def test_matching_foreign_stop_is_not_owned(stop_order):
    adapter = BingXVSTAdapter(None, None, None, {}, signal_data_complete=None)
    view = AccountView([], [stop_order], {stop_order["orderId"]: stop_order}, False, 60_000)
    row = {"exchange_symbol": stop_order["symbol"]}
    execution = {
        "legs": {}, "request": {"side": "BUY", "positionSide": "BOTH"},
        "targets": {"SL": "90"}, "submit_started_ms": 60_000,
    }
    assert adapter._match_leg(view, row, execution, "synthetic-entry", "SL") == (stop_order, False)
    entry_id = "e" * 40
    execution["request"]["clientOrderId"] = entry_id
    stop_order["clientOrderId"] = leg_client_id(entry_id, "SL")
    assert len(stop_order["clientOrderId"]) == 40
    assert adapter._match_leg(view, row, execution, "synthetic-entry", "SL") == (stop_order, True)
    del stop_order["clientOrderId"]
    execution["legs"]["SL"] = {"order_id": stop_order["orderId"]}
    assert adapter._match_leg(view, row, execution, "synthetic-entry", "SL") == (stop_order, True)


def test_parquet_round_trip_survives_compaction(tmp_path, candle):
    async def write():
        recorder = ParquetRecorder(tmp_path)
        await recorder.start()
        try:
            await recorder.record_candle("BTCUSDT", "1m", candle)
            await recorder.record_flow("BTCUSDT", FlowPoint(60_000, 4, -3, 1_000))
            await recorder.flush()
        finally:
            await recorder.close()

    asyncio.run(write())
    assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 120_000) == (candle,)
    assert compact(tmp_path, before_ms=86_400_000)[::2] == (2, 2)
    assert read_closed_candles(tmp_path, "BTCUSDT", "1m", 0, 120_000) == (candle,)


def test_course_15m_requires_alignment_but_1h_allows_unknown():
    assert _has_htf_conflict("15m", [], "LONG")
    assert not _has_htf_conflict("15m", [{"tf": "1h", "direction": "LONG"}], "LONG")
    assert _has_htf_conflict("15m", [{"tf": "1h", "direction": "SHORT"}], "LONG")
    assert not _has_htf_conflict("1h", [], "LONG")


@pytest.mark.parametrize(("symbol", "asset", "scale"), [
    ("100PEPE/USDT:USDT", "PEPE", 100),
    ("1000000BONK-USDT", "BONK", 1_000_000),
    ("1INCHUSDT", "1INCH", 1),
])
def test_canonical_symbol_and_contract_units(symbol, asset, scale):
    from core.instruments import canonical_asset_key, symbol_multiplier

    assert canonical_asset_key(symbol) == asset
    assert symbol_multiplier(symbol) == scale
