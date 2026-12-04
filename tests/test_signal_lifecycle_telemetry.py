import asyncio
from dataclasses import replace

from core.types import Candle, Zone
from data.live_touch_tracker import ActiveTradeTouchTracker
from execution.signal_book import SignalBook


def test_live_entry_touch_is_linked_to_active_signal():
    tracker = ActiveTradeTouchTracker()
    tracker.watch_entry("old", "BTCUSDT", "LONG", 100, 60_010)
    tracker.observe("BTCUSDT", 60_009, 1, 99)
    tracker.observe("BTCUSDT", 60_011, 2, 101)
    assert tracker.entry_touch("old", "BTCUSDT") is None
    tracker.observe("BTCUSDT", 60_012, 3, 100)
    tracker.observe("BTCUSDT", 60_013, 4, 99)
    assert tracker.entry_touch("old", "BTCUSDT") == 60_012
    tracker.watch_entry("next", "BTCUSDT", "SHORT", 100, 60_014)
    tracker.observe("BTCUSDT", 60_015, 5, 99)
    tracker.observe("BTCUSDT", 60_016, 6, 101)
    assert tracker.entry_touch("old", "BTCUSDT") is None
    assert tracker.entry_touch("next", "BTCUSDT") == 60_016


def test_model_touch_telegram_ack_and_actual_admission_time(repo, plan):
    plan = replace(plan, zone_id="timing", setup_kind="POC", structure_tf="15m", entry_mode="limit",
                   sl=94, tp1=110, tp2=140)
    zone = Zone("timing", plan.symbol, 99, 105, "support", 1, (), (), 0, None, None, True)

    async def exercise():
        assert await repo.admit_signal(zone, plan, 60_000, lambda: {"data_complete": True}) is None
        row = await repo.get_signal(plan.signal_id)
        assert row["structural_candle_close_ms"] == plan.formed_at_ms
        assert row["admitted_at_ms"] >= 60_000
        await repo.set_signal_telegram_root(plan.signal_id, 1, 2, chat_id="offline",
                                            published_at_ms=row["admitted_at_ms"] + 1)
        assert (await repo.get_signal(plan.signal_id))["tg_ack_ms"] == row["admitted_at_ms"] + 1
        minute = (row["admitted_at_ms"] // 60_000 + 1) * 60_000
        # Anchor the synthetic market replay to the full minute after admission.
        replay = {**row, "snapshot_ref": f"as_of_ms:{minute - 1}"}
        bar = Candle(minute, 101, 103, 100, 102, 1)
        book = SignalBook(repo)
        await book.replay_active(replay, [bar], as_of_ms=minute + 60_000)
        row = await repo.get_signal(plan.signal_id)
        assert (row["first_touch_ms"], row["first_touch_source"]) == (minute + 60_000, "candle_close_bound")
        await book.replay_active(row, [bar], as_of_ms=minute + 60_000,
                                            trade_paths={minute: ((minute + 20, 101), (minute + 30, 100))})
        row = await repo.get_signal(plan.signal_id)
        assert (row["first_touch_ms"], row["first_touch_exchange"], row["first_touch_source"]) == (
            minute + 30, "binanceusdm", "agg_trade",
        )

    asyncio.run(exercise())


def test_vst_submission_and_partial_then_full_fill_times(repo, plan):
    plan = replace(plan, zone_id="filled", setup_kind="POC", structure_tf="1h")
    zone = Zone("filled", plan.symbol, 99, 105, "support", 1, (), (), 0, None, None, True)

    async def exercise():
        assert await repo.admit_signal(zone, plan, 60_000, lambda: {"data_complete": True}) is None
        assert await repo.reserve_vst_trade(
            plan.signal_id, 63_000, client_id="offline", symbol="BTC-USDT",
            execution={"request": {"quantity": "2", "price": "100"}, "reference_price": 100},
        )
        await repo.save_vst_trade(
            plan.signal_id, 65_000, {"entry_order_id": "first", "entry_order_status": "NEW", "state": "ORDER_OPEN"},
            entry_attempt=(63_001, 100.5, 63_000), response_ms=65_000,
        )
        row = await repo.get_signal(plan.signal_id)
        assert (
            row["vst_attempt_ms"], row["vst_mark_price"], row["vst_response_ms"],
            row["vst_touched_before_submit"], row["vst_first_fill_ms"],
        ) == (63_001, 100.5, 65_000, 1, None)
        first = {"client_order_id": "offline", "order_id": "first", "symbol": "BTC-USDT", "side": "BUY",
                 "fill_id": "a", "ts_ms": 64_000, "price": 99, "qty": 1, "pnl": None, "fee": None, "raw": {}}
        await repo.save_vst_snapshot(65_100, [], [], 1, [first])
        row = await repo.get_signal(plan.signal_id)
        assert (row["vst_first_fill_ms"], row["vst_full_fill_ms"], row["vst_avg_fill_price"]) == (64_000, None, 99)
        second = {**first, "fill_id": "b", "ts_ms": 65_300, "price": 101}
        await repo.save_vst_snapshot(65_400, [], [], 1, [first, second])
        row = await repo.get_signal(plan.signal_id)
        assert (row["vst_first_fill_ms"], row["vst_full_fill_ms"], row["vst_avg_fill_price"]) == (64_000, 65_300, 100)

    asyncio.run(exercise())


def test_vst_rejection_records_mark_without_inventing_attempt(repo, plan):
    plan = replace(plan, zone_id="rejected", setup_kind="POC", structure_tf="1h")
    zone = Zone("rejected", plan.symbol, 99, 105, "support", 1, (), (), 0, None, None, True)

    async def exercise():
        assert await repo.admit_signal(zone, plan, 60_000, lambda: {"data_complete": True}) is None
        await repo.skip_vst_trade(plan.signal_id, 65_000, "VST_TOO_CLOSE_TO_TP1",
                                  client_id="offline", symbol="BTC-USDT", mark_price=110.25)
        row = await repo.get_signal(plan.signal_id)
        assert row["vst_mark_price"] == 110.25
        assert row["vst_attempt_ms"] is None
        assert row["vst_response_ms"] is None
        assert row["terminal_reason"] == "VST_TOO_CLOSE_TO_TP1"

    asyncio.run(exercise())
