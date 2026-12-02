import asyncio
from dataclasses import replace

from core.types import Zone
from data.live_touch_tracker import ActiveTradeTouchTracker
from engine.course_structure import confirmed_pivots
from execution.episode_stats import episode_statistics
from execution.signal_book import SignalBook
from strategies.course_context import telegram_course_eligible


def test_telegram_divergence_requires_direction_and_hidden_breakout():
    factors = {"data_complete": True, "rsi_divergence": "regular_bullish",
               "ma200_confluence": ["ema200_entry_atr"]}
    setup = {"structure_tf": "15m", "context_snapshot": factors}
    assert telegram_course_eligible(setup, direction="LONG", strategy_id="SFP_REVERSAL")
    assert not telegram_course_eligible(setup, direction="SHORT", strategy_id="SFP_REVERSAL")
    assert not telegram_course_eligible(setup, direction="LONG", strategy_id="TREND_BREAKOUT")
    factors["bb_squeeze"] = True
    assert not telegram_course_eligible(setup, direction="LONG", strategy_id="TREND_BREAKOUT")
    factors["rsi_divergence"] = "hidden_bullish"
    assert telegram_course_eligible(setup, direction="LONG", strategy_id="TREND_BREAKOUT")


def test_episode_bounds_keep_ambiguous_rows():
    first = {"entered_at_ms": 0, "closed_at_ms": 200, "track_b_r": -1.1,
             "track_b_exit_reason": "AMBIGUOUS_SL", "rr_net": 3.0}
    second = {"entered_at_ms": 100, "closed_at_ms": 300, "track_b_r": 1.0}
    third = {"entered_at_ms": 400, "closed_at_ms": 450, "track_b_r": 2.0}
    summary = episode_statistics([first, second, third])
    assert summary["n"] == 3
    assert summary["n_eff"] == 2
    assert summary["ambiguous_rate"] == 1 / 3
    assert summary["expectancy_opt"] == 2.0
    assert summary["expectancy_pess"] < summary["expectancy_opt"]


def test_outside_bar_uses_body_direction(candle):
    bars = tuple(replace(candle, ts_ms=index * 60_000) for index in range(5))
    outside = replace(bars[2], high=115, low=90, close=100)
    assert [point.side for point in confirmed_pivots((*bars[:2], outside, *bars[3:]))] == [1]
    assert [point.side for point in confirmed_pivots((*bars[:2], replace(outside, close=102), *bars[3:]))] == [-1]


def test_live_touch_tracker_rejects_gaps_and_preserves_order(candle):
    tracker = ActiveTradeTouchTracker()
    tracker.activate("BTCUSDT")
    for offset, seq, price in ((0, 1, 101), (12, 2, 105), (35, 3, 99), (55, 4, 103)):
        tracker.observe("BTCUSDT", 60_000 + offset, seq, price)
    assert tracker.path("BTCUSDT", candle) == ((60_000, 101), (60_012, 105), (60_035, 99), (60_055, 103))
    assert tracker.path("BTCUSDT", replace(candle, high=106)) == ()


def test_next_open_timestamp_survives_replay(repo, plan, candle):
    plan = replace(plan, zone_id="next-open", setup_kind="POC", structure_tf="15m",
                   entry_mode="next_open", tp2=155)
    zone = Zone("next-open", plan.symbol, 99, 105, "support", 1, (), (), 0, None, None, True)

    async def exercise():
        assert await repo.admit_signal(zone, plan, 60_000, lambda: {"data_complete": True}) is None
        book = SignalBook(repo)
        await book.replay_active(await repo.get_signal(plan.signal_id), [candle], as_of_ms=120_000)
        row = await repo.get_signal(plan.signal_id)
        assert row["state"] == "IN_TRADE"
        assert row["entered_at_ms"] == candle.ts_ms
        await book.replay_active(row, [candle], as_of_ms=120_000)

    asyncio.run(exercise())


def test_senior_pending_supersedes_unfilled_lower_tf(repo, plan):
    low = replace(plan, zone_id="low", setup_kind="POC", structure_tf="15m")
    high = replace(low, signal_id="senior", zone_id="high", structure_tf="1h")
    zone = Zone("low", plan.symbol, 99, 105, "support", 1, (), (), 0, None, None, True)

    async def exercise():
        def context():
            return {"data_complete": True}
        assert await repo.admit_signal(zone, low, 60_000, context) is None
        assert await repo.admit_signal(replace(zone, zone_id="high"), high, 120_000, context) is None
        old = await repo.get_signal(low.signal_id)
        assert old["state"] == "INVALIDATED"
        assert old["reject_reason"] == "SUPERSEDED_BY_HTF"
        assert (await repo.get_signal(high.signal_id))["state"] == "PENDING"

    asyncio.run(exercise())


def test_intraminute_touch_timestamps_and_replay_window(repo, plan, candle):
    import sqlite3

    from execution.signal_book import signal_replay_window

    plan = replace(plan, zone_id="precise", setup_kind="POC", structure_tf="15m",
                   entry_mode="limit", sl=95, tp1=105, tp2=130)
    zone = Zone("precise", plan.symbol, 99, 105, "support", 1, (), (), 0, 0, 0, True)
    path = {60_000: ((60_001, 101), (60_200, 99), (61_500, 105), (61_700, 103))}

    async def exercise():
        assert await repo.admit_signal(zone, plan, 60_000, lambda: {"data_complete": True}) is None
        book = SignalBook(repo)
        await book.replay_active(await repo.get_signal(plan.signal_id), [candle], as_of_ms=120_000, trade_paths=path)
        row = await repo.get_signal(plan.signal_id)
        assert row["entered_at_ms"] == 60_200
        assert signal_replay_window(row, 120_000) == (60_000, 120_000)
        await book.replay_active(row, [candle], as_of_ms=120_000, trade_paths=path)

    asyncio.run(exercise())
    with sqlite3.connect(repo.db_path) as connection:
        assert connection.execute("""
            SELECT kind,event_ts_ms FROM trade_events
            WHERE kind IN ('ENTRY_FILLED','TP_TOUCHED','TP1_PARTIAL') ORDER BY kind,event_ts_ms
        """).fetchall() == [("ENTRY_FILLED", 60_200), ("TP1_PARTIAL", 61_500), ("TP_TOUCHED", 61_500)]
