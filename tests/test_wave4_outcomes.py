import asyncio
import sqlite3
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from core.types import Candle, SignalPlan, Zone
from delivery.web_api import create_app
from engine.detectors.pump_dump import evaluate_outcome_horizon
from engine.market_diagnostics import trajectory_metrics
from execution.signal_book import SignalBook, course_markouts, funding_carry, signal_replay_window


def test_model_cannot_fill_before_admission_and_censors_after_entry_gap(repo):
    async def exercise():
        symbol = "BTCUSDT"
        zone = Zone("z", symbol, 99, 100, "support", 1, (), (), 0, None, None, True)
        before = 12 * 3_600_000 + 60_000
        plan = SignalPlan("admitted", symbol, "SFP_REVERSAL", "LONG", "PENDING", before - 100, None,
                          100, 99, 104, 107, .001, 5, zone.zone_id, None, setup_kind="PP_TRUE",
                          structure_tf="15m", trigger_tf="15m", entry_mode="next_open")
        assert await repo.admit_signal(zone, plan, before - 100, lambda: {"data_complete": True}) is None
        with sqlite3.connect(repo.db_path) as db:
            db.execute("UPDATE signals SET admitted_at_ms=? WHERE signal_id=?", (before + 250, plan.signal_id))
        book = SignalBook(repo)
        row = await repo.get_signal(plan.signal_id)
        prior = Candle(before, 100, 100.5, 99.5, 100.25, 1)
        await book.replay_active(row, (prior,), as_of_ms=before + 60_000)
        row = await repo.get_signal(plan.signal_id)
        assert row["state"] == "PENDING"
        current = replace(prior, ts_ms=before + 60_000)
        await book.replay_active(row, (prior, current), as_of_ms=before + 120_000)
        row = await repo.get_signal(plan.signal_id)
        assert row["entered_at_ms"] == current.ts_ms
        _, deadline = signal_replay_window(row, as_of_ms=before + 3 * 86_400_000)
        await book.replay_active(row, (), as_of_ms=deadline)
        assert (await repo.get_signal(plan.signal_id))["state"] == "CENSORED_AFTER_ENTRY"
        assert await repo.active_signals(symbol) == []
        with sqlite3.connect(repo.db_path) as db:
            assert db.execute("SELECT count(*) FROM trades_outcomes WHERE signal_id=?", (plan.signal_id,)).fetchone() == (0,)

    asyncio.run(exercise())


def test_pump_outcome_uses_contiguous_prefix_before_exit():
    start = 60_000
    bars = [Candle(start + i * 60_000, 100, 101, 99.5, 100, 1) for i in range(5)]
    bars[-1] = replace(bars[-1], low=98)
    outcome = evaluate_outcome_horizon(direction="LONG", entry_price=100, candles_1m=bars, ts_ms=start,
                                       horizon_ms=60 * 60_000, sl_price=99, tp1_price=110)
    assert outcome is not None
    assert outcome.failure_tag == "SL_FIRST"
    assert evaluate_outcome_horizon(direction="LONG", entry_price=100, candles_1m=bars, ts_ms=start,
                                    horizon_ms=60 * 60_000) is None
    reversal = replace(bars[0], high=102, low=99.5)
    be = evaluate_outcome_horizon(direction="LONG", entry_price=100, candles_1m=(reversal,), ts_ms=start,
                                  horizon_ms=60 * 60_000, sl_price=99, tp1_price=110, be_after_1r=True)
    assert be is not None
    assert be.intrabar_exit_ambiguous
    assert be.failure_tag == "BE_AFTER_1R"
    assert be.mfe_pct is not None
    assert be.mfe_pct >= 1.0


def test_flat_result_is_not_classified_as_loss():
    row = {"track_b_r": -1e-15, "mfe_r": 4, "mae_r": -.5}
    metrics = trajectory_metrics([row], (), n_eff=1)
    assert metrics["mfe_median_losers_r"] is None
    assert metrics["mfe_median_all_r"] == 4


def test_funding_carry_uses_remaining_notional_at_each_settlement():
    legs = [(2000, .5), (4000, .5)]
    rates = [(1000, .001), (3000, -.0004), (4500, .5)]
    expected = -.001 + .5 * .0004
    assert funding_carry(1, 500, 4000, legs, rates) == pytest.approx(expected)
    assert funding_carry(-1, 500, 4000, legs, rates) == pytest.approx(-expected)
    assert funding_carry(1, 500, 4000, legs, []) is None


def test_stats_exposes_markouts_and_filters_policy_cohorts(tmp_path, repo):
    async def exercise():
        symbol = "BTCUSDT"
        stamp = 3_600_000
        zone = Zone("z", symbol, 99, 100, "support", 1, (), (), 0, None, None, True)
        plan = SignalPlan("wave4", symbol, "SFP_REVERSAL", "LONG", "PENDING", stamp, None,
                          100, 99, 104, 107, .001, 5, zone.zone_id, None, setup_kind="PP_TRUE",
                          structure_tf="1h", trigger_tf="1h", entry_mode="limit")
        assert await repo.admit_signal(zone, plan, stamp, lambda: {"data_complete": True}) is None
        await repo.update_signal_state(plan.signal_id, "IN_TRADE", entered_at_ms=stamp + 1, entry_fill_px=100,
                                       event_details={"fill_evidence": "trade_through_2ticks", "entry_at_open": False})
        # Entry is 1ms inside its minute. At +1m/+5m/+15m, the latest closed bars
        # opened 0/4/14 minutes after stamp, not 1/5/15.
        bars = [Candle(stamp + i * 60_000, 100, 102, 99, 100 + px, 1) for i, px in [(0, .3), (4, .5), (14, .1)]]
        markouts = course_markouts("LONG", stamp + 1, 100, bars)
        later = [Candle(stamp + i * 60_000, 100, 102, 99, 101, 1) for i in (1, 5, 15)]
        assert course_markouts("LONG", stamp + 1, 100, bars + later) == markouts
        await repo.store_course_markouts(plan.signal_id, markouts)
        outcome = {"exit_ts_ms": stamp + 960_000, "exit_price": 101, "exit_reason": "TIME_STOP",
                   "outcome_policy_id": "signal_book_w4", "pnl_r_net": .5, "funding_carry_r": -.05,
                   "pnl_r_net_with_carry": .45}
        legacy = {**outcome, "outcome_policy_id": None, "exit_reason": "SL", "pnl_r_net": -1}
        with pytest.raises(ValueError, match="Outcome policy mismatch"):
            await repo.record_ab_outcomes(signal_id=plan.signal_id, track_a=outcome, track_b=outcome,
                                          track_c=legacy, close_signal=True)
        assert (await repo.get_signal(plan.signal_id))["state"] == "IN_TRADE"
        with sqlite3.connect(repo.db_path) as db:
            assert db.execute("SELECT COUNT(*) FROM trades_outcomes").fetchone() == (0,)
            db.execute("UPDATE signals SET model_outcome_policy_id=NULL WHERE signal_id=?", (plan.signal_id,))
        await repo.record_ab_outcomes(signal_id=plan.signal_id, track_a=outcome, track_b=outcome,
                                      track_c=legacy, close_signal=True)
        conflict = {**outcome, "exit_reason": "TP2", "exit_ts_ms": stamp + 1_020_000}
        await repo.record_ab_outcomes(signal_id=plan.signal_id, track_a=None, track_b=None, track_c=conflict, close_signal=False, events=[{
            "kind": "TRACK_CLOSED", "track": "TRACK_C_BE_1R", "event_ts_ms": conflict["exit_ts_ms"],
            "price": conflict["exit_price"], "reason": conflict["exit_reason"],
        }])
        with sqlite3.connect(repo.db_path) as db:
            assert db.execute("SELECT reason FROM trade_events WHERE track='TRACK_C_BE_1R' "
                              "AND kind='TRACK_CLOSED'").fetchall() == [("SL",)]
        other_zone = replace(zone, zone_id="z2", symbol="ETHUSDT")
        other = replace(plan, signal_id="open", zone_id=other_zone.zone_id, symbol=other_zone.symbol)
        assert await repo.admit_signal(other_zone, other, stamp, lambda: {"data_complete": True}) is None

    asyncio.run(exercise())
    app = create_app(db_path=repo.db_path, parquet_dir=tmp_path, initialize_db=False, projections_only=True)
    with TestClient(app) as client:
        data = client.get("/api/stats?outcome_policy_id=signal_book_w4").json()
        assert data["track_c_be_1r"]["n"] == 0
        legacy = client.get("/api/stats?outcome_policy_id=legacy").json()
        assert legacy["track_c_be_1r"]["n"] == 0
        assert legacy["recent_trades"] == data["recent_trades"]
        assert legacy["equity_curve"] == data["equity_curve"]
        all_policies = client.get("/api/stats?outcome_policy_id=all").json()
        assert all_policies["track_c_be_1r"]["n"] == 0
        assert {x["lifecycle_counts"]["admitted"] for x in (data, legacy, all_policies)} == {2}
        assert {x["lifecycle_counts"]["vst_filled"] for x in (data, legacy, all_policies)} == {0}
        assert any(row["signal_id"] == "open" and row["model_pnl_r"] is None for row in data["recent_trades"])
        row = next(row for row in data["recent_trades"] if row["signal_id"] == "wave4")
        assert row["decision_policy_id"] == "course_v25_w4"
        assert row["outcome_policy_id"] == "signal_book_w4"
        assert row["fill_evidence"] == "trade_through_2ticks"
        assert [row[f"markout_{n}m_bps"] for n in (1, 5, 15)] == pytest.approx([30, 50, 10])
        assert row["pnl_r_net_with_carry"] == .45
        assert client.get("/api/stats?decision_policy_id=legacy").json()["recent_trades"] == data["recent_trades"]


def test_alert_replay_counts_target_before_available_entry(tmp_path):
    from snapshot.history_provider import CandleHistoryProvider
    from storage.parquet_recorder import ParquetRecorder
    from tools.replay_alert_availability import evaluate

    async def write():
        recorder = ParquetRecorder(tmp_path)
        try:
            await recorder.record_candles("BTCUSDT", "1m", [
                Candle(60_000, 101, 102, 99.5, 101, 5),
                Candle(120_000, 102, 104, 101, 103, 5),
            ])
        finally:
            await recorder.close()

    asyncio.run(write())
    row = {"family": "pump_dump", "symbol": "BTCUSDT", "direction": "LONG", "ts_ms": 60_000,
           "tg_ack_ms": 119_000, "entry_price": 100, "sl_price": 98, "tp1_price": 103, "spread_bps": 2}
    history = CandleHistoryProvider(tmp_path)
    baseline = evaluate(history, row, 120_000, published=False)
    published = evaluate(history, row, 120_000, published=True)
    assert baseline["failure_tag"] == "TP1_FIRST"
    assert published["failure_tag"] == "MISSED_TP1_BEFORE_ENTRY"
    assert evaluate(history, row, 120_000, published=True) == published


@pytest.mark.parametrize("side,stop,target,end", [("LONG", 99, 103, 98), ("SHORT", 101, 97, 102)])
def test_exit_and_full_window_returns_are_independent(side, stop, target, end):
    stamp = 600_000
    bars = [Candle(stamp, 100, max(100, target), min(100, target), target, 1),
            Candle(stamp + 60_000, target, max(target, end), min(target, end), end, 1)]
    args = dict(direction=side, entry_price=100, sl_price=stop, tp1_price=target,
                ts_ms=stamp, horizon_ms=120_000, cost_pct=.0015)
    result = evaluate_outcome_horizon(candles_1m=bars, **args)
    assert result is not None
    assert result.failure_tag == "TP1_FIRST"
    assert result.ret_close_pct == pytest.approx(3)
    assert result.net_ret_close_pct == pytest.approx(2.85)
    assert result.window_close_pct == pytest.approx(-2)
    early = evaluate_outcome_horizon(candles_1m=bars[:1], **args)
    assert early is not None
    assert early.window_close_pct is None
    assert early.ret_close_pct == result.ret_close_pct


@pytest.mark.parametrize(("side", "sign"), [("LONG", 1), ("SHORT", -1)])
@pytest.mark.parametrize("tp1_full", [False, True])
def test_replay_journals_only_targets_in_exit_policy(repo, side, sign, tp1_full):
    from core.types import course_exit_policy

    def px(price):
        return 100 + sign * (price - 100)

    async def exercise():
        stamp = 600_000
        zone = Zone("z", "BTCUSDT", 100., 100., "support" if sign > 0 else "resistance", 7., (), (),
                    0, None, stamp, True)
        plan = SignalPlan("s", zone.symbol, "SFP_REVERSAL", side, "PENDING", stamp, None,
                          100., px(98), px(105), px(108), .001, 3., zone.zone_id, None,
                          setup_kind="PP_TRUE", structure_tf="1h", trigger_tf="15m", entry_mode="next_open",
                          counter_trend=tp1_full, exit_policy=course_exit_policy(tp1_full))
        assert await repo.admit_signal(zone, plan, stamp, lambda: {"data_complete": True}) is None
        await repo.update_signal_state(plan.signal_id, "IN_TRADE", entered_at_ms=stamp, entry_fill_px=100.,
                                       event_details={"entry_at_open": True})
        row = await repo.get_signal(plan.signal_id)
        minute = Candle(stamp, 100., max(px(109), 100.), min(px(109), 100.), px(109), 1)
        await SignalBook(repo).replay_active(
            row, [minute], as_of_ms=stamp + 60_000, trade_paths={stamp: ((stamp, 100.), (stamp + 1_000, px(109)))},
        )
        with sqlite3.connect(repo.db_path) as connection:
            touched = connection.execute(
                "SELECT DISTINCT track FROM trade_events WHERE signal_id='s' AND kind='TP_TOUCHED' ORDER BY track",
            ).fetchall()
            exited = connection.execute(
                "SELECT reason FROM trade_events WHERE signal_id='s' AND kind='TRACK_CLOSED' ORDER BY track",
            ).fetchall()
        assert exited == [("TP1" if tp1_full else "TP2",)] * 3
        assert touched == ([("TP1",)] if tp1_full else [("TP1",), ("TP2",)])

    asyncio.run(exercise())


@pytest.mark.parametrize(("side", "sign"), [("LONG", 1), ("SHORT", -1)])
@pytest.mark.parametrize("ordered", [False, True])
def test_stop_gap_mae_includes_the_recorded_exit_price(side, sign, ordered):
    def px(price):
        return 100 + sign * (price - 100)

    async def exercise():
        plan = SignalPlan("s", "BTCUSDT", "SFP_REVERSAL", side, "IN_TRADE", 0, None, 100.,
                          px(98), px(105), px(108), .001, 4., "z", None,
                          setup_kind="PP_TRUE", structure_tf="1h", trigger_tf="15m")
        book = SignalBook()
        book.open_trade(plan, entry_ms=0, deadline_ms=600_000, timeframe_ms=60_000)
        stamp = 60_000
        minute = Candle(stamp, 100., max(100., px(95)), min(100., px(95)), px(95), 1)
        path = ((stamp, 100.), (stamp + 100, px(95))) if ordered else ()
        result = await book.on_closed_candle("s", minute, as_of_ms=120_000, trade_path=path)
        assert result is not None
        adverse_distance = 5. if ordered else 2.
        for name in ("track_a", "track_b", "track_c"):
            outcome = result[name]
            assert outcome.exit_price == px(100. - adverse_distance)
            assert outcome.exit_reason == "SL"
            assert outcome.mae_r == pytest.approx(-adverse_distance / 2.1)
            assert outcome.pnl_r_net == pytest.approx(-(adverse_distance + .1) / 2.1)

    asyncio.run(exercise())
