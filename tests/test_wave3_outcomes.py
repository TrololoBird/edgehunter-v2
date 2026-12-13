import asyncio
import sqlite3

import pytest

from core.types import Candle, SignalPlan
from delivery.working_trades import model_summary
from engine.detectors.pump_dump import evaluate_outcome_horizon
from execution.signal_book import SignalBook
from storage.trade_journal import MODEL, write_events


def test_model_stats_flat_band_excludes_roundoff_and_preserves_boundaries():
    rows = [
        dict(signal_id=str(i), logic_version=25, track_a_r=r, track_b_r=r,
             track_a_exit_ts_ms=i, track_b_exit_ts_ms=i, track_a_exit_reason="TRAP_BE_EXIT",
             track_b_exit_reason="TRAP_BE_EXIT", mfe_r=0., mae_r=0.)
        for i, r in enumerate((0., 1e-15, -1e-15, .005, -.005, .02))
    ]
    summary = model_summary([], rows, {})
    assert summary["flat_count"] == 3
    assert summary["win_rate"] == pytest.approx(2 / 3)
    assert summary["profit_factor"] == pytest.approx(5)


def test_shadow_stop_caps_mae_and_reports_round_trip_cost():
    case = evaluate_outcome_horizon(
        direction="LONG", entry_price=100, ts_ms=60_000, horizon_ms=60_000,
        candles_1m=(Candle(60_000, 100, 104, 95, 97, 1),), sl_price=98, tp1_price=105,
        cost_pct=.0015,
    )
    assert case is not None
    assert case.mae_pct == -2
    assert case.ret_close_pct == -2
    assert case.net_ret_close_pct == pytest.approx(-2.15)


def test_track_c_same_bar_be_is_conservative():
    class Sink:
        def __init__(self):
            self.closed = {}

        async def record_ab_outcomes(self, signal_id, track_a, track_b, track_c=None, **_):
            for track, outcome in (("a", track_a), ("b", track_b), ("c", track_c)):
                if outcome:
                    self.closed[track] = outcome

    async def check():
        sink = Sink()
        book = SignalBook(sink)
        p = SignalPlan("v25:example", "TESTUSDT", "SFP_REVERSAL", "LONG", "IN_TRADE", 0, 0,
                       100., 99., 101.5, 103., .001, 2.6, None, None, setup_kind="PP_TRUE", structure_tf="1h")
        book.open_trade(p, entry_ms=60_000, deadline_ms=120_000, timeframe_ms=60_000)
        await book.on_closed_candle(p.signal_id, Candle(60_000, 100, 103, 99.5, 102, 1), as_of_ms=120_000)
        assert sink.closed["c"]["exit_reason"] == "AMBIGUOUS_BE"
        assert sink.closed["c"]["pnl_r_net"] == 0.0

    asyncio.run(check())


def test_correct_track_close_preserves_telegram_event(tmp_path):
    with sqlite3.connect(tmp_path / "journal.db") as db:
        db.execute("""CREATE TABLE trade_events (
           signal_id TEXT, source TEXT, kind TEXT, track TEXT, event_ts_ms INTEGER,
           price REAL, qty REAL, reason TEXT, details_json TEXT, tg_state TEXT,
           tg_message_id INTEGER, UNIQUE(signal_id,source,kind,track)
        )""")
        event = dict(kind="TRACK_CLOSED", track="TRACK_C_BE_1R", event_ts_ms=60_000, price=100, reason="BE")
        write_events(db, "plan", MODEL, [event])
        db.execute("UPDATE trade_events SET tg_message_id=42")
        write_events(db, "plan", MODEL, [dict(event, event_ts_ms=120_000, price=103, reason="TP2")],
                     correct_track_close=True)
        assert db.execute("SELECT event_ts_ms,price,reason,tg_message_id FROM trade_events").fetchone() == (
            60_000, 100., "BE", 42,
        )


def test_lifecycle_requires_both_timestamps(tmp_path):
    from delivery.web_api import ReadOnlySQLitePool
    from delivery.working_trades import lifecycle_summary

    path = tmp_path / "timely.db"
    with sqlite3.connect(path) as db:
        db.executescript("""
            CREATE TABLE signals (signal_id TEXT, logic_version INT, strategy_id TEXT, setup_json TEXT,
              tg_ack_ms INT, first_touch_ms INT, entered_at_ms INT, vst_first_fill_ms INT, first_touch_source TEXT,
              fill_evidence TEXT);
            CREATE TABLE vst_demo_orders (signal_id TEXT, order_id TEXT, filled_qty REAL, fill_price REAL);
            CREATE TABLE working_trades (signal_id TEXT, source TEXT, entered_at_ms INT,
              filled_qty REAL, vst_fill_px REAL, entry_order_id TEXT);
            CREATE TABLE vst_fills (signal_id TEXT, order_id TEXT, quantity REAL);
            INSERT INTO signals VALUES ('before',25,'S','{}',1,2,NULL,NULL,'agg_trade',NULL),
              ('equal',25,'S','{}',2,2,NULL,NULL,'agg_trade',NULL),('no_touch',25,'S','{}',1,NULL,NULL,NULL,NULL,NULL),
              ('unknown',25,'S','{}',NULL,2,NULL,NULL,'agg_trade',NULL),
              ('bounded',25,'S','{}',90100,120000,NULL,NULL,'candle_close_bound',NULL);
            UPDATE signals SET entered_at_ms=10,fill_evidence='touch_only_ohlc' WHERE signal_id='before';
            INSERT INTO vst_demo_orders VALUES ('equal','partial',0,0), ('before','accepted',0,0);
            INSERT INTO vst_fills VALUES ('equal','partial',0.1);
        """)

    async def check():
        pool = ReadOnlySQLitePool(path)
        await pool.open()
        try:
            summary = await lifecycle_summary(pool, "1=1", ())
            assert summary["lifecycle_counts"]["model_entries_by_evidence"]["touch_only_ohlc"] == 1
            assert summary["lifecycle_counts"]["vst_filled"] == 1
            assert summary["timely"] == {
                "proven_before_touch": 1, "proven_late": 1, "no_touch_observed": 1, "unknown": 2,
                "admitted_denominator": 5, "compared_denominator": 2, "proven_before_touch_rate": .5,
            }
        finally:
            await pool.close()

    asyncio.run(check())
