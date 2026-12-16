import asyncio
import json
import sqlite3
from dataclasses import asdict, replace

import pytest

from core.types import Candle, MarketSnapshot
from data.market_feed import MarketFeed
from engine.detectors.macro_rebound import MacroReboundEngine, MacroReboundInput
from engine.detectors.pump_dump import PumpDumpEngine, SymbolPumpDumpState
from engine.market_diagnostics import thin_book_metrics
from snapshot.store import FlowPoint


def test_balanced_flow_and_a_nine_bps_book_do_not_signal_thin_book():
    bars = tuple(Candle(i * 60_000, 100, 102, 100, 101, 1, 1_000_000, 500_000) for i in range(50))
    bids = [(99.955 - i * .001, 10) for i in range(20)]
    asks = [(100.045 + i * .001, 10) for i in range(20)]
    result = thin_book_metrics(bars, None, {"binance": {"bids": bids, "asks": asks}})
    assert result["kyle_lambda"] is None
    assert result["obi_binance"] is not None
    assert result["thin_book_risk"] is False


def test_pump_dump_new_low_invalidates_oi_confirmation_without_new_samples():
    engine = PumpDumpEngine()
    symbol = "TESTUSDT"
    state = SymbolPumpDumpState(symbol, phase="DUMP_QUALIFIED", base_price=100,
                                pump_start_ms=900_000, impulse_low=90, impulse_low_ts_ms=1_800_000,
                                oi_flushed=True, oi_anchor_status="CONFIRMED")
    bar = Candle(2_700_000, 90, 93, 88, 89, 1, 100, 50)
    engine.evaluate_state(state, MarketSnapshot(symbol, 3_600_000, price=89, candles_15m=(bar,)),
                          oi_samples=((900_000, 100), (1_850_000, 82)))
    assert state.impulse_low == 88
    assert (state.oi_flushed, state.oi_expanding, state.oi_anchor_status) == (False, False, "UNKNOWN")


def test_queued_5m_bars_follow_event_order_and_publish_only_after_db_commit(repo, tmp_path):
    from app import EdgeHunterApp

    class ReadyFeed(MarketFeed):
        def incomplete_signal_data(self, *args, **kwargs):
            return ()

    async def exercise():
        app = EdgeHunterApp(db_path=repo.db_path, parquet_path=tmp_path)
        app.repo = repo
        app.feed = ReadyFeed()
        symbol = "BTCUSDT"
        state = SymbolPumpDumpState(symbol, phase="PUMP_QUALIFIED")
        app.pump_dump_engine.states[symbol] = state
        bars = (Candle(300_000, 100, 102, 100, 101, 1, 100, 50),
                Candle(600_000, 101, 103, 101, 102, 1, 100, 50))
        app.feed.store.merge_candles(symbol, "5m", bars)
        initial = asdict(state)
        with repo._connection() as db:
            db.execute("""CREATE TRIGGER deny_phase_write BEFORE INSERT ON pump_dump_state
                          BEGIN SELECT RAISE(ABORT, 'fixture rejection'); END""")
        with pytest.raises(sqlite3.IntegrityError, match="fixture rejection"):
            await app._evaluate_phase_5m(symbol, 600_000, "5m")
        assert asdict(app.pump_dump_engine.states[symbol]) == initial
        with repo._connection() as db:
            db.execute("DROP TRIGGER deny_phase_write")
        for bar in bars:
            await app._evaluate_phase_5m(symbol, bar.ts_ms + 300_000, "5m")
            assert app.pump_dump_engine.states[symbol].last_5m_bar_ts_ms == bar.ts_ms
            with repo._read_connection() as db:
                row = db.execute("SELECT state_json FROM pump_dump_state WHERE symbol=?", (symbol,)).fetchone()
            assert json.loads(row[0])["last_5m_bar_ts_ms"] == bar.ts_ms

    asyncio.run(exercise())


def test_macro_rebound_requires_a_distinct_oi_sample_and_saves_outbox_atomically(repo):
    symbol = "BTCUSDT"
    end = 3_600_000
    engine = MacroReboundEngine()
    state = engine.get_state(symbol)
    state.phase = "FLUSH_ARMED"
    state.flush_high = 100
    state.flush_low = 90
    state.flush_low_ts_ms = end - 60_000
    state.oi_at_low = 100
    state.oi_at_low_ts_ms = end - 60_000
    state.cvd_spot_at_low = 0
    state.breakdown_5m_open = 93
    state.episode_v = 1
    state.episode_pv = 91
    checkpoint = engine.checkpoint()
    bar = Candle(end - 60_000, 94, 97, 94, 97, 1, 100, 70)
    inputs = MacroReboundInput(symbol, end, (bar,), flows=(FlowPoint(end, 1, None, None),),
                               oi_samples=((end - 60_000, 100),), spread_bps=1)
    assert engine.step_symbol(inputs) == []
    engine.restore(checkpoint)
    event, = engine.step_symbol(replace(inputs, oi_samples=(*inputs.oi_samples, (end, 101))))
    assert event.oi_bounce_chg_pct == pytest.approx(1)
    event = replace(event, available_at_ms=end + 1, available_price=97.5)
    payload = {"text": "fixture", "topic": "fixture", "_transport_ttl_ms": 1000}

    async def exercise():
        with repo._connection() as db:
            db.execute("""CREATE TRIGGER fail_outbox BEFORE INSERT ON delivery_outbox
                          BEGIN SELECT RAISE(ABORT, 'fixture rejection'); END""")
        checkpoint_to_save = engine.checkpoint()
        deliveries = {event.signal_id: payload}
        with pytest.raises(sqlite3.IntegrityError, match="fixture rejection"):
            await repo.save_macro_rebound_checkpoint(end, checkpoint_to_save, [event], deliveries=deliveries)
        assert await repo.load_macro_rebound_checkpoint() is None
        assert await repo.pending_macro_rebound_signals(since_ms=0) == []
        with repo._connection() as db:
            db.execute("DROP TRIGGER fail_outbox")
        await repo.save_macro_rebound_checkpoint(end, engine.checkpoint(), [event],
                                                 deliveries={event.signal_id: payload})
        row, = await repo.pending_macro_rebound_signals(since_ms=0)
        assert (row["ts_ms"], row["available_price"]) == (end + 1, 97.5)
        outbox = await repo.claim_delivery()
        assert json.loads(outbox["payload_json"]) == payload

    asyncio.run(exercise())


def test_cusum_seed_matches_normal_consistency_constant_for_median():
    from engine.detectors.minute_impulse import cusum_seed_sigma

    returns = [-.001, .002, -.003, .004, -.005, .006, -.007, .008,
               -.009, .010, -.011, .012, -.013, .014, -.015, .05]
    assert cusum_seed_sigma(returns) == pytest.approx(.008 * 1.4826)


@pytest.mark.parametrize(("side", "sign"), [("LONG", 1), ("SHORT", -1)])
def test_historical_path_gate_requests_trade_order_for_one_r_and_be(side, sign):
    from core.types import SignalPlan
    from data.live_touch_tracker import needs_intraminute_order, validated_path
    from execution.signal_book import SignalBook

    def price(long_price):
        return 100 + sign * (long_price - 100)

    def candle(stamp, opening, best, worst, close):
        high, low = sorted((price(best), price(worst)), reverse=True)
        return Candle(stamp, price(opening), high, low, price(close), 1)

    minute = candle(60_000, 101, 102.5, 99.5, 101)
    final = candle(120_000, 101, 109, 101, 108)
    row = {"direction": side, "state": "IN_TRADE", "entry_price": 100., "entry_fill_px": 100.,
           "sl_price": price(98), "tp1_price": price(105), "tp2_price": price(108), "cost_pct": .001}
    plan = SignalPlan("p", "BTCUSDT", "SFP_REVERSAL", side, "IN_TRADE", 0, None,
                      100., price(98), price(105), price(108), .001, 4., "z", None,
                      setup_kind="PP_TRUE", structure_tf="1h", trigger_tf="15m")

    async def ordered(replay):
        book = SignalBook()
        book.open_trade(plan, entry_ms=0, deadline_ms=600_000, timeframe_ms=60_000)
        path = validated_path(minute, [(minute.ts_ms + i, i, price(px)) for i, px in enumerate(replay)])
        assert len(path) == 4
        assert await book.on_closed_candle("p", minute, as_of_ms=120_000, trade_path=path) is None
        result = await book.on_closed_candle("p", final, as_of_ms=180_000)
        return result["track_c"].exit_reason

    assert asyncio.run(ordered((101, 102.5, 99.5, 101))) == "BE"
    assert asyncio.run(ordered((101, 99.5, 102.5, 101))) == "TP2"
    assert needs_intraminute_order(row, minute)
    assert not needs_intraminute_order(row, candle(60_000, 101, 101.9, 99.5, 101))
    assert not needs_intraminute_order(row, candle(60_000, 101, 102.5, 100.2, 101))


@pytest.mark.parametrize("missing", [None, "start", "end", "between"])
def test_live_trade_path_requires_both_binance_minute_boundaries(missing):
    from data.live_touch_tracker import ActiveTradeTouchTracker

    start = 60_000
    candle = Candle(start, 100, 110, 95, 105, 25)
    # The omitted prefix still matches the OHLC and has sequential IDs.
    # Its first crossing changes from TP1 (108) to the limit entry (99).
    trades = [(start - 500, 99, 100), (start + 100, 100, 100), (start + 200, 101, 109),
              (start + 300, 102, 100), (start + 400, 103, 98), (start + 500, 104, 110),
              (start + 600, 105, 95), (start + 700, 106, 105), (start + 60_100, 107, 105)]
    if missing == "start":
        trades = trades[3:]
    elif missing == "end":
        trades = trades[:-1]
    elif missing == "between":
        trades = [trades[0], *trades[3:]]
    tracker = ActiveTradeTouchTracker()
    tracker.activate("TESTUSDT")
    for trade in trades:
        tracker.observe("TESTUSDT", *trade)
    path = tracker.path("TESTUSDT", candle)
    if missing is not None:
        assert path == ()
    else:
        assert [price for _, price in path] == [100, 109, 100, 98, 110, 95, 105]
        first = next(price for _, price in path if price >= 108 or price <= 99)
        assert first == 109
