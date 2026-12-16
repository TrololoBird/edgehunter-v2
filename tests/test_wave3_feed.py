from core.types import Candle
from snapshot.store import SnapshotStore


def test_closed_minute_rollup_rejects_duplicates_and_uses_same_ohlcv_as_ui():
    from snapshot.store import aggregate_closed_minutes
    from delivery.runtime_view import _rollup_from_1m

    bars = tuple(Candle(i * 60_000, 10 + i, 11 + i, 9 + i, 10.5 + i, 2., 22., 11.) for i in range(5))

    class History:
        def __init__(self, rows):
            self.rows = rows

        def window(self, *_args, **_kwargs):
            return self.rows

    duplicated = (*bars[:4], bars[3])
    assert aggregate_closed_minutes(duplicated, start_ms=0, end_ms=300_000) is None
    assert _rollup_from_1m(History(duplicated), "TESTUSDT", "5m", 0, 300_000) == []
    assert aggregate_closed_minutes(bars[:-1], start_ms=0, end_ms=300_000) is None
    store = SnapshotStore()
    store.merge_candles("TESTUSDT", "1m", bars)
    assert store.rollup_from_1m("TESTUSDT", bars[-1]) == ["5m"]
    core = store.latest_candle("TESTUSDT", "5m", as_of_ms=300_000)
    chart = _rollup_from_1m(History(bars), "TESTUSDT", "5m", 0, 300_000)[0]
    assert core == Candle(**chart) == Candle(0, 10, 15, 9, 14.5, 10, 110, 55)


def test_late_oi_cannot_replace_advanced_5m_state():
    from dataclasses import asdict
    from engine.detectors.pump_dump import SymbolPumpDumpState, phase_oi_retry_can_replay

    initial = SymbolPumpDumpState("TESTUSDT", last_5m_bar_ts_ms=300_000)
    newer = SymbolPumpDumpState("TESTUSDT", last_5m_bar_ts_ms=600_000, cooldowns={"BSE_SHORT": 620_000})
    assert phase_oi_retry_can_replay(initial, asdict(initial))
    assert not phase_oi_retry_can_replay(newer, asdict(initial))
    assert newer.cooldowns["BSE_SHORT"] == 620_000


def test_historic_alt_oi_preserves_qty_when_causal_price_missing():
    from data.market_feed import historical_alt_oi_point

    data = {"timestamp": 1_800_000, "openInterestAmount": 500.}
    point = historical_alt_oi_point(data, {1_801_000: 30., 899_000: 2.}, qty_scale=1.)
    assert point is not None
    assert point.oi_qty == 500
    assert point.oi_usd is None
    point = historical_alt_oi_point(data, {1_500_000: 2., 1_801_000: 30.}, qty_scale=1.)
    assert point is not None
    assert point.oi_usd == 1000


def test_cancelled_gap_repair_keeps_inflight_range_and_concurrent_extension():
    import asyncio
    import pytest
    from data.market_feed import MarketFeed

    class PausingFeed(MarketFeed):
        async def _repair_minute_gap(self, _symbol, _start, _end):
            started.set()
            await asyncio.Event().wait()

    async def check():
        nonlocal started
        started = asyncio.Event()
        feed = PausingFeed()
        feed._queue_minute_gap("TESTUSDT", 60_000, 180_000)
        task = asyncio.create_task(feed._gap_recovery_loop())
        await asyncio.wait_for(started.wait(), timeout=1)
        feed._queue_minute_gap("TESTUSDT", 120_000, 240_000)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert feed._minute_gaps == {"TESTUSDT": (60_000, 240_000)}
        assert feed._gap_pending.is_set()

    started = None
    asyncio.run(check())


def test_global_ticker_discards_delayed_exchange_event():
    from data.market_feed import MarketFeed

    feed = MarketFeed()
    feed.symbols = ("TESTUSDT",)
    feed._on_global_tickers([{"s": "TESTUSDT", "E": 30_000, "c": "100"}], received_ms=31_000)
    feed._on_global_tickers([{"s": "TESTUSDT", "E": 29_999, "c": "90"}], received_ms=32_000)
    assert feed.store.latest_market("TESTUSDT")[:2] == (30_000, 100.)
    assert feed._global_ingest["ticker"] == (30_000, 31_000)


def test_bad_minute_does_not_discard_following_symbol():
    from data.market_feed import MarketFeed
    from engine.detectors.minute_impulse import MinuteAlertConfig

    candle = Candle(60_000, 100, 101, 99, 100, 1)
    good = ("GOODUSDT", 60_000, 120_000, 120_000, 120_000, True, False, candle,
            (), (candle,), (), None, None, 0)
    results, errors = MarketFeed._evaluate_closed_minute_batch(
        [("BADUSDT", *good[1:9], None, *good[10:]), good], (), MinuteAlertConfig(),
    )
    assert errors == 1
    assert [result[0] for result in results] == ["GOODUSDT"]


def test_macro_checkpoint_restores_armed_state_and_processes_contiguous_missed_minutes(tmp_path):
    import asyncio
    from engine.detectors.macro_rebound import MacroReboundEngine, MacroReboundInput, rebound_catchup_minutes
    from storage.sqlite_repo import SQLiteRepo

    async def check():
        symbol = "BTCUSDT"
        bars = tuple(Candle(i * 60_000, 100, 100.1, 99.9, 100, 1., 100.) for i in range(1, 31))
        flush = Candle(31 * 60_000, 100, 100.1, 97.9, 98., 1., 98.)
        engine = MacroReboundEngine()
        engine.step_symbol(MacroReboundInput(symbol, flush.ts_ms + 60_000, (*bars, flush)))
        before = engine.get_state(symbol)
        assert before.phase == "FLUSH_ARMED"

        repo = SQLiteRepo(tmp_path / "macro.db")
        await repo.initialize()
        try:
            await repo.save_macro_rebound_checkpoint(flush.ts_ms + 60_000, engine.checkpoint())
            checkpoint = await repo.load_macro_rebound_checkpoint()
            assert checkpoint is not None
            restored = MacroReboundEngine()
            restored.restore(checkpoint)
            assert restored.get_state(symbol) == before
            missed = tuple(Candle(i * 60_000, 98., 98.2, 98., 98.1, 1., 98.1) for i in range(32, 35))
            assert rebound_catchup_minutes(missed[1:], start_ms=32 * 60_000) == ()
            for i, bar in enumerate(rebound_catchup_minutes(missed, start_ms=32 * 60_000)):
                restored.step_symbol(MacroReboundInput(symbol, bar.ts_ms + 60_000, (*bars, flush, *missed[:i + 1])))
            after = restored.get_state(symbol)
            assert after.last_bar_ts_ms == 34 * 60_000
            assert after.episode_v == before.episode_v + 3
        finally:
            await repo.close()

    asyncio.run(check())


def test_expired_degraded_pending_no_longer_blocks_symbol(tmp_path):
    import asyncio
    from core.types import SignalPlan, Zone
    from execution.signal_book import expire_pending_data_gap, signal_pending_deadline
    from storage.sqlite_repo import SQLiteRepo

    async def check():
        repo = SQLiteRepo(tmp_path / "pending.db")
        await repo.initialize()
        try:
            zone = Zone("z", "TESTUSDT", 99, 100, "support", 1, (), (), 0, None, None, True)
            plan = SignalPlan("expired", zone.symbol, "SFP_REVERSAL", "LONG", "PENDING", 60_000, None,
                              100, 99, 101, 102, .001, 2., zone.zone_id, None, setup_kind="PP_TRUE",
                              structure_tf="15m", trigger_tf="15m")
            assert await repo.admit_signal(zone, plan, 60_000, lambda: {"data_complete": True}) is None
            row = await repo.get_signal(plan.signal_id)
            assert row is not None
            deadline = signal_pending_deadline(row)
            await expire_pending_data_gap(repo, plan.signal_id, deadline - 1)
            assert len(await repo.active_signals(zone.symbol)) == 1
            await expire_pending_data_gap(repo, plan.signal_id, deadline)
            assert await repo.active_signals(zone.symbol) == []
            row = await repo.get_signal(plan.signal_id)
            assert row is not None
            assert (row["state"], row["terminal_reason"], row["closed_at_ms"]) == (
                "EXPIRED", "UNVERIFIABLE_DATA_GAP", deadline,
            )
        finally:
            await repo.close()

    asyncio.run(check())


def test_compactor_reports_corrupt_partition_without_removing_source(tmp_path):
    from storage.parquet_compact import compact

    folder = tmp_path / "candles" / "1m" / "1970-01-01"
    folder.mkdir(parents=True)
    source = folder / "stage-broken.parquet"
    source.write_bytes(b"invalid parquet")
    result = compact(tmp_path, before_ms=86_400_000)
    assert result.partitions == 0
    assert len(result.errors) == 1
    assert result.errors[0].partition == str(folder)
    assert source.read_bytes() == b"invalid parquet"
