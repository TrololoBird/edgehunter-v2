"""Stage 3 contract tests on deterministic bars and a temporary real SQLite database."""

import asyncio
from dataclasses import replace

from core.friction import FrictionCost
from core.types import Candle, MarketSnapshot, SignalPlan, Zone
from execution.signal_book import DryRunDemoExecutor, SignalBook, evaluate_ab
from storage.sqlite_repo import SQLiteRepo
from strategies.fsm import (
    FunnelState,
    REJECT_REASONS_RU,
    pending_deadline_ms,
    transition_signal,
    validate_transition,
)
from strategies.post_impulse import analyze_post_impulse, wilson_interval
from strategies.rules import (
    StrategyContext,
    StrategyDecision,
    evaluate_absorption_bounce,
    evaluate_pattern_expansion,
    assess_crowding,
    evaluate_sfp_reversal,
    evaluate_trend_breakout,
    resolve_conflicts,
)


SYMBOL = "BTC/USDT:USDT"
COST = FrictionCost(0.001, 0.0001, 0.0001, 0.0, 0.0012, False)
TARGETS = (
    Zone("t1", SYMBOL, 104.5, 104.6, "resistance", 7.0, ("pdh",), (), 0, 1, 1, True),
    Zone("t2", SYMBOL, 107.9, 108.1, "resistance", 7.0, ("pwh",), (), 0, 1, 1, True),
)


def _zone(low: float = 99.0, high: float = 100.0, score: float = 7.0) -> Zone:
    return Zone("z1", SYMBOL, low, high, "support", score, ("swing_4h",), (), 0, 0, 1, True)


def _snapshot(*, as_of: int = 900_000, atr: float = 1.0, tick: float = 0.01) -> MarketSnapshot:
    return MarketSnapshot(SYMBOL, as_of, price=101.0, tick_size=tick, atr_15m=atr, atr_1h=atr)


def _ctx(
    strategy: str,
    *,
    candle: Candle | None = None,
    zone: Zone | None = None,
    **changes,
) -> StrategyContext:
    candle = candle or Candle(0, 101.0, 102.0, 100.5, 101.5, 10.0)
    ctx = StrategyContext(
        snapshot=_snapshot(as_of=candle.ts_ms + 900_000),
        zone=zone or _zone(),
        candles={"15m": (candle,), "1h": (candle,)},
        target_zones=(replace(TARGETS[0], low=104.1), TARGETS[1]) if strategy == "ABSORPTION_BOUNCE" else TARGETS,
        friction=COST,
        rvol=2.2,
        liq_cascade=True,
        oi_change_pct=0.01,
        price_up_oi_down=False,
        fresh_counter_sfp_4h=False,
        macro_event_distance_min=30.0,
        spot_cvd_direction=1,
        futures_cvd_direction=1,
        delta_flip_direction=1,
        l2_absorption_ratio=1.8,
        sweep_extreme=candle.low,
        pattern_type="flag",
        pattern_confirmed_at=100,
        pattern_compression=0.7,
        pattern_boundary=100.5,
        trend_swing_price=99.65,
    )
    return replace(ctx, **changes)


def test_funnel_transitions_reasons_and_pending_deadlines() -> None:
    validate_transition(FunnelState.WATCHING, FunnelState.FORMING)
    validate_transition("PENDING", "MISSED")
    validate_transition("IN_TRADE", "OUTCOME")
    for old, new in (("OUTCOME", "PENDING"), ("WATCHING", "IN_TRADE"), ("MISSED", "EXPIRED")):
        try:
            validate_transition(old, new)
        except ValueError:
            pass
        else:
            raise AssertionError(f"Запрещённый переход {old}->{new} принят")
    assert REJECT_REASONS_RU["DATA_DEGRADED"].startswith("Нет свежего фида")
    assert pending_deadline_ms(0, timeframe_ms=900_000, retest_or_scalp=True) == 3_600_000
    assert pending_deadline_ms(0, timeframe_ms=900_000, daily_swing=True) == 86_400_000


def test_fsm_transition_writes_through_to_sqlite(tmp_path) -> None:
    async def scenario() -> None:
        repo = SQLiteRepo(tmp_path / "fsm.db")
        await repo.initialize()
        await repo.create_signal(
            SignalPlan("fsm-1", SYMBOL, "SFP_REVERSAL", "LONG", "WATCHING", 1,
                       None, None, None, None, None, None, None, None, None)
        )
        await transition_signal(repo, "fsm-1", "WATCHING", "FORMING", as_of_ms=2)
        assert (await repo.get_signal("fsm-1"))["state"] == "FORMING"
        try:
            await transition_signal(repo, "fsm-1", "FORMING", "IN_TRADE", as_of_ms=3)
        except ValueError:
            pass
        else:
            raise AssertionError("Запрещённый переход записан в SQLite")

    asyncio.run(scenario())


def test_four_strategy_rules_accept_only_closed_causal_context() -> None:
    sfp_bar = Candle(0, 100.2, 100.7, 99.5, 100.3, 12.0)
    sfp = evaluate_sfp_reversal(_ctx("SFP_REVERSAL", candle=sfp_bar, zone=_zone(100.0, 101.0)))
    assert sfp.plan is not None and sfp.plan.strategy_id == "SFP_REVERSAL"

    breakout_bar = Candle(0, 100.3, 101.8, 100.2, 101.5, 14.0)
    breakout = evaluate_trend_breakout(_ctx("TREND_BREAKOUT", candle=breakout_bar))
    assert breakout.plan is not None and breakout.plan.direction == "LONG"

    absorption_bar = Candle(0, 99.8, 100.1, 98.8, 99.8, 12.0)
    absorption = evaluate_absorption_bounce(_ctx("ABSORPTION_BOUNCE", candle=absorption_bar))
    assert absorption.plan is not None and absorption.plan.direction == "LONG"

    pattern_bar = Candle(0, 101.0, 102.0, 100.8, 101.5, 12.0)
    pattern = evaluate_pattern_expansion(_ctx("PATTERN_EXPANSION", candle=pattern_bar, zone=_zone(99.5, 100.5), pattern_boundary=100.5))
    assert pattern.plan is not None and pattern.plan.direction == "LONG"

    future_zone = replace(_zone(), confirmed_at=900_001)
    causal = evaluate_trend_breakout(_ctx("TREND_BREAKOUT", candle=breakout_bar, zone=future_zone))
    assert causal.reject_reason == "DATA_DEGRADED"


def test_strategy_rejection_reasons_are_explicit_in_russian() -> None:
    breakout_bar = Candle(0, 100.3, 101.8, 100.2, 101.5, 14.0)
    unwind = evaluate_trend_breakout(_ctx("TREND_BREAKOUT", candle=breakout_bar, price_up_oi_down=True))
    assert unwind.reject_reason == "OI_UNWIND_ONLY"

    degraded_spot = evaluate_trend_breakout(
        _ctx("TREND_BREAKOUT", candle=breakout_bar, spot_cvd_direction=None)
    )
    assert degraded_spot.reject_reason == "DATA_DEGRADED"
    assert "spot_cvd_direction" in degraded_spot.missing_fields

    no_spot = evaluate_trend_breakout(
        _ctx("TREND_BREAKOUT", candle=breakout_bar, spot_cvd_direction=-1)
    )
    assert no_spot.reject_reason == "NO_SPOT_CONFIRM"
    assert no_spot.reject_reason_ru == REJECT_REASONS_RU["NO_SPOT_CONFIRM"]

    no_futures = evaluate_trend_breakout(
        _ctx("TREND_BREAKOUT", candle=breakout_bar, futures_cvd_direction=-1)
    )
    assert no_futures.reject_reason == "NO_FUTURES_CONFIRM"
    assert no_futures.reject_reason_ru == REJECT_REASONS_RU["NO_FUTURES_CONFIRM"]

    too_wide = evaluate_trend_breakout(
        _ctx("TREND_BREAKOUT", candle=breakout_bar, trend_swing_price=80.0)
    )
    assert too_wide.reject_reason == "STOP_TOO_WIDE"

    close_targets = (
        Zone("near1", SYMBOL, 104.2, 104.4, "resistance", 5, ("poc",), (), 0, 1, 1, True),
        Zone("near2", SYMBOL, 109.9, 110.1, "resistance", 5, ("pdh",), (), 0, 1, 1, True),
    )
    narrow = evaluate_trend_breakout(
        _ctx("TREND_BREAKOUT", candle=breakout_bar, target_zones=close_targets)
    )
    assert narrow.reject_reason == "NARROW_CORRIDOR"

    missing = evaluate_trend_breakout(
        _ctx("TREND_BREAKOUT", candle=breakout_bar, friction=None)
    )
    assert missing.reject_reason == "DATA_DEGRADED"

    missing_counter = evaluate_trend_breakout(
        _ctx("TREND_BREAKOUT", candle=breakout_bar, fresh_counter_sfp_4h=None)
    )
    assert missing_counter.reject_reason == "DATA_DEGRADED"
    assert missing_counter.missing_fields == ("fresh_counter_sfp_4h",)


def test_conflict_priority_and_dry_run_never_submits_network_order() -> None:
    bar = Candle(0, 100.2, 100.7, 99.5, 100.3, 12.0)
    sfp = evaluate_sfp_reversal(_ctx("SFP_REVERSAL", candle=bar, zone=_zone(100, 101)))
    plan = sfp.plan
    assert plan is not None
    competing = tuple(
        StrategyDecision(name, SYMBOL, "LONG", True, replace(plan, strategy_id=name))
        for name in ("PATTERN_EXPANSION", "TREND_BREAKOUT", "ABSORPTION_BOUNCE")
    )
    winners = resolve_conflicts((competing[0], competing[1], competing[2], sfp))
    assert len(winners) == 1 and winners[0].strategy_id == "SFP_REVERSAL"

    receipt = asyncio.run(DryRunDemoExecutor().execute(plan))
    assert receipt.dry_run and receipt.accepted and receipt.client_order_id.startswith("dry-run-")


def test_signalbook_paired_tracks_persists_whipsaw_to_sqlite_view(tmp_path) -> None:
    async def scenario() -> None:
        repo = SQLiteRepo(tmp_path / "stage3.db")
        await repo.initialize()
        plan = SignalPlan(
            "paired-1", SYMBOL, "SFP_REVERSAL", "LONG", "IN_TRADE", 1, 2,
            100.0, 95.0, 105.0, 110.0, 0.001, 0.0, "z1", None,
        )
        await repo.upsert_zone(_zone(95.0, 96.0))
        await repo.create_signal(plan, entered_at_ms=1)
        book = SignalBook(repo)
        book.open_trade(plan, entry_ms=1, deadline_ms=9_000_000, timeframe_ms=300_000)
        first = await book.on_closed_candle(
            "paired-1", Candle(300_000, 100.0, 106.0, 104.0, 105.0, 1.0),
            as_of_ms=600_000,
        )
        assert first is None
        second = await book.on_closed_candle(
            "paired-1", Candle(600_000, 105.0, 106.0, 100.0, 101.0, 1.0),
            as_of_ms=900_000,
        )
        assert second is None
        result = await book.on_closed_candle(
            "paired-1", Candle(900_000, 101.0, 111.0, 101.0, 110.0, 1.0),
            as_of_ms=1_200_000,
        )
        assert result is not None and result["be_whipsaw_flag"] is True
        assert result["track_a"].exit_reason == "BE"
        assert result["track_b"].exit_reason == "TP2"
        row = await repo.get_ab_outcome("paired-1")
        assert row is not None and row["be_whipsaw_flag"] == 1
        assert row["delta_r"] > 0

    asyncio.run(scenario())


def test_crowding_is_optional_context_and_never_a_trend_gate() -> None:
    snapshot = replace(_snapshot(), ls_global=2.0, funding_rate=0.02)
    assessment = assess_crowding(
        snapshot,
        ls_history=tuple(1.0 + i / 100 for i in range(30)),
        funding_history=tuple(0.001 + i / 10_000 for i in range(30)),
        top_ratio_diverges=True,
        price_stalled_at_zone=True,
    )
    assert assessment.available and assessment.overheated is True
    assert assessment.tag == "Перегрев плеча / риск сквиза"
    assert assessment.countertrend_bonus == 0.5
    unavailable = assess_crowding(
        snapshot, ls_history=None, funding_history=None,
        top_ratio_diverges=None, price_stalled_at_zone=None,
    )
    assert unavailable.overheated is None and unavailable.countertrend_bonus is None


def test_paired_statistical_verdict_requires_minimum_sample() -> None:
    verdict = evaluate_ab([0.1, -0.1, 0.2] * 10, resamples=250)
    assert verdict.n == 30 and verdict.status == "INSUFFICIENT_EVIDENCE"


def _impulse_candles() -> tuple[Candle, ...]:
    closes = [100.0]
    jumps = {50, 90, 130, 170, 199}
    for index in range(1, 200):
        if index in jumps:
            closes.append(closes[-1] * 1.04)
        else:
            closes.append(closes[-1] * (1.0005 if index % 2 else 0.9995))
    return tuple(
        Candle(index * 3_600_000, close, close * 1.001, close * 0.999, close, 1.0)
        for index, close in enumerate(closes)
    )


def test_post_impulse_has_no_lookahead_and_returns_wilson_low_sample() -> None:
    bars = _impulse_candles()
    rvol = tuple(1.0 for _ in bars)
    trend = tuple("UP" for _ in bars)
    as_of = len(bars) * 3_600_000
    result = analyze_post_impulse(
        bars, as_of_ms=as_of, bar_interval_ms=3_600_000,
        impulse_bars=1, tier=1, rvol=rvol, trend_1d=trend, horizons_hours=(1,),
    )
    assert result is not None
    assert result.direction == "UP" and result.low_sample_warning
    estimate = result.horizons[0].retrace_50
    assert estimate.n == result.horizons[0].n
    assert estimate.ci_low is not None and estimate.ci_high is not None
    assert estimate.ci_low <= estimate.probability <= estimate.ci_high
    before_latest_close = analyze_post_impulse(
        bars, as_of_ms=bars[-1].ts_ms + 3_600_000 - 1,
        bar_interval_ms=3_600_000, impulse_bars=1, tier=1,
        rvol=rvol, trend_1d=trend, horizons_hours=(1,),
    )
    assert before_latest_close is None


def test_wilson_interval_is_none_for_no_observations() -> None:
    interval = wilson_interval(0, 0)
    assert interval.probability is None and interval.ci_low is None and interval.ci_high is None


def test_four_validated_plans_persist_through_live_writer(tmp_path):
    from soak import persist_new_plan

    sfp_bar = Candle(0, 100.2, 100.7, 99.5, 100.3, 12.0)
    breakout = Candle(0, 99.9, 101.8, 99.7, 101.5, 14.0)
    abs_bar = Candle(0, 99.8, 100.1, 98.8, 99.8, 12.0)
    pattern = Candle(0, 101.0, 102.0, 100.8, 101.5, 12.0)
    cases = (
        (evaluate_sfp_reversal, _ctx("SFP_REVERSAL", candle=sfp_bar,
                                     zone=_zone(100, 101), sweep_extreme=None)),
        (evaluate_trend_breakout, _ctx("TREND_BREAKOUT", candle=breakout,
                                        zone=replace(_zone(97.5, 98.5), zone_id="breakout-zone"))),
        (evaluate_absorption_bounce, _ctx("ABSORPTION_BOUNCE", candle=abs_bar,
                                          zone=replace(_zone(98.8, 99.5), zone_id="absorption-zone"),
                                          l2_absorption_ratio=None)),
        (evaluate_pattern_expansion, _ctx("PATTERN_EXPANSION", candle=pattern, pattern_stop=100.5,
                                          zone=replace(_zone(101.05, 101.4), zone_id="pattern-zone"))),
    )

    async def check():
        repo = SQLiteRepo(tmp_path / "live-writer.db")
        await repo.initialize()
        for fn, ctx in cases:
            decision = fn(ctx)
            assert decision.plan is not None, decision
            assert await persist_new_plan(repo, ctx.zone, decision.plan, ctx.snapshot.as_of_ms)
            assert not await persist_new_plan(repo, ctx.zone, decision.plan, ctx.snapshot.as_of_ms)
            row = await repo.get_signal(decision.plan.signal_id)
            assert row["strategy_id"] == decision.strategy_id
            assert row["state"] == "PENDING"
        await repo.close()

    asyncio.run(check())


def test_flow_confirmation_uses_trigger_window_and_counter_sweep_is_directional():
    from strategies.market_context import flow_confirmation
    from snapshot.store import FlowPoint

    start = 4 * 14_400_000
    end = start + 900_000
    bars = (Candle(start - 900_000, 99, 100, 98, 99, 10), Candle(start, 99, 103, 98, 102, 10))
    snap = replace(_snapshot(as_of=end), candles_15m=bars)
    features = flow_confirmation(snap, (
        FlowPoint(start, 10, 10, 1000),
        FlowPoint(start + 450_000, 11, 8, 1002),
        FlowPoint(end, 12, 13, 1010),
        FlowPoint(end + 1000, -80, -99, 2000),
    ))
    assert features.delta_flip_direction == features.spot_cvd_direction == features.futures_cvd_direction == 1
    assert features.oi_change_pct == 0.01
    zone = _zone()
    trigger = Candle(start, 99.9, 101.8, 99.7, 101.5, 14.0)
    support_sweep = Candle(start - 14_400_000, 99.1, 99.9, 98.9, 99.3, 10)
    resistance_sweep = Candle(start - 14_400_000, 99.1, 100.2, 99.0, 99.3, 10)
    ctx = _ctx("TREND_BREAKOUT", candle=trigger, zone=zone, fresh_counter_sfp_4h=None,
               candles={"15m": (trigger,), "4h": (support_sweep,)})
    assert evaluate_trend_breakout(ctx).plan is not None
    ctx = replace(ctx, candles={"15m": (trigger,), "4h": (resistance_sweep,)})
    assert evaluate_trend_breakout(ctx).plan is None


def test_active_signal_replay_persists_outcomes_and_terminal_states(tmp_path):
    from execution.signal_book import MINUTE_MS, PLAN_TIMEFRAME_MS, TRADE_TTL_MS

    async def scenario():
        repo = SQLiteRepo(tmp_path / "active.db")
        await repo.initialize()
        plan = SignalPlan("fill", SYMBOL, "SFP_REVERSAL", "LONG", "PENDING", 0, 0,
                          100.0, 95.0, 105.0, 110.0, 0.001, 0.0, None, None)
        await repo.create_signal(plan, snapshot_ref="as_of_ms:30000")
        await repo.create_signal(replace(plan, signal_id="miss"))
        await repo.create_signal(replace(plan, signal_id="expire"))
        await repo.create_signal(replace(plan, signal_id="timeout"))
        book = SignalBook(repo)
        minute = MINUTE_MS
        pre_activation = Candle(0, 106, 111, 99, 101, 1)
        fill = Candle(minute, 102, 110, 99, 102, 1)
        target = Candle(2 * minute, 103, 111, 102, 110, 1)
        rows = {row["signal_id"]: row for row in await repo.active_signals()}
        await book.replay_active(rows["fill"], (pre_activation, fill), as_of_ms=2 * minute - 1)
        assert (await repo.get_signal("fill"))["state"] == "PENDING"
        await book.replay_active(rows["fill"], (pre_activation, fill), as_of_ms=2 * minute)
        trade = await repo.get_signal("fill")
        assert (trade["state"], trade["entered_at_ms"]) == ("IN_TRADE", 2 * minute)
        assert await repo.get_ab_outcome("fill") is None

        # Restart from SQLite and reconstruct the entry bar and both tracks.
        book = SignalBook(repo)
        await book.replay_active(trade, (target,), as_of_ms=3 * minute)
        assert (await repo.get_signal("fill"))["state"] == "IN_TRADE"
        await book.replay_active(trade, (fill, target), as_of_ms=3 * minute)
        stored = await repo.get_signal("fill")
        pair = await repo.get_ab_outcome("fill")
        assert (stored["state"], stored["closed_at_ms"]) == ("OUTCOME", 3 * minute)
        assert (pair["track_a_exit_reason"], pair["track_b_exit_reason"]) == ("TP2", "TP2")
        assert pair["track_b_r"] > pair["track_a_r"] > 0

        await book.replay_active(rows["miss"], (pre_activation,), as_of_ms=minute)
        assert (await repo.get_signal("miss"))["state"] == "MISSED"
        assert await repo.get_ab_outcome("miss") is None

        expiry = 12 * PLAN_TIMEFRAME_MS
        waiting = tuple(Candle(ts, 102, 103, 101, 102, 1) for ts in range(0, expiry, minute))
        await book.replay_active(rows["expire"], waiting[1:], as_of_ms=expiry)
        assert (await repo.get_signal("expire"))["state"] == "PENDING"
        await book.replay_active(rows["expire"], waiting, as_of_ms=expiry)
        expired = await repo.get_signal("expire")
        assert (expired["state"], expired["closed_at_ms"]) == ("EXPIRED", expiry)
        assert await repo.get_ab_outcome("expire") is None

        deadline = minute + TRADE_TTL_MS
        holding = (Candle(0, 102, 103, 99, 102, 1),) + tuple(
            Candle(ts, 102, 103, 101, 102, 1) for ts in range(minute, deadline, minute)
        )
        await book.replay_active(rows["timeout"], holding, as_of_ms=deadline)
        timed_out = await repo.get_ab_outcome("timeout")
        assert timed_out["track_a_exit_reason"] == timed_out["track_b_exit_reason"] == "TIME_STOP"
        assert not await repo.active_signals()
        await repo.close()

    asyncio.run(scenario())


def test_flow_confirmation_uses_sparse_causal_binance_oi():
    from snapshot.store import FlowPoint
    from strategies.market_context import flow_confirmation

    start, end = 900_000, 1_800_000
    bars = (Candle(0, 99, 101, 98, 100, 10), Candle(start, 100, 104, 99, 103, 10))
    snap = replace(_snapshot(as_of=end + 60_000), candles_15m=bars)
    flows = (FlowPoint(start + 5_000, 10, 10, 5000), FlowPoint(end, 12, 12, 6000))
    baseline = FlowPoint(start - 299_000, None, None, 1000)
    latest = FlowPoint(end - 120_000, None, None, 950)
    future = FlowPoint(end + 1, None, None, 2000)
    result = flow_confirmation(snap, flows, oi_history=(baseline, latest, future))
    assert result.price_up_oi_down is True
    assert result.oi_change_pct == -0.05
    assert flow_confirmation(snap, flows, oi_history=(latest, future)).price_up_oi_down is None


def test_zone_admission_is_atomic_and_only_rearms_on_new_structure(tmp_path):
    async def check():
        path = tmp_path / "zone-admission.db"
        repo = SQLiteRepo(path)
        await repo.initialize()
        mirror = SQLiteRepo(path)
        zone = replace(_zone(), structure_confirmed_at=1)
        base = SignalPlan("first", SYMBOL, "SFP_REVERSAL", "LONG", "PENDING", 5, 5,
                          100, 99, 103, 105, 0.001, 2, zone.zone_id, None)
        competing = replace(base, signal_id="parallel", strategy_id="TREND_BREAKOUT")
        reasons = await asyncio.gather(repo.admit_signal(zone, base, 6), mirror.admit_signal(zone, competing, 6))
        assert reasons.count(None) == reasons.count("ZONE_ALREADY_TRADED") == 1
        first, = await repo.active_signals()
        other = replace(zone, zone_id="unrelated", low=80, high=81)
        short = replace(base, signal_id="opposite", direction="SHORT", zone_id=other.zone_id)
        assert await mirror.admit_signal(other, short, 7) == "ACTIVE_DIRECTION_CONFLICT"
        await repo.update_signal_state(first["signal_id"], "IN_TRADE", entered_at_ms=7)
        assert await mirror.admit_signal(other, short, 8) == "ACTIVE_DIRECTION_CONFLICT"
        await repo.update_signal_state(first["signal_id"], "OUTCOME", closed_at_ms=9)
        await repo.close()

        restarted = SQLiteRepo(path)
        await restarted.initialize()
        shifted = replace(zone, zone_id="rebuilt", high=100.2, confirmed_at=10)
        retry = replace(base, signal_id="next", zone_id=shifted.zone_id, formed_at_ms=11, triggered_at_ms=11)
        assert await restarted.admit_signal(shifted, retry, 12) == "ZONE_ALREADY_TRADED"
        assert await restarted.admit_signal(shifted, replace(retry, strategy_id="PATTERN_EXPANSION"), 12) == "ZONE_ALREADY_TRADED"
        assert await restarted.admit_signal(replace(shifted, structure_confirmed_at=13), retry, 14) == "ZONE_ALREADY_TRADED"
        assert await restarted.admit_signal(replace(shifted, structure_confirmed_at=10), retry, 12) is None
        await restarted.close()

    asyncio.run(check())


def test_sfp_candle_filter_is_directional_and_allows_strong_opposite_body():
    zone = _zone(100, 101)
    for candle in (Candle(0, 100.5, 101.4, 100.3, 100.9, 1), Candle(0, 100.5, 100.6, 99.6, 100.1, 1)):
        rejection = evaluate_sfp_reversal(_ctx("SFP_REVERSAL", candle=candle, zone=zone, sweep_extreme=None))
        assert rejection.reject_reason == "SFP_NO_REJECTION"
    bullish_pin = Candle(0, 100.5, 100.6, 99.5, 100.4, 1)
    assert evaluate_sfp_reversal(_ctx("SFP_REVERSAL", candle=bullish_pin, zone=zone, sweep_extreme=None)).plan


def test_htf_conflict_requires_a_closed_local_structure_break():
    from strategies.market_context import htf_regime

    w = 14_400_000
    trigger = 8 * w
    h4 = tuple(Candle(i*w, 60+i*4, 63+i*4, 59+i*4, 62+i*4, 1) for i in range(9))
    h1 = tuple(Candle(trigger-i*3_600_000, 100-i, 102-i, 99-i, 101-i, 1) for i in range(8, 0, -1))
    w15 = 900_000
    prior = tuple(Candle(trigger-(5-i)*w15, 101.1, 101.3, low, 101.1, 1)
                  for i, low in enumerate((100.9, 100.8, 100.45, 100.75, 100.7)))
    zone = _zone(100.7, 101)
    targets = (replace(TARGETS[0], low=97.2, high=97.3), replace(TARGETS[1], low=94.2, high=94.3))
    for close, expected in ((100.65, "HTF_TREND_CONFLICT"), (100.25, None)):
        bar = Candle(trigger, 101.0, 101.6, 100.15, close, 1)
        base = _ctx("SFP_REVERSAL", candle=bar, zone=zone, target_zones=targets, sweep_extreme=None)
        snap = replace(base.snapshot, candles_4h=h4, candles_1h=h1, candles_15m=(*prior, bar))
        regime = htf_regime(snap)
        assert regime.trend_1h == regime.trend_4h == 1
        assert regime.local_break == (-1 if expected is None else 0)
        decision = evaluate_sfp_reversal(replace(base, snapshot=snap, regime=regime))
        assert decision.reject_reason == expected
        assert (decision.plan is not None) == (expected is None)


def test_target_horizon_rejects_far_structural_levels_and_deduplicates_ticks():
    candle = Candle(0, 100.2, 100.7, 99.5, 100.3, 12)
    base = _ctx("SFP_REVERSAL", candle=candle, zone=_zone(100, 101), sweep_extreme=None)
    duplicate = replace(TARGETS[0], zone_id="same-tick", low=104.501)
    valid = evaluate_sfp_reversal(replace(base, target_zones=(*TARGETS, duplicate)))
    assert valid.plan and valid.plan.tp1 < valid.plan.tp2
    far = replace(TARGETS[0], low=107, high=107.1)
    assert evaluate_sfp_reversal(replace(base, target_zones=(far, TARGETS[1]))).reject_reason == "TP1_TOO_FAR"
    outer = replace(TARGETS[1], low=112, high=112.1)
    assert evaluate_sfp_reversal(replace(base, target_zones=(TARGETS[0], outer))).reject_reason == "TP2_TOO_FAR"


def test_flow_anchor_diagnostics_separate_stale_missing_and_perp_only():
    from snapshot.store import FlowPoint
    from strategies.market_context import flow_confirmation

    start, end = 900_000, 1_800_000
    snap = replace(_snapshot(as_of=end + 2), has_spot_market=True, candles_15m=(
        Candle(0, 99, 101, 98, 100, 10), Candle(start, 100, 104, 99, 103, 10),
    ))
    rows = (FlowPoint(start - 5001, 10, None, None), FlowPoint(end - 5000, 20, 20, None),
            FlowPoint(end + 1, 30, 30, None))
    flow = flow_confirmation(snap, rows)
    assert flow.spot_cvd_direction is None and flow.futures_cvd_direction is None
    assert "spot_cvd.start.stale" in flow.anchor_issues
    assert "spot_cvd.end.stale" not in flow.anchor_issues
    assert "futures_cvd.start.no_sample" in flow.anchor_issues
    assert "futures_cvd.end.no_sample" not in flow.anchor_issues
    perp = flow_confirmation(replace(snap, has_spot_market=False), rows)
    assert [x for x in perp.anchor_issues if x.startswith("spot_cvd.")] == ["spot_cvd.no_spot_market"]
