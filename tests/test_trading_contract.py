"""Pure math & FSM unit tests for the unified Course <-> SignalBook <-> BingXVSTExecutor contract."""

from __future__ import annotations

from dataclasses import replace

from core.trading_rules import (
    INVALIDATION_CONSECUTIVE_CLOSES,
    LIMIT_MAX_TTL_MS,
    NEXT_OPEN_TTL_MS,
    is_close_beyond_outer,
    order_expiry_ms,
    order_ttl_ms,
    resolve_target_price,
    two_consecutive_closes_beyond,
)
from core.types import Candle, MarketSnapshot, SignalPlan, StructureLevel, Zone, course_exit_policy
from engine.detectors.zone_watch import ZoneWatch, observe_breakout
from execution.bingx_vst_executor import (
    BingXVSTClient,
    BingXVSTExecutor,
    OrderIntent,
    OrderState,
    close_side_for_direction,
    infer_close_reason,
    persist_queued_intent,
    resolve_position_direction,
    validate_live_quote_for_intent,
    validate_order_transition,
)
from execution.signal_book import signal_pending_deadline
from snapshot.store import TIMEFRAME_MS
from strategies.course import (
    STRATEGIES,
    check_live_entry_gate,
    course_decisions,
)
from strategies.course_context import _indicator_pivots, indicator_context


def _make_bars(
    closes: list[float],
    *,
    tf: str = "1h",
    start_ms: int = 1_700_000_000_000,
    spread: float = 0.5,
) -> tuple[Candle, ...]:
    width = TIMEFRAME_MS[tf]
    out: list[Candle] = []
    for i, c in enumerate(closes):
        o = closes[i - 1] if i > 0 else c
        hi = max(o, c) + spread
        lo = min(o, c) - spread
        out.append(Candle(
            ts_ms=start_ms + i * width,
            open=o,
            high=hi,
            low=lo,
            close=c,
            volume=1_000.0,
            quote_volume=1_000.0 * c,
            taker_buy_quote=550.0 * c,
        ))
    return tuple(out)


def test_both_mode_close_side_for_long_and_short() -> None:
    long_dir = resolve_position_direction({"positionSide": "BOTH", "positionAmt": "2.5"})
    short_dir = resolve_position_direction({"positionSide": "BOTH", "positionAmt": "-2.5"})
    assert long_dir == "LONG"
    assert close_side_for_direction(long_dir) == "SELL"
    assert short_dir == "SHORT"
    assert close_side_for_direction(short_dir) == "BUY"

    # Managed direction takes precedence even when exchange returns BOTH
    managed_short = resolve_position_direction(
        {"positionSide": "BOTH", "positionAmt": "0.0"},
        managed={"direction": "SHORT"},
    )
    assert managed_short == "SHORT"
    assert close_side_for_direction(managed_short) == "BUY"


def test_order_fsm_queued_working_filled_closed_missed_ws() -> None:
    # Full lifecycle when WS events are missed and reconcile advances state
    validate_order_transition(OrderState.QUEUED, OrderState.SUBMITTED)
    validate_order_transition(OrderState.SUBMITTED, OrderState.WORKING)
    validate_order_transition(OrderState.WORKING, OrderState.FILLED)
    validate_order_transition(OrderState.FILLED, OrderState.CLOSED)
    # Direct QUEUED -> WORKING -> FILLED -> CLOSED is also valid
    validate_order_transition(OrderState.QUEUED, OrderState.WORKING)
    # Close reason honors target_price
    assert infer_close_reason(direction="LONG", sl_price=95.0, tp1_price=112.0, close_price=112.0) == "VST_EXIT_TP"
    assert infer_close_reason(direction="LONG", sl_price=95.0, tp1_price=112.0, close_price=95.0) == "VST_EXIT_SL"


def test_evaluate_determinism_across_different_live_prices() -> None:
    tf = "1h"
    width = TIMEFRAME_MS[tf]
    start_ms = 1_700_000_000_000
    closes = [100.0 + (i % 5) * 0.2 for i in range(40)]
    closes[-1] = 102.0
    bars_1h = _make_bars(closes, tf="1h", start_ms=start_ms, spread=0.8)
    as_of_ms = bars_1h[-1].ts_ms + width
    bars_15m = _make_bars([102.0] * 40, tf="15m", start_ms=as_of_ms - 40 * TIMEFRAME_MS["15m"], spread=0.3)

    meta = StructureLevel(
        kind="POC",
        timeframe="1h",
        direction="LONG",
        poc=100.0,
        value_low=99.6,
        value_high=100.4,
        base_low=99.2,
        base_high=100.8,
        started_at_ms=bars_1h[10].ts_ms,
        breakout_at_ms=bars_1h[20].ts_ms + width,
        contacts=2,
        volume_share=0.5,
        profile_method="fixed_ohlcv_profile",
        freshness="FRESH",
        freshness_at_ms=None,
        wick_low=99.1,
        wick_high=100.9,
    )
    zone = Zone(
        zone_id="z:poc:1h:long",
        symbol="TESTUSDT",
        low=99.6,
        high=100.4,
        side="support",
        score=7.0,
        sources=("course_poc_1h",),
        tags=(),
        touches=0,
        extreme_ts=meta.started_at_ms,
        confirmed_at=meta.breakout_at_ms,
        is_active=True,
        structure_confirmed_at=meta.breakout_at_ms,
        structure=meta,
    )
    # Opposing resistance zone to provide clean target
    opp_meta = StructureLevel(
        kind="POC",
        timeframe="1h",
        direction="SHORT",
        poc=110.0,
        value_low=109.5,
        value_high=110.5,
        base_low=109.0,
        base_high=111.0,
        started_at_ms=bars_1h[5].ts_ms,
        breakout_at_ms=bars_1h[15].ts_ms + width,
        contacts=2,
        volume_share=0.5,
        profile_method="fixed_ohlcv_profile",
        freshness="FRESH",
    )
    opp_zone = Zone(
        zone_id="z:poc:1h:short",
        symbol="TESTUSDT",
        low=109.5,
        high=110.5,
        side="resistance",
        score=7.0,
        sources=("course_poc_1h",),
        tags=(),
        touches=0,
        extreme_ts=opp_meta.started_at_ms,
        confirmed_at=opp_meta.breakout_at_ms,
        is_active=True,
        structure_confirmed_at=opp_meta.breakout_at_ms,
        structure=opp_meta,
    )

    base_snap = MarketSnapshot(
        symbol="TESTUSDT",
        as_of_ms=as_of_ms,
        price=102.0,
        price_ts_ms=as_of_ms,
        tick_size=0.01,
        candles_15m=bars_15m,
        candles_1h=bars_1h,
        bids=((101.99, 1000.0),),
        asks=((102.01, 1000.0),),
    )

    diag_a: dict = {}
    diag_b: dict = {}
    dec_a = course_decisions(
        base_snap, [zone, opp_zone], {"1h": 1, "4h": 1, "1d": 1},
        diagnostics=diag_a, phase_context={},
    )
    dec_b = course_decisions(
        replace(base_snap, price=104.5), [zone, opp_zone], {"1h": 1, "4h": 1, "1d": 1},
        diagnostics=diag_b, phase_context={},
    )

    ga = diag_a[zone.zone_id]["geometry"]
    gb = diag_b[zone.zone_id]["geometry"]
    assert ga["entry"] == gb["entry"]
    assert ga["sl"] == gb["sl"]
    assert ga["target_price"] == gb["target_price"]
    assert ga["exit_policy"] == gb["exit_policy"]
    assert ga["counter_trend"] == gb["counter_trend"]
    assert diag_a[zone.zone_id]["course_score"] == diag_b[zone.zone_id]["course_score"]
    assert dec_a[0].geometry_result == dec_b[0].geometry_result


def test_weakened_without_confirmed_watch_returns_course_watch_confirmation() -> None:
    tf = "1h"
    width = TIMEFRAME_MS[tf]
    start_ms = 1_700_000_000_000
    closes = [100.0 + (i % 4) * 0.2 for i in range(40)]
    closes[-1] = 102.0
    bars_1h = _make_bars(closes, tf="1h", start_ms=start_ms, spread=0.8)
    as_of_ms = bars_1h[-1].ts_ms + width
    bars_15m = _make_bars([102.0] * 40, tf="15m", start_ms=as_of_ms - 40 * TIMEFRAME_MS["15m"], spread=0.3)

    meta = StructureLevel(
        kind="POC",
        timeframe="1h",
        direction="LONG",
        poc=100.0,
        value_low=99.6,
        value_high=100.4,
        base_low=99.2,
        base_high=100.8,
        started_at_ms=bars_1h[10].ts_ms,
        breakout_at_ms=bars_1h[20].ts_ms + width,
        contacts=2,
        volume_share=0.5,
        profile_method="fixed_ohlcv_profile",
        freshness="WEAKENED",
        freshness_at_ms=bars_1h[30].ts_ms + width,
        retest_at_ms=None,
    )
    zone = Zone(
        zone_id="z:weakened:1h",
        symbol="TESTUSDT",
        low=99.6,
        high=100.4,
        side="support",
        score=7.0,
        sources=("course_poc_1h",),
        tags=(),
        touches=1,
        extreme_ts=meta.started_at_ms,
        confirmed_at=meta.breakout_at_ms,
        is_active=True,
        structure_confirmed_at=meta.breakout_at_ms,
        structure=meta,
    )
    snap = MarketSnapshot(
        symbol="TESTUSDT",
        as_of_ms=as_of_ms,
        price=102.0,
        price_ts_ms=as_of_ms,
        tick_size=0.01,
        candles_15m=bars_15m,
        candles_1h=bars_1h,
        bids=((101.99, 1000.0),),
        asks=((102.01, 1000.0),),
    )
    decisions = course_decisions(snap, [zone], {"1h": 1, "4h": 1, "1d": 1}, phase_context={})
    assert len(decisions) == 1
    assert decisions[0].final_reason == "COURSE_WATCH_CONFIRMATION"
    assert decisions[0].plan is None


def test_rsi_divergence_detected_inside_structure() -> None:
    # Build a 1h series with two swing lows AFTER structure.started_at_ms:
    # lower low in price (88 -> 84) while RSI forms a higher low (bullish divergence).
    tf = "1h"
    width = TIMEFRAME_MS[tf]
    start_ms = 1_700_000_000_000
    closes = [
        110, 108, 106, 104, 102, 100, 98, 96, 94, 92,
        90, 88, 86, 85, 84,  # strong drop -> low RSI
        87, 90, 93, 96, 98,  # bounce
        96, 94, 92, 90, 88, 86, 84, 83,  # lower price low with gentler slope -> higher RSI
        86, 89, 92, 95, 97,  # confirmation bars to the right of second pivot
    ]
    bars = _make_bars([float(c) for c in closes], tf=tf, start_ms=start_ms, spread=0.2)
    as_of_ms = bars[-1].ts_ms + width
    structure = StructureLevel(
        kind="PP_TRUE",
        timeframe=tf,
        direction="LONG",
        poc=85.0,
        value_low=84.5,
        value_high=85.5,
        base_low=83.0,
        base_high=86.0,
        started_at_ms=bars[8].ts_ms,
        breakout_at_ms=bars[28].ts_ms + width,
        contacts=2,
        volume_share=0.5,
        profile_method="fixed_ohlcv_profile",
        freshness="FRESH",
    )
    pivots = _indicator_pivots(bars, tf, structure, side=-1)
    assert len(pivots) >= 2
    assert any(p.bar.ts_ms >= structure.started_at_ms for p in pivots)

    snap = MarketSnapshot(symbol="TESTUSDT", as_of_ms=as_of_ms, price=97.0, candles_1h=bars)
    plan = SignalPlan(
        "sig1", "TESTUSDT", STRATEGIES["PP_TRUE"], "LONG", "PENDING",
        as_of_ms, as_of_ms, 85.0, 81.0, 95.0, 102.0, 0.001, 2.5, "z1", None,
        "PP_TRUE", tf, tf, "limit", 83.0, 86.0, 2.0,
        counter_trend=True, exit_policy=course_exit_policy(True),
    )
    ind = indicator_context(snap, plan, structure)
    assert ind["rsi_divergence"] == "bullish"


def test_target_price_and_ttl_match_across_course_signal_book_and_order_intent() -> None:
    created = 1_700_000_040_000  # exact minute boundary
    # 1) Trend plan (tp1_full=False) -> target_price == tp2
    trend_plan = SignalPlan(
        "sig:trend", "BTCUSDT", "TREND_BREAKOUT", "LONG", "PENDING",
        created, created, 100.0, 95.0, 106.0, 112.0, 0.001, 2.2, "z1", None,
        "POC", "4h", "4h", "limit", 96.0, 101.0, 2.0,
        counter_trend=False, exit_policy=course_exit_policy(False),
    )
    assert trend_plan.exit_policy is not None
    assert trend_plan.exit_policy["mode"] == "tp2_full"
    assert trend_plan.target_price == 112.0
    assert resolve_target_price(tp1_price=106.0, tp2_price=112.0, tp1_full=trend_plan.tp1_full) == 112.0

    # 2) Counter-trend / RANGE plan (tp1_full=True) -> target_price == tp1
    ct_plan = SignalPlan(
        "sig:ct", "BTCUSDT", "BREAKOUT_RETEST", "LONG", "PENDING",
        created, created, 100.0, 95.0, 110.0, 118.0, 0.001, 1.9, "z2", None,
        "PP_TRUE", "1h", "1h", "limit", 96.0, 101.0, 2.0,
        counter_trend=True, exit_policy=course_exit_policy(True),
    )
    assert ct_plan.exit_policy is not None
    assert ct_plan.exit_policy["mode"] == "tp1_full"
    assert ct_plan.target_price == 110.0

    # 3) OrderIntent matches SignalPlan target_price and TTL
    for tf, expected_ttl in (
        ("15m", 6 * TIMEFRAME_MS["15m"]),
        ("1h", 6 * TIMEFRAME_MS["1h"]),
        ("4h", LIMIT_MAX_TTL_MS),
    ):
        assert order_ttl_ms(tf, "limit") == expected_ttl
        expected_expiry = order_expiry_ms(created, tf, "limit")
        row = {
            "admitted_at_ms": created,
            "formed_at_ms": created,
            "setup_json": f'{{"structure_tf": "{tf}", "entry_mode": "limit"}}',
        }
        assert signal_pending_deadline(row) == expected_expiry
        intent = OrderIntent(
            intent_id=f"vst:{tf}", signal_id=f"sig:{tf}", symbol="BTCUSDT",
            direction="LONG", timeframe=tf, order_type="LIMIT",
            entry_price=100.0, sl_price=95.0, tp1_price=106.0, tp2_price=112.0,
            target_price=trend_plan.target_price, created_at_ms=created, expires_at_ms=expected_expiry,
        )
        assert intent.effective_target_price == trend_plan.target_price == 112.0
        assert intent.expires_at_ms == signal_pending_deadline(row)

    # 4) next_open TTL == 180s everywhere
    assert order_ttl_ms("1h", "next_open") == NEXT_OPEN_TTL_MS == 180_000
    next_open_row = {
        "admitted_at_ms": created,
        "formed_at_ms": created,
        "setup_json": '{"structure_tf": "1h", "entry_mode": "next_open"}',
    }
    assert signal_pending_deadline(next_open_row) == order_expiry_ms(created, "1h", "next_open")


def test_unified_two_close_invalidation_rule_in_zone_watch() -> None:
    assert INVALIDATION_CONSECUTIVE_CLOSES == 2
    assert is_close_beyond_outer(98.0, 99.0, 1)
    assert not is_close_beyond_outer(99.5, 99.0, 1)
    assert two_consecutive_closes_beyond(98.5, 98.0, 99.0, 1)

    tf = "1h"
    width = TIMEFRAME_MS[tf]
    watch = ZoneWatch(
        symbol="BTCUSDT", zone_id="z1", tf=tf, side="support",
        boundary=100.0, outer_boundary=99.0, last_ms=0, zone_close_ms=0,
    )
    bar1 = Candle(ts_ms=width, open=100.0, high=100.2, low=98.0, close=98.5, volume=100.0)
    watch, upd1 = observe_breakout(watch, None, atr=1.0, zone_close=bar1)
    assert upd1 is None
    assert watch.consecutive_beyond == 1
    assert watch.status == "INTACT"

    bar2 = Candle(ts_ms=2 * width, open=98.5, high=99.1, low=97.5, close=98.2, volume=100.0)
    watch, upd2 = observe_breakout(watch, None, atr=1.0, zone_close=bar2)
    assert upd2 is not None
    assert upd2.kind == "DISPLACED"
    assert watch.status == "DISPLACED"


def test_live_entry_gate_checks_crossed_consolidation_and_chase() -> None:
    limit_plan = SignalPlan(
        "s1", "BTCUSDT", "TREND_BREAKOUT", "LONG", "PENDING",
        0, 0, 100.0, 95.0, 106.0, 112.0, 0.001, 2.2, "z1", None,
        "POC", "1h", "1h", "limit", 96.0, 101.0, 2.0,
        counter_trend=False, exit_policy=course_exit_policy(False),
    )
    assert check_live_entry_gate(limit_plan, 99.5, 2.0) == "COURSE_LEVEL_CROSSED"
    assert check_live_entry_gate(limit_plan, 100.4, 2.0) == "COURSE_PRE_LEVEL_CONSOLIDATION"
    assert check_live_entry_gate(limit_plan, 102.0, 2.0) is None

    next_open_plan = replace(limit_plan, entry_mode="next_open")
    # Slippage > 0.35 * ATR (0.7) -> CHASE_REJECTED
    assert check_live_entry_gate(next_open_plan, 101.0, 2.0) == "CHASE_REJECTED"
    assert check_live_entry_gate(next_open_plan, 100.2, 2.0) is None
    assert STRATEGIES["PP_EARLY"] == "BREAKOUT_RETEST"
    assert STRATEGIES["PP_TRUE"] == "BREAKOUT_RETEST"


def test_vst_live_quote_guard_limit_crossed_and_market_zero_mark() -> None:
    limit_long = OrderIntent(
        intent_id="i:lim:long", signal_id="s1", symbol="BTCUSDT",
        direction="LONG", timeframe="1h", order_type="LIMIT",
        entry_price=100.0, sl_price=95.0, tp1_price=110.0, target_price=110.0,
    )
    # Mark <= entry -> crossed -> rejected
    reason, _, _ = validate_live_quote_for_intent(limit_long, 99.8, 100.0, 99.9)
    assert reason == "VST_LIMIT_PRICE_CROSSED"
    # Mark > entry -> valid
    reason, ref_entry, _ = validate_live_quote_for_intent(limit_long, 101.9, 102.1, 102.0)
    assert reason is None
    assert ref_entry == 100.0

    # Market order with mark == 0 or missing spread -> fail-closed
    mkt = OrderIntent(
        intent_id="i:mkt", signal_id="s2", symbol="BTCUSDT",
        direction="SHORT", timeframe="15m", order_type="MARKET",
        entry_price=100.0, sl_price=105.0, tp1_price=90.0, target_price=90.0,
    )
    assert validate_live_quote_for_intent(mkt, 0.0, 0.0, 0.0)[0] == "VST_QUOTE_UNAVAILABLE"
    assert validate_live_quote_for_intent(mkt, 0.0, 100.0, 100.0)[0] == "VST_QUOTE_UNAVAILABLE"
    reason_ok, mkt_ref, spread = validate_live_quote_for_intent(mkt, 99.9, 100.1, 100.0)
    assert reason_ok is None
    assert mkt_ref == 100.0
    assert spread > 0


def test_fsm_stale_transition_is_idempotent_noop(tmp_path) -> None:
    from config import RuntimeConfig
    db_path = tmp_path / "fsm_race.db"
    intent = OrderIntent(
        intent_id="i:race", signal_id="s:race", symbol="BTCUSDT",
        direction="LONG", timeframe="1h", order_type="LIMIT",
        entry_price=100.0, sl_price=95.0, tp1_price=110.0, target_price=110.0,
        created_at_ms=1000, expires_at_ms=5000,
    )
    assert persist_queued_intent(db_path, intent)
    settings = RuntimeConfig(bingx_vst_enabled=False, bingx_vst_risk_usdt=10.0)
    executor = BingXVSTExecutor(BingXVSTClient("", ""), db_path, settings)
    assert executor._update_order_state_sync(intent.intent_id, OrderState.WORKING)
    assert executor._update_order_state_sync(intent.intent_id, OrderState.FILLED)
    assert executor._update_order_state_sync(intent.intent_id, OrderState.CLOSED)
    # Stale reconcile attempt after WS already closed -> idempotent no-op, no ValueError
    assert executor._update_order_state_sync(intent.intent_id, OrderState.EXPIRED, ignore_stale=True) is False
    assert executor._intent_state_sync(intent.intent_id) == OrderState.CLOSED


def test_phase_context_none_is_fail_closed_and_wick_trap_uses_closed_1d() -> None:
    tf = "1h"
    width = TIMEFRAME_MS[tf]
    start_ms = 1_700_000_000_000
    closes = [100.0 + (i % 5) * 0.2 for i in range(40)]
    closes[-1] = 102.0
    bars_1h = _make_bars(closes, tf="1h", start_ms=start_ms, spread=0.8)
    as_of_ms = bars_1h[-1].ts_ms + width
    bars_15m = _make_bars([102.0] * 40, tf="15m", start_ms=as_of_ms - 40 * TIMEFRAME_MS["15m"], spread=0.3)
    closed_1d = _make_bars([105.0, 104.0, 103.0], tf="1d", start_ms=as_of_ms - 4 * TIMEFRAME_MS["1d"], spread=1.0)
    meta = StructureLevel(
        kind="POC", timeframe="1h", direction="LONG", poc=100.0,
        value_low=99.6, value_high=100.4, base_low=99.2, base_high=100.8,
        started_at_ms=bars_1h[10].ts_ms, breakout_at_ms=bars_1h[20].ts_ms + width,
        contacts=2, volume_share=0.5, profile_method="fixed_ohlcv_profile",
        freshness="FRESH",
    )
    zone = Zone(
        zone_id="z:ctx:1h", symbol="TESTUSDT", low=99.6, high=100.4, side="support",
        score=7.0, sources=("course_poc_1h",), tags=(), touches=0,
        extreme_ts=meta.started_at_ms, confirmed_at=meta.breakout_at_ms,
        is_active=True, structure_confirmed_at=meta.breakout_at_ms, structure=meta,
    )
    opp_meta = StructureLevel(
        kind="POC", timeframe="1h", direction="SHORT", poc=110.0,
        value_low=109.5, value_high=110.5, base_low=109.0, base_high=111.0,
        started_at_ms=bars_1h[5].ts_ms, breakout_at_ms=bars_1h[15].ts_ms + width,
        contacts=2, volume_share=0.5, profile_method="fixed_ohlcv_profile", freshness="FRESH",
    )
    opp_zone = Zone(
        zone_id="z:ctx:opp", symbol="TESTUSDT", low=109.5, high=110.5, side="resistance",
        score=7.0, sources=("course_poc_1h",), tags=(), touches=0,
        extreme_ts=opp_meta.started_at_ms, confirmed_at=opp_meta.breakout_at_ms,
        is_active=True, structure_confirmed_at=opp_meta.breakout_at_ms, structure=opp_meta,
    )
    snap = MarketSnapshot(
        symbol="TESTUSDT", as_of_ms=as_of_ms, price=102.0, price_ts_ms=as_of_ms,
        tick_size=0.01, candles_15m=bars_15m, candles_1h=bars_1h, candles_1d=closed_1d,
        bids=((101.99, 1000.0),), asks=((102.01, 1000.0),),
        live_candle_1d=Candle(as_of_ms, 105.0, 106.0, 98.0, 101.0, 1000.0),
    )
    # 1) phase_context=None -> fail-closed COURSE_PHASE_CONTEXT_MISSING
    decs_none = course_decisions(snap, [zone, opp_zone], {"1h": 1, "4h": 1, "1d": 1}, phase_context=None)
    assert any(d.zone.zone_id == zone.zone_id and d.final_reason == "COURSE_PHASE_CONTEXT_MISSING" for d in decs_none)

    # 2) wick_trap_1d is invariant to mutable live_candle_1d (uses closed_1d only)
    diag1: dict = {}
    diag2: dict = {}
    course_decisions(snap, [zone, opp_zone], {"1h": 1, "4h": 1, "1d": 1}, diagnostics=diag1, phase_context={})
    snap_alt_live = replace(snap, live_candle_1d=Candle(as_of_ms, 98.0, 106.0, 97.0, 105.0, 1000.0))
    course_decisions(snap_alt_live, [zone, opp_zone], {"1h": 1, "4h": 1, "1d": 1}, diagnostics=diag2, phase_context={})
    assert diag1[zone.zone_id]["course_score"] == diag2[zone.zone_id]["course_score"]
    assert diag1[zone.zone_id]["geometry"].get("wick_trap_1d") == diag2[zone.zone_id]["geometry"].get("wick_trap_1d")
