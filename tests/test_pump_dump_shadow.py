from dataclasses import asdict, replace

import pytest

from core.types import Candle, MarketSnapshot
from engine.detectors.pump_dump import PumpDumpEngine, SymbolPumpDumpState, evaluate_outcome_horizon

HOUR = 3_600_000
QUARTER = HOUR // 4


@pytest.mark.parametrize(
    ("kind", "phase", "origin", "high", "low", "profile", "ohlc", "buy"),
    [
        ("PUMP_EXHAUSTION_SHORT", "PUMP_QUALIFIED", 76, 107, None, 102, (101, 102, 99, 100), 20),
        ("PUMP_CONTINUATION_LONG", "PUMP_QUALIFIED", 82, 110, None, 99, (99, 101, 98, 100), 80),
        ("DUMP_REBOUND_LONG", "DUMP_QUALIFIED", 125, None, 96, 107, (99, 101, 96, 100), 80),
        ("DUMP_CONTINUATION_SHORT", "DUMP_QUALIFIED", 125, None, 90, 102, (101, 103, 99, 100), 20),
    ],
)
def test_public_pump_dump_evaluation_emits_ordered_shadow_levels(kind, phase, origin, high, low, profile, ohlc, buy):
    now = 48 * HOUR
    minute = Candle(now - 60_000, profile, profile + 0.1, profile - 0.1, profile, 100_000 / profile, 100_000)
    quarter = tuple(Candle(now - index * QUARTER, 100, 101, 99, 100, 1, 100)
                    for index in range(17, 1, -1))
    quarter += (Candle(now - QUARTER, *ohlc, 1, 100, buy),)
    state = SymbolPumpDumpState(
        "TESTUSDT", phase=phase, base_price=origin, impulse_origin_price=origin,
        pump_start_ms=now - 6 * HOUR, impulse_high=high, impulse_high_ts_ms=now - 4 * QUARTER,
        impulse_low=low, impulse_low_ts_ms=now - 4 * QUARTER, oi_flushed=kind == "DUMP_REBOUND_LONG",
        dump_peak_volume=1_000,
    )
    snapshot = MarketSnapshot(state.symbol, now, price=100, funding_rate=0, candles_1m=(minute,), candles_15m=quarter)
    engine = PumpDumpEngine()
    oi = ((now - 2 * QUARTER, 1_000), (now - QUARTER, 1_000), (now, 1_000))
    if kind.endswith("SHORT"):
        rejected = SymbolPumpDumpState.from_dict(asdict(state))
        funding = {"venues": {"binanceusdm": {"funding": -.0005, "funding_hours": 8}}}
        assert engine.evaluate_state(rejected, snapshot, oi_samples=oi, derivatives=funding) is None
        assert rejected.last_bse_reject_reason == "SQUEEZE_FUEL_VETO"
    if kind == "PUMP_EXHAUSTION_SHORT":
        # Positive OI and flat funding require the dual VWAP/POC breakdown.
        oi = (*oi[:-1], (now, 1_010))
    if kind == "DUMP_REBOUND_LONG":
        rejected = SymbolPumpDumpState.from_dict(asdict(state))
        funding = {"venues": {"binanceusdm": {"funding": .0005, "funding_hours": 8}}}
        assert engine.evaluate_state(rejected, snapshot, oi_samples=oi, derivatives=funding) is None
        assert rejected.shadow_rejections[kind]["reason"] == "CROWDED_LONGS_VETO"
        assert rejected.shadow_rejections["DUMP_CONTINUATION_SHORT"]["reason"] == "vwap_break"
    initial = asdict(state)
    signal = engine.evaluate_state(state, snapshot, oi_samples=oi)
    assert signal is not None
    assert signal.signal_type == kind
    assert signal.send_to_telegram
    assert not signal.is_trade_entry
    assert signal.pump_trade_plan
    assert signal.pump_trade_plan["shadow"] is True
    assert signal.rr_net is not None
    assert signal.rr_net >= 1.8
    assert signal.sl_price is not None
    assert signal.tp1_price is not None
    assert signal.tp2_price is not None
    levels = (signal.sl_price, signal.entry_price, signal.tp1_price, signal.tp2_price)
    assert levels == tuple(sorted(levels, reverse=signal.direction == "SHORT"))
    assert abs(signal.tp2_price - signal.entry_price) <= min(
        5 * abs(signal.sl_price - signal.entry_price), .25 * signal.entry_price,
    ) + 1e-12
    delayed = 3 * HOUR
    later = replace(snapshot, as_of_ms=now + delayed,
                    candles_1m=(replace(minute, ts_ms=minute.ts_ms + delayed),),
                    candles_15m=tuple(replace(bar, ts_ms=bar.ts_ms + delayed) for bar in quarter))
    repeat = SymbolPumpDumpState.from_dict({**initial, "shadow_episode_cooldowns": state.shadow_episode_cooldowns})
    assert engine.evaluate_state(repeat, later, oi_samples=tuple((ts + delayed, value) for ts, value in oi)) is None
    assert repeat.shadow_rejections[kind]["reason"] == "episode_cooldown"


@pytest.mark.parametrize("direction,stop,target", [("LONG", 98, 105), ("SHORT", 102, 95)])
def test_shadow_breakeven_moves_stop_after_favorable_excursion(direction, stop, target):
    ts = 900_000
    candles = (
        Candle(ts, 100, 102.5 if direction == "LONG" else 100.5,
               99.5 if direction == "LONG" else 97.5, 100.5 if direction == "LONG" else 99.5, 1),
        Candle(ts + 60_000, 100.5 if direction == "LONG" else 99.5, 101, 99, 100, 1),
    )
    args = dict(direction=direction, entry_price=100, candles_1m=candles, ts_ms=ts,
                horizon_ms=120_000, sl_price=stop, tp1_price=target)
    base = evaluate_outcome_horizon(**args)
    protected = evaluate_outcome_horizon(**args, be_after_1r=True)
    assert base is not None
    assert base[3] == "NO_EXIT_IN_WINDOW"
    assert protected is not None
    assert protected[2:4] == (0, "BE_AFTER_1R")


@pytest.mark.parametrize(("qty", "baseline_offset", "qualified"), [
    (980, 0, False), (1020, 0, True), (1000, -300_000, True), (1020, 300_000, False),
])
def test_stair_step_pump_requires_non_shrinking_quantity_and_causal_baseline(qty, baseline_offset, qualified):
    start = 20 * HOUR
    hourly = tuple(Candle(start + i * HOUR, 100, 101, 99, 100, 1, 100) for i in range(30))
    hourly += tuple(Candle(start + (30 + i) * HOUR, 100 + i * 5, 106 + i * 5,
                           99 + i * 5, 105 + i * 5, 1, 160) for i in range(6))
    now = hourly[-1].ts_ms + HOUR
    bar = Candle(now - QUARTER, 129, 131, 129, 130, 1, 100, 50)
    snapshot = MarketSnapshot("STAIRUSDT", now, price=130, candles_1h=hourly, candles_15m=(bar,))
    engine = PumpDumpEngine()
    engine.evaluate(snapshot, oi_samples=((now - 6 * HOUR + baseline_offset, 1_000), (now, qty)))
    state = engine.get_state(snapshot.symbol)
    assert (state.phase == "PUMP_QUALIFIED") is qualified
    if not qualified:
        return
    assert state.impulse_origin_price == 100
    assert state.impulse_high == 131
    assert state.imp_vwap
    assert state.imp_poc


def test_daily_poc_requires_coverage_from_confirmed_session_start():
    from engine.detectors.pump_dump import daily_volume_reference

    today = 48 * HOUR
    full = tuple(Candle(today + i * HOUR, 200, 201, 199, 200, 1, 120) for i in range(12))
    snapshot = MarketSnapshot("TESTUSDT", today + 12 * HOUR, candles_1h=full)
    complete = daily_volume_reference(snapshot)
    assert 199 <= complete["dpoc_1d"] <= 201
    assert complete["session_coverage_pct"] == 100
    truncated = replace(snapshot, candles_1h=full[6:])
    partial = daily_volume_reference(truncated)
    assert "dpoc_1d" not in partial
    assert partial["session_coverage_pct"] == 50
    listing = daily_volume_reference(truncated, listing_at_ms=today + 6 * HOUR)
    assert 199 <= listing["dpoc_1d"] <= 201


def test_impulse_vwap_is_quote_over_base_including_typical_price_fallback():
    from engine.detectors.pump_dump import compute_pump_dump_features
    from core.math_utils import volume_weighted_average_price

    rows = (Candle(0, 100, 100, 100, 100, 10, 1000),
            Candle(60_000, 200, 200, 200, 200, 10, 2000))
    assert volume_weighted_average_price(rows) == 150.0
    assert volume_weighted_average_price((rows[0], replace(rows[1], quote_volume=None))) == 150.0
    snapshot = MarketSnapshot("TESTUSDT", 120_000, candles_1m=rows)
    features = compute_pump_dump_features(snapshot, (), ())
    state = SymbolPumpDumpState(symbol=snapshot.symbol, pump_start_ms=0)
    PumpDumpEngine()._refresh_impulse_profile(state, features)
    assert state.imp_vwap == 150.0


def test_pump_feature_reports_stale_spot_anchor():
    from engine.detectors.pump_dump import compute_pump_dump_features

    stamp = 48 * HOUR
    end = stamp - 20 * 60_000
    snapshot = MarketSnapshot("TESTUSDT", stamp)
    stale = compute_pump_dump_features(snapshot, ((end - QUARTER, 0, 10), (end, 20, 110)), ())
    assert stale.spot_norm_delta_15m is None
    assert stale.spot_cvd_status == "stale"
    fresh = compute_pump_dump_features(snapshot, ((stamp - QUARTER, 0, 10), (stamp, 20, 110)), ())
    assert fresh.spot_norm_delta_15m == .2
    assert fresh.spot_cvd_status == "fresh"
