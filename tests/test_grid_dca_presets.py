from dataclasses import replace
from decimal import Decimal

import pytest

from screener.grid_dca import ScreenerMetrics, classify_metrics, detect_post_dump_state
from screener.presets import evaluate_grid_preset


def _metrics(**overrides):
    base = ScreenerMetrics(
        asset_key="TEST",
        as_of_ms=10_000_000,
        candle_count=60,
        close=100.0,
        atr=2.0,
        natr=3.0,
        er=0.15,
        adx=18.0,
        range_low=90.0,
        range_high=110.0,
        range_pos_pct=50.0,
        max_wick_pct=1.0,
        volume_24h_usdt=Decimal("50000000"),
        spread_pct=Decimal("0.02"),
        bingx_funding_rate=0.0001,
        bingx_funding_as_of_ms=9_900_000,
        oi_change_24h_pct=2.0,
        bingx_tick_size=Decimal("0.01"),
        bingx_min_notional_usdt=Decimal("5"),
        bingx_contract_size=Decimal("1"),
        bingx_max_leverage=Decimal("10"),
        ema21=100.0,
    )
    return replace(base, **overrides)


def test_grid_preset_enforces_min_step_and_level_bounds():
    narrow, reasons = evaluate_grid_preset(
        close=100.0, atr=1.0, natr=2.5, range_low=98.0, range_high=102.0,
        tick_size=Decimal("0.01"), min_notional_usdt=Decimal("5"),
        contract_size=Decimal("1"),
        bingx_max_leverage=Decimal("5"), spread_pct=0.02, maker_fee_pct=0.02,
    )
    assert narrow is None
    assert reasons == ("GRID_RANGE_TOO_NARROW_FOR_STEP",)

    wide, reasons = evaluate_grid_preset(
        close=100.0, atr=2.0, natr=3.0, range_low=80.0, range_high=120.0,
        tick_size=Decimal("0.01"), min_notional_usdt=Decimal("5"),
        contract_size=Decimal("1"),
        bingx_max_leverage=Decimal("5"), spread_pct=0.08, maker_fee_pct=0.02,
    )
    assert reasons == ()
    assert wide is not None
    assert wide.levels == 40
    min_step = max(0.40, 3.0 * (2.0 * 0.02 + 0.08))
    assert wide.step_pct >= min_step


def test_grid_preset_padding_and_structural_sl_invariants():
    preset, reasons = evaluate_grid_preset(
        close=100.0, atr=1.5, natr=3.0, range_low=80.0, range_high=120.0,
        tick_size=Decimal("0.01"), min_notional_usdt=Decimal("5"),
        contract_size=Decimal("1"),
        bingx_max_leverage=Decimal("5"), range_pad_ratio=0.03,
    )
    assert reasons == ()
    assert preset is not None
    # range_width = 40, 3% padding = 1.2 -> [81.2, 118.8]
    assert preset.grid_lower == Decimal("81.20")
    assert preset.grid_upper == Decimal("118.80")
    # sl_buffer = max(1.5, 0.12 * 40 = 4.8) -> 80 - 4.8 = 75.2, 120 + 4.8 = 124.8
    assert preset.grid_sl_lower == Decimal("75.20")
    assert preset.grid_sl_upper == Decimal("124.80")

    bad_sl, bad_reasons = evaluate_grid_preset(
        close=10.0, atr=7.0, natr=3.0, range_low=10.0, range_high=20.0,
        tick_size=Decimal("0.01"), min_notional_usdt=Decimal("5"),
        contract_size=Decimal("1"),
        bingx_max_leverage=Decimal("5"),
    )
    assert bad_sl is None
    assert bad_reasons == ("GRID_SL_INVALID",)


@pytest.mark.parametrize(("direction", "ok_pos", "bad_pos"), [
    ("LONG", 30.0, 60.0),
    ("SHORT", 70.0, 40.0),
    ("NEUTRAL", 50.0, 20.0),
    ("NEUTRAL", 50.0, 80.0),
])
def test_directional_range_pos_bounds(direction, ok_pos, bad_pos):
    if direction == "NEUTRAL":
        base = _metrics(adx=15.0, er=0.15)
    elif direction == "LONG":
        base = _metrics(adx=22.0, er=0.25, close=105.0, ema21=100.0)
    else:
        base = _metrics(adx=22.0, er=0.25, close=95.0, ema21=100.0)

    ok_res = classify_metrics(replace(base, range_pos_pct=ok_pos))
    assert ok_res.direction == direction
    assert ok_res.classification in {"GRID_READY", "BOTH_READY"}

    bad_res = classify_metrics(replace(base, range_pos_pct=bad_pos))
    assert bad_res.classification == "SKIP"
    assert "RANGE_POS_OUT_OF_BOUNDS" in bad_res.reject_reasons


def test_post_dump_stabilization_blocks_until_cooled_and_held():
    recent_low = classify_metrics(_metrics(dump_peak_natr_4h=8.0, dump_low_price=85.0, bars_since_dump_low=4, natr=3.0))
    assert recent_low.classification == "DCA_READY"
    assert "POST_DUMP_COOLING" in recent_low.reject_reasons

    hot_natr = classify_metrics(_metrics(dump_peak_natr_4h=6.0, dump_low_price=85.0, bars_since_dump_low=8, natr=4.0))
    assert hot_natr.classification == "DCA_READY"
    assert "POST_DUMP_COOLING" in hot_natr.reject_reasons

    cooled = classify_metrics(_metrics(dump_peak_natr_4h=8.0, dump_low_price=85.0, bars_since_dump_low=6, natr=4.5))
    assert cooled.classification == "BOTH_READY"

    # Verify detect_post_dump_state on synthetic 4h bars
    step = 4 * 60 * 60 * 1000
    bars = [{"ts_ms": i * step, "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0} for i in range(40)]
    bars.append({"ts_ms": 40 * step, "open": 100.0, "high": 100.0, "low": 82.0, "close": 83.0})
    for i in range(41, 48):
        bars.append({"ts_ms": i * step, "open": 84.0, "high": 86.0, "low": 83.0, "close": 85.0})
    peak_natr, dump_low, bars_since = detect_post_dump_state(bars)
    assert peak_natr is not None and peak_natr > 0
    assert dump_low == 82.0
    assert bars_since == 7


def test_grid_tiers_neutral_breakout_risk_and_re_ignition_ban():
    tier_a = classify_metrics(_metrics(natr=3.5, er=0.15, adx=18.0, range_pos_pct=50.0))
    assert tier_a.grid_tier == "GRID_TIER_A"
    assert tier_a.size_mult == 1.0
    assert "NEUTRAL_BREAKOUT_RISK" not in tier_a.warning_flags

    tier_b = classify_metrics(_metrics(natr=6.2, er=0.28, adx=23.5, range_pos_pct=70.0))
    assert tier_b.grid_tier == "GRID_TIER_B"
    assert tier_b.size_mult == 0.5
    assert "NEUTRAL_BREAKOUT_RISK" in tier_b.warning_flags

    re_ign = classify_metrics(_metrics(pump_dump_tags=("RE_IGNITION_WATCH",)))
    assert re_ign.classification == "SKIP"
    assert "RE_IGNITION_WATCH" in re_ign.reject_reasons

    bleed = classify_metrics(_metrics(phase="POST_PUMP_BLEED"))
    assert bleed.classification == "SKIP"
    assert "POST_PUMP_BLEED" in bleed.reject_reasons
