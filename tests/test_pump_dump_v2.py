from core.types import Candle
from engine.detectors.pump_dump import PumpDumpEngine, PumpDumpFeatures, SymbolPumpDumpState


def _feat(**overrides):
    bar = overrides.pop("last_closed_15m", Candle(60_000, 100.0, 106.0, 99.0, 105.0, 5000.0, 525_000.0, 400_000.0))
    base = PumpDumpFeatures(
        symbol="TESTUSDT",
        as_of_ms=bar.ts_ms + 900_000,
        price_last=bar.close,
        bid1=bar.close - 0.1,
        ask1=bar.close + 0.1,
        is_perp_only=False,
        comp_count=14,
        range_high=102.0,
        range_low=98.0,
        range_mid=100.0,
        rvol_15m=5.0,
        vol_z_15m=3.5,
        eff_ratio=0.7,
        upper_wick=0.1,
        oi_coin=1_000_000.0,
        oi_usd=100_000_000.0,
        oi_chg_15m=6.0,
        oi_chg_1h=8.0,
        oi_chg_4h=10.0,
        funding_raw=-0.0001,
        funding_8h_norm=-0.0001,
        funding_interval_h=8.0,
        funding_window_tag="NORMAL",
        sec_to_funding=3600,
        perp_norm_delta_15m=0.35,
        spot_norm_delta_15m=0.25,
        liq_short_5m_usd=50_000.0,
        liq_long_5m_usd=0.0,
        top_pos_ls_ratio=1.1,
        global_acc_ls_ratio=1.2,
        spread_bps=5.0,
        obi_20=0.2,
        lvi_bid=0.9,
        last_closed_15m=bar,
        piv_low=98.0,
        piv_high=102.0,
    )
    for key, value in overrides.items():
        setattr(base, key, value) if False else None
    from dataclasses import replace
    return replace(base, **overrides)


def test_early_ignition_and_late_oi_meatgrinder_tags():
    engine = PumpDumpEngine()
    st = engine.get_state("TESTUSDT")
    st.phase = "COMPRESSION"
    st.range_low = 98.0
    st.range_high = 102.0
    st.base_price = 100.0

    sig = engine.evaluate_features("TESTUSDT", 960_000, _feat(oi_chg_15m=6.0, change_24h_pct=8.0, oi_chg_24h=12.0))
    assert sig is not None
    assert sig.signal_type == "PUMP_IGNITION"
    assert "EARLY_IGNITION" in sig.rules_matched
    assert "STRUCTURAL_PUMP" in sig.rules_matched

    st2 = engine.get_state("LATEUSDT")
    st2.phase = "COMPRESSION"
    st2.range_low = 98.0
    st2.range_high = 102.0
    sig2 = engine.evaluate_features("LATEUSDT", 960_000, _feat(
        symbol="LATEUSDT", change_24h_pct=25.0, oi_chg_24h=60.0,
    ))
    assert sig2 is not None
    assert "LATE_OI_MEATGRINDER" in sig2.rules_matched
    assert "EARLY_IGNITION" not in sig2.rules_matched


def test_squeeze_fuel_active_forces_shakeout_and_bans_short():
    engine = PumpDumpEngine()
    st = engine.get_state("FIGHTUSDT")
    st.phase = "EXPANSION"
    st.base_price = 100.0
    st.impulse_high = 150.0
    st.imp_vwap = 135.0
    st.last_protected_hl = 130.0
    st.peak_oi_coin = 2_000_000.0

    # 25% pullback with deep negative funding and held OI -> SHAKEOUT, never DUMP
    bar = Candle(1_800_000, 140.0, 141.0, 112.5, 118.0, 8000.0, 944_000.0, 300_000.0)
    sig = engine.evaluate_features("FIGHTUSDT", bar.ts_ms + 900_000, _feat(
        symbol="FIGHTUSDT", last_closed_15m=bar, funding_8h_norm=-0.0008,
        oi_coin=2_100_000.0, oi_chg_15m=2.0, perp_norm_delta_15m=-0.25,
    ))
    assert st.phase == "SHAKEOUT"
    assert st.fuel_state == "SQUEEZE_FUEL_ACTIVE"
    assert sig is not None and sig.signal_type == "SHAKEOUT_CONTINUATION"
    assert "SQUEEZE_FUEL_ACTIVE" in sig.rules_matched


def test_fuel_exhausted_re_ignition_watch_and_post_pump_bleed():
    engine = PumpDumpEngine()
    st = engine.get_state("EVAAUSDT")
    st.phase = "CLIMAX"
    st.base_price = 100.0
    st.impulse_high = 160.0
    st.cum_pv = 1_400_000.0
    st.cum_v = 10_000.0
    st.imp_vwap = 140.0
    st.last_protected_hl = 130.0
    st.peak_oi_coin = 2_000_000.0

    # Fuel exhausted: funding normalized near 0, OI falling, negative spot/perp CVD
    bar_dump = Candle(2_700_000, 132.0, 133.0, 125.0, 126.0, 9000.0, 1_134_000.0, 200_000.0)
    sig = engine.evaluate_features("EVAAUSDT", bar_dump.ts_ms + 900_000, _feat(
        symbol="EVAAUSDT", last_closed_15m=bar_dump, funding_8h_norm=0.0,
        oi_coin=1_700_000.0, oi_chg_15m=-4.0, perp_norm_delta_15m=-0.30, spot_norm_delta_15m=-0.20,
    ))
    assert st.fuel_state == "FUEL_EXHAUSTED"
    assert st.phase == "DUMP"
    assert sig is not None and sig.signal_type == "DUMP_CONFIRMATION"
    assert "SHORT_TRIGGER" in sig.rules_matched

    # Re-ignition watch: held support + 4h OI > +5% + negative funding
    st.last_protected_hl = 120.0
    bar_reign = Candle(3_600_000, 125.0, 128.0, 124.0, 127.0, 3000.0, 381_000.0, 220_000.0)
    engine.evaluate_features("EVAAUSDT", bar_reign.ts_ms + 900_000, _feat(
        symbol="EVAAUSDT", last_closed_15m=bar_reign, funding_8h_norm=-0.0004,
        oi_chg_4h=7.0, oi_chg_15m=1.0, perp_norm_delta_15m=0.1,
    ))
    assert "RE_IGNITION_WATCH" in st.tags

    # Post-pump bleed: OI dropped >= 40% from peak + 4h close below support + fading volume
    st2 = SymbolPumpDumpState(symbol="RIVERUSDT", phase="DUMP", base_price=100.0,
                              impulse_high=160.0, last_protected_hl=130.0, peak_oi_coin=2_000_000.0)
    engine.states["RIVERUSDT"] = st2
    bar_4h = Candle(0, 132.0, 133.0, 120.0, 122.0, 1000.0)
    bar_bleed = Candle(14_400_000, 123.0, 124.0, 119.0, 120.0, 500.0, 60_000.0, 20_000.0)
    bleed_sig = engine.evaluate_features("RIVERUSDT", bar_bleed.ts_ms + 900_000, _feat(
        symbol="RIVERUSDT", last_closed_15m=bar_bleed, rvol_15m=0.8,
        oi_coin=1_100_000.0, oi_chg_15m=-1.0, closed_4h_bars=(bar_4h,),
    ))
    assert st2.phase == "POST_PUMP_BLEED"
    assert bleed_sig is not None and bleed_sig.signal_type == "POST_PUMP_BLEED"
