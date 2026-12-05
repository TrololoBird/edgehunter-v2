from core.types import Candle
from engine.detectors.pump_dump import PumpDumpConfig, PumpDumpEngine, PumpDumpFeatures, SymbolPumpDumpState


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
    st.cum_pv, st.cum_v = 1_350_000.0, 10_000.0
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
    assert "SQUEEZE_FUEL_BYPASS" in sig.rules_matched
    assert {"HOLD_VWAP", "HOLD_HL"}.isdisjoint(sig.rules_matched)
    assert sig.oi_adv_available is False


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


def _phase_bar(engine, ts_ms, *, high=110, low=98, close=105, open_price=100, **overrides):
    bar = Candle(ts_ms, open_price, high, low, close, 100, 10_000, 5_000)
    feat = _feat(last_closed_15m=bar, **overrides)
    return engine.evaluate_features(feat.symbol, feat.as_of_ms, feat)


def _ignition_state(engine):
    st = engine.get_state("TESTUSDT")
    st.phase = "IGNITION"
    st.base_price, st.range_high, st.last_protected_hl = 95, 96, 93
    st.impulse_high, st.imp_vwap = 110, 100
    st.cum_pv, st.cum_v = 10_000, 100
    return st


def test_expansion_strict_high_and_consecutive_vwap_closes():
    strict = PumpDumpEngine()
    _ignition_state(strict)
    signal = _phase_bar(strict, 900_000, high=111)
    assert signal is not None and signal.signal_type == "PUMP_EXPANSION"
    assert "EXP_NEW_HIGH" in signal.rules_matched

    consecutive = PumpDumpEngine()
    st = _ignition_state(consecutive)
    assert _phase_bar(consecutive, 900_000) is None
    assert st.phase == "IGNITION"
    assert _phase_bar(consecutive, 1_800_000, close=99) is None
    assert _phase_bar(consecutive, 2_700_000) is None
    assert st.phase == "IGNITION"
    signal = _phase_bar(consecutive, 3_600_000)
    assert signal is not None and signal.signal_type == "PUMP_EXPANSION"
    assert "EXP_2X_VWAP" in signal.rules_matched
    assert "EXP_NEW_HIGH" not in signal.rules_matched


def test_dump_requires_vwap_loss_and_rejects_stale_five_minute_break():
    engine = PumpDumpEngine()
    st = engine.get_state("TESTUSDT")
    st.phase, st.base_price, st.impulse_high = "CLIMAX", 72, 140
    st.imp_vwap, st.last_protected_hl = 100, 105
    st.cum_pv, st.cum_v = 10_000, 100
    assert _phase_bar(
        engine, 900_000, close=103, low=98, open_price=104,
        last_closed_5m=Candle(1_200_000, 104, 105, 99, 100, 100), perp_norm_delta_15m=-0.2, oi_chg_15m=-3.0,
    ) is None
    assert st.phase == "CLIMAX"
    assert _phase_bar(
        engine, 1_800_000, close=99, low=98,
        last_closed_5m=Candle(2_100_000, 104, 105, 99, 100, 100), perp_norm_delta_15m=-0.2, oi_chg_15m=-3.0,
    ).signal_type == "DUMP_CONFIRMATION"

    recovered = PumpDumpEngine()
    st = recovered.get_state("TESTUSDT")
    st.phase, st.base_price, st.impulse_high = "CLIMAX", 72, 140
    st.imp_vwap, st.last_protected_hl = 110, 98
    st.cum_pv, st.cum_v = 11_000, 100
    assert _phase_bar(
        recovered, 900_000, close=99, low=96,
        last_closed_5m=Candle(1_200_000, 100, 101, 95, 97, 100), perp_norm_delta_15m=-0.2, oi_chg_15m=-3.0,
    ) is None
    assert st.phase == "CLIMAX"


def test_five_minute_dump_break_requires_alignment_with_the_current_close():
    engine = PumpDumpEngine()
    st = engine.get_state("TESTUSDT")
    st.phase, st.base_price, st.impulse_high = "CLIMAX", 72, 140
    st.imp_vwap, st.last_protected_hl = 110, 99
    st.cum_pv, st.cum_v = 11_000, 100
    assert _phase_bar(
        engine, 900_000, close=99, low=95, piv_low=None, perp_norm_delta_15m=-0.2, oi_chg_15m=-3.0,
        last_closed_5m=Candle(1_200_000, 100, 101, 95, 97, 100),
    ) is None
    sig = _phase_bar(
        engine, 1_800_000, close=99, low=95, piv_low=None, perp_norm_delta_15m=-0.2, oi_chg_15m=-3.0,
        last_closed_5m=Candle(2_400_000, 100, 101, 95, 97, 100),
    )
    assert sig is not None and sig.signal_type == "DUMP_CONFIRMATION"


def _bleed_state(engine):
    st = engine.get_state("TESTUSDT")
    st.phase, st.base_price, st.impulse_high = "DUMP", 70, 140
    st.imp_vwap, st.last_protected_hl, st.peak_oi_coin = 102, 104, 2_000_000
    return st


def test_bleed_uses_break_timeframe_and_resets_episode_after_vwap_recovery():
    engine = PumpDumpEngine()
    st = _bleed_state(engine)
    sig = _phase_bar(engine, 900_000, close=100, oi_coin=1_100_000, rvol_15m=0.8)
    assert sig is not None and sig.signal_type == "POST_PUMP_BLEED"
    assert "BLEED_15M_BREAK" in sig.rules_matched
    assert "BLEED_4H_BREAK" not in sig.rules_matched
    _phase_bar(engine, 1_800_000, close=103, oi_chg_15m=-3.0, oi_chg_1h=2.0)
    assert st.phase == "POST_PUMP_BLEED"
    _phase_bar(engine, 2_700_000, close=103, oi_chg_15m=0.0, oi_chg_1h=-2.0)
    assert st.phase == "NEUTRAL" and st.peak_oi_coin is None
    assert "POST_PUMP_BLEED" not in st.tags


def test_bleed_timeout_requires_compression_and_no_new_low():
    engine = PumpDumpEngine(PumpDumpConfig(bleed_timeout_hours=12))
    st = _bleed_state(engine)
    _phase_bar(engine, 900_000, close=100, oi_coin=1_100_000, rvol_15m=0.8)
    for i in range(2, 51):
        _phase_bar(engine, i * 900_000, low=97, close=100, comp_count=0)
    assert st.phase == "POST_PUMP_BLEED"
    _phase_bar(engine, 51 * 900_000, low=97, close=100, comp_count=14)
    assert st.phase == "NEUTRAL" and st.peak_oi_coin is None


def test_bleed_recovery_can_use_closed_four_hour_ema_without_vwap():
    engine = PumpDumpEngine()
    st = _bleed_state(engine)
    st.imp_vwap = None
    width = 14_400_000
    anchor = 20 * width
    closed = tuple(Candle(i * width, 98, 101, 96, 98, 100) for i in range(20))
    sig = _phase_bar(engine, anchor, close=97, low=96, oi_coin=1_100_000, rvol_15m=0.8)
    assert sig is not None and sig.signal_type == "POST_PUMP_BLEED"
    _phase_bar(engine, anchor + 900_000, close=100, oi_chg_15m=0, closed_4h_bars=closed)
    assert st.phase == "NEUTRAL" and st.peak_oi_coin is None


def test_bleed_higher_timeframe_break_is_labelled_from_the_actual_bar():
    for timeframe, width, field in (
        ("1H", 3_600_000, "closed_1h_bars"),
        ("4H", 14_400_000, "closed_4h_bars"),
    ):
        engine = PumpDumpEngine()
        _bleed_state(engine)
        closed = Candle(0, 108, 110, 100, 101, 10)
        sig = _phase_bar(
            engine, width - 900_000, close=106, oi_coin=1_100_000, rvol_15m=0.8, **{field: (closed,)},
        )
        assert sig is not None and sig.signal_type == "POST_PUMP_BLEED"
        assert {rule for rule in sig.rules_matched if rule.startswith("BLEED_")} == {f"BLEED_{timeframe}_BREAK"}


def test_radar_uses_effective_threshold_and_climax_is_an_observation():
    for adv, threshold in ((250_000_000, "18"), (20_000_000, "25")):
        engine = PumpDumpEngine()
        bar = Candle(900_000, 100, 140, 100, 140, 100, 11_000, 7_000)
        feat = _feat(last_closed_15m=bar, impulse_24h=(bar,), adv_24h=adv)
        sig = engine.evaluate_features(feat.symbol, feat.as_of_ms, feat)
        assert sig is not None and sig.signal_type == "LATE_OVEREXTENDED_PUMP"
        assert sig.send_to_telegram is False
        assert f"WINDOW_MOVE_{threshold}PCT" in sig.rules_matched
        assert "WINDOW_MOVE_30PCT" not in sig.rules_matched
        assert engine.get_state(feat.symbol).peak_oi_coin == feat.oi_coin

    engine = PumpDumpEngine()
    st = engine.get_state("TESTUSDT")
    st.phase, st.base_price, st.impulse_high = "EXPANSION", 72, 139
    st.imp_vwap, st.last_protected_hl = 100, 98
    st.cum_pv, st.cum_v = 10_000, 100
    feat = _feat(
        last_closed_15m=Candle(900_000, 102, 145, 100, 101, 100, 10_100, 6_000),
        rvol_15m=8.0, upper_wick=0.90, eff_ratio=0.10, oi_chg_15m=-4.0, oi_to_adv_24h=0.1,
    )
    sig = engine.evaluate_features(feat.symbol, feat.as_of_ms, feat)
    assert sig is not None and sig.signal_type == "CLIMAX_WARNING"
    assert sig.direction == "SHORT"
    assert sig.observation_kind == "CLIMAX_WARNING"
    assert sig.is_trade_entry is False and sig.oi_adv_available is True


def test_early_expansion_vs_late_overextended_and_market_dump_breakdown(tmp_path):
    from core.types import MarketSnapshot
    from delivery.minute_card import render_market_dump_batch, render_pump_dump_card
    from delivery.tg_bot import caption_units
    from engine.detectors.pump_dump import compute_pump_dump_features

    # 1. Early structural pump (+20% with comp_count >= 12) -> EARLY_EXPANSION + send_to_telegram=True
    engine = PumpDumpEngine()
    bar_early = Candle(900_000, 100, 121, 100, 120, 100, 11_000, 7_000)
    feat_early = _feat(
        last_closed_15m=bar_early, impulse_24h=(bar_early,), adv_24h=250_000_000,
        comp_count=12, price_last=120.0, oi_chg_15m=3.0,
    )
    sig_early = engine.evaluate_features(feat_early.symbol, feat_early.as_of_ms, feat_early)
    assert sig_early is not None and sig_early.signal_type in {"EARLY_EXPANSION", "EARLY_IGNITION"}
    assert sig_early.send_to_telegram is True
    assert "EARLY_IGNITION" in sig_early.rules_matched
    card_early = render_pump_dump_card(sig_early)
    assert "Разгон импульса" in card_early or "Старт разгона" in card_early

    # 2. Standalone MARKET_DUMP_BREAKDOWN: SHORT_BUILDUP_DUMP vs LIQUIDATION_CASCADE
    eng_short = PumpDumpEngine()
    dump_bar = Candle(900_000, 100.0, 100.5, 95.0, 95.2, 500.0, 48_000.0, 10_000.0)
    sig_short = eng_short.evaluate_features("DUMP1USDT", 1_800_000, _feat(
        symbol="DUMP1USDT", price_last=95.2, last_closed_15m=dump_bar,
        rvol_15m=3.2, perp_norm_delta_15m=-0.25, spot_norm_delta_15m=-0.10,
        oi_chg_15m=1.2, piv_low=97.0,
    ))
    assert sig_short is not None and sig_short.signal_type == "MARKET_DUMP_BREAKDOWN"
    assert sig_short.direction == "SHORT"
    assert "SHORT_BUILDUP_DUMP" in sig_short.rules_matched
    card_dump = render_pump_dump_card(sig_short)
    assert "Самостоятельный слив 15m" in card_dump
    assert "MARKET_DUMP_BREAKDOWN" not in card_dump
    assert caption_units(card_dump) <= 750

    eng_liq = PumpDumpEngine()
    sig_liq = eng_liq.evaluate_features("DUMP2USDT", 1_800_000, _feat(
        symbol="DUMP2USDT", price_last=95.2, last_closed_15m=dump_bar,
        rvol_15m=3.2, perp_norm_delta_15m=-0.25, spot_norm_delta_15m=-0.10,
        oi_chg_15m=-3.5, piv_low=97.0, liq_long_5m_usd=150_000.0,
    ))
    assert sig_liq is not None and sig_liq.signal_type == "MARKET_DUMP_BREAKDOWN"
    assert "LIQUIDATION_CASCADE" in sig_liq.rules_matched

    # 3. Anti-spam batch card for >= 3 simultaneous dumps
    batch = render_market_dump_batch([sig_short, sig_liq, sig_short], btc_dp15=-3.4)
    assert "Синхронный слив рынка · 3 пар" in batch
    assert "BTC 15m" in batch
    assert caption_units(batch) <= 750

    # 4. oi_adv_available fallback from 24h 15m quote_volume when snapshot.adv_24h is None
    bars_15m = tuple(
        Candle(i * 900_000, 100.0, 101.0, 99.0, 100.0, 100.0, 100_000.0, 50_000.0)
        for i in range(60)
    )
    snap = MarketSnapshot(
        symbol="HOTUSDT", as_of_ms=60 * 900_000, price=100.0, price_ts_ms=60 * 900_000,
        tick_size=0.01, adv_24h=None, candles_15m=bars_15m,
    )
    feat_hot = compute_pump_dump_features(
        snap, spot_flow=(), liquidations=(), oi_samples=((60 * 900_000, 5_000.0),),
    )
    assert feat_hot.oi_to_adv_24h is not None
    sig_hot = PumpDumpEngine().evaluate_features("HOTUSDT", 1_800_000, _feat(
        symbol="HOTUSDT", last_closed_15m=dump_bar, price_last=95.2,
        rvol_15m=3.2, perp_norm_delta_15m=-0.25, spot_norm_delta_15m=-0.10,
        oi_chg_15m=1.2, piv_low=97.0, oi_to_adv_24h=feat_hot.oi_to_adv_24h,
    ))
    assert sig_hot is not None and sig_hot.oi_adv_available is True
