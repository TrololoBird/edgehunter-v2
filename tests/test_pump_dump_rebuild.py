"""Regression unit tests for rebuilt Pump/Dump detector and cards (MEMEUSDT, KOMAUSDT, 3 events)."""

from __future__ import annotations

from core.types import Candle
from delivery.minute_card import render_pump_dump_card
from engine.detectors.pump_dump import PumpDumpConfig, PumpDumpEngine, PumpDumpFeatures


def _bars(count: int, *, start_ts: int, low: float, high: float, close: float, step_ms: int = 900_000) -> tuple[Candle, ...]:
    return tuple(
        Candle(ts_ms=start_ts + i * step_ms, open=low, high=high, low=low, close=close, volume=10_000.0)
        for i in range(count)
    )


def _feat(
    symbol: str,
    as_of_ms: int,
    *,
    price: float,
    base_low: float,
    rvol: float,
    oi_15m: float | None,
    oi_1h: float | None = None,
    funding_8h: float | None = None,
    perp_delta: float | None = 0.25,
    spot_delta: float | None = 0.15,
    comp_count: int = 0,
) -> PumpDumpFeatures:
    impulse = _bars(10, start_ts=as_of_ms - 10 * 900_000, low=base_low, high=price * 1.02, close=price)
    bar = impulse[-1]
    return PumpDumpFeatures(
        symbol=symbol,
        as_of_ms=as_of_ms,
        price_last=price,
        bid1=price * 0.999,
        ask1=price * 1.001,
        is_perp_only=spot_delta is None,
        comp_count=comp_count,
        range_high=None,
        range_low=None,
        range_mid=None,
        rvol_15m=rvol,
        vol_z_15m=3.5 if rvol >= 3.0 else 1.0,
        eff_ratio=0.5,
        upper_wick=0.1,
        oi_coin=1_000_000.0,
        oi_usd=1_000_000.0 * price,
        oi_chg_15m=oi_15m,
        oi_chg_1h=oi_1h,
        oi_chg_4h=oi_1h,
        funding_raw=funding_8h,
        funding_8h_norm=funding_8h,
        funding_interval_h=8.0,
        funding_window_tag="NORMAL",
        sec_to_funding=3600,
        perp_norm_delta_15m=perp_delta,
        spot_norm_delta_15m=spot_delta,
        liq_short_5m_usd=0.0,
        liq_long_5m_usd=0.0,
        top_pos_ls_ratio=1.0,
        global_acc_ls_ratio=1.0,
        spread_bps=5.0,
        obi_20=0.1,
        lvi_bid=1.0,
        last_closed_15m=bar,
        piv_low=base_low * 1.02,
        piv_high=price * 1.02,
        impulse_24h=impulse,
        adv_24h=20_000_000.0,
        oi_to_adv_24h=0.25,
    )


def test_early_ignition_triggers_between_5_and_25_pct():
    engine = PumpDumpEngine(PumpDumpConfig())
    ts = 1_796_450_000_000
    sig = engine.evaluate_features("TESTUSDT", ts, _feat(
        "TESTUSDT", ts, price=1.12, base_low=1.00, rvol=3.5, oi_15m=2.2, perp_delta=0.3, spot_delta=0.2,
    ))
    assert sig is not None
    assert sig.signal_type == "EARLY_IGNITION"
    assert sig.direction == "LONG"
    assert sig.send_to_telegram is True
    card = render_pump_dump_card(sig)
    assert "Старт разгона" in card
    assert "без поддержки" not in card


def test_meme_case_triggers_squeeze_warning_without_contradiction_label():
    engine = PumpDumpEngine(PumpDumpConfig())
    ts = 1_796_457_600_000
    # First enter EXPANSION
    engine.evaluate_features("MEMEUSDT", ts, _feat(
        "MEMEUSDT", ts, price=0.0004321, base_low=0.0003145, rvol=16.39,
        oi_15m=5.66, funding_8h=-0.05057, perp_delta=0.35, spot_delta=0.10,
    ))
    # Next bar still >25%, negative funding <= -0.3%, OI >= 0 -> SQUEEZE_WARNING
    sig = engine.evaluate_features("MEMEUSDT", ts + 900_000, _feat(
        "MEMEUSDT", ts + 900_000, price=0.0004600, base_low=0.0003145, rvol=10.0,
        oi_15m=2.5, funding_8h=-0.04392, perp_delta=0.25, spot_delta=0.05,
    ))
    assert sig is not None
    assert sig.signal_type == "SQUEEZE_WARNING"
    assert sig.send_to_telegram is True
    card = render_pump_dump_card(sig, engine.states["MEMEUSDT"])
    assert "не шортить до расчёта фандинга и разворота OI/CVD" in card
    assert "без поддержки OI/спота" not in card


def test_koma_cooled_down_shakeout_is_filtered_by_low_rvol():
    engine = PumpDumpEngine(PumpDumpConfig())
    ts = 1_796_458_500_000
    # Seed state in EXPANSION with high impulse_high
    engine.evaluate_features("KOMAUSDT", ts, _feat(
        "KOMAUSDT", ts, price=0.0095, base_low=0.00577, rvol=5.0,
        oi_15m=2.0, funding_8h=-0.0011, perp_delta=0.25, spot_delta=0.10,
    ))
    st = engine.states["KOMAUSDT"]
    st.impulse_high = 0.010663
    st.last_protected_hl = 0.0075
    st.imp_vwap = 0.0082
    # Cooled down: rvol=0.94 (< 1.5), oi_15m=0.01 (< 0.5) -> must NOT emit SHAKEOUT_CONTINUATION
    sig = engine.evaluate_features("KOMAUSDT", ts + 900_000, _feat(
        "KOMAUSDT", ts + 900_000, price=0.007869, base_low=0.00577, rvol=0.94,
        oi_15m=0.01, funding_8h=-0.0011, perp_delta=-0.05, spot_delta=-0.02,
    ))
    assert sig is None


def test_pump_exhaustion_triggers_on_oi_drop_and_negative_cvd():
    engine = PumpDumpEngine(PumpDumpConfig())
    ts = 1_796_460_000_000
    engine.evaluate_features("EXHAUSTUSDT", ts, _feat(
        "EXHAUSTUSDT", ts, price=1.35, base_low=1.00, rvol=4.0,
        oi_15m=3.0, funding_8h=-0.001, perp_delta=0.3, spot_delta=0.2,
    ))
    sig = engine.evaluate_features("EXHAUSTUSDT", ts + 900_000, _feat(
        "EXHAUSTUSDT", ts + 900_000, price=1.32, base_low=1.00, rvol=2.1,
        oi_15m=-1.2, funding_8h=-0.001, perp_delta=-0.25, spot_delta=-0.15,
    ))
    assert sig is not None
    assert sig.signal_type == "PUMP_EXHAUSTION"
    assert sig.direction == "SHORT"
    assert sig.send_to_telegram is True
    card = render_pump_dump_card(sig)
    assert "Топливо сквиза выдыхается" in card


def test_perp_only_evaa_early_ignition_and_exhaustion():
    engine = PumpDumpEngine(PumpDumpConfig())
    ts = 1_796_465_000_000
    # Perp-only (spot_delta=None) should still trigger EARLY_IGNITION via perp_delta + OI + RVOL
    sig_ign = engine.evaluate_features("EVAAUSDT", ts, _feat(
        "EVAAUSDT", ts, price=1.10, base_low=1.00, rvol=3.4,
        oi_15m=2.0, funding_8h=-0.0005, perp_delta=0.25, spot_delta=None,
    ))
    assert sig_ign is not None
    assert sig_ign.signal_type == "EARLY_IGNITION"
    assert sig_ign.is_perp_only is True

    # Next: >25% move, then OI drops and perp_delta turns negative (spot_delta=None) -> PUMP_EXHAUSTION
    engine.states["EVAAUSDT"].impulse_high = 1.35
    sig_exh = engine.evaluate_features("EVAAUSDT", ts + 900_000, _feat(
        "EVAAUSDT", ts + 900_000, price=1.30, base_low=1.00, rvol=2.0,
        oi_15m=-1.0, funding_8h=-0.0005, perp_delta=-0.20, spot_delta=None,
    ))
    assert sig_exh is not None
    assert sig_exh.signal_type == "PUMP_EXHAUSTION"
    assert sig_exh.direction == "SHORT"
