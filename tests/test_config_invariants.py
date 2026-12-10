"""Deterministic unit tests for configuration and strategy threshold invariants."""

from __future__ import annotations

from engine.detectors.macro_rebound import MacroReboundConfig
from engine.detectors.pump_dump import PumpDumpConfig
from strategies.course import (
    ENTRY_DIST_ATR_LIMIT,
    MAX_STOP_ATR_BY_TF,
    MAX_STOP_PCT,
    MIN_STOP_ATR,
    MIN_STOP_PCT,
    SIGNAL_LOGIC_VERSION,
    TARGET_NET_R,
    TP2_MAX_FRACTION,
    TRADE_TFS,
)


def test_pump_dump_config_invariants():
    cfg = PumpDumpConfig()
    assert cfg.bse_min_pump_pct >= 15.0
    assert cfg.bse_min_pump_atr_1h >= 4.0
    assert cfg.bse_vol_1h_sma24_mult >= 4.0
    assert cfg.bse_funding_veto < 0
    assert cfg.bse_obi_entry_max < 0 < cfg.bse_obi_emergency_exit
    assert 0 < cfg.bse_sl_min_atr_mult < cfg.bse_sl_max_atr_mult
    assert 0 < cfg.bse_cond_time_stop_min < cfg.bse_hard_time_stop_min
    assert cfg.bse_tp_r >= 2.0
    assert 12 <= cfg.bleed_timeout_hours <= 24
    assert min(cfg.cooldown_dump_ms, cfg.cooldown_bse_short_ms) > 0


def test_course_threshold_invariants():
    assert SIGNAL_LOGIC_VERSION >= 17
    assert TARGET_NET_R >= 2.0
    for tf in TRADE_TFS:
        assert 0 < MIN_STOP_ATR < MAX_STOP_ATR_BY_TF[tf]
        assert 0 < MIN_STOP_PCT[tf] < MAX_STOP_PCT[tf]
        assert ENTRY_DIST_ATR_LIMIT[tf] > 0
        assert TP2_MAX_FRACTION[tf] > MAX_STOP_PCT[tf]


def test_macro_rebound_config_invariants():
    cfg = MacroReboundConfig()
    assert 0 < cfg.reclaim_min < 1.0
    assert cfg.max_spread_bps > 0
    assert cfg.bounce_max_ms > 0
    for sym, pct in cfg.bounce_min_pct.items():
        assert pct > 0, f"invalid bounce_min_pct for {sym}"
