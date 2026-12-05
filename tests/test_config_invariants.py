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
    assert 0 < cfg.early_ignition_min_pct < cfg.early_ignition_max_pct
    assert cfg.early_ignition_max_pct <= cfg.squeeze_warning_min_pct
    assert cfg.min_pump_pct < cfg.late_overextended_pct
    assert cfg.pump_exhaustion_min_pct >= cfg.early_ignition_max_pct
    assert cfg.early_ignition_rvol_min >= cfg.min_active_rvol > 1.0
    assert cfg.squeeze_warning_funding_8h_max < 0
    assert cfg.pump_exhaustion_oi_15m_max < 0
    assert 12 <= cfg.bleed_timeout_hours <= 24
    assert min(
        cfg.cooldown_compression_ms,
        cfg.cooldown_ignition_ms,
        cfg.cooldown_shakeout_ms,
        cfg.cooldown_climax_ms,
        cfg.cooldown_squeeze_ms,
        cfg.cooldown_exhaustion_ms,
        cfg.cooldown_dump_ms,
    ) > 0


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
