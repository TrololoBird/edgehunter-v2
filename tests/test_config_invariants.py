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
    assert SIGNAL_LOGIC_VERSION == 26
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


def test_broken_toml_fails_and_missing_file_uses_defaults(tmp_path):
    import tomllib
    import pytest
    from config import load_runtime_config

    path = tmp_path / "local.toml"
    assert load_runtime_config(environ={}, config_path=path).vst_execution_paused
    path.write_text("[v2\n")
    with pytest.raises(tomllib.TOMLDecodeError):
        load_runtime_config(environ={}, config_path=path)


def test_runtime_exact_requirements_match_constraints():
    from pathlib import Path
    import re
    import json
    from importlib.metadata import distribution, version
    from urllib.parse import urldefrag

    root = Path(__file__).resolve().parents[1]

    def exact(path):
        pins = {}
        for line in path.read_text().splitlines():
            match = re.match(r"\s*([\w.-]+)==([^\s;#]+)", line)
            if match:
                name, pin = match.groups()
                pins[re.sub(r"[-_.]+", "-", name).lower()] = pin
        return pins

    requirements = exact(root / "requirements.txt")
    constraints = exact(root / "constraints.txt")
    assert not {name for name in requirements.keys() & constraints if requirements[name] != constraints[name]}
    assert constraints["ccxt"] == version("ccxt")
    assert requirements["meteorjson"] == version("meteorjson")
    source_pins = [
        line.split(" @ ", 1)[1] for line in (root / "requirements.txt").read_text().splitlines()
        if line.startswith("ccxt @ ")
    ]
    assert len(source_pins) == 1
    url, fragment = urldefrag(source_pins[0])
    assert re.fullmatch(r"https://github\.com/ccxt/ccxt/archive/[0-9a-f]{40}\.tar\.gz", url)
    assert re.fullmatch(r"sha256=[0-9a-f]{64}", fragment)
    provenance = json.loads(distribution("ccxt").read_text("direct_url.json"))
    assert provenance["url"] == url
    # pip records the archive hash; uv may leave archive_info empty.
    installed_hash = provenance["archive_info"].get("hashes", {}).get("sha256")
    if installed_hash is not None:
        assert installed_hash == fragment.split("=", 1)[1]
