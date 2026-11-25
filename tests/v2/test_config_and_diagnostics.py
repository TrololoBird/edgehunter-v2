from __future__ import annotations

from v2.config import load_runtime_config
from v2.data.external_feeds import _parse_farside_flows, _parse_yahoo_price
from v2.strategies.diagnostics import StrategyRejectDiagnostics


def test_runtime_config_reads_integrations_without_loading_legacy_ml_flags(tmp_path) -> None:
    config_path = tmp_path / "config.local.toml"
    config_path.write_text(
        "[notify]\ngroup_chat_id = '-100123'\ntopic_briefing = 31\ntopic_signals = 32\n"
        "[v2.external_feeds.macro_endpoints]\nUS10Y = 'https://example.test/yield'\n"
        "[ml]\ntrade_enabled = true\n",
        encoding="utf-8",
    )
    settings = load_runtime_config(
        environ={"TELEGRAM_BOT_TOKEN": "test-token", "BINGX_API_KEY": "test-key",
                 "BINGX_API_SECRET": "test-secret"},
        config_path=config_path,
    )
    assert settings.telegram_token == "test-token"
    assert settings.telegram_chat_id == "-100123"
    assert settings.telegram_topic_ids["Коллы дня"] == 31
    assert settings.telegram_topic_ids["Скальп"] == 32
    assert settings.macro_endpoints == {"US10Y": "https://example.test/yield"}
    assert settings.bingx_dry_run is False
    assert "test-token" not in repr(settings) and "test-secret" not in repr(settings)


def test_reject_summary_counts_degraded_fields_by_field_and_strategy() -> None:
    diagnostics = StrategyRejectDiagnostics(window_ms=60_000)
    diagnostics.record(
        10_000,
        {"TREND_BREAKOUT": {"DATA_DEGRADED": 2},
         "PATTERN_EXPANSION": {"DATA_DEGRADED": 1}},
        {"TREND_BREAKOUT": {"fresh_counter_sfp_4h": 2},
         "PATTERN_EXPANSION": {"pattern_type": 1, "pattern_boundary": 1}},
    )
    result = diagnostics.snapshot(as_of_ms=10_000)
    degraded = result["degraded_fields"]
    assert degraded["total"] == 4
    assert degraded["by_field"] == {
        "pattern_boundary": 1, "pattern_type": 1, "fresh_counter_sfp_4h": 2,
    }
    assert degraded["by_strategy"]["TREND_BREAKOUT"] == {"fresh_counter_sfp_4h": 2}


def test_macro_parsers_keep_percent_yield_and_latest_dated_etf_flow() -> None:
    payload = {"chart": {"result": [{"meta": {"regularMarketPrice": 4.848}}]}}
    assert _parse_yahoo_price("US10Y", payload) == 4.848

    html = """
    <table>
      <tr><th>Date</th><th>Net Flow</th><th>Total</th></tr>
      <tr><td>24 Nov 2026</td><td>50</td><td>120</td></tr>
      <tr><td>25 Nov 2026</td><td>-12.5</td><td>-12.5</td></tr>
      <tr><td>Total</td><td>37.5</td><td>52110</td></tr>
    </table>
    """
    assert _parse_farside_flows(html) == {"date": "25 Nov 2026", "net_flow_usd_m": -12.5}
