import asyncio

from config import RuntimeConfig, load_runtime_config
from delivery.course_card import render_course_card
from execution.bingx_vst_adapter import BingXVSTAdapter


def test_pause_default_opt_in_and_readonly_veto(tmp_path):
    path = tmp_path / "runtime.toml"
    assert load_runtime_config(environ={}, config_path=path).vst_mode == "paused"
    env = {"EDGEHUNTER_VST_EXECUTION_PAUSED": "false"}
    assert load_runtime_config(environ=env, config_path=path).vst_mode == "active"
    path.write_text("[bingx_vst]\nexecution_paused = false\nreadonly_only = true\n")
    assert load_runtime_config(environ={}, config_path=path).vst_mode == "paused"


def test_paused_adapter_does_not_call_account_or_order_methods():
    status = {"submission_enabled": True}
    adapter = BingXVSTAdapter(object(), object(), RuntimeConfig(), status, signal_data_complete=lambda _: True)
    asyncio.run(adapter.step(0))
    assert status["submission_enabled"] is False


def test_course_card_labels_paused_execution_even_with_configured_risk():
    card = render_course_card({"signal_id": "v25:test", "symbol": "BTCUSDT", "direction": "LONG"}, vst_mode="paused", vst_risk_usdt=10)
    assert "Модель · авто-VST на паузе" in card
    assert "Риск VST" not in card
