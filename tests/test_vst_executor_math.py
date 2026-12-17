"""Pure unit tests for BingXVSTExecutor math: sizing, rounding, FSM, host invariant, fill dedup."""

from __future__ import annotations

import pytest

from execution.bingx_vst_executor import (
    ContractSpec,
    OrderState,
    assert_vst_rest_url,
    assert_vst_ws_url,
    close_side_for_direction,
    compute_order_sizing,
    fill_dedup_key,
    infer_close_reason,
    resolve_position_direction,
    round_price,
    round_qty,
    validate_order_transition,
)


def _btc_contract() -> ContractSpec:
    return ContractSpec(
        symbol="BTCUSDT",
        exchange_symbol="BTC-USDT",
        tick_size=0.1,
        step_size=0.001,
        min_qty=0.001,
        price_precision=1,
        quantity_precision=3,
    )


def test_vst_host_invariant() -> None:
    assert_vst_rest_url("https://open-api-vst.bingx.com/openApi/swap/v2/trade/order")
    assert_vst_ws_url("wss://vst-open-api-ws.bingx.com/swap-market?listenKey=abc")
    for bad in ("https://open-api.bingx.com", "http://open-api-vst.bingx.com", "https://open-api-vst.bingx.com.evil.com"):
        with pytest.raises(ValueError):
            assert_vst_rest_url(bad)
    with pytest.raises(ValueError):
        assert_vst_ws_url("wss://open-api-ws.bingx.com/swap-market")


def test_price_and_qty_rounding() -> None:
    assert round_price(100.14, 0.1, mode="floor") == pytest.approx(100.1)
    assert round_price(100.14, 0.1, mode="ceil") == pytest.approx(100.2)
    assert round_price(100.16, 0.1, mode="nearest") == pytest.approx(100.2)
    assert round_qty(0.1239, 0.001) == pytest.approx(0.123)


def test_sizing_forbids_zero_risk_usdt() -> None:
    with pytest.raises(ValueError, match="risk_usdt must be > 0"):
        compute_order_sizing(
            direction="LONG", entry_price=50000.0, sl_price=49500.0, tp1_price=51500.0,
            risk_usdt=0.0, contract=_btc_contract(),
        )


def test_sizing_includes_cost_pct_and_risk_multiplier() -> None:
    contract = _btc_contract()
    full = compute_order_sizing(
        direction="LONG", entry_price=50000.0, sl_price=49500.0, tp1_price=51500.0,
        risk_usdt=10.0, risk_multiplier=1.0, contract=contract,
        taker_fee_pct=0.0005, spread_pct=0.0004, is_market=True,
    )
    # cost_pct = 0.0014 -> effective_stop_dist = 500 + 50000*0.0014 = 570
    # raw_qty = 10 / 570 = 0.017543... -> floored to 0.017
    assert full.effective_stop_dist == pytest.approx(570.0)
    assert full.qty == pytest.approx(0.017)

    half = compute_order_sizing(
        direction="LONG", entry_price=50000.0, sl_price=49500.0, tp1_price=51500.0,
        risk_usdt=10.0, risk_multiplier=0.5, contract=contract,
        taker_fee_pct=0.0005, spread_pct=0.0004, is_market=True,
    )
    assert half.qty == pytest.approx(0.008)
    assert half.effective_risk_usdt == pytest.approx(5.0)


def test_sizing_short_geometry_and_min_qty() -> None:
    contract = _btc_contract()
    short = compute_order_sizing(
        direction="SHORT", entry_price=50000.0, sl_price=50500.0, tp1_price=48500.0,
        risk_usdt=10.0, contract=contract,
    )
    assert short.sl_price > short.entry_price > short.tp1_price
    assert short.qty >= contract.min_qty

    with pytest.raises(ValueError, match="below min_qty"):
        compute_order_sizing(
            direction="SHORT", entry_price=50000.0, sl_price=65000.0, tp1_price=40000.0,
            risk_usdt=1.0, contract=contract,
        )


def test_order_fsm_transitions() -> None:
    validate_order_transition(OrderState.QUEUED, OrderState.SUBMITTED)
    validate_order_transition(OrderState.QUEUED, OrderState.EXPIRED)
    validate_order_transition(OrderState.PENDING_SUBMIT, OrderState.SUBMITTED)
    validate_order_transition(OrderState.SUBMITTED, OrderState.WORKING)
    validate_order_transition(OrderState.WORKING, OrderState.FILLED)
    validate_order_transition(OrderState.FILLED, OrderState.CLOSED)
    validate_order_transition(OrderState.FILLED, OrderState.EMERGENCY_CLOSED)
    with pytest.raises(ValueError):
        validate_order_transition(OrderState.CLOSED, OrderState.WORKING)
    with pytest.raises(ValueError):
        validate_order_transition(OrderState.REJECTED, OrderState.FILLED)


def test_one_way_both_direction_and_close_side() -> None:
    # One-way BOTH with positive amt -> LONG -> close SELL
    d_long = resolve_position_direction({"positionSide": "BOTH", "positionAmt": "15.5"})
    assert d_long == "LONG"
    assert close_side_for_direction(d_long) == "SELL"

    # One-way BOTH with negative amt -> SHORT -> close BUY
    d_short = resolve_position_direction({"positionSide": "BOTH", "positionAmt": "-15.5"})
    assert d_short == "SHORT"
    assert close_side_for_direction(d_short) == "BUY"

    # Managed order direction takes precedence over BOTH
    d_managed = resolve_position_direction({"positionSide": "BOTH", "positionAmt": "10"}, {"direction": "SHORT"})
    assert d_managed == "SHORT"
    assert close_side_for_direction(d_managed) == "BUY"


def test_infer_close_reason_sl_tp_and_fallback() -> None:
    assert infer_close_reason(direction="LONG", sl_price=95.0, tp1_price=110.0, close_order_type="STOP_MARKET") == "VST_EXIT_SL"
    assert infer_close_reason(direction="LONG", sl_price=95.0, tp1_price=110.0, close_order_type="TAKE_PROFIT_MARKET") == "VST_EXIT_TP"
    assert infer_close_reason(direction="SHORT", sl_price=105.0, tp1_price=90.0, close_price=105.1) == "VST_EXIT_SL"
    assert infer_close_reason(direction="SHORT", sl_price=105.0, tp1_price=90.0, close_price=89.9) == "VST_EXIT_TP"
    assert infer_close_reason(direction="LONG", sl_price=95.0, tp1_price=110.0, close_price=102.0) == "VST_EXIT_CLOSED"


def test_fill_dedup_key_deterministic() -> None:
    k1 = fill_dedup_key(order_id="123", fill_ts_ms=1700000000000, price=5.806, qty=39.0, side="SELL")
    k2 = fill_dedup_key(order_id="123", fill_ts_ms=1700000000000, price=5.806, qty=39.0, side="sell")
    assert k1 == k2
    k3 = fill_dedup_key(order_id="123", fill_ts_ms=1700000000000, price=5.806, qty=39.0, side="SELL", trade_id="t99")
    assert k3 == "tid:t99"
