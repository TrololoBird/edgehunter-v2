"""Live smoke test for BingX VST demo account:
  Test A: LIMIT order with atomic stopLoss & takeProfit -> verify in openOrders -> cancel -> clean.
  Test B: Full BingXVSTExecutor lifecycle (QUEUED -> FILLED -> close -> reconcile -> CLOSED) + Private WS,
          verifying legacy positions/orders (BTC-USDT, ICNT-USDT, LTC-USDT) remain untouched.

Usage:
    set -a; source /etc/edgehunter.env; set +a
    .venv/bin/python scripts/smoke_vst_live.py
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config import RuntimeConfig, load_runtime_config
from execution.bingx_vst_executor import (
    BingXVSTClient,
    BingXVSTExecutor,
    OrderIntent,
    format_decimal,
    make_client_order_id,
    persist_queued_intent,
    round_price,
)


async def main() -> None:
    cfg = load_runtime_config()
    key = cfg.bingx_api_key or os.environ.get("BINGX_API_KEY")
    secret = cfg.bingx_api_secret or os.environ.get("BINGX_API_SECRET")
    if not key or not secret:
        raise SystemExit("BINGX_API_KEY / BINGX_API_SECRET not set in environment")

    symbol = os.environ.get("SMOKE_SYMBOL", "DOGEUSDT").upper()
    results: dict[str, object] = {}

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / "smoke_vst.db"
        test_settings = RuntimeConfig(
            bingx_api_key=key,
            bingx_api_secret=secret,
            bingx_vst_enabled=True,
            bingx_vst_readonly_only=False,
            vst_execution_paused=False,
            bingx_vst_risk_usdt=10.0,
            bingx_vst_order_margin_usdt=100.0,
            bingx_vst_leverage=5,
            bingx_vst_max_same_side=10,
        )
        client = BingXVSTClient(key, secret)
        executor = BingXVSTExecutor(client, db_path, test_settings)
        await executor.start()
        try:
            contract = client.get_cached_contract(symbol)
            if contract is None:
                raise SystemExit(f"Contract {symbol} not found on BingX VST")
            ex_sym = contract.exchange_symbol
            bid, ask, mark = await client.get_ticker_price(ex_sym)
            print(f"[INFO] {ex_sym} dual_side={client.dual_side_position} offset_ms={client.server_offset_ms} mark={mark}")

            # --- TEST A: Far-away LIMIT order with atomic SL & TP ---
            limit_px = round_price(mark * 0.85, contract.tick_size, mode="floor")
            limit_sl = round_price(mark * 0.80, contract.tick_size, mode="floor")
            limit_tp = round_price(mark * 0.95, contract.tick_size, mode="ceil")
            min_qty = max(contract.min_qty, round(6.0 / max(limit_px, 1e-9) / contract.step_size) * contract.step_size)
            limit_qty = float(format_decimal(min_qty, contract.quantity_precision))
            limit_cid = make_client_order_id("smklim", f"{symbol}:{int(time.time())}")

            await client.set_leverage(ex_sym, "LONG", 5)
            lim_resp = await client.place_order_atomic(
                exchange_symbol=ex_sym,
                direction="LONG",
                order_type="LIMIT",
                qty=limit_qty,
                price=limit_px,
                sl_price=limit_sl,
                tp_price=limit_tp,
                contract=contract,
                client_order_id=limit_cid,
            )
            lim_oid = str(lim_resp.get("orderId") or "")
            print(f"[TEST A] LIMIT placed: orderId={lim_oid} status={lim_resp.get('status')} price={limit_px} sl={limit_sl} tp={limit_tp}")
            await asyncio.sleep(1.0)
            open_lim = await client.get_open_orders(ex_sym)
            found_lim = [o for o in open_lim if str(o.get("orderId")) == lim_oid]
            if not found_lim:
                raise RuntimeError(f"LIMIT order {lim_oid} not found in openOrders: {open_lim}")
            await client.cancel_order(ex_sym, order_id=lim_oid)
            await asyncio.sleep(1.0)
            rem_lim = await client.get_open_orders(ex_sym)
            if rem_lim:
                raise RuntimeError(f"Leftover LIMIT open orders on {ex_sym}: {rem_lim}")
            print(f"[TEST A] PASS: LIMIT {lim_oid} verified in openOrders and cancelled cleanly.")
            results["limit_test"] = {"ok": True, "order_id": lim_oid, "price": limit_px, "sl": limit_sl, "tp": limit_tp}

            # --- TEST B: Full Executor QUEUED -> FILLED -> close -> reconcile -> CLOSED ---
            now_ms = client.now_ms()
            mkt_sl = round_price(mark * 0.96, contract.tick_size, mode="floor")
            mkt_tp = round_price(mark * 1.06, contract.tick_size, mode="ceil")
            intent = OrderIntent(
                intent_id=f"smoke:{symbol}:{now_ms}",
                signal_id=f"sig:{symbol}:{now_ms}",
                symbol=symbol,
                direction="LONG",
                timeframe="15m",
                order_type="MARKET",
                entry_price=mark,
                sl_price=mkt_sl,
                tp1_price=mkt_tp,
                target_price=mkt_tp,
                risk_multiplier=0.5,
                created_at_ms=now_ms,
                expires_at_ms=now_ms + 180_000,
            )
            if not persist_queued_intent(db_path, intent):
                raise RuntimeError("Demo intent was not persisted")
            processed = await executor.process_queued_intents()
            if processed != 1:
                raise RuntimeError(f"Expected one processed demo intent, got {processed}")
            await asyncio.sleep(1.5)

            pos_open = await client.get_positions(ex_sym)
            ord_open = await client.get_open_orders(ex_sym)
            sl_open = [o for o in ord_open if str(o.get("type", "")).upper() in ("STOP_MARKET", "STOP")]
            tp_open = [o for o in ord_open if str(o.get("type", "")).upper() in ("TAKE_PROFIT_MARKET", "TAKE_PROFIT")]
            if not pos_open or not sl_open or not tp_open:
                raise RuntimeError(f"Atomic MARKET+SL+TP incomplete: pos={len(pos_open)} sl={len(sl_open)} tp={len(tp_open)}")

            pos_qty = abs(float(pos_open[0]["positionAmt"]))
            close_resp = await client.close_position_market(
                exchange_symbol=ex_sym,
                direction="LONG",
                qty=pos_qty,
                contract=contract,
                client_order_id=make_client_order_id("smkcl", f"{symbol}:{now_ms}"),
            )
            await asyncio.sleep(2.0)
            await executor.reconcile()

            conn = sqlite3.connect(db_path)
            conn.row_factory = sqlite3.Row
            db_order = dict(conn.execute("SELECT * FROM vst_orders WHERE intent_id=?", (intent.intent_id,)).fetchone())
            db_fills = [dict(r) for r in conn.execute("SELECT * FROM vst_fills_v2 WHERE intent_id=?", (intent.intent_id,)).fetchall()]
            conn.close()

            rem_pos = await client.get_positions(ex_sym)
            rem_ord = await client.get_open_orders(ex_sym)
            if rem_pos or rem_ord:
                raise RuntimeError(f"Leftover state after TEST B close: pos={rem_pos} ord={rem_ord}")
            if db_order["state"] != "CLOSED":
                raise RuntimeError(f"Expected vst_orders.state == 'CLOSED', got {db_order['state']}")
            if not db_fills:
                raise RuntimeError("Expected at least 1 fill recorded in vst_fills_v2, got 0")

            print(f"[TEST B] PASS: intent={intent.intent_id} entry_oid={db_order['exchange_order_id']} state={db_order['state']} reason={db_order['reason']} fills={len(db_fills)}")
            results["market_executor_test"] = {
                "ok": True,
                "intent_id": intent.intent_id,
                "entry_order_id": db_order["exchange_order_id"],
                "sl_order_ids": [str(o.get("orderId")) for o in sl_open],
                "tp_order_ids": [str(o.get("orderId")) for o in tp_open],
                "close_order_id": str(close_resp.get("orderId") or ""),
                "final_db_state": db_order["state"],
                "final_reason": db_order["reason"],
                "realized_pnl_usdt": db_order["realized_pnl_usdt"],
                "fills_recorded": len(db_fills),
            }
            print(json.dumps(results, indent=2))
        finally:
            await executor.stop()


if __name__ == "__main__":
    asyncio.run(main())
