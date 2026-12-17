"""Live one-shot smoke test for BingX VST demo account (atomic SL/TP + Private WS + cleanup).

Usage:
    set -a; source /etc/edgehunter.env; set +a
    .venv/bin/python scripts/smoke_vst_live.py
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from config import load_runtime_config
from execution.bingx_vst_executor import (
    BingXVSTClient,
    BingXVSTPrivateWS,
    format_decimal,
    make_client_order_id,
    round_price,
)


async def main() -> None:
    cfg = load_runtime_config()
    key = cfg.bingx_api_key or os.environ.get("BINGX_API_KEY")
    secret = cfg.bingx_api_secret or os.environ.get("BINGX_API_SECRET")
    if not key or not secret:
        raise SystemExit("BINGX_API_KEY / BINGX_API_SECRET not set in environment")

    symbol = os.environ.get("SMOKE_SYMBOL", "DOGEUSDT").upper()
    ws_events: list[dict] = []
    ws_order_seen = asyncio.Event()

    async with BingXVSTClient(key, secret) as client:
        offset_ms = await client.sync_server_time()
        print(f"[1] Server time synced: offset_ms={offset_ms}")

        dual = await client.detect_position_mode()
        print(f"[2] Position mode: dual_side={dual}")

        balance = await client.get_balance()
        print(f"[3] VST Balance: equity={balance.get('equity')} availableMargin={balance.get('availableMargin')}")

        contracts = await client.refresh_contracts()
        contract = contracts.get(symbol)
        if contract is None:
            raise SystemExit(f"Contract {symbol} not found on BingX VST")
        ex_sym = contract.exchange_symbol
        bid, ask, mark = await client.get_ticker_price(ex_sym)
        print(f"[4] Contract {ex_sym}: tick={contract.tick_size} step={contract.step_size} minQty={contract.min_qty} bid={bid} ask={ask} mark={mark}")

        # Pick minimal executable qty (~$5-$10 notional)
        min_notional_qty = max(contract.min_qty, round(6.0 / max(mark, 1e-9) / contract.step_size) * contract.step_size)
        qty = float(format_decimal(min_notional_qty, contract.quantity_precision))
        sl_price = round_price(mark * 0.96, contract.tick_size, mode="floor")
        tp_price = round_price(mark * 1.06, contract.tick_size, mode="ceil")

        # Start Private WS before placing order
        def on_order(ev: dict) -> None:
            ws_events.append(ev)
            o = ev.get("o") or {}
            print(f"[WS] ORDER_TRADE_UPDATE: symbol={o.get('s')} orderId={o.get('i')} type={o.get('o')} status={o.get('X')} qty={o.get('z')} avgPx={o.get('ap')}")
            if str(o.get("s", "")).upper() == ex_sym:
                ws_order_seen.set()

        pws = BingXVSTPrivateWS(client, on_order_update=on_order)
        ws_task = asyncio.create_task(pws.run())
        for _ in range(40):
            if pws.connected:
                break
            await asyncio.sleep(0.25)
        print(f"[5] Private WS connected={pws.connected}")

        try:
            await client.set_leverage(ex_sym, "LONG", 5)
            cid = make_client_order_id("smoke", f"{symbol}:{int(time.time())}")
            print(f"[6] Placing atomic MARKET LONG {ex_sym} qty={qty} sl={sl_price} tp={tp_price} cid={cid}...")
            order_resp = await client.place_order_atomic(
                exchange_symbol=ex_sym,
                direction="LONG",
                order_type="MARKET",
                qty=qty,
                price=None,
                sl_price=sl_price,
                tp_price=tp_price,
                contract=contract,
                client_order_id=cid,
            )
            entry_oid = str(order_resp.get("orderId") or "")
            print(f"[7] Entry order response: orderId={entry_oid} status={order_resp.get('status')} avgPrice={order_resp.get('avgPrice')} executedQty={order_resp.get('executedQty')}")

            try:
                await asyncio.wait_for(ws_order_seen.wait(), timeout=8.0)
            except TimeoutError:
                print("[WARN] Timed out waiting for WS ORDER_TRADE_UPDATE")

            await asyncio.sleep(1.5)
            positions = await client.get_positions(ex_sym)
            open_orders = await client.get_open_orders(ex_sym)
            sl_orders = [o for o in open_orders if str(o.get("type", "")).upper() in ("STOP_MARKET", "STOP")]
            tp_orders = [o for o in open_orders if str(o.get("type", "")).upper() in ("TAKE_PROFIT_MARKET", "TAKE_PROFIT")]
            print(f"[8] REST confirm: positions={len(positions)} open_orders={len(open_orders)} sl_orders={len(sl_orders)} tp_orders={len(tp_orders)}")
            for o in open_orders:
                print(f"    open order: orderId={o.get('orderId')} type={o.get('type')} side={o.get('side')} stopPrice={o.get('stopPrice')} qty={o.get('origQty')}")

            if not positions:
                raise RuntimeError("Position was NOT opened on BingX VST!")
            if not sl_orders:
                raise RuntimeError("Atomic STOP_MARKET was NOT created on BingX VST!")
            if not tp_orders:
                raise RuntimeError("Atomic TAKE_PROFIT_MARKET was NOT created on BingX VST!")

            # Close position and verify zero orphan orders
            pos_qty = abs(float(positions[0].get("positionAmt") or qty))
            close_cid = make_client_order_id("smkcl", f"{symbol}:{int(time.time())}")
            close_resp = await client.close_position_market(
                exchange_symbol=ex_sym,
                direction="LONG",
                qty=pos_qty,
                contract=contract,
                client_order_id=close_cid,
            )
            print(f"[9] Closed position: orderId={close_resp.get('orderId')} status={close_resp.get('status')} avgPrice={close_resp.get('avgPrice')}")
            await asyncio.sleep(1.5)
            await client.cancel_all_open_orders(ex_sym)
            await asyncio.sleep(1.0)
            rem_pos = await client.get_positions(ex_sym)
            rem_ord = await client.get_open_orders(ex_sym)
            print(f"[10] Post-close check: remaining_positions={len(rem_pos)} remaining_open_orders={len(rem_ord)}")
            if rem_pos or rem_ord:
                raise RuntimeError(f"Leftover state after close: pos={rem_pos} ord={rem_ord}")
            print(json.dumps({
                "ok": True,
                "symbol": ex_sym,
                "entry_order_id": entry_oid,
                "sl_order_ids": [str(o.get("orderId")) for o in sl_orders],
                "tp_order_ids": [str(o.get("orderId")) for o in tp_orders],
                "close_order_id": str(close_resp.get("orderId") or ""),
                "ws_events_count": len(ws_events),
                "server_offset_ms": offset_ms,
            }, indent=2))
        finally:
            pws.stop()
            ws_task.cancel()
            await asyncio.gather(ws_task, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())
