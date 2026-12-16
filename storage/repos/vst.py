"""SQLite vst repository operations."""

import asyncio
import hashlib
import json
import math
from typing import Any, Optional
from storage import trade_journal
from storage.repos.json_values import _finite_json
from strategies.course import SIGNAL_LOGIC_VERSION

_POSITION_FIELDS = ("symbol", "positionSide", "positionAmt", "avgPrice", "entryPrice")
_ORDER_FIELDS = ("orderId", "clientOrderId", "status", "price", "stopPrice", "origQty", "quantity", "executedQty")
_SNAPSHOT_HEARTBEAT_MS = 15 * 60_000
_SNAPSHOT_RETENTION_MS = 48 * 3_600_000


def _positive_number(value: Any) -> Optional[float]:
    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return number if math.isfinite(number) and number > 0 else None

def _canonical_vst_snapshot(*collections):
    return tuple("[" + ",".join(sorted(
        json.dumps(_finite_json(row), sort_keys=True, separators=(",", ":"), allow_nan=False) for row in rows
    )) + "]" for rows in collections)

def _snapshot_digest(positions, open_orders):
    documents = _canonical_vst_snapshot(
        [{key: row[key] for key in _POSITION_FIELDS if key in row} for row in positions],
        [{key: row[key] for key in _ORDER_FIELDS if key in row} for row in open_orders],
    )
    return hashlib.sha256(json.dumps(documents, separators=(",", ":")).encode()).digest()


class VstRepository:
    async def get_or_init_vst_watermark(self, now_ms: int) -> int:
        def write():
            with self._connection() as db:
                db.execute("""
                    INSERT OR IGNORE INTO service_state (key,value)
                    SELECT 'vst_fill_floor_ms',? WHERE NOT EXISTS (SELECT 1 FROM vst_demo_orders)
                      AND NOT EXISTS (SELECT 1 FROM vst_fills)
                      AND NOT EXISTS (SELECT 1 FROM service_state WHERE key='vst_watermark_ms')
                """, (str(now_ms),))
                db.execute("INSERT OR IGNORE INTO service_state VALUES ('vst_watermark_ms',?)", (str(now_ms),))
                return int(db.execute("SELECT value FROM service_state WHERE key='vst_watermark_ms'").fetchone()[0])
        return await self._run_write(write)

    async def vst_fill_floor(self) -> int:
        rows = await asyncio.to_thread(self._read_rows, "SELECT value FROM service_state WHERE key='vst_fill_floor_ms'")
        return int(rows[0][0]) if rows else 0

    async def vst_candidates(self, since_ms: int) -> list[dict[str, Any]]:
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT s.* FROM signals s WHERE s.state IN ('PENDING','IN_TRADE')
            AND s.logic_version=?
            AND MAX(s.formed_at_ms,COALESCE(CAST(SUBSTR(s.snapshot_ref,10) AS INTEGER),0))>=?
            AND s.entry_price>0 AND s.sl_price>0 AND s.tp1_price>0 AND s.tp2_price>0
            AND (s.setup_json IS NULL OR json_extract(s.setup_json,'$.context_snapshot.data_complete')=1)
            AND NOT EXISTS (SELECT 1 FROM working_trades w WHERE w.signal_id=s.signal_id AND w.source='bingx_vst')
            AND NOT EXISTS (SELECT 1 FROM vst_demo_orders v WHERE v.signal_id=s.signal_id)
            ORDER BY CASE WHEN json_extract(s.setup_json,'$.entry_mode')='next_open' THEN 0 ELSE 1 END,
                     s.formed_at_ms DESC LIMIT 30
        """, (SIGNAL_LOGIC_VERSION, since_ms))
        return [dict(row) for row in rows]

    async def active_vst_trades(self) -> list[dict[str, Any]]:
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT w.*,s.symbol,s.direction,s.setup_json,s.formed_at_ms,s.snapshot_ref,
                   s.entry_price,s.state AS signal_state
            FROM working_trades w JOIN signals s USING(signal_id)
            WHERE w.source='bingx_vst' AND w.execution_json IS NOT NULL
              AND w.state NOT IN ('CLOSED','NO_FILL_CLOSED','REJECTED')
            ORDER BY w.updated_at_ms,w.signal_id
        """)
        return [dict(row) for row in rows]

    async def reserve_vst_trade(
        self, signal_id: str, stamp: int, *, client_id: str, symbol: str, execution: dict,
    ) -> bool:
        def write():
            with self._connection() as db:
                changed = db.execute("""
                    INSERT INTO working_trades (signal_id,source,state,updated_at_ms,binance_ref_px,
                                                exchange_symbol,client_order_id,entry_order_status,
                                                position_status,execution_json)
                    SELECT signal_id,'bingx_vst','SUBMITTING',?,entry_price,?,?,'SUBMITTING','FLAT',?
                    FROM signals s WHERE signal_id=? AND state IN ('PENDING','IN_TRADE')
                    AND NOT EXISTS (
                        SELECT 1 FROM working_trades w WHERE w.source='bingx_vst' AND w.exchange_symbol=?
                        AND w.execution_json IS NOT NULL
                        AND w.state NOT IN ('CLOSED','NO_FILL_CLOSED','REJECTED')
                    ) ON CONFLICT(signal_id,source) DO NOTHING
                """, (stamp, symbol, client_id, json.dumps(execution), signal_id, symbol))
                if not changed.rowcount:
                    return False
                db.execute("""
                    INSERT INTO vst_demo_orders (signal_id,client_order_id,exchange_symbol,state,submission_json)
                    VALUES (?,?,?,'SUBMITTING',?)
                """, (signal_id, client_id, symbol, json.dumps(execution)))
                return True
        return await self._run_write(write)

    async def skip_vst_trade(
        self, signal_id: str, stamp: int, reason: str, *, client_id: str, symbol: str,
        mark_price: float | None = None, details: dict | None = None,
    ) -> None:
        def write():
            with self._connection() as db:
                changed = db.execute("""
                    INSERT INTO working_trades
                        (signal_id,source,state,updated_at_ms,closed_at_ms,reason,binance_ref_px,
                         position_status,entry_order_status,client_order_id,exchange_symbol)
                    SELECT signal_id,'bingx_vst','REJECTED',?,?,?,entry_price,'FLAT','REJECTED',?,?
                    FROM signals WHERE signal_id=?
                    ON CONFLICT(signal_id,source) DO NOTHING
                """, (stamp, stamp, reason, client_id, symbol, signal_id))
                if changed.rowcount:
                    db.execute("""
                        UPDATE signals SET vst_mark_price=COALESCE(?,vst_mark_price),
                            terminal_reason=CASE WHEN state IN ('PENDING','IN_TRADE') THEN terminal_reason ELSE ? END
                        WHERE signal_id=?
                    """, (mark_price, reason, signal_id))
                    state = "EXPIRED" if reason == "VST_ENTRY_WINDOW_EXPIRED" else "FAILED"
                    db.execute("""
                        INSERT INTO vst_demo_orders (signal_id,client_order_id,exchange_symbol,state,completion_json)
                        VALUES (?,?,?,?,?) ON CONFLICT(signal_id) DO NOTHING
                    """, (signal_id, client_id, symbol, state, json.dumps({"reason": reason, **(details or {})})))
                    trade_journal.write_events(db, signal_id, trade_journal.VST, (
                        {"kind": "NO_FILL_CLOSED", "event_ts_ms": stamp, "reason": reason, "details": details},
                    ))
        await self._run_write(write)

    @staticmethod
    def _vst_fill_owner(db, fill):
        return db.execute("""
            SELECT signal_id,is_entry FROM (
                SELECT d.signal_id,1 AS is_entry,0 AS priority FROM vst_demo_orders d
                    WHERE d.client_order_id=:client_id AND d.exchange_symbol=:symbol
                      AND (d.order_id=:order_id OR d.order_id IS NULL)
                UNION ALL
                SELECT w.signal_id,1,1 FROM working_trades w
                    WHERE w.source='bingx_vst' AND w.client_order_id=:client_id AND w.exchange_symbol=:symbol
                      AND (w.entry_order_id=:order_id OR w.entry_order_id IS NULL)
                UNION ALL
                SELECT d.signal_id,1,2 FROM vst_demo_orders d
                    WHERE d.order_id=:order_id AND d.exchange_symbol=:symbol
                UNION ALL
                SELECT w.signal_id,1,3 FROM working_trades w
                    WHERE w.source='bingx_vst' AND w.entry_order_id=:order_id AND w.exchange_symbol=:symbol
                UNION ALL
                SELECT w.signal_id,0,4 FROM working_trades w, json_each(w.execution_json,'$.legs') leg
                    WHERE w.source='bingx_vst' AND w.exchange_symbol=:symbol
                      AND (json_extract(leg.value,'$.order_id') IN (:order_id,:trigger_id)
                           OR json_extract(leg.value,'$.client_id')=:client_id
                           OR EXISTS (SELECT 1 FROM json_each(leg.value,'$.prior_ids')
                                      WHERE value IN (:order_id,:trigger_id)))
            ) ORDER BY priority LIMIT 1
        """, {"client_id": fill.get("client_order_id"), "order_id": fill["order_id"],
              "trigger_id": fill.get("trigger_order_id"), "symbol": fill["symbol"]}).fetchone()

    @staticmethod
    def _record_vst_entry_fill(db, signal_id: str, order_id: str, stamp: int) -> None:
        trade = db.execute("""
            SELECT w.*,s.direction FROM working_trades w JOIN signals s USING(signal_id)
            WHERE w.signal_id=? AND w.source='bingx_vst' AND w.execution_json IS NOT NULL
        """, (signal_id,)).fetchone()
        if trade is None:
            return
        fill = db.execute("""
            SELECT SUM(quantity) AS qty,SUM(price*quantity)/SUM(quantity) AS avg_px,SUM(fee_usdt) AS fee,
                   MIN(fill_ts_ms) AS first_at,MAX(fill_ts_ms) AS last_at
            FROM vst_fills WHERE signal_id=? AND order_id=?
        """, (signal_id, order_id)).fetchone()
        execution = json.loads(trade["execution_json"])
        request = execution["request"]
        expected = _positive_number(request.get("quantity"))
        filled = expected is not None and fill["qty"] >= expected * (1 - 1e-9)
        full_at = None
        if filled:
            full_at = db.execute("""
                SELECT MIN(fill_ts_ms) FROM (
                    SELECT fill_ts_ms,SUM(quantity) OVER (ORDER BY fill_ts_ms,fill_id) AS cum_qty
                    FROM vst_fills WHERE signal_id=? AND order_id=?
                ) WHERE cum_qty>=?
            """, (signal_id, order_id, expected * (1 - 1e-9))).fetchone()[0]
        db.execute("""
            UPDATE signals
            SET vst_first_fill_ms=MIN(COALESCE(vst_first_fill_ms,?),?),
                vst_full_fill_ms=COALESCE(?,vst_full_fill_ms),
                vst_avg_fill_price=?
            WHERE signal_id=?
        """, (fill["first_at"], fill["first_at"], full_at, fill["avg_px"], signal_id))
        if trade["state"] in {"EXIT_CLEANUP", "CLOSED", "NO_FILL_CLOSED", "REJECTED"}:
            return
        status = "FILLED" if filled else "PARTIALLYFILLED"
        state = "FILLED" if filled else "OPEN"
        ref_px = _positive_number(execution.get("reference_price") or request.get("price"))
        sign = 1 if trade["direction"] == "LONG" else -1
        slippage = sign * (fill["avg_px"] / ref_px - 1) * 10_000 if ref_px else None
        db.execute("""
            UPDATE working_trades SET state='OPEN',position_status='OPEN',updated_at_ms=?,
                entered_at_ms=MIN(COALESCE(entered_at_ms,?),?),entry_order_id=?,vst_fee_usdt=?,
                vst_fill_px=CASE WHEN COALESCE(filled_qty,0)<=? THEN ? ELSE vst_fill_px END,
                vst_slippage_bps=CASE WHEN COALESCE(filled_qty,0)<=? THEN ? ELSE vst_slippage_bps END,
                filled_qty=MAX(COALESCE(filled_qty,0),?),
                entry_order_status=CASE WHEN entry_order_status IN ('FILLED','CANCELLED','EXPIRED','FAILED','REJECTED','PARTIALLY_FILLED')
                                   THEN entry_order_status ELSE ? END
            WHERE signal_id=? AND source='bingx_vst'
        """, (stamp, fill["first_at"], fill["first_at"], order_id, fill["fee"], fill["qty"], fill["avg_px"],
              fill["qty"], slippage, fill["qty"], status, signal_id))
        db.execute("""
            UPDATE vst_demo_orders SET order_id=COALESCE(order_id,?),state=CASE
                WHEN state IN ('FILLED','CANCELLED','EXPIRED','FAILED') THEN state ELSE ? END,
                fill_price=CASE WHEN COALESCE(filled_qty,0)<=? THEN ? ELSE fill_price END,
                filled_qty=MAX(COALESCE(filled_qty,0),?) WHERE signal_id=?
        """, (order_id, state, fill["qty"], fill["avg_px"], fill["qty"], signal_id))
        trade_journal.write_events(db, signal_id, trade_journal.VST, ({
            "kind": "ENTRY_FILLED" if filled else "ENTRY_PARTIAL",
            "event_ts_ms": fill["last_at"] if filled else fill["first_at"],
            "price": fill["avg_px"], "qty": fill["qty"], "details": {"fee_usdt": fill["fee"], "slippage_bps": slippage},
        },))

    async def prune_vst_snapshots(self, stamp: int) -> int:
        def write():
            with self._connection() as db:
                return db.execute("""
                    DELETE FROM vst_reconcile_snapshots WHERE id IN (
                        SELECT id FROM vst_reconcile_snapshots WHERE observed_at_ms < ?
                        ORDER BY observed_at_ms LIMIT 250
                    )
                """, (stamp - _SNAPSHOT_RETENTION_MS,)).rowcount
        return await self._run_write(write)

    async def save_vst_snapshot(self, stamp: int, positions, open_orders, orders_count: int, fills) -> None:
        def write():
            with self._connection() as db:
                previous = db.execute(
                    "SELECT observed_at_ms,positions_json,open_orders_json "
                    "FROM vst_reconcile_snapshots ORDER BY id DESC LIMIT 1"
                ).fetchone()
                if (previous is None or stamp >= previous["observed_at_ms"] + _SNAPSHOT_HEARTBEAT_MS
                        or _snapshot_digest(positions, open_orders) != _snapshot_digest(
                            json.loads(previous["positions_json"]), json.loads(previous["open_orders_json"])
                        )):
                    current = _canonical_vst_snapshot(positions, open_orders)
                    db.execute("""
                        INSERT INTO vst_reconcile_snapshots
                            (observed_at_ms,positions_json,open_orders_json,orders_count,fills_count)
                        VALUES (?,?,?,?,?)
                    """, (stamp, *current, orders_count, len(fills)))
                entries = set()
                closing_without_pnl: list[tuple[str, str, float, float]] = []
                for fill in fills:
                    owner = self._vst_fill_owner(db, fill)
                    signal_id = owner["signal_id"] if owner else None
                    db.execute("""
                        INSERT INTO vst_fills (fill_id,signal_id,exchange_symbol,order_id,side,
                            fill_ts_ms,price,quantity,realized_pnl_usdt,fee_usdt,raw_json)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(fill_id) DO UPDATE SET
                            signal_id=COALESCE(vst_fills.signal_id,excluded.signal_id),
                            realized_pnl_usdt=COALESCE(NULLIF(excluded.realized_pnl_usdt,0),vst_fills.realized_pnl_usdt),
                            raw_json=CASE WHEN excluded.realized_pnl_usdt != 0 THEN excluded.raw_json
                                          ELSE vst_fills.raw_json END,
                            fee_usdt=COALESCE(excluded.fee_usdt,vst_fills.fee_usdt)
                    """, (fill["fill_id"], signal_id, fill["symbol"], fill["order_id"], fill["side"], fill["ts_ms"],
                          fill["price"], fill["qty"], fill["pnl"], fill["fee"], json.dumps(fill["raw"])))
                    if owner and owner["is_entry"]:
                        entries.add((signal_id, fill["order_id"]))
                    elif owner and signal_id and not fill["pnl"]:
                        closing_without_pnl.append((fill["fill_id"], signal_id, float(fill["price"]), float(fill["qty"])))
                for signal_id, order_id in sorted(entries):
                    self._record_vst_entry_fill(db, signal_id, order_id, stamp)
                for fill_id, signal_id, exit_px, exit_qty in closing_without_pnl:
                    trade_row = db.execute("""
                        SELECT w.vst_fill_px, w.entry_order_id, s.direction
                        FROM working_trades w JOIN signals s USING(signal_id)
                        WHERE w.signal_id=? AND w.source='bingx_vst'
                    """, (signal_id,)).fetchone()
                    if trade_row is None:
                        continue
                    entry_px = _positive_number(trade_row["vst_fill_px"])
                    if entry_px is None and trade_row["entry_order_id"]:
                        avg_row = db.execute("""
                            SELECT SUM(price*quantity)/SUM(quantity)
                            FROM vst_fills WHERE signal_id=? AND order_id=? AND quantity>0
                        """, (signal_id, trade_row["entry_order_id"])).fetchone()
                        if avg_row is not None:
                            entry_px = _positive_number(avg_row[0])
                    if entry_px is not None and exit_px > 0 and exit_qty > 0:
                        sign = 1.0 if trade_row["direction"] == "LONG" else -1.0
                        calc_pnl = sign * (exit_px - entry_px) * exit_qty
                        db.execute(
                            """UPDATE vst_fills
                               SET realized_pnl_usdt=? + COALESCE(fee_usdt,0),
                                   raw_json=json_set(raw_json,'$.edgehunter_pnl_source','estimated_exit_fee',
                                                     '$.edgehunter_pnl_gross',?)
                               WHERE fill_id=? AND COALESCE(realized_pnl_usdt,0)=0""",
                            (calc_pnl, calc_pnl, fill_id),
                        )
        await self._run_write(write)

    async def save_vst_trade(self, signal_id: str, stamp: int, changes: dict, events=(), order_ids=(), *,
                             entry_attempt: tuple[int, float, int | None] | None = None,
                             response_ms: int | None = None,
                             fill_pnls: dict[str, float] | None = None) -> None:
        fields = ("state", "entered_at_ms", "closed_at_ms", "reason", "vst_fill_px", "entry_order_id",
                  "entry_order_status", "position_status", "filled_qty", "realized_pnl_usdt", "execution_json",
                  "vst_fee_usdt", "vst_slippage_bps")
        def write():
            with self._connection() as db:
                updates = {field: changes[field] for field in fields if field in changes}
                if "execution_json" in updates:
                    updates["execution_json"] = json.dumps(updates["execution_json"], allow_nan=False)
                assignments = ", ".join(field + "=?" for field in updates)
                db.execute(
                    f"UPDATE working_trades SET updated_at_ms=?{', ' + assignments if assignments else ''} "
                    "WHERE signal_id=? AND source='bingx_vst'", (stamp, *updates.values(), signal_id),  # nosec B608 # Assignment columns are allowlisted; all values are bound.
                )
                if entry_attempt is not None:
                    attempt_ms, mark_price, touch_ms = entry_attempt
                    if touch_ms is not None:
                        self._record_first_touch(db, signal_id, touch_ms, "binanceusdm", "agg_trade")
                    db.execute("""
                        UPDATE signals
                        SET vst_attempt_ms=?,vst_mark_price=?,
                            vst_touched_before_submit=CASE WHEN first_touch_ms<? THEN 1 END
                        WHERE signal_id=? AND vst_attempt_ms IS NULL
                    """, (attempt_ms, mark_price, attempt_ms, signal_id))
                if response_ms is not None:
                    db.execute("""
                        UPDATE signals SET vst_response_ms=COALESCE(vst_response_ms,?)
                        WHERE signal_id=? AND vst_attempt_ms IS NOT NULL
                    """, (response_ms, signal_id))
                if updates.get("reason") and updates.get("state") in {"REJECTED", "NO_FILL_CLOSED"}:
                    db.execute(
                        "UPDATE signals SET terminal_reason=? WHERE signal_id=? AND state NOT IN ('PENDING','IN_TRADE')",
                        (updates["reason"], signal_id),
                    )
                for order_id in order_ids:
                    db.execute("""
                        UPDATE vst_fills SET signal_id=? WHERE signal_id IS NULL
                          AND (order_id=? OR CAST(json_extract(raw_json,'$.triggerOrderId') AS TEXT)=?)
                          AND exchange_symbol=(SELECT exchange_symbol FROM working_trades
                                               WHERE signal_id=? AND source='bingx_vst')
                    """, (signal_id, order_id, order_id, signal_id))
                if fill_pnls:
                    for fid, fpnl in fill_pnls.items():
                        if fpnl is not None and math.isfinite(fpnl):
                            db.execute(
                                """UPDATE vst_fills
                                   SET realized_pnl_usdt=? + COALESCE(fee_usdt,0),
                                       raw_json=json_set(raw_json,'$.edgehunter_pnl_source','estimated_exit_fee',
                                                         '$.edgehunter_pnl_gross',?)
                                   WHERE fill_id=? AND COALESCE(realized_pnl_usdt,0)=0""",
                                (float(fpnl), float(fpnl), fid),
                            )
                trade_journal.write_events(db, signal_id, trade_journal.VST, events)
                if "entry_order_status" in updates:
                    state = {"FILLED": "FILLED", "CANCELLED": "CANCELLED",
                             "EXPIRED": "EXPIRED", "FAILED": "FAILED", "REJECTED": "FAILED",
                             "NEW": "OPEN", "PENDING": "OPEN", "PARTIALLYFILLED": "OPEN",
                             "PARTIALLY_FILLED": "OPEN"}.get(
                                 updates["entry_order_status"], "SUBMITTING")
                    db.execute("""
                        UPDATE vst_demo_orders SET state=?,order_id=COALESCE(?,order_id),
                            fill_price=COALESCE(?,fill_price),filled_qty=COALESCE(?,filled_qty),
                            completion_json=COALESCE(?,completion_json)
                        WHERE signal_id=?
                    """, (state, updates.get("entry_order_id"), updates.get("vst_fill_px"), updates.get("filled_qty"),
                          json.dumps({"reason": updates["reason"], **(json.loads(updates.get("execution_json") or "{}")
                                      .get("entry_cancellation") or {})}) if updates.get("reason") else
                          updates.get("execution_json"), signal_id))
        await self._run_write(write)

    async def vst_fills_for_orders(self, order_ids: tuple[str, ...]) -> list[dict[str, Any]]:
        rows = await asyncio.to_thread(self._read_rows, """
            WITH ids AS (SELECT value FROM json_each(?))
            SELECT *, CASE WHEN order_id IN ids THEN order_id
                       ELSE CAST(json_extract(raw_json,'$.triggerOrderId') AS TEXT) END AS matched_order_id
            FROM vst_fills WHERE order_id IN ids OR CAST(json_extract(raw_json,'$.triggerOrderId') AS TEXT) IN ids
            ORDER BY fill_ts_ms,fill_id
        """, (json.dumps(order_ids),))
        return [dict(row) for row in rows]

    async def get_vst_order(self, signal_id: str) -> Optional[dict[str, Any]]:
        return await asyncio.to_thread(self._get_one_sync, "vst_demo_orders", "signal_id", signal_id)

    async def record_vst_order_response(
        self, signal_id: str, *, order_id: Optional[str], state: str,
        response: dict[str, Any], submission: bool = False,
    ) -> None:
        await self._run_write(self._save_vst_order_response, signal_id, order_id, state, response, submission)

    def _save_vst_order_response(self, signal_id, order_id, state, response, submission) -> None:
        column = "submission_json" if submission else "completion_json"
        order = response.get("order")
        if not isinstance(order, dict):
            order = response
        price = _positive_number(order.get("avgPrice")) or _positive_number(order.get("fillPrice"))
        quantity = _positive_number(order.get("executedQty"))
        with self._connection() as conn:
            conn.execute(
                f"""UPDATE vst_demo_orders SET
                        order_id=COALESCE(?,order_id), state=?, {column}=?,
                        fill_price=CASE WHEN ? IS NOT NULL AND filled_qty IS NOT NULL AND ? < filled_qty
                                        THEN fill_price ELSE COALESCE(?,fill_price) END,
                        filled_qty=CASE WHEN ? IS NULL THEN filled_qty
                                        ELSE MAX(COALESCE(filled_qty,0),?) END
                    WHERE signal_id=? AND state IN ('SUBMITTING','OPEN')""",  # nosec B608 # Assignment columns are allowlisted; all values are bound.
                (order_id, state, json.dumps(response, ensure_ascii=False),
                 quantity, quantity, price, quantity, quantity, signal_id),
            )

    async def claim_vst_checks(self, *, now_ms: int) -> list[dict[str, Any]]:
        return await self._run_write(self._claim_vst_checks_sync, now_ms)

    def _claim_vst_checks_sync(self, now_ms: int) -> list[dict[str, Any]]:
        with self._connection() as conn:
            rows = [dict(row) for row in conn.execute(
                """SELECT o.*, s.state AS signal_state
                   FROM vst_demo_orders o JOIN signals s USING(signal_id)
                   WHERE o.state IN ('SUBMITTING','OPEN') AND o.next_check_at_ms <= ?
                   ORDER BY o.next_check_at_ms, o.signal_id LIMIT 10""",
                (now_ms,),
            )]
            conn.executemany(
                "UPDATE vst_demo_orders SET next_check_at_ms=? WHERE signal_id=?",
                [(now_ms + 60_000, row["signal_id"]) for row in rows],
            )
            return rows

    async def record_vst_execution(
        self, signal_id: str, *, order_id: Optional[str], fill_px: Optional[float],
        slippage_bps: Optional[float], pnl_usdt: Optional[float],
    ) -> None:
        """Attach one real VST execution to the hold track; unknown fill/PnL stay NULL."""
        await self._run_write(self._record_vst_execution_sync, signal_id, order_id, fill_px,
                              slippage_bps, pnl_usdt)

    def _record_vst_execution_sync(self, signal_id: str, order_id: Optional[str],
                                   fill_px: Optional[float], slippage_bps: Optional[float],
                                   pnl_usdt: Optional[float]) -> None:
        with self._connection() as connection:
            connection.execute(
                """UPDATE trades_outcomes SET vst_order_id=?, vst_fill_px=?,
                   vst_slippage_bps=?, vst_pnl_usdt=?
                   WHERE signal_id=? AND track_type='TRACK_B_HOLD'""",
                (order_id, fill_px, slippage_bps, pnl_usdt, signal_id),
            )
