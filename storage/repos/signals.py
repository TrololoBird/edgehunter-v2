from typing import Any, TYPE_CHECKING
"""SQLite signals repository operations."""

import asyncio
import json
import sqlite3
import time
from dataclasses import asdict
from typing import Any, Optional
from core.types import OUTCOME_POLICY_ID, SignalPlan, Zone
from storage.microstructure_events import RECENT as RECENT_MICROSTRUCTURE
from snapshot.store import TIMEFRAME_MS
from engine.course_structure import TF_RANK
from storage import trade_journal
from engine.course_structure import ZONE_HEIGHT_FRACTION
from strategies.course import DECISION_POLICY_ID, SIGNAL_LOGIC_VERSION



SIGNAL_STATES = frozenset(
    {"WATCHING", "FORMING", "PENDING", "IN_TRADE", "OUTCOME", "MISSED", "EXPIRED", "INVALIDATED",
     "CENSORED_AFTER_ENTRY"}
)

_ALLOWED_TRANSITIONS = {
    "WATCHING": {"FORMING", "EXPIRED", "INVALIDATED"},
    "FORMING": {"PENDING", "EXPIRED", "INVALIDATED"},
    "PENDING": {"IN_TRADE", "MISSED", "EXPIRED", "INVALIDATED"},
    "IN_TRADE": {"OUTCOME", "CENSORED_AFTER_ENTRY"},
    "OUTCOME": set(),
    "CENSORED_AFTER_ENTRY": set(),
    "MISSED": set(),
    "EXPIRED": set(),
    "INVALIDATED": set(),
}


class SignalsRepository:

    if TYPE_CHECKING:
        def __getattr__(self, name: str) -> Any: ...
    async def upsert_zone(self, zone: Zone) -> None:
        await self._run_write(self._upsert_zone_sync, zone)

    def _upsert_zone_sync(self, zone: Zone) -> None:
        with self._connection() as connection:
            self._upsert_zone_row(connection, zone)

    @staticmethod
    def _upsert_zone_row(connection: sqlite3.Connection, zone: Zone) -> None:
        connection.execute(
            """INSERT INTO zones (
                  zone_id,symbol,low_price,high_price,side,score,sources_json,tags_json,
                  touches,extreme_ts,confirmed_at,is_active,structure_json
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(zone_id) DO UPDATE SET symbol=excluded.symbol,
               low_price=excluded.low_price, high_price=excluded.high_price,
               side=excluded.side, score=excluded.score, sources_json=excluded.sources_json,
               tags_json=excluded.tags_json, touches=excluded.touches,
               extreme_ts=excluded.extreme_ts, confirmed_at=excluded.confirmed_at,
               is_active=excluded.is_active, structure_json=excluded.structure_json""",
            (
                zone.zone_id, zone.symbol, zone.low, zone.high, zone.side, zone.score,
                json.dumps(zone.sources), json.dumps(zone.tags), zone.touches,
                zone.extreme_ts, zone.confirmed_at, int(zone.is_active),
                json.dumps(asdict(zone.structure)) if zone.structure is not None else None,
            ),
        )

    async def replace_active_zones(self, symbol: str, zones: tuple[Zone, ...]) -> None:
        if any(zone.symbol != symbol for zone in zones):
            raise ValueError("Все зоны должны относиться к указанному symbol")
        await self._run_write(self._replace_active_zones_sync, symbol, zones)

    def _replace_active_zones_sync(self, symbol: str, zones: tuple[Zone, ...]) -> None:
        with self._connection() as connection:
            zone_ids = tuple(zone.zone_id for zone in zones if zone.is_active)
            if zone_ids:
                connection.execute(
                    "UPDATE zones SET is_active=0 WHERE symbol=? AND is_active=1 "
                    "AND zone_id NOT IN (SELECT value FROM json_each(?))",
                    (symbol, json.dumps(zone_ids)),
                )
            else:
                connection.execute("UPDATE zones SET is_active=0 WHERE symbol=? AND is_active=1", (symbol,))
            for zone in zones:
                self._upsert_zone_row(connection, zone)

    async def retire_oversized_structural_zones(self) -> int:
        return await self._run_write(self._retire_oversized_structural_zones_sync)

    def _retire_oversized_structural_zones_sync(self) -> int:
        with self._connection() as connection:
            connection.execute("""
                WITH bases AS (
                    SELECT zone_id, json_extract(structure_json, '$.timeframe') AS tf,
                           json_extract(structure_json, '$.base_low') AS lo,
                           json_extract(structure_json, '$.base_high') AS hi
                    FROM zones
                    WHERE is_active=1 AND json_valid(structure_json)
                )
                UPDATE zones SET is_active=0
                WHERE zone_id IN (
                    SELECT bases.zone_id FROM bases JOIN json_each(?) AS caps ON caps.key=bases.tf
                    WHERE lo > 0 AND hi > lo AND hi-lo > caps.value * (lo+hi) / 2 + 1e-12 * hi
                )
            """, (json.dumps(ZONE_HEIGHT_FRACTION),))
            return int(connection.execute("SELECT changes()").fetchone()[0])

    async def get_zone(self, zone_id: str) -> Optional[dict[str, Any]]:
        return await asyncio.to_thread(self._get_one_sync, "zones", "zone_id", zone_id)

    async def admit_signal(self, zone: Zone, plan: SignalPlan, as_of_ms: int, context=None) -> Optional[str]:
        return await self._run_write(self._admit_signal_sync, zone, plan, as_of_ms, context)

    def _admit_signal_sync(self, zone: Zone, plan: SignalPlan, as_of_ms: int, context=None) -> Optional[str]:
        with self._connection() as connection:
            reason = self._signal_blocker(connection, zone, plan)
            if reason is not None:
                connection.rollback()
                return reason
            if plan.setup_kind:
                superseded = self._superseded_pending(connection, plan)
                if superseded is not None:
                    connection.execute("""
                        UPDATE signals SET state='INVALIDATED',closed_at_ms=?,reject_reason='SUPERSEDED_BY_HTF',
                            terminal_reason=COALESCE(terminal_reason,'SUPERSEDED_BY_HTF')
                        WHERE signal_id=? AND state='PENDING' AND entered_at_ms IS NULL
                    """, (as_of_ms, superseded))
                    trade_journal.sync_model(connection, superseded)
            self._upsert_zone_row(connection, zone)
            version = SIGNAL_LOGIC_VERSION
            snapshot = None
            if plan.setup_kind:
                snapshot = context() if context is not None else {}
                if snapshot.get("data_complete") is not True or snapshot.get("data_gaps"):
                    connection.rollback()
                    return "DATA_DEGRADED"
                events = [dict(row) for row in connection.execute(
                    RECENT_MICROSTRUCTURE, (plan.symbol, as_of_ms - 3_600_000, as_of_ms, as_of_ms))]
                snapshot["microstructure_events"] = events
                snapshot["breakout_watch"] = [row for row in events if row["family"] == "breakout"]
                snapshot["minute_impulses"] = [row for row in events if row["family"] == "minute"]
            self._insert_signal_row(connection, plan, None, None, None, None, f"as_of_ms:{as_of_ms}",
                                    version, snapshot, (zone.low, zone.high), structure=zone.structure)
            if plan.setup_kind:
                connection.execute("""
                    UPDATE signals SET structural_candle_close_ms=?,admitted_at_ms=?,evaluation_started_at_ms=? WHERE signal_id=?
                """, (plan.formed_at_ms, time.time_ns() // 1_000_000, as_of_ms, plan.signal_id))
            return None

    async def signal_blocker(self, zone: Zone, plan: SignalPlan) -> Optional[str]:
        return await asyncio.to_thread(self._signal_blocker_sync, zone, plan)

    def _signal_blocker_sync(self, zone: Zone, plan: SignalPlan) -> Optional[str]:
        with self._read_connection() as connection:
            return self._signal_blocker(connection, zone, plan)

    @staticmethod
    def _superseded_pending(connection, plan):
        """Enforce 1 active Course signal per symbol; only strictly higher TF supersedes junior PENDING."""
        rows = connection.execute("""
            SELECT signal_id,state,entered_at_ms,logic_version,json_extract(setup_json,'$.structure_tf') AS tf
            FROM signals WHERE symbol=? AND state IN ('PENDING','IN_TRADE')
        """, (plan.symbol,)).fetchall()
        if len(rows) != 1:
            return None
        row = rows[0]
        if (row["state"] == "PENDING" and row["entered_at_ms"] is None and row["logic_version"] == SIGNAL_LOGIC_VERSION
                and row["tf"] in {"15m", "1h", "4h"} and plan.structure_tf in {"15m", "1h", "4h"}
                and TF_RANK[plan.structure_tf] > TF_RANK[row["tf"]]):
            return row["signal_id"]
        return None

    @staticmethod
    def _signal_blocker(connection, zone: Zone, plan: SignalPlan) -> Optional[str]:
        if connection.execute("SELECT 1 FROM signals WHERE signal_id=?", (plan.signal_id,)).fetchone():
            return "SIGNAL_ALREADY_EXISTS"
        if plan.setup_kind and plan.structure_tf is not None:
            width = TIMEFRAME_MS.get(plan.structure_tf)
            if plan.structure_atr and width and connection.execute("""
                SELECT 1 FROM signals
                WHERE symbol=? AND direction=? AND logic_version=?
                  AND formed_at_ms BETWEEN ? AND ? AND ABS(entry_price-?)<=?
                  AND json_extract(setup_json,'$.setup_kind')=?
                  AND json_extract(setup_json,'$.structure_tf')=? LIMIT 1
            """, (plan.symbol, plan.direction, SIGNAL_LOGIC_VERSION, plan.formed_at_ms - 4 * width,
                  plan.formed_at_ms, plan.entry, .25 * plan.structure_atr, plan.setup_kind, plan.structure_tf)).fetchone():
                return "COURSE_DUPLICATE_LEVEL"
            active_rows = connection.execute("""
                SELECT signal_id, state, entry_price,
                       json_extract(setup_json,'$.structure_tf') AS tf,
                       json_extract(setup_json,'$.structure_atr') AS atr
                FROM signals WHERE symbol=? AND state IN ('PENDING','IN_TRADE')
            """, (plan.symbol,)).fetchall()
            if active_rows and SignalsRepository._superseded_pending(connection, plan) is None:
                allow_1h_alongside_far_4h = (
                    len(active_rows) == 1
                    and plan.structure_tf == "1h"
                    and active_rows[0]["state"] == "PENDING"
                    and active_rows[0]["tf"] == "4h"
                    and active_rows[0]["atr"] is not None
                    and active_rows[0]["atr"] > 0
                    and abs(plan.entry - active_rows[0]["entry_price"]) >= 3.0 * active_rows[0]["atr"]
                )
                if not allow_1h_alongside_far_4h:
                    return "COURSE_ACTIVE_SYMBOL"
            last_use = connection.execute(
                "SELECT MAX(activated_at_ms) FROM signal_zone_uses u JOIN signals s USING(signal_id) WHERE u.symbol=? AND u.zone_id=? AND s.entered_at_ms IS NOT NULL",
                (plan.symbol, zone.zone_id),
            ).fetchone()[0]
            trap_at = zone.structure.freshness_at_ms if zone.structure and zone.structure.freshness == "DOUBLE_TRAP" else None
            if last_use is not None and not (
                (trap_at is not None and last_use < trap_at <= plan.formed_at_ms)
                or (plan.setup_kind.endswith("_REENTRY") and (plan.triggered_at_ms or 0) > last_use)
            ):
                return "ZONE_ALREADY_TRADED"
            return None
        if connection.execute(
            "SELECT 1 FROM signals WHERE symbol=? AND direction<>? AND state IN ('PENDING','IN_TRADE') LIMIT 1",
            (plan.symbol, plan.direction),
        ).fetchone():
            return "ACTIVE_DIRECTION_CONFLICT"
        last_use = connection.execute("""
            SELECT MAX(activated_at_ms) FROM signal_zone_uses u JOIN signals s USING(signal_id)
            WHERE u.symbol=? AND s.entered_at_ms IS NOT NULL
              AND (u.zone_id=? OR (u.low_price<=? AND u.high_price>=?))
        """, (plan.symbol, zone.zone_id, zone.high, zone.low)).fetchone()[0]
        stamp = zone.structure_confirmed_at
        if last_use is not None and not (stamp is not None and last_use < stamp <= plan.formed_at_ms):
            return "ZONE_ALREADY_TRADED"
        return None

    @staticmethod
    def _insert_signal_row(connection, plan, entered, closed, topic, root, snapshot, logic_version=None,
                           context=None, zone_bounds=None, *, structure=None) -> None:
        setup = None
        if plan.setup_kind:
            setup = json.dumps({
                **{field: getattr(plan, field) for field in (
                    "setup_kind", "structure_tf", "trigger_tf", "entry_mode", "invalidation_low", "invalidation_high",
                    "structure_atr", "counter_trend",
                )},
                "profile_method": structure.profile_method if structure else None,
                "minute_coverage_pct": structure.minute_coverage_pct if structure else None,
                "context_snapshot": context or {}, "zone_bounds": zone_bounds,
                **({"geometry": {"exit_policy": plan.exit_policy}} if plan.exit_policy else {}),
            }, allow_nan=False)
            logic_version = SIGNAL_LOGIC_VERSION
        connection.execute(
            """INSERT INTO signals (
                signal_id, symbol, strategy_id, direction, state, formed_at_ms,
                triggered_at_ms, entered_at_ms, closed_at_ms, entry_price, sl_price,
                tp1_price, tp2_price, cost_pct, rr_net, zone_id, tg_topic_id,
                tg_root_msg_id, reject_reason, snapshot_ref, logic_version, setup_json, decision_policy_id, model_outcome_policy_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                plan.signal_id, plan.symbol, plan.strategy_id, plan.direction, plan.state,
                plan.formed_at_ms, plan.triggered_at_ms, entered, closed, plan.entry,
                plan.sl, plan.tp1, plan.tp2, plan.cost_pct, plan.rr_net, plan.zone_id,
                topic, root, plan.reject_reason, snapshot, logic_version, setup,
                DECISION_POLICY_ID if plan.setup_kind else None,
                OUTCOME_POLICY_ID if plan.setup_kind else None,
            ),
        )

        trade_journal.sync_model(connection, plan.signal_id)

    async def update_signal_state(
        self,
        signal_id: str,
        new_state: str,
        *,
        triggered_at_ms: Optional[int] = None,
        entered_at_ms: Optional[int] = None,
        closed_at_ms: Optional[int] = None,
        entry_fill_px: Optional[float] = None,
        reject_reason: str | None = None,
        event_details: dict[str, Any] | None = None,
    ) -> None:
        if new_state not in SIGNAL_STATES:
            raise ValueError(f"Неизвестное состояние сигнала: {new_state}")
        await self._run_write(
            self._update_signal_state_sync,
            signal_id,
            new_state,
            triggered_at_ms,
            entered_at_ms,
            closed_at_ms,
            entry_fill_px,
            reject_reason,
            event_details,
        )

    @staticmethod
    def _invalidate_pending_conflicts(connection, signal_id, entered):
        sym_row = connection.execute(
            "SELECT symbol, json_extract(setup_json,'$.structure_tf') AS tf FROM signals WHERE signal_id=?",
            (signal_id,),
        ).fetchone()
        if sym_row is not None:
            entered_rank = TF_RANK.get(sym_row["tf"])
            other_pending = connection.execute("""
                SELECT signal_id, json_extract(setup_json,'$.structure_tf') AS tf
                FROM signals WHERE symbol=? AND signal_id<>? AND state='PENDING'
            """, (sym_row["symbol"], signal_id)).fetchall()
            for other in other_pending:
                other_rank = TF_RANK.get(other["tf"])
                if entered_rank is not None and other_rank is not None and other_rank > entered_rank:
                    continue
                connection.execute("""
                    UPDATE signals SET state='INVALIDATED',
                        closed_at_ms=COALESCE(closed_at_ms, ?),
                        reject_reason=COALESCE(reject_reason, 'CONFLICTING_SIGNAL_FILLED'),
                        terminal_reason=COALESCE(terminal_reason, 'CONFLICTING_SIGNAL_FILLED')
                    WHERE signal_id=? AND state='PENDING'
                """, (entered, other["signal_id"]))
                trade_journal.sync_model(connection, other["signal_id"])

    def _update_signal_state_sync(self, signal_id: str, new_state: str, triggered: Optional[int], entered: Optional[int], closed: Optional[int],
                                  entry_fill_px: Optional[float] = None, reject_reason: str | None = None,
                                  event_details: dict[str, Any] | None = None) -> None:
        with self._connection() as connection:
            row = connection.execute("SELECT state,terminal_reason FROM signals WHERE signal_id=?", (signal_id,)).fetchone()
            if row is None:
                raise KeyError(f"Сигнал не найден: {signal_id}")
            old_state = "CENSORED_AFTER_ENTRY" if row["terminal_reason"] == "CENSORED_AFTER_ENTRY" else row["state"]
            if new_state != old_state and new_state not in _ALLOWED_TRANSITIONS[old_state]:
                raise ValueError(f"Недопустимый переход состояния: {old_state} → {new_state}")
            # Keep the legacy table CHECK constraint compatible with additive migrations.
            stored_state = "OUTCOME" if new_state == "CENSORED_AFTER_ENTRY" else new_state
            details = event_details or {}
            connection.execute(
                """UPDATE signals SET state=?,
                   triggered_at_ms=COALESCE(?, triggered_at_ms),
                   entered_at_ms=COALESCE(?, entered_at_ms),
                   closed_at_ms=COALESCE(?, closed_at_ms),
                   entry_fill_px=COALESCE(entry_fill_px, ?),
                   model_entry_at_open=COALESCE(model_entry_at_open, ?),
                   fill_evidence=COALESCE(fill_evidence, ?),
                   reject_reason=COALESCE(?, reject_reason),
                   terminal_reason=COALESCE(terminal_reason,?)
                   WHERE signal_id=?""",
                (stored_state, triggered, entered, closed, entry_fill_px, details.get("entry_at_open"),
                 details.get("fill_evidence"), reject_reason,
                 (reject_reason or new_state) if new_state in {"MISSED", "EXPIRED", "INVALIDATED", "CENSORED_AFTER_ENTRY"}
                 else None, signal_id),
            )
            if new_state == "IN_TRADE":
                self._invalidate_pending_conflicts(connection, signal_id, entered)
                connection.execute("""
                    INSERT OR IGNORE INTO signal_zone_uses
                    SELECT s.signal_id,s.symbol,s.zone_id,
                           COALESCE(json_extract(s.setup_json, '$.zone_bounds[0]'),z.low_price),
                           COALESCE(json_extract(s.setup_json, '$.zone_bounds[1]'),z.high_price),s.entered_at_ms
                    FROM signals s JOIN zones z USING(zone_id)
                    WHERE s.signal_id=? AND s.entered_at_ms IS NOT NULL
                      AND (s.setup_json IS NOT NULL OR s.strategy_id IN ('BREAKOUT_RETEST','SFP_REVERSAL','TREND_BREAKOUT'))
                """, (signal_id,))

            trade_journal.sync_model(connection, signal_id, state_event=new_state != old_state, details=event_details)

    async def active_signals(self, symbol: str | None = None) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._active_signals_sync, symbol)

    def _active_signals_sync(self, symbol: str | None = None) -> list[dict[str, Any]]:
        query = "SELECT * FROM signals WHERE state IN ('PENDING', 'IN_TRADE')"
        params = ()
        if symbol is not None:
            query += " AND symbol=?"
            params = (symbol,)
        with self._read_connection() as connection:
            return [dict(row) for row in connection.execute(query + " ORDER BY formed_at_ms", params)]

    async def pending_course_signal(self, symbol: str, kinds: tuple[str, ...]) -> Optional[dict[str, Any]]:
        def read():
            with self._read_connection() as connection:
                row = connection.execute(
                    """SELECT * FROM signals WHERE symbol=? AND state='PENDING' AND logic_version=?
                       AND json_extract(setup_json,'$.setup_kind') IN (SELECT value FROM json_each(?))
                       LIMIT 1""", (symbol, SIGNAL_LOGIC_VERSION, json.dumps(kinds)),
                ).fetchone()
                return dict(row) if row else None
        return await asyncio.to_thread(read)

    async def invalidate_degraded_unpublished_course(self, symbol: str, stamp: int) -> int:
        def write():
            with self._connection() as db:
                changed = db.execute("""
                    UPDATE signals SET state='INVALIDATED',closed_at_ms=?,reject_reason='DATA_DEGRADED',
                        terminal_reason=COALESCE(terminal_reason,'DATA_DEGRADED')
                    WHERE symbol=? AND logic_version=? AND state='PENDING' AND entered_at_ms IS NULL
                      AND tg_root_msg_id IS NULL
                      AND json_extract(setup_json,'$.context_snapshot.data_complete')=0
                    RETURNING signal_id
                """, (stamp, symbol, SIGNAL_LOGIC_VERSION)).fetchall()
                for row in changed:
                    trade_journal.sync_model(db, row["signal_id"])
                return len(changed)
        return await self._run_write(write)

    async def invalidate_pending_course(self, signal_id: str, *, cutoff: int, reason: str) -> None:
        def write():
            with self._connection() as connection:
                changed = connection.execute(
                    """UPDATE signals SET state='INVALIDATED', closed_at_ms=?, reject_reason=?,
                       terminal_reason=COALESCE(terminal_reason,?)
                       WHERE signal_id=? AND state='PENDING' AND logic_version=?""",
                    (cutoff, reason, reason, signal_id, SIGNAL_LOGIC_VERSION),
                )
                if changed.rowcount:
                    trade_journal.sync_model(connection, signal_id)
        await self._run_write(write)

    async def unpublished_pending_signals(self, since_ms: int, *,
                                          eligible_symbols: tuple[str, ...] | None = None,
                                          exclude_signal_ids: tuple[str, ...] = ()) -> list[dict[str, Any]]:
        def read():
            with self._read_connection() as connection:
                rows = [dict(row) for row in connection.execute(
                    """SELECT signal_id,symbol,strategy_id,direction,entry_price,sl_price,tp1_price,tp2_price,setup_json,state,entry_fill_px,rr_net
                       FROM signals s WHERE tg_root_msg_id IS NULL AND state IN ('PENDING','IN_TRADE')
                       AND COALESCE(admitted_at_ms, MAX(formed_at_ms, COALESCE(CAST(SUBSTR(snapshot_ref, 10) AS INTEGER), 0))) >= ?
                       AND entry_price IS NOT NULL AND sl_price IS NOT NULL AND tp1_price IS NOT NULL
                       AND logic_version=?
                       AND (? IS NULL OR symbol IN (SELECT value FROM json_each(?)))
                       AND signal_id NOT IN (SELECT value FROM json_each(?))
                       AND json_valid(setup_json) AND json_extract(setup_json,'$.structure_tf') IN ('15m','1h','4h')
                       AND NOT EXISTS (
                           SELECT 1 FROM delivery_outbox d WHERE d.dedup_key='course:' || s.signal_id
                             AND (d.state IN ('PENDING','SENDING','SENT','AMBIGUOUS','AMBIGUOUS_VERIFY','SKIPPED_AMBIGUOUS')
                                  OR (d.state='FAILED_PRE_SEND' AND COALESCE(d.sending_started_at_ms,d.created_at_ms)>?))
                       )
                       ORDER BY CASE json_extract(setup_json,'$.structure_tf')
                                    WHEN '4h' THEN 0 WHEN '1h' THEN 1 ELSE 2 END,
                                COALESCE(admitted_at_ms,formed_at_ms) DESC LIMIT 10""",
                    (since_ms, SIGNAL_LOGIC_VERSION, eligible, eligible, json.dumps(exclude_signal_ids),
                     time.time_ns() // 1_000_000 - 15_000),
                )]
                result = []
                for row in rows:
                    row["setup"] = json.loads(row.pop("setup_json") or "{}")
                    result.append(row)
                    if len(result) >= 10:
                        break
                return result
        eligible = json.dumps(eligible_symbols) if eligible_symbols is not None else None
        return await asyncio.to_thread(read)

    async def get_signal(self, signal_id: str) -> Optional[dict[str, Any]]:
        row = await asyncio.to_thread(self._get_one_sync, "signals", "signal_id", signal_id)
        if row and row.get("terminal_reason") == "CENSORED_AFTER_ENTRY":
            row["state"] = "CENSORED_AFTER_ENTRY"
        return row

    async def set_signal_telegram_root(
        self, signal_id: str, topic_id: int | None, message_id: int, *, chat_id: str, published_at_ms: int,
    ) -> None:
        def write():
            with self._connection() as connection:
                connection.execute("""
                    UPDATE signals SET tg_topic_id=?,tg_root_msg_id=?,tg_chat_id=?,tg_published_at_ms=?,tg_ack_ms=?
                    WHERE signal_id=? AND tg_root_msg_id IS NULL
                """, (topic_id, message_id, chat_id, published_at_ms, published_at_ms, signal_id))
        await self._run_write(write)

    @staticmethod
    def _record_first_touch(connection, signal_id: str, stamp: int, exchange: str, source: str) -> None:
        connection.execute("""
            UPDATE signals
            SET first_touch_ms=?,first_touch_exchange=?,first_touch_source=?,
                vst_touched_before_submit=CASE
                    WHEN ?<vst_attempt_ms THEN 1 ELSE vst_touched_before_submit
                END
            WHERE signal_id=? AND (first_touch_ms IS NULL OR first_touch_ms>?
                  OR (first_touch_ms=? AND first_touch_source='candle_close_bound' AND ?='agg_trade'))
        """, (stamp, exchange, source, stamp, signal_id, stamp, stamp, source))

    async def record_first_touch(self, signal_id: str, stamp: int, *, exchange: str, source: str) -> None:
        def write():
            with self._connection() as connection:
                self._record_first_touch(connection, signal_id, stamp, exchange, source)
        await self._run_write(write)
