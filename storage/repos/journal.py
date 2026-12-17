from typing import Any, TYPE_CHECKING
"""SQLite journal repository operations."""

import asyncio
import json
import time
from typing import Any, Optional
from storage import trade_journal



class JournalRepository:

    if TYPE_CHECKING:
        def __getattr__(self, name: str) -> Any: ...
    async def activate_rules(self, fingerprint: str, now_ms: int) -> int:
        def write():
            with self._connection() as db:
                db.execute("""
                    INSERT INTO service_state(key,value) VALUES('active_rules',?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    WHERE json_extract(service_state.value,'$.fingerprint') !=
                          json_extract(excluded.value,'$.fingerprint')
                """, (json.dumps({"fingerprint": fingerprint, "since_ms": now_ms}),))
                return db.execute("""
                    SELECT json_extract(value,'$.since_ms') FROM service_state WHERE key='active_rules'
                """).fetchone()[0]
        return await self._run_write(write)

    async def telegram_update_offset(self) -> int:
        rows = await asyncio.to_thread(
            self._read_rows, "SELECT value FROM service_state WHERE key='telegram_update_offset'",
        )
        return int(rows[0]["value"]) if rows else 0

    async def save_telegram_update_offset(self, offset: int) -> None:
        def write():
            with self._connection() as db:
                db.execute("""
                    INSERT INTO service_state(key,value) VALUES('telegram_update_offset',?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                    WHERE CAST(excluded.value AS INTEGER)>CAST(service_state.value AS INTEGER)
                """, (str(offset),))
        await self._run_write(write)

    async def get_or_init_followup_watermark(self, now_ms: int) -> int:
        def write():
            with self._connection() as connection:
                connection.execute("""
                    INSERT OR IGNORE INTO service_state (key,value) VALUES ('trade_followup_watermark_ms',?)
                """, (str(now_ms),))
                connection.execute("""
                    UPDATE trade_events SET tg_state='SKIPPED_INFO',tg_retry_at_ms=NULL
                    WHERE kind NOT IN (SELECT value FROM json_each(?))
                      AND tg_state IN ('PENDING','RETRY','SENDING','AMBIGUOUS_VERIFY','ROOT_UNAVAILABLE')
                """, (json.dumps(sorted(trade_journal.TELEGRAM_EVENT_KINDS)),))
                row = connection.execute("""
                    SELECT value FROM service_state WHERE key='trade_followup_watermark_ms'
                """).fetchone()
                return int(row["value"])
        return await self._run_write(write)

    async def skip_expired_ambiguous_followups(self, now_ms: int) -> None:
        def write():
            with self._connection() as connection:
                connection.execute("""
                    UPDATE trade_events SET tg_state='SKIPPED_AMBIGUOUS',tg_retry_at_ms=NULL
                    WHERE tg_state='AMBIGUOUS_VERIFY'
                      AND COALESCE(tg_retry_at_ms, event_ts_ms + 120000)<=?
                """, (now_ms,))
        await self._run_write(write)

    async def pending_trade_events_for_telegram(self, watermark_ms: int, limit: int = 20) -> list[dict[str, Any]]:
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT e.*,s.symbol,s.direction,s.tg_chat_id,s.tg_topic_id,s.tg_root_msg_id
            FROM trade_events e JOIN signals s ON s.signal_id=e.signal_id
            WHERE e.event_ts_ms>=? AND e.kind IN (SELECT value FROM json_each(?))
              AND e.tg_state IN ('PENDING','RETRY')
              AND COALESCE(e.tg_retry_at_ms,0)<=?
              AND s.tg_root_msg_id IS NOT NULL AND s.tg_chat_id IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 FROM trade_events pause WHERE pause.signal_id=e.signal_id
                    AND pause.tg_state IN ('AMBIGUOUS_VERIFY','ROOT_UNAVAILABLE','SENDING')
              )
              AND NOT EXISTS (
                  SELECT 1 FROM trade_events prior
                  WHERE prior.signal_id=e.signal_id AND prior.event_ts_ms>=?
                    AND prior.tg_state IN ('PENDING','RETRY')
                    AND (prior.event_ts_ms,prior.id)<(e.event_ts_ms,e.id)
              )
            ORDER BY e.event_ts_ms ASC,e.id ASC LIMIT ?
        """, (watermark_ms, json.dumps(sorted(trade_journal.TELEGRAM_EVENT_KINDS)),
              time.time_ns() // 1_000_000, watermark_ms, limit))
        return [dict(row) for row in rows]

    async def claim_simultaneous_track_close(self, row: dict[str, Any]) -> list[dict[str, Any]]:
        tracks = ("TRACK_A_BE", "TRACK_B_HOLD", "TRACK_C_BE_1R")
        if row.get("kind") != "TRACK_CLOSED" or row.get("track") not in tracks:
            return []
        def write():
            now_ms = time.time_ns() // 1_000_000
            with self._connection() as connection:
                siblings = connection.execute("""
                    SELECT e.*,s.symbol,s.direction,s.tg_chat_id,s.tg_topic_id,s.tg_root_msg_id
                    FROM trade_events e JOIN signals s ON s.signal_id=e.signal_id
                    WHERE e.signal_id=? AND e.source=? AND e.kind='TRACK_CLOSED'
                      AND e.event_ts_ms=? AND COALESCE(e.reason,'')=COALESCE(?,'')
                      AND e.id!=? AND e.track IN ('TRACK_A_BE','TRACK_B_HOLD','TRACK_C_BE_1R')
                      AND (e.tg_state='PENDING' OR (e.tg_state='RETRY' AND COALESCE(e.tg_retry_at_ms,0)<=?))
                    ORDER BY e.id ASC
                """, (row["signal_id"], row["source"], row["event_ts_ms"], row.get("reason"), row["id"], now_ms)).fetchall()
                if not siblings:
                    return []
                claim_ids = [row["id"], *(s["id"] for s in siblings)]
                changed = connection.execute("""
                    UPDATE trade_events SET tg_state='SENDING'
                    WHERE id IN (SELECT value FROM json_each(?)) AND tg_state IN ('PENDING','RETRY') AND NOT EXISTS (
                        SELECT 1 FROM trade_events pause WHERE pause.signal_id=?
                          AND pause.tg_state IN ('AMBIGUOUS_VERIFY','ROOT_UNAVAILABLE','SENDING')
                    )
                """, (json.dumps(claim_ids), row["signal_id"]))
                if changed.rowcount != len(claim_ids):
                    connection.rollback()
                    return []
                if row.get("source") == trade_journal.MODEL:
                    connection.execute("""
                        UPDATE trade_events SET tg_state='SKIPPED_INFO',tg_retry_at_ms=NULL
                        WHERE signal_id=? AND source='candle_simulation' AND kind='POSITION_CLOSED'
                          AND event_ts_ms=? AND tg_state IN ('PENDING','RETRY')
                    """, (row["signal_id"], row["event_ts_ms"]))
                return [dict(s) for s in siblings]
        return await self._run_write(write)

    async def claim_trade_followup(self, event_id: int) -> bool:
        def write():
            with self._connection() as connection:
                meta = connection.execute(
                    "SELECT signal_id,source,kind,event_ts_ms FROM trade_events WHERE id=?",
                    (event_id,),
                ).fetchone()
                if meta is not None and meta["source"] == trade_journal.MODEL and meta["kind"] == "POSITION_CLOSED":
                    has_track_close = connection.execute("""
                        SELECT 1 FROM trade_events
                        WHERE signal_id=? AND source='candle_simulation' AND kind='TRACK_CLOSED'
                          AND event_ts_ms=? LIMIT 1
                    """, (meta["signal_id"], meta["event_ts_ms"])).fetchone()
                    if has_track_close is not None:
                        connection.execute("""
                            UPDATE trade_events SET tg_state='SKIPPED_INFO',tg_retry_at_ms=NULL
                            WHERE id=? AND tg_state IN ('PENDING','RETRY')
                        """, (event_id,))
                        return False
                changed = connection.execute("""
                    UPDATE trade_events SET tg_state='SENDING'
                    WHERE id=? AND tg_state IN ('PENDING','RETRY') AND NOT EXISTS (
                        SELECT 1 FROM trade_events pause WHERE pause.signal_id=trade_events.signal_id
                          AND pause.tg_state IN ('AMBIGUOUS_VERIFY','ROOT_UNAVAILABLE','SENDING')
                    )
                """, (event_id,))
                if changed.rowcount == 1 and meta is not None and meta["source"] == trade_journal.MODEL and meta["kind"] == "TRACK_CLOSED":
                    connection.execute("""
                        UPDATE trade_events SET tg_state='SKIPPED_INFO',tg_retry_at_ms=NULL
                        WHERE signal_id=? AND source='candle_simulation' AND kind='POSITION_CLOSED'
                          AND event_ts_ms=? AND tg_state IN ('PENDING','RETRY')
                    """, (meta["signal_id"], meta["event_ts_ms"]))
                return changed.rowcount == 1
        return await self._run_write(write)

    async def finish_trade_followup(
        self, event_id: int | tuple[int, ...] | list[int], status: str, *, message_id: int | None = None, retry_at_ms: int | None = None,
    ) -> None:
        if status == "AMBIGUOUS_VERIFY":
            retry_at_ms = time.time_ns() // 1_000_000 + 120_000
        ids = trade_journal.normalize_followup_ids(event_id)
        if not ids:
            return
        def write():
            with self._connection() as connection:
                connection.execute("""
                    UPDATE trade_events SET tg_state=?,tg_message_id=?,tg_retry_at_ms=?
                    WHERE id IN (SELECT value FROM json_each(?)) AND tg_state='SENDING'
                """, (status, message_id, retry_at_ms, json.dumps(ids)))
        await self._run_write(write)

    async def record_trade_events(self, signal_id: str, events, *, source: str = trade_journal.MODEL) -> None:
        def write():
            with self._connection() as connection:
                trade_journal.write_events(connection, signal_id, source, events)
        await self._run_write(write)

    async def record_ab_outcomes(
        self,
        *,
        signal_id: str,
        track_a: dict[str, Any] | None,
        track_b: dict[str, Any] | None,
        track_c: dict[str, Any] | None = None,
        close_signal: bool = False,
        events=(),
        data_watermark_ms: int | None = None,
    ) -> None:
        """Persist paired track outcomes and the final events in one transaction."""
        await self._run_write(self._record_ab_outcomes_sync, signal_id, track_a, track_b, track_c, close_signal, events, data_watermark_ms)

    @staticmethod
    def _close_model_tracks(connection, signal_id, track_a, track_b, track_c):
        if track_a is None or track_b is None:
            raise RuntimeError('Closing a model trade requires both A and B outcomes')
        exits = [track_a["exit_ts_ms"], track_b["exit_ts_ms"]]
        if track_c is not None:
            exits.append(track_c["exit_ts_ms"])
        changed = connection.execute(
            "UPDATE signals SET state='OUTCOME', closed_at_ms=? "
            "WHERE signal_id=? AND state IN ('IN_TRADE','OUTCOME') AND terminal_reason IS NOT 'CENSORED_AFTER_ENTRY'",
            (max(exits), signal_id),
        )
        if changed.rowcount != 1:
            raise ValueError(f"Сигнал не находится в IN_TRADE/OUTCOME: {signal_id}")
        trade_journal.sync_model(connection, signal_id)

    @staticmethod
    def _closed_vst_execution(connection, signal_id):
        vst_exec = None
        vst_row = connection.execute("""
            SELECT w.entry_order_id, w.vst_fill_px, w.realized_pnl_usdt, s.entry_price, s.direction
            FROM working_trades w JOIN signals s USING(signal_id)
            WHERE w.signal_id=? AND w.source='bingx_vst' AND w.state='CLOSED'
        """, (signal_id,)).fetchone()
        if vst_row is not None and vst_row["vst_fill_px"] is not None:
            ref_px = vst_row["entry_price"]
            sign = 1 if vst_row["direction"] == "LONG" else -1
            slip = (
                sign * (vst_row["vst_fill_px"] / ref_px - 1) * 10_000
                if ref_px and ref_px > 0 else None
            )
            vst_exec = (
                vst_row["entry_order_id"], vst_row["vst_fill_px"],
                slip, vst_row["realized_pnl_usdt"],
            )
        return vst_exec

    @staticmethod
    def _save_model_track(connection, signal_id, track_type, outcome, vst_exec, data_watermark_ms):
        vst_fields = vst_exec if track_type == "TRACK_B_HOLD" and vst_exec is not None else (None, None, None, None)
        changed = connection.execute(
            """INSERT INTO trades_outcomes (
                signal_id, track_type, exit_ts_ms, exit_price, exit_reason,
                pnl_pct_net, pnl_r_net, mfe_r, mae_r, bingx_order_id,
                vst_order_id, vst_fill_px, vst_slippage_bps, vst_pnl_usdt, outcome_revision, data_watermark_ms,
                outcome_policy_id,risk_scale,funding_carry_pct,funding_carry_r,pnl_r_net_with_carry
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(signal_id, track_type) DO UPDATE SET
                outcome_revision=COALESCE(trades_outcomes.outcome_revision, 0) + CASE WHEN
                    trades_outcomes.outcome_revision IS NULL
                    OR trades_outcomes.exit_ts_ms IS NOT excluded.exit_ts_ms
                    OR trades_outcomes.exit_price IS NOT excluded.exit_price
                    OR trades_outcomes.exit_reason IS NOT excluded.exit_reason
                    OR trades_outcomes.pnl_pct_net IS NOT excluded.pnl_pct_net
                    OR trades_outcomes.pnl_r_net IS NOT excluded.pnl_r_net
                    OR trades_outcomes.mfe_r IS NOT excluded.mfe_r
                    OR trades_outcomes.mae_r IS NOT excluded.mae_r THEN 1 ELSE 0 END,
                data_watermark_ms=excluded.data_watermark_ms,
                exit_ts_ms=excluded.exit_ts_ms, exit_price=excluded.exit_price,
                exit_reason=excluded.exit_reason, pnl_pct_net=excluded.pnl_pct_net,
                pnl_r_net=excluded.pnl_r_net, mfe_r=excluded.mfe_r,
                mae_r=excluded.mae_r, bingx_order_id=excluded.bingx_order_id,
                vst_order_id=COALESCE(excluded.vst_order_id, trades_outcomes.vst_order_id),
                vst_fill_px=COALESCE(excluded.vst_fill_px, trades_outcomes.vst_fill_px),
                vst_slippage_bps=COALESCE(excluded.vst_slippage_bps, trades_outcomes.vst_slippage_bps),
                vst_pnl_usdt=COALESCE(excluded.vst_pnl_usdt, trades_outcomes.vst_pnl_usdt),
                risk_scale=COALESCE(excluded.risk_scale,trades_outcomes.risk_scale),
                funding_carry_pct=COALESCE(excluded.funding_carry_pct,trades_outcomes.funding_carry_pct),
                funding_carry_r=COALESCE(excluded.funding_carry_r,trades_outcomes.funding_carry_r),
                pnl_r_net_with_carry=excluded.pnl_r_net +
                    COALESCE(excluded.funding_carry_r,trades_outcomes.funding_carry_r)
            WHERE trades_outcomes.outcome_policy_id IS excluded.outcome_policy_id""",
            (
                signal_id, track_type, outcome["exit_ts_ms"], outcome["exit_price"],
                outcome["exit_reason"], outcome.get("pnl_pct_net"),
                outcome.get("pnl_r_net"), outcome.get("mfe_r"),
                outcome.get("mae_r"), outcome.get("bingx_order_id"),
                *vst_fields, data_watermark_ms if data_watermark_ms is not None else outcome["exit_ts_ms"],
                *(outcome.get(name) for name in ("outcome_policy_id", "risk_scale", "funding_carry_pct",
                                                 "funding_carry_r", "pnl_r_net_with_carry")),
            ),
        )

        if not changed.rowcount:
            return
        trade_journal.write_events(connection, signal_id, trade_journal.MODEL, ({
            "kind": "TRACK_CLOSED", "track": track_type, "event_ts_ms": outcome["exit_ts_ms"],
            "price": outcome["exit_price"], "reason": outcome["exit_reason"],
            "details": {"pnl_r": outcome.get("pnl_r_net"), "mfe_r": outcome.get("mfe_r"),
                        "mae_r": outcome.get("mae_r")},
        },), correct_track_close=True)

    def _record_ab_outcomes_sync(
        self, signal_id: str, track_a: dict[str, Any] | None, track_b: dict[str, Any] | None,
        track_c: dict[str, Any] | None, close_signal: bool, events, data_watermark_ms: int | None,
    ) -> None:
        with self._connection() as connection:
            policy = connection.execute(
                "SELECT model_outcome_policy_id FROM signals WHERE signal_id=?", (signal_id,),
            ).fetchone()
            if policy is not None and policy[0] is not None and any(
                outcome is not None and outcome.get("outcome_policy_id") != policy[0]
                for outcome in (track_a, track_b, track_c)
            ):
                raise ValueError(f"Outcome policy mismatch for {signal_id}")
            historical_timeout = close_signal and track_c is not None and connection.execute("""
                SELECT COUNT(DISTINCT track) = 2 FROM trade_events
                WHERE signal_id=? AND source=? AND kind='TRACK_CLOSED'
                  AND reason='TIME_STOP' AND track IN ('TRACK_A_BE','TRACK_B_HOLD')
            """, (signal_id, trade_journal.MODEL)).fetchone()[0]
            trade_journal.sync_model(connection, signal_id, state_event=False)
            trade_journal.write_events(connection, signal_id, trade_journal.MODEL,
                                       (e for e in events if e["kind"] != "TRACK_CLOSED"))
            if close_signal:
                self._close_model_tracks(connection, signal_id, track_a, track_b, track_c)
            tracks_to_save = [("TRACK_A_BE", track_a), ("TRACK_B_HOLD", track_b)]
            if track_c is not None:
                tracks_to_save.append(("TRACK_C_BE_1R", track_c))
            vst_exec = self._closed_vst_execution(connection, signal_id)
            for track_type, outcome in tracks_to_save:
                if outcome is None:
                    continue
                self._save_model_track(connection, signal_id, track_type, outcome, vst_exec, data_watermark_ms)

            if historical_timeout:
                connection.execute("""
                    UPDATE trade_events SET tg_state='SKIPPED_INFO', tg_retry_at_ms=NULL
                    WHERE signal_id=? AND source=? AND tg_state='PENDING'
                      AND (kind='POSITION_CLOSED' OR (kind='TRACK_CLOSED' AND track='TRACK_C_BE_1R'))
                """, (signal_id, trade_journal.MODEL))

    async def pending_outcome_diagnostics(self, now_ms):
        from execution.outcome_diagnostics import diagnosis_deadline

        rows = await asyncio.to_thread(self._read_rows, """
            SELECT o.id,o.exit_reason,o.exit_ts_ms,s.entered_at_ms,s.symbol,s.direction,s.tp1_price,
                   COALESCE(v.vst_slippage_bps, o.vst_slippage_bps) AS slippage_bps,
                   json_extract(s.setup_json,'$.structure_tf') AS structure_tf,
                   json_extract(s.setup_json,'$.context_snapshot.geometry.protective_boundary') AS protective_boundary
            FROM trades_outcomes o JOIN signals s USING(signal_id)
            LEFT JOIN working_trades v ON v.signal_id=s.signal_id AND v.source='bingx_vst'
            WHERE o.diagnostic_tags_json IS NULL
            ORDER BY o.exit_ts_ms LIMIT 200
        """)
        converted = [dict(row) for row in rows]
        return [item for item in converted if diagnosis_deadline(item) <= now_ms]

    async def pending_course_markouts(self, now_ms: int) -> list[dict]:
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT signal_id,symbol,direction,entered_at_ms,entry_fill_px
            FROM signals WHERE (fill_evidence IS NOT NULL OR json_extract(setup_json,'$.entry_mode')='next_open')
              AND markouts_json IS NULL AND entry_fill_px>0
              AND entered_at_ms BETWEEN ? AND ?
            ORDER BY entered_at_ms LIMIT 100
        """, (now_ms - 86_400_000, now_ms - 960_000))
        return [dict(row) for row in rows]

    async def store_course_markouts(self, signal_id: str, values: dict) -> None:
        def write():
            with self._connection() as db:
                db.execute("UPDATE signals SET markouts_json=? WHERE signal_id=? AND markouts_json IS NULL",
                           (json.dumps(values, allow_nan=False), signal_id))
        await self._run_write(write)

    async def save_outcome_tags(self, outcome_id, tags):
        def write():
            with self._connection() as db:
                db.execute("UPDATE trades_outcomes SET diagnostic_tags_json=? WHERE id=?",
                           (json.dumps(tags), outcome_id))
        await self._run_write(write)

    async def pending_missed_diagnostics(self, now_ms):
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT e.id,s.closed_at_ms,s.symbol,s.direction,s.tp1_price,
                   json_extract(s.setup_json,'$.structure_tf') AS structure_tf
            FROM trade_events e JOIN signals s USING(signal_id)
            WHERE e.kind='MISSED' AND e.source='candle_simulation' AND s.tp1_price IS NOT NULL
              AND json_extract(e.details_json,'$.min_gap_to_entry_atr') BETWEEN 0 AND .25
              AND json_type(e.details_json,'$.diagnostic_tags') IS NULL AND s.closed_at_ms<=?
            LIMIT 100
        """, (now_ms - 86_400_000,))
        return [dict(row) for row in rows]

    async def save_missed_tags(self, event_id, tags):
        def write():
            with self._connection() as db:
                db.execute("""
                    UPDATE trade_events SET details_json=json_set(details_json,'$.diagnostic_tags',json(?))
                    WHERE id=? AND kind='MISSED'
                """, (json.dumps(tags), event_id))
        await self._run_write(write)

    async def get_ab_outcome(self, signal_id: str) -> Optional[dict[str, Any]]:
        return await asyncio.to_thread(self._get_one_sync, "outcomes_ab", "signal_id", signal_id)
