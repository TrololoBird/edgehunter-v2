from typing import Any, TYPE_CHECKING
"""SQLite microstructure repository operations."""

import asyncio
import json
import time
from dataclasses import asdict
from typing import Any, Optional
from core.types import AnomalyEvent
from engine.detectors.minute_impulse import TIER1_MINUTE_KINDS
from engine.detectors.pump_dump import HorizonOutcome, OUTCOME_HORIZONS, SHADOW_SIGNAL_TYPES
from storage.repos import runtime
from storage.repos.json_values import _json_value



class MicrostructureRepository:

    if TYPE_CHECKING:
        def __getattr__(self, name: str) -> Any: ...
    async def major_move_cooldowns(self) -> dict[tuple[str, str], int]:
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT key,value FROM service_state WHERE key GLOB 'major_move:*'
        """)
        return {(symbol, direction): int(value) for key, value in rows
                for _, symbol, direction in (key.split(":"),)}

    async def mark_major_move_delivered(self, symbol: str, direction: str, stamp: int) -> None:
        def write():
            with self._connection() as db:
                db.execute("""
                    INSERT INTO service_state (key,value) VALUES (?,?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value
                """, (f"major_move:{symbol}:{direction}", str(stamp)))
        await self._run_write(write)

    async def recent_card_anomalies(self, symbol: str, as_of_ms: int) -> list[dict[str, Any]]:
        rows = await asyncio.to_thread(self._read_rows, """
            WITH ranked AS (
                SELECT kind, z_score, ts_ms,
                       ROW_NUMBER() OVER (PARTITION BY kind ORDER BY ts_ms DESC, rowid DESC) AS ordinal
                FROM microstructure_events
                WHERE family='anomaly' AND symbol=? AND ts_ms BETWEEN ? AND ?
                  AND kind IN ('price_z', 'oi_qty_5m_z') AND z_score IS NOT NULL
                  AND COALESCE(json_extract(context_json, '$.evaluated_ms'), ts_ms)<=?
            )
            SELECT kind, z_score, ts_ms FROM ranked WHERE ordinal=1 ORDER BY ts_ms DESC, kind
        """, (symbol, as_of_ms - 30 * 60_000, as_of_ms, as_of_ms))
        return [dict(row) for row in rows]

    async def recent_course_events(self, symbol: str, as_of_ms: int) -> tuple[list[dict], list[dict]]:
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT kind,ts_ms,z_score,NULL AS direction,NULL AS level_tf
            FROM microstructure_events
            WHERE symbol=:symbol AND family='anomaly' AND kind IN ('price_z','oi_qty_5m_z')
              AND ts_ms BETWEEN :half_hour AND :stamp AND z_score IS NOT NULL
              AND COALESCE(evaluated_ms,json_extract(context_json,'$.evaluated_ms'),ts_ms)<=:stamp
            UNION ALL
            SELECT json_extract(event_json,'$.kind'),event_ms,NULL,
                   json_extract(event_json,'$.direction'),json_extract(event_json,'$.level_tf')
            FROM breakout_zone_watch
            WHERE symbol=:symbol AND event_ms BETWEEN :hour AND :stamp
              AND observed_ms<=:stamp
              AND json_extract(event_json,'$.level_tf') IN ('1h','4h')
              AND json_extract(event_json,'$.kind') IN ('RECLAIMED','DISPLACED')
        """, {"symbol": symbol, "stamp": as_of_ms, "half_hour": as_of_ms - 1_800_000,
              "hour": as_of_ms - 3_600_000})
        return ([dict(row) for row in rows if row["level_tf"] is None],
                [dict(row) for row in rows if row["level_tf"] is not None])

    async def write_anomaly(self, event: AnomalyEvent) -> None:
        await self._run_write(self._write_anomaly_sync, event)

    def _write_anomaly_sync(self, event: AnomalyEvent) -> None:
        with self._connection() as connection:
            connection.execute(
                """INSERT INTO microstructure_events (
                       family,event_id,symbol,ts_ms,kind,z_score,value_usd,near_zone_id,near_zone_label,
                       in_zone,zone_distance_atr,context_json
                   ) VALUES ('anomaly', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(event_id) DO UPDATE SET symbol=excluded.symbol, ts_ms=excluded.ts_ms,
                   kind=excluded.kind, z_score=excluded.z_score, value_usd=excluded.value_usd,
                   near_zone_id=excluded.near_zone_id, near_zone_label=excluded.near_zone_label,
                   in_zone=excluded.in_zone, zone_distance_atr=excluded.zone_distance_atr,
                   context_json=excluded.context_json
                   WHERE microstructure_events.context_json IS NULL""",
                (
                    event.event_id, event.symbol, event.ts_ms, event.kind, event.z_score,
                    event.value_usd, event.near_zone_id, event.near_zone_label,
                    None if event.in_zone is None else int(event.in_zone), event.zone_distance_atr,
                    json.dumps(event.context) if event.context is not None else None,
                ),
            )

    async def minute_alert_rows(self, since_ms, *, delivered=False):
        def read():
            with self._read_connection() as db:
                if delivered:
                    rows = db.execute("""SELECT * FROM minute_alert_candidates WHERE delivered_ms>=?
                                         ORDER BY delivered_ms,id""", (since_ms,))
                else:
                    rows = db.execute("""SELECT * FROM minute_alert_candidates WHERE received_ms>=?
                                         AND delivered_ms IS NULL AND reject_reason IS NULL AND outbox_id IS NULL
                                         AND delivery_channel='telegram'
                                         ORDER BY received_ms,id""", (since_ms,))
                return [json.loads(row["payload"]) | {
                    key: row[key] for key in ("id", "received_ms", "delivered_ms")
                } for row in rows]
        return await asyncio.to_thread(read)

    async def finish_minute_alert(self, row, *, reason=None, delivered_ms=None):
        def write():
            with self._connection() as db:
                db.execute("""UPDATE minute_alert_candidates SET reject_reason=?, delivered_ms=?, payload=?
                              WHERE id=? AND delivered_ms IS NULL AND reject_reason IS NULL AND outbox_id IS NULL""",
                           (reason, delivered_ms, json.dumps(row), row["id"]))
                if delivered_ms is not None:
                    db.execute("""UPDATE microstructure_events SET delivered_ms=?
                                  WHERE family='minute' AND symbol=? AND direction=? AND ts_ms=? AND kind=?
                                    AND delivered_ms IS NULL""",
                               (delivered_ms, row["symbol"], row["direction"], row["ts_ms"], row["kind"]))
        await self._run_write(write)

    async def load_minute_waves(self):
        rows = await asyncio.to_thread(self._read_rows, "SELECT symbol,state_json FROM minute_impulse_waves")
        return {row["symbol"]: json.loads(row["state_json"]) for row in rows}

    @staticmethod
    def _link_minute_delivery(db, candidate_id, outbox_id):
        db.execute("UPDATE minute_alert_candidates SET outbox_id=? WHERE id=?", (outbox_id, candidate_id))
        db.execute("""
            UPDATE microstructure_events SET outbox_id=?,tg_delivery_status='PENDING'
            WHERE family='minute' AND (symbol,direction,ts_ms,kind) = (
                SELECT symbol,direction,ts_ms,json_extract(payload,'$.kind')
                FROM minute_alert_candidates WHERE id=?
            )
        """, (outbox_id, candidate_id))

    @staticmethod
    def _save_minute_wave(db, symbol, wave):
        if wave is None:
            db.execute("DELETE FROM minute_impulse_waves WHERE symbol=?", (symbol,))
            return
        db.execute("""INSERT INTO minute_impulse_waves(symbol,state_json) VALUES (?,?)
                      ON CONFLICT(symbol) DO UPDATE SET state_json=excluded.state_json""",
                   (symbol, json.dumps(asdict(wave), allow_nan=False)))

    def _save_minute_candidate(self, db, symbol, item, received_ms, evaluated_ms, oi15, tier1_delivery):
        event, observed, reason, channel, episode = item
        if observed:
            cursor = db.execute("""
                INSERT OR IGNORE INTO microstructure_events
                (family,symbol,direction,ts_ms,kind,episode_ms,price,turnover,rvol,imbalance,
                 oi15,received_ms,evaluated_ms)
                VALUES ('minute',?,?,?,?,?,?,?,?,?,?,?,?)
            """, (symbol, event.direction, event.ts_ms, event.kind, episode, event.price,
                  event.turnover, event.rvol, event.imbalance, oi15, received_ms, evaluated_ms))
            if not cursor.rowcount:
                return
        payload = asdict(event) | {"raw_kind": event.kind, "evaluated_ms": evaluated_ms,
                                   "oi15": oi15, "episode_ms": episode, "wave_fsm": True}
        candidate = db.execute("""
            INSERT INTO minute_alert_candidates
            (symbol,direction,ts_ms,received_ms,payload,reject_reason,delivery_channel)
            VALUES (?,?,?,?,?,?,?)
        """, (symbol, event.direction, event.ts_ms, received_ms,
              json.dumps(payload, allow_nan=False), reason, channel))
        if tier1_delivery is not None and event.kind in TIER1_MINUTE_KINDS and reason is None and channel == "telegram":
            outbox = db.execute("""
                INSERT INTO delivery_outbox(created_at_ms,payload_json) VALUES (?,?)
            """, (time.time_ns() // 1_000_000, json.dumps(tier1_delivery, allow_nan=False)))
            self._link_minute_delivery(db, candidate.lastrowid, outbox.lastrowid)

    async def save_minute_batch(self, symbol, wave, wave_changed, candidates, received_ms, evaluated_ms, oi15,
                                *, tier1_delivery=None):
        def write():
            with self._connection() as db:
                if wave_changed:
                    self._save_minute_wave(db, symbol, wave)
                for item in candidates:
                    self._save_minute_candidate(db, symbol, item, received_ms, evaluated_ms, oi15, tier1_delivery)
        await self._run_write(write)

    async def load_zone_watches(self, symbol):
        rows = await asyncio.to_thread(
            self._read_rows,
            "SELECT zone_id,status,state_json FROM breakout_zone_watch WHERE symbol=?",
            (symbol,),
        )
        return [dict(row) for row in rows]

    async def archived_zone_ids(self, symbol, zone_ids):
        if not zone_ids:
            return set()
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT z.zone_id FROM json_each(?) AS ids
            JOIN breakout_zone_latches z ON z.symbol=? AND z.zone_id=ids.value
        """, (json.dumps(zone_ids), symbol))
        return {row["zone_id"] for row in rows}

    async def save_zone_watches(self, rows, observed_ms, retired):
        def write():
            with self._connection() as db:
                db.executemany("""DELETE FROM breakout_zone_watch
                                  WHERE symbol=? AND zone_id=? AND status IN ('INTACT','SWEEP_PENDING')""", retired)
                db.executemany("""
                    INSERT INTO breakout_zone_watch
                        (symbol,zone_id,status,state_json,event_ms,observed_ms,event_json,delivery_reason)
                    SELECT ?,?,?,?,?,?,?,?
                    WHERE NOT EXISTS (SELECT 1 FROM breakout_zone_latches WHERE symbol=? AND zone_id=?)
                    ON CONFLICT(symbol,zone_id) DO UPDATE SET status=excluded.status,
                        state_json=excluded.state_json, event_ms=excluded.event_ms,
                        observed_ms=excluded.observed_ms, event_json=excluded.event_json,
                        delivery_reason=excluded.delivery_reason
                    WHERE breakout_zone_watch.status IN ('INTACT','SWEEP_PENDING')
                """, [(state.symbol, state.zone_id, state.status, json.dumps(asdict(state), allow_nan=False),
                       event.ts_ms if event else None,
                       observed_ms if event else state.last_ms if state.status == "COMPLETED" else None,
                       json.dumps({**asdict(event), "detected_at_ms": observed_ms, "bar_close_ms": event.ts_ms},
                                  allow_nan=False) if event else None,
                       "sweep_expired" if state.status == "COMPLETED" else None, state.symbol, state.zone_id)
                      for state, event in rows])
        await self._run_write(write)

    async def prune_zone_watches(self, cutoff_ms, allowed_tfs):
        def write():
            with self._connection() as db:
                db.execute("""
                    DELETE FROM breakout_zone_watch
                    WHERE status IN ('INTACT','SWEEP_PENDING')
                      AND COALESCE(json_extract(state_json, '$.tf'), '') NOT IN (SELECT value FROM json_each(?))
                """, (json.dumps(sorted(allowed_tfs)),))
                db.execute("""
                    UPDATE breakout_zone_watch
                    SET status='COMPLETED', delivery_reason='sweep_expired',
                        observed_ms=json_extract(state_json, '$.last_ms'),
                        state_json=json_set(state_json, '$.status', 'COMPLETED')
                    WHERE status='SWEEP_PENDING'
                      AND json_extract(state_json, '$.sweep_deadline_ms') IS NULL
                """)
                rows = [tuple(row) for row in db.execute("""
                    SELECT symbol,zone_id FROM breakout_zone_watch
                    WHERE status IN ('COMPLETED','BROKEN')
                      AND COALESCE(delivered_ms, observed_ms, event_ms) < ?
                """, (cutoff_ms,))]
                db.executemany("INSERT OR IGNORE INTO breakout_zone_latches VALUES (?,?)", rows)
                db.executemany("DELETE FROM breakout_zone_watch WHERE symbol=? AND zone_id=?", rows)
                return rows
        return await self._run_write(write)

    async def pending_zone_alerts(self):
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT symbol,zone_id,event_ms,COALESCE(observed_ms,event_ms) AS observed_ms,event_json
            FROM breakout_zone_watch
            WHERE status IN ('RECLAIMED','DISPLACED') AND COALESCE(delivery_reason,'') != 'QUEUED'
            ORDER BY COALESCE(observed_ms,event_ms),event_ms,symbol,zone_id
        """)
        return [dict(row) for row in rows]

    async def mark_zone_alerts_queued(self, keys):
        def write():
            with self._connection() as db:
                db.executemany("""
                    UPDATE breakout_zone_watch SET delivery_reason='QUEUED'
                    WHERE symbol=? AND zone_id=? AND status IN ('RECLAIMED','DISPLACED')
                """, [(symbol, zone_id) for symbol, zone_id in keys])
        await self._run_write(write)

    async def recently_delivered_zone_symbols(self, since_ms):
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT DISTINCT symbol FROM breakout_zone_watch WHERE delivered_ms>?
        """, (since_ms,))
        return {row["symbol"] for row in rows}

    async def finish_zone_alerts(self, outcomes):
        def write():
            with self._connection() as db:
                db.executemany("""
                    UPDATE breakout_zone_watch SET
                        status=CASE status WHEN 'RECLAIMED' THEN 'COMPLETED' ELSE 'BROKEN' END,
                        delivered_ms=?,delivery_reason=?
                    WHERE symbol=? AND zone_id=? AND status IN ('RECLAIMED','DISPLACED')
                """, [(delivered, reason, symbol, zone_id) for (symbol, zone_id), delivered, reason in outcomes])
        await self._run_write(write)

    async def save_pump_dump_state(self, signal: Any, state: dict[str, Any], config_hash: str,
                                   *, delivery_status: str = "NOT_QUEUED") -> None:
        await self._run_write(self._save_pump_dump_sync, signal, state, config_hash, delivery_status)

    async def pending_market_dump_batch(self) -> list[dict[str, Any]]:
        rows = await asyncio.to_thread(
            self._read_rows,
            """SELECT p.*, e.detected_ms FROM microstructure_events e
               JOIN pump_dump_signals p ON p.signal_id=e.signal_id
               WHERE e.family='phase' AND e.tg_delivery_status='BATCH_PENDING'
               ORDER BY e.detected_ms,e.signal_id""",
        )
        return [dict(row) for row in rows]

    async def expire_market_dump_batch(self, cutoff_ms: int) -> None:
        def write():
            with self._connection() as db:
                db.execute("""
                    UPDATE microstructure_events SET tg_delivery_status='EXPIRED'
                    WHERE family='phase' AND tg_delivery_status='BATCH_PENDING' AND detected_ms<=?
                """, (cutoff_ms,))
        await self._run_write(write)

    async def pump_dump_phases(self) -> dict[str, str]:
        rows = await asyncio.to_thread(
            self._read_rows, "SELECT symbol,json_extract(state_json,'$.phase') AS phase FROM pump_dump_state",
        )
        return {row["symbol"]: row["phase"] for row in rows if row["phase"] is not None}

    async def pump_dump_tags(self) -> dict[str, tuple[str, ...]]:
        rows = await asyncio.to_thread(
            self._read_rows, "SELECT symbol,json_extract(state_json,'$.tags') AS tags_json FROM pump_dump_state",
        )
        result: dict[str, tuple[str, ...]] = {}
        for row in rows:
            raw = row["tags_json"]
            if not raw:
                continue
            try:
                parsed = json.loads(raw) if isinstance(raw, str) else raw
            except (ValueError, TypeError):
                continue
            if isinstance(parsed, list) and parsed:
                result[row["symbol"]] = tuple(str(item) for item in parsed)
        return result

    async def prune_stale_pump_dump_states(
        self, config_hash: str, cutoff_ms: int, *, legacy_config_hash: str | None = None,
    ) -> int:
        def write() -> int:
            with self._connection() as connection:
                cur = connection.execute(
                    """DELETE FROM pump_dump_state
                       WHERE config_hash NOT IN (?, ?)
                          OR (
                              COALESCE(json_extract(state_json, '$.phase'), 'NEUTRAL') != 'NEUTRAL'
                              AND MAX(
                                  COALESCE(json_extract(state_json, '$.last_bar_ts_ms'), 0),
                                  COALESCE(json_extract(state_json, '$.last_5m_bar_ts_ms'), 0)
                              ) < ?
                          )""",
                    (config_hash, legacy_config_hash or config_hash, int(cutoff_ms)),
                )
                return cur.rowcount
        return await self._run_write(write)

    async def load_pump_dump_state(
        self, config_hash: str, since_ms: int, *, legacy_config_hash: str | None = None,
    ) -> tuple[list, list]:
        return await asyncio.to_thread(self._load_pump_dump_state_sync, config_hash, since_ms, legacy_config_hash)

    def _load_pump_dump_state_sync(self, config_hash: str, since_ms: int, legacy_config_hash: str | None) -> tuple[list, list]:
        with self._read_connection() as connection:
            states = connection.execute(
                "SELECT state_json FROM pump_dump_state WHERE config_hash IN (?, ?)",
                (config_hash, legacy_config_hash or config_hash),
            ).fetchall()
            cooldowns = connection.execute(
                """SELECT symbol, signal_type, MAX(ts_ms) AS ts_ms FROM pump_dump_signals
                   WHERE ts_ms >= ? GROUP BY symbol, signal_type""", (since_ms,),
            ).fetchall()
            return [json.loads(row[0]) for row in states], [dict(row) for row in cooldowns]

    def _save_pump_dump_sync(self, signal: Any, state: Optional[dict[str, Any]], config_hash: Optional[str],
                             delivery_status: str = "NOT_QUEUED") -> None:
        with self._connection() as connection:
            if state is not None:
                connection.execute(
                    """INSERT INTO pump_dump_state(symbol, config_hash, state_json) VALUES (?, ?, ?)
                       ON CONFLICT(symbol) DO UPDATE SET config_hash=excluded.config_hash,
                       state_json=excluded.state_json""",
                    (state["symbol"], config_hash, json.dumps(state, allow_nan=False)),
                )
            if signal is None:
                return
            inserted = connection.execute(
                """INSERT OR IGNORE INTO microstructure_events (
                    family,signal_id,ts_ms,symbol,signal_type,direction,prev_state,phase,config_hash,
                    soft_score,price_last,bid1,ask1,is_perp_only,pump_pct_from_base,vwap_dist_pct,
                    poc_dist_pct,mss_level,rvol_15m,vol_z_15m,eff_ratio,upper_wick,oi_coin,oi_usd,
                    oi_chg_15m,oi_chg_1h,oi_chg_4h,funding_8h_norm,funding_interval_h,
                    funding_window_tag,perp_norm_delta_15m,spot_norm_delta_15m,liq_short_5m_usd,
                    liq_long_5m_usd,top_pos_ls_ratio,global_acc_ls_ratio,spread_bps,obi_20,lvi_bid,
                    rules_json,invalidated_by_signal_id,entry_price,sl_price,tp1_price,tp2_price,rr_net,detected_ms
                ) VALUES ('phase',?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    signal.signal_id, int(signal.ts_ms), signal.symbol, signal.signal_type,
                    signal.direction, signal.prev_state, signal.phase, signal.config_hash,
                    int(signal.soft_score), float(signal.price_last), signal.bid1, signal.ask1,
                    int(bool(signal.is_perp_only)), float(signal.pump_pct_from_base),
                    signal.vwap_dist_pct, signal.poc_dist_pct, signal.mss_level,
                    float(signal.rvol_15m), float(signal.vol_z_15m), float(signal.eff_ratio),
                    float(signal.upper_wick), signal.oi_coin, signal.oi_usd, signal.oi_chg_15m,
                    signal.oi_chg_1h, signal.oi_chg_4h, signal.funding_8h_norm,
                    signal.funding_interval_h, signal.funding_window_tag,
                    signal.perp_norm_delta_15m, signal.spot_norm_delta_15m,
                    float(signal.liq_short_5m_usd), float(signal.liq_long_5m_usd),
                    signal.top_pos_ls_ratio, signal.global_acc_ls_ratio, signal.spread_bps,
                    signal.obi_20, signal.lvi_bid, _json_value(list(signal.rules_matched), "[]"),
                    signal.invalidated_by_signal_id, signal.entry_price, signal.sl_price,
                    signal.tp1_price, signal.tp2_price, signal.rr_net, time.time_ns() // 1_000_000,
                ),
            )

            context_json = None
            if inserted.rowcount:
                if signal.signal_type in SHADOW_SIGNAL_TYPES:
                    outcome_method = "shadow_market_v1"
                elif signal.signal_type == "BSE_SHORT":
                    outcome_method = "bse_market_v1"
                else:
                    outcome_method = "entry_touch_v2"
                plan = signal.pump_trade_plan if signal.sl_price is not None else None
                context_json = _json_value({
                    "outcome_method": outcome_method,
                    "plan": plan,
                    "local_hl_5m": signal.local_hl_5m,
                    "spot_cvd_status": signal.spot_cvd_status,
                    "funding_source": signal.funding_source,
                    "binance_funding_8h": signal.funding_8h_norm,
                    "binance_funding_raw": signal.binance_funding_raw,
                    "cross_venue_funding_8h": signal.cross_venue_funding_8h,
                    "funding_venues_count": signal.funding_venues_count,
                }, None)

            connection.execute("""
                UPDATE microstructure_events
                SET bar_close_ms=?,lag_move_pct=?,oi_adv_available=?,observation_kind=?,is_trade_entry=?,
                    tg_delivery_status=COALESCE(tg_delivery_status,?),
                    context_json=COALESCE(context_json,?)
                WHERE family='phase' AND signal_id=?
            """, (signal.bar_close_ms, signal.lag_move_pct, signal.oi_adv_available,
                  signal.observation_kind, signal.is_trade_entry, delivery_status,
                  context_json, signal.signal_id))

    async def pending_pump_dump_signals(
        self, *, since_ms: int, before_ms: int | None = None, limit: int = -1,
    ) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._pending_pump_dump_signals_sync, since_ms, before_ms, limit)

    def _pending_pump_dump_signals_sync(
        self, since_ms: int, before_ms: int | None, limit: int,
    ) -> list[dict[str, Any]]:
        with self._read_connection() as connection:
            rows = connection.execute(
                """SELECT s.signal_id,s.ts_ms,s.symbol,s.direction,s.entry_price,s.sl_price,s.tp1_price,
                          s.config_hash,s.signal_type,s.vwap_dist_pct,s.spread_bps,
                          json_extract(m.context_json, '$.outcome_method') AS outcome_method,
                          GROUP_CONCAT(o.horizon) AS done_horizons
                   FROM pump_dump_signals s
                   JOIN microstructure_events m ON m.family='phase' AND m.signal_id=s.signal_id
                   LEFT JOIN pump_dump_outcomes o ON o.signal_id = s.signal_id
                       AND o.horizon IN (SELECT value FROM json_each(?))
                   WHERE s.ts_ms >= ? AND (? IS NULL OR s.ts_ms < ?) AND s.direction IN ('LONG','SHORT')
                   GROUP BY s.signal_id HAVING COUNT(o.horizon) < ?
                   ORDER BY s.ts_ms,s.signal_id LIMIT ?""",
                (json.dumps(list(OUTCOME_HORIZONS)), since_ms, before_ms, before_ms, len(OUTCOME_HORIZONS), limit),
            ).fetchall()
            return [dict(row) for row in rows]

    async def record_pump_dump_outcome(
        self, signal_id: str, horizon: str, evaluated_at_ms: int,
        entry_price: float, outcome: HorizonOutcome, variants: dict[str, HorizonOutcome] | None = None,
    ) -> None:
        await self._run_write(
            self._record_pump_dump_outcome_sync,
            signal_id, horizon, evaluated_at_ms, entry_price, outcome, variants,
        )

    def _record_pump_dump_outcome_sync(
        self, signal_id: str, horizon: str, evaluated_at_ms: int,
        entry_price: float, outcome: HorizonOutcome, variants: dict[str, HorizonOutcome] | None = None,
    ) -> None:
        with self._connection() as connection:
            connection.executemany(
                """INSERT OR IGNORE INTO pump_dump_outcomes (
                    signal_id,horizon,evaluated_at_ms,entry_price,mfe_pct,mae_pct,ret_close_pct,failure_tag,
                    net_ret_close_pct,intrabar_exit_ambiguous,window_close_pct
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                [(signal_id, label, int(evaluated_at_ms), float(entry_price), *result)
                 for label, result in {horizon: outcome,
                                        **(variants or {})}.items()],
            )

    async def load_macro_rebound_checkpoint(self) -> dict | None:
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT payload_json FROM runtime_snapshots WHERE kind='detector' AND snapshot_key='macro_rebound'
        """)
        return json.loads(rows[0]["payload_json"]) if rows else None

    async def save_macro_rebound_checkpoint(self, now_ms: int, checkpoint: dict, events=(), *, deliveries=None) -> None:
        def write():
            with self._connection() as connection:
                runtime.save(connection, "detector", "macro_rebound", now_ms, json.dumps(checkpoint, allow_nan=False))
                for event in events:
                    self._insert_macro_rebound_event(connection, event)
                    payload = deliveries.get(event.signal_id) if deliveries else None
                    if payload is not None:
                        self._enqueue_macro_rebound_delivery(connection, event.signal_id, payload)
        await self._run_write(write)

    @staticmethod
    def _enqueue_macro_rebound_delivery(connection, signal_id: str, payload: dict) -> None:
        row = connection.execute("SELECT outbox_id FROM macro_rebound_events WHERE signal_id=?", (signal_id,)).fetchone()
        if row is not None and row["outbox_id"] is None:
            outbox_id = connection.execute(
                "INSERT INTO delivery_outbox(created_at_ms,payload_json) VALUES(?,?)",
                (time.time_ns() // 1_000_000, json.dumps(payload, allow_nan=False)),
            ).lastrowid
            connection.execute(
                "UPDATE macro_rebound_events SET outbox_id=?,tg_delivery_status='PENDING' WHERE signal_id=?",
                (outbox_id, signal_id),
            )

    @staticmethod
    def _insert_macro_rebound_event(connection, event: Any) -> None:
        tags_json = _json_value(list(event.tags), "[]")
        pair_status_json = (
            _json_value(event.pair_status, None) if event.pair_status is not None else None
        )
        tg_status = None if event.send_to_telegram else "NOT_QUEUED"
        connection.execute(
            """INSERT OR IGNORE INTO macro_rebound_events (
                signal_id,ts_ms,symbol,pair_symbol,subtype,send_to_telegram,
                observation_kind,is_trade_entry,direction,entry_price,
                flush_high,flush_low,flush_low_ts_ms,reclaim_ratio,bounce_pct,
                dp_15m,dp_30m,price_z_30m,delta_cvd_spot,delta_cvd_perp,
                oi_flush_chg_pct,oi_bounce_chg_pct,obi_binance,obi_bingx,spread_bps,
                tags_json,pair_status_json,tg_delivery_status,first_ts_ms,available_at_ms,
                available_price,long_liquidations_json
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                event.signal_id, int(event.ts_ms), event.symbol, event.pair_symbol,
                event.subtype, int(bool(event.send_to_telegram)), event.observation_kind,
                int(bool(event.is_trade_entry)), event.direction, float(event.entry_price),
                float(event.flush_high), float(event.flush_low), int(event.flush_low_ts_ms),
                float(event.reclaim_ratio), float(event.bounce_pct),
                event.dp_15m, event.dp_30m, event.price_z_30m,
                event.delta_cvd_spot, event.delta_cvd_perp,
                event.oi_flush_chg_pct, event.oi_bounce_chg_pct,
                event.obi_binance, event.obi_bingx, event.spread_bps,
                tags_json, pair_status_json, tg_status,
                event.first_ts_ms, event.available_at_ms, event.available_price,
                _json_value(event.long_liquidations_usd_by_venue, None),
            ),
        )

    async def pending_macro_rebound_signals(
        self, *, since_ms: int, before_ms: int | None = None, limit: int = -1,
    ) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._pending_macro_rebound_signals_sync, since_ms, before_ms, limit)

    def _pending_macro_rebound_signals_sync(
        self, since_ms: int, before_ms: int | None, limit: int,
    ) -> list[dict[str, Any]]:
        with self._read_connection() as connection:
            rows = connection.execute(
                """SELECT e.signal_id,COALESCE(e.available_at_ms,e.ts_ms) AS ts_ms,
                          e.symbol,e.direction,e.entry_price,e.available_at_ms,e.available_price,
                          GROUP_CONCAT(o.horizon) AS done_horizons
                   FROM macro_rebound_events e
                   LEFT JOIN macro_rebound_outcomes o ON o.signal_id = e.signal_id
                   WHERE COALESCE(e.available_at_ms,e.ts_ms) >= ?
                     AND (? IS NULL OR COALESCE(e.available_at_ms,e.ts_ms) < ?)
                   GROUP BY e.signal_id HAVING COUNT(o.horizon) < 3
                   ORDER BY e.ts_ms,e.signal_id LIMIT ?""",
                (since_ms, before_ms, before_ms, limit),
            ).fetchall()
            return [dict(row) for row in rows]

    async def record_macro_rebound_outcome(
        self, signal_id: str, horizon: str, evaluated_at_ms: int,
        entry_price: float, mfe_pct: float | None, mae_pct: float | None, ret_close_pct: float | None, failure_tag: str,
    ) -> None:
        await self._run_write(
            self._record_macro_rebound_outcome_sync,
            signal_id, horizon, evaluated_at_ms, entry_price, mfe_pct, mae_pct, ret_close_pct, failure_tag,
        )

    def _record_macro_rebound_outcome_sync(
        self, signal_id: str, horizon: str, evaluated_at_ms: int,
        entry_price: float, mfe_pct: float | None, mae_pct: float | None, ret_close_pct: float | None, failure_tag: str,
    ) -> None:
        if failure_tag in {"CENSORED_DATA_GAP", "CENSORED_ENTRY_UNAVAILABLE"}:
            # Existing macro columns are NOT NULL. The API hides these placeholders by status.
            mfe_pct = mae_pct = ret_close_pct = 0.0
        if mfe_pct is None or mae_pct is None or ret_close_pct is None:
            raise RuntimeError('Measured macro outcome is missing a required return')
        with self._connection() as connection:
            connection.execute(
                """INSERT OR IGNORE INTO macro_rebound_outcomes (
                    signal_id,horizon,evaluated_at_ms,entry_price,mfe_pct,mae_pct,ret_close_pct,failure_tag
                ) VALUES (?,?,?,?,?,?,?,?)""",
                (signal_id, horizon, int(evaluated_at_ms), float(entry_price),
                 float(mfe_pct), float(mae_pct), float(ret_close_pct), failure_tag),
            )
