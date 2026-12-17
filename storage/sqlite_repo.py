"""Async-facing SQLite WAL repository isolated from the live v1 database."""

import asyncio
import json
import logging
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any, Iterator, Optional

from storage.microstructure_events import SCHEMA as MICROSTRUCTURE_SCHEMA
from storage.microstructure_events import extend_phase_schema, quote_sql_identifier
from storage.microstructure_events import migrate as migrate_microstructure
from core.types import OUTCOME_POLICY_ID
from storage import trade_journal
from storage.db_executor import SQLiteWriter
from storage.repos import liquidation_history, runtime
from snapshot.store import LiquidationPoint
from storage.repos.signals import SignalsRepository
from storage.repos.journal import JournalRepository
from storage.repos.vst import VstRepository
from storage.repos.microstructure import MicrostructureRepository


DEFAULT_DB_PATH = Path("data/edgehunter_v2_clean.db")
_DELIVERY_OUTBOX_INFO = "PRAGMA table_info(delivery_outbox)"

_SCHEMA = """
CREATE TABLE IF NOT EXISTS minute_alert_candidates (
    id INTEGER PRIMARY KEY,
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    received_ms INTEGER NOT NULL,
    payload TEXT NOT NULL,
    delivery_channel TEXT NOT NULL DEFAULT 'telegram',
    reject_reason TEXT,
    delivered_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_minute_alert_delivered ON minute_alert_candidates(delivered_ms);
CREATE TABLE IF NOT EXISTS minute_impulse_waves (
    symbol TEXT PRIMARY KEY,
    state_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS breakout_zone_watch (
    symbol TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('INTACT','SWEEP_PENDING','RECLAIMED','DISPLACED','COMPLETED','BROKEN')),
    state_json TEXT NOT NULL,
    event_ms INTEGER,
    observed_ms INTEGER,
    event_json TEXT,
    delivered_ms INTEGER,
    delivery_reason TEXT,
    PRIMARY KEY(symbol, zone_id)
);
CREATE INDEX IF NOT EXISTS idx_zone_watch_events ON breakout_zone_watch(event_ms) WHERE event_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_zone_watch_pending ON breakout_zone_watch(event_ms)
    WHERE status IN ('RECLAIMED','DISPLACED');
CREATE INDEX IF NOT EXISTS idx_zone_watch_delivered ON breakout_zone_watch(delivered_ms,symbol)
    WHERE delivered_ms IS NOT NULL;
CREATE TABLE IF NOT EXISTS assets_meta (
    symbol TEXT PRIMARY KEY,
    tick_size REAL,
    step_size REAL,
    min_notional REAL,
    adv_24h REAL,
    updated_at_ms INTEGER NOT NULL,
    has_spot_market INTEGER CHECK (has_spot_market IS NULL OR has_spot_market IN (0, 1))
);
CREATE TABLE IF NOT EXISTS zones (
    zone_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    low_price REAL NOT NULL,
    high_price REAL NOT NULL,
    side TEXT NOT NULL,
    score REAL NOT NULL,
    sources_json TEXT NOT NULL,
    tags_json TEXT NOT NULL,
    touches INTEGER NOT NULL,
    extreme_ts INTEGER,
    confirmed_at INTEGER,
    is_active INTEGER NOT NULL CHECK (is_active IN (0, 1)),
    CHECK (low_price <= high_price)
);
CREATE INDEX IF NOT EXISTS idx_zones_symbol_active ON zones(symbol, is_active);
CREATE TABLE IF NOT EXISTS signals (
    signal_id TEXT PRIMARY KEY,
    symbol TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    direction TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('WATCHING','FORMING','PENDING','IN_TRADE','OUTCOME','MISSED','EXPIRED','INVALIDATED')),
    formed_at_ms INTEGER NOT NULL,
    triggered_at_ms INTEGER,
    entered_at_ms INTEGER,
    closed_at_ms INTEGER,
    entry_price REAL,
    sl_price REAL,
    tp1_price REAL,
    tp2_price REAL,
    cost_pct REAL,
    rr_net REAL,
    zone_id TEXT REFERENCES zones(zone_id),
    tg_topic_id INTEGER,
    tg_root_msg_id INTEGER,
    reject_reason TEXT,
    snapshot_ref TEXT,
    logic_version INTEGER
);
CREATE INDEX IF NOT EXISTS idx_signals_symbol_formed ON signals(symbol, formed_at_ms);
CREATE TABLE IF NOT EXISTS vst_demo_orders (
    signal_id TEXT PRIMARY KEY REFERENCES signals(signal_id),
    client_order_id TEXT NOT NULL UNIQUE,
    exchange_symbol TEXT NOT NULL,
    order_id TEXT,
    state TEXT NOT NULL CHECK (state IN ('SUBMITTING','OPEN','CANCELLED','FILLED','FAILED','EXPIRED')),
    submission_json TEXT,
    completion_json TEXT,
    fill_price REAL,
    filled_qty REAL,
    next_check_at_ms INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS signal_zone_uses (
    signal_id TEXT PRIMARY KEY REFERENCES signals(signal_id),
    symbol TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    low_price REAL NOT NULL,
    high_price REAL NOT NULL,
    activated_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_signal_zone_uses_symbol_time
ON signal_zone_uses(symbol, activated_at_ms DESC);
CREATE TABLE IF NOT EXISTS trades_outcomes (
    id INTEGER PRIMARY KEY,
    signal_id TEXT NOT NULL REFERENCES signals(signal_id),
    track_type TEXT NOT NULL CHECK (track_type IN ('TRACK_A_BE','TRACK_B_HOLD','TRACK_C_BE_1R')),
    exit_ts_ms INTEGER NOT NULL,
    exit_price REAL NOT NULL,
    exit_reason TEXT NOT NULL,
    pnl_pct_net REAL,
    pnl_r_net REAL,
    mfe_r REAL,
    mae_r REAL,
    bingx_order_id TEXT,
    vst_order_id TEXT,
    vst_fill_px REAL,
    vst_slippage_bps REAL,
    vst_pnl_usdt REAL,
    UNIQUE(signal_id, track_type)
);
CREATE VIEW IF NOT EXISTS outcomes_ab AS
SELECT a.signal_id,
       a.exit_ts_ms AS track_a_exit_ts_ms,
       a.exit_reason AS track_a_exit_reason,
       a.pnl_r_net AS track_a_r,
       b.exit_ts_ms AS track_b_exit_ts_ms,
       b.exit_reason AS track_b_exit_reason,
       b.pnl_r_net AS track_b_r,
       COALESCE(v.order_id, b.vst_order_id) AS vst_order_id,
       COALESCE(v.fill_price, b.vst_fill_px) AS vst_fill_px,
       CASE WHEN v.fill_price IS NOT NULL AND s.entry_price > 0
            THEN (v.fill_price - s.entry_price) / s.entry_price * 10000 * CASE WHEN s.direction = 'SHORT' THEN -1 ELSE 1 END
            ELSE b.vst_slippage_bps END AS vst_slippage_bps,
       b.vst_pnl_usdt AS vst_pnl_usdt,
       CASE WHEN a.pnl_r_net IS NOT NULL AND b.pnl_r_net IS NOT NULL
            THEN b.pnl_r_net - a.pnl_r_net ELSE NULL END AS delta_r,
       CASE WHEN a.exit_reason IN ('BE','BREAK_EVEN')
                  AND b.exit_reason IN ('TP2','TAKE_PROFIT_2')
            THEN 1 ELSE 0 END AS be_whipsaw_flag,
       MAX(a.mfe_r, b.mfe_r) AS mfe_r,
       MIN(a.mae_r, b.mae_r) AS mae_r
FROM trades_outcomes AS a
JOIN trades_outcomes AS b
  ON a.signal_id = b.signal_id
 AND a.track_type = 'TRACK_A_BE'
 AND b.track_type = 'TRACK_B_HOLD'
JOIN signals AS s ON s.signal_id = a.signal_id
LEFT JOIN vst_demo_orders AS v ON v.signal_id = a.signal_id;

CREATE TABLE IF NOT EXISTS macro_events (
    event_id TEXT PRIMARY KEY,
    ts_ms INTEGER NOT NULL,
    currency TEXT NOT NULL,
    event_name TEXT NOT NULL,
    impact TEXT,
    forecast TEXT,
    previous TEXT,
    actual TEXT,
    tg_msg_id INTEGER,
    notified_at_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_macro_events_ts ON macro_events(ts_ms);
CREATE TABLE IF NOT EXISTS pump_dump_state (
    symbol TEXT PRIMARY KEY,
    config_hash TEXT NOT NULL,
    state_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pump_dump_outcomes (
    signal_id TEXT NOT NULL,
    horizon TEXT NOT NULL,
    evaluated_at_ms INTEGER NOT NULL,
    entry_price REAL NOT NULL,
    mfe_pct REAL,
    mae_pct REAL,
    ret_close_pct REAL,
    failure_tag TEXT NOT NULL,
    PRIMARY KEY (signal_id, horizon)
);
"""


class SQLiteRepo(SignalsRepository, JournalRepository, VstRepository, MicrostructureRepository):
    """SQLite repository whose public methods await blocking sqlite work in threads."""

    def __init__(self, db_path: str | Path = DEFAULT_DB_PATH) -> None:
        self.db_path = Path(db_path)
        self._writer_conn: sqlite3.Connection | None = None
        self._writer_thread_id: int | None = None
        self._liquidation_history_progress: dict[str, tuple[int, int]] = {}
        self._writer = SQLiteWriter(on_close=self._close_writer_connection)

    @property
    def pending_writes(self) -> int:
        return self._writer.pending_writes

    def _close_writer_connection(self) -> None:
        conn = self._writer_conn
        self._writer_conn = None
        self._writer_thread_id = None
        if conn is not None:
            try:
                conn.close()
            except sqlite3.Error:
                pass

    async def close(self) -> None:
        await self._writer.close()

    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.db_path, timeout=10, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 5000")
        connection.execute("PRAGMA synchronous=NORMAL")
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA cache_size = -16000")
        connection.execute("PRAGMA temp_store = MEMORY")
        return connection

    def _writer_thread_connection(self) -> sqlite3.Connection:
        tid = threading.get_ident()
        if self._writer_conn is None or self._writer_thread_id != tid:
            self._close_writer_connection()
            self._writer_conn = self._connect()
            self._writer_thread_id = tid
        return self._writer_conn

    def _rollback_connection(self, connection: sqlite3.Connection, *, reused: bool) -> None:
        if not connection.in_transaction:
            return
        try:
            connection.rollback()
        except sqlite3.Error:
            if reused:
                self._close_writer_connection()

    @contextmanager
    def _connection(self, *, immediate: bool = True) -> Iterator[sqlite3.Connection]:
        reused = threading.current_thread().name.startswith("sqlite-writer")
        connection = self._writer_thread_connection() if reused else self._connect()
        try:
            if immediate:
                connection.execute("BEGIN IMMEDIATE")
            yield connection
            if connection.in_transaction:
                connection.commit()
        except BaseException:
            self._rollback_connection(connection, reused=reused)
            raise
        finally:
            if not reused:
                connection.close()

    @contextmanager
    def _read_connection(self) -> Iterator[sqlite3.Connection]:
        uri = self.db_path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA query_only=ON")
            connection.execute("PRAGMA busy_timeout=5000")
            connection.execute("PRAGMA cache_size=-16000")
            connection.execute("PRAGMA temp_store=MEMORY")
            yield connection

    async def initialize(self) -> None:
        """Create the schema (including VST v2 tables) and enable WAL mode."""
        await self._run_write(self._initialize_sync)
        from execution.bingx_vst_executor import ensure_vst_schema
        await asyncio.to_thread(ensure_vst_schema, self.db_path)

    async def _run_write(self, operation: Any, *args: Any) -> Any:
        """Serialize this repository's writes while keeping SQLite off the event loop."""
        logger = logging.getLogger(__name__)

        def report_timing(queue_wait_ms: float, exec_ms: float) -> None:
            if queue_wait_ms + exec_ms > 250.0:
                logger.warning("Slow SQLite write on %s: queue_wait_ms=%.1f exec_ms=%.1f",
                               self.db_path.name, queue_wait_ms, exec_ms)

        try:
            return await self._writer.run(operation, *args, report_timing=report_timing)
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower():
                logger.warning("SQLite write contention (%s): %s", self.db_path.name, exc)
            raise

    async def publish_runtime_snapshot(self, kind: str, key: str, as_of_ms: int, payload_json: str,
                                       *, liquidation_events: tuple[LiquidationPoint, ...] = ()) -> None:
        def write():
            progress = None
            with self._connection() as db:
                runtime.save(db, kind, key, as_of_ms, payload_json)
                if kind == "coin" and key in liquidation_history.SYMBOLS:
                    last_saved, last_cleanup = self._liquidation_history_progress.get(key, (0, 0))
                    progress = liquidation_history.save(
                        db, key, as_of_ms, payload_json, liquidation_events,
                        last_saved_ms=last_saved, last_cleanup_ms=last_cleanup,
                    )
            # Advance the writer-owned cursor only after the transaction commits.
            if progress is not None:
                self._liquidation_history_progress[key] = progress
        await self._run_write(write)

    @staticmethod
    def _outbox_dedup_id(db, payload):
        if delivery_key := payload.get("_delivery_key"):
            existing = db.execute("""
                SELECT id FROM delivery_outbox
                WHERE state IN ('PENDING','SENDING','SENT','AMBIGUOUS','AMBIGUOUS_VERIFY','SKIPPED_AMBIGUOUS')
                  AND dedup_key=?
                ORDER BY id DESC LIMIT 1
            """, (delivery_key,)).fetchone()
            if existing is not None:
                return existing["id"]

    @staticmethod
    def _linked_phase_outbox_id(db, phase_ids):
        if phase_ids:
            phases = db.execute("""
                SELECT outbox_id FROM microstructure_events
                WHERE family='phase' AND signal_id IN (SELECT value FROM json_each(?))
            """, (json.dumps(phase_ids),)).fetchall()
            if len(phases) != len(phase_ids):
                raise ValueError("Unknown Pump/Dump event in outbox association")
            existing = {row["outbox_id"] for row in phases}
            if None not in existing and len(existing) == 1:
                return existing.pop()
            if existing != {None}:
                raise ValueError("Pump/Dump events already belong to different outbox messages")

    @staticmethod
    def _linked_minute_outbox_id(db, minute_alert_id):
        if minute_alert_id is not None:
            minute = db.execute("""
                SELECT outbox_id,delivered_ms,reject_reason,delivery_channel
                FROM minute_alert_candidates WHERE id=?
            """, (minute_alert_id,)).fetchone()
            if minute is None:
                raise ValueError(f"Unknown minute alert: {minute_alert_id}")
            if minute["outbox_id"] is not None:
                return minute["outbox_id"]
            if (minute["delivered_ms"] is not None or minute["reject_reason"] is not None
                    or minute["delivery_channel"] != "telegram"):
                raise ValueError(f"Minute alert is not pending: {minute_alert_id}")

    @staticmethod
    def _linked_rebound_outbox_id(db, rebound_signal_id):
        if rebound_signal_id is not None:
            rebound = db.execute("""
                SELECT outbox_id FROM macro_rebound_events WHERE signal_id=?
            """, (rebound_signal_id,)).fetchone()
            if rebound is None:
                raise ValueError(f"Unknown V-rebound event: {rebound_signal_id}")
            if rebound["outbox_id"] is not None:
                return rebound["outbox_id"]

    @staticmethod
    def _parent_outbox_row(db, phase_ids, payload):
        parent = None
        if len(phase_ids) == 1 and payload.get("reply_to") is None:
            parent = db.execute("""
                SELECT m.outbox_id,m.episode_ms
                FROM microstructure_events p
                JOIN minute_impulse_waves w ON w.symbol=p.symbol
                JOIN microstructure_events m ON m.symbol=p.symbol AND m.family='minute'
                    AND m.direction=p.direction AND m.kind='BREAKOUT'
                    AND m.ts_ms=CAST(json_extract(w.state_json,'$.origin_ms') AS INTEGER)
                JOIN delivery_outbox o ON o.id=m.outbox_id
                JOIN minute_alert_candidates c ON c.outbox_id=o.id
                WHERE CASE p.direction
                    WHEN 'SHORT' THEN p.price_last < json_extract(c.payload,'$.level')
                    WHEN 'LONG' THEN p.price_last > json_extract(c.payload,'$.level')
                    ELSE 0 END
                  AND p.family='phase' AND p.signal_id=?
                  AND p.signal_type IN ('DUMP_CONFIRMATION','MARKET_DUMP_BREAKDOWN',
                                        'EARLY_IGNITION','EARLY_EXPANSION')
                  AND m.ts_ms BETWEEN COALESCE(p.bar_close_ms,p.ts_ms)-1800000
                                  AND COALESCE(p.bar_close_ms,p.ts_ms)
                  AND o.state IN ('PENDING','SENDING','SENT')
                  AND json_extract(o.payload_json,'$.topic') IS ?
                  AND json_extract(o.payload_json,'$.chat_id') IS ?
                  AND json_extract(o.payload_json,'$.topic_id') IS ?
            """, (phase_ids[0], payload.get("topic"), payload.get("chat_id"),
                  payload.get("topic_id"))).fetchone()
        return parent

    def _associate_new_outbox(self, db, phase_ids, minute_alert_id, rebound_signal_id, payload, parent, outbox_id):
        if parent is not None:
            db.execute("UPDATE microstructure_events SET episode_ms=? WHERE signal_id=?",
                       (parent["episode_ms"], phase_ids[0]))
        if phase_ids:
            db.execute("""
                UPDATE microstructure_events SET outbox_id=?,tg_delivery_status='PENDING'
                WHERE family='phase' AND signal_id IN (SELECT value FROM json_each(?))
            """, (outbox_id, json.dumps(phase_ids)))
        if minute_alert_id is not None:
            self._link_minute_delivery(db, minute_alert_id, outbox_id)
        if rebound_signal_id is not None:
            db.execute("""
                UPDATE macro_rebound_events SET outbox_id=?,tg_delivery_status='PENDING'
                WHERE signal_id=?
            """, (outbox_id, rebound_signal_id))
        zone_keys = payload.get("_zone_alert_keys") or ()
        if zone_keys:
            db.executemany("""
                UPDATE breakout_zone_watch SET delivery_reason='QUEUED'
                WHERE symbol=? AND zone_id=? AND status IN ('RECLAIMED','DISPLACED')
            """, [(k[0], k[1]) for k in zone_keys if isinstance(k, (list, tuple)) and len(k) == 2])

    async def enqueue_delivery(
        self,
        payload: dict,
        *,
        phase_signal_id: str | None = None,
        phase_signal_ids: tuple[str, ...] = (),
        rebound_signal_id: str | None = None,
        minute_alert_id: int | None = None,
    ) -> int:
        if "_followup_ids" in payload:
            payload = {**payload, "_followup_ids": trade_journal.normalize_followup_ids(payload["_followup_ids"])}
        if sum((phase_signal_id is not None, bool(phase_signal_ids),
                rebound_signal_id is not None, minute_alert_id is not None)) > 1:
            raise ValueError("Specify one type of outbox association")
        phase_ids = (phase_signal_id,) if phase_signal_id is not None else tuple(dict.fromkeys(phase_signal_ids))

        def write():
            stamp = time.time_ns() // 1_000_000
            with self._connection() as db:
                for lookup, argument in (
                    (self._outbox_dedup_id, payload),
                    (self._linked_phase_outbox_id, phase_ids),
                    (self._linked_minute_outbox_id, minute_alert_id),
                    (self._linked_rebound_outbox_id, rebound_signal_id),
                ):
                    existing = lookup(db, argument)
                    if existing is not None:
                        return existing
                parent = self._parent_outbox_row(db, phase_ids, payload)
                outbox_id = db.execute("""
                    INSERT INTO delivery_outbox(created_at_ms,payload_json,reply_outbox_id,dedup_key) VALUES(?,?,?,?)
                """, (stamp, json.dumps(payload, allow_nan=False), parent["outbox_id"] if parent else None,
                      payload.get("_delivery_key"))).lastrowid
                self._associate_new_outbox(db, phase_ids, minute_alert_id, rebound_signal_id, payload, parent, outbox_id)
                return outbox_id
        return await self._run_write(write)

    async def claim_delivery(self) -> dict | None:
        stamp = time.time_ns() // 1_000_000
        def has_pending() -> bool:
            try:
                return bool(self._read_rows("""SELECT 1 FROM delivery_outbox
                    WHERE state='PENDING' AND (next_attempt_at_ms IS NULL OR next_attempt_at_ms<=?) LIMIT 1""", (stamp,)))
            except sqlite3.OperationalError:
                return True

        if not await asyncio.to_thread(has_pending):
            return None

        def write():
            with self._connection() as db:
                row = db.execute("""
                    UPDATE delivery_outbox SET state='SENDING',sending_started_at_ms=?
                    WHERE id=(
                        SELECT id FROM delivery_outbox WHERE state='PENDING'
                        AND (next_attempt_at_ms IS NULL OR next_attempt_at_ms<=?)
                        ORDER BY CASE WHEN json_valid(payload_json) THEN 1 - (json_extract(payload_json,'$._urgent') IS 1) ELSE 1 END, id
                        LIMIT 1
                    )
                    RETURNING id,created_at_ms,payload_json,sending_started_at_ms,
                        (SELECT parent.telegram_message_id FROM delivery_outbox parent
                         WHERE parent.id=delivery_outbox.reply_outbox_id AND parent.state='SENT') AS reply_message_id
                """, (stamp, stamp)).fetchone()
                if row:
                    self._update_linked_delivery(db, row["id"], "SENDING")
                return dict(row) if row else None
        return await self._run_write(write)

    @staticmethod
    def _update_linked_delivery(db, row_id, state, ack_ms=None):
        db.execute("""
            UPDATE microstructure_events SET tg_delivery_status=?,tg_ack_ms=?
            WHERE family IN ('phase','minute') AND outbox_id=?
        """, (state, ack_ms, row_id))
        if state == "SENT":
            db.execute("UPDATE minute_alert_candidates SET delivered_ms=? WHERE outbox_id=?",
                       (ack_ms, row_id))
            db.execute("""
                UPDATE microstructure_events SET delivered_ms=?
                WHERE family='minute' AND outbox_id=?
            """, (ack_ms, row_id))
        db.execute("""
            UPDATE macro_rebound_events SET tg_delivery_status=?,tg_ack_ms=?
            WHERE outbox_id=?
        """, (state, ack_ms, row_id))

    @staticmethod
    def _mark_claimed_zones_ambiguous(db, payload_json):
        if not payload_json:
            return
        try:
            payload = json.loads(payload_json)
        except ValueError:
            return
        if not isinstance(payload, dict) or not (keys := payload.get("_zone_alert_keys")):
            return
        db.executemany("""
            UPDATE breakout_zone_watch SET
                status=CASE status WHEN 'RECLAIMED' THEN 'COMPLETED' ELSE 'BROKEN' END,
                delivered_ms=NULL,delivery_reason='AMBIGUOUS_VERIFY'
            WHERE symbol=? AND zone_id=? AND status IN ('RECLAIMED','DISPLACED')
        """, [(k[0], k[1]) for k in keys if isinstance(k, list) and len(k) == 2])

    @staticmethod
    def _mark_followup_ids_ambiguous(db, ids):
        db.executemany("""
            UPDATE trade_events SET tg_state='AMBIGUOUS_VERIFY',tg_retry_at_ms=? WHERE id=?
        """, [(time.time_ns() // 1_000_000 + 120_000, event_id) for event_id in ids])

    @staticmethod
    def _recover_followup_row(db, row, linked):
        state = row["state"]
        if state == "PENDING":
            return
        if state == "AMBIGUOUS_VERIFY":
            SQLiteRepo._mark_followup_ids_ambiguous(db, linked)
            return
        if state in {"AMBIGUOUS", "RETRY", "SENDING"}:
            state = "SKIPPED_AMBIGUOUS"
        db.executemany("""
            UPDATE trade_events SET tg_state=?,tg_message_id=?,tg_retry_at_ms=NULL WHERE id=?
        """, [(state, row["telegram_message_id"], event_id) for event_id in linked])

    async def recover_delivery_claims(self, cutoff_ms: int | None = None) -> int:
        def write():
            with self._connection() as db:
                rows = db.execute("""
                    UPDATE delivery_outbox SET state='AMBIGUOUS_VERIFY'
                    WHERE state='SENDING' AND (? IS NULL OR sending_started_at_ms IS NULL
                                              OR sending_started_at_ms<=?)
                    RETURNING id, payload_json
                """, (cutoff_ms, cutoff_ms)).fetchall()
                for row in rows:
                    self._update_linked_delivery(db, row["id"], "AMBIGUOUS_VERIFY")
                    self._mark_claimed_zones_ambiguous(db, row["payload_json"])
                if cutoff_ms is None:
                    self._recover_followups(db)
                return len(rows)
        return await self._run_write(write)

    @staticmethod
    def _recover_followups(db):
        pending = {row[0] for row in db.execute("SELECT id FROM trade_events WHERE tg_state='SENDING'")}
        if not pending:
            return
        rows = db.execute("""
            SELECT state,telegram_message_id,json_extract(payload_json,'$._followup_ids') AS ids
            FROM delivery_outbox
            WHERE CASE WHEN json_valid(payload_json) THEN json_type(payload_json,'$._followup_ids') IS NOT NULL END
            ORDER BY CASE WHEN state='PENDING' THEN 0 ELSE 1 END,id DESC
        """)
        for row in rows:
            ids = row["ids"]
            if isinstance(ids, str):
                try:
                    ids = json.loads(ids)
                except ValueError:
                    continue
            linked = pending.intersection(trade_journal.normalize_followup_ids(ids))
            SQLiteRepo._recover_followup_row(db, row, linked)
            pending.difference_update(linked)
            # The old AMBIGUOUS_VERIFY branch continued before testing whether pending was empty.
            if not pending and row["state"] != "AMBIGUOUS_VERIFY":
                break
        SQLiteRepo._mark_followup_ids_ambiguous(db, pending)

    @staticmethod
    def _finish_delivery_projections(db, row, state, ack_ms, message_id, retry_at_ms, root_route):
        if row is None or not row["payload_json"]:
            return
        try:
            payload = json.loads(row["payload_json"])
        except ValueError:
            payload = {}
        if not isinstance(payload, dict):
            payload = {}
        if root_route is not None:
            chat, thread = root_route
            db.execute("""
                UPDATE signals SET tg_topic_id=?,tg_root_msg_id=?,tg_chat_id=?,
                    tg_published_at_ms=?,tg_ack_ms=?
                WHERE signal_id=? AND tg_root_msg_id IS NULL
            """, (thread, message_id, chat, ack_ms, ack_ms, payload["signal_id"]))
        keys = payload.get("_zone_alert_keys") or ()
        ids = trade_journal.normalize_followup_ids(payload.get("_followup_ids"))
        followup_state = "AMBIGUOUS_VERIFY" if state == "AMBIGUOUS" else state
        retry = (time.time_ns() // 1_000_000 + 120_000
                 if followup_state == "AMBIGUOUS_VERIFY" else retry_at_ms)
        db.executemany("""
            UPDATE trade_events SET tg_state=?,tg_message_id=?,tg_retry_at_ms=?
            WHERE id=? AND tg_state='SENDING'
        """, [(followup_state, message_id, retry, event_id) for event_id in ids])
        if keys:
            delivered = ack_ms if state == "SENT" else None
            reason = None if state == "SENT" else state
            db.executemany("""
                UPDATE breakout_zone_watch SET
                    status=CASE status WHEN 'RECLAIMED' THEN 'COMPLETED' ELSE 'BROKEN' END,
                    delivered_ms=?,delivery_reason=?
                WHERE symbol=? AND zone_id=? AND status IN ('RECLAIMED','DISPLACED')
            """, [(delivered, reason, k[0], k[1]) for k in keys if isinstance(k, list) and len(k) == 2])

    async def finish_delivery(self, row_id: int, state: str, *, ack_ms: int | None = None,
                              message_id: int | None = None, retry_at_ms: int | None = None,
                              root_route: tuple[str, int | None] | None = None) -> None:
        def write():
            with self._connection() as db:
                row = db.execute("SELECT payload_json FROM delivery_outbox WHERE id=?", (row_id,)).fetchone()
                changed = db.execute(
                    "UPDATE delivery_outbox SET state=?,telegram_message_id=?,next_attempt_at_ms=NULL,"
                    "payload_json=json_remove(payload_json,'$.photo') WHERE id=? AND state='SENDING'",
                    (state, message_id, row_id),
                )
                if changed.rowcount:
                    self._update_linked_delivery(db, row_id, state, ack_ms)
                    self._finish_delivery_projections(db, row, state, ack_ms, message_id, retry_at_ms, root_route)
        await self._run_write(write)

    async def defer_delivery(self, row_id: int, next_attempt_at_ms: int) -> None:
        def write():
            with self._connection() as db:
                changed = db.execute("""
                    UPDATE delivery_outbox SET state='PENDING',sending_started_at_ms=NULL,next_attempt_at_ms=?
                    WHERE id=? AND state='SENDING'
                """, (next_attempt_at_ms, row_id))
                if changed.rowcount:
                    self._update_linked_delivery(db, row_id, "PENDING")
        await self._run_write(write)

    async def sync_macro_events(self, events: list[dict], now_ms: int) -> None:
        rows = []
        for event in events:
            stamp, name = event.get("ts_ms"), event.get("event_name")
            impact = {"high": "High", "medium": "Medium"}.get(str(event.get("impact")).casefold())
            if (event.get("currency") != "USD" or impact is None or not isinstance(stamp, int)
                    or stamp < now_ms or not isinstance(name, str) or not name.strip()):
                continue
            name = name.strip()
            event_id = f"USD:{stamp}:{name.casefold()}"
            rows.append((event_id, stamp, "USD", name, impact, event.get("forecast"),
                         event.get("previous"), event.get("actual")))

        def write():
            with self._connection() as db:
                db.execute("""
                    DELETE FROM macro_events WHERE event_id GLOB 'USD:*' AND ts_ms>=?
                      AND notified_at_ms IS NULL
                      AND event_id NOT IN (SELECT value FROM json_each(?))
                """, (now_ms, json.dumps([row[0] for row in rows])))
                db.executemany("""
                    INSERT INTO macro_events (event_id,ts_ms,currency,event_name,impact,forecast,previous,actual)
                    VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(event_id) DO UPDATE SET
                        event_name=excluded.event_name,impact=excluded.impact,forecast=excluded.forecast,
                        previous=excluded.previous,actual=excluded.actual
                """, rows)
        if events:
            await self._run_write(write)

    async def due_macro_events(self, start_ms: int, end_ms: int) -> list[dict]:
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT * FROM macro_events WHERE ts_ms BETWEEN ? AND ?
              AND currency='USD' AND impact IN ('High', 'Medium')
              AND notified_at_ms IS NULL AND tg_msg_id IS NULL ORDER BY ts_ms,event_id
        """, (start_ms, end_ms))
        return [dict(row) for row in rows]

    async def mark_macro_notified(self, event_id: str, stamp: int, message_id: int) -> None:
        def write():
            with self._connection() as db:
                db.execute("UPDATE macro_events SET notified_at_ms=?,tg_msg_id=? WHERE event_id=?",
                           (stamp, message_id, event_id))
        await self._run_write(write)


    def _read_rows(self, sql: str, params: tuple | dict = ()) -> list[sqlite3.Row]:
        with self._read_connection() as connection:
            return connection.execute(sql, params).fetchall()

    async def wal_checkpoint_noop(self) -> tuple[int, int, int]:
        if sqlite3.sqlite_version_info < (3, 51, 3):
            return (0, -1, -1)
        def read() -> tuple[int, int, int]:
            with self._read_connection() as connection:
                row = connection.execute("PRAGMA wal_checkpoint(NOOP)").fetchone()
                return (int(row[0]), int(row[1]), int(row[2])) if row is not None else (0, 0, 0)
        return await asyncio.to_thread(read)

    async def wal_checkpoint(self, mode: str = "PASSIVE") -> tuple[int, int, int]:
        if mode not in {"PASSIVE", "RESTART", "TRUNCATE"}:
            raise ValueError(f"Unsupported WAL checkpoint mode: {mode}")

        def write() -> tuple[int, int, int]:
            with self._connection(immediate=False) as connection:
                row = connection.execute(f"PRAGMA wal_checkpoint({mode})").fetchone()
                return (int(row[0]), int(row[1]), int(row[2])) if row is not None else (0, 0, 0)
        return await self._run_write(write)

    @staticmethod
    def _ensure_liquidation_schema(connection: sqlite3.Connection) -> None:
        _execute_schema(connection, liquidation_history.SCHEMA)
        liquidation_columns = {row["name"] for row in connection.execute("PRAGMA table_info(liquidation_executions)")}
        for field in ("price_kind", "qty_source"):
            if field not in liquidation_columns:
                connection.execute(f"ALTER TABLE liquidation_executions ADD COLUMN {field} TEXT")

    def _migrate_legacy_schema(self, connection: sqlite3.Connection, version: int) -> None:
        if version == 1:
            _execute_schema(connection, runtime.SCHEMA)
        if version < 4:
            _execute_schema(connection, runtime.OUTBOX_SCHEMA)
            self._migrate_diagnostics(connection)
        ordered_migrations = (
            (5, self._migrate_indexes),
            (6, self._migrate_outbox_claims),
            (7, self._migrate_pump_observations),
            (8, self._migrate_signal_lifecycle),
            (9, self._migrate_macro_rebound),
            (10, self._migrate_indexes_v10),
            (11, self._migrate_track_c_v11),
            (12, self._migrate_radar_delivery_v12),
            (13, self._migrate_radar_replies_v13),
        )
        for target_version, migrate in ordered_migrations:
            if version < target_version:
                migrate(connection)
        self._migrate_nullable_pump_outcomes_v14(connection)
        self._migrate_outcome_provenance(connection)
        self._migrate_model_policy_v15(connection)

    @staticmethod
    def _bootstrap_delivery_columns(connection: sqlite3.Connection) -> None:
        event_columns = {row["name"] for row in connection.execute("PRAGMA table_xinfo(trade_events)")}
        if "payload_json" not in event_columns:
            connection.execute("ALTER TABLE trade_events ADD COLUMN "
                               "payload_json TEXT GENERATED ALWAYS AS (details_json) VIRTUAL")
        macro_columns = {row["name"] for row in connection.execute("PRAGMA table_info(macro_events)")}
        if "notified_at_ms" not in macro_columns:
            connection.execute("ALTER TABLE macro_events ADD COLUMN notified_at_ms INTEGER")
        minute_columns = {row["name"] for row in connection.execute("PRAGMA table_info(minute_alert_candidates)")}
        if "delivery_channel" not in minute_columns:
            connection.execute(
                "ALTER TABLE minute_alert_candidates ADD COLUMN delivery_channel TEXT NOT NULL DEFAULT 'telegram'"
            )
        connection.execute("DROP INDEX IF EXISTS idx_minute_alert_pending")
        connection.execute("""CREATE INDEX IF NOT EXISTS idx_minute_telegram_pending
            ON minute_alert_candidates(received_ms)
            WHERE delivery_channel='telegram' AND reject_reason IS NULL AND delivered_ms IS NULL""")

    @staticmethod
    def _bootstrap_market_columns(connection: sqlite3.Connection) -> None:
        asset_columns = {row["name"] for row in connection.execute("PRAGMA table_info(assets_meta)")}
        if "has_spot_market" not in asset_columns:
            connection.execute(
                "ALTER TABLE assets_meta ADD COLUMN has_spot_market "
                "INTEGER CHECK (has_spot_market IS NULL OR has_spot_market IN (0, 1))"
            )
        signal_columns = {row["name"] for row in connection.execute("PRAGMA table_info(signals)")}
        for name, sql_type in (("logic_version", "INTEGER"), ("setup_json", "TEXT"), ("entry_fill_px", "REAL"),
                               ("tg_published_at_ms", "INTEGER"), ("tg_chat_id", "TEXT")):
            if name not in signal_columns:
                connection.execute(f"ALTER TABLE signals ADD COLUMN {name} {sql_type}")
        zone_columns = {row["name"] for row in connection.execute("PRAGMA table_info(zones)")}
        if "structure_json" not in zone_columns:
            connection.execute("ALTER TABLE zones ADD COLUMN structure_json TEXT")
        vst_columns = {row["name"] for row in connection.execute("PRAGMA table_info(vst_demo_orders)")}
        for name, sql_type in (("next_check_at_ms", "INTEGER NOT NULL DEFAULT 0"),
                               ("fill_price", "REAL"), ("filled_qty", "REAL")):
            if name not in vst_columns:
                connection.execute(f"ALTER TABLE vst_demo_orders ADD COLUMN {name} {sql_type}")
        columns = {row["name"] for row in connection.execute("PRAGMA table_info(trades_outcomes)")}
        for name, sql_type in (("vst_order_id", "TEXT"), ("vst_fill_px", "REAL"),
                               ("vst_slippage_bps", "REAL"), ("vst_pnl_usdt", "REAL")):
            if name not in columns:
                connection.execute(f"ALTER TABLE trades_outcomes ADD COLUMN {name} {sql_type}")

    @staticmethod
    def _bootstrap_trade_journal(connection: sqlite3.Connection) -> None:
        connection.execute("DROP VIEW IF EXISTS outcomes_ab")
        _execute_schema(connection, _SCHEMA + MICROSTRUCTURE_SCHEMA)
        connection.execute("""
            INSERT OR IGNORE INTO signal_zone_uses
            SELECT s.signal_id, s.symbol, s.zone_id, z.low_price, z.high_price,
                   s.entered_at_ms
            FROM signals s JOIN zones z USING(zone_id)
            WHERE s.strategy_id IN ('BREAKOUT_RETEST','SFP_REVERSAL','TREND_BREAKOUT')
              AND s.entered_at_ms IS NOT NULL
        """)
        trade_journal.backfill_model(connection)
        trade_journal.backfill_vst(connection)
        connection.execute("CREATE INDEX IF NOT EXISTS idx_vst_demo_order_id ON vst_demo_orders(order_id)")
        connection.execute("""CREATE INDEX IF NOT EXISTS idx_vst_fill_trigger
            ON vst_fills(CAST(json_extract(raw_json,'$.triggerOrderId') AS TEXT))""")
        working_columns = {row["name"] for row in connection.execute("PRAGMA table_xinfo(working_trades)")}
        for name, column in (
            ("vst_fee_usdt", "REAL"), ("vst_slippage_bps", "REAL"),
            ("vst_qty", "REAL GENERATED ALWAYS AS (filled_qty) VIRTUAL"),
            ("vst_position_state", "TEXT GENERATED ALWAYS AS (position_status) VIRTUAL"),
            ("vst_pnl_usdt", "REAL GENERATED ALWAYS AS (realized_pnl_usdt) VIRTUAL"),
        ):
            if name not in working_columns:
                connection.execute(f"ALTER TABLE working_trades ADD COLUMN {name} {column}")
        connection.execute("""
            UPDATE vst_fills AS f SET signal_id=(
                SELECT d.signal_id FROM vst_demo_orders d WHERE d.order_id=f.order_id
                    AND d.exchange_symbol=f.exchange_symbol
            ) WHERE f.signal_id IS NULL AND EXISTS (
                SELECT 1 FROM vst_demo_orders d WHERE d.order_id=f.order_id AND d.exchange_symbol=f.exchange_symbol
            )
        """)

    def _bootstrap_schema(self, connection: sqlite3.Connection) -> None:
        _execute_schema(connection, _SCHEMA + MICROSTRUCTURE_SCHEMA + trade_journal.SCHEMA)
        self._bootstrap_delivery_columns(connection)
        self._bootstrap_market_columns(connection)
        self._bootstrap_trade_journal(connection)
        migrate_microstructure(connection)
        connection.execute("CREATE INDEX IF NOT EXISTS idx_vst_snapshot_observed "
                           "ON vst_reconcile_snapshots(observed_at_ms)")
        _execute_schema(connection, runtime.SCHEMA)
        _execute_schema(connection, runtime.OUTBOX_SCHEMA)
        self._migrate_diagnostics(connection)
        self._migrate_indexes(connection)
        self._migrate_outbox_claims(connection)
        self._migrate_pump_observations(connection)
        self._migrate_signal_lifecycle(connection)
        self._migrate_macro_rebound(connection)
        self._migrate_indexes_v10(connection)
        self._migrate_track_c_v11(connection)
        self._migrate_radar_delivery_v12(connection)
        self._migrate_radar_replies_v13(connection)
        self._migrate_nullable_pump_outcomes_v14(connection)
        self._migrate_outcome_provenance(connection)
        self._migrate_model_policy_v15(connection)

    def _initialize_sync(self) -> None:
        with self._connection(immediate=False) as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("BEGIN IMMEDIATE")
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            if version > 16:
                raise RuntimeError(f"Unsupported SQLite schema version: {version}")
            self._ensure_liquidation_schema(connection)
            if version == 16:
                return
            if version == 15:
                self._migrate_window_return_v16(connection)
                return
            if version == 14:
                self._migrate_outcome_provenance(connection)
                self._migrate_model_policy_v15(connection)
                return
            if version:
                self._migrate_legacy_schema(connection, version)
            else:
                self._bootstrap_schema(connection)

    @staticmethod
    def _migrate_model_policy_v15(connection: sqlite3.Connection) -> None:
        connection.execute("ALTER TABLE signals ADD COLUMN model_outcome_policy_id TEXT")
        connection.execute("ALTER TABLE signals ADD COLUMN evaluation_started_at_ms INTEGER")
        conflict = connection.execute("""
            SELECT s.signal_id FROM signals s JOIN trades_outcomes o USING(signal_id)
            WHERE s.state IN ('PENDING','IN_TRADE')
            GROUP BY s.signal_id
            HAVING COUNT(DISTINCT o.outcome_policy_id) +
                MAX(o.outcome_policy_id IS NULL) > 1
            ORDER BY s.signal_id LIMIT 1
        """).fetchone()
        if conflict is not None:
            raise ValueError(f"Conflicting outcome policies for active signal {conflict[0]}")
        connection.execute("""
            UPDATE signals AS s SET model_outcome_policy_id=(
                SELECT MIN(o.outcome_policy_id) FROM trades_outcomes o
                WHERE o.signal_id=s.signal_id
                HAVING COUNT(*)=COUNT(o.outcome_policy_id) AND COUNT(DISTINCT o.outcome_policy_id)=1
            )
            WHERE EXISTS (SELECT 1 FROM trades_outcomes o WHERE o.signal_id=s.signal_id)
        """)
        connection.execute("""
            UPDATE signals AS s SET model_outcome_policy_id=?
            WHERE s.state IN ('PENDING','IN_TRADE')
              AND json_extract(s.setup_json,'$.setup_kind') IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM trades_outcomes o WHERE o.signal_id=s.signal_id)
        """, (OUTCOME_POLICY_ID,))
        SQLiteRepo._migrate_window_return_v16(connection)

    @staticmethod
    def _migrate_window_return_v16(connection: sqlite3.Connection) -> None:
        connection.execute("ALTER TABLE pump_dump_outcomes ADD COLUMN window_close_pct REAL")
        connection.execute("PRAGMA user_version=16")

    @staticmethod
    def _migrate_nullable_pump_outcomes_v14(connection: sqlite3.Connection) -> None:
        info = connection.execute("PRAGMA table_info(pump_dump_outcomes)").fetchall()
        if not info or all(
            row["notnull"] == 0 for row in info if row["name"] in {"mfe_pct", "mae_pct", "ret_close_pct"}
        ):
            return
        connection.execute("""
            CREATE TABLE pump_dump_outcomes_v14 (
                signal_id TEXT NOT NULL,
                horizon TEXT NOT NULL,
                evaluated_at_ms INTEGER NOT NULL,
                entry_price REAL NOT NULL,
                mfe_pct REAL,
                mae_pct REAL,
                ret_close_pct REAL,
                failure_tag TEXT NOT NULL,
                PRIMARY KEY (signal_id, horizon)
            )
        """)
        cols = ", ".join(quote_sql_identifier(row["name"]) for row in info)
        connection.execute(
            f"INSERT INTO pump_dump_outcomes_v14 ({cols}) SELECT {cols} FROM pump_dump_outcomes",  # nosec B608 # Column identifiers come from SQLite and are double-quoted.
        )
        connection.execute("DROP TABLE pump_dump_outcomes")
        connection.execute("ALTER TABLE pump_dump_outcomes_v14 RENAME TO pump_dump_outcomes")

    @staticmethod
    def _migrate_radar_replies_v13(connection: sqlite3.Connection) -> None:
        columns = {row["name"] for row in connection.execute(_DELIVERY_OUTBOX_INFO)}
        for name, sql_type in (("reply_outbox_id", "INTEGER"), ("telegram_message_id", "INTEGER"),
                               ("reply_kind", "TEXT")):
            if name not in columns:
                connection.execute(f"ALTER TABLE delivery_outbox ADD COLUMN {name} {sql_type}")
        connection.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_outbox_episode_transition
            ON delivery_outbox(reply_outbox_id,reply_kind) WHERE reply_kind IS NOT NULL
        """)

    @staticmethod
    def _migrate_radar_delivery_v12(connection: sqlite3.Connection) -> None:
        columns = {row["name"] for row in connection.execute("PRAGMA table_info(minute_alert_candidates)")}
        if "outbox_id" not in columns:
            connection.execute("ALTER TABLE minute_alert_candidates ADD COLUMN outbox_id INTEGER")
        connection.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_minute_outbox "
                           "ON minute_alert_candidates(outbox_id) WHERE outbox_id IS NOT NULL")
        connection.execute("DROP INDEX IF EXISTS idx_phase_outbox")
        connection.execute("CREATE INDEX IF NOT EXISTS idx_radar_outbox "
                           "ON microstructure_events(outbox_id) WHERE outbox_id IS NOT NULL")
        connection.execute("CREATE INDEX IF NOT EXISTS idx_pending_dump_batch "
                           "ON microstructure_events(detected_ms) "
                           "WHERE family='phase' AND tg_delivery_status='BATCH_PENDING'")

    @staticmethod
    def _migrate_track_c_v11(connection: sqlite3.Connection) -> None:
        row = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='trades_outcomes'",
        ).fetchone()
        if row is None or "TRACK_C_BE_1R" in (row["sql"] or ""):
            return
        connection.execute("DROP VIEW IF EXISTS outcomes_ab")
        connection.execute("""
            CREATE TABLE trades_outcomes_v11 (
                id INTEGER PRIMARY KEY,
                signal_id TEXT NOT NULL REFERENCES signals(signal_id),
                track_type TEXT NOT NULL CHECK (track_type IN ('TRACK_A_BE','TRACK_B_HOLD','TRACK_C_BE_1R')),
                exit_ts_ms INTEGER NOT NULL,
                exit_price REAL NOT NULL,
                exit_reason TEXT NOT NULL,
                pnl_pct_net REAL,
                pnl_r_net REAL,
                mfe_r REAL,
                mae_r REAL,
                bingx_order_id TEXT,
                vst_order_id TEXT,
                vst_fill_px REAL,
                vst_slippage_bps REAL,
                vst_pnl_usdt REAL,
                diagnostic_tags_json TEXT,
                UNIQUE(signal_id, track_type)
            )
        """)
        cols = [r["name"] for r in connection.execute("PRAGMA table_info(trades_outcomes)")]
        col_list = ", ".join(map(quote_sql_identifier, cols))
        connection.execute(f"INSERT INTO trades_outcomes_v11 ({col_list}) SELECT {col_list} FROM trades_outcomes")  # nosec B608 # Column identifiers come from SQLite and are double-quoted.
        connection.execute("DROP TABLE trades_outcomes")
        connection.execute("ALTER TABLE trades_outcomes_v11 RENAME TO trades_outcomes")
        connection.execute("""
            CREATE VIEW IF NOT EXISTS outcomes_ab AS
            SELECT a.signal_id AS signal_id,
                   s.symbol AS symbol,
                   a.exit_ts_ms AS track_a_exit_ts_ms,
                   a.exit_price AS track_a_exit_price,
                   a.exit_reason AS track_a_exit_reason,
                   a.pnl_pct_net AS track_a_pct,
                   a.pnl_r_net AS track_a_r,
                   b.exit_ts_ms AS track_b_exit_ts_ms,
                   b.exit_price AS track_b_exit_price,
                   b.exit_reason AS track_b_exit_reason,
                   b.pnl_pct_net AS track_b_pct,
                   b.pnl_r_net AS track_b_r,
                   b.pnl_r_net - a.pnl_r_net AS delta_r,
                   CASE WHEN a.exit_reason = 'BE' AND b.exit_reason = 'TP2' THEN 1 ELSE 0 END AS be_whipsaw_flag,
                   v.order_id AS bingx_order_id,
                   MAX(a.mfe_r, b.mfe_r) AS mfe_r,
                   MIN(a.mae_r, b.mae_r) AS mae_r
            FROM trades_outcomes AS a
            JOIN trades_outcomes AS b
              ON a.signal_id = b.signal_id
             AND a.track_type = 'TRACK_A_BE'
             AND b.track_type = 'TRACK_B_HOLD'
            JOIN signals AS s ON s.signal_id = a.signal_id
            LEFT JOIN vst_demo_orders AS v ON v.signal_id = a.signal_id
        """)

    @staticmethod
    def _migrate_indexes_v10(connection: sqlite3.Connection) -> None:
        for stmt in (
            "CREATE INDEX IF NOT EXISTS idx_signals_version_formed ON signals(logic_version, formed_at_ms DESC)",
            "CREATE INDEX IF NOT EXISTS idx_minute_alert_received ON minute_alert_candidates(received_ms)",
        ):
            connection.execute(stmt)

    @staticmethod
    def _migrate_macro_rebound(connection: sqlite3.Connection) -> None:
        _execute_schema(connection, """
CREATE TABLE IF NOT EXISTS macro_rebound_events (
    signal_id TEXT PRIMARY KEY,
    ts_ms INTEGER NOT NULL,
    symbol TEXT NOT NULL,
    pair_symbol TEXT,
    subtype TEXT NOT NULL CHECK (subtype IN ('SYNC_V_REBOUND','SINGLE_V_REBOUND','SHORT_COVER_ONLY')),
    send_to_telegram INTEGER NOT NULL CHECK (send_to_telegram IN (0,1)),
    observation_kind TEXT NOT NULL DEFAULT 'V_REBOUND',
    is_trade_entry INTEGER NOT NULL DEFAULT 0 CHECK (is_trade_entry IN (0,1)),
    direction TEXT NOT NULL DEFAULT 'LONG',
    entry_price REAL NOT NULL,
    flush_high REAL NOT NULL,
    flush_low REAL NOT NULL,
    flush_low_ts_ms INTEGER NOT NULL,
    reclaim_ratio REAL NOT NULL,
    bounce_pct REAL NOT NULL,
    dp_15m REAL,
    dp_30m REAL,
    price_z_30m REAL,
    delta_cvd_spot REAL,
    delta_cvd_perp REAL,
    oi_flush_chg_pct REAL,
    oi_bounce_chg_pct REAL,
    obi_binance REAL,
    obi_bingx REAL,
    spread_bps REAL,
    tags_json TEXT NOT NULL DEFAULT '[]',
    pair_status_json TEXT,
    outbox_id INTEGER,
    tg_delivery_status TEXT,
    tg_ack_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_macro_rebound_ts ON macro_rebound_events(ts_ms DESC, signal_id DESC);
CREATE INDEX IF NOT EXISTS idx_macro_rebound_symbol_ts ON macro_rebound_events(symbol, ts_ms DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_macro_rebound_outbox
    ON macro_rebound_events(outbox_id) WHERE outbox_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS macro_rebound_outcomes (
    signal_id TEXT NOT NULL,
    horizon TEXT NOT NULL,
    evaluated_at_ms INTEGER NOT NULL,
    entry_price REAL NOT NULL,
    mfe_pct REAL NOT NULL,
    mae_pct REAL NOT NULL,
    ret_close_pct REAL NOT NULL,
    failure_tag TEXT NOT NULL,
    PRIMARY KEY (signal_id, horizon)
);
""")

    @staticmethod
    def _migrate_signal_lifecycle(connection: sqlite3.Connection) -> None:
        columns = {row["name"] for row in connection.execute("PRAGMA table_info(signals)")}
        for name, dtype in (
            ("structural_candle_close_ms", "INTEGER"), ("admitted_at_ms", "INTEGER"), ("tg_ack_ms", "INTEGER"),
            ("first_touch_ms", "INTEGER"), ("first_touch_exchange", "TEXT"), ("first_touch_source", "TEXT"),
            ("vst_attempt_ms", "INTEGER"), ("vst_mark_price", "REAL"), ("vst_touched_before_submit", "INTEGER"),
            ("vst_response_ms", "INTEGER"), ("vst_first_fill_ms", "INTEGER"), ("vst_full_fill_ms", "INTEGER"),
            ("vst_avg_fill_price", "REAL"), ("terminal_reason", "TEXT"),
        ):
            if name not in columns:
                connection.execute(f"ALTER TABLE signals ADD COLUMN {name} {dtype}")
        extend_phase_schema(connection, (
            ("outbox_id", "INTEGER"), ("tg_delivery_status", "TEXT"), ("tg_ack_ms", "INTEGER"),
            ("bar_close_ms", "INTEGER"), ("lag_move_pct", "REAL"),
        ))
        connection.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_phase_outbox ON microstructure_events(outbox_id)
            WHERE family='phase' AND outbox_id IS NOT NULL
        """)

    @staticmethod
    def _migrate_pump_observations(connection: sqlite3.Connection) -> None:
        extend_phase_schema(connection, (
            ("oi_adv_available", "INTEGER"), ("observation_kind", "TEXT"), ("is_trade_entry", "INTEGER"),
        ))

    @staticmethod
    def _migrate_outbox_claims(connection: sqlite3.Connection) -> None:
        columns = {row["name"] for row in connection.execute(_DELIVERY_OUTBOX_INFO)}
        if "sending_started_at_ms" not in columns:
            connection.execute("ALTER TABLE delivery_outbox ADD COLUMN sending_started_at_ms INTEGER")

    @staticmethod
    def _migrate_indexes(connection: sqlite3.Connection) -> None:
        for stmt in (
            "CREATE INDEX IF NOT EXISTS idx_signals_state_formed ON signals(state, formed_at_ms)",
            "CREATE INDEX IF NOT EXISTS idx_working_trades_signal_source ON working_trades(signal_id, source)",
            "CREATE INDEX IF NOT EXISTS idx_trade_events_signal_ts ON trade_events(signal_id, event_ts_ms)",
            "CREATE INDEX IF NOT EXISTS idx_minute_alert_ts ON minute_alert_candidates(ts_ms)",
        ):
            connection.execute(stmt)

    @staticmethod
    def _migrate_diagnostics(connection: sqlite3.Connection) -> None:
        for table, definitions in (
            ("trades_outcomes", (("diagnostic_tags_json", "TEXT"),)),
            ("microstructure_events", (("bar_close_ms", "INTEGER"), ("lag_move_pct", "REAL"))),
        ):
            existing = {row["name"] for row in connection.execute(f"PRAGMA table_info({table})")}
            for name, dtype in definitions:
                if name not in existing:
                    connection.execute(f"ALTER TABLE {table} ADD COLUMN {name} {dtype}")

    @staticmethod
    def _migrate_outcome_provenance(connection: sqlite3.Connection) -> None:
        outbox_columns = {row["name"] for row in connection.execute(_DELIVERY_OUTBOX_INFO)}
        if "next_attempt_at_ms" not in outbox_columns:
            connection.execute("ALTER TABLE delivery_outbox ADD COLUMN next_attempt_at_ms INTEGER")
        if "dedup_key" not in outbox_columns:
            connection.execute("ALTER TABLE delivery_outbox ADD COLUMN dedup_key TEXT")
            connection.execute("""
                UPDATE delivery_outbox SET dedup_key=json_extract(payload_json,'$._delivery_key')
                WHERE json_type(payload_json,'$._delivery_key')='text'
            """)
            connection.execute("""
                UPDATE delivery_outbox SET payload_json=json_set(payload_json,'$._delivery_policy','muted')
                WHERE state='PENDING' AND id IN (
                    SELECT outbox_id FROM microstructure_events WHERE family='minute' AND kind='BREAKOUT'
                )
            """)
        connection.execute("CREATE INDEX IF NOT EXISTS idx_outbox_dedup_key ON delivery_outbox(dedup_key,state)")
        connection.execute("CREATE INDEX IF NOT EXISTS idx_outbox_next_attempt ON delivery_outbox(state,next_attempt_at_ms)")
        for table, definitions in (
            ("signals", (("decision_policy_id", "TEXT"), ("model_entry_at_open", "INTEGER"),
                         ("fill_evidence", "TEXT"), ("markouts_json", "TEXT"))),
            ("trades_outcomes", (("outcome_revision", "INTEGER"), ("data_watermark_ms", "INTEGER"),
                                 ("outcome_policy_id", "TEXT"), ("risk_scale", "REAL"),
                                 ("funding_carry_pct", "REAL"), ("funding_carry_r", "REAL"),
                                 ("pnl_r_net_with_carry", "REAL"))),
            ("pump_dump_outcomes", (("net_ret_close_pct", "REAL"), ("intrabar_exit_ambiguous", "INTEGER"))),
            ("macro_rebound_events", (("first_ts_ms", "INTEGER"), ("available_at_ms", "INTEGER"),
                                      ("available_price", "REAL"), ("long_liquidations_json", "TEXT"))),
        ):
            existing = {row["name"] for row in connection.execute(f"PRAGMA table_info({table})")}
            for name, dtype in definitions:
                if name not in existing:
                    connection.execute(f"ALTER TABLE {table} ADD COLUMN {name} {dtype}")

    async def upsert_asset_meta(
        self,
        symbol: str,
        *,
        tick_size: Optional[float],
        step_size: Optional[float],
        min_notional: Optional[float],
        adv_24h: Optional[float],
        updated_at_ms: int,
        has_spot_market: Optional[bool] = None,
    ) -> None:
        await self._run_write(
            self._upsert_asset_meta_sync,
            symbol,
            tick_size,
            step_size,
            min_notional,
            adv_24h,
            updated_at_ms,
            has_spot_market,
        )

    def _upsert_asset_meta_sync(
        self, symbol: str, tick: Optional[float], step: Optional[float], minimum: Optional[float],
        adv: Optional[float], updated: int, has_spot_market: Optional[bool],
    ) -> None:
        with self._connection() as connection:
            connection.execute(
                """INSERT INTO assets_meta (
                       symbol,tick_size,step_size,min_notional,adv_24h,updated_at_ms,has_spot_market
                   ) VALUES (?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(symbol) DO UPDATE SET tick_size=excluded.tick_size,
                   step_size=excluded.step_size, min_notional=excluded.min_notional,
                   adv_24h=excluded.adv_24h, updated_at_ms=excluded.updated_at_ms,
                   has_spot_market=excluded.has_spot_market""",
                (symbol, tick, step, minimum, adv, updated,
                 int(has_spot_market) if has_spot_market is not None else None),
            )


    def _get_one_sync(self, table: str, key: str, value: str) -> Optional[dict[str, Any]]:
        # Keep the SQL identifiers fixed even if a future caller accepts request data.
        queries = {
            ("zones", "zone_id"): "SELECT * FROM zones WHERE zone_id=?",
            ("signals", "signal_id"): "SELECT * FROM signals WHERE signal_id=?",
            ("outcomes_ab", "signal_id"): "SELECT * FROM outcomes_ab WHERE signal_id=?",
            ("vst_demo_orders", "signal_id"): "SELECT * FROM vst_demo_orders WHERE signal_id=?",
        }
        query = queries.get((table, key))
        if query is None:
            raise ValueError("Unsupported repository lookup")
        with self._read_connection() as connection:
            row = connection.execute(query, (value,)).fetchone()
            return dict(row) if row is not None else None


def _execute_schema(connection: sqlite3.Connection, script: str) -> None:
    statement = ""
    for line in script.splitlines(keepends=True):
        statement += line
        if sqlite3.complete_statement(statement):
            connection.execute(statement)
            statement = ""
    if statement.strip():
        raise ValueError("Incomplete SQLite migration statement")
