"""Async-facing SQLite WAL repository isolated from the live v1 database."""

import asyncio
import hashlib
import json
import math
import sqlite3
import time
from contextlib import closing, contextmanager
from dataclasses import asdict
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator, Optional

from core.types import AnomalyEvent, SignalPlan, Zone
from storage.microstructure_events import RECENT as RECENT_MICROSTRUCTURE
from storage.microstructure_events import SCHEMA as MICROSTRUCTURE_SCHEMA
from storage.microstructure_events import migrate as migrate_microstructure
from snapshot.store import TIMEFRAME_MS
from storage import trade_journal
from storage.db_executor import SQLiteWriter
from strategies.course import SIGNAL_LOGIC_VERSION


def _positive_number(value: Any) -> Optional[float]:
    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return number if math.isfinite(number) and number > 0 else None


DEFAULT_DB_PATH = Path("data/edgehunter_v2_clean.db")
SIGNAL_STATES = frozenset(
    {"WATCHING", "FORMING", "PENDING", "IN_TRADE", "OUTCOME", "MISSED", "EXPIRED", "INVALIDATED"}
)
_ALLOWED_TRANSITIONS = {
    "WATCHING": {"FORMING", "EXPIRED", "INVALIDATED"},
    "FORMING": {"PENDING", "EXPIRED", "INVALIDATED"},
    "PENDING": {"IN_TRADE", "MISSED", "EXPIRED", "INVALIDATED"},
    "IN_TRADE": {"OUTCOME"},
    "OUTCOME": set(),
    "MISSED": set(),
    "EXPIRED": set(),
    "INVALIDATED": set(),
}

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
    track_type TEXT NOT NULL CHECK (track_type IN ('TRACK_A_BE','TRACK_B_HOLD')),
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
CREATE TABLE IF NOT EXISTS screener_grid_dca_latest (
    symbol TEXT PRIMARY KEY,
    as_of_ms INTEGER NOT NULL,
    classification TEXT NOT NULL CHECK (classification IN
        ('GRID_READY','DCA_READY','BOTH_READY','SKIP','DATA_INSUFFICIENT')),
    direction TEXT,
    warning_flags_json TEXT NOT NULL,
    reject_reasons_json TEXT NOT NULL,
    metrics_json TEXT NOT NULL,
    grid_preset_json TEXT,
    dca_preset_json TEXT,
    hours_in_regime REAL,
    updated_at_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_grid_dca_latest_asof ON screener_grid_dca_latest(as_of_ms);
CREATE TABLE IF NOT EXISTS screener_grid_dca_history (
    id INTEGER PRIMARY KEY,
    symbol TEXT NOT NULL,
    as_of_ms INTEGER NOT NULL,
    classification TEXT NOT NULL CHECK (classification IN
        ('GRID_READY','DCA_READY','BOTH_READY','SKIP','DATA_INSUFFICIENT')),
    direction TEXT,
    warning_flags_json TEXT NOT NULL,
    reject_reasons_json TEXT NOT NULL,
    metrics_json TEXT NOT NULL,
    grid_preset_json TEXT,
    dca_preset_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_grid_dca_history_symbol_asof
    ON screener_grid_dca_history(symbol, as_of_ms);
CREATE INDEX IF NOT EXISTS idx_grid_dca_history_asof
    ON screener_grid_dca_history(as_of_ms);
CREATE TABLE IF NOT EXISTS active_manual_bots (
    bot_id INTEGER PRIMARY KEY,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL DEFAULT 'BingX',
    bot_type TEXT NOT NULL CHECK (bot_type IN ('GRID','DCA')),
    side TEXT NOT NULL CHECK (side IN ('LONG','SHORT','NEUTRAL')),
    grid_lower REAL,
    grid_upper REAL,
    dca_entry REAL,
    active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0,1)),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    last_alert_code TEXT,
    last_alert_at_ms INTEGER,
    CHECK (bot_type != 'GRID' OR (grid_lower IS NOT NULL AND grid_upper IS NOT NULL
                                  AND grid_lower < grid_upper)),
    CHECK (bot_type != 'DCA' OR dca_entry IS NOT NULL)
);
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
    mfe_pct REAL NOT NULL,
    mae_pct REAL NOT NULL,
    ret_close_pct REAL NOT NULL,
    failure_tag TEXT NOT NULL,
    PRIMARY KEY (signal_id, horizon)
);
CREATE INDEX IF NOT EXISTS idx_manual_bots_active_symbol
    ON active_manual_bots(active, symbol);
CREATE TABLE IF NOT EXISTS active_manual_bot_alerts (
    bot_id INTEGER NOT NULL REFERENCES active_manual_bots(bot_id) ON DELETE CASCADE,
    alert_code TEXT NOT NULL,
    last_alert_at_ms INTEGER NOT NULL,
    PRIMARY KEY(bot_id, alert_code)
);
"""


class SQLiteRepo:
    """SQLite repository whose public methods await blocking sqlite work in threads."""

    def __init__(self, db_path: str | Path = DEFAULT_DB_PATH) -> None:
        self.db_path = Path(db_path)
        self._writer = SQLiteWriter()

    async def close(self) -> None:
        await self._writer.close()

    def _connect(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.db_path, timeout=10)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 5000")
        connection.execute("PRAGMA synchronous=NORMAL")
        connection.execute("PRAGMA foreign_keys=ON")
        return connection

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    async def initialize(self) -> None:
        """Create the six-table schema and enable WAL mode."""
        await self._run_write(self._initialize_sync)

    async def _run_write(self, operation: Any, *args: Any) -> Any:
        """Serialize this repository's writes while keeping SQLite off the event loop."""
        return await self._writer.run(operation, *args)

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
              AND notified_at_ms IS NULL AND tg_msg_id IS NULL ORDER BY ts_ms,event_id
        """, (start_ms, end_ms))
        return [dict(row) for row in rows]

    async def mark_macro_notified(self, event_id: str, stamp: int, message_id: int) -> None:
        def write():
            with self._connection() as db:
                db.execute("UPDATE macro_events SET notified_at_ms=?,tg_msg_id=? WHERE event_id=?",
                           (stamp, message_id, event_id))
        await self._run_write(write)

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

    async def latest_screener_update_ms(self) -> int | None:
        rows = await asyncio.to_thread(self._read_rows, "SELECT MAX(updated_at_ms) FROM screener_grid_dca_latest")
        return rows[0][0]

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

    def _read_rows(self, sql: str, params: tuple | dict = ()) -> list[sqlite3.Row]:
        uri = self.db_path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as connection:
            connection.row_factory = sqlite3.Row
            return connection.execute(sql, params).fetchall()

    def _initialize_sync(self) -> None:
        with self._connection() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("BEGIN IMMEDIATE")
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            if version > 1:
                raise RuntimeError(f"Unsupported SQLite schema version: {version}")
            if version == 1:
                return
            _execute_schema(connection, _SCHEMA + MICROSTRUCTURE_SCHEMA + trade_journal.SCHEMA)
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
            connection.execute("DROP VIEW IF EXISTS outcomes_ab")
            _execute_schema(connection, _SCHEMA + MICROSTRUCTURE_SCHEMA)
            connection.execute("""
                INSERT OR IGNORE INTO signal_zone_uses
                SELECT s.signal_id, s.symbol, s.zone_id, z.low_price, z.high_price,
                       s.entered_at_ms
                FROM signals s JOIN zones z USING(zone_id)
                WHERE s.strategy_id IN ('SFP_REVERSAL','TREND_BREAKOUT')
                  AND s.entered_at_ms IS NOT NULL
            """)
            self._migrate_grid_screener(connection)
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
            migrate_microstructure(connection)
            connection.execute("CREATE INDEX IF NOT EXISTS idx_vst_snapshot_observed "
                               "ON vst_reconcile_snapshots(observed_at_ms)")
            connection.execute("PRAGMA user_version=1")

    @staticmethod
    def _migrate_grid_screener(connection: sqlite3.Connection) -> None:
        """Additive migrations for installations with an earlier screener schema."""
        required_columns = {
            "screener_grid_dca_latest": {
                "direction": "TEXT",
                "warning_flags_json": "TEXT NOT NULL DEFAULT '[]'",
                "reject_reasons_json": "TEXT NOT NULL DEFAULT '[]'",
                "metrics_json": "TEXT NOT NULL DEFAULT '{}'",
                "grid_preset_json": "TEXT", "dca_preset_json": "TEXT",
                "hours_in_regime": "REAL", "updated_at_ms": "INTEGER NOT NULL DEFAULT 0",
            },
            "screener_grid_dca_history": {
                "direction": "TEXT",
                "warning_flags_json": "TEXT NOT NULL DEFAULT '[]'",
                "reject_reasons_json": "TEXT NOT NULL DEFAULT '[]'",
                "metrics_json": "TEXT NOT NULL DEFAULT '{}'",
                "grid_preset_json": "TEXT", "dca_preset_json": "TEXT",
            },
            "active_manual_bots": {
                "exchange": "TEXT NOT NULL DEFAULT 'BingX'", "bot_type": "TEXT NOT NULL DEFAULT 'GRID'",
                "side": "TEXT NOT NULL DEFAULT 'NEUTRAL'", "grid_lower": "REAL",
                "grid_upper": "REAL", "dca_entry": "REAL", "active": "INTEGER NOT NULL DEFAULT 1",
                "created_at_ms": "INTEGER NOT NULL DEFAULT 0", "updated_at_ms": "INTEGER NOT NULL DEFAULT 0",
                "last_alert_code": "TEXT", "last_alert_at_ms": "INTEGER",
            },
        }
        for table, columns in required_columns.items():
            present = {row["name"] for row in connection.execute(f"PRAGMA table_info({table})")}
            for name, definition in columns.items():
                if name not in present:
                    connection.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")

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
                placeholders = ",".join("?" for _ in zone_ids)
                connection.execute(
                    f"UPDATE zones SET is_active=0 WHERE symbol=? AND is_active=1 "
                    f"AND zone_id NOT IN ({placeholders})",
                    (symbol, *zone_ids),
                )
            else:
                connection.execute("UPDATE zones SET is_active=0 WHERE symbol=? AND is_active=1", (symbol,))
            for zone in zones:
                self._upsert_zone_row(connection, zone)

    async def get_zone(self, zone_id: str) -> Optional[dict[str, Any]]:
        return await asyncio.to_thread(self._get_one_sync, "zones", "zone_id", zone_id)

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

    async def create_signal(
        self,
        plan: SignalPlan,
        *,
        entered_at_ms: Optional[int] = None,
        closed_at_ms: Optional[int] = None,
        tg_topic_id: Optional[int] = None,
        tg_root_msg_id: Optional[int] = None,
        snapshot_ref: Optional[str] = None,
    ) -> None:
        if plan.state not in SIGNAL_STATES:
            raise ValueError(f"Неизвестное состояние сигнала: {plan.state}")
        await self._run_write(
            self._create_signal_sync,
            plan,
            entered_at_ms,
            closed_at_ms,
            tg_topic_id,
            tg_root_msg_id,
            snapshot_ref,
        )

    def _create_signal_sync(self, plan: SignalPlan, entered: Optional[int], closed: Optional[int], topic: Optional[int], root: Optional[int], snapshot: Optional[str]) -> None:
        with self._connection() as connection:
            self._insert_signal_row(connection, plan, entered, closed, topic, root, snapshot)

    async def admit_signal(self, zone: Zone, plan: SignalPlan, as_of_ms: int, context=None, *, replace_pending=None) -> Optional[str]:
        return await self._run_write(self._admit_signal_sync, zone, plan, as_of_ms, context, replace_pending)

    def _admit_signal_sync(self, zone: Zone, plan: SignalPlan, as_of_ms: int, context=None, replace_pending=None) -> Optional[str]:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            if replace_pending is not None:
                cursor = connection.execute(
                    """UPDATE signals SET state='INVALIDATED', closed_at_ms=?, reject_reason='TRIANGLE_REPROJECTED'
                       WHERE signal_id=? AND zone_id=? AND state='PENDING' AND logic_version=?""",
                    (as_of_ms, replace_pending, zone.zone_id, SIGNAL_LOGIC_VERSION),
                )
                if not cursor.rowcount:
                    return "COURSE_ACTIVE_SYMBOL"
                trade_journal.sync_model(connection, replace_pending)
            reason = self._signal_blocker(connection, zone, plan)
            if reason is not None:
                connection.rollback()
                return reason
            self._upsert_zone_row(connection, zone)
            version = SIGNAL_LOGIC_VERSION if plan.setup_kind else 3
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
                                    version, snapshot, (zone.low, zone.high))
            return None

    async def signal_blocker(self, zone: Zone, plan: SignalPlan) -> Optional[str]:
        return await asyncio.to_thread(self._signal_blocker_sync, zone, plan)

    def _signal_blocker_sync(self, zone: Zone, plan: SignalPlan) -> Optional[str]:
        with self._connection() as connection:
            return self._signal_blocker(connection, zone, plan)

    @staticmethod
    def _signal_blocker(connection, zone: Zone, plan: SignalPlan) -> Optional[str]:
        if connection.execute("SELECT 1 FROM signals WHERE signal_id=?", (plan.signal_id,)).fetchone():
            return "SIGNAL_ALREADY_EXISTS"
        if plan.setup_kind:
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
            if connection.execute(
                "SELECT 1 FROM signals WHERE symbol=? AND state IN ('PENDING','IN_TRADE') LIMIT 1",
                (plan.symbol,),
            ).fetchone():
                return "COURSE_ACTIVE_SYMBOL"
            last_use = connection.execute(
                "SELECT MAX(activated_at_ms) FROM signal_zone_uses u JOIN signals s USING(signal_id) WHERE u.symbol=? AND u.zone_id=? AND s.entered_at_ms IS NOT NULL",
                (plan.symbol, zone.zone_id),
            ).fetchone()[0]
            if last_use is not None and (
                not plan.setup_kind.endswith("_REENTRY") or (plan.triggered_at_ms or 0) <= last_use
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
    def _insert_signal_row(connection, plan, entered, closed, topic, root, snapshot, logic_version=None, context=None, zone_bounds=None) -> None:
        setup = None
        if plan.setup_kind:
            setup = json.dumps({
                **{field: getattr(plan, field) for field in (
                    "setup_kind", "structure_tf", "trigger_tf", "entry_mode", "invalidation_low", "invalidation_high",
                    "structure_atr",
                )},
                "context_snapshot": context or {}, "zone_bounds": zone_bounds,
            }, allow_nan=False)
            logic_version = SIGNAL_LOGIC_VERSION
        connection.execute(
            """INSERT INTO signals (
                signal_id, symbol, strategy_id, direction, state, formed_at_ms,
                triggered_at_ms, entered_at_ms, closed_at_ms, entry_price, sl_price,
                tp1_price, tp2_price, cost_pct, rr_net, zone_id, tg_topic_id,
                tg_root_msg_id, reject_reason, snapshot_ref, logic_version, setup_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                plan.signal_id, plan.symbol, plan.strategy_id, plan.direction, plan.state,
                plan.formed_at_ms, plan.triggered_at_ms, entered, closed, plan.entry,
                plan.sl, plan.tp1, plan.tp2, plan.cost_pct, plan.rr_net, plan.zone_id,
                topic, root, plan.reject_reason, snapshot, logic_version, setup,
            ),
        )

        trade_journal.sync_model(connection, plan.signal_id)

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
                connection.execute(
                    "UPDATE trade_events SET tg_state='AMBIGUOUS_VERIFY',tg_retry_at_ms=? WHERE tg_state='SENDING'",
                    (now_ms + 120_000,),
                )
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

    async def claim_trade_followup(self, event_id: int) -> bool:
        def write():
            with self._connection() as connection:
                changed = connection.execute("""
                    UPDATE trade_events SET tg_state='SENDING'
                    WHERE id=? AND tg_state IN ('PENDING','RETRY') AND NOT EXISTS (
                        SELECT 1 FROM trade_events pause WHERE pause.signal_id=trade_events.signal_id
                          AND pause.tg_state IN ('AMBIGUOUS_VERIFY','ROOT_UNAVAILABLE','SENDING')
                    )
                """, (event_id,))
                return changed.rowcount == 1
        return await self._run_write(write)

    async def finish_trade_followup(
        self, event_id: int, status: str, *, message_id: int | None = None, retry_at_ms: int | None = None,
    ) -> None:
        if status == "AMBIGUOUS_VERIFY":
            retry_at_ms = time.time_ns() // 1_000_000 + 120_000
        def write():
            with self._connection() as connection:
                connection.execute("""
                    UPDATE trade_events SET tg_state=?,tg_message_id=?,tg_retry_at_ms=?
                    WHERE id=? AND tg_state='SENDING'
                """, (status, message_id, retry_at_ms, event_id))
        await self._run_write(write)

    async def record_trade_events(self, signal_id: str, events, *, source: str = trade_journal.MODEL) -> None:
        def write():
            with self._connection() as connection:
                trade_journal.write_events(connection, signal_id, source, events)
        await self._run_write(write)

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

    def _update_signal_state_sync(self, signal_id: str, new_state: str, triggered: Optional[int], entered: Optional[int], closed: Optional[int],
                                  entry_fill_px: Optional[float] = None, reject_reason: str | None = None,
                                  event_details: dict[str, Any] | None = None) -> None:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT state FROM signals WHERE signal_id=?", (signal_id,)).fetchone()
            if row is None:
                raise KeyError(f"Сигнал не найден: {signal_id}")
            old_state = row["state"]
            if new_state != old_state and new_state not in _ALLOWED_TRANSITIONS[old_state]:
                raise ValueError(f"Недопустимый переход состояния: {old_state} → {new_state}")
            connection.execute(
                """UPDATE signals SET state=?,
                   triggered_at_ms=COALESCE(?, triggered_at_ms),
                   entered_at_ms=COALESCE(?, entered_at_ms),
                   closed_at_ms=COALESCE(?, closed_at_ms),
                   entry_fill_px=COALESCE(entry_fill_px, ?),
                   reject_reason=COALESCE(?, reject_reason)
                   WHERE signal_id=?""",
                (new_state, triggered, entered, closed, entry_fill_px, reject_reason, signal_id),
            )
            if new_state == "IN_TRADE":
                connection.execute("""
                    INSERT OR IGNORE INTO signal_zone_uses
                    SELECT s.signal_id,s.symbol,s.zone_id,
                           COALESCE(json_extract(s.setup_json, '$.zone_bounds[0]'),z.low_price),
                           COALESCE(json_extract(s.setup_json, '$.zone_bounds[1]'),z.high_price),s.entered_at_ms
                    FROM signals s JOIN zones z USING(zone_id)
                    WHERE s.signal_id=? AND s.entered_at_ms IS NOT NULL
                      AND (s.setup_json IS NOT NULL OR s.strategy_id IN ('SFP_REVERSAL','TREND_BREAKOUT'))
                """, (signal_id,))

            trade_journal.sync_model(connection, signal_id, state_event=new_state != old_state, details=event_details)

    async def active_signals(self) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._active_signals_sync)

    def _active_signals_sync(self) -> list[dict[str, Any]]:
        with self._connection() as connection:
            return [dict(row) for row in connection.execute(
                "SELECT * FROM signals WHERE state IN ('PENDING', 'IN_TRADE') ORDER BY formed_at_ms"
            )]

    async def invalidate_pending_triangle(self, signal_id: str, at_ms: int) -> None:
        def write():
            with self._connection() as connection:
                changed = connection.execute(
                    """UPDATE signals SET state='INVALIDATED', closed_at_ms=?, reject_reason='TRIANGLE_PROJECTION_ENDED'
                       WHERE signal_id=? AND state='PENDING' AND logic_version=?
                         AND json_extract(setup_json,'$.setup_kind')='TRIANGLE'""",
                    (at_ms, signal_id, SIGNAL_LOGIC_VERSION),
                )
                if changed.rowcount:
                    trade_journal.sync_model(connection, signal_id)
        await self._run_write(write)

    async def pending_triangle(self, symbol: str) -> Optional[dict[str, Any]]:
        def read():
            with self._connection() as connection:
                row = connection.execute(
                    """SELECT * FROM signals WHERE symbol=? AND logic_version=? AND state='PENDING'
                       AND json_extract(setup_json,'$.setup_kind')='TRIANGLE' LIMIT 1""",
                    (symbol, SIGNAL_LOGIC_VERSION),
                ).fetchone()
                return dict(row) if row else None
        return await asyncio.to_thread(read)

    async def pending_course_signal(self, symbol: str, kinds: tuple[str, ...]) -> Optional[dict[str, Any]]:
        def read():
            with self._connection() as connection:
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
                    UPDATE signals SET state='INVALIDATED',closed_at_ms=?,reject_reason='DATA_DEGRADED'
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
                    """UPDATE signals SET state='INVALIDATED', closed_at_ms=?, reject_reason=?
                       WHERE signal_id=? AND state='PENDING' AND logic_version=?""",
                    (cutoff, reason, signal_id, SIGNAL_LOGIC_VERSION),
                )
                if changed.rowcount:
                    trade_journal.sync_model(connection, signal_id)
        await self._run_write(write)

    async def unpublished_pending_signals(self, since_ms: int, include_scalp: bool = True, *,
                                          eligible_symbols: tuple[str, ...] | None = None) -> list[dict[str, Any]]:
        def read():
            with self._connection() as connection:
                rows = [dict(row) for row in connection.execute(
                    """SELECT signal_id,symbol,strategy_id,direction,entry_price,sl_price,tp1_price,tp2_price,setup_json,state,entry_fill_px,rr_net
                       FROM signals WHERE tg_root_msg_id IS NULL AND state IN ('PENDING','IN_TRADE')
                       AND MAX(formed_at_ms, COALESCE(CAST(SUBSTR(snapshot_ref, 10) AS INTEGER), 0)) >= ?
                       AND entry_price IS NOT NULL AND sl_price IS NOT NULL AND tp1_price IS NOT NULL
                       AND logic_version=?
                       AND COALESCE(json_extract(setup_json,'$.context_snapshot.data_complete'),0)=1
                       AND (? OR COALESCE(json_extract(setup_json,'$.structure_tf'),'') <> '5m')
                       AND (COALESCE(json_extract(setup_json,'$.structure_tf'),'') <> '15m'
                            OR json_extract(setup_json,'$.context_snapshot.rsi_divergence') IS NOT NULL
                            OR json_extract(setup_json,'$.context_snapshot.macd_line_divergence') IS NOT NULL
                            OR json_extract(setup_json,'$.context_snapshot.macd_hist_divergence') IS NOT NULL
                            OR json_extract(setup_json,'$.context_snapshot.bb_squeeze')=1
                            OR json_array_length(setup_json,'$.context_snapshot.ma200_confluence')>0)
                       AND (? IS NULL OR symbol IN (SELECT value FROM json_each(?)))
                       ORDER BY CASE json_extract(setup_json,'$.structure_tf')
                                    WHEN '4h' THEN 0 WHEN '1h' THEN 1 ELSE 2 END,
                                formed_at_ms LIMIT 10""", (since_ms, SIGNAL_LOGIC_VERSION, include_scalp,
                           eligible, eligible),
                )]
                for row in rows:
                    row["setup"] = json.loads(row.pop("setup_json") or "{}")
                return rows
        eligible = json.dumps(eligible_symbols) if eligible_symbols is not None else None
        return await asyncio.to_thread(read)

    async def get_signal(self, signal_id: str) -> Optional[dict[str, Any]]:
        return await asyncio.to_thread(self._get_one_sync, "signals", "signal_id", signal_id)

    async def set_signal_telegram_root(
        self, signal_id: str, topic_id: int | None, message_id: int, *, chat_id: str, published_at_ms: int,
    ) -> None:
        def write():
            with self._connection() as connection:
                connection.execute("""
                    UPDATE signals SET tg_topic_id=?,tg_root_msg_id=?,tg_chat_id=?,tg_published_at_ms=?
                    WHERE signal_id=? AND tg_root_msg_id IS NULL
                """, (topic_id, message_id, chat_id, published_at_ms, signal_id))
        await self._run_write(write)

    def _get_one_sync(self, table: str, key: str, value: str) -> Optional[dict[str, Any]]:
        # Table and key are selected only by the repository's fixed public methods.
        with self._connection() as connection:
            row = connection.execute(f"SELECT * FROM {table} WHERE {key}=?", (value,)).fetchone()
            return dict(row) if row is not None else None

    async def record_outcome(
        self,
        *,
        signal_id: str,
        track_type: str,
        exit_ts_ms: int,
        exit_price: float,
        exit_reason: str,
        pnl_pct_net: Optional[float] = None,
        pnl_r_net: Optional[float] = None,
        mfe_r: Optional[float] = None,
        mae_r: Optional[float] = None,
        bingx_order_id: Optional[str] = None,
    ) -> int:
        if track_type not in {"TRACK_A_BE", "TRACK_B_HOLD"}:
            raise ValueError("track_type должен быть TRACK_A_BE или TRACK_B_HOLD")
        return await self._run_write(
            self._record_outcome_sync,
            signal_id, track_type, exit_ts_ms, exit_price, exit_reason,
            pnl_pct_net, pnl_r_net, mfe_r, mae_r, bingx_order_id,
        )

    def _record_outcome_sync(self, signal_id: str, track_type: str, exit_ts_ms: int, exit_price: float, exit_reason: str, pnl_pct_net: Optional[float], pnl_r_net: Optional[float], mfe_r: Optional[float], mae_r: Optional[float], bingx_order_id: Optional[str]) -> int:
        with self._connection() as connection:
            cursor = connection.execute(
                """INSERT INTO trades_outcomes (
                    signal_id, track_type, exit_ts_ms, exit_price, exit_reason,
                    pnl_pct_net, pnl_r_net, mfe_r, mae_r, bingx_order_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (signal_id, track_type, exit_ts_ms, exit_price, exit_reason,
                 pnl_pct_net, pnl_r_net, mfe_r, mae_r, bingx_order_id),
            )
            return int(cursor.lastrowid)

    async def record_ab_outcomes(
        self,
        *,
        signal_id: str,
        track_a: dict[str, Any],
        track_b: dict[str, Any],
        close_signal: bool = False,
        events=(),
    ) -> None:
        """Persist paired track outcomes and the final events in one transaction."""
        await self._run_write(self._record_ab_outcomes_sync, signal_id, track_a, track_b, close_signal, events)

    def _record_ab_outcomes_sync(
        self, signal_id: str, track_a: dict[str, Any], track_b: dict[str, Any], close_signal: bool, events,
    ) -> None:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            trade_journal.sync_model(connection, signal_id, state_event=False)
            trade_journal.write_events(connection, signal_id, trade_journal.MODEL, events)
            if close_signal:
                changed = connection.execute(
                    "UPDATE signals SET state='OUTCOME', closed_at_ms=? "
                    "WHERE signal_id=? AND state='IN_TRADE'",
                    (max(track_a["exit_ts_ms"], track_b["exit_ts_ms"]), signal_id),
                )
                if changed.rowcount != 1:
                    raise ValueError(f"Сигнал не находится в IN_TRADE: {signal_id}")
                trade_journal.sync_model(connection, signal_id)
            for track_type, outcome in (
                ("TRACK_A_BE", track_a),
                ("TRACK_B_HOLD", track_b),
            ):
                connection.execute(
                    """INSERT INTO trades_outcomes (
                        signal_id, track_type, exit_ts_ms, exit_price, exit_reason,
                        pnl_pct_net, pnl_r_net, mfe_r, mae_r, bingx_order_id
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(signal_id, track_type) DO UPDATE SET
                        exit_ts_ms=excluded.exit_ts_ms, exit_price=excluded.exit_price,
                        exit_reason=excluded.exit_reason, pnl_pct_net=excluded.pnl_pct_net,
                        pnl_r_net=excluded.pnl_r_net, mfe_r=excluded.mfe_r,
                        mae_r=excluded.mae_r, bingx_order_id=excluded.bingx_order_id""",
                    (
                        signal_id, track_type, outcome["exit_ts_ms"], outcome["exit_price"],
                        outcome["exit_reason"], outcome.get("pnl_pct_net"),
                        outcome.get("pnl_r_net"), outcome.get("mfe_r"),
                        outcome.get("mae_r"), outcome.get("bingx_order_id"),
                    ),
                )

                trade_journal.write_events(connection, signal_id, trade_journal.MODEL, ({
                    "kind": "TRACK_CLOSED", "track": track_type, "event_ts_ms": outcome["exit_ts_ms"],
                    "price": outcome["exit_price"], "reason": outcome["exit_reason"],
                    "details": {"pnl_r": outcome.get("pnl_r_net"), "mfe_r": outcome.get("mfe_r"),
                                "mae_r": outcome.get("mae_r")},
                },))

    async def get_ab_outcome(self, signal_id: str) -> Optional[dict[str, Any]]:
        return await asyncio.to_thread(self._get_one_sync, "outcomes_ab", "signal_id", signal_id)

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
                   s.state AS signal_state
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
                db.execute("BEGIN IMMEDIATE")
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
                    state = "EXPIRED" if reason == "VST_ENTRY_WINDOW_EXPIRED" else "FAILED"
                    db.execute("""
                        INSERT INTO vst_demo_orders (signal_id,client_order_id,exchange_symbol,state,completion_json)
                        VALUES (?,?,?,?,?) ON CONFLICT(signal_id) DO NOTHING
                    """, (signal_id, client_id, symbol, state, json.dumps({"reason": reason})))
                    trade_journal.write_events(db, signal_id, trade_journal.VST, (
                        {"kind": "NO_FILL_CLOSED", "event_ts_ms": stamp, "reason": reason},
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
              AND w.state NOT IN ('EXIT_CLEANUP','CLOSED','NO_FILL_CLOSED','REJECTED')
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
                entry_order_status=CASE WHEN entry_order_status IN ('FILLED','CANCELLED','EXPIRED','FAILED','REJECTED')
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

    async def save_vst_snapshot(self, stamp: int, positions, open_orders, orders_count: int, fills) -> None:
        def write():
            with self._connection() as db:
                db.execute("BEGIN IMMEDIATE")
                current = _canonical_vst_snapshot(positions, open_orders)
                previous = db.execute(
                    "SELECT observed_at_ms,positions_json,open_orders_json "
                    "FROM vst_reconcile_snapshots ORDER BY id DESC LIMIT 1"
                ).fetchone()
                if (previous is None or stamp >= previous["observed_at_ms"] + 300_000
                        or _snapshot_digest(current) != _snapshot_digest(_canonical_vst_snapshot(
                            json.loads(previous["positions_json"]), json.loads(previous["open_orders_json"])
                        ))):
                    db.execute("""
                        INSERT INTO vst_reconcile_snapshots
                            (observed_at_ms,positions_json,open_orders_json,orders_count,fills_count)
                        VALUES (?,?,?,?,?)
                    """, (stamp, *current, orders_count, len(fills)))
                db.execute("""
                    DELETE FROM vst_reconcile_snapshots WHERE id IN (
                        SELECT id FROM vst_reconcile_snapshots WHERE observed_at_ms < ?
                        ORDER BY observed_at_ms LIMIT 1000
                    )
                """, (stamp - 72 * 3_600_000,))
                entries = set()
                for fill in fills:
                    owner = self._vst_fill_owner(db, fill)
                    signal_id = owner["signal_id"] if owner else None
                    db.execute("""
                        INSERT INTO vst_fills (fill_id,signal_id,exchange_symbol,order_id,side,
                            fill_ts_ms,price,quantity,realized_pnl_usdt,fee_usdt,raw_json)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(fill_id) DO UPDATE SET
                            signal_id=COALESCE(vst_fills.signal_id,excluded.signal_id),
                            realized_pnl_usdt=COALESCE(excluded.realized_pnl_usdt,vst_fills.realized_pnl_usdt),
                            fee_usdt=COALESCE(excluded.fee_usdt,vst_fills.fee_usdt)
                    """, (fill["fill_id"], signal_id, fill["symbol"], fill["order_id"], fill["side"], fill["ts_ms"],
                          fill["price"], fill["qty"], fill["pnl"], fill["fee"], json.dumps(fill["raw"])))
                    if owner and owner["is_entry"]:
                        entries.add((signal_id, fill["order_id"]))
                for signal_id, order_id in sorted(entries):
                    self._record_vst_entry_fill(db, signal_id, order_id, stamp)
        await self._run_write(write)

    async def save_vst_trade(self, signal_id: str, stamp: int, changes: dict, events=(), order_ids=()) -> None:
        fields = ("state", "entered_at_ms", "closed_at_ms", "reason", "vst_fill_px", "entry_order_id",
                  "entry_order_status", "position_status", "filled_qty", "realized_pnl_usdt", "execution_json",
                  "vst_fee_usdt", "vst_slippage_bps")
        def write():
            with self._connection() as db:
                db.execute("BEGIN IMMEDIATE")
                updates = {field: changes[field] for field in fields if field in changes}
                if "execution_json" in updates:
                    updates["execution_json"] = json.dumps(updates["execution_json"], allow_nan=False)
                assignments = ", ".join(field + "=?" for field in updates)
                db.execute(
                    f"UPDATE working_trades SET updated_at_ms=?{', ' + assignments if assignments else ''} "
                    "WHERE signal_id=? AND source='bingx_vst'", (stamp, *updates.values(), signal_id),
                )
                for order_id in order_ids:
                    db.execute("""
                        UPDATE vst_fills SET signal_id=? WHERE signal_id IS NULL
                          AND (order_id=? OR CAST(json_extract(raw_json,'$.triggerOrderId') AS TEXT)=?)
                          AND exchange_symbol=(SELECT exchange_symbol FROM working_trades
                                               WHERE signal_id=? AND source='bingx_vst')
                    """, (signal_id, order_id, order_id, signal_id))
                trade_journal.write_events(db, signal_id, trade_journal.VST, events)
                if "entry_order_status" in updates:
                    state = {"FILLED": "FILLED", "CANCELLED": "CANCELLED",
                             "EXPIRED": "EXPIRED", "FAILED": "FAILED", "REJECTED": "FAILED",
                             "NEW": "OPEN", "PENDING": "OPEN", "PARTIALLYFILLED": "OPEN"}.get(
                                 updates["entry_order_status"], "SUBMITTING")
                    db.execute("""
                        UPDATE vst_demo_orders SET state=?,order_id=COALESCE(?,order_id),
                            fill_price=COALESCE(?,fill_price),filled_qty=COALESCE(?,filled_qty),
                            completion_json=COALESCE(?,completion_json)
                        WHERE signal_id=?
                    """, (state, updates.get("entry_order_id"), updates.get("vst_fill_px"), updates.get("filled_qty"),
                          json.dumps({"reason": updates["reason"]}) if updates.get("reason") else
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

    async def reserve_vst_order(self, signal_id: str, client_id: str, symbol: str) -> bool:
        return await self._run_write(self._reserve_vst_order_sync, signal_id, client_id, symbol)

    def _reserve_vst_order_sync(self, signal_id: str, client_id: str, symbol: str) -> bool:
        with self._connection() as conn:
            cursor = conn.execute(
                """INSERT INTO vst_demo_orders(signal_id,client_order_id,exchange_symbol,state,next_check_at_ms)
                   SELECT signal_id,?,?,'SUBMITTING',? FROM signals WHERE signal_id=? AND state='PENDING'
                   ON CONFLICT(signal_id) DO NOTHING""",
                (client_id, symbol, time.time_ns() // 1_000_000 + 30_000, signal_id),
            )
            return cursor.rowcount == 1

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
                    WHERE signal_id=? AND state IN ('SUBMITTING','OPEN')""",
                (order_id, state, json.dumps(response, ensure_ascii=False),
                 quantity, quantity, price, quantity, quantity, signal_id),
            )

    async def claim_vst_checks(self, *, now_ms: int) -> list[dict[str, Any]]:
        return await self._run_write(self._claim_vst_checks_sync, now_ms)

    def _claim_vst_checks_sync(self, now_ms: int) -> list[dict[str, Any]]:
        with self._connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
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

    async def upsert_screener_latest_batch(self, rows: list[dict[str, Any]]) -> None:
        await self._run_write(self._upsert_screener_latest_batch_sync, rows)

    def _upsert_screener_latest_batch_sync(self, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        sql = """INSERT INTO screener_grid_dca_latest (
            symbol,as_of_ms,classification,direction,warning_flags_json,reject_reasons_json,
            metrics_json,grid_preset_json,dca_preset_json,hours_in_regime,updated_at_ms
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(symbol) DO UPDATE SET
            as_of_ms=excluded.as_of_ms,classification=excluded.classification,
            direction=excluded.direction,
            warning_flags_json=excluded.warning_flags_json,
            reject_reasons_json=excluded.reject_reasons_json,metrics_json=excluded.metrics_json,
            grid_preset_json=excluded.grid_preset_json,dca_preset_json=excluded.dca_preset_json,
            hours_in_regime=excluded.hours_in_regime,updated_at_ms=excluded.updated_at_ms"""
        values = [self._latest_values(row) for row in rows]
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.executemany(sql, values)

    async def record_screener_history(self, rows: list[dict[str, Any]]) -> None:
        await self._run_write(self._record_screener_history_sync, rows)

    def _record_screener_history_sync(self, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        sql = """INSERT INTO screener_grid_dca_history (
            symbol,as_of_ms,classification,direction,warning_flags_json,reject_reasons_json,
            metrics_json,grid_preset_json,dca_preset_json
        ) VALUES (?,?,?,?,?,?,?,?,?)"""
        values = [(
            row["symbol"], int(row["as_of_ms"]), row["classification"],
            row.get("direction"),
            _json_value(row.get("warning_flags", row.get("warning_flags_json", [])), "[]"),
            _json_value(row.get("reject_reasons", row.get("reject_reasons_json", [])), "[]"),
            _json_value(row.get("metrics", row.get("metrics_json", {})), "{}"),
            _json_value(row.get("grid_preset", row.get("grid_preset_json")), None),
            _json_value(row.get("dca_preset", row.get("dca_preset_json")), None),
        ) for row in rows]
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.executemany(sql, values)

    async def save_screener_cycle(
        self, rows: list[dict[str, Any]], *, now_ms: int, history_hours: int, interval_minutes: int = 20
    ) -> None:
        """Atomically append history and replace latest snapshots in one short txn."""
        await self._run_write(self._save_screener_cycle_sync, rows, now_ms, history_hours, interval_minutes)

    def _save_screener_cycle_sync(
        self, rows: list[dict[str, Any]], now_ms: int, history_hours: int, interval_minutes: int = 20
    ) -> None:
        if not rows:
            return
        history_limit = now_ms - history_hours * 60 * 60 * 1000
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute("DELETE FROM screener_grid_dca_latest")
            for row in rows:
                values = self._latest_values(row)
                history_values = (
                    row["symbol"], int(row["as_of_ms"]), row["classification"],
                    values[3], values[4], values[5], values[6], values[7], values[8],
                )
                connection.execute(
                    """INSERT INTO screener_grid_dca_history (
                        symbol,as_of_ms,classification,direction,warning_flags_json,reject_reasons_json,
                        metrics_json,grid_preset_json,dca_preset_json
                    ) VALUES (?,?,?,?,?,?,?,?,?)""", history_values,
                )
                hours = self._hours_in_regime_sync(
                    connection, str(row["symbol"]), str(row["classification"]),
                    now_ms, history_limit, interval_minutes,
                )
                latest_values = (*values[:9], hours, values[10])
                connection.execute(
                    """INSERT INTO screener_grid_dca_latest (
                        symbol,as_of_ms,classification,direction,warning_flags_json,reject_reasons_json,
                        metrics_json,grid_preset_json,dca_preset_json,hours_in_regime,updated_at_ms
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(symbol) DO UPDATE SET
                        as_of_ms=excluded.as_of_ms,classification=excluded.classification,
                        direction=excluded.direction,
                        warning_flags_json=excluded.warning_flags_json,
                        reject_reasons_json=excluded.reject_reasons_json,metrics_json=excluded.metrics_json,
                        grid_preset_json=excluded.grid_preset_json,dca_preset_json=excluded.dca_preset_json,
                        hours_in_regime=excluded.hours_in_regime,updated_at_ms=excluded.updated_at_ms""",
                    latest_values,
                )

    @staticmethod
    def _latest_values(row: dict[str, Any]) -> tuple[Any, ...]:
        return (
            row["symbol"], int(row["as_of_ms"]), row["classification"],
            row.get("direction"),
            _json_value(row.get("warning_flags", row.get("warning_flags_json", [])), "[]"),
            _json_value(row.get("reject_reasons", row.get("reject_reasons_json", [])), "[]"),
            _json_value(row.get("metrics", row.get("metrics_json", {})), "{}"),
            _json_value(row.get("grid_preset", row.get("grid_preset_json")), None),
            _json_value(row.get("dca_preset", row.get("dca_preset_json")), None),
            row.get("hours_in_regime"), int(row.get("updated_at_ms", row["as_of_ms"])),
        )

    async def prune_screener_history(
        self, *, now_ms: int, history_hours: int = 72, batch_size: int = 1000
    ) -> int:
        if history_hours < 1 or batch_size < 1:
            raise ValueError("history_hours и batch_size должны быть положительными")
        return await self._run_write(
            self._prune_screener_history_sync, now_ms, history_hours, batch_size,
        )

    def _prune_screener_history_sync(self, now_ms: int, history_hours: int, batch_size: int) -> int:
        cutoff = now_ms - history_hours * 60 * 60 * 1000
        deleted = 0
        while True:
            with self._connection() as connection:
                connection.execute("BEGIN IMMEDIATE")
                cursor = connection.execute(
                    """DELETE FROM screener_grid_dca_history WHERE id IN (
                        SELECT id FROM screener_grid_dca_history WHERE as_of_ms < ?
                        ORDER BY as_of_ms LIMIT ?
                    )""", (cutoff, batch_size),
                )
                count = cursor.rowcount
            deleted += count
            if count < batch_size:
                return deleted

    async def hours_in_regime(
        self, symbol: str, classification: str, *, now_ms: int, history_hours: int = 72
    ) -> Optional[float]:
        cutoff = now_ms - history_hours * 60 * 60 * 1000
        return await asyncio.to_thread(
            self._hours_in_regime_read_sync, symbol, classification, now_ms, cutoff,
        )

    def _hours_in_regime_read_sync(
        self, symbol: str, classification: str, now_ms: int, cutoff_ms: int
    ) -> Optional[float]:
        with self._connection() as connection:
            return self._hours_in_regime_sync(connection, symbol, classification, now_ms, cutoff_ms)

    @staticmethod
    def _hours_in_regime_sync(
        connection: sqlite3.Connection, symbol: str, classification: str,
        now_ms: int, cutoff_ms: int, interval_minutes: int = 20,
    ) -> Optional[float]:
        rows = connection.execute(
            """SELECT as_of_ms,classification FROM screener_grid_dca_history
               WHERE symbol=? AND as_of_ms>=? ORDER BY as_of_ms DESC""",
            (symbol, cutoff_ms),
        ).fetchall()
        if not rows:
            return None
        if rows[0]["classification"] != classification:
            return 0.0
        earliest = int(rows[0]["as_of_ms"])
        max_gap = 2 * interval_minutes * 60_000
        if now_ms - earliest > max_gap:
            return 0.0
        for row in rows[1:]:
            previous = int(row["as_of_ms"])
            if row["classification"] != classification or earliest - previous > max_gap:
                break
            earliest = previous
        return max(0.0, (now_ms - earliest) / 3_600_000)

    async def add_manual_bot(
        self, *, symbol: str, bot_type: str, side: str, now_ms: int,
        exchange: str = "BingX", grid_lower: Optional[float] = None,
        grid_upper: Optional[float] = None, dca_entry: Optional[float] = None,
    ) -> int:
        bot_type = bot_type.upper()
        side = side.upper()
        if bot_type not in {"GRID", "DCA"} or side not in {"LONG", "SHORT", "NEUTRAL"}:
            raise ValueError("Недопустимый bot_type или side")
        if bot_type == "GRID" and (grid_lower is None or grid_upper is None or grid_lower >= grid_upper):
            raise ValueError("Для GRID требуются grid_lower < grid_upper")
        if bot_type == "DCA" and dca_entry is None:
            raise ValueError("Для DCA требуется dca_entry")
        return await self._run_write(
            self._add_manual_bot_sync, symbol, bot_type, side, now_ms, exchange,
            grid_lower, grid_upper, dca_entry,
        )

    def _add_manual_bot_sync(
        self, symbol: str, bot_type: str, side: str, now_ms: int, exchange: str,
        grid_lower: Optional[float], grid_upper: Optional[float], dca_entry: Optional[float],
    ) -> int:
        with self._connection() as connection:
            cursor = connection.execute(
                """INSERT INTO active_manual_bots (
                    symbol,exchange,bot_type,side,grid_lower,grid_upper,dca_entry,active,
                    created_at_ms,updated_at_ms
                ) VALUES (?,?,?,?,?,?,?,1,?,?)""",
                (symbol, exchange, bot_type, side, grid_lower, grid_upper, dca_entry, now_ms, now_ms),
            )
            return int(cursor.lastrowid)

    async def update_manual_bot(self, bot_id: int, **changes: Any) -> None:
        allowed = {"symbol", "exchange", "bot_type", "side", "grid_lower", "grid_upper",
                   "dca_entry", "active", "updated_at_ms"}
        if not changes or set(changes) - allowed:
            raise ValueError("Недопустимые поля обновления manual bot")
        if "bot_type" in changes and changes["bot_type"] not in {"GRID", "DCA"}:
            raise ValueError("Недопустимый bot_type")
        if "side" in changes and changes["side"] not in {"LONG", "SHORT", "NEUTRAL"}:
            raise ValueError("Недопустимый side")
        await self._run_write(self._update_manual_bot_sync, bot_id, changes)

    def _update_manual_bot_sync(self, bot_id: int, changes: dict[str, Any]) -> None:
        assignments = ",".join(f"{name}=?" for name in changes)
        with self._connection() as connection:
            cursor = connection.execute(
                f"UPDATE active_manual_bots SET {assignments} WHERE bot_id=?",
                (*changes.values(), bot_id),
            )
            if cursor.rowcount != 1:
                raise KeyError(f"manual bot {bot_id} не найден")

    async def delete_manual_bot(self, bot_id: int) -> None:
        await self._run_write(self._delete_manual_bot_sync, bot_id)

    def _delete_manual_bot_sync(self, bot_id: int) -> None:
        with self._connection() as connection:
            connection.execute("DELETE FROM active_manual_bots WHERE bot_id=?", (bot_id,))

    async def list_active_manual_bots(self) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._list_active_manual_bots_sync)

    def _list_active_manual_bots_sync(self) -> list[dict[str, Any]]:
        with self._connection() as connection:
            return [dict(row) for row in connection.execute(
                "SELECT * FROM active_manual_bots WHERE active=1 ORDER BY bot_id"
            )]

    async def list_manual_bots(self) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._list_manual_bots_sync)

    def _list_manual_bots_sync(self) -> list[dict[str, Any]]:
        with self._connection() as connection:
            return [dict(row) for row in connection.execute(
                "SELECT * FROM active_manual_bots ORDER BY bot_id"
            )]

    async def get_manual_bot(self, bot_id: int) -> Optional[dict[str, Any]]:
        return await asyncio.to_thread(self._get_manual_bot_sync, bot_id)

    def _get_manual_bot_sync(self, bot_id: int) -> Optional[dict[str, Any]]:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM active_manual_bots WHERE bot_id=?", (bot_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    async def register_manual_bot_alert(
        self, bot_id: int, alert_code: str, *, now_ms: int, cooldown_ms: int
    ) -> bool:
        return await self._run_write(
            self._register_manual_bot_alert_sync, bot_id, alert_code, now_ms, cooldown_ms,
        )

    def _register_manual_bot_alert_sync(
        self, bot_id: int, alert_code: str, now_ms: int, cooldown_ms: int
    ) -> bool:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            bot = connection.execute(
                "SELECT 1 FROM active_manual_bots WHERE bot_id=? AND active=1", (bot_id,),
            ).fetchone()
            if bot is None:
                return False
            previous = connection.execute(
                "SELECT last_alert_at_ms FROM active_manual_bot_alerts WHERE bot_id=? AND alert_code=?",
                (bot_id, alert_code),
            ).fetchone()
            if previous is not None and now_ms - int(previous[0]) < cooldown_ms:
                return False
            connection.execute(
                """INSERT INTO active_manual_bot_alerts(bot_id,alert_code,last_alert_at_ms)
                   VALUES(?,?,?) ON CONFLICT(bot_id,alert_code) DO UPDATE
                   SET last_alert_at_ms=excluded.last_alert_at_ms""",
                (bot_id, alert_code, now_ms),
            )
            connection.execute(
                "UPDATE active_manual_bots SET last_alert_code=?,last_alert_at_ms=? WHERE bot_id=?",
                (alert_code, now_ms, bot_id),
            )
            return True

    async def release_manual_bot_alert(self, bot_id: int, alert_code: str, *, now_ms: int) -> None:
        await self._run_write(self._release_manual_bot_alert_sync, bot_id, alert_code, now_ms)

    async def save_minute_alert_candidate(self, payload, received_ms, reject_reason, delivery_channel="telegram"):
        def write():
            with self._connection() as db:
                db.execute(
                    """INSERT INTO minute_alert_candidates
                       (symbol,direction,ts_ms,received_ms,payload,reject_reason,delivery_channel)
                       VALUES (?,?,?,?,?,?,?)""",
                    (payload["symbol"], payload["direction"], payload["ts_ms"], received_ms,
                     json.dumps(payload), reject_reason, delivery_channel),
                )
        await self._run_write(write)

    async def minute_alert_rows(self, since_ms, *, delivered=False):
        def read():
            with self._connection() as db:
                if delivered:
                    rows = db.execute("""SELECT * FROM minute_alert_candidates WHERE delivered_ms>=?
                                         ORDER BY delivered_ms,id""", (since_ms,))
                else:
                    rows = db.execute("""SELECT * FROM minute_alert_candidates WHERE received_ms>=?
                                         AND delivered_ms IS NULL AND reject_reason IS NULL AND delivery_channel='telegram'
                                         ORDER BY received_ms,id""", (since_ms,))
                return [json.loads(row["payload"]) | {
                    key: row[key] for key in ("id", "received_ms", "delivered_ms")
                } for row in rows]
        return await asyncio.to_thread(read)

    async def finish_minute_alert(self, row, *, reason=None, delivered_ms=None):
        def write():
            with self._connection() as db:
                db.execute("""UPDATE minute_alert_candidates SET reject_reason=?, delivered_ms=?, payload=?
                              WHERE id=? AND delivered_ms IS NULL AND reject_reason IS NULL""",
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

    async def save_minute_batch(self, symbol, wave, wave_changed, candidates, received_ms, evaluated_ms, oi15):
        def write():
            with self._connection() as db:
                if wave_changed:
                    if wave is None:
                        db.execute("DELETE FROM minute_impulse_waves WHERE symbol=?", (symbol,))
                    else:
                        db.execute("""INSERT INTO minute_impulse_waves(symbol,state_json) VALUES (?,?)
                                      ON CONFLICT(symbol) DO UPDATE SET state_json=excluded.state_json""",
                                   (symbol, json.dumps(asdict(wave), allow_nan=False)))
                for event, observed, reason, channel, episode in candidates:
                    if observed:
                        cursor = db.execute("""
                            INSERT OR IGNORE INTO microstructure_events
                            (family,symbol,direction,ts_ms,kind,episode_ms,price,turnover,rvol,imbalance,
                             oi15,received_ms,evaluated_ms)
                            VALUES ('minute',?,?,?,?,?,?,?,?,?,?,?,?)
                        """, (symbol, event.direction, event.ts_ms, event.kind, episode, event.price,
                              event.turnover, event.rvol, event.imbalance, oi15, received_ms, evaluated_ms))
                        if not cursor.rowcount:
                            continue
                    payload = asdict(event) | {"raw_kind": event.kind, "evaluated_ms": evaluated_ms,
                                               "oi15": oi15, "episode_ms": episode, "wave_fsm": True}
                    db.execute("""
                        INSERT INTO minute_alert_candidates
                        (symbol,direction,ts_ms,received_ms,payload,reject_reason,delivery_channel)
                        VALUES (?,?,?,?,?,?,?)
                    """, (symbol, event.direction, event.ts_ms, received_ms,
                          json.dumps(payload, allow_nan=False), reason, channel))
        await self._run_write(write)

    async def load_zone_watches(self, symbol):
        return await asyncio.to_thread(self._read_rows,
            "SELECT zone_id,status,state_json FROM breakout_zone_watch WHERE symbol=?", (symbol,))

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
                       json.dumps(asdict(event), allow_nan=False) if event else None,
                       "sweep_expired" if state.status == "COMPLETED" else None, state.symbol, state.zone_id)
                      for state, event in rows])
        await self._run_write(write)

    async def prune_zone_watches(self, cutoff_ms, allowed_tfs):
        def write():
            with self._connection() as db:
                db.execute("BEGIN IMMEDIATE")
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
        return await asyncio.to_thread(self._read_rows, """
            SELECT symbol,zone_id,event_ms,COALESCE(observed_ms,event_ms) AS observed_ms,event_json
            FROM breakout_zone_watch WHERE status IN ('RECLAIMED','DISPLACED')
            ORDER BY COALESCE(observed_ms,event_ms),event_ms,symbol,zone_id
        """)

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


    async def undelivered_impulses(self, since_ms):
        def read():
            with self._connection() as db:
                return [dict(row) for row in db.execute(
                    """SELECT * FROM minute_impulses WHERE delivered_ms IS NULL AND ts_ms>=?
                       ORDER BY (kind='WATCH'), ts_ms LIMIT 50""", (since_ms,))]
        return await asyncio.to_thread(read)

    async def mark_impulse_delivered(self, row, stamp):
        def update():
            with self._connection() as db:
                db.execute("""UPDATE microstructure_events SET delivered_ms=?
                              WHERE family='minute' AND symbol=? AND direction=? AND ts_ms=? AND kind=?""",
                           (stamp, row["symbol"], row["direction"], row["ts_ms"], row["kind"]))
        await self._run_write(update)

    async def record_pump_dump_signal(self, signal: Any) -> None:
        await self._run_write(self._save_pump_dump_sync, signal, None, None)

    async def save_pump_dump_state(self, signal: Any, state: dict[str, Any], config_hash: str) -> None:
        await self._run_write(self._save_pump_dump_sync, signal, state, config_hash)

    async def load_pump_dump_state(self, config_hash: str, since_ms: int) -> tuple[list, list]:
        return await asyncio.to_thread(self._load_pump_dump_state_sync, config_hash, since_ms)

    def _load_pump_dump_state_sync(self, config_hash: str, since_ms: int) -> tuple[list, list]:
        with self._connection() as connection:
            states = connection.execute(
                "SELECT state_json FROM pump_dump_state WHERE config_hash = ?", (config_hash,),
            ).fetchall()
            cooldowns = connection.execute(
                """SELECT symbol, signal_type, MAX(ts_ms) AS ts_ms FROM pump_dump_signals
                   WHERE ts_ms >= ? GROUP BY symbol, signal_type""", (since_ms,),
            ).fetchall()
            return [json.loads(row[0]) for row in states], [dict(row) for row in cooldowns]

    def _save_pump_dump_sync(self, signal: Any, state: Optional[dict[str, Any]], config_hash: Optional[str]) -> None:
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
            connection.execute(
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

    async def pending_pump_dump_signals(self, *, since_ms: int) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._pending_pump_dump_signals_sync, since_ms)

    def _pending_pump_dump_signals_sync(self, since_ms: int) -> list[dict[str, Any]]:
        with self._connection() as connection:
            rows = connection.execute(
                """SELECT s.signal_id,s.ts_ms,s.symbol,s.direction,s.entry_price,s.sl_price,s.tp1_price,s.config_hash,
                          GROUP_CONCAT(o.horizon) AS done_horizons
                   FROM pump_dump_signals s
                   LEFT JOIN pump_dump_outcomes o ON o.signal_id = s.signal_id
                   WHERE s.ts_ms >= ? AND s.direction IN ('LONG','SHORT')
                   GROUP BY s.signal_id HAVING COUNT(o.horizon) < 4""",
                (since_ms,),
            ).fetchall()
            return [dict(row) for row in rows]

    async def record_pump_dump_outcome(
        self, signal_id: str, horizon: str, evaluated_at_ms: int,
        entry_price: float, mfe_pct: float, mae_pct: float, ret_close_pct: float, failure_tag: str,
    ) -> None:
        await self._run_write(
            self._record_pump_dump_outcome_sync,
            signal_id, horizon, evaluated_at_ms, entry_price, mfe_pct, mae_pct, ret_close_pct, failure_tag,
        )

    def _record_pump_dump_outcome_sync(
        self, signal_id: str, horizon: str, evaluated_at_ms: int,
        entry_price: float, mfe_pct: float, mae_pct: float, ret_close_pct: float, failure_tag: str,
    ) -> None:
        with self._connection() as connection:
            connection.execute(
                """INSERT OR IGNORE INTO pump_dump_outcomes (
                    signal_id,horizon,evaluated_at_ms,entry_price,mfe_pct,mae_pct,ret_close_pct,failure_tag
                ) VALUES (?,?,?,?,?,?,?,?)""",
                (signal_id, horizon, int(evaluated_at_ms), float(entry_price),
                 float(mfe_pct), float(mae_pct), float(ret_close_pct), failure_tag),
            )

    def _release_manual_bot_alert_sync(self, bot_id: int, alert_code: str, now_ms: int) -> None:
        with self._connection() as connection:
            connection.execute(
                "DELETE FROM active_manual_bot_alerts WHERE bot_id=? AND alert_code=? AND last_alert_at_ms=?",
                (bot_id, alert_code, now_ms),
            )
            previous = connection.execute(
                "SELECT alert_code,last_alert_at_ms FROM active_manual_bot_alerts "
                "WHERE bot_id=? ORDER BY last_alert_at_ms DESC LIMIT 1", (bot_id,),
            ).fetchone()
            connection.execute(
                "UPDATE active_manual_bots SET last_alert_code=?,last_alert_at_ms=? "
                "WHERE bot_id=? AND last_alert_code=? AND last_alert_at_ms=?",
                (previous["alert_code"] if previous else None,
                 previous["last_alert_at_ms"] if previous else None,
                 bot_id, alert_code, now_ms),
            )


def _json_value(value: Any, default: Optional[str]) -> Optional[str]:
    if value is None:
        return default
    if isinstance(value, str):
        return value
    return json.dumps(_finite_json(value), ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _execute_schema(connection: sqlite3.Connection, script: str) -> None:
    statement = ""
    for line in script.splitlines(keepends=True):
        statement += line
        if sqlite3.complete_statement(statement):
            connection.execute(statement)
            statement = ""
    if statement.strip():
        raise ValueError("Incomplete SQLite migration statement")


def _finite_json(value: Any) -> Any:
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {key: _finite_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_finite_json(item) for item in value]
    if value is None or isinstance(value, (str, int, bool)):
        return value
    return _finite_json(_json_default(value))


def _json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value) if value.is_finite() else None
    if hasattr(value, "__dataclass_fields__"):
        from dataclasses import asdict
        return asdict(value)
    raise TypeError(f"Не сериализуется в JSON: {type(value).__name__}")


def _canonical_vst_snapshot(*collections):
    return tuple("[" + ",".join(sorted(
        json.dumps(row, sort_keys=True, separators=(",", ":"), allow_nan=False) for row in rows
    )) + "]" for rows in collections)


def _snapshot_digest(documents):
    return hashlib.sha256(json.dumps(documents, separators=(",", ":")).encode()).digest()
