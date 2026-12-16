"""Canonical event schema and transactional import of older event tables."""

import sqlite3


SCHEMA = """
CREATE TABLE IF NOT EXISTS breakout_zone_latches (
    symbol TEXT NOT NULL,
    zone_id TEXT NOT NULL,
    PRIMARY KEY(symbol, zone_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS microstructure_events (
    family TEXT NOT NULL CHECK (family IN ('minute','breakout','anomaly','phase')),
    symbol TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    direction TEXT,
    kind TEXT,
    episode_ms INTEGER,
    price REAL,
    turnover REAL,
    rvol REAL,
    imbalance REAL,
    oi15 REAL,
    received_ms INTEGER,
    evaluated_ms INTEGER,
    delivered_ms INTEGER,
    breakout_ms INTEGER,
    version INTEGER,
    detected_ms INTEGER,
    evidence_json TEXT,
    outcomes_json TEXT DEFAULT '{}',
    event_id TEXT,
    z_score REAL,
    value_usd REAL,
    near_zone_id TEXT REFERENCES zones(zone_id),
    near_zone_label TEXT,
    in_zone INTEGER CHECK (in_zone IS NULL OR in_zone IN (0, 1)),
    zone_distance_atr REAL,
    context_json TEXT,
    signal_id TEXT,
    signal_type TEXT,
    prev_state TEXT,
    phase TEXT,
    config_hash TEXT,
    soft_score INTEGER,
    price_last REAL,
    bid1 REAL,
    ask1 REAL,
    is_perp_only INTEGER DEFAULT 0,
    pump_pct_from_base REAL,
    vwap_dist_pct REAL,
    poc_dist_pct REAL,
    mss_level REAL,
    rvol_15m REAL,
    vol_z_15m REAL,
    eff_ratio REAL,
    upper_wick REAL,
    oi_coin REAL,
    oi_usd REAL,
    oi_chg_15m REAL,
    oi_chg_1h REAL,
    oi_chg_4h REAL,
    funding_8h_norm REAL,
    funding_interval_h INTEGER DEFAULT 8,
    funding_window_tag TEXT,
    perp_norm_delta_15m REAL,
    spot_norm_delta_15m REAL,
    liq_short_5m_usd REAL DEFAULT 0,
    liq_long_5m_usd REAL DEFAULT 0,
    top_pos_ls_ratio REAL,
    global_acc_ls_ratio REAL,
    spread_bps REAL,
    obi_20 REAL,
    lvi_bid REAL,
    rules_json TEXT,
    invalidated_by_signal_id TEXT,
    entry_price REAL,
    sl_price REAL,
    tp1_price REAL,
    tp2_price REAL,
    rr_net REAL,
    UNIQUE(event_id),
    UNIQUE(signal_id),
    UNIQUE(symbol, direction, ts_ms, kind, family),
    UNIQUE(symbol, breakout_ms, ts_ms, kind, version, family),
    CHECK (family != 'minute' OR
           (direction IS NOT NULL AND kind IS NOT NULL AND episode_ms IS NOT NULL AND evaluated_ms IS NOT NULL)),
    CHECK (family != 'breakout' OR
           (breakout_ms IS NOT NULL AND kind IS NOT NULL AND version IS NOT NULL AND detected_ms IS NOT NULL)),
    CHECK (family != 'anomaly' OR (event_id IS NOT NULL AND kind IS NOT NULL)),
    CHECK (family != 'phase' OR (signal_id IS NOT NULL AND phase IS NOT NULL AND signal_type IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS idx_microstructure_time ON microstructure_events(family, ts_ms);
CREATE INDEX IF NOT EXISTS idx_microstructure_symbol ON microstructure_events(family, symbol, ts_ms);
CREATE INDEX IF NOT EXISTS idx_microstructure_symbol_time ON microstructure_events(symbol, ts_ms);
CREATE INDEX IF NOT EXISTS idx_microstructure_breakout ON microstructure_events(family, symbol, breakout_ms, version, ts_ms);
"""

RECENT = """
WITH bounds(symbol, since_ms, until_ms, as_of_ms) AS (VALUES (?, ?, ?, ?)),
observations AS (
    SELECT family, COALESCE(kind, signal_type) AS kind, ts_ms,
           COALESCE(direction, json_extract(evidence_json, '$.direction')) AS direction,
           CAST(rowid AS TEXT) AS identity, NULL AS zone_id
    FROM microstructure_events m, bounds b
    WHERE m.symbol=b.symbol AND ts_ms BETWEEN b.since_ms AND b.until_ms
      AND COALESCE(evaluated_ms, detected_ms, json_extract(context_json, '$.evaluated_ms'), ts_ms)<=b.as_of_ms
      AND family<>'breakout'
    UNION ALL
    SELECT 'breakout', json_extract(event_json, '$.kind'), event_ms,
           json_extract(event_json, '$.direction'), z.zone_id, z.zone_id
    FROM breakout_zone_watch z, bounds b
    WHERE z.symbol=b.symbol AND event_ms BETWEEN b.since_ms AND b.until_ms AND observed_ms<=b.as_of_ms
),
candidates AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY family, kind ORDER BY ts_ms DESC, identity DESC) AS ordinal
    FROM observations
    WHERE kind <> 'WATCH'
)
SELECT family,kind,ts_ms,direction,zone_id FROM candidates WHERE ordinal=1 ORDER BY ts_ms DESC
"""

LEGACY = {
    "minute_impulses": ("minute", (
        "symbol direction ts_ms kind episode_ms price turnover rvol imbalance oi15 received_ms "
        "evaluated_ms delivered_ms "
    ).split()),
    "breakout_updates": ("breakout", (
        "symbol breakout_ms ts_ms kind version detected_ms evidence_json outcomes_json "
        "delivered_ms "
    ).split()),
    "anomalies": ("anomaly", (
        "event_id symbol ts_ms kind z_score value_usd near_zone_id near_zone_label in_zone "
        "zone_distance_atr context_json "
    ).split()),
    "pump_dump_signals": ("phase", (
        "signal_id ts_ms symbol signal_type direction prev_state phase config_hash soft_score "
        "price_last bid1 ask1 is_perp_only pump_pct_from_base vwap_dist_pct poc_dist_pct "
        "mss_level rvol_15m vol_z_15m eff_ratio upper_wick oi_coin oi_usd oi_chg_15m oi_chg_1h "
        "oi_chg_4h funding_8h_norm funding_interval_h funding_window_tag perp_norm_delta_15m "
        "spot_norm_delta_15m liq_short_5m_usd liq_long_5m_usd top_pos_ls_ratio "
        "global_acc_ls_ratio spread_bps obi_20 lvi_bid rules_json invalidated_by_signal_id "
        "entry_price sl_price tp1_price tp2_price rr_net "
    ).split()),
}


def quote_sql_identifier(name: str) -> str:
    """Quote an identifier read from the existing SQLite schema, not a SQL value."""
    if not name or "\x00" in name:
        raise ValueError("Invalid SQLite identifier")
    return '"' + name.replace('"', '""') + '"'


def migrate(connection: sqlite3.Connection) -> None:
    for table, (family, columns) in LEGACY.items():
        existing = connection.execute("SELECT type FROM sqlite_master WHERE name=?", (table,)).fetchone()
        if existing is not None and existing[0] == "table":
            available = {row[1] for row in connection.execute(f"PRAGMA table_info({table})")}
            fields = ", ".join(name for name in columns if name in available)
            predicate = ""
            if family == "anomaly":
                # Historic alerts copied into the anomaly journal by the minute producer.
                predicate = f"""WHERE NOT EXISTS (
                    SELECT 1 FROM microstructure_events m
                    WHERE m.family='minute' AND m.symbol={table}.symbol AND m.ts_ms={table}.ts_ms
                    AND {table}.kind=('impulse_' || lower(m.kind) || '_' || lower(m.direction))
                )"""  # nosec B608 # Static legacy schema map or quoted SQLite metadata identifiers.
            expected = connection.execute(f"SELECT COUNT(*) FROM {table} {predicate}").fetchone()[0]  # nosec B608 # Static legacy schema map or quoted SQLite metadata identifiers.
            copied = connection.execute(
                f"INSERT INTO microstructure_events(family,{fields}) SELECT ?,{fields} FROM {table} {predicate}",  # nosec B608 # Static legacy schema map or quoted SQLite metadata identifiers.
                (family,),
            ).rowcount
            if copied != expected:
                raise RuntimeError(f"Migration count mismatch for {table}: {copied}/{expected}")
            connection.execute(f"DROP TABLE {table}")
        if existing is None or existing[0] == "table":
            connection.execute(f"""CREATE VIEW {table} AS
                SELECT {", ".join(columns)} FROM microstructure_events WHERE family='{family}'""")  # nosec B608 # Static legacy schema map or quoted SQLite metadata identifiers.


def extend_phase_schema(connection: sqlite3.Connection, definitions: tuple[tuple[str, str], ...]) -> None:
    existing = {row[1] for row in connection.execute("PRAGMA table_info(microstructure_events)")}
    for name, dtype in definitions:
        if name not in existing:
            connection.execute(f"ALTER TABLE microstructure_events ADD COLUMN {name} {dtype}")
    columns = [row[1] for row in connection.execute("PRAGMA table_info(pump_dump_signals)")]
    extra = [name for name, _ in definitions if name not in columns]
    if extra:
        connection.execute("DROP VIEW pump_dump_signals")
        connection.execute(f"""
            CREATE VIEW pump_dump_signals AS
            SELECT {', '.join(map(quote_sql_identifier, columns + extra))} FROM microstructure_events WHERE family='phase'
        """)  # nosec B608 # Static legacy schema map or quoted SQLite metadata identifiers.
