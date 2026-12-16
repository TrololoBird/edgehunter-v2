"""SQLite schema and transactional projections for the trade lifecycle."""

import json

MODEL = "candle_simulation"
VST = "bingx_vst"
TELEGRAM_EVENT_KINDS = frozenset({
    "ENTRY_FILLED", "TP1_PARTIAL", "TP_FILLED", "TRACK_CLOSED", "PAIR_CLOSED", "POSITION_CLOSED",
    "NO_FILL_CLOSED", "ORDER_CANCELLED",
})

SCHEMA = """
CREATE TABLE IF NOT EXISTS service_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS working_trades (
    signal_id TEXT NOT NULL REFERENCES signals(signal_id),
    source TEXT NOT NULL CHECK(source IN ('candle_simulation','bingx_vst')),
    state TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    entered_at_ms INTEGER,
    closed_at_ms INTEGER,
    reason TEXT,
    binance_ref_px REAL,
    entry_fill_px REAL,
    vst_fill_px REAL,
    exchange_symbol TEXT,
    client_order_id TEXT,
    entry_order_id TEXT,
    entry_order_status TEXT,
    position_status TEXT,
    filled_qty REAL,
    realized_pnl_usdt REAL,
    execution_json TEXT,
    PRIMARY KEY(signal_id, source)
);
CREATE TABLE IF NOT EXISTS trade_events (
    id INTEGER PRIMARY KEY,
    signal_id TEXT NOT NULL,
    source TEXT NOT NULL,
    kind TEXT NOT NULL,
    track TEXT NOT NULL DEFAULT '',
    event_ts_ms INTEGER NOT NULL,
    price REAL,
    qty REAL,
    reason TEXT,
    details_json TEXT,
    payload_json TEXT GENERATED ALWAYS AS (details_json) VIRTUAL,
    tg_state TEXT NOT NULL DEFAULT 'PENDING',
    tg_message_id INTEGER,
    tg_retry_at_ms INTEGER,
    UNIQUE(signal_id, source, kind, track),
    FOREIGN KEY(signal_id, source) REFERENCES working_trades(signal_id, source)
);
CREATE INDEX IF NOT EXISTS idx_trade_events_time ON trade_events(event_ts_ms, id);
CREATE INDEX IF NOT EXISTS idx_trade_events_telegram ON trade_events(tg_state, event_ts_ms, id);
CREATE TABLE IF NOT EXISTS vst_fills (
    fill_id TEXT PRIMARY KEY,
    signal_id TEXT REFERENCES signals(signal_id),
    exchange_symbol TEXT NOT NULL,
    order_id TEXT NOT NULL,
    side TEXT,
    fill_ts_ms INTEGER NOT NULL,
    price REAL NOT NULL,
    quantity REAL NOT NULL,
    realized_pnl_usdt REAL,
    fee_usdt REAL,
    raw_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_vst_fills_order ON vst_fills(order_id,fill_ts_ms);
CREATE TABLE IF NOT EXISTS vst_reconcile_snapshots (
    id INTEGER PRIMARY KEY,
    observed_at_ms INTEGER NOT NULL,
    positions_json TEXT NOT NULL,
    open_orders_json TEXT NOT NULL,
    orders_count INTEGER NOT NULL,
    fills_count INTEGER NOT NULL
);
"""

MODEL_ROW = """
    SELECT signal_id, 'candle_simulation',
           CASE WHEN state='INVALIDATED' AND reject_reason='DATA_DEGRADED' AND entered_at_ms IS NULL
                THEN 'NO_FILL_CLOSED' ELSE state END,
           COALESCE(closed_at_ms,entered_at_ms,
                    CASE WHEN snapshot_ref LIKE 'as_of_ms:%' THEN CAST(SUBSTR(snapshot_ref,10) AS INTEGER) END,
                    triggered_at_ms, formed_at_ms),
           entered_at_ms,closed_at_ms,reject_reason,entry_price,COALESCE(entry_fill_px,
                       CASE WHEN entered_at_ms IS NOT NULL THEN entry_price END)
    FROM signals
"""

MODEL_INSERT = """
    INSERT INTO working_trades (
        signal_id,source,state,updated_at_ms,entered_at_ms,closed_at_ms,reason,binance_ref_px,entry_fill_px
    )
"""


def normalize_followup_ids(value) -> list[int]:
    if type(value) is int:
        value = [value]
    if not isinstance(value, (list, tuple)):
        return []
    return list(dict.fromkeys(item for item in value if type(item) is int and item > 0))


def write_events(db, signal_id, source, events, *, correct_track_close=False):
    db.executemany("""
        INSERT OR IGNORE INTO trade_events
            (signal_id,source,kind,track,event_ts_ms,price,qty,reason,details_json,tg_state)
        SELECT :signal_id,:source,:kind,:track,:stamp,:price,:qty,:reason,:details,:tg_state
        WHERE :source<>'candle_simulation' OR :kind NOT IN ('TP_TOUCHED','TP1_PARTIAL') OR NOT EXISTS (
            SELECT 1 FROM trade_events
            WHERE signal_id=:signal_id AND source=:source AND kind=:kind AND track=:track
        )
        ON CONFLICT(signal_id,source,kind,track) DO UPDATE SET
            event_ts_ms=excluded.event_ts_ms, price=excluded.price, qty=excluded.qty,
            reason=excluded.reason, details_json=excluded.details_json
        WHERE :correct_track_close AND excluded.kind='TRACK_CLOSED'
          AND trade_events.tg_message_id IS NULL
          AND trade_events.tg_state NOT IN ('SENDING','AMBIGUOUS_VERIFY','SENT')
    """, [{"signal_id": signal_id, "source": source, "kind": item["kind"],
           "correct_track_close": correct_track_close,
           "track": item.get("track", ""), "stamp": item["event_ts_ms"],
           "price": item.get("price"), "qty": item.get("qty"), "reason": item.get("reason"),
           "details": json.dumps(item["details"], allow_nan=False) if item.get("details") is not None else None,
           "tg_state": "PENDING" if item["kind"] in TELEGRAM_EVENT_KINDS else "SKIPPED_INFO"}
          for item in events])


def sync_model(db, signal_id, *, state_event=True, details=None):
    db.execute(MODEL_INSERT + MODEL_ROW + """
        WHERE signal_id=?
        ON CONFLICT(signal_id,source) DO UPDATE SET
            state=excluded.state,updated_at_ms=excluded.updated_at_ms,
            entered_at_ms=excluded.entered_at_ms,closed_at_ms=excluded.closed_at_ms,
            reason=excluded.reason,entry_fill_px=excluded.entry_fill_px
    """, (signal_id,))  # nosec B608 # Module SQL constants; signal_id is bound.
    if not state_event:
        return
    row = db.execute("SELECT * FROM working_trades WHERE signal_id=? AND source=?", (signal_id, MODEL)).fetchone()
    kind = {"PENDING": "PLAN_ADMITTED", "IN_TRADE": "ENTRY_FILLED", "MISSED": "MISSED",
            "EXPIRED": "EXPIRED", "INVALIDATED": "INVALIDATED", "OUTCOME": "POSITION_CLOSED",
            "NO_FILL_CLOSED": "NO_FILL_CLOSED"}.get(row["state"])
    if kind:
        price_column = {"ENTRY_FILLED": "entry_fill_px", "PLAN_ADMITTED": "binance_ref_px"}.get(kind)
        price = row[price_column] if price_column else None
        write_events(db, signal_id, MODEL, ({"kind": kind, "event_ts_ms": row["updated_at_ms"],
                                             "price": price, "reason": row["reason"], "details": details},))


def backfill_model(db):
    db.execute(MODEL_INSERT.replace("INSERT INTO", "INSERT OR IGNORE INTO") + MODEL_ROW)
    db.execute("""
        INSERT OR IGNORE INTO trade_events (signal_id,source,kind,event_ts_ms,price,tg_state)
        SELECT signal_id,'candle_simulation','PLAN_ADMITTED',
               MAX(formed_at_ms,COALESCE(triggered_at_ms,0),
                   COALESCE(CAST(SUBSTR(snapshot_ref,10) AS INTEGER),0)),entry_price,'HISTORICAL'
        FROM signals
    """)
    db.execute("""
        INSERT OR IGNORE INTO trade_events (signal_id,source,kind,event_ts_ms,price,tg_state)
        SELECT signal_id,source,'ENTRY_FILLED',entered_at_ms,entry_fill_px,'HISTORICAL'
        FROM working_trades WHERE source='candle_simulation' AND entered_at_ms IS NOT NULL
    """)
    db.execute("""
        INSERT OR IGNORE INTO trade_events (signal_id,source,kind,event_ts_ms,reason,tg_state)
        SELECT signal_id,source,CASE state WHEN 'OUTCOME' THEN 'POSITION_CLOSED' ELSE state END,
               closed_at_ms,reason,'HISTORICAL'
        FROM working_trades WHERE source='candle_simulation' AND closed_at_ms IS NOT NULL
    """)
    db.execute("""
        INSERT OR IGNORE INTO trade_events
            (signal_id,source,kind,track,event_ts_ms,price,reason,details_json,tg_state)
        SELECT signal_id,'candle_simulation','TRACK_CLOSED',track_type,exit_ts_ms,exit_price,exit_reason,
               json_object('pnl_r',pnl_r_net,'mfe_r',mfe_r,'mae_r',mae_r),'HISTORICAL'
        FROM trades_outcomes WHERE track_type IN ('TRACK_A_BE','TRACK_B_HOLD')
    """)



def backfill_vst(db):
    db.execute("""
        INSERT OR IGNORE INTO working_trades (
            signal_id,source,state,updated_at_ms,binance_ref_px,vst_fill_px,exchange_symbol,
            client_order_id,entry_order_id,entry_order_status,position_status,filled_qty,realized_pnl_usdt
        )
        SELECT s.signal_id,'bingx_vst','LEGACY_' || v.state,
               COALESCE(s.closed_at_ms,s.entered_at_ms,s.triggered_at_ms,s.formed_at_ms),
               s.entry_price,COALESCE(v.fill_price,o.vst_fill_px),v.exchange_symbol,v.client_order_id,
               v.order_id,v.state,'UNKNOWN',v.filled_qty,o.vst_pnl_usdt
        FROM vst_demo_orders v JOIN signals s USING(signal_id)
        LEFT JOIN trades_outcomes o ON o.signal_id=s.signal_id AND o.track_type='TRACK_B_HOLD'
    """)
