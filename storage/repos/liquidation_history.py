"""BTC/ETH liquidation snapshots and observed exchange executions."""

import sqlite3
from collections import Counter

import orjson

from snapshot.store import LiquidationPoint

SYMBOLS = frozenset({"BTCUSDT", "ETHUSDT"})
WINDOW_MS = 24 * 60 * 60_000
FRAME_MS = 5 * 60_000
RETENTION_MS = 2 * WINDOW_MS

SCHEMA = """
CREATE TABLE IF NOT EXISTS liquidation_frames (
    symbol TEXT NOT NULL,
    bucket_ms INTEGER NOT NULL,
    as_of_ms INTEGER NOT NULL,
    bins_json TEXT NOT NULL,
    PRIMARY KEY(symbol, bucket_ms)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS liquidation_executions (
    symbol TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    venue TEXT NOT NULL,
    side TEXT NOT NULL,
    price REAL NOT NULL,
    notional_usd REAL NOT NULL,
    occurrences INTEGER NOT NULL,
    PRIMARY KEY(symbol, ts_ms, venue, side, price, notional_usd)
) WITHOUT ROWID;
"""

# Positive amounts by side. Conversion to signed chart values belongs to Delivery.
EXECUTIONS_QUERY = """
    SELECT ts_ms / 60000 * 60000 AS ts_ms, venue, side,
           SUM(notional_usd * occurrences) AS notional_usd
    FROM liquidation_executions
    WHERE symbol=? AND ts_ms>=? AND ts_ms<=?
    GROUP BY 1, venue, side ORDER BY 1, venue, side
"""


def save(db: sqlite3.Connection, symbol: str, stamp: int, payload_json: str,
         events: tuple[LiquidationPoint, ...]) -> None:
    if symbol not in SYMBOLS:
        return
    bucket = stamp // FRAME_MS * FRAME_MS
    if db.execute("SELECT 1 FROM liquidation_frames WHERE symbol=? AND bucket_ms=?", (symbol, bucket)).fetchone() is None:
        liquidation = orjson.loads(payload_json).get("liquidation") or {}
        observed = liquidation.get("as_of_ms")
        if isinstance(observed, int) and bucket <= observed <= stamp:
            bins = [
                (b["price"], b["side"], b["hyperliquid_usd"], b["cex_est_usd"])
                for b in liquidation.get("bins", ())
            ]
            db.execute(
                "INSERT INTO liquidation_frames VALUES(?,?,?,?)",
                (symbol, bucket, observed, orjson.dumps(bins).decode()),
            )
            for table, column in (("liquidation_frames", "bucket_ms"), ("liquidation_executions", "ts_ms")):
                db.execute(f"DELETE FROM {table} WHERE symbol=? AND {column}<?", (symbol, stamp - RETENTION_MS))
    # A replay of the in-memory ring must not increase totals. Keep multiplicity
    # when the feed accepted more than one identical execution in the same ms.
    rows = Counter(
        (row.ts_ms, row.venue, row.side, row.price, row.notional_usd)
        for row in events
        if row.venue and stamp - WINDOW_MS <= row.ts_ms <= stamp
    )
    db.executemany("""
        INSERT INTO liquidation_executions VALUES(?,?,?,?,?,?,?)
        ON CONFLICT DO UPDATE SET occurrences=excluded.occurrences
        WHERE excluded.occurrences > liquidation_executions.occurrences
    """, [(symbol, *key, count) for key, count in rows.items()])
