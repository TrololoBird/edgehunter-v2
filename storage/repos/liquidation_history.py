"""BTC/ETH liquidation snapshots and observed exchange executions."""

import math
import sqlite3
from collections import Counter

import meteorjson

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
    price_kind TEXT,
    qty_source TEXT,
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
         events: tuple[LiquidationPoint, ...], *, last_saved_ms: int = 0,
         last_cleanup_ms: int = 0) -> tuple[int, int]:
    if symbol not in SYMBOLS:
        return last_saved_ms, last_cleanup_ms
    bucket = stamp // FRAME_MS * FRAME_MS
    if db.execute("SELECT 1 FROM liquidation_frames WHERE symbol=? AND bucket_ms=?", (symbol, bucket)).fetchone() is None:
        liquidation = meteorjson.loads(payload_json).get("liquidation") or {}
        observed = liquidation.get("as_of_ms")
        if isinstance(observed, int) and bucket <= observed <= stamp:
            bins = [
                (b["price"], b["side"], b["hyperliquid_usd"], b["cex_est_usd"])
                for b in liquidation.get("bins", ())
            ]
            db.execute(
                "INSERT INTO liquidation_frames VALUES(?,?,?,?)",
                (symbol, bucket, observed, meteorjson.dumps(bins).decode()),
            )
    if stamp - last_cleanup_ms >= FRAME_MS:
        cutoff_ms = stamp - RETENTION_MS
        db.execute("DELETE FROM liquidation_frames WHERE symbol=? AND bucket_ms<?", (symbol, cutoff_ms))
        db.execute("DELETE FROM liquidation_executions WHERE symbol=? AND ts_ms<?", (symbol, cutoff_ms))
        last_cleanup_ms = stamp

    cutoff = max(stamp - WINDOW_MS, last_saved_ms - 2_000)
    # The overlap permits late arrivals while an identical replay keeps its original multiplicity.
    rows: Counter = Counter()
    provenance = {}
    for row in events:
        if (row.venue and cutoff <= row.ts_ms <= stamp
                and math.isfinite(row.price) and row.price > 0
                and math.isfinite(row.notional_usd) and row.notional_usd > 0):
            key = row.ts_ms, row.venue, row.side, round(row.price, 8), round(row.notional_usd, 2)
            rows[key] += 1
            provenance[key] = (row.price_kind, row.qty_source)
    if not rows:
        return last_saved_ms, last_cleanup_ms

    # Existing unrounded keys still contribute to chart totals after a restart.
    legacy: Counter = Counter()
    for ts, venue, side, price, usd, count in db.execute(
        """SELECT ts_ms, venue, side, price, notional_usd, occurrences
           FROM liquidation_executions WHERE symbol=? AND ts_ms BETWEEN ? AND ?""",
        (symbol, cutoff, stamp),
    ):
        rounded = round(price, 8), round(usd, 2)
        if rounded != (price, usd):
            legacy[ts, venue, side, *rounded] += count
    db.executemany("""
        INSERT INTO liquidation_executions
          (symbol,ts_ms,venue,side,price,notional_usd,occurrences,price_kind,qty_source)
        VALUES(?,?,?,?,?,?,?,?,?)
        ON CONFLICT DO UPDATE SET occurrences=excluded.occurrences
        WHERE excluded.occurrences > liquidation_executions.occurrences
    """, [(symbol, *key, count - legacy[key], *provenance[key])
          for key, count in rows.items() if count > legacy[key]])
    return max(last_saved_ms, max(key[0] for key in rows)), last_cleanup_ms
