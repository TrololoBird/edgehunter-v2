"""Persist immutable latest-value engine snapshots."""

from dataclasses import dataclass

import orjson

SCHEMA = """
CREATE TABLE IF NOT EXISTS runtime_snapshots (
    kind TEXT NOT NULL,
    snapshot_key TEXT NOT NULL,
    as_of_ms INTEGER NOT NULL,
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
    PRIMARY KEY(kind, snapshot_key)
);
"""


@dataclass(frozen=True, slots=True)
class CoinAnalysisSnapshot:
    symbol: str
    as_of_ms: int
    payload_json: str

    @classmethod
    def from_analysis(cls, snapshot, state, selection, decisions, flows=(), *, rvol=None, post_impulse=None, market=None):
        payload = {
            "symbol": snapshot.symbol,
            "as_of_ms": snapshot.as_of_ms,
            "price": snapshot.price,
            "tick_size": snapshot.tick_size,
            "atr_15m": snapshot.atr_15m,
            "has_spot_market": snapshot.has_spot_market,
            "top_ratio": snapshot.top_ratio,
            "spot_cvd_15m": snapshot.spot_cvd_15m,
            "futures_cvd_15m": snapshot.futures_cvd_15m,
            "live_candle_1d": snapshot.live_candle_1d,
            "flows": flows[-500:],
            "rvol": rvol,
            "post_impulse": post_impulse,
            "source_venue": snapshot.source_venue,
            "coin_state": state.market_context(),
            "structure_trends": selection.structure_trends,
            "zones": selection.structure_levels,
            "liquidation": state.liquidation,
            "structure_decisions": decisions,
            **(market or {}),
        }
        return cls(snapshot.symbol, snapshot.as_of_ms, orjson.dumps(payload, option=orjson.OPT_NON_STR_KEYS).decode())


def save(db, kind: str, key: str, as_of_ms: int, payload_json: str) -> None:
    db.execute("""
        INSERT INTO runtime_snapshots(kind,snapshot_key,as_of_ms,payload_json) VALUES(?,?,?,?)
        ON CONFLICT(kind,snapshot_key) DO UPDATE SET
            as_of_ms=excluded.as_of_ms,payload_json=excluded.payload_json
        WHERE excluded.as_of_ms>=runtime_snapshots.as_of_ms
    """, (kind, key, as_of_ms, payload_json))


def save_grid_alert(db, key: str, as_of_ms: int, payload_json: str) -> bool:
    return db.execute("""
        INSERT INTO runtime_snapshots(kind,snapshot_key,as_of_ms,payload_json)
        VALUES('grid_alert',?,?,?)
        ON CONFLICT(kind,snapshot_key) DO UPDATE SET
            as_of_ms=excluded.as_of_ms,payload_json=excluded.payload_json
        WHERE runtime_snapshots.as_of_ms<=?
    """, (key, as_of_ms, payload_json, as_of_ms - 2 * 3_600_000)).rowcount == 1


OUTBOX_SCHEMA = """
CREATE TABLE IF NOT EXISTS delivery_outbox (
    id INTEGER PRIMARY KEY,
    created_at_ms INTEGER NOT NULL,
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
    state TEXT NOT NULL DEFAULT 'PENDING'
);
CREATE INDEX IF NOT EXISTS idx_delivery_outbox_pending ON delivery_outbox(state,id);
"""
