"""Persist immutable latest-value engine snapshots."""

from dataclasses import dataclass, fields, is_dataclass

import orjson


def _candle_dict(c) -> dict:
    return {
        "ts_ms": c.ts_ms, "open": c.open, "high": c.high, "low": c.low,
        "close": c.close, "volume": c.volume,
        "quote_volume": c.quote_volume, "taker_buy_quote": c.taker_buy_quote,
    }


def _flow_dict(p) -> dict:
    return {
        "ts_ms": p.ts_ms, "spot_cvd": p.spot_cvd,
        "futures_cvd": p.futures_cvd, "oi_usd": p.oi_usd,
    }


def _flat_dict(obj):
    if obj is None:
        return None
    if is_dataclass(obj):
        return {f.name: _flat_dict(getattr(obj, f.name)) for f in fields(obj)}
    if isinstance(obj, tuple):
        return [_flat_dict(x) for x in obj]
    if isinstance(obj, list):
        return [_flat_dict(x) for x in obj]
    return obj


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
            "spot_cvd_15m": snapshot.spot_cvd_15m,
            "futures_cvd_15m": snapshot.futures_cvd_15m,
            "live_candle_1d": _candle_dict(snapshot.live_candle_1d) if snapshot.live_candle_1d else None,
            "flows": [_flow_dict(point) for point in flows[-500:]], "rvol": rvol,
            "post_impulse": _flat_dict(post_impulse) if post_impulse is not None else None,
            "source_venue": snapshot.source_venue,
            "coin_state": state.market_context(),
            "structure_trends": selection.structure_trends,
            "zones": [_flat_dict(zone) for zone in selection.structure_levels],
            "liquidation": _flat_dict(state.liquidation),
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


OUTBOX_SCHEMA = """
CREATE TABLE IF NOT EXISTS delivery_outbox (
    id INTEGER PRIMARY KEY,
    created_at_ms INTEGER NOT NULL,
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
    state TEXT NOT NULL DEFAULT 'PENDING'
);
CREATE INDEX IF NOT EXISTS idx_delivery_outbox_pending ON delivery_outbox(state,id);
"""
