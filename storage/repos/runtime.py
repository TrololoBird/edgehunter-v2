"""Persist immutable latest-value engine snapshots."""

from dataclasses import asdict, dataclass
import json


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
    def from_analysis(cls, snapshot, state, selection, decisions):
        payload = {
            "symbol": snapshot.symbol,
            "as_of_ms": snapshot.as_of_ms,
            "price": snapshot.price,
            "tick_size": snapshot.tick_size,
            "source_venue": snapshot.source_venue,
            "coin_state": state.market_context(),
            "structure_trends": selection.structure_trends,
            "zones": [asdict(zone) for zone in selection.structure_levels],
            "liquidation": asdict(state.liquidation),
            "structure_decisions": decisions,
        }
        return cls(snapshot.symbol, snapshot.as_of_ms, json.dumps(payload, allow_nan=False))


def save(db, kind: str, key: str, as_of_ms: int, payload_json: str) -> None:
    db.execute("""
        INSERT INTO runtime_snapshots(kind,snapshot_key,as_of_ms,payload_json) VALUES(?,?,?,?)
        ON CONFLICT(kind,snapshot_key) DO UPDATE SET
            as_of_ms=excluded.as_of_ms,payload_json=excluded.payload_json
        WHERE excluded.as_of_ms>=runtime_snapshots.as_of_ms
    """, (kind, key, as_of_ms, payload_json))
