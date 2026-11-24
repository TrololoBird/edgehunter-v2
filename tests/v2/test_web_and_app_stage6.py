"""Stage 6 FastAPI integration with isolated SQLite and deterministic RAM data."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

from fastapi.testclient import TestClient

from v2.core.types import AnomalyEvent, Candle, MarketSnapshot, SignalPlan, Zone
from v2.data.binance_feed import FeedStats
from v2.data.external_feeds import ExternalSnapshot
from v2.delivery.web_api import create_app
from v2.snapshot.store import AssetMetadata, SnapshotStore
from v2.storage.sqlite_repo import SQLiteRepo
from v2.strategies.diagnostics import StrategyRejectDiagnostics


@dataclass
class FeedFixture:
    store: SnapshotStore
    symbols: tuple[str, ...]
    stats: FeedStats


def _snapshot(symbol: str) -> MarketSnapshot:
    as_of = int(time.time() * 1000)
    zones = tuple(Zone(f"{symbol}-zone-{i}", symbol, low, high,
                       "support" if high < 100 else "resistance", 8.0 - i / 10,
                       ("swing_4h",), (), 0, as_of - 100_000, as_of - 50_000, True)
                  for i, (low, high) in enumerate(((92, 93), (96, 97), (103, 104), (108, 109))))
    candles_1m = tuple(Candle(as_of - (40 - i) * 60_000, 99 + i * .01, 100 + i * .01,
                              98 + i * .01, 99.5 + i * .01, 10, 1000, 500) for i in range(40))
    candles_15m = tuple(Candle(as_of - (20 - i) * 900_000, 99, 101, 98, 100, 10, 1000, 500)
                        for i in range(20))
    return MarketSnapshot(symbol, as_of, price=100.0, tick_size=0.01, adv_24h=10_000_000,
                          atr_15m=1.0, atr_1h=2.0, candles_1m=candles_1m,
                          candles_5m=candles_1m, candles_15m=candles_15m,
                          candles_1h=candles_15m, candles_4h=candles_15m,
                          zones=zones, bids=((99.99, 100),), asks=((100.01, 100),), orderbook_ts_ms=as_of)


def test_web_api_all_routes_websocket_and_on_demand_symbol(tmp_path) -> None:
    db = tmp_path / "edgehunter_api.db"
    repo = SQLiteRepo(db)
    symbol = "BTCUSDT"
    snapshot = _snapshot(symbol)
    store = SnapshotStore((symbol,))
    store.set_metadata(AssetMetadata(symbol, 0.01, 0.001, 5.0, 10_000_000, snapshot.as_of_ms))
    store.set_market_values(symbol, ts_ms=snapshot.as_of_ms, price=100.0,
                            funding_rate=None, ls_global=None, top_ratio=None)
    feed = FeedFixture(store, (symbol,), FeedStats(1, 1, 2, 0, 0, 0, 25, 2.0))

    async def setup() -> None:
        await repo.initialize()
        await repo.upsert_zone(snapshot.zones[0])
        plan = SignalPlan("seed-signal", symbol, "SFP_REVERSAL", "LONG", "PENDING",
                          snapshot.as_of_ms - 1000, snapshot.as_of_ms - 500,
                          100.0, 98.0, 103.0, 106.0, 0.001, 1.5,
                          snapshot.zones[0].zone_id, None)
        await repo.create_signal(plan, snapshot_ref="test")
        now = int(time.time() * 1000)
        await repo.write_anomaly(AnomalyEvent("seed-anomaly", symbol, now, "price_z",
                                                4.0, None, snapshot.zones[0].zone_id, "swing_4h",
                                                True, 0.1))
        await repo.write_anomaly(AnomalyEvent("vacuum-anomaly", symbol, now + 1, "oi_z",
                                                3.5, 1000.0, snapshot.zones[0].zone_id, "swing_4h",
                                                False, 2.5))

    # Seed real SQLite rows; the snapshot provider returns closed deterministic domain values.
    asyncio.run(setup())

    diagnostics = StrategyRejectDiagnostics()
    diagnostics.record(snapshot.as_of_ms, {
        "SFP_REVERSAL": {"NO_MATCH": 4, "NARROW_CORRIDOR": 2},
        "TREND_BREAKOUT": {"DATA_DEGRADED": 1},
    })
    app = create_app(db_path=db, feed=feed, external_snapshot=ExternalSnapshot(snapshot.as_of_ms, None, None, {}),
                     snapshot_provider=lambda requested: _snapshot(requested),
                     reject_diagnostics=diagnostics)
    with TestClient(app) as client:
        health = client.get("/api/health")
        assert health.status_code == 200 and health.json()["ok"] is True
        assert health.json()["sqlite_wal"]["mode"] == "wal"
        assert health.json()["uptime_sec"] >= 0
        assert health.json()["ws_reconnects"] == 0
        assert health.json()["external_feed_errors"] == 0
        assert "NRestarts" not in health.json()
        assert health.json()["rss_bytes"] is None or health.json()["rss_bytes"] > 0
        assert client.get("/").status_code == 200
        assert "EdgeHunter" in client.get("/").text
        macro = client.get("/api/macro")
        assert macro.status_code == 200 and macro.json()["metrics"]["DXY"] is None

        for requested in ("BTCUSDT", "ELSAUSDT"):
            response = client.get("/api/coin", params={"symbol": requested, "tf": "15m"})
            assert response.status_code == 200
            data = response.json()
            assert 3 <= len(data["zones"]) <= 5
            assert all(zone["symbol"] == requested for zone in data["zones"])
            assert "NaN" not in response.text and all(value is None or value != 0.0
                                                       for value in (data["price"], data["tick_size"]))
            assert data["friction"] is not None
        assert client.get("/api/coin", params={"symbol": "BAD"}).status_code == 422
        assert client.get("/api/funnel").json()["stages"]["PENDING"][0]["reject_reason_ru"] is None
        at_zone = client.get("/api/anomalies", params={"filter": "AT_ZONE"}).json()["items"]
        vacuum = client.get("/api/anomalies", params={"filter": "VACUUM"}).json()["items"]
        assert [row["event_id"] for row in at_zone] == ["seed-anomaly"]
        assert [row["event_id"] for row in vacuum] == ["vacuum-anomaly"]
        assert vacuum[0]["near_zone_id"] == at_zone[0]["near_zone_id"]
        assert client.get("/api/anomalies", params={"filter": "ALL"}).json()["items"]
        funnel = client.get("/api/funnel").json()
        assert funnel["reject_summary"]["by_strategy"]["SFP_REVERSAL"]["rejects"]["NO_MATCH"]["count"] == 4
        assert funnel["reject_summary"]["top_rejections"][0]["reason_ru"]
        assert client.get("/api/stats").json()["reject_summary"]["evaluations"] == 7
        assert client.get("/api/scalp-map").status_code == 200
        assert client.get("/api/liquidations", params={"symbol": "BTCUSDT"}).status_code == 200
        stats = client.get("/api/stats")
        assert stats.status_code == 200 and set(stats.json()["strategies"]) >= {"SFP_REVERSAL"}
        with client.websocket_connect("/ws/live") as websocket:
            update = websocket.receive_json()
            assert update["type"] in {"heartbeat", "market_update"}


def test_read_only_pool_does_not_write(tmp_path) -> None:
    db = tmp_path / "edgehunter_readonly.db"
    asyncio.run(SQLiteRepo(db).initialize())
    app = create_app(db_path=db)
    with TestClient(app) as client:
        assert client.get("/api/funnel").status_code == 200
    connection = __import__("sqlite3").connect(db)
    assert connection.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    connection.close()
