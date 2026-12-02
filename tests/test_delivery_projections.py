import asyncio
import json
import time

from fastapi.testclient import TestClient

from delivery.web_api import create_app
from storage.parquet_recorder import ParquetRecorder


def test_delivery_serves_engine_data_without_a_market_feed(tmp_path, repo, candle):
    archive = tmp_path / "archive"
    now_ms = time.time_ns() // 1_000_000
    market = {
        "symbol": "BTCUSDT", "as_of_ms": 120_000, "price": 103.0, "zones": [],
        "structure_decisions": [], "liquidation": {"bins": []},
    }

    async def seed():
        recorder = ParquetRecorder(archive)
        try:
            await recorder.record_candles("BTCUSDT", "1m", [candle])
        finally:
            await recorder.close()
        await repo.publish_runtime_snapshot("coin", "BTCUSDT", 120_000, json.dumps(market))
        for key, payload in (
            ("scalp", {"items": [{"symbol": "BTCUSDT"}]}),
            ("macro", {"as_of_ms": now_ms, "metrics": {"US10Y": 4.1}, "freshness": {}}),
            ("health", {"ok": True, "as_of_ms": now_ms, "queue_drops_total": 0}),
        ):
            await repo.publish_runtime_snapshot("system", key, now_ms, json.dumps(payload))

    asyncio.run(seed())
    app = create_app(db_path=repo.db_path, parquet_dir=archive, initialize_db=False, projections_only=True)
    with TestClient(app) as client:
        for path in ("coin?tf=1m", "scalp-map", "liquidations", "macro", "stats", "health"):
            response = client.get("/api/" + path)
            assert response.status_code == 200, (path, response.text)
        assert client.get("/api/coin?tf=1m").json()["candles"][0]["close"] == candle.close
        assert client.get("/api/liquidations").json()["bins"] == []
        assert client.get("/api/scalp-map").json()["items"] == [{"symbol": "BTCUSDT"}]
        assert client.get("/api/macro").json()["metrics"]["US10Y"] == 4.1
        assert client.get("/api/health").json()["ok"] is True


def test_outbox_claims_each_intent_once(repo):
    async def exercise():
        await repo.enqueue_delivery({"text": "example", "topic": None})
        first, second = await asyncio.gather(repo.claim_delivery(), repo.claim_delivery())
        deliveries = [row for row in (first, second) if row is not None]
        delivery, = deliveries
        assert json.loads(delivery["payload_json"])["text"] == "example"
        await repo.finish_delivery(delivery["id"], "AMBIGUOUS")
        assert await repo.claim_delivery() is None

    asyncio.run(exercise())
