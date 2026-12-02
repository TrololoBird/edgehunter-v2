import asyncio
import json
import time

import httpx

from core.types import MarketSnapshot
from data.market_feed import MarketFeed
from delivery.web_api import create_app
from engine.analyzer import analyze_market
from storage.parquet_recorder import ParquetRecorder


def test_delivery_serves_engine_data_without_a_market_feed(tmp_path, repo, candle):
    archive = tmp_path / "archive"
    now_ms = time.time_ns() // 1_000_000
    async def seed():
        recorder = ParquetRecorder(archive)
        try:
            await recorder.record_candles("BTCUSDT", "1m", [candle])
        finally:
            await recorder.close()
        async def publish(snapshot):
            await repo.publish_runtime_snapshot("coin", snapshot.symbol, snapshot.as_of_ms, snapshot.payload_json)

        feed = MarketFeed()
        feed.store.merge_candles("BTCUSDT", "1m", [candle])
        snapshot = MarketSnapshot("BTCUSDT", 120_000, price=candle.close, candles_1m=(candle,))
        analysis = await analyze_market(snapshot, feed, None, repo, publish_snapshot=publish)
        assert analysis["strategy_results"]["DATA_DEGRADED"] >= 1
        for key, payload in (
            ("scalp", {"items": [{"symbol": "BTCUSDT"}]}),
            ("macro", {"as_of_ms": now_ms, "metrics": {"US10Y": 4.1}, "freshness": {}}),
            ("health", {"ok": True, "as_of_ms": now_ms, "queue_drops_total": 0}),
        ):
            await repo.publish_runtime_snapshot("system", key, now_ms, json.dumps(payload))

    async def exercise():
        await seed()
        app = create_app(db_path=repo.db_path, parquet_dir=archive, initialize_db=False, projections_only=True)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                payloads = {}
                for path in ("coin?tf=1m", "scalp-map", "liquidations", "macro", "stats", "health"):
                    response = await client.get("/api/" + path)
                    assert response.status_code == 200, (path, response.text)
                    payloads[path] = response.json()
                assert payloads["coin?tf=1m"]["candles"][0]["close"] == candle.close
                assert payloads["liquidations"]["bins"] == []
                assert payloads["scalp-map"]["items"] == [{"symbol": "BTCUSDT"}]
                assert payloads["macro"]["metrics"]["US10Y"] == 4.1
                assert payloads["health"]["ok"] is True

    asyncio.run(exercise())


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
