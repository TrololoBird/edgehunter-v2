import asyncio
import json
import time
from dataclasses import asdict

import httpx
import pytest

from core.types import MarketSnapshot
from data.market_feed import MarketFeed
from delivery.web_api import create_app
from engine.analyzer import analyze_market
from engine.detectors.pump_dump import SymbolPumpDumpState
from storage.parquet_recorder import ParquetRecorder


def test_split_pump_phase_projects_legacy_move_percentage(tmp_path, repo):
    async def exercise():
        now_ms = time.time_ns() // 1_000_000
        state = SymbolPumpDumpState("RIVERUSDT", phase="EXPANSION", base_price=2.0,
                                    impulse_high=3.5, last_close=3.0, last_bar_ts_ms=now_ms)
        await repo.save_pump_dump_state(None, asdict(state), "synthetic")
        app = create_app(db_path=repo.db_path, parquet_dir=tmp_path / "archive",
                         initialize_db=False, projections_only=True)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                response = await client.get("/api/pump-dump")
                assert response.status_code == 200
                phase, = response.json()["phases"]
                assert phase["pump_pct"] == pytest.approx(75)

    asyncio.run(exercise())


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
        await repo.publish_runtime_snapshot(
            "coin", "牛来USDT", now_ms,
            json.dumps({"symbol": "牛来USDT", "as_of_ms": now_ms, "price": 1.0,
                        "zones": [], "structure_decisions": []}),
        )
        for key, payload in (
            ("scalp", {"items": [{"symbol": "BTCUSDT"}, {"symbol": "牛来USDT"}]}),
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
                assert payloads["scalp-map"]["items"] == [{"symbol": "BTCUSDT"}, {"symbol": "牛来USDT"}]
                coin = await client.get("/api/coin", params={"symbol": "牛来USDT", "tf": "1m"})
                assert coin.status_code == 200, coin.text
                assert coin.json()["symbol"] == "牛来USDT"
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


def test_delivery_preserves_failure_links_and_legacy_chart_zones(tmp_path, repo, plan):
    import sqlite3
    from dataclasses import replace

    from core.types import StructureLevel, Zone

    plan = replace(plan, setup_kind="POC", structure_tf="15m", entry_mode="limit", zone_id="current")
    structure = StructureLevel("15m", "POC", "LONG", 0, 60_000, 95, 104, 100, 99, 101, 4, .7, "fixture")
    zone = Zone("current", plan.symbol, 99, 101, "support", 1, (), (), 0, 0, 60_000, True, 60_000, structure)

    async def exercise():
        await repo.admit_signal(zone, plan, 60_000, lambda: {"data_complete": True})
        await repo.upsert_zone(replace(zone, zone_id="archived", is_active=False,
                                       structure=replace(structure, kind="TRIANGLE")))
        outcome = {"exit_ts_ms": 120_000, "exit_price": 90, "exit_reason": "AMBIGUOUS_SL", "pnl_r_net": -1}
        await repo.record_ab_outcomes(signal_id=plan.signal_id, track_a=outcome, track_b=outcome)
        with sqlite3.connect(repo.db_path) as db:
            outcome_id, = db.execute(
                "SELECT id FROM trades_outcomes WHERE track_type='TRACK_B_HOLD'",
            ).fetchone()
        await repo.save_outcome_tags(outcome_id, ["SL_BY_BTC_SHOCK"])
        await repo.publish_runtime_snapshot(
            "coin", plan.symbol, 120_000,
            json.dumps({"symbol": plan.symbol, "as_of_ms": 120_000, "price": 103, "zones": [],
                        "structure_decisions": [], "derivatives": {"oi_usd": 10_000}, "liquidation": {"bins": []}}),
        )
        app = create_app(db_path=repo.db_path, parquet_dir=tmp_path / "archive",
                         initialize_db=False, projections_only=True)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                coin = await client.get("/api/coin", params={"symbol": plan.symbol, "signal_id": plan.signal_id})
                assert coin.status_code == 200
                assert coin.json()["zones"][0]["legacy"] is True
                assert coin.json()["zones"][0]["structure"]["kind"] == "TRIANGLE"
                stats = (await client.get("/api/stats")).json()
                assert stats["calendar_cohorts"]["WEEKDAY"]["ambiguous_rate"] == 1
                assert stats["calendar_cohorts"]["WEEKEND"]["n"] == 0
                assert stats["failure_matrix"][0]["trades"] == [
                    {"signal_id": plan.signal_id, "symbol": plan.symbol, "direction": "LONG", "tf": "15m"}
                ]
                derivatives = (await client.get("/api/market-derivatives")).json()
                assert derivatives["aggregate"] == {"oi_usd": 10_000}

    asyncio.run(exercise())


def test_coin_scenarios_are_cached_per_direction_and_prefer_watch(tmp_path, repo):
    decisions = [
        {"zone_id": "disabled", "direction": "SHORT", "reject_reason": "COURSE_PP_EARLY_4H_DISABLED"},
        {"zone_id": "ordinary", "direction": "SHORT", "reject_reason": "COURSE_USED_LEVEL"},
        {"zone_id": "watch", "direction": "SHORT", "reject_reason": "COURSE_ENTRY_TOO_FAR",
         "zone_tier": "WATCH_BY_FACT"},
        {"zone_id": "long", "direction": "LONG", "reject_reason": "COURSE_USED_LEVEL"},
    ]

    async def exercise():
        await repo.publish_runtime_snapshot(
            "coin", "BTCUSDT", 120_000,
            json.dumps({"symbol": "BTCUSDT", "as_of_ms": 120_000, "zones": [],
                        "structure_decisions": decisions}),
        )
        app = create_app(db_path=repo.db_path, parquet_dir=tmp_path / "archive",
                         initialize_db=False, projections_only=True)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                for tf, direction, zone_id in (("15m", "SHORT", "watch"), ("15m", "LONG", "long"),
                                               ("15m", "SHORT", "watch"), ("4h", "LONG", "long"),
                                               ("4h", "SHORT", "watch")):
                    response = await client.get("/api/coin", params={"tf": tf, "direction": direction})
                    assert response.status_code == 200
                    payload = response.json()
                    assert payload["scenario_direction"] == direction
                    assert payload["scenario"]["direction"] == direction
                    assert payload["scenario"]["zone_id"] == zone_id

                for rejected, expected in ((decisions[:2], "ordinary"), (decisions[:1], "disabled")):
                    await repo.publish_runtime_snapshot(
                        "coin", "BTCUSDT", 180_000,
                        json.dumps({"symbol": "BTCUSDT", "as_of_ms": 180_000, "zones": [],
                                    "structure_decisions": rejected}),
                    )
                    tf = "1h" if expected == "ordinary" else "1d"
                    response = await client.get("/api/coin", params={"tf": tf, "direction": "SHORT"})
                    assert response.json()["scenario"]["zone_id"] == expected

    asyncio.run(exercise())


def test_coin_projection_keeps_hours_of_flow_and_indicators_without_plan(tmp_path, repo):
    from core.types import Candle
    from snapshot.store import TIMEFRAME_MS

    width = TIMEFRAME_MS["15m"]
    bucket = TIMEFRAME_MS["5m"]
    as_of_ms = width * 32
    bars = tuple(Candle(i * width, 100 + i, 102 + i, 99 + i, 101 + i, 5)
                 for i in range(32))

    async def exercise():
        async def publish(snapshot):
            await repo.publish_runtime_snapshot("coin", snapshot.symbol, snapshot.as_of_ms, snapshot.payload_json)

        feed = MarketFeed()
        feed.symbols = ("BTCUSDT",)
        for index in range(as_of_ms // bucket):
            stamp = index * bucket
            feed.store.append_flow("BTCUSDT", stamp + 1, spot_cvd=index, futures_cvd=index * -2, oi_usd=None)
            feed.store.append_flow("BTCUSDT", stamp + 2, spot_cvd=None, futures_cvd=None, oi_usd=1000 + index)
        for offset in range(4000):
            feed.store.append_flow("BTCUSDT", as_of_ms - 10_000 + offset,
                                   spot_cvd=100, futures_cvd=-200, oi_usd=None)
        snapshot = MarketSnapshot("BTCUSDT", as_of_ms, price=132, candles_15m=bars)
        await analyze_market(snapshot, feed, None, repo, publish_snapshot=publish)
        app = create_app(db_path=repo.db_path, parquet_dir=tmp_path / "archive",
                         initialize_db=False, projections_only=True)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                data = (await client.get("/api/coin?tf=4h")).json()
                assert data["scenario"] is None
                assert data["indicator_context"]["rsi14"] == 100
                assert data["indicator_context"]["timeframe"] == "15m"
                flows = data["flows"]
                assert len(flows) == 96
                assert flows[0] == {
                    "ts_ms": 2, "spot_cvd": 0, "futures_cvd": 0, "oi_usd": 1000,
                    "oi_agg_usd": None, "oi_venues_mask": 0,
                }
                assert flows[-1]["spot_cvd"] == 100
                assert flows[-1]["futures_cvd"] == -200
                assert flows[-1]["oi_usd"] == 1095
                for field in ("oi_usd", "spot_cvd", "futures_cvd"):
                    assert len({row["ts_ms"] // TIMEFRAME_MS["4h"] for row in flows
                                if row[field] is not None}) == 2

    asyncio.run(exercise())
