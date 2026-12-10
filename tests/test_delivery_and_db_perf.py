import asyncio
import sqlite3

from delivery import web_api


def test_sqlite_indexes_and_explain_query_plan_grid_history(repo):
    with sqlite3.connect(repo.db_path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 14
        eqp = db.execute(
            "EXPLAIN QUERY PLAN SELECT symbol,as_of_ms FROM screener_grid_dca_history "
            "WHERE as_of_ms >= 1000 ORDER BY symbol,as_of_ms,id"
        ).fetchall()
        plan_text = " ".join(str(row) for row in eqp)
        assert "idx_grid_history_as_of_ms" in plan_text or "idx_grid_dca_history" in plan_text

        eqp_signals = db.execute(
            "EXPLAIN QUERY PLAN SELECT signal_id FROM signals WHERE logic_version=15 ORDER BY formed_at_ms DESC"
        ).fetchall()
        plan_sig = " ".join(str(row) for row in eqp_signals)
        assert "idx_signals_version_formed" in plan_sig
        assert "TEMP B-TREE" not in plan_sig

        eqp_minute = db.execute(
            "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM minute_alert_candidates WHERE received_ms >= 1000"
        ).fetchall()
        plan_min = " ".join(str(row) for row in eqp_minute)
        assert "idx_minute_alert_received" in plan_min

        indexes = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='index'")}
        for expected in (
            "idx_grid_history_as_of_ms",
            "idx_signals_state_formed",
            "idx_signals_version_formed",
            "idx_working_trades_signal_source",
            "idx_trade_events_signal_ts",
            "idx_minute_alert_ts",
            "idx_minute_alert_received",
        ):
            assert expected in indexes


def test_delivery_non_core_fallback_uses_singleflight(tmp_path, repo, monkeypatch):
    calls = 0

    async def fake_fetch(symbol, timeframe, limit=300, *, session=None, sem=None):
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        return [{"ts_ms": 60_000, "open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0, "volume": 10.0, "quote_volume": 1010.0}]

    monkeypatch.setattr(web_api, "_fetch_binance_klines", fake_fetch)
    app = web_api.create_app(
        db_path=repo.db_path, parquet_dir=tmp_path,
        initialize_db=False, projections_only=True,
    )

    async def exercise():
        async with app.router.lifespan_context(app):
            # Trigger two concurrent /api/coin requests via ASGI handler directly on same event loop
            route = next(r for r in app.routes if getattr(r, "path", None) == "/api/coin")
            res1, res2 = await asyncio.gather(
                route.endpoint(symbol="ELSAUSDT", tf="15m", direction="LONG", signal_id=None),
                route.endpoint(symbol="ELSAUSDT", tf="15m", direction="SHORT", signal_id=None),
            )
            assert res1["symbol"] == "ELSAUSDT"
            assert res2["scenario_direction"] == "SHORT"
            assert calls == 1

    asyncio.run(exercise())


def test_coin_pump_event_selection_does_not_poison_coin_cache(tmp_path, repo):
    import json
    import time

    import httpx

    now_ms = int(time.time() * 1000)

    async def exercise():
        await repo.publish_runtime_snapshot(
            "coin",
            "BTCUSDT",
            now_ms,
            json.dumps({
                "symbol": "BTCUSDT",
                "as_of_ms": now_ms,
                "price": 100_000.0,
                "tick_size": 0.1,
                "zones": [],
                "structure_decisions": [],
            }),
        )
        with repo._connection() as db:
            db.execute(
                """INSERT INTO microstructure_events (
                    family, signal_id, ts_ms, symbol, signal_type, direction, phase,
                    entry_price, sl_price, tp1_price, tp2_price, rr_net, context_json
                ) VALUES ('phase', ?, ?, 'BTCUSDT', 'DUMP_START', 'SHORT', 'DUMP_START',
                          100000.0, 102000.0, 97000.0, 94000.0, 3.0, ?)""",
                ("pd_cache_test", now_ms, json.dumps({"plan": {"status": "WAIT_PULLBACK_OTE"}, "local_hl_5m": 99500.0})),
            )
        app = web_api.create_app(
            db_path=repo.db_path, parquet_dir=tmp_path,
            initialize_db=False, projections_only=True,
        )
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                with_sig = await client.get(
                    "/api/coin",
                    params={"symbol": "BTC-USDT", "tf": "15m", "direction": "SHORT", "signal_id": "pd_cache_test"},
                )
                assert with_sig.status_code == 200, with_sig.text
                selected = with_sig.json().get("selected_pump_event")
                assert selected is not None and selected["signal_id"] == "pd_cache_test"
                assert selected["local_hl_5m"] == 99500.0

                without_sig = await client.get(
                    "/api/coin",
                    params={"symbol": "BTCUSDT", "tf": "15m", "direction": "SHORT"},
                )
                assert without_sig.status_code == 200, without_sig.text
                assert "selected_pump_event" not in without_sig.json()

    asyncio.run(exercise())


def test_health_exposes_engine_metrics_separately_from_delivery(tmp_path, repo):
    import json
    import time

    now_ms = int(time.time() * 1000)

    async def seed_and_query():
        await repo.publish_runtime_snapshot(
            "system",
            "health",
            now_ms,
            json.dumps({
                "ok": True,
                "as_of_ms": now_ms,
                "lifecycle_state": "READY",
                "engine_rss_bytes": 555_000_000,
                "engine_pss_bytes": 510_000_000,
                "engine_threads": 14,
                "engine_cpu_pct": 42.5,
                "engine_main_thread_cpu_pct": 18.2,
            }),
        )
        app = web_api.create_app(
            db_path=repo.db_path, parquet_dir=tmp_path,
            initialize_db=False, projections_only=True,
        )
        async with app.router.lifespan_context(app):
            route = next(r for r in app.routes if getattr(r, "path", None) == "/api/health")
            payload = await route.endpoint()
            assert payload["engine_rss_bytes"] == 555_000_000
            assert payload["rss_bytes"] == 555_000_000
            assert payload["engine_threads"] == 14
            assert payload["engine_cpu_pct"] == 42.5
            assert payload["engine_main_thread_cpu_pct"] == 18.2
            assert payload["delivery_rss_bytes"] > 0

    asyncio.run(seed_and_query())


def test_delivery_app_exposes_only_read_only_http_routes(tmp_path):
    app = web_api.create_app(
        db_path=tmp_path / "ro.db", parquet_dir=tmp_path,
        initialize_db=False, projections_only=True,
    )
    mutating_methods = {"POST", "PUT", "DELETE", "PATCH"}
    for route in app.routes:
        methods = getattr(route, "methods", None) or set()
        assert not (methods & mutating_methods), f"Unexpected mutating route: {getattr(route, 'path', route)} {methods}"


def test_grid_dca_episodes_respects_limit_query_param(tmp_path, repo):
    import json
    import time

    import httpx

    now_ms = int(time.time() * 1000)

    async def exercise():
        with repo._connection() as db:
            for idx, sym in enumerate(("BTCUSDT", "ETHUSDT", "SOLUSDT")):
                ts = now_ms - idx * 60_000
                db.execute(
                    """INSERT INTO screener_grid_dca_history (
                        symbol, as_of_ms, classification, warning_flags_json, reject_reasons_json,
                        metrics_json, grid_preset_json
                    ) VALUES (?, ?, 'SKIP', '[]', '[]', ?, NULL)""",
                    (sym, ts - 300_000, json.dumps({"close": "105"})),
                )
                db.execute(
                    """INSERT INTO screener_grid_dca_history (
                        symbol, as_of_ms, classification, warning_flags_json, reject_reasons_json,
                        metrics_json, grid_preset_json
                    ) VALUES (?, ?, 'GRID_READY', '[]', '[]', ?, ?)""",
                    (
                        sym,
                        ts,
                        json.dumps({"range_low": "100", "range_high": "110"}),
                        json.dumps({"grid_lower": "100", "grid_upper": "110"}),
                    ),
                )
        app = web_api.create_app(
            db_path=repo.db_path, parquet_dir=tmp_path,
            initialize_db=False, projections_only=True,
        )
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                resp = await client.get("/api/screener/grid-dca/episodes", params={"hours": 24, "limit": 2})
                assert resp.status_code == 200, resp.text
                body = resp.json()
                assert body["limit"] == 2
                assert body["count"] == 2
                assert body["total_count"] == 3
                assert len(body["items"]) == 2
                assert [item["symbol"] for item in body["items"]] == ["BTCUSDT", "ETHUSDT"]

                bad = await client.get("/api/screener/grid-dca/episodes", params={"limit": 0})
                assert bad.status_code == 422

    asyncio.run(exercise())


def test_sqlite_wal_noop_and_empty_outbox_skips_writer(repo):
    async def exercise():
        assert await repo.claim_delivery() is None
        busy, log_frames, checkpointed = await repo.wal_checkpoint_noop()
        assert busy == 0
        assert log_frames >= 0
        assert checkpointed >= 0
        assert repo.pending_writes == 0

    asyncio.run(exercise())
