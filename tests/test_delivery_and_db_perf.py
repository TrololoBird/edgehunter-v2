import asyncio
import sqlite3

from delivery import web_api


def test_sqlite_indexes_and_explain_query_plans(repo):
    with sqlite3.connect(repo.db_path) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 16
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
                assert selected is not None
                assert selected["signal_id"] == "pd_cache_test"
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


def test_sqlite_wal_noop_and_empty_outbox_skips_writer(repo):
    async def exercise():
        assert await repo.claim_delivery() is None
        busy, log_frames, checkpointed = await repo.wal_checkpoint_noop()
        assert busy == 0
        if sqlite3.sqlite_version_info >= (3, 51, 3):
            assert log_frames >= 0
            assert checkpointed >= 0
        else:
            assert (log_frames, checkpointed) == (-1, -1)
        assert repo.pending_writes == 0

    asyncio.run(exercise())


def test_mixed_candle_history_selects_the_latest_continuous_window():
    from delivery.runtime_view import contiguous_candle_tail

    width = 900_000
    mixed_archive = [{"ts_ms": index * width} for index in (0, 1, 4, 5, 6)]
    assert contiguous_candle_tail(mixed_archive, "15m") == mixed_archive[2:]


def test_retiring_oversized_active_zones_preserves_historical_rows(repo):
    import json

    with sqlite3.connect(repo.db_path) as db:
        for zone_id, high in (("wide", 115), ("compact", 103)):
            db.execute("""
                INSERT INTO zones(zone_id,symbol,low_price,high_price,side,score,sources_json,tags_json,
                                  touches,extreme_ts,confirmed_at,is_active,structure_json)
                VALUES (?, 'TESTUSDT', 100, ?, 'support', 7, '[]', '[]', 0, 0, 1, 1, ?)
            """, (zone_id, high, json.dumps({"timeframe": "15m", "base_low": 100, "base_high": high})))
    assert asyncio.run(repo.retire_oversized_structural_zones()) == 1
    with sqlite3.connect(repo.db_path) as db:
        assert dict(db.execute("SELECT zone_id,is_active FROM zones")) == {"wide": 0, "compact": 1}


def test_coin_view_preserves_final_and_bridges_parquet_lag(tmp_path, repo):
    import json

    from core.types import Candle
    from snapshot.history_provider import CandleHistoryProvider
    from storage.parquet_recorder import ParquetRecorder

    async def exercise():
        final = Candle(0, 1, 4, 1, 3, 90)
        recorder = ParquetRecorder(tmp_path)
        try:
            await recorder.record_candles("BTCUSDT", "1m", [final])
        finally:
            await recorder.close()
        history = CandleHistoryProvider(tmp_path)
        app = web_api.create_app(db_path=repo.db_path, parquet_dir=tmp_path, initialize_db=False)
        async with app.router.lifespan_context(app):
            pool = app.state.read_pool
            tail = {"ts_ms": 60_000, "open": 1, "high": 4, "low": 1, "close": 3, "volume": 90}
            live = {**tail, "close": 2, "volume": 10}
            await repo.publish_runtime_snapshot("coin", "BTCUSDT", 120_000, json.dumps({
                "as_of_ms": 120_000,
                "in_core": True,
                "final_candles_1m": [{**tail, "bar_status": "final"}],
                "live_candles": {"1m": live},
            }))
            result = await web_api.coin_view(pool, history, "BTCUSDT", "1m", now_ms=120_000)
            assert [(b["ts_ms"], b["close"], b["volume"], b["bar_status"]) for b in result["candles"]] == [
                (0, 3, 90, "final"), (60_000, 3, 90, "final"),
            ]
            assert result["missing_closed_slots"] == []
            await repo.publish_runtime_snapshot("coin", "BTCUSDT", 121_000, json.dumps({
                "as_of_ms": 121_000, "in_core": True, "live_candles": {"1m": live},
            }))
            result = await web_api.coin_view(pool, history, "BTCUSDT", "1m", now_ms=120_000)
            assert [b["ts_ms"] for b in result["candles"]] == [0]
            assert result["missing_closed_slots"] == [60_000]

    asyncio.run(exercise())


def test_archive_price_fallback_is_stale(tmp_path, repo, monkeypatch):
    import json

    async def empty_klines(*args, **kwargs):
        return []

    monkeypatch.setattr(web_api, "_fetch_binance_klines", empty_klines)
    with repo._connection() as db:
        db.execute("INSERT INTO pump_dump_state (symbol, config_hash, state_json) VALUES (?, ?, ?)",
                   ("ELSAUSDT", "fixture", json.dumps({"last_close": 1.25})))
    app = web_api.create_app(
        db_path=repo.db_path, parquet_dir=tmp_path,
        initialize_db=False, projections_only=True,
    )

    async def exercise():
        async with app.router.lifespan_context(app):
            route = next(r for r in app.routes if getattr(r, "path", None) == "/api/coin")
            result = await route.endpoint(symbol="ELSAUSDT", tf="1m", direction="SHORT", signal_id=None)
            assert result["price"] == 1.25
            assert result["stale"] is True
            assert result["price_source"] == "archive_state"
            assert result["freshness_status"] == "STALE"

    asyncio.run(exercise())


def test_archived_cvd_cannot_promote_older_oi_over_projection(tmp_path, repo):
    import json

    from snapshot.history_provider import CandleHistoryProvider
    from snapshot.store import FlowPoint
    from storage.parquet_recorder import ParquetRecorder

    async def exercise():
        recorder = ParquetRecorder(tmp_path)
        try:
            await recorder.record_flow_points("BTCUSDT", [
                FlowPoint(61_000, None, None, 10, 100, 1),
                FlowPoint(63_000, 3, 4, None),
            ])
        finally:
            await recorder.close()
        app = web_api.create_app(db_path=repo.db_path, parquet_dir=tmp_path, initialize_db=False)
        async with app.router.lifespan_context(app):
            await repo.publish_runtime_snapshot("coin", "BTCUSDT", 120_000, json.dumps({
                "as_of_ms": 120_000,
                "in_core": True,
                "final_candles_1m": [{"ts_ms": 60_000, "open": 1, "high": 2, "low": 1,
                                      "close": 2, "volume": 1, "bar_status": "final"}],
                "flows": [{"ts_ms": 62_000, "oi_usd": 20, "oi_agg_usd": 200, "oi_venues_mask": 3,
                           "spot_cvd": 1, "futures_cvd": 2}],
            }))
            result = await web_api.coin_view(app.state.read_pool, CandleHistoryProvider(tmp_path),
                                             "BTCUSDT", "1m", now_ms=120_000)
            point = result["flows"][-1]
            assert (point["ts_ms"], point["oi_usd"], point["oi_agg_usd"], point["oi_venues_mask"]) == (63_000, 20, 200, 3)
            assert (point["spot_cvd"], point["futures_cvd"]) == (3, 4)

    asyncio.run(exercise())


def test_readonly_wal_backup_and_gzip_restore_preserve_real_schema_and_projection(repo, tmp_path):
    import gzip
    import shutil
    from contextlib import closing

    payload = '{"symbol":"SOLUSDT","price":54.94}'
    asyncio.run(repo.publish_runtime_snapshot("coin", "SOLUSDT", 1797429907514, payload))
    copy = tmp_path / "hot.sqlite"
    archive = tmp_path / "hot.sqlite.gz"
    restored = tmp_path / "restored.sqlite"

    def read_only(path):
        return closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True))

    with read_only(repo.db_path) as source, closing(sqlite3.connect(copy)) as destination:
        source.execute("PRAGMA query_only=ON")
        assert source.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        expected = source.execute("SELECT name, sql FROM sqlite_schema ORDER BY name").fetchall()
        schema_version = source.execute("PRAGMA user_version").fetchone()
        source.backup(destination)
        assert destination.execute("PRAGMA quick_check").fetchall() == [("ok",)]

    with copy.open("rb") as data, gzip.open(archive, "wb") as output:
        shutil.copyfileobj(data, output)
    copy.unlink()
    with gzip.open(archive, "rb") as data, restored.open("xb") as output:
        shutil.copyfileobj(data, output)
    with read_only(restored) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert db.execute("PRAGMA user_version").fetchone() == schema_version
        assert db.execute("SELECT name, sql FROM sqlite_schema ORDER BY name").fetchall() == expected
        assert db.execute(
            "SELECT as_of_ms, payload_json FROM runtime_snapshots WHERE kind=? AND snapshot_key=?",
            ("coin", "SOLUSDT"),
        ).fetchone() == (1797429907514, payload)
