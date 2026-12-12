import asyncio
import json
import sqlite3
import time

import pytest
from fastapi.testclient import TestClient

from delivery.web_api import create_app


def test_stats_versions_expectancy_and_reject_scope(repo, tmp_path):
    with sqlite3.connect(repo.db_path) as db:
        db.execute("""
            INSERT INTO signals(signal_id,symbol,strategy_id,direction,state,formed_at_ms,entered_at_ms,
                                closed_at_ms, entry_price,sl_price,tp1_price,tp2_price,logic_version)
            VALUES ('historical','BTCUSDT','SFP_REVERSAL','LONG','OUTCOME',1,2,3,100,99,101,102,24)
        """)
        db.executemany("""
            INSERT INTO trades_outcomes(signal_id,track_type,exit_ts_ms,exit_price,exit_reason,pnl_r_net)
            VALUES ('historical', ?,3,99,'SL',?)
        """, [("TRACK_A_BE", -.5), ("TRACK_B_HOLD", -1.)])
    asyncio.run(repo.publish_runtime_snapshot("system", "rejects", 1, json.dumps({"evaluations": 17})))
    with TestClient(create_app(db_path=repo.db_path, parquet_dir=tmp_path,
                               initialize_db=False, projections_only=True)) as client:
        current = client.get("/api/stats").json()
        assert current["logic_version"] == current["current_logic_version"] == 25
        assert current["available_logic_versions"] == [25, 24]
        historical = client.get("/api/stats?logic_version=24&strategy_id=SFP_REVERSAL").json()
        assert historical["logic_version"] == 24
        assert historical["rejects_scope"] == "global_unfiltered"
        assert historical["reject_summary"]["evaluations"] == 17
        assert historical["cohort_summary"]["tracks"]["a"]["expectancy_r"] == -.5
        assert historical["cohort_summary"]["tracks"]["b"]["expectancy_r"] == -1.


@pytest.mark.parametrize("age,expected", [(0, True), (190_000, False)])
def test_projection_health_and_ws_distinguish_unknown_polling_and_stale_market(repo, tmp_path, age, expected):
    stamp = time.time_ns() // 1_000_000 - age
    asyncio.run(repo.publish_runtime_snapshot("system", "health", stamp, json.dumps({
        "ok": True, "as_of_ms": stamp, "ws_messages": 123,
        "integrations": {"telegram": {"enabled": True, "poll_errors": 0}},
    })))
    asyncio.run(repo.publish_runtime_snapshot("coin", "BTCUSDT", stamp, json.dumps({
        "as_of_ms": stamp, "price": 100, "price_ts_ms": stamp,
    })))
    app = create_app(db_path=repo.db_path, parquet_dir=tmp_path, initialize_db=False, projections_only=True)
    with TestClient(app) as client:
        health = client.get("/api/health").json()
        assert health["tg_poll_errors"] is None
        assert health["integrations"]["telegram"]["poll_errors"] is None
        app.state.telegram_poll_errors = lambda: 7
        assert client.get("/api/health").json()["tg_poll_errors"] == 7
        with client.websocket_connect("/ws/live?symbol=BTCUSDT") as ws:
            frame = ws.receive_json()
            assert frame["market_data_ok"] is expected
            assert frame["market_data_fresh"] is expected
            assert frame["market_as_of_ms"] == stamp
            assert frame["ws_messages"] == 123
