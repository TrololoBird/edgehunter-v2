import asyncio
import json
import sqlite3
import time

import pytest
from fastapi.testclient import TestClient

from delivery.web_api import create_app


def test_retired_versions_cannot_be_selected(repo, tmp_path):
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
        assert "available_logic_versions" not in current
        assert client.get("/api/logic-versions").status_code == 404
        for endpoint in ("stats", "funnel"):
            result = client.get(f"/api/{endpoint}?logic_version=24").json()
            assert result["current_logic_version"] == 25
            assert result["lifecycle_counts"]["admitted"] == 0
        assert current["rejects_scope"] == "global_unfiltered"
        assert current["reject_summary"]["evaluations"] == 17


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


def test_statistics_reset_is_durable_and_includes_only_new_admissions(repo, tmp_path):
    async def reset():
        assert await repo.activate_rules("a", 100) == 100
        assert await repo.activate_rules("a", 200) == 100
        assert await repo.activate_rules("b", 300) == 300
        assert await repo.activate_rules("a", 400) == 400
    asyncio.run(reset())
    with sqlite3.connect(repo.db_path) as db:
        db.executemany("""
            INSERT INTO signals(signal_id,symbol,strategy_id,direction,state,formed_at_ms,entered_at_ms,
              entry_price,sl_price,tp1_price,tp2_price,logic_version,decision_policy_id,setup_json,
              admitted_at_ms,tg_ack_ms,first_touch_ms,entry_fill_px,cost_pct)
            VALUES (?, 'BTCUSDT','SFP_REVERSAL','LONG','IN_TRADE',?,600,100,99,101,103,25,
              'course_v25_w4','{"entry_mode":"next_open"}',?,500,450,101,0.001)
        """, [('old', 399, 399), ('new', 400, 400)])
    with TestClient(create_app(db_path=repo.db_path, parquet_dir=tmp_path,
                               initialize_db=False, projections_only=True)) as client:
        stats = client.get('/api/stats?logic_version=all&decision_policy_id=all').json()
        assert [r['signal_id'] for r in stats['recent_trades']] == ['new']
        assert stats['recent_trades'][0]['fill_rr_net'] == pytest.approx(1.899 / 2.101)
        assert stats['lifecycle_counts']['tg_timely'] == 1
        assert client.get('/api/funnel').json()['lifecycle_counts']['admitted'] == 1
