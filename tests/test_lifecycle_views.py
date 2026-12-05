import asyncio

from fastapi.testclient import TestClient

from delivery.web_api import create_app
from storage.sqlite_repo import SQLiteRepo


def test_phase_outbox_ack_is_linked_and_deduplicated(tmp_path):
    async def exercise():
        repo = SQLiteRepo(tmp_path / "phase-link.db")
        await repo.initialize()
        try:
            with repo._connection() as db:
                db.execute("""
                    INSERT INTO microstructure_events(family,symbol,ts_ms,signal_id,signal_type,phase)
                    VALUES ('phase','BTCUSDT',1,'phase-1','CLIMAX_WARNING','CLIMAX')
                """)
            intent = await repo.enqueue_delivery({"text": "local fixture"}, phase_signal_id="phase-1")
            assert await repo.enqueue_delivery({"text": "duplicate"}, phase_signal_id="phase-1") == intent
            assert (await repo.claim_delivery())["id"] == intent
            await repo.finish_delivery(intent, "SENT", ack_ms=42)
            assert await repo.claim_delivery() is None
            with repo._connection() as db:
                row = db.execute("SELECT outbox_id,tg_delivery_status,tg_ack_ms FROM pump_dump_signals").fetchone()
                assert tuple(row) == (intent, "SENT", 42)
        finally:
            await repo.close()

    asyncio.run(exercise())


def test_lifecycle_counts_unique_plans_and_accepts_profile_filter(tmp_path):
    async def seed():
        repo = SQLiteRepo(tmp_path / "stats.db")
        await repo.initialize()
        try:
            with repo._connection() as db:
                from strategies.course import SIGNAL_LOGIC_VERSION

                db.execute("""
                    INSERT INTO signals(signal_id,symbol,strategy_id,direction,state,formed_at_ms,
                                        logic_version,setup_json,admitted_at_ms,tg_ack_ms,first_touch_ms,entered_at_ms)
                    VALUES ('s1','BTCUSDT','TREND_BREAKOUT','LONG','IN_TRADE',1,?,
                            '{"structure_tf":"1h","profile_method":"body70_wicks30","entry_mode":"limit"}',
                            10,12,20,21)
                """, (SIGNAL_LOGIC_VERSION,))
                db.executemany("""
                    INSERT INTO trades_outcomes(signal_id,track_type,exit_ts_ms,exit_price,exit_reason,pnl_pct_net,pnl_r_net)
                    VALUES ('s1',?,25,1,'SL',-1,-1)
                """, [("TRACK_A_BE",), ("TRACK_B_HOLD",)])
        finally:
            await repo.close()

    asyncio.run(seed())
    with TestClient(create_app(db_path=tmp_path / "stats.db", projections_only=True, initialize_db=False)) as client:
        result = client.get("/api/stats", params={"profile_method": "body70_wicks30", "entry_mode": "limit"}).json()
        assert result["lifecycle_counts"] == {
            "admitted": 1, "tg_timely": 1, "model_filled": 1, "vst_accepted": 0, "vst_filled": 0,
        }
        assert result["lifecycle_cohorts"][0]["profile_method"] == "body70_wicks30"
        assert client.get("/api/funnel", params={"entry_mode": "next_open"}).json()["lifecycle_counts"]["admitted"] == 0
