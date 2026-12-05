import asyncio
import json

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


def test_minute_outbox_retry_and_ack_are_linked(tmp_path):
    async def exercise():
        repo = SQLiteRepo(tmp_path / "minute-link.db")
        await repo.initialize()
        try:
            with repo._connection() as db:
                candidate = db.execute("""
                    INSERT INTO minute_alert_candidates(symbol,direction,ts_ms,received_ms,payload)
                    VALUES ('UAIUSDT','SHORT',1,2,'{"kind":"BREAKOUT"}')
                """).lastrowid
                db.execute("""
                    INSERT INTO microstructure_events(family,symbol,ts_ms,direction,kind,episode_ms,evaluated_ms)
                    VALUES ('minute','UAIUSDT',1,'SHORT','BREAKOUT',1,2)
                """)
            intent = await repo.enqueue_delivery({"text": "minute"}, minute_alert_id=candidate)
            assert await repo.enqueue_delivery({"text": "retry"}, minute_alert_id=candidate) == intent
            assert not await repo.minute_alert_rows(0)
            assert (await repo.claim_delivery())["id"] == intent
            await repo.finish_delivery(intent, "SENT", ack_ms=42)
            with repo._connection() as db:
                row = db.execute("""
                    SELECT outbox_id,tg_delivery_status,tg_ack_ms,delivered_ms
                    FROM microstructure_events WHERE family='minute'
                """).fetchone()
                assert tuple(row) == (intent, "SENT", 42, 42)
        finally:
            await repo.close()

    asyncio.run(exercise())


def test_phase_summary_links_all_events_to_one_ack(tmp_path):
    async def exercise():
        repo = SQLiteRepo(tmp_path / "phase-summary.db")
        await repo.initialize()
        try:
            with repo._connection() as db:
                db.executemany("""
                    INSERT INTO microstructure_events(family,symbol,ts_ms,signal_id,signal_type,phase)
                    VALUES ('phase',?,1,?,'MARKET_DUMP_BREAKDOWN','DUMP')
                """, [("UAIUSDT", "a"), ("STRKUSDT", "b"), ("CKBUSDT", "c")])
            intent = await repo.enqueue_delivery({"text": "summary"}, phase_signal_ids=("a", "b", "c"))
            assert await repo.enqueue_delivery({"text": "retry"}, phase_signal_ids=("c", "a", "b")) == intent
            assert (await repo.claim_delivery())["id"] == intent
            await repo.finish_delivery(intent, "SENT", ack_ms=42)
            assert await repo.claim_delivery() is None
            with repo._connection() as db:
                rows = db.execute(
                    "SELECT outbox_id,tg_delivery_status,tg_ack_ms FROM pump_dump_signals",
                ).fetchall()
                assert [tuple(row) for row in rows] == [(intent, "SENT", 42)] * 3
        finally:
            await repo.close()

    asyncio.run(exercise())


def test_market_dump_is_available_for_immediate_dispatch(tmp_path):
    async def exercise():
        repo = SQLiteRepo(tmp_path / "dump.db")
        await repo.initialize()
        try:
            with repo._connection() as db:
                db.execute("""
                    INSERT INTO microstructure_events(family,symbol,ts_ms,signal_id,signal_type,phase)
                    VALUES ('phase','UAIUSDT',100000,'uai','MARKET_DUMP_BREAKDOWN','DUMP')
                """)
            await repo.enqueue_delivery({"text": "Самостоятельный слив 15m"}, phase_signal_id="uai",
                                        expires_at_ms=110000)
            delivery = await repo.claim_delivery(urgent=True)
            assert delivery is not None and delivery["expires_at_ms"] == 110000
            assert json.loads(delivery["payload_json"])["text"] == "Самостоятельный слив 15m"
        finally:
            await repo.close()

    asyncio.run(exercise())


def test_phase_confirmation_replies_to_same_active_minute_episode(tmp_path):
    async def exercise():
        repo = SQLiteRepo(tmp_path / "radar-reply.db")
        await repo.initialize()
        try:
            with repo._connection() as db:
                candidate = db.execute("""
                    INSERT INTO minute_alert_candidates(symbol,direction,ts_ms,received_ms,payload)
                    VALUES ('UAIUSDT','SHORT',60000,60100,'{"kind":"BREAKOUT","level":0.04}')
                """).lastrowid
                db.execute("""
                    INSERT INTO microstructure_events(family,symbol,ts_ms,direction,kind,episode_ms,evaluated_ms)
                    VALUES ('minute','UAIUSDT',60000,'SHORT','BREAKOUT',60000,60100)
                """)
                db.execute("""INSERT INTO minute_impulse_waves VALUES
                    ('UAIUSDT','{"origin_ms":60000,"direction":"SHORT"}')""")
                db.execute("""
                    INSERT INTO microstructure_events(family,symbol,ts_ms,signal_id,signal_type,phase,direction,bar_close_ms)
                    VALUES ('phase','UAIUSDT',900000,'dump','DUMP_CONFIRMATION','DUMP','SHORT',900000)
                """)
                db.execute("UPDATE microstructure_events SET price_last=.037 WHERE signal_id='dump'")
            root = await repo.enqueue_delivery({"text": "break", "topic": "Паттерны"}, minute_alert_id=candidate)
            followup = await repo.enqueue_delivery({"text": "confirmed", "topic": "Паттерны"}, phase_signal_id="dump")
            assert (await repo.claim_delivery())["id"] == root
            await repo.finish_delivery(root, "SENT", ack_ms=60105, message_id=404)
            reply = await repo.claim_delivery()
            assert reply["id"] == followup and reply["reply_message_id"] == 404
            from engine.detectors.minute_impulse import ImpulseWave

            wave = ImpulseWave("SHORT", 60000, .036, .001, 900000)
            for _ in range(2):
                await repo.save_minute_batch(
                    "UAIUSDT", None, True, [], 960000, 960001, None,
                    ended_wave=wave, close_price=.041,
                )
            reclaimed = await repo.claim_delivery()
            assert reclaimed["reply_message_id"] == 404
            assert "отменён" in json.loads(reclaimed["payload_json"])["text"]
            assert await repo.claim_delivery() is None
            with repo._connection() as db:
                assert db.execute("SELECT episode_ms FROM microstructure_events WHERE signal_id='dump'").fetchone()[0] == 60000
        finally:
            await repo.close()

    asyncio.run(exercise())


def test_fast_minute_alert_is_atomic_prioritized_and_deduplicated(tmp_path):
    from engine.detectors.minute_impulse import ImpulseWave, MinuteImpulse

    async def exercise():
        repo = SQLiteRepo(tmp_path / "fast-minute.db")
        await repo.initialize()
        try:
            await repo.enqueue_delivery({"text": "ordinary"})
            event = MinuteImpulse("CKBUSDT", 60_000, "LONG", "BREAKOUT", .0012, 400_000, 9, .2, False)
            wave = ImpulseWave("LONG", 60_000, .0012, .0001, 60_000)
            candidates = [(event, True, None, "telegram", event.ts_ms)]
            intent = (event, {"text": "fast"}, 70_000)
            for _ in range(2):
                await repo.save_minute_batch(event.symbol, wave, True, candidates, 60_002, 60_003,
                                             None, fast_intent=intent)
            assert await repo.minute_alert_rows(0) == []
            regular = await repo.claim_delivery(urgent=False)
            assert json.loads(regular["payload_json"])["text"] == "ordinary"
            urgent = await repo.claim_delivery(urgent=True)
            assert json.loads(urgent["payload_json"])["text"] == "fast"
            assert urgent["expires_at_ms"] == 70_000
            assert await repo.claim_delivery(urgent=True) is None
            await repo.finish_delivery(urgent["id"], "SENT", ack_ms=60_010, message_id=1)
            with repo._connection() as db:
                result = db.execute("SELECT tg_delivery_status,tg_ack_ms FROM microstructure_events").fetchone()
                assert tuple(result) == ("SENT", 60_010)
        finally:
            await repo.close()

    asyncio.run(exercise())
