import asyncio
import json
import sqlite3
from contextlib import suppress
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from delivery.outbox import dispatch_outbox
from delivery.tg_bot import TelegramBot, TelegramRetryAfter, caption_units
from delivery.web_api import ReadOnlySQLitePool, _fetch_binance_klines, create_app


def test_telegram_timeout_has_no_post_retry():
    class Request:
        async def __aenter__(self):
            raise TimeoutError("request body may have been delivered")

        async def __aexit__(self, *args):
            return False

    class Session:
        calls = 0

        def post(self, *args, **kwargs):
            self.calls += 1
            return Request()

    async def exercise():
        bot = TelegramBot(token="fixture", chat_id="0")
        session = Session()
        bot._session = session
        with pytest.raises(TimeoutError):
            await bot.send("fixture", topic=None)
        assert session.calls == 1

    asyncio.run(exercise())


def test_caption_trims_utf16_without_breaking_emoji_or_html():
    assert TelegramBot.trim_caption("<b>🙂🙂🙂</b>", 5) == "<b>🙂🙂…</b>"
    text = TelegramBot.trim_caption("<i>&amp;🙂🙂X</i>", 4)
    assert text == "<i>&amp;🙂…</i>"
    assert caption_units(text) == 4


def test_outbox_worker_recovers_sending_and_defers_rate_limit_without_blocking_urgent(repo):
    class Bot:
        async def send(self, *, text, topic, urgent=False, deadline_monotonic=None):
            if text == "defer":
                raise TelegramRetryAfter(120)
            assert text == "urgent"
            assert urgent
            return {"message_id": 42}

        async def send_card(self, photo, caption, *, topic):
            assert photo == b"photo"
            return {"message_id": 43}

    def row(id_):
        with sqlite3.connect(repo.db_path) as db:
            return db.execute("SELECT state,next_attempt_at_ms,payload_json,dedup_key FROM delivery_outbox WHERE id=?",
                              (id_,)).fetchone()

    async def exercise():
        sent_but_unconfirmed = await repo.enqueue_delivery({"text": "unknown", "topic": None})
        assert (await repo.claim_delivery())["id"] == sent_but_unconfirmed
        deferred = await repo.enqueue_delivery({"text": "defer", "topic": None})
        task = asyncio.create_task(dispatch_outbox(Bot(), repo, SimpleNamespace()))
        try:
            async with asyncio.timeout(3):
                while row(deferred)[1] is None:
                    await asyncio.sleep(.01)
                assert row(sent_but_unconfirmed)[0] == "AMBIGUOUS_VERIFY"
                urgent = await repo.enqueue_delivery({"text": "urgent", "topic": None, "_urgent": True})
                photo = await repo.enqueue_delivery({
                    "_operation": "photo", "_delivery_key": "unique-photo", "photo": "cGhvdG8=",
                    "text": "caption", "topic": None,
                })
                while row(photo)[0] != "SENT":
                    await asyncio.sleep(.01)
                assert row(urgent)[0] == "SENT"
                assert row(deferred)[0] == "PENDING"
                assert "photo" not in json.loads(row(photo)[2])
                assert row(photo)[3] == "unique-photo"
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    asyncio.run(exercise())


def test_web_docs_default_and_security_headers(repo, tmp_path, monkeypatch):
    monkeypatch.delenv("EDGEHUNTER_ENABLE_API_DOCS", raising=False)
    monkeypatch.delenv("EDGEHUNTER_WEB_BASIC_USER", raising=False)
    monkeypatch.delenv("EDGEHUNTER_WEB_BASIC_PASS", raising=False)
    with TestClient(create_app(db_path=repo.db_path, parquet_dir=tmp_path, initialize_db=False)) as client:
        assert all(client.get(path).status_code == 404 for path in ("/docs", "/redoc", "/openapi.json"))
        response = client.get("/")
        assert response.status_code == 200
        assert response.headers["X-Content-Type-Options"] == "nosniff"
        assert response.headers["X-Frame-Options"] == "DENY"
        assert "frame-ancestors 'none'" in response.headers["Content-Security-Policy"]


def test_web_basic_auth_and_explicit_api_docs(repo, tmp_path, monkeypatch):
    monkeypatch.setenv("EDGEHUNTER_ENABLE_API_DOCS", "true")
    monkeypatch.setenv("EDGEHUNTER_WEB_BASIC_USER", "fixture")
    monkeypatch.setenv("EDGEHUNTER_WEB_BASIC_PASS", "fixture-pass")
    with TestClient(create_app(db_path=repo.db_path, parquet_dir=tmp_path, initialize_db=False)) as client:
        assert client.get("/").status_code == 401
        assert client.get("/", headers={"authorization": "Basic ??"}).status_code == 401
        assert client.get("/docs", auth=("fixture", "fixture-pass")).status_code == 200


def test_readonly_uri_accepts_path_special_characters(tmp_path):
    path = tmp_path / "a#b?c.db"
    with sqlite3.connect(path) as writer:
        writer.execute("CREATE TABLE trial(n INTEGER)")
        writer.execute("INSERT INTO trial VALUES (7)")

    async def exercise():
        pool = ReadOnlySQLitePool(path, size=1)
        await pool.open()
        try:
            assert await pool.fetch_all("SELECT n FROM trial") == [{"n": 7}]
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                await pool.fetch_all("DELETE FROM trial")
        finally:
            await pool.close()

    asyncio.run(exercise())


def test_klines_drop_nonfinite_and_inconsistent_rows():
    class Response:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def json(self, **kwargs):
            return [
                [60_000, "1", "3", "0.9", "2", "10", 119_999, "20"],
                [120_000, "1", "nan", "0.9", "2", "10", 179_999, "20"],
                [180_000, "2", "1", "0.9", "2", "10", 239_999, "20"],
                [240_000, "oops", "2", "0.9", "2", "10", 299_999, "20"],
            ]

    class Session:
        def get(self, *args, **kwargs):
            return Response()

    bars = asyncio.run(_fetch_binance_klines("BTCUSDT", "1m", session=Session()))
    assert [bar["ts_ms"] for bar in bars] == [60_000]


def test_root_persists_the_route_that_acknowledged_the_message():
    class Response:
        def __init__(self, status, payload):
            self.status, self.payload, self.headers = status, payload, {}

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def json(self, **kwargs):
            return self.payload

    class Session:
        def __init__(self):
            self.requests = []

        def post(self, url, *, json, **kwargs):
            self.requests.append(json)
            if len(self.requests) == 1:
                return Response(400, {"error_code": 400, "description": "message thread not found"})
            return Response(200, {"ok": True, "result": {"message_id": 41, "chat": {"id": 99}}})

    class Repository:
        async def set_signal_telegram_root(self, signal, thread, message, *, chat_id, published_at_ms):
            self.root = signal, thread, message, chat_id

    async def exercise():
        repository = Repository()
        bot = TelegramBot(token="fixture", chat_id="98", topic_ids={"Коллы дня": 7}, repository=repository)
        bot.stream_topics["RADAR_CONTEXT"] = 0
        bot.topic_ids["Новости и макро / Календарь"] = 19
        session = Session()
        bot._session = session
        await bot.publish_trade_event("id", "text", first=True)
        assert [request["message_thread_id"] for request in session.requests] == [7, 19]
        assert repository.root == ("id", 19, 41, "99")

    asyncio.run(exercise())


def test_root_ack_survives_course_details_insert_failure(repo, caplog):
    from core.types import SignalPlan, Zone

    class Bot(TelegramBot):
        async def verify_routes(self) -> dict[str, bool]:
            return {}

        async def send_card(self, *args, **kwargs):
            return {"message_id": 41, "_actual_chat_id": 99, "_actual_thread_id": 19}

    async def exercise():
        zone = Zone("root-zone", "BTCUSDT", 99, 100, "support", 1, (), (), 0, None, None, True)
        plan = SignalPlan("root", zone.symbol, "SFP_REVERSAL", "LONG", "PENDING", 60_000, None,
                          100, 99, 104, 107, .001, 5, zone.zone_id, None)
        assert await repo.admit_signal(zone, plan, 60_000) is None
        outbox_id = await repo.enqueue_delivery({
            "_operation": "course_root", "signal_id": plan.signal_id, "photo": "cGhvdG8=",
            "text": "summary<b>Факторы курса</b>" + "a" * 1100,
        })
        with sqlite3.connect(repo.db_path) as db:
            db.execute("""
                CREATE TRIGGER fail_details BEFORE INSERT ON delivery_outbox
                WHEN json_extract(NEW.payload_json, '$._delivery_key') LIKE 'course-details:%'
                  OR NEW.dedup_key LIKE 'course-details:%'
                BEGIN SELECT RAISE(FAIL, 'details unavailable'); END
            """)
        bot = Bot(token="fixture", chat_id="0", repository=repo)
        task = asyncio.create_task(dispatch_outbox(bot, repo, SimpleNamespace()))
        try:
            async with asyncio.timeout(4):
                while "details enqueue failed" not in caplog.text:
                    if task.done():
                        await task
                    await asyncio.sleep(.01)
            assert (await repo.get_signal(plan.signal_id))["tg_root_msg_id"] == 41
            with sqlite3.connect(repo.db_path) as db:
                assert db.execute("SELECT state,telegram_message_id FROM delivery_outbox WHERE id=?",
                                  (outbox_id,)).fetchone() == ("SENT", 41)
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    asyncio.run(exercise())


def test_coin_gap_is_not_cached_and_historical_correction_changes_revision(repo, tmp_path, monkeypatch):
    from core.types import Candle
    from delivery import web_api
    from storage.parquet_recorder import ParquetRecorder

    monkeypatch.setattr(web_api, "_now_ms", lambda: 180_001)

    async def write(bars):
        recorder = ParquetRecorder(tmp_path)
        try:
            assert await recorder.record_candles("BTCUSDT", "1m", bars)
        finally:
            await recorder.close()

    bar = Candle(0, 1, 4, 1, 3, 10)
    last = Candle(120_000, 1, 4, 1, 3, 10)
    asyncio.run(write([bar, last]))
    asyncio.run(repo.publish_runtime_snapshot("coin", "BTCUSDT", 180_001, json.dumps({
        "as_of_ms": 180_001, "in_core": True, "tick_size": 0.01, "structure_decisions": [],
        "zones": [
            {"zone_id": "original", "low": 4, "high": 4, "side": "resistance", "is_active": True,
             "structure": {"kind": "POC", "poc": 4}},
            {"zone_id": "flip", "low": 4, "high": 4, "side": "support", "is_active": True, "confirmed_at": 120_000,
             "structure": {"kind": "FLIP_POC", "poc": 4, "flipped_from": "original"}},
            {"zone_id": "neighbor", "low": 4.01, "high": 4.01, "side": "resistance", "is_active": True},
        ],
    })))
    app = create_app(db_path=repo.db_path, parquet_dir=tmp_path, initialize_db=False, projections_only=True)
    with TestClient(app) as client:
        path = "/api/coin?symbol=BTCUSDT&tf=1m"
        gapped = client.get(path).json()
        assert gapped["bar_completeness"] == "gapped"
        asyncio.run(write([Candle(60_000, 1, 4, 1, 3, 10)]))
        repaired = client.get(path).json()
        assert repaired["bar_completeness"] == "complete"
        flip, neighbor = repaired["zones"]
        assert flip["side"] == "support"
        assert flip["display_zone_ids"] == ["original", "flip"]
        assert neighbor["zone_id"] == "neighbor"
    asyncio.run(write([Candle(0, 1, 4, 1, 2, 10)]))
    with TestClient(create_app(db_path=repo.db_path, parquet_dir=tmp_path,
                              initialize_db=False, projections_only=True)) as client:
        corrected = client.get(path).json()
        assert len(corrected["candles"]) == len(repaired["candles"])
        assert corrected["candles"][-1] == repaired["candles"][-1]
        assert corrected["candles"][0]["close"] == 2
        assert corrected["candle_revision"] != repaired["candle_revision"]
