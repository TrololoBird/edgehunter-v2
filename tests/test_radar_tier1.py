import asyncio
import json
import time
from collections import deque

import pytest

from app import EdgeHunterApp
from core.types import Candle
from data.market_feed import MarketFeed
from delivery.outbox import TelegramOutbox
from engine.detectors.minute_impulse import MINUTE, MinuteBaseline


@pytest.mark.parametrize(
    ("lag_ms", "missing_bar", "expected_reason"),
    [(3000, False, None), (3001, False, "ingest_lag"), (183, True, "history_gap")],
)
def test_closed_minute_breakout_without_tier2(tmp_path, lag_ms, missing_bar, expected_reason):
    async def exercise():
        app = EdgeHunterApp(db_path=tmp_path / "radar.db", parquet_path=tmp_path / "parquet", mode="engine")
        feed = app.feed = MarketFeed()
        app.bot = TelegramOutbox(chat_id="123", topic_ids={"Паттерны": 42}, repository=app.repo)
        await app.repo.initialize()
        try:
            symbol = "CKBUSDT"
            stamp = time.time_ns() // 1_000_000 // MINUTE * MINUTE
            bars = [Candle(stamp - (i + 1) * MINUTE, 1, 1.01, .99, 1, 1000, 1000, 500)
                    for i in range(60, 0, -1)]
            if missing_bar:
                del bars[-12]
            feed.minute_symbols[symbol] = symbol
            feed._minute_history[symbol] = deque(bars, maxlen=60)
            baseline = MinuteBaseline.from_bars(bars)
            if baseline is not None:
                feed._minute_baselines[symbol] = baseline
            received = stamp + lag_ms
            feed._minute_quote_24h[symbol] = (received, 20_000_000)
            closing = dict(s=symbol, t=stamp - MINUTE, x=True, o=1, h=1.03, l=1, c=1.025,
                           v=200_000, q=200_000, Q=150_000, n=1000)
            feed._on_minute_update(closing, stamp, received_ms=received)
            if not feed.minute_events.empty():
                batch = feed.minute_events.get_nowait()
                await app._process_minute_event({}, *batch)
                # Delivering the same event again with a fresh in-memory state still uses SQLite deduplication.
                await app._process_minute_event({}, *batch)
            feed._on_minute_update(closing, stamp, received_ms=received)
            assert feed.minute_events.empty()
            assert feed._minute_history[symbol][-1].ts_ms == stamp - MINUTE
            assert not await app.repo.minute_alert_rows(0)
            with app.repo._connection() as db:
                intents = db.execute("SELECT id,payload_json FROM delivery_outbox").fetchall()
                events = db.execute("""
                    SELECT outbox_id,oi15,tg_delivery_status FROM microstructure_events
                    WHERE symbol=? AND kind='BREAKOUT'
                """, (symbol,)).fetchall()
            if expected_reason is not None:
                assert feed.minute_counts[f"tier1_skip:{expected_reason}"] == 1
                assert not intents and not events
            else:
                assert len(intents) == len(events) == 1
                assert tuple(events[0]) == (intents[0]["id"], None, "PENDING")
                payload = json.loads(intents[0]["payload_json"])
                assert "пробой 1m" in payload["text"]
                assert "ΔOI" not in payload["text"]
                assert payload["topic"] == "Паттерны"
                assert payload["_transport_ttl_ms"] == 20_000
                assert not feed.pump_dump_oi(symbol)
        finally:
            await app.repo.close()

    asyncio.run(exercise())
