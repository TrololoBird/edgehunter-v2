import asyncio
import json
import time
from collections import deque

import pytest

from app import EdgeHunterApp
from core.types import Candle
from data.market_feed import MarketFeed
from delivery.outbox import TelegramOutbox
from engine.detectors.minute_impulse import MINUTE, ImpulseWave, MinuteBaseline, MinuteImpulse


@pytest.mark.parametrize(
    ("lag_ms", "clock_offset", "missing_bar", "quote_age", "expected_reason"),
    [(3000, 0, False, 0, None), (3001, 0, False, 0, "ingest_lag"),
     (183, 0, True, 0, "history_gap"), (-700, 200, False, 0, None),
     (-300, -200, False, 0, None), (-301, -200, False, 0, "ingest_lag"),
     (183, 0, False, 120001, "missing_quote_24h")],
)
def test_closed_minute_breakout_without_tier2(tmp_path, lag_ms, clock_offset, missing_bar, quote_age, expected_reason):
    async def exercise():
        app = EdgeHunterApp(db_path=tmp_path / "radar.db", parquet_path=tmp_path / "parquet", mode="engine")
        feed = app.feed = MarketFeed()
        feed.clock_offset_ms = clock_offset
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
            feed._minute_ticker_24h[symbol] = (received - quote_age, 20_000_000, 1.5)
            closing = dict(s=symbol, t=stamp - MINUTE, x=True, o=1, h=1.03, l=1, c=1.025,
                           v=200_000, q=200_000, Q=150_000, n=1000)
            feed._on_minute_update(closing, stamp, received_ms=received)
            assert not feed.minute_events.empty()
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
                if expected_reason == "missing_quote_24h":
                    assert feed.minute_counts[expected_reason] == 2
                else:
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


def test_late_close_can_rearm_existing_wave(tmp_path):
    async def exercise():
        app = EdgeHunterApp(db_path=tmp_path / "radar.db", parquet_path=tmp_path / "parquet", mode="engine")
        feed = app.feed = MarketFeed()
        feed.clock_offset_ms = 0
        await app.repo.initialize()
        try:
            stamp = time.time_ns() // 1_000_000 // MINUTE * MINUTE
            symbol = "CKBUSDT"
            feed.minute_symbols[symbol] = symbol
            waves = {symbol: ImpulseWave("LONG", stamp - MINUTE, 1.05, .02, stamp - MINUTE)}
            row = dict(s=symbol, t=stamp - MINUTE, x=True, o=1.05, h=1.05, l=1, c=1,
                       v=1000, q=1000, Q=500, n=100)
            feed._on_minute_update(row, stamp, received_ms=stamp + 3001)
            event = feed.minute_events.get_nowait()
            assert not event[3]
            await app._process_minute_event(waves, *event)
            assert symbol not in waves
        finally:
            await app.repo.close()

    asyncio.run(exercise())


@pytest.mark.parametrize("kind,direction", [("CREEPING_PUMP", "LONG"), ("CREEPING_DUMP", "SHORT")])
def test_creeping_atomic_tier1_outbox(tmp_path, kind, direction):
    async def exercise():
        app = EdgeHunterApp(db_path=tmp_path / "radar.db", parquet_path=tmp_path / "parquet", mode="engine")
        app.feed = MarketFeed()
        app.bot = TelegramOutbox(chat_id="123", topic_ids={"Паттерны": 42}, repository=app.repo)
        await app.repo.initialize()
        try:
            stamp = time.time_ns() // 1_000_000 // MINUTE * MINUTE
            bar = Candle(stamp - MINUTE, 1, 1.05, .95, 1, 200_000, 200_000, 150_000)
            event = MinuteImpulse("CKBUSDT", stamp, direction, kind, 1, 200_000, 30, .5, False,
                                  trades=100, dp1=0.1, dp5=1.0, dp15=2.0)
            batch = ("CKBUSDT", bar, True, [(event, None)], stamp, stamp + 3, .02)
            await app._process_minute_event({}, *batch)
            await app._process_minute_event({}, *batch)
            assert not await app.repo.minute_alert_rows(0)
            with app.repo._connection() as db:
                outbox, = db.execute("SELECT id,payload_json FROM delivery_outbox").fetchall()
                saved, = db.execute("SELECT kind,outbox_id,oi15 FROM microstructure_events").fetchall()
            assert tuple(saved) == (kind, outbox["id"], None)
            payload = json.loads(outbox["payload_json"])
            assert payload["_transport_ttl_ms"] == 20_000
            assert "ΔOI" not in payload["text"]
        finally:
            await app.repo.close()

    asyncio.run(exercise())


def test_warm_history_overlap_does_not_consume_ws_breakout():
    feed = MarketFeed()
    feed.clock_offset_ms = 0
    stamp = 120 * MINUTE
    symbol = "CKBUSDT"
    feed.minute_symbols[symbol] = symbol
    history = [
        [stamp - i * MINUTE, 1, 1.01, .99, 1, 1000, 0, 1000, 100, 500, 500]
        for i in range(60, 0, -1)
    ]
    # A late REST result can already contain the just-closed bar while its WS close is in flight.
    rows = history[:-1] + [
        [stamp - MINUTE, 1, 1.03, 1, 1.025, 200_000, 0, 200_000, 1000, 150_000, 150_000],
        [stamp, 1.025, 1.03, 1.02, 1.025, 1, 0, 1, 1, .5, .5],
    ]
    feed._install_warmed_minute_history(symbol, rows, cutoff=stamp + 500)
    assert feed.minute_events.empty()
    assert feed._minute_history[symbol][-1].ts_ms == stamp - MINUTE
    feed._minute_ticker_24h[symbol] = (stamp - 500, 20_000_000, 1.5)
    row = dict(s=symbol, t=stamp - MINUTE, x=True, o=1, h=1.03, l=1, c=1.025,
               v=200_000, q=200_000, Q=150_000, n=1000)
    feed._on_minute_update(row, stamp, received_ms=stamp + 2500)
    batch = feed.minute_events.get_nowait()
    assert [event.kind for event, reason in batch[3] if reason is None] == ["BREAKOUT"]
    feed._on_minute_update(row, stamp, received_ms=stamp + 2501)
    assert feed.minute_events.empty()


@pytest.mark.parametrize("btc_gap", [False, True])
def test_creeping_requires_consecutive_btc_minutes(btc_gap):
    feed = MarketFeed()
    feed.clock_offset_ms = 0
    stamp = 120 * MINUTE
    opened = stamp - MINUTE
    symbol = "CKBUSDT"
    history = []
    for index in range(60):
        price = 1.003 ** max(0, index - 30)
        close = 1.003 ** max(0, index - 29)
        quote = 20_000 if index >= 45 else 1_000
        history.append(Candle(opened - (60 - index) * MINUTE, price, close, price,
                              close, quote, quote, .75 * quote))
    btc_bars = [Candle(opened - i * MINUTE, 1, 1, 1, 1, 1000)
                for i in range(15, 0, -1) if not btc_gap or i != 7]
    feed.minute_symbols[symbol] = symbol
    feed._minute_history["BTCUSDT"] = deque(btc_bars, maxlen=60)
    feed._minute_history[symbol] = deque(history, maxlen=60)
    feed._minute_baselines[symbol] = MinuteBaseline.from_bars(history)
    feed._minute_ticker_24h[symbol] = (stamp - 500, 20_000_000, 1.5)
    price = history[-1].close
    row = dict(s=symbol, t=opened, x=True, o=price, h=price * 1.003, l=price,
               c=price * 1.003, v=20_000, q=20_000, Q=15_000, n=100)
    feed._on_minute_update(row, stamp, received_ms=stamp + 200)
    batch = feed.minute_events.get_nowait()
    kinds = [event.kind for event, reason in batch[3] if reason is None]
    assert kinds == ([] if btc_gap else ["CREEPING_PUMP"])
    assert feed.minute_counts["tier1_skip:creeping_btc_history_gap"] == int(btc_gap)
