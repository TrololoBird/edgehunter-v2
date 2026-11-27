"""Deterministic Stage 5 checks; no outbound Telegram or BingX order requests."""

import asyncio
import gc
import os

import pytest

from core.types import SignalPlan
from delivery.card_renderer import CardRenderer, TEMPLATES
from delivery.tg_bot import TOPICS, TelegramBot
from execution.bingx_vst import BingXVSTDemoExecutor


def plan() -> SignalPlan:
    return SignalPlan("signal-1", "BTC/USDT:USDT", "SFP_REVERSAL", "LONG", "PENDING",
                      1_700_000_000_000, 1_700_000_001_000, 100.0, 98.0, 103.0, 106.0,
                      0.001, 2.5, "zone-1", None)


def test_vst_is_host_pinned_maps_symbols_and_dry_run_is_network_free() -> None:
    with pytest.raises(ValueError):
        BingXVSTDemoExecutor(base_url="https://open-api.bingx.com")
    assert BingXVSTDemoExecutor.map_symbol("BTC/USDT:USDT") == "BTC-USDT"
    assert BingXVSTDemoExecutor.slippage_bps(100.0, 100.2) == pytest.approx(20.0)

    async def check() -> None:
        receipt = await BingXVSTDemoExecutor(dry_run=True).execute(plan())
        assert receipt.accepted and receipt.dry_run
        assert receipt.vst_order_id is None
    asyncio.run(check())


def _render_inputs() -> dict[str, object]:
    return {"symbol": "BTCUSDT", "price": [99.0, 100.0, 101.0], "oi": [4.0, 5.0],
            "cvd": [1.0, 3.0], "zones": [{"low": 99.5, "high": 100.5, "score": 8.2,
                                             "tags": ["VWAP"]}],
            "levels": {"entry": 100, "sl": 98, "tp1": 103, "tp2": 106},
            "metrics": {"US10Y": None, "DXY": 104.0}}


def test_six_png_templates_and_10_render_rss_smoke() -> None:
    async def check() -> None:
        renderer = CardRenderer()
        inputs = _render_inputs()
        try:
            # Warm up Matplotlib, then check all six templates and 10 steady-state renders.
            await renderer.render(TEMPLATES[0], inputs)
            gc.collect()
            baseline = _rss_bytes()
            sizes = []
            for index in range(10):
                card = await renderer.render(TEMPLATES[index % len(TEMPLATES)], inputs)
                assert card.png.startswith(b"\x89PNG\r\n\x1a\n")
                assert (card.width, card.height) in {(1200, 675), (1200, 900)}
                if index < len(TEMPLATES):
                    sizes.append(len(card.png))
            gc.collect()
            delta = max(0, _rss_bytes() - baseline)
            assert max(sizes) < 180_000, f"Максимальный PNG: {max(sizes)} bytes"
            # Matplotlib/font caches add a bounded one-time footprint across templates.
            assert delta < 16 * 1024 * 1024, f"RSS вырос на {delta} bytes за 10 карточек"
        finally:
            await renderer.close()
    asyncio.run(check())


@pytest.mark.slow
def test_100_render_rss_stress() -> None:
    async def check() -> None:
        renderer = CardRenderer()
        try:
            inputs = _render_inputs()
            await renderer.render(TEMPLATES[0], inputs)
            gc.collect()
            baseline = _rss_bytes()
            sizes = []
            for index in range(100):
                card = await renderer.render(TEMPLATES[index % len(TEMPLATES)], inputs)
                assert card.png.startswith(b"\x89PNG\r\n\x1a\n")
                assert (card.width, card.height) in {(1200, 675), (1200, 900)}
                if index < len(TEMPLATES):
                    sizes.append(len(card.png))
            gc.collect()
            delta = max(0, _rss_bytes() - baseline)
            assert max(sizes) < 180_000, f"Максимальный PNG: {max(sizes)} bytes"
            assert delta < 15 * 1024 * 1024, f"RSS вырос на {delta} bytes за 100 карточек"
        finally:
            await renderer.close()
    asyncio.run(check())


def test_telegram_topics_escape_reply_caption_and_request_commands() -> None:
    async def check() -> None:
        async def coin(symbol: str) -> str:
            return f"coin:{symbol}"

        async def liq(symbol: str) -> str:
            return f"liq:{symbol}"

        bot = TelegramBot(topic_ids={name: i + 10 for i, name in enumerate(TOPICS)},
                          command_handlers={"coin4h": coin, "liq": liq})
        assert len([bot.topic_id(i) for i in range(7)]) == 7
        assert bot.escape("<b>A&B</b>") == "&lt;b&gt;A&amp;B&lt;/b&gt;"
        assert bot.reply_parameters(42) == {"message_id": 42, "allow_sending_without_reply": True}
        assert len(bot.trim_caption("я" * 2000)) == 1024
        assert await bot.handle_command("/coin4h ELSA/USDT:USDT") == "coin:ELSA/USDT:USDT"
        assert await bot.handle_command("/liq BTCUSDT") == "liq:BTCUSDT"
        await bot.close()
    asyncio.run(check())


def test_missing_telegram_topic_falls_back_to_main_chat() -> None:
    configured = {TOPICS[0]: 100, TOPICS[1]: 101}
    bot = TelegramBot(topic_ids=configured, token="test-token", chat_id="test-chat")
    assert bot.topic_id(TOPICS[0]) == 100
    assert bot.topic_id("Паттерны") is None


def _rss_bytes() -> int:
    if os.path.exists("/proc/self/statm"):
        resident_pages = int(open("/proc/self/statm", encoding="ascii").read().split()[1])
        return resident_pages * os.sysconf("SC_PAGE_SIZE")
    import resource
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(value * (1024 if os.name == "posix" else 1))


def test_read_pool_shutdown_waits_for_cancelled_sqlite_query(tmp_path):
    import threading
    from contextlib import suppress

    from delivery.web_api import ReadOnlySQLitePool
    from storage.sqlite_repo import SQLiteRepo

    async def check():
        path = tmp_path / "pool.sqlite3"
        await SQLiteRepo(path).initialize()
        pool = ReadOnlySQLitePool(path, size=1)
        await pool.open()
        entered = threading.Event()
        release = threading.Event()

        def slow_value():
            entered.set()
            return release.wait(5)

        pool._connections[0].create_function("slow_value", 0, slow_value)
        request = asyncio.create_task(pool.fetch_all("SELECT slow_value()"))
        assert await asyncio.to_thread(entered.wait, 5)
        request.cancel()
        with suppress(asyncio.CancelledError):
            await request
        shutdown = asyncio.create_task(pool.close())
        try:
            await asyncio.sleep(0)
            assert not shutdown.done()
            assert pool._available.empty()
        finally:
            release.set()
            await shutdown

    asyncio.run(check())


def test_vst_client_order_id_uses_the_complete_signal_id():
    from dataclasses import replace

    executor = BingXVSTDemoExecutor()
    a = replace(plan(), signal_id="牛来USDT:SFP_REVERSAL:1795745700000")
    b = replace(a, signal_id="牛来USDT:SFP_REVERSAL:1795746600000")
    ids = [asyncio.run(executor.execute(p)).client_order_id for p in (a, b, a)]
    assert ids[0] != ids[1] and ids[0] == ids[2]
    assert all(1 <= len(value) <= 40 and value.isascii() and value == value.lower() for value in ids)


def test_vst_reconciliation_survives_restart_and_tracks_active_and_expired_limits(tmp_path):
    import json
    from dataclasses import replace

    from execution.bingx_vst import order_needs_cancel, validate_order_identity
    from storage.sqlite_repo import SQLiteRepo

    async def check():
        path = tmp_path / "vst.sqlite"
        repo = SQLiteRepo(path)
        await repo.initialize()
        executor = BingXVSTDemoExecutor(repository=repo)
        a = replace(plan(), zone_id=None)
        b = replace(a, signal_id="filled")
        uncertain = replace(a, signal_id="lost-response")
        for p in (a, b, uncertain):
            await repo.create_signal(p)
            assert await repo.reserve_vst_order(p.signal_id, executor.client_order_id(p.signal_id), "BTC-USDT")
            assert not await repo.reserve_vst_order(p.signal_id, executor.client_order_id(p.signal_id), "BTC-USDT")
        with pytest.raises(RuntimeError, match="не вернул ID"):
            await executor.store_order_response(uncertain.signal_id, {}, submission=True)
        assert (await repo.get_vst_order(uncertain.signal_id))["state"] == "SUBMITTING"
        accepted = {"order": {"orderID": "1804500833554730456", "status": "NEW"}}
        assert await executor.store_order_response(a.signal_id, accepted, submission=True) == (
            "1804500833554730456", "OPEN"
        )
        await executor.store_order_response(b.signal_id, {"orderId": "2", "status": "FILLED"}, submission=True)
        now = max((await repo.get_vst_order(a.signal_id))["next_check_at_ms"],
                  (await repo.get_vst_order(uncertain.signal_id))["next_check_at_ms"])
        assert not await repo.claim_vst_checks(now_ms=0)
        ready = {r["signal_id"]: r for r in await repo.claim_vst_checks(now_ms=now)}
        assert set(ready) == {a.signal_id, uncertain.signal_id}
        assert all(r["signal_state"] == "PENDING" for r in ready.values())
        assert not await repo.claim_vst_checks(now_ms=now)
        await repo.update_signal_state(a.signal_id, "EXPIRED", closed_at_ms=1_700_000_001_001)
        await repo.update_signal_state(b.signal_id, "MISSED", closed_at_ms=1_700_000_001_001)
        await repo.update_signal_state(uncertain.signal_id, "MISSED", closed_at_ms=1_700_000_001_002)
        await repo.close()

        repo = SQLiteRepo(path)
        await repo.initialize()
        executor = BingXVSTDemoExecutor(repository=repo)
        assert not await repo.claim_vst_checks(now_ms=now + 59_999)
        rows = {r["signal_id"]: r for r in await repo.claim_vst_checks(now_ms=now + 60_000)}
        assert set(rows) == {a.signal_id, uncertain.signal_id}
        assert rows[a.signal_id]["signal_state"] == "EXPIRED"
        assert rows[uncertain.signal_id]["signal_state"] == "MISSED"
        rows = [rows[a.signal_id], rows[uncertain.signal_id]]
        assert rows[0]["order_id"] == "1804500833554730456"
        assert json.loads(rows[0]["submission_json"]) == accepted
        validate_order_identity(rows[0], accepted)
        with pytest.raises(RuntimeError, match="другой заявки"):
            validate_order_identity(rows[0], {"orderId": "123", "symbol": "BTC-USDT"})
        assert rows[1]["order_id"] is None and rows[1]["client_order_id"] == executor.client_order_id(uncertain.signal_id)
        partial = {"order": {"status": "PARTIALLYFILLED", "executedQty": "0.025"}}
        cancelled = {"order": {**partial["order"], "status": "CANCELED"}}
        assert order_needs_cancel(partial)
        assert not order_needs_cancel(cancelled)
        assert not order_needs_cancel({"status": "FILLED"})
        assert await executor.store_order_response(a.signal_id, cancelled) == (None, "CANCELLED")
        assert [r["signal_id"] for r in await repo.claim_vst_checks(now_ms=now + 120_000)] == [uncertain.signal_id]
        saved = await repo.get_vst_order(a.signal_id)
        assert saved["order_id"] == "1804500833554730456"
        assert json.loads(saved["completion_json"]) == cancelled
        assert not await repo.reserve_vst_order(a.signal_id, "different", "BTC-USDT")
        await repo.close()

    asyncio.run(check())
