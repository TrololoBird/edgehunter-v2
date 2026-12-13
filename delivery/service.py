"""Run the delivery process against journal and projection data only."""

import asyncio
import base64
import contextlib
import json
import logging
import signal
import time
from collections.abc import Awaitable, Callable
from typing import Any
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from html import escape

import uvicorn

from config import load_runtime_config
from core.types import Candle, MarketSnapshot, StructureLevel, Zone
from data.feed_values import now_ms as _shared_now_ms, set_clock_offset_ms
from delivery.card_renderer import CardRenderer
from delivery.course_card import course_delivery_metadata, hide_course_followup, render_course_card, render_trade_event_reply
from engine.course_structure import closed_series
from engine.liq_map import stop_liquidation_magnet
from engine.sd_notify import sd_notify, watchdog_loop
from delivery.outbox import dispatch_outbox
from delivery.runtime_view import _rollup_from_1m, read_snapshot, recent_snapshot_cutoff
from delivery.tg_bot import TelegramBot
from delivery.web_api import ReadOnlySQLitePool, _fetch_binance_klines, _normalize_symbol, create_app
from snapshot.history_provider import CandleHistoryProvider
from snapshot.store import TIMEFRAME_MS
from storage.sqlite_repo import SQLiteRepo

logger = logging.getLogger(__name__)


class TelegramDelivery:
    def __init__(self, repo, pool, history, bot, renderer, *, runtime_config=None):
        self.repo, self.pool, self.history = repo, pool, history
        self.bot, self.renderer = bot, renderer
        self.runtime_config = runtime_config
        self.render_slots = asyncio.Semaphore(4)
        bot.command_handlers.update({"coin4h": self.coin4h, "liq": self.liquidations})

    async def _render(self, template, payload):
        async with asyncio.timeout(8.0):
            async with self.render_slots:
                return (await self.renderer.render(template, payload)).png

    async def coin4h(self, symbol):
        symbol = _normalize_symbol(symbol)
        coin = await read_snapshot(self.pool, "coin", symbol)
        if coin is None:
            return f"Срез {symbol} пока недоступен"
        bars = await asyncio.to_thread(self.history.candles, symbol, "4h",
                                       as_of_ms=coin["as_of_ms"], max_items=100)
        caption = f"Разбор {symbol} · {coin['price']}"
        try:
            png = await self._render("coin4h", {
                "symbol": symbol, "candles": bars,
                "zones": self._zones(coin),
            })
        except Exception as exc:
            logger.info("4h card unavailable, sending caption: %s", type(exc).__name__)
            return caption
        return png, caption

    async def liquidations(self, symbol):
        symbol = _normalize_symbol(symbol)
        coin = await read_snapshot(self.pool, "coin", symbol)
        if coin is None:
            return f"Срез {symbol} пока недоступен"
        levels = coin["liquidation"]
        return f"{symbol} · верхний магнит {levels.get('top_magnet')} · нижний {levels.get('bottom_magnet')}"

    async def _sync_clock_from_health(self):
        health = await read_snapshot(self.pool, "system", "health")
        if health is not None:
            offset = health.get("clock_offset_ms")
            if offset is None:
                offset = (health.get("market_coverage") or {}).get("clock_offset_ms")
            set_clock_offset_ms(offset)

    async def publish_signals(self):
        retry_after = {}
        while True:
            await self._sync_clock_from_health()
            stamp = _shared_now_ms()
            projections = await self.pool.fetch_all("""
                SELECT snapshot_key,payload_json FROM runtime_snapshots
                WHERE kind='coin' AND as_of_ms>=?
                    AND json_extract(payload_json,'$.coin_state.data_complete')=1
            """, (recent_snapshot_cutoff(stamp),))
            ready = {row["snapshot_key"]: json.loads(row["payload_json"]) for row in projections}
            retry_after = {sid: deadline for sid, deadline in retry_after.items() if deadline > stamp}
            for row in await self.repo.unpublished_pending_signals(
                stamp - 600_000, eligible_symbols=tuple(ready), exclude_signal_ids=tuple(retry_after),
            ):
                try:
                    await self._publish(row, ready[row["symbol"]], stamp)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    retry_after[row["signal_id"]] = stamp + 15_000
                    logger.warning("Signal publication failed: %s", type(exc).__name__)
            await asyncio.sleep(5)

    @staticmethod
    def _zones(coin):
        return [Zone(**{**zone, "structure": StructureLevel(**zone["structure"])})
                for zone in coin["zones"] if zone.get("is_active") and zone.get("structure")]

    @staticmethod
    def _merge_closed_candles(base: list[Candle], rolled: list[dict], width: int, as_of_ms: int) -> list[Candle]:
        by_ts = {bar.ts_ms: bar for bar in base if bar.ts_ms + width <= as_of_ms}
        for row in rolled:
            ts_ms = int(row["ts_ms"])
            if ts_ms not in by_ts and ts_ms + width <= as_of_ms:
                by_ts[ts_ms] = Candle(**row)
        return [by_ts[ts] for ts in sorted(by_ts)][-100:]

    async def _load_card_snapshot(self, symbol: str, tf: str, coin: dict) -> MarketSnapshot:
        as_of_ms = int(coin["as_of_ms"])
        width = TIMEFRAME_MS[tf]
        bars = await asyncio.to_thread(self.history.candles, symbol, tf, as_of_ms=as_of_ms, max_items=100)
        snapshot = MarketSnapshot(symbol, as_of_ms, price=coin["price"], tick_size=coin["tick_size"])
        snapshot = replace(snapshot, **{f"candles_{tf}": bars})
        if closed_series(snapshot, tf, lookback=90):
            return snapshot
        start_ms = (bars[-1].ts_ms + width) if bars else (as_of_ms - 100 * width)
        rolled = await asyncio.to_thread(_rollup_from_1m, self.history, symbol, tf, start_ms, as_of_ms)
        if rolled:
            bars = self._merge_closed_candles(bars, rolled, width, as_of_ms)
            snapshot = replace(snapshot, **{f"candles_{tf}": bars})
            if closed_series(snapshot, tf, lookback=90):
                return snapshot
        # Parquet flushes lag newly closed 1h/4h bars by seconds right at bar close or restart.
        await asyncio.sleep(1.5)
        retried = await asyncio.to_thread(self.history.candles, symbol, tf, as_of_ms=as_of_ms, max_items=100)
        snapshot = replace(snapshot, **{f"candles_{tf}": retried or bars})
        if closed_series(snapshot, tf, lookback=90):
            return snapshot
        fetched = await _fetch_binance_klines(symbol, tf, limit=100)
        if fetched:
            bars = self._merge_closed_candles(retried or bars, fetched, width, as_of_ms)
            snapshot = replace(snapshot, **{f"candles_{tf}": bars})
        return snapshot

    async def _publish(self, row, coin, stamp):
        symbol, setup = row["symbol"], row["setup"]
        tf = setup["structure_tf"]
        snapshot = await self._load_card_snapshot(symbol, tf, coin)
        try:
            zones = self._zones(coin)
            photo = await self._render("course_plan", {
                "snapshot": snapshot, "plan": row, "zone_bounds": setup.get("zone_bounds"), "structures": zones,
            })
        except Exception as exc:
            logger.info("Card unavailable (%s): %s", type(exc).__name__, exc)
            photo = None
        latest = await self.repo.get_signal(row["signal_id"])
        if latest is None or latest["state"] not in {"PENDING", "IN_TRADE"} or latest["tg_root_msg_id"]:
            return
        latest["setup"] = json.loads(latest["setup_json"] or "{}")
        anomalies = await self.repo.recent_card_anomalies(symbol, stamp)
        magnet = (coin.get("stop_liquidation_magnets") or {}).get(latest["signal_id"])
        if magnet is None:
            magnet = stop_liquidation_magnet(latest["direction"], latest["sl_price"],
                                             latest["setup"].get("structure_atr"),
                                             (coin.get("liquidation") or {}).get("bins", ()))
        vst_risk = self.runtime_config.bingx_vst_risk_usdt if self.runtime_config is not None else None
        text = render_course_card(latest, anomalies=anomalies, tick_size=coin["tick_size"],
                                  market_price=coin["price"], stop_magnet=magnet,
                                  vst_risk_usdt=vst_risk,
                                  vst_mode=self.runtime_config.vst_mode if self.runtime_config else None,
                                  course_metadata=course_delivery_metadata(latest["setup"]))
        await self.repo.enqueue_delivery({
            "_operation": "course_root", "_delivery_key": f"course:{latest['signal_id']}",
            "signal_id": latest["signal_id"], "text": text,
            "photo": base64.b64encode(photo).decode("ascii") if photo else None,
        })

    async def macro_reminders(self):
        local = timezone(timedelta(hours=3))
        while True:
            await self._sync_clock_from_health()
            stamp = _shared_now_ms()
            for row in await self.repo.due_macro_events(stamp + 15 * 60_000, stamp + 20 * 60_000):
                now = _shared_now_ms()
                minutes = (row["ts_ms"] - now) // 60_000
                if minutes < 15:
                    continue
                release = datetime.fromtimestamp(row["ts_ms"] / 1000, tz=local).strftime("%H:%M")
                title = escape(row["event_name"])
                values = " / ".join(escape(str(row[key])) if row[key] is not None else "—"
                                    for key in ("forecast", "previous"))
                await self.repo.enqueue_delivery({
                    "_operation": "macro", "_delivery_key": f"macro:{row['event_id']}",
                    "event_id": row["event_id"],
                    "text": f"💼 Через {minutes} мин ({release} МСК) · {title} · прогноз / пред. {values}",
                    "topic": "Новости и макро / Календарь",
                    "_transport_ttl_ms": max(1, row["ts_ms"] - now),
                })
            await asyncio.sleep(30)

    async def followups(self):
        await self._sync_clock_from_health()
        watermark = await self.repo.get_or_init_followup_watermark(_shared_now_ms())
        while True:
            await self.repo.skip_expired_ambiguous_followups(_shared_now_ms())
            for row in await self.repo.pending_trade_events_for_telegram(watermark):
                siblings = await self.repo.claim_simultaneous_track_close(row)
                claimed_ids = [row["id"], *(s["id"] for s in siblings)]
                if not siblings and not await self.repo.claim_trade_followup(row["id"]):
                    continue
                if hide_course_followup(row):
                    await self.repo.finish_trade_followup(claimed_ids, "SKIPPED_INFO")
                    continue
                try:
                    await self.repo.enqueue_delivery({
                        "_operation": "followup", "_followup_ids": claimed_ids,
                        "chat_id": row["tg_chat_id"], "topic_id": row["tg_topic_id"],
                        "reply_to": row["tg_root_msg_id"], "text": render_trade_event_reply(row, sibling=siblings),
                    })
                except Exception:
                    await self.repo.finish_trade_followup(claimed_ids, "AMBIGUOUS_VERIFY")
                    raise
            await asyncio.sleep(1)


async def serve_with_workers(
    serve: Callable[[], Awaitable[None]],
    workers: dict[str, Callable[[], Awaitable[None]]],
    stop_event: asyncio.Event,
    worker_health: dict[str, dict[str, Any]],
) -> None:
    async def supervise(name, worker):
        state = worker_health.setdefault(name, {})
        delay = 1.0
        loop = asyncio.get_running_loop()
        while not stop_event.is_set():
            started = loop.time()
            state.update(state="running", retry_in_s=None)
            try:
                await worker()
                if stop_event.is_set():
                    return
                error_type = "UnexpectedReturn"
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error_type = type(exc).__name__
            if loop.time() - started >= 60:
                delay = 1.0
            state.update(
                state="degraded", restarts=state.get("restarts", 0) + 1,
                last_error_type=error_type, last_failure_ms=time.time_ns() // 1_000_000,
                retry_in_s=delay,
            )
            logger.warning("Delivery worker %s failed (%s); retrying in %.1fs", name, error_type, delay)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=delay)
            except TimeoutError:
                delay = min(60.0, delay * 2)
        state.update(state="stopped", retry_in_s=None)

    tasks = [asyncio.create_task(supervise(name, worker), name=f"delivery:{name}")
             for name, worker in workers.items()]
    try:
        await serve()
        if not stop_event.is_set():
            raise RuntimeError("Delivery HTTP/WS server returned without a shutdown request")
    finally:
        stop_event.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def serve_delivery(db_path, parquet_path, port):
    settings = load_runtime_config()
    repo = SQLiteRepo(db_path)
    pool = ReadOnlySQLitePool(db_path, size=2)
    renderer = CardRenderer(workers=4)
    app = create_app(db_path=db_path, parquet_dir=parquet_path,
                     initialize_db=False, projections_only=True)
    server = uvicorn.Server(uvicorn.Config(
        app, host="127.0.0.1", port=port,
        ws="websockets",
        ws_max_queue=32, ws_max_size=1_048_576,
        ws_ping_interval=20.0, ws_ping_timeout=20.0,
    ))
    server.capture_signals = contextlib.nullcontext  # type: ignore[method-assign]
    loop = asyncio.get_running_loop()
    installed_signals: list[signal.Signals] = []
    stop_event = asyncio.Event()

    def stop():
        stop_event.set()
        server.should_exit = True

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop)
            installed_signals.append(sig)
        except (NotImplementedError, RuntimeError):
            pass
    bot = None
    try:
        await pool.open()
        workers = {"watchdog": lambda: watchdog_loop(stop_event, interval_s=15.0)}
        if settings.telegram_token and settings.telegram_chat_id:
            bot = TelegramBot(token=settings.telegram_token, chat_id=settings.telegram_chat_id,
                              topic_ids=settings.telegram_topic_ids, repository=repo, queue_command_replies=True,
                              send_minute_alerts_to_main=settings.send_minute_alerts_to_main)
            app.state.telegram_poll_errors = lambda: bot.poll_errors if bot.polling_active else None
            delivery = TelegramDelivery(
                repo, pool, CandleHistoryProvider(parquet_path), bot, renderer,
                runtime_config=settings,
            )
            claims_ready = asyncio.Event()

            async def outbox_worker():
                await repo.recover_delivery_claims()
                claims_ready.set()
                await dispatch_outbox(bot, repo, settings, recover_claims=False)

            async def followup_worker():
                await claims_ready.wait()
                await delivery.followups()

            workers.update(telegram_polling=bot.run, signal_publication=delivery.publish_signals,
                           macro_reminders=delivery.macro_reminders, outbox=outbox_worker)
            if settings.telegram_trade_followup_enabled:
                workers["trade_followups"] = followup_worker
        for name in ("telegram_polling", "signal_publication", "macro_reminders", "outbox", "trade_followups", "watchdog"):
            app.state.delivery_workers[name] = {
                "state": "starting" if name in workers else "disabled", "restarts": 0,
            }

        async def notify_when_started():
            while not server.started and not stop_event.is_set():
                await asyncio.sleep(0.05)
            if server.started and not stop_event.is_set():
                sd_notify("READY=1")

        ready_task = asyncio.create_task(notify_when_started())
        try:
            await serve_with_workers(server.serve, workers, stop_event, app.state.delivery_workers)
        finally:
            sd_notify("STOPPING=1")
            ready_task.cancel()
            await asyncio.gather(ready_task, return_exceptions=True)
    finally:
        for sig in installed_signals:
            loop.remove_signal_handler(sig)
        if bot is not None:
            await bot.close()
        await renderer.close()
        await pool.close()
        await repo.close()
