"""Single-loop EdgeHunter v2 service orchestration (market analytics only)."""

from __future__ import annotations

import asyncio
import logging
import os
import re
import signal
import time
from pathlib import Path
from typing import Any, Optional
from decimal import Decimal

os.environ.setdefault("POLARS_MAX_THREADS", "2")
os.environ.setdefault("_RJEM_MALLOC_CONF", "dirty_decay_ms:500,muzzy_decay_ms:0")

import uvicorn

from data.market_feed import MarketFeed
from data.external_feeds import DEFAULT_MACRO_ENDPOINTS, ExternalFeeds, MacroFeed
from config import TOPICS, load_runtime_config
from core.types import SignalPlan
from delivery.card_renderer import CardRenderer
from delivery.tg_bot import TelegramBot
from engine.liq_map import LiquidationMapEngine, cex_input_from_oi_history
from engine.pump_dump import PumpDumpEngine, evaluate_outcome_horizon
from execution.bingx_vst import BingXVSTDemoExecutor, VST_BASE_URL, VSTCancelError
from execution.signal_book import SignalBook, signal_replay_window
from soak import _analyze
from storage.parquet_recorder import ParquetRecorder
from storage.sqlite_repo import DEFAULT_DB_PATH, SQLiteRepo
from strategies.diagnostics import StrategyRejectDiagnostics
from screener.grid_dca import GridDcaScreener, ScreenerConfig

logger = logging.getLogger(__name__)


class EdgeHunterApp:
    def __init__(self, *, db_path: str | Path = DEFAULT_DB_PATH, parquet_path: str | Path = "data/parquet",
                 host: str = "127.0.0.1", port: int = 8765, top_n: int = 70) -> None:
        self.db_path, self.parquet_path = Path(db_path), Path(parquet_path)
        self.host, self.port, self.top_n = host, port, top_n
        self.settings = load_runtime_config()
        self.repo = SQLiteRepo(self.db_path)
        self.recorder = ParquetRecorder(self.parquet_path, batch_size=35_000, queue_size=60_000, flush_interval=900.0)
        self.external_feeds = ExternalFeeds(macro=MacroFeed(self.settings.macro_endpoints or None))
        self.external_snapshot: Any = None
        self.reject_diagnostics = StrategyRejectDiagnostics()
        self.feed: Optional[MarketFeed] = None
        self.bot: Optional[TelegramBot] = None
        self.demo_executor = BingXVSTDemoExecutor(
            base_url=VST_BASE_URL,
            api_key=self.settings.bingx_api_key,
            secret=self.settings.bingx_api_secret,
            dry_run=self.settings.bingx_dry_run,
            repository=self.repo,
        )
        self._bingx_authenticated = False
        self.integrations: dict[str, Any] = {}
        self.renderer = CardRenderer(workers=2)
        self.web_app: Any = None
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task[Any]] = []
        self._last_candle: dict[tuple[str, str], int] = {}
        self._last_flow: dict[str, int] = {}
        self._last_analyzed = 0.0
        self.server: Any = None
        self._shutdown_complete = False
        self._runtime_errors: dict[str, int] = {}
        self._history_ready = asyncio.Event()
        self._archive_writer_failed = False
        self.grid_dca_screener: Optional[GridDcaScreener] = None
        self.pump_dump_engine = PumpDumpEngine()

    def _record_error(self, source: str, exc: Exception, *, symbol: str = "—",
                      as_of_ms: int | None = None, signal_id: str = "—") -> None:
        self._runtime_errors[source] = self._runtime_errors.get(source, 0) + 1
        message = str(exc)
        for secret in (self.demo_executor.api_key, self.demo_executor.secret,
                       self.settings.screener_write_token, self.settings.telegram_token):
            if secret:
                message = message.replace(secret, "<redacted>")
        message = re.sub(r"https?://[^\s]+", "<url>", message)
        message = re.sub(r"(?i)(signature|api[_-]?key|token|secret)=[^&\s]+", r"\1=<redacted>", message)
        logger.error("v2 stage=%s symbol=%s as_of_ms=%s signal=%s %s: %s", source, symbol,
                     as_of_ms, signal_id, type(exc).__name__, " ".join(message.split())[:500])

    async def run(self) -> None:
        await self.repo.initialize()
        await self.recorder.start()
        await self._prepare_bingx()
        self.feed = MarketFeed(top_n=self.top_n)
        await self.feed.__aenter__()
        self.external_feeds.hyperliquid.transport = self.feed.transport
        await self.external_feeds.__aenter__()
        await self._persist_asset_metadata()
        self.bot = self._make_telegram()
        from delivery.web_api import create_app
        self._refresh_integration_status()
        web = create_app(db_path=self.db_path, feed=self.feed, external_snapshot=self.external_snapshot,
                         initialize_db=False, reject_diagnostics=self.reject_diagnostics,
                         runtime_errors=self._runtime_errors, integrations=self.integrations,
                         screener_write_token=self.settings.screener_write_token,
                         screener_snapshot_max_age_ms=2 * self.settings.grid_dca_interval_minutes * 60_000,
                         pump_dump_engine=self.pump_dump_engine)
        self.web_app = web
        config = uvicorn.Config(web, host=self.host, port=self.port, log_level=os.getenv("EDGEHUNTER_LOG_LEVEL", "info"))
        self.server = uvicorn.Server(config)
        prime_task = asyncio.create_task(self._prime_history(), name="v2-history-prime")
        self._tasks = [
            asyncio.create_task(self.server.serve(), name="v2-web"),
            asyncio.create_task(self.feed.run(), name="v2-binance-streams"),
            prime_task,
            asyncio.create_task(self._seed_parquet(), name="v2-parquet-seed"),
            asyncio.create_task(self._data_pipeline(), name="v2-data-pipeline"),
            asyncio.create_task(self._signal_lifecycle_loop(), name="v2-signal-lifecycle"),
            asyncio.create_task(self._reconcile_vst_orders(), name="v2-vst-reconciliation"),
            asyncio.create_task(self._external_refresh_loop(), name="v2-external-feeds"),
        ]
        if self.bot is not None:
            self._tasks.append(asyncio.create_task(self.bot.run(), name="v2-telegram"))
        if self.settings.grid_dca_enabled:
            self.grid_dca_screener = GridDcaScreener(
                config=ScreenerConfig(
                    min_volume_24h_usdt=Decimal(str(self.settings.grid_dca_min_volume_usdt)),
                    max_spread_pct=Decimal(str(self.settings.grid_dca_max_spread_pct)),
                    history_hours=self.settings.grid_dca_history_hours,
                    max_symbols_per_cycle=self.settings.grid_dca_max_symbols_per_cycle,
                    http_concurrency=self.settings.grid_dca_http_concurrency,
                    requests_per_minute_binance=self.settings.grid_dca_requests_per_minute_binance,
                    requests_per_minute_bingx=self.settings.grid_dca_requests_per_minute_bingx,
                    dca_base_order_usdt=Decimal(str(self.settings.grid_dca_base_order_usdt)),
                ),
                interval_minutes=self.settings.grid_dca_interval_minutes,
                feed=self.feed, repository=self.repo, telegram_bot=self.bot,
                on_error=self._record_error,
            )
            self._tasks.append(asyncio.create_task(
                self._grid_dca_after_history(), name="v2-grid-dca-screener",
            ))
        await self._stop.wait()
        await self.shutdown()

    def request_stop(self) -> None:
        self._stop.set()
        if self.server is not None:
            self.server.should_exit = True

    async def shutdown(self) -> None:
        if self._shutdown_complete:
            return
        self._shutdown_complete = True
        self._stop.set()
        if self.server is not None:
            self.server.should_exit = True
        if self.grid_dca_screener is not None:
            self.grid_dca_screener.stop()
        if self.feed is not None:
            await self.feed.stop()
        if self.bot is not None:
            await self.bot.close()
        pending = [task for task in self._tasks if not task.done()]
        if pending:
            _, pending_set = await asyncio.wait(pending, timeout=4.0)
            for task in pending_set:
                task.cancel()
            if pending_set:
                await asyncio.wait(pending_set, timeout=0.5)
        for task in self._tasks:
            if task.done() and not task.cancelled():
                try:
                    error = task.exception()
                except asyncio.CancelledError:
                    error = None
                if error is not None:
                    self._record_error(f"task:{task.get_name()}", error)
        self._tasks.clear()
        await self.external_feeds.__aexit__(None, None, None)
        if self.feed is not None:
            await self.feed.__aexit__(None, None, None)
            self.feed = None
        try:
            await asyncio.wait_for(self.recorder.close(), timeout=20.0)
        except TimeoutError:
            self._record_error("parquet_close_timeout", TimeoutError("Parquet flush and close exceeded 20 seconds"))
        except Exception as exc:
            self._record_error("parquet_close", exc)
        try:
            await asyncio.wait_for(self.repo.close(), timeout=0.5)
        except TimeoutError:
            self._record_error("sqlite_close_timeout", TimeoutError("SQLite close exceeded 0.5 seconds"))
        await self.renderer.close()

    async def _grid_dca_after_history(self) -> None:
        if self.grid_dca_screener is None:
            return
        await asyncio.sleep(12)
        if self._stop.is_set():
            return
        logger.info("Grid/DCA screener starting first cycle after 12-second startup delay")
        await self.grid_dca_screener.run()

    async def _seed_parquet(self) -> None:
        assert self.feed is not None
        await self._history_ready.wait()
        seed_as_of = time.time_ns() // 1_000_000
        for symbol in self.feed.symbols:
            for timeframe in ("1m", "5m", "15m", "1h", "4h", "1d", "1w"):
                rows = self.feed.store.candles(symbol, timeframe, as_of_ms=seed_as_of)
                if rows:
                    await self.recorder.record_candles(symbol, timeframe, rows)
            flows = self.feed.store.flow_points(symbol, as_of_ms=seed_as_of)
            if flows:
                await self.recorder.record_flow_points(symbol, flows)

    async def _prime_history(self) -> None:
        assert self.feed is not None
        while not self._stop.is_set():
            try:
                await self.feed.prime_history()
            except Exception as exc:
                self._record_error("history_prime", exc)
                await asyncio.sleep(15)
            else:
                self._history_ready.set()
                logger.info("Initial market history ready; strategy evaluations enabled")
                return

    async def _signal_lifecycle_loop(self) -> None:
        assert self.feed is not None
        book = SignalBook(self.repo)
        while not self._stop.is_set():
            try:
                now_ms = time.time_ns() // 1_000_000
                for row in await self.repo.active_signals():
                    try:
                        start, end = signal_replay_window(row, now_ms)
                        window = await self.feed.signal_candles(row["symbol"], start_ms=start, end_ms=end)
                        if window.recovered:
                            try:
                                await self.recorder.record_candles(row["symbol"], "1m", window.recovered)
                            except Exception as exc:
                                self._record_error("signal_backfill_archive", exc, symbol=row["symbol"],
                                                   as_of_ms=now_ms, signal_id=row["signal_id"])
                        await book.replay_active(row, window.candles, as_of_ms=now_ms)
                    except Exception as exc:
                        self._record_error("signal_lifecycle", exc, symbol=row["symbol"],
                                           as_of_ms=now_ms, signal_id=row["signal_id"])
            except Exception as exc:
                self._record_error("signal_lifecycle_scan", exc)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=15.0)
            except TimeoutError:
                pass

    async def _reconcile_vst_orders(self) -> None:
        if self.demo_executor.dry_run:
            return
        while not self._stop.is_set():
            try:
                for row in await self.repo.claim_vst_checks(now_ms=time.time_ns() // 1_000_000):
                    try:
                        await self.demo_executor.reconcile_order(row)
                    except Exception as exc:
                        source = "vst_cancel" if isinstance(exc, VSTCancelError) else "vst_reconcile"
                        self._record_error(source, exc, symbol=row["exchange_symbol"], signal_id=row["signal_id"])
            except Exception as exc:
                self._record_error("vst_reconcile_scan", exc)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=15.0)
            except TimeoutError:
                pass

    async def _archive_market_updates(self, now_ms: int) -> None:
        assert self.feed is not None
        for symbol in self.feed.symbols:
            for timeframe in ("1m", "5m", "15m", "1h", "4h", "1d", "1w"):
                candle = self.feed.store.latest_candle(symbol, timeframe, as_of_ms=now_ms)
                if candle is None:
                    continue
                key = (symbol, timeframe)
                last = self._last_candle.get(key, -1)
                if candle.ts_ms > last:
                    await self.recorder.record_candle(symbol, timeframe, candle)
                    self._last_candle[key] = candle.ts_ms
            latest = self.feed.store.latest_archival_flow(symbol, as_of_ms=now_ms)
            if latest is not None and latest.ts_ms > self._last_flow.get(symbol, -1):
                await self.recorder.record_flow(symbol, latest)
                self._last_flow[symbol] = latest.ts_ms

    async def _data_pipeline(self) -> None:
        assert self.feed is not None
        executor = self.demo_executor
        signal_book = SignalBook(self.repo)
        while not self._stop.is_set():
            now_ms = time.time_ns() // 1_000_000
            if not self._archive_writer_failed:
                try:
                    await self._archive_market_updates(now_ms)
                except Exception as exc:
                    self._archive_writer_failed = True
                    self._record_error("parquet_writer", exc, as_of_ms=now_ms)
            if self._history_ready.is_set() and time.monotonic() - self._last_analyzed >= 60:
                self._last_analyzed = time.monotonic()
                for symbol in self.feed.symbols:
                    demo_plans: list[SignalPlan] = []
                    try:
                        snapshot = self.feed.store.build_snapshot(symbol, as_of_ms=now_ms)
                        result = await _analyze(snapshot, self.feed, self.external_snapshot,
                            signal_book, None, self.repo, summary_only=True, demo_plans=demo_plans)
                        strategy_counts = result.get("strategy_results_by_strategy", {})
                        if not strategy_counts:
                            strategy_counts = {
                                strategy: {"NO_ZONES": 1}
                                for strategy in ("SFP_REVERSAL", "TREND_BREAKOUT",
                                                 "ABSORPTION_BOUNCE", "PATTERN_EXPANSION")
                            }
                        self.reject_diagnostics.record(
                            snapshot.as_of_ms, strategy_counts,
                            result.get("degraded_fields_by_strategy", {}),
                        )
                    except Exception as exc:
                        self._record_error("strategy_evaluation", exc, symbol=symbol, as_of_ms=now_ms)
                        continue
                    for plan in demo_plans:
                        try:
                            await executor.execute(plan)
                        except Exception as exc:
                            self._record_error("vst_submit", exc, symbol=symbol, as_of_ms=now_ms,
                                               signal_id=plan.signal_id)
                    try:
                        flows = self.feed.store.flow_points(symbol, as_of_ms=now_ms)
                        liqs = self.feed.store.liquidation_points(symbol, as_of_ms=now_ms)
                        derivs = self.feed.store.derivatives(symbol, as_of_ms=now_ms)
                        pd_sig = self.pump_dump_engine.evaluate(snapshot, flows, liqs, derivatives=derivs)
                        if pd_sig is not None:
                            await self.repo.record_pump_dump_signal(pd_sig)
                            if self.bot is not None:
                                f8 = f"{pd_sig.funding_8h_norm * 100:.3f}%" if pd_sig.funding_8h_norm is not None else "—"
                                oi15 = f"{pd_sig.oi_chg_15m:+.2f}%" if pd_sig.oi_chg_15m is not None else "—"
                                msg = (
                                    f"<b>{pd_sig.symbol} · {pd_sig.signal_type}</b> ({pd_sig.direction})\n"
                                    f"Entry: {pd_sig.entry_price:.6g} · SL: {pd_sig.sl_price:.6g} · TP1: {pd_sig.tp1_price:.6g} · TP2: {pd_sig.tp2_price:.6g} (R:R {pd_sig.rr_net:.2f})\n"
                                    f"Памп: {pd_sig.pump_pct_from_base:+.1f}% · RVOL: {pd_sig.rvol_15m:.2f} · ΔOI 15m: {oi15} · F8h: {f8}\n"
                                    f"Score: {pd_sig.soft_score} · Win: {pd_sig.funding_window_tag}"
                                )
                                await self.bot.send(msg, topic="Паттерны")
                    except Exception as exc:
                        self._record_error("pump_dump_eval", exc)
                    await asyncio.sleep(0.01)
                try:
                    await self._evaluate_pump_dump_outcomes(now_ms)
                except Exception as exc:
                    self._record_error("pump_dump_outcomes", exc)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=2.0)
            except TimeoutError:
                pass

    async def _refresh_external(self) -> None:
        try:
            self.external_snapshot = await self.external_feeds.fetch()
        except Exception as exc:
            self._record_error("external_feed_refresh", exc)
        if self.web_app is not None:
            self.web_app.state.external_snapshot = self.external_snapshot
        self._refresh_integration_status()

    async def _evaluate_pump_dump_outcomes(self, now_ms: int) -> None:
        assert self.feed is not None
        horizons = (("15m", 15 * 60_000), ("1h", 3600_000), ("4h", 4 * 3600_000), ("24h", 24 * 3600_000))
        pending = await self.repo.pending_pump_dump_signals(since_ms=now_ms - 26 * 3600_000)
        for row in pending:
            done = set((row.get("done_horizons") or "").split(","))
            ts_ms = int(row["ts_ms"])
            candles_1m = self.feed.store.candles(row["symbol"], "1m", as_of_ms=now_ms)
            if not candles_1m:
                continue
            for label, h_ms in horizons:
                if label in done or now_ms < ts_ms + h_ms + 120_000:
                    continue
                outcome = evaluate_outcome_horizon(
                    direction=row["direction"],
                    entry_price=float(row["price_last"]),
                    candles_1m=candles_1m,
                    ts_ms=ts_ms,
                    horizon_ms=h_ms,
                    spread_bps=row.get("spread_bps"),
                    lvi_bid=row.get("lvi_bid"),
                    funding_window_tag=row.get("funding_window_tag") or "NORMAL",
                )
                if outcome is None:
                    continue
                mfe, mae, ret, tag = outcome
                await self.repo.record_pump_dump_outcome(
                    row["signal_id"], label, now_ms, float(row["price_last"]), mfe, mae, ret, tag,
                )

    async def _persist_asset_metadata(self) -> None:
        assert self.feed is not None
        for symbol in self.feed.symbols:
            metadata = self.feed.store.asset_metadata(symbol)
            if metadata is None:
                continue
            await self.repo.upsert_asset_meta(
                symbol, tick_size=metadata.tick_size, step_size=metadata.step_size,
                min_notional=metadata.min_notional, adv_24h=metadata.adv_24h,
                updated_at_ms=metadata.updated_at_ms,
                has_spot_market=metadata.has_spot_market,
            )

    async def _prepare_bingx(self) -> None:
        if not self.demo_executor.dry_run:
            try:
                self._bingx_authenticated = await self.demo_executor.verify_account()
                if not self._bingx_authenticated:
                    raise RuntimeError("VST balance verification unavailable")
            except Exception as exc:
                self.demo_executor.dry_run = True
                self._record_error("bingx_vst_auth", exc)
        self._refresh_integration_status()

    async def _evaluate_pump_dump_outcomes(self, now_ms: int) -> None:
        assert self.feed is not None
        horizons = (("15m", 15 * 60_000), ("1h", 3600_000), ("4h", 4 * 3600_000), ("24h", 24 * 3600_000))
        pending = await self.repo.pending_pump_dump_signals(since_ms=now_ms - 26 * 3600_000)
        for row in pending:
            done = set((row.get("done_horizons") or "").split(","))
            ts_ms = int(row["ts_ms"])
            candles_1m = self.feed.store.candles(row["symbol"], "1m", as_of_ms=now_ms)
            if not candles_1m:
                continue
            for label, h_ms in horizons:
                if label in done or now_ms < ts_ms + h_ms + 120_000:
                    continue
                outcome = evaluate_outcome_horizon(
                    direction=row["direction"],
                    entry_price=float(row["price_last"]),
                    candles_1m=candles_1m,
                    ts_ms=ts_ms,
                    horizon_ms=h_ms,
                    spread_bps=row.get("spread_bps"),
                    lvi_bid=row.get("lvi_bid"),
                    funding_window_tag=row.get("funding_window_tag") or "NORMAL",
                )
                if outcome is None:
                    continue
                mfe, mae, ret, tag = outcome
                await self.repo.record_pump_dump_outcome(
                    row["signal_id"], label, now_ms, float(row["price_last"]), mfe, mae, ret, tag,
                )

    def _refresh_integration_status(self) -> None:
        macro = getattr(self.external_snapshot, "macro", {}) or {}
        available_macro = [key for key, value in macro.items() if value is not None]
        topics_missing = [topic for topic in TOPICS if topic not in self.settings.telegram_topic_ids]
        hl = self.external_feeds.hyperliquid
        self.integrations.update({
            "telegram": {
                "enabled": self.bot is not None,
                "token_present": bool(self.settings.telegram_token),
                "chat_id_present": bool(self.settings.telegram_chat_id),
                "topics_configured": len(self.settings.telegram_topic_ids),
                "topics_missing": topics_missing,
                "topics_fallback": {topic: "main_chat_without_thread_id" for topic in topics_missing},
                "warning": ("Топики без message_thread_id отправляются в основной чат" if topics_missing
                            else None),
                "poll_errors": self.bot.poll_errors if self.bot is not None else 0,
                "last_success_ms": self.bot.last_success_ms if self.bot is not None else None,
            },
            "bingx_vst": {
                "enabled": not self.demo_executor.dry_run,
                "dry_run": self.demo_executor.dry_run,
                "endpoint": VST_BASE_URL,
                "credentials_present": bool(self.settings.bingx_api_key and self.settings.bingx_api_secret),
                "authenticated": self._bingx_authenticated,
            },
            "macro": {
                "configured_sources": list(DEFAULT_MACRO_ENDPOINTS),
                "available_metrics": available_macro,
                "unavailable_metrics": [key for key in DEFAULT_MACRO_ENDPOINTS if key not in available_macro],
                "feed_errors": self.external_feeds.macro.error_count,
                "errors_by_source": dict(self.external_feeds.macro.errors_by_source),
                "last_error_by_source": dict(self.external_feeds.macro.last_error_by_source),
            },
            "hyperliquid": {
                "configured_wallets": len(hl.wallets),
                "batch_size": hl.wallet_batch_size,
                "last_batch_successful_wallets": hl.last_batch_successful_wallets,
                "last_batch_failed_wallets": hl.last_batch_failed_wallets,
                "positions_in_snapshot": hl.last_batch_positions,
                "public_info_available": getattr(self.external_snapshot, "hyperliquid_public_info", None),
                "errors_by_reason": dict(hl.errors_by_reason),
            },
        })

    async def _external_refresh_loop(self) -> None:
        while not self._stop.is_set():
            await self._refresh_external()
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=300)
            except TimeoutError:
                pass

    def _make_telegram(self) -> Optional[TelegramBot]:
        token = self.settings.telegram_token
        chat_id = self.settings.telegram_chat_id
        if not token or not chat_id:
            return None
        assert self.feed is not None

        async def coin4h(symbol: str) -> tuple[bytes, str]:
            snap = await self.feed.on_demand_rest(symbol)
            card = await self.renderer.render("coin4h", {"symbol": snap.symbol,
                "price": [bar.close for bar in (snap.candles_4h or ())[-120:]],
                "zones": [], "cost_pct": None, "next": "Срез построен по закрытым 4h свечам"})
            return card.png, f"Разбор {snap.symbol} · цена {snap.price if snap.price is not None else '—'}"

        async def liq(symbol: str) -> dict[str, Any]:
            snap = await self.feed.on_demand_rest(symbol)
            flows = self.feed.store.flow_points(symbol, as_of_ms=snap.as_of_ms)
            cex = cex_input_from_oi_history(
                flows, reference_price=snap.price, as_of_ms=snap.as_of_ms,
                price_history=snap.candles_1m or (), price_bar_ms=60_000,
            )
            result = LiquidationMapEngine().build(as_of_ms=snap.as_of_ms, reference_price=snap.price,
                hyperliquid_positions=getattr(self.external_snapshot, "hyperliquid_positions", None),
                cex=cex, tick_size=snap.tick_size, atr_1h=snap.atr_1h, symbol=snap.symbol)
            return {"symbol": symbol, "top_magnet": result.top_magnet.price if result.top_magnet else None,
                    "bottom_magnet": result.bottom_magnet.price if result.bottom_magnet else None,
                    "cascade_threshold": result.cascade_threshold}

        return TelegramBot(token=token, chat_id=chat_id,
                           topic_ids=self.settings.telegram_topic_ids,
                           repository=self.repo, command_handlers={"coin4h": coin4h, "liq": liq})


async def _run() -> None:
    service = EdgeHunterApp(
        db_path=os.getenv("EDGEHUNTER_V2_DB", str(DEFAULT_DB_PATH)),
        parquet_path=os.getenv("EDGEHUNTER_PARQUET_DIR", "data/parquet"),
        host="127.0.0.1", port=int(os.getenv("EDGEHUNTER_V2_PORT", "8765")),
        top_n=int(os.getenv("EDGEHUNTER_V2_TOP_N", "70")),
    )
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, service.request_stop)
    try:
        await service.run()
    finally:
        await service.shutdown()


def main() -> None:
    logging.basicConfig(level=os.getenv("EDGEHUNTER_LOG_LEVEL", "info").upper())
    try:
        import uvloop
        uvloop.install()
    except ImportError:
        pass
    asyncio.run(_run())


if __name__ == "__main__":
    main()
