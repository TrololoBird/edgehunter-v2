"""EdgeHunter v2 lean startup coordinator (engine + delivery process split)."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import re
import signal
import time
from collections import Counter, deque
from dataclasses import asdict
from importlib.util import find_spec
from pathlib import Path
from typing import Any, Optional

os.environ.setdefault("POLARS_MAX_THREADS", "2")
os.environ.setdefault("MALLOC_ARENA_MAX", "2")
os.environ.setdefault("_RJEM_MALLOC_CONF", "dirty_decay_ms:500,muzzy_decay_ms:0")

from config import VST_BASE_URL, load_runtime_config
from core.retry_delay import jitter_uniform
from data.external_feeds import DEFAULT_MACRO_ENDPOINTS, ExternalFeeds, MacroFeed
from data.feed_values import now_ms as _exchange_now_ms
from data.market_feed import MarketFeed
from delivery.outbox import TelegramOutbox
from delivery.tg_bot import TelegramBot
from engine.coin_state import CoinStates
from engine.detectors.macro_rebound import MacroReboundEngine
from engine.levels import LevelEngine
from engine.loop_lag import LoopLag
from engine.microstructure import (
    ImpulseWave,
    MinuteAlertConfig,
    PumpDumpConfig,
    PumpDumpEngine,
    SymbolPumpDumpState,
    ZoneWatch,
)
from engine.pipeline_data import DataPipelineMixin
from engine.pipeline_detectors import DetectorPipelineMixin
from engine.pipeline_execution import ExecutionAndHealthMixin
from engine.sd_notify import (
    install_gc_pause_tracker,
    sd_notify,
    setup_nonblocking_logging,
    watchdog_loop,
)
from execution.bingx_vst_executor import BingXVSTClient, OrderIntent
from execution.signal_book import SignalBook
from snapshot.history_provider import CandleHistoryProvider
from storage.course_decision_archive import CourseDecisionArchive
from storage.parquet_recorder import ParquetRecorder
from storage.sqlite_repo import DEFAULT_DB_PATH, SQLiteRepo
from strategies.course import CourseBarDecisions
from strategies.diagnostics import StrategyRejectDiagnostics, pump_rejection_logger

logger = logging.getLogger(__name__)
DEFAULT_PARQUET_DIR = "data/parquet"
MARKET_FEED_NOT_INITIALIZED = "Market feed is not initialized"


class EdgeHunterApp(DataPipelineMixin, DetectorPipelineMixin, ExecutionAndHealthMixin):
    def __init__(self, *, db_path: str | Path = DEFAULT_DB_PATH, parquet_path: str | Path = DEFAULT_PARQUET_DIR,
                 host: str = "127.0.0.1", port: int = 8765, top_n: int = 70,
                 minute_alert_config: MinuteAlertConfig | None = None, mode: str = "engine") -> None:
        self.mode = mode
        self._loop_lag = LoopLag()
        self.minute_alert_config = minute_alert_config or MinuteAlertConfig()
        self.db_path, self.parquet_path = Path(db_path), Path(parquet_path)
        self.host, self.port, self.top_n = host, port, top_n
        self.settings = load_runtime_config()
        self.repo = SQLiteRepo(self.db_path)
        self.coin_states = CoinStates()
        self._course_bar_decisions = CourseBarDecisions()
        self._level_engine = LevelEngine(geometry_cache_size=128)
        self.recorder = ParquetRecorder(
            self.parquet_path, batch_size=35_000, queue_size=60_000, flush_interval=90.0,
            compact_interval_s=600.0 if self.settings.parquet_in_app_compaction else 0.0,
        )
        self.external_feeds = ExternalFeeds(macro=MacroFeed(self.settings.macro_endpoints or None))
        self.external_snapshot: Any = None
        self.reject_diagnostics = StrategyRejectDiagnostics()
        self.course_archive = CourseDecisionArchive(
            self.parquet_path.parent / "course_audit",
            enabled=os.getenv("EDGEHUNTER_COURSE_AUDIT", "") == "1",
        )
        self._gap_slots: dict[str, int] = {}
        self._repair_slots: dict[str, int] = {}
        self._unique_gap_slots: Counter[str] = Counter()
        self._course_global_gaps: Counter[str] = Counter()
        self._hydrated_candle_ts: dict[tuple[str, str], set[int]] = {}
        self.feed: Optional[MarketFeed] = None
        self.bot: Optional[TelegramBot] = None
        self.integrations: dict[str, Any] = {}
        vst_credentials = bool(self.settings.bingx_api_key and self.settings.bingx_api_secret)
        self._course_readiness_skips: dict[str, Counter[str]] = {tf: Counter() for tf in ("15m", "1h", "4h")}
        self._vst_client: BingXVSTClient | None = None
        self._vst_intent_queue: asyncio.Queue[OrderIntent] = asyncio.Queue(maxsize=256)
        self._vst_status = {
            "enabled": self.settings.bingx_vst_enabled and vst_credentials,
            "configured_enabled": self.settings.bingx_vst_enabled,
            "endpoint": VST_BASE_URL, "credentials_present": vst_credentials, "authenticated": False,
            "readonly_only": self.settings.vst_mode != "active", "vst_mode": self.settings.vst_mode, "dry_run": False,
            "submission_enabled": False, "open_positions_at_start": None, "last_reconcile_ms": None,
            "last_sync_ms": None, "open_positions_count": None,
            "last_error": "VST_CREDENTIALS_MISSING" if self.settings.vst_mode == "active" and not vst_credentials else None,
        }
        self.renderer = None
        self.web_app: Any = None
        self._stop = asyncio.Event()
        self._symbol_locks: dict[str, asyncio.Lock] = {}
        self._signal_book = SignalBook(self.repo)
        self._course_settlements: dict[tuple[str, int, int], tuple[float, tuple]] = {}
        self._tasks: list[asyncio.Task[Any]] = []
        self._queued_candle: dict[tuple[str, str], int] = {}
        self._queued_flow: dict[str, int] = {}
        self._process_start_ms = _exchange_now_ms()
        self._historical_paths: dict[tuple[str, int, float, float, float, float], tuple] = {}
        self._last_analyzed = 0.0
        self._last_hot_published = 0.0
        self._priority_hot: dict[str, None] = {}
        self._last_pump_archive_check = None
        self._phase_waiting_oi: dict[str, tuple[int, dict[str, Any], tuple[bool, bool]]] = {}
        self._phase_oi_queued: dict[str, int] = {}
        self._phase_deferred_close: dict[str, int] = {}
        self._breakout_pending = asyncio.Event()
        self._zone_watches: dict[str, dict[str, ZoneWatch]] = {}
        self._terminal_zones: dict[str, set[str]] = {}
        self._zone_alert_acks: dict[tuple[str, str], int] = {}
        self._major_move_acks: dict[tuple[str, str], int] = {}
        self._recent_macro_rebound_ms: dict[str, int] = {}
        self._last_rebound_delivery: dict[str, int] = {}
        self._macro_acks: dict[str, tuple[int, int]] = {}
        self._priority_symbols: dict[str, None] = {}
        self._strategy_pending = asyncio.Event()
        self._vst_pending = asyncio.Event()
        self._hot_warm_queue: asyncio.Queue[str] = asyncio.Queue(maxsize=5_000)
        self._warmup_tasks: dict[str, asyncio.Task[None]] = {}
        self.server: Any = None
        self._shutdown_complete = False
        self._runtime_errors: dict[str, int] = {}
        self._fatal_error: Exception | None = None
        self._history_ready = asyncio.Event()
        self._external_first_refresh = asyncio.Event()
        self.pump_dump_engine = PumpDumpEngine(
            PumpDumpConfig(), rejection_sink=pump_rejection_logger(self.db_path.parent / "pump_dump_rejections.jsonl"),
        )
        self._market_dump_last_batch_ms: int = 0
        self._market_dump_pending = asyncio.Event()
        self.macro_rebound_engine = MacroReboundEngine()
        self._last_macro_rebound_archive_check: Optional[int] = None
        self._last_macro_rebound_outcome_ms: int = 0
        self._signal_archive_until: dict[str, int] = {}
        from engine.watchdog import WatchdogAlertMonitor
        self._watchdog_monitor = WatchdogAlertMonitor(started_at_ms=self._process_start_ms)

    def _record_error(self, source: str, exc: Exception, *, symbol: str = "—",
                      as_of_ms: int | None = None, signal_id: str = "—") -> None:
        self._runtime_errors[source] = self._runtime_errors.get(source, 0) + 1
        message = str(exc)
        for secret in (self.settings.bingx_api_key, self.settings.bingx_api_secret,
                       self.settings.telegram_token):
            if secret:
                message = message.replace(secret, "<redacted>")
        message = re.sub(r"https?://[^\s]+", "<url>", message)
        message = re.sub(r"(?i)(signature|api[_-]?key|token|secret)=[^&\s]+", r"\1=<redacted>", message)
        logger.error("v2 stage=%s symbol=%s as_of_ms=%s signal=%s %s: %s", source, symbol,
                     as_of_ms, signal_id, type(exc).__name__, " ".join(message.split())[:500])

    async def _supervise_task(self, factory, name: str, *, fatal: bool = False,
                              restart_on_return: bool = True) -> None:
        """Keep a live loop alive and surface unrecoverable feed failures to systemd."""
        while not self._stop.is_set():
            try:
                await factory()
                if self._stop.is_set() or not restart_on_return:
                    return
                error = RuntimeError(f"{name} завершился неожиданно")
                self._record_error(name, error)
                if fatal:
                    self._fatal_error = error
                    self.request_stop()
                    return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._record_error(name, exc)
                if fatal:
                    self._fatal_error = exc
                    self.request_stop()
                    return
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=5.0 * jitter_uniform(0.85, 1.15))
            except TimeoutError:
                pass

    def _start_supervised(self, factory, name: str, *, fatal: bool = False,
                          restart_on_return: bool = True) -> asyncio.Task[Any]:
        return asyncio.create_task(
            self._supervise_task(factory, name, fatal=fatal, restart_on_return=restart_on_return),
            name=name,
        )

    async def run(self) -> None:
        await self.repo.initialize()
        from engine.rule_epoch import rule_fingerprint
        fingerprint = await asyncio.to_thread(rule_fingerprint, {
            "course_stop_buffer_fraction": self.settings.course_stop_buffer_fraction,
            "course_adverse_flush_oi_pct": self.settings.course_adverse_flush_oi_pct,
            "pump": self.pump_dump_engine.config.config_hash,
            "risk_usdt": self.settings.bingx_vst_risk_usdt,
            "minute": asdict(self.minute_alert_config),
        })
        since = await self.repo.activate_rules(fingerprint, _exchange_now_ms())
        logger.info("Active rules %s, statistics since %d", fingerprint[:12], since)
        retired_zones = await self.repo.retire_oversized_structural_zones()
        if retired_zones:
            logger.info("Retired %d oversized legacy structures", retired_zones)
        self._followup_watermark_ms = await self.repo.get_or_init_followup_watermark(_exchange_now_ms())
        pruned_db_states = await self.repo.prune_stale_pump_dump_states(
            self.pump_dump_engine.config.config_hash, _exchange_now_ms() - 12 * 3_600_000,
            legacy_config_hash=self.pump_dump_engine.config.legacy_config_hash,
        )
        if pruned_db_states:
            logger.info("Pruned %d stale/mismatched pump_dump_state rows from SQLite on startup", pruned_db_states)
        states, cooldowns = await self.repo.load_pump_dump_state(
            self.pump_dump_engine.config.config_hash, _exchange_now_ms() - 4 * 3_600_000,
            legacy_config_hash=self.pump_dump_engine.config.legacy_config_hash,
        )
        for state in states:
            self.pump_dump_engine.states[state["symbol"]] = SymbolPumpDumpState.from_dict(state)
        for row in cooldowns:
            state = self.pump_dump_engine.get_state(row["symbol"])
            key = row["signal_type"]
            state.cooldowns[key] = max(row["ts_ms"], state.cooldowns.get(key, 0))
        self.recorder.start()
        self.course_archive.start()
        self.feed = MarketFeed(top_n=self.top_n, minute_alert_config=self.minute_alert_config)
        active = await self.repo.active_signals()
        self.feed.trade_touches.set_active_signals((row["symbol"], row["signal_id"]) for row in active)
        self.history = CandleHistoryProvider(self.parquet_path, self.feed.store)
        self.feed.on_recovered_candles = self._archive_recovered_candles
        self.feed.on_binance_oi_update = self._phase_oi_updated
        self.feed.on_phase_close_dropped = self._phase_close_dropped
        await self.feed.__aenter__()
        await self.feed._sync_binance_clock()
        self._process_start_ms = _exchange_now_ms()
        self.external_feeds.hyperliquid.transport = self.feed.transport
        await self.external_feeds.__aenter__()
        await self._persist_asset_metadata()
        now_start_ms = _exchange_now_ms()
        stale_reset = self.pump_dump_engine.prune_stale_states(now_start_ms)
        for sym in stale_reset:
            await self.repo.save_pump_dump_state(
                None, asdict(self.pump_dump_engine.states[sym]),
                self.pump_dump_engine.config.config_hash, delivery_status="NOT_QUEUED",
            )
        if stale_reset:
            logger.info("Reset %d stale pump_dump states (>12h) to NEUTRAL on startup", len(stale_reset))
        for symbol, st in self.pump_dump_engine.states.items():
            if st.phase in {"EXPANSION", "PREP"} and now_start_ms - st.last_bar_ts_ms < 60 * 60_000:
                self.promote_to_core_hot(symbol, reason=f"phase:{st.phase}")
            elif st.phase in {"COMPRESSION", "SHAKEOUT", "DUMP_START"} and now_start_ms - st.last_bar_ts_ms < 60 * 60_000:
                self.promote_to_core_hot(symbol, reason=f"radar_phase:{st.phase}", score=1.0)
        if self.settings.telegram_chat_id and self.settings.telegram_token:
            self.bot = TelegramOutbox(chat_id=self.settings.telegram_chat_id,
                                      topic_ids=self.settings.telegram_topic_ids, repository=self.repo,
                                      send_minute_alerts_to_main=self.settings.send_minute_alerts_to_main)
        self._tasks = [
            self._start_supervised(self._loop_lag.run_with_stall_diagnostics, "v2-loop-lag"),
            self._start_supervised(self._publish_runtime_system, "v2-runtime-system"),
            self._start_supervised(self.feed.run, "v2-binance-streams", fatal=True),
            self._start_supervised(self._prime_history, "v2-history-prime", restart_on_return=False),
            self._start_supervised(self._phase_closes, "v2-phase-closes"),
            self._start_supervised(self._deliver_market_dump_batches, "v2-market-dump-batches", restart_on_return=False),
            self._start_supervised(self._macro_rebound_loop, "v2-macro-rebound"),
            self._start_supervised(self._minute_impulses, "v2-minute-impulses"),
            self._start_supervised(self._watch_breakouts, "v2-breakout-watch"),
            self._start_supervised(self.feed.refresh_hot_alert_oi, "v2-hot-alert-oi"),
            self._start_supervised(self._warm_internal_triggers, "v2-internal-trigger-warm"),
            self._start_supervised(self._pump_radar, "v2-pump-radar"),
            self._start_supervised(self._seed_parquet, "v2-parquet-seed", restart_on_return=False),
            self._start_supervised(self._course_closes, "v2-course-closes"),
            self._start_supervised(self._data_pipeline, "v2-data-pipeline"),
            self._start_supervised(self._archive_loop, "v2-parquet-archive"),
            self._start_supervised(self._signal_lifecycle_loop, "v2-signal-lifecycle"),
            self._start_supervised(self._external_refresh_loop, "v2-external-feeds"),
            self._start_supervised(self._diagnose_outcomes, "v2-outcome-diagnostics"),
        ]
        if self.bot is not None:
            self._tasks.append(self._start_supervised(self._major_moves_loop, "v2-major-moves"))
        self._tasks.append(self._start_supervised(self._vst_snapshot_retention_loop, "v2-vst-snapshot-retention"))
        if self._vst_status["enabled"] and self.settings.vst_mode == "active":
            self._tasks.append(self._start_supervised(self._bingx_vst_loop, "v2-bingx-vst"))
        loop = asyncio.get_running_loop()
        previous_handler = loop.get_exception_handler()

        def handle_loop_exception(active_loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
            exc = context.get("exception")
            msg = str(context.get("message") or "")
            if exc is not None and type(exc).__name__ == "ClientConnectionResetError":
                logger.debug("Suppressed closing transport reset: %s", exc)
                return
            if "pong" in msg.lower() and exc is not None and isinstance(exc, ConnectionError):
                logger.debug("Suppressed closing websocket pong error: %s", exc)
                return
            if previous_handler is not None:
                previous_handler(active_loop, context)
            else:
                active_loop.default_exception_handler(context)

        loop.set_exception_handler(handle_loop_exception)
        install_gc_pause_tracker()
        self._tasks.append(self._start_supervised(
            lambda: watchdog_loop(self._stop, interval_s=15.0), "v2-sd-watchdog",
        ))
        sd_notify("READY=1")
        await self._stop.wait()
        sd_notify("STOPPING=1")
        await self.shutdown()
        if self._fatal_error is not None:
            raise RuntimeError("Критическая фоновая задача остановила сервис") from self._fatal_error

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
        if self.feed is not None:
            try:
                await self.feed.stop()
            except Exception as exc:
                self._record_error("feed_stop", exc)
        if self.bot is not None:
            try:
                await self.bot.close()
            except Exception as exc:
                self._record_error("bot_close", exc)
        await self._drain_tasks_for_shutdown()
        await self._close_engine_resources()

    async def _drain_tasks_for_shutdown(self):
        warmups = tuple(self._warmup_tasks.values())
        for task in warmups:
            task.cancel()
        if warmups:
            await asyncio.gather(*warmups, return_exceptions=True)
        self._warmup_tasks.clear()
        pending = [task for task in self._tasks if not task.done()]
        if pending:
            _, pending_set = await asyncio.wait(pending, timeout=4.0)
            for task in pending_set:
                task.cancel()
            if pending_set:
                await asyncio.wait(pending_set, timeout=0.5)
        for task in self._tasks:
            if task.done() and not task.cancelled():
                error = task.exception()
                if error is not None:
                    self._record_error(f"task:{task.get_name()}", error)
        self._tasks.clear()

    async def _close_engine_resources(self):
        try:
            await self.course_archive.close()
        except TimeoutError as exc:
            self._record_error("course_audit_close", exc)
        try:
            await self.external_feeds.__aexit__(None, None, None)
        except Exception as exc:
            self._record_error("external_feeds_close", exc)
        if self.feed is not None:
            try:
                await self.feed.__aexit__(None, None, None)
            except Exception as exc:
                self._record_error("feed_close", exc)
            finally:
                self.feed = None
        await self._close_parquet_recorder()
        if self.renderer is not None:
            try:
                self.renderer.close()
            except Exception as exc:
                self._record_error("renderer_close", exc)
        try:
            await self.repo.close()
        except Exception as exc:
            self._record_error("repo_close", exc)

    async def _close_parquet_recorder(self):
        try:
            await self.recorder.close(timeout_s=20)
        except TimeoutError:
            self._record_error("parquet_close_timeout", TimeoutError(
                f"Parquet drain exceeded 20s; pending_records={self.recorder.pending_records}"
            ))
        except Exception as exc:
            self._record_error("parquet_close", exc)
            logger.error("Parquet drain aborted; pending_records=%d", self.recorder.pending_records)
        else:
            logger.info("Parquet drain complete; pending_records=%d", self.recorder.pending_records)

    def _symbol_lock(self, symbol):
        return self._symbol_locks.setdefault(symbol, asyncio.Lock())



async def _run(mode: str) -> None:
    if mode == "delivery":
        from delivery.service import serve_delivery

        await serve_delivery(
            os.getenv("EDGEHUNTER_V2_DB", str(DEFAULT_DB_PATH)),
            os.getenv("EDGEHUNTER_PARQUET_DIR", DEFAULT_PARQUET_DIR),
            int(os.getenv("EDGEHUNTER_V2_PORT", "8765")),
        )
        return
    service = EdgeHunterApp(
        mode=mode,
        db_path=os.getenv("EDGEHUNTER_V2_DB", str(DEFAULT_DB_PATH)),
        parquet_path=os.getenv("EDGEHUNTER_PARQUET_DIR", DEFAULT_PARQUET_DIR),
        host="127.0.0.1", port=int(os.getenv("EDGEHUNTER_V2_PORT", "8765")),
        top_n=int(os.getenv("EDGEHUNTER_V2_TOP_N", "70")),
        minute_alert_config=MinuteAlertConfig(
            min_quote_vol_1m_usdt=float(os.getenv("EDGEHUNTER_MINUTE_MIN_QUOTE_1M", "150000")),
            min_quote_vol_1m_spike_usdt=float(os.getenv("EDGEHUNTER_MINUTE_MIN_SPIKE_QUOTE_1M", "250000")),
            min_quote_vol_24h_usdt=float(os.getenv("EDGEHUNTER_MINUTE_MIN_QUOTE_24H", "10000000")),
            min_trades_1m=int(os.getenv("EDGEHUNTER_MINUTE_MIN_TRADES", "80")),
            min_dp1=float(os.getenv("EDGEHUNTER_MINUTE_MIN_DP1", "0.6")),
            min_dp5=float(os.getenv("EDGEHUNTER_MINUTE_MIN_DP5", "1.2")),
            send_raw_volume_spike_to_telegram=os.getenv("SEND_RAW_VOLUME_SPIKE_TO_TELEGRAM", "").lower()
            in {"1", "true", "yes"},
            max_ingest_lag_ms=int(os.getenv("EDGEHUNTER_MINUTE_MAX_INGEST_LAG_MS", "5000")),
        ),
    )
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, service.request_stop)
    try:
        await service.run()
    finally:
        await service.shutdown()


def main() -> None:
    if find_spec("orjson") is not None:
        raise SystemExit("Unsafe orjson is importable; rebuild the EdgeHunter virtual environment")
    log_listener = setup_nonblocking_logging(os.getenv("EDGEHUNTER_LOG_LEVEL", "info"))
    try:
        parser = argparse.ArgumentParser()
        parser.add_argument("--mode", choices=("engine", "delivery"), default="engine")
        mode = parser.parse_args().mode
        try:
            import uvloop
        except ImportError:
            asyncio.run(_run(mode))
        else:
            uvloop.run(_run(mode))
    finally:
        log_listener.stop()


if __name__ == "__main__":
    main()
