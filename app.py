"""Single-loop EdgeHunter v2 service orchestration (market analytics only)."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import math
import os
import re
import signal
import time
from bisect import bisect_right
from collections import Counter, deque
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from html import escape
from importlib.util import find_spec
from pathlib import Path
from statistics import median
from types import SimpleNamespace
from typing import Any, Optional

import meteorjson

os.environ.setdefault("POLARS_MAX_THREADS", "2")
os.environ.setdefault("MALLOC_ARENA_MAX", "2")
os.environ.setdefault("_RJEM_MALLOC_CONF", "dirty_decay_ms:500,muzzy_decay_ms:0")


from config import TOPICS, VST_BASE_URL, load_runtime_config
from core.retry_delay import jitter_uniform
from data.external_feeds import DEFAULT_MACRO_ENDPOINTS, ExternalFeeds, MacroFeed
from data.ccxt_transport import IncompleteTradePagination
from data.feed_values import now_ms as _exchange_now_ms
from data.live_touch_tracker import may_touch_plan, needs_intraminute_order, validated_path
from data.market_feed import MarketFeed, put_drop_oldest
from delivery.course_card import (
    course_delivery_metadata, hide_course_followup, render_course_card, render_trade_event_reply,
    terminal_link, with_market_context,
)
from delivery.outbox import TelegramOutbox, dispatch_outbox
from delivery.minute_card import (
    render_macro_rebound_card,
    render_market_dump_batch,
    render_minute_card,
    render_pump_dump_card,
    render_zone_breakout_batch,
    render_zone_breakout_card,
    zone_breakout_batches,
)
from delivery.tg_bot import MINUTE_ALERT_TOPIC, TelegramBot
from engine.coin_state import CoinStates, build_coin_state
from engine.course_structure import atr14, closed_series, structure_bounds
from engine.detectors.pump_dump import (
    HorizonOutcome, SHADOW_SIGNAL_TYPES, daily_volume_reference, evaluate_outcome_horizon,
    phase_oi_retry_can_replay, pump_round_trip_cost_pct,
)
from engine.detectors.macro_rebound import (
    MACRO_REBOUND_HORIZONS,
    MACRO_REBOUND_SYMBOLS,
    MacroReboundEngine,
    MacroReboundInput,
    rebound_catchup_minutes,
    rebound_catchup_start,
)
from engine.loop_lag import WINDOW_SECONDS, LoopLag
from engine.liq_map import LiquidationMapEngine, _causal_oi_at, cex_input_from_binance_quantity
from engine.sd_notify import (
    freeze_warm_objects,
    gc_pause_max_ms,
    install_gc_pause_tracker,
    malloc_trim,
    read_cgroup_memory_events,
    read_fd_count,
    sd_notify,
    setup_nonblocking_logging,
    watchdog_loop,
)
from engine.market_diagnostics import primary_book_checklist, thin_book_metrics
from engine.microstructure import (
    ALERT_PRIORITY,
    BREAKOUT_WATCH_TFS,
    COURSE_WATCH_KINDS,
    MAJOR_MOVE_THRESHOLDS,
    MINUTE,
    OUTCOME_HORIZONS,
    TERMINAL_ZONE_STATES,
    ImpulseWave,
    MinuteAlertConfig,
    PumpDumpConfig,
    PumpDumpEngine,
    SymbolPumpDumpState,
    ZoneWatch,
    breakout_evidence,
    breakout_level_key,
    detect_major_moves,
    major_move_allowed,
    minute_delivery_channel,
    TIER1_MINUTE_KINDS,
    observe_breakout,
    observe_impulse_wave,
    outcome_window,
    quantity_oi_deltas,
    same_breakout_level,
)
from execution.bingx_vst_adapter import BingXVSTAdapter, BingXVSTClient, VSTRejected, VSTUnavailable
from execution.signal_book import (
    SignalBook, course_markouts, expire_pending_data_gap, signal_pending_deadline, signal_replay_window,
)
from strategies.course import COURSE_ADMITTED_KINDS, SIGNAL_LOGIC_VERSION, CourseBarDecisions
from snapshot.store import TIMEFRAME_MS, FlowPoint
from storage.repos.liquidation_history import SYMBOLS as LIQUIDATION_HISTORY_SYMBOLS
from storage.repos.runtime import CoinAnalysisSnapshot
from engine.levels import LevelEngine
from engine.analyzer import (
    _DetachedCoinStatesView,
    _DetachedFeedView,
    _DetachedStoreView,
    _shallow_derivatives,
    analyze_market,
)
from snapshot.history_provider import CandleHistoryProvider
from storage.course_decision_archive import CourseDecisionArchive
from storage.parquet_recorder import (
    ParquetRecorder,
    read_closed_candles,
    read_closed_candles_many,
    read_flow,
    read_flow_many,
)
from storage.sqlite_repo import DEFAULT_DB_PATH, SQLiteRepo
from strategies.diagnostics import StrategyRejectDiagnostics, pump_rejection_logger

logger = logging.getLogger(__name__)
DEFAULT_PARQUET_DIR = "data/parquet"
MARKET_FEED_NOT_INITIALIZED = "Market feed is not initialized"
TELEGRAM_BOT_NOT_INITIALIZED = "Telegram bot is not initialized"
BREAKOUT_TELEGRAM_PRIORITY = {"4h": 0, "1h": 1}
BREAKOUT_BATCH_MS = 10_000
BREAKOUT_SYMBOL_COOLDOWN_MS = 30 * MINUTE


class EdgeHunterApp:
    def __init__(self, *, db_path: str | Path = DEFAULT_DB_PATH, parquet_path: str | Path = DEFAULT_PARQUET_DIR,
                 host: str = "127.0.0.1", port: int = 8765, top_n: int = 70,
                 minute_alert_config: MinuteAlertConfig | None = None, mode: str = "all") -> None:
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
            "reversal_short_oi_gate": self.settings.reversal_short_oi_gate,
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
        if self.mode == "engine" and self.settings.telegram_chat_id and self.settings.telegram_token:

            self.bot = TelegramOutbox(chat_id=self.settings.telegram_chat_id,
                                      topic_ids=self.settings.telegram_topic_ids, repository=self.repo,
                                      send_minute_alerts_to_main=self.settings.send_minute_alerts_to_main)
        if self.mode == "all":
            import uvicorn

            from delivery.card_renderer import CardRenderer
            from delivery.web_api import create_app

            self.renderer = CardRenderer(workers=2)
            self.bot = self._make_telegram()
            self._refresh_integration_status()
            web = create_app(db_path=self.db_path, parquet_dir=self.parquet_path, feed=self.feed, external_snapshot=self.external_snapshot,
                             initialize_db=False, reject_diagnostics=self.reject_diagnostics,
                             runtime_errors=self._runtime_errors, integrations=self.integrations,
                             pump_dump_engine=self.pump_dump_engine, archive_status=self.recorder.status,
                             coin_states=self.coin_states)
            self.web_app = web
            config = uvicorn.Config(
                web, host=self.host, port=self.port,
                ws="websockets",
                log_level=os.getenv("EDGEHUNTER_LOG_LEVEL", "info"),
                ws_max_queue=32, ws_max_size=1_048_576,
                ws_ping_interval=20.0, ws_ping_timeout=20.0,
            )
            self.server = uvicorn.Server(config)
            self.server.capture_signals = contextlib.nullcontext  # type: ignore[method-assign]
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
        if self.server is not None:
            self._tasks.append(self._start_supervised(self.server.serve, "v2-web", fatal=True))
        if self.bot is not None:
            self._tasks.append(self._start_supervised(self._major_moves_loop, "v2-major-moves"))
            if self.mode == "all":
                self._tasks.append(self._start_supervised(self._macro_reminders_loop, "v2-macro-reminders"))
                self._tasks.append(self._start_supervised(
                    lambda: dispatch_outbox(self.bot, self.repo, self.settings), "v2-telegram-outbox",
                ))
                self._tasks.append(self._start_supervised(self.bot.run, "v2-telegram"))
                self._tasks.append(self._start_supervised(self._deliver_strategy_signals, "v2-signal-delivery"))
                if self.settings.telegram_trade_followup_enabled:
                    self._tasks.append(self._start_supervised(self._deliver_trade_events, "v2-trade-followup"))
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

    async def _seed_parquet(self) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        await self._history_ready.wait()
        seed_as_of = _exchange_now_ms()
        try:
            for symbol in self.feed.symbols:
                for timeframe in ("1m", "5m", "15m", "1h", "4h", "1d", "1w"):
                    rows = self.feed.store.candles(symbol, timeframe, as_of_ms=seed_as_of)
                    hydrated = self._hydrated_candle_ts.pop((symbol, timeframe), None)
                    if hydrated:
                        rows = tuple(bar for bar in rows if bar.ts_ms not in hydrated)
                    if rows:
                        await self.recorder.record_candles(symbol, timeframe, rows)
                flows = [
                    point for point in self.feed.store.flow_points(symbol, as_of_ms=seed_as_of)
                    if point.ts_ms % 60_000 != 0
                ]
                if flows:
                    await self.recorder.record_flow_points(symbol, flows)
        finally:
            self._hydrated_candle_ts.clear()

    async def _hydrate_from_parquet(self) -> int:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        root = Path(self.recorder.root)
        if not root.is_dir():
            return 0
        cutoff_ms = _exchange_now_ms()
        from snapshot.store import DEFAULT_CANDLE_CAPACITY

        symbols = tuple(self.feed.symbols)

        async def archive_rows(read_many, read_one, label, *window, symbol_batch=8):
            # Bound Polars' sort/dedup working set during startup while WS keeps ingesting.
            for offset in range(0, len(symbols), symbol_batch):
                batch = symbols[offset:offset + symbol_batch]
                try:
                    rows = await asyncio.to_thread(read_many, root, batch, *window)
                except Exception as exc:
                    logger.warning("Parquet hydrate batch read failed for %s: %s", label, exc)
                    for symbol in batch:
                        try:
                            yield symbol, await asyncio.to_thread(read_one, root, symbol, *window)
                        except Exception as error:
                            logger.warning("Parquet hydrate skipped %s/%s: %s", symbol, label, error)
                    continue
                for symbol, items in rows.items():
                    yield symbol, items
                    await asyncio.sleep(0)
                del rows

        async for symbol, flows in archive_rows(
            read_flow_many, read_flow, "flow", cutoff_ms - 65 * MINUTE, cutoff_ms,
        ):
            try:
                live = {point.ts_ms: point for point in self.feed.store.flow_points(symbol, as_of_ms=cutoff_ms)}
                for point in flows:
                    previous = live.get(point.ts_ms)
                    oi_usd = point.oi_usd if previous is None or previous.oi_usd is None else None
                    oi_agg_usd = point.oi_agg_usd if previous is None or previous.oi_agg_usd is None else None
                    self.feed.store.append_flow(
                        symbol, point.ts_ms, spot_cvd=point.spot_cvd, futures_cvd=point.futures_cvd,
                        oi_usd=oi_usd, oi_agg_usd=oi_agg_usd,
                        oi_venues_mask=point.oi_venues_mask or 0, from_archive=True,
                    )
            except Exception as exc:
                logger.warning("Parquet hydrate skipped %s/flow: %s", symbol, exc)

        loaded = 0
        for timeframe, width in TIMEFRAME_MS.items():
            cap = DEFAULT_CANDLE_CAPACITY.get(timeframe, 500)
            started = time.monotonic()
            loaded_before = loaded
            first_open_ms = cutoff_ms - (cap + 1) * width
            def merge_archive_rows(symbol, rows):
                # Recheck right before merging: the live feed advances during each read.
                live = {bar.ts_ms for bar in self.feed.store.candles(
                    symbol, timeframe, as_of_ms=_exchange_now_ms(),
                    require_taker_buy_quote=False,
                )}
                archive_only = [candle for candle in rows if candle.ts_ms not in live]
                if not archive_only:
                    return 0
                merged = self.feed.store.merge_candles(symbol, timeframe, archive_only)
                if merged:
                    self._hydrated_candle_ts.setdefault((symbol, timeframe), set()).update(
                        candle.ts_ms for candle in archive_only
                    )
                return merged

            if timeframe in {"1d", "1w"}:
                # Read sparse timeframes by date instead of reopening every date
                # partition per symbol batch. Keep only the retained tail per symbol.
                open_stop_ms = cutoff_ms - width + 1
                slab_ms = 28 * TIMEFRAME_MS["1d"]
                retained: dict[str, deque] = {}
                for begin in range(first_open_ms, open_stop_ms, slab_ms):
                    # Translate the exclusive open boundary to the reader's inclusive
                    # close cutoff. Reads are disjoint and ordered by open time.
                    end = min(begin + slab_ms, open_stop_ms) - 1 + width
                    async for symbol, rows in archive_rows(
                        read_closed_candles_many, read_closed_candles, timeframe,
                        timeframe, begin, end, symbol_batch=max(1, len(symbols)),
                    ):
                        if rows:
                            retained.setdefault(symbol, deque(maxlen=cap)).extend(rows)
                for symbol, rows in retained.items():
                    loaded += merge_archive_rows(symbol, rows)
                    await asyncio.sleep(0)
            else:
                async for symbol, rows in archive_rows(
                    read_closed_candles_many, read_closed_candles, timeframe,
                    timeframe, first_open_ms, cutoff_ms,
                ):
                    loaded += merge_archive_rows(symbol, rows[-cap:])
            logger.info("Parquet hydrate tf=%s bars=%d duration_s=%.1f", timeframe,
                        loaded - loaded_before, time.monotonic() - started)
        return loaded

    async def _prime_history(self) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        try:
            hydrated = await self._hydrate_from_parquet()
            if hydrated:
                logger.info("Hydrated %d closed candles from Parquet before REST prime", hydrated)
        except Exception as exc:
            self._record_error("parquet_hydrate", exc)
        while not self._stop.is_set():
            try:
                await self.feed.prime_history()
            except Exception as exc:
                self._record_error("history_prime", exc)
                await asyncio.sleep(15)
            else:
                break
        await self._await_core_startup_readiness()

    async def _await_core_startup_readiness(self) -> None:
        started = time.monotonic()
        warned = False
        while not self._stop.is_set():
            now_ms = _exchange_now_ms()
            ready, total = self.feed.core_signal_readiness(now_ms)
            btc_ready = not self.feed.incomplete_signal_data("BTCUSDT", now_ms)
            if btc_ready and ((total and ready * 10 >= total * 7) or time.monotonic() - started >= 90):
                self._history_ready.set()
                logger.info("Initial market history ready; COURSE WS/OI coverage %d/%d after %.1fs; strategy evaluations enabled",
                            ready, total, time.monotonic() - started)
                return
            if not warned and time.monotonic() - started >= 90:
                logger.warning("COURSE startup WS/OI warmup reached 90s at %d/%d; admission stays gated", ready, total)
                warned = True
            await asyncio.sleep(1)

    def _core_data_gaps(self, symbol: str) -> tuple[str, ...]:
        if not self._history_ready.is_set() or self.feed is None:
            return ("startup_warmup",)
        contour = self.feed.universe_status(symbol).get("symbol_contour")
        return self.feed.incomplete_signal_data(
            symbol, _exchange_now_ms(), allow_hot=contour in {"PINNED", "RADAR", "HOT_RADAR"},
        )

    async def _signal_lifecycle_loop(self) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        while not self._stop.is_set():
            try:
                now_ms = _exchange_now_ms()
                await self._refresh_course_markouts(now_ms)
                touch_scan = self.feed.trade_touches.active_signal_scan()
                active = await self.repo.active_signals()
                self.feed.trade_touches.set_active_signals(
                    ((row["symbol"], row["signal_id"]) for row in active), scan=touch_scan,
                )
                for row in active:
                    await self._update_active_signal(row, now_ms)
            except Exception as exc:
                self._record_error("signal_lifecycle_scan", exc)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=15.0)
            except TimeoutError:
                pass

    async def _update_active_signal(self, row, now_ms: int) -> None:
        try:
            self._watch_course_entry(row)
            first = self.feed.trade_touches.entry_touch(row["signal_id"], row["symbol"])
            known = row.get("first_touch_ms")
            if first is not None and (known is None or first < known or
                                      (first == known and row.get("first_touch_source") == "candle_close_bound")):
                await self.repo.record_first_touch(
                    row["signal_id"], first, exchange="binanceusdm", source="agg_trade",
                )
            await self._replay_signal(row, now_ms)
        except Exception as exc:
            self._record_error("signal_lifecycle", exc, symbol=row["symbol"],
                               as_of_ms=now_ms, signal_id=row["signal_id"])

    async def _refresh_course_markouts(self, stamp: int) -> None:
        for row in await self.repo.pending_course_markouts(stamp):
            entry = row["entered_at_ms"]
            start = entry // MINUTE * MINUTE
            end = start + 15 * MINUTE
            try:
                bars = await asyncio.to_thread(
                    self.history.window, row["symbol"], "1m", start_ms=start, end_ms=end,
                )
                markouts = course_markouts(row["direction"], entry, row["entry_fill_px"], bars)
                if all(value is not None for value in markouts.values()) or stamp >= entry + 3_600_000:
                    await self.repo.store_course_markouts(row["signal_id"], markouts)
            except Exception as exc:
                self._record_error("course_markouts", exc, symbol=row["symbol"], signal_id=row["signal_id"])

    async def _course_funding_history(self, symbol, entered, exited):
        instrument = self.feed.transport.instruments.get("binanceusdm", {}).get(symbol)
        if instrument is None or exited <= entered:
            return None
        key = symbol, entered, exited
        now = time.monotonic()
        cached = self._course_settlements.get(key)
        if cached is not None and (cached[1] or now - cached[0] < 60):
            return cached[1]
        try:
            rows = await self.feed.transport.funding_rate_history(
                instrument, limit=1000, start_ms=entered + 1, end_ms=exited,
            )
        except Exception as exc:
            self._record_error("model_funding_history", exc, symbol=symbol)
            rows = []
        if len(self._course_settlements) >= 256:
            self._course_settlements.pop(next(iter(self._course_settlements)))
        self._course_settlements[key] = now, tuple(rows)
        return rows

    async def _replay_signal(self, row, now_ms, *, invalidate_reason=None):
        needs_live_gate = row["state"] == "PENDING"
        if needs_live_gate and self._core_data_gaps(row["symbol"]):
            if now_ms >= signal_pending_deadline(row):
                async with self._symbol_lock(row["symbol"]):
                    await expire_pending_data_gap(self.repo, row["signal_id"], now_ms)
            return False
        start, end = signal_replay_window(row, now_ms)
        window = await self.feed.signal_candles(row["symbol"], start_ms=start, end_ms=end, history=self.history)
        if window.recovered:
            try:
                await self.recorder.record_candles(row["symbol"], "1m", window.recovered)
            except Exception as exc:
                self._record_error("signal_backfill_archive", exc, symbol=row["symbol"],
                                   as_of_ms=now_ms, signal_id=row["signal_id"])
        paths = await self._resolve_replay_paths(row, window.candles)
        async with self._symbol_lock(row["symbol"]):
            current = await self.repo.get_signal(row["signal_id"])
            version_fields = ("state", "entered_at_ms", "triggered_at_ms", "snapshot_ref", "setup_json", "admitted_at_ms")
            if current is None or any(current.get(key) != row.get(key) for key in version_fields):
                return False
            if needs_live_gate and self._core_data_gaps(row["symbol"]):
                await expire_pending_data_gap(self.repo, current["signal_id"], now_ms)
                return False
            metadata = self.feed.store.asset_metadata(current["symbol"])
            await self._signal_book.replay_active(
                current, window.candles, as_of_ms=now_ms, trade_paths=paths,
                entry_flow=self.feed.store.course_entry_flow,
                funding_history=self._course_funding_history,
                tick_size=metadata.tick_size if metadata else None,
            )
            complete = tuple(bar.ts_ms for bar in window.candles) == tuple(range(start, end, MINUTE))
            if complete and invalidate_reason is not None:
                await self.repo.invalidate_pending_course(
                    row["signal_id"], cutoff=now_ms, reason=invalidate_reason,
                )
            return complete

    def _needs_rest_replay_path(self, row, bar, now, symbol):
        age = now - bar.ts_ms
        return (
            needs_intraminute_order(row, bar) and 0 < age < 48 * 3_600_000
            and (bar.ts_ms < self._process_start_ms or symbol not in self.feed.symbols)
        )

    async def _resolve_one_replay_path(self, row, bar, now, symbol):
        key = symbol, bar.ts_ms, bar.open, bar.high, bar.low, bar.close
        cached = self._historical_paths.get(key)
        if cached is not None:
            return cached
        path = self.feed.trade_touches.path(symbol, bar)
        if not path:
            path = None
            if self._needs_rest_replay_path(row, bar, now, symbol):
                try:
                    trades = await self.feed.transport.binance_minute_trades(symbol, bar.ts_ms)
                    path = validated_path(bar, trades)
                except IncompleteTradePagination:
                    return None
                except Exception as exc:
                    self._record_error("agg_trade_replay", exc, symbol=symbol)
                    return None
        if path is not None:
            if len(self._historical_paths) >= 128:
                self._historical_paths.pop(next(iter(self._historical_paths)))
            self._historical_paths[key] = path
        return path

    async def _resolve_replay_paths(self, row, candles):
        now = _exchange_now_ms()
        symbol = row["symbol"]
        paths = {}
        for bar in candles:
            if may_touch_plan(row, bar):
                path = await self._resolve_one_replay_path(row, bar, now, symbol)
                if path:
                    paths[bar.ts_ms] = path
        return paths

    async def _retire_course_pending(self, snapshot, decisions, levels):
        old = await self.repo.pending_course_signal(snapshot.symbol, COURSE_ADMITTED_KINDS)
        if not old:
            return
        setup = json.loads(old["setup_json"] or "{}")
        zone = next((item for item in levels if item.zone_id == old["zone_id"]), None)
        if zone is None:
            return
        meta = zone.structure
        if meta.invalidated_at_ms is not None:
            cutoff = meta.invalidated_at_ms
            reason = "COURSE_LEVEL_INVALIDATED"
        elif (meta.freshness == "USED" and meta.freshness_at_ms is not None
              and setup.get("entry_mode") == "limit"):
            cutoff = meta.freshness_at_ms
            if cutoff <= old["formed_at_ms"]:
                return
            reason = "COURSE_USED_LEVEL"
        else:
            return
        start = old["triggered_at_ms"] or old["formed_at_ms"]
        if cutoff > start:
            await self._replay_signal(old, cutoff, invalidate_reason=reason)
        else:
            async with self._symbol_lock(snapshot.symbol):
                await self.repo.invalidate_pending_course(old["signal_id"], cutoff=start, reason=reason)

    async def _admit_course(self, zone, plan, as_of_ms, context):
        if self._core_data_gaps(plan.symbol):
            return "DATA_DEGRADED"
        available = self._vst_client.cached_contract_available(plan.symbol) if self._vst_client else None
        def admission_context():
            resolved = context() if callable(context) else context
            return {**(resolved or {}), "vst_available": course_delivery_metadata(
                {"context_snapshot": resolved}, cached_vst=available,
            )["vst_available"]}

        reason = await self.repo.admit_signal(
            zone, plan, as_of_ms, admission_context if available is not None else context,
        )
        if reason is None:
            self.feed.trade_touches.activate(plan.symbol)
            row = await self.repo.get_signal(plan.signal_id)
            if row is not None:
                self._watch_course_entry(row)
            self._vst_pending.set()
        return reason

    def _watch_course_entry(self, row):
        if row.get("admitted_at_ms") is not None and row.get("entry_price"):
            self.feed.trade_touches.watch_entry(
                row["signal_id"], row["symbol"], row["direction"], row["entry_price"], row["admitted_at_ms"],
            )

    def _symbol_lock(self, symbol):
        return self._symbol_locks.setdefault(symbol, asyncio.Lock())

    async def _archive_loop(self) -> None:
        while not self._stop.is_set():
            now_ms = _exchange_now_ms()
            try:
                await self._archive_market_updates(now_ms)
            except Exception as exc:
                self._record_error("parquet_writer", exc, as_of_ms=now_ms)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=2.0)
            except TimeoutError:
                pass

    async def _archive_recovered_candles(self, symbol, timeframe, candles) -> None:
        await self.recorder.record_candles(symbol, timeframe, candles)

    async def _archive_latest_candle(self, symbol, timeframe, as_of_ms, *, allow_incomplete_flow=False):
        filters = {"require_taker_buy_quote": False} if allow_incomplete_flow else {}
        candle = self.feed.store.latest_candle(symbol, timeframe, as_of_ms=as_of_ms, **filters)
        if candle is None:
            return
        key = (symbol, timeframe)
        last = self._queued_candle.get(key, -1)
        if candle.ts_ms <= last:
            return
        if last >= 0 and candle.ts_ms - last > TIMEFRAME_MS[timeframe]:
            rows = self.feed.store.candles(symbol, timeframe, as_of_ms=as_of_ms, **filters)
            for missing in rows:
                if last < missing.ts_ms < candle.ts_ms:
                    await self.recorder.record_candle(symbol, timeframe, missing)
                    self._queued_candle[key] = missing.ts_ms
        await self.recorder.record_candle(symbol, timeframe, candle)
        self._queued_candle[key] = candle.ts_ms

    async def _archive_latest_flow(self, symbol):
        latest = self.feed.store.latest_archival_flow(symbol, as_of_ms=_exchange_now_ms())
        if latest is not None and latest.ts_ms > self._queued_flow.get(symbol, -1):
            await self.recorder.record_flow(symbol, latest)
            self._queued_flow[symbol] = latest.ts_ms

    async def _archive_market_updates(self, now_ms: int) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        core = set(self.feed.symbols)
        for sym, until in tuple(self._signal_archive_until.items()):
            if until < now_ms:
                del self._signal_archive_until[sym]
        radar_1m = (set(self.feed.hot_symbols) | set(self._signal_archive_until)) - core
        for idx, symbol in enumerate(core, start=1):
            cur_ms = _exchange_now_ms()
            for timeframe in TIMEFRAME_MS:
                await self._archive_latest_candle(symbol, timeframe, cur_ms)
            await self._archive_latest_flow(symbol)
            if idx % 15 == 0:
                await asyncio.sleep(0)
        for idx, symbol in enumerate(radar_1m, start=1):
            await self._archive_latest_candle(symbol, "1m", now_ms, allow_incomplete_flow=True)
            if idx % 15 == 0:
                await asyncio.sleep(0)

    async def _minute_impulses(self):
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        waves = {symbol: ImpulseWave(**state) for symbol, state in (await self.repo.load_minute_waves()).items()}
        while not self._stop.is_set():
            symbol, bar, closed, candidates, received, evaluated, atr = await self.feed.minute_events.get()
            try:
                await self._process_minute_event(waves, symbol, bar, closed, candidates, received, evaluated, atr)
            except Exception as exc:
                self._record_error("minute_impulse", exc, symbol=symbol, as_of_ms=evaluated)

    async def _process_minute_event(self, waves, symbol, bar, closed, candidates, received, evaluated, atr):
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        previous = waves.get(symbol)
        if closed and previous is not None and bar.ts_ms + MINUTE <= previous.last_ms:
            return
        channels = [(event, reason, minute_delivery_channel(event.kind, self.minute_alert_config)
                     if closed else "internal_trigger") for event, reason in candidates]
        eligible = [event for event, reason, channel in channels if reason is None and (channel == "telegram" or event.kind == "BREAKOUT")]
        winner = max(eligible, key=lambda event: (ALERT_PRIORITY[event.kind], event.turnover, event.direction),
                     default=None)
        retrace_dist = None
        if closed and winner is not None and winner.kind in TIER1_MINUTE_KINDS:
            bars_15m = self.feed.store.candles(symbol, "15m", as_of_ms=bar.ts_ms + MINUTE, max_items=20,
                                               require_taker_buy_quote=False)
            atr_15m = atr14(bars_15m)
            if atr_15m is not None:
                retrace_dist = max(0.75 * atr_15m, 2.0 * (atr or 0.0))
            elif atr:
                retrace_dist = 3.0 * atr
        wave, opened = (observe_impulse_wave(previous, bar, winner, atr, retrace_dist=retrace_dist)
                        if closed else (previous, False))
        rows = []
        tier1_delivery = None
        for event, reason, channel in channels:
            observed = reason is None
            episode = wave.origin_ms if wave and wave.direction == event.direction else event.ts_ms
            if observed and channel == "telegram" and not (opened and event is winner):
                if wave is not None:
                    reason = "wave_latched"
                else:
                    reason = "wave_rearmed" if previous is not None else "wave_atr_unavailable"
            if observed and reason is None and channel == "telegram" and event.kind in TIER1_MINUTE_KINDS:
                if self.bot is None or not self.bot.minute_alerts_enabled():
                    reason = "telegram_route_unavailable"
                else:
                    tier1_delivery = {
                        "topic": self.bot.zone_alert_topic(),
                        "text": render_minute_card(asdict(event), tier1=True),
                        "_transport_ttl_ms": 20_000,
                        "_urgent": True,
                        "_delivery_policy": "muted" if event.kind == "BREAKOUT" else "send",
                    }
            if observed or channel == "telegram":
                rows.append((event, observed, reason, channel, episode))
        if rows or wave != previous:
            await self.repo.save_minute_batch(
                symbol, wave, wave != previous, rows, received, evaluated, None, tier1_delivery=tier1_delivery,
            )
        if wave is None:
            waves.pop(symbol, None)
        else:
            waves[symbol] = wave
        for event, observed, reason, channel, _ in rows:
            if reason:
                self.feed.minute_counts[reason] += 1
            if not observed:
                continue
            if closed:
                self.coin_states.note_minute_impulse(symbol, event, evaluated)
            if event.kind in {"WATCH", "BREAKOUT", "CREEPING_PUMP", "CREEPING_DUMP"}:
                self.promote_to_core_hot(symbol, reason=f"minute:{event.kind}")
            if closed and observed and event.kind == "BREAKOUT" and event.direction == "SHORT":
                pd_st = self.pump_dump_engine.states.get(symbol)
                if (pd_st is not None and pd_st.phase in {"PUMP_QUALIFIED", "EXPANSION", "PREP", "SHAKEOUT", "CLIMAX"}
                        and pd_st.local_hl_5m is not None and bar.close < pd_st.local_hl_5m):
                    self.feed.enqueue_phase_close((symbol, bar.ts_ms + MINUTE, "breakout_short"))
            if symbol in self.feed.symbols:
                self._schedule_strategy(symbol)
            if channel == "internal_trigger":
                self.feed.minute_counts["internal_trigger"] += 1
        if opened and self.feed is not None:
            self.feed.touch_pin(symbol, confirmed=False)

    async def _deliver_strategy_signals(self) -> None:
        if self.renderer is None:
            raise RuntimeError('Chart renderer is not initialized')
        if self.bot is None:
            raise RuntimeError(TELEGRAM_BOT_NOT_INITIALIZED)
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        await self._history_ready.wait()
        while not self._stop.is_set():
            try:
                since = _exchange_now_ms() - 10 * 60_000
                stamp = since + 10 * 60_000
                eligible = tuple(symbol for symbol in self.feed.symbols
                                 if not self.feed.incomplete_signal_data(symbol, stamp))
                for row in await self.repo.unpublished_pending_signals(since, eligible_symbols=eligible):
                    metadata = self.feed.store.asset_metadata(row["symbol"])
                    photo = None
                    snapshot = None
                    try:
                        snapshot = self.feed.store.build_snapshot(row["symbol"], as_of_ms=_exchange_now_ms())
                        setup = row.get("setup") or {}
                        zone_bounds = setup.get("zone_bounds")
                        if not isinstance(zone_bounds, (list, tuple)) or len(zone_bounds) < 2:
                            geometry = (setup.get("context_snapshot") or {}).get("geometry") or {}
                            zone_bounds = (geometry.get("value_low"), geometry.get("value_high"))
                        chart = await self.renderer.render(
                            "course_plan", {"snapshot": snapshot, "plan": row, "zone_bounds": zone_bounds},
                        )
                        photo = chart.png
                    except Exception as exc:
                        self._record_error("course_card_render", exc, symbol=row["symbol"], signal_id=row["signal_id"])
                    row = await self.repo.get_signal(row["signal_id"])
                    if (row is None or row["state"] not in {"PENDING", "IN_TRADE"}
                            or row["tg_root_msg_id"] is not None
                            or self.feed.incomplete_signal_data(row["symbol"], _exchange_now_ms())):
                        continue
                    row["setup"] = json.loads(row["setup_json"] or "{}")
                    vst_available = self._vst_client.cached_contract_available(row["symbol"]) if self._vst_client else None
                    await self.bot.publish_trade_event(
                        row["signal_id"],
                        render_course_card(
                            row, tick_size=metadata.tick_size if metadata else None,
                            market_price=snapshot.price if snapshot is not None else None,
                            vst_risk_usdt=self.settings.bingx_vst_risk_usdt,
                            vst_mode=self.settings.vst_mode,
                            course_metadata=course_delivery_metadata(row["setup"], cached_vst=vst_available),
                        ),
                        first=True, photo=photo,
                    )
            except Exception as exc:
                self._record_error("signal_delivery", exc)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=5)
            except TimeoutError:
                pass

    async def _deliver_trade_events(self) -> None:
        if self.bot is None:
            raise RuntimeError(TELEGRAM_BOT_NOT_INITIALIZED)
        while not self._stop.is_set():
            await self.repo.skip_expired_ambiguous_followups(_exchange_now_ms())
            rows = await self.repo.pending_trade_events_for_telegram(self._followup_watermark_ms)
            for row in rows:
                await self._deliver_one_trade_event(row)
            if not rows:
                await asyncio.sleep(1)

    async def _deliver_one_trade_event(self, row) -> None:
        siblings = await self.repo.claim_simultaneous_track_close(row)
        claimed_ids = (row["id"], *(s["id"] for s in siblings)) if siblings else row["id"]
        if not siblings and not await self.repo.claim_trade_followup(row["id"]):
            return
        if hide_course_followup(row):
            await self.repo.finish_trade_followup(claimed_ids, "SKIPPED_INFO")
            return
        text = render_trade_event_reply(row, sibling=siblings)
        result = await self.bot.send_trade_followup(
            chat_id=row["tg_chat_id"], topic_id=row["tg_topic_id"],
            reply_to=row["tg_root_msg_id"], text=text,
        )
        retry_at = (_exchange_now_ms() + result.retry_after_s * 1000
                    if result.retry_after_s is not None else None)
        await self.repo.finish_trade_followup(
            claimed_ids, result.status, message_id=result.message_id, retry_at_ms=retry_at,
        )
        if result.status in {"AMBIGUOUS_VERIFY", "ROOT_UNAVAILABLE", "FAILED"}:
            logger.warning("Telegram follow-up event %s: %s", row["id"], result.status)

    def _fresh_phase_context(
        self, symbol: str, price: float | None, *, breakout_item: dict | None = None,
    ) -> dict[str, Any]:
        phase = self.pump_dump_engine.get_state(symbol)
        effective_phase = phase.phase
        effective_pump_pct = phase.move_pct
        if phase.phase == "COMPRESSION":
            stale = False
            if breakout_item is not None and breakout_item.get("kind") == "DISPLACED":
                stale = True
            elif price is not None:
                stale = self._outside_compression(phase, price)
            if stale:
                effective_phase = "NEUTRAL"
                effective_pump_pct = None
        return {
            "phase": effective_phase,
            "pump_pct": effective_pump_pct,
            "macro_invalidation": phase.macro_invalidation or phase.last_protected_hl,
            "local_invalidation": phase.local_invalidation,
            "local_hl_5m": phase.local_hl_5m,
            "backside_short_plan": phase.backside_short_plan,
            "continuation_long_plan": phase.continuation_long_plan,
            "pump_trade_plan": phase.pump_trade_plan,
        }

    @staticmethod
    def _outside_compression(phase, price: float) -> bool:
        return (
            (phase.range_low is not None and price < phase.range_low)
            or (phase.range_high is not None and price > phase.range_high)
            or (phase.base_price is not None and phase.base_price > 0
                and abs(price / phase.base_price - 1.0) >= 0.025)
        )

    async def _deliver_market_event(self, symbol: str, body: str, *,
                                    topic: str | None = MINUTE_ALERT_TOPIC, allow_hot: bool = False,
                                    phase_signal_id: str | None = None,
                                    minute_alert_id: int | None = None,
                                    zone_alert_keys: tuple[tuple[str, str], ...] | list[tuple[str, str]] = (),
                                    breakout_item: dict | None = None,
                                    show_oi: bool = True,
                                    allow_base_card: bool = False) -> bool:
        if self.feed is None or self.bot is None:
            raise RuntimeError('Market feed or Telegram bot is not initialized')
        now = _exchange_now_ms()
        if self.feed.incomplete_signal_data(symbol, now, allow_hot=allow_hot):
            if not allow_base_card:
                return False
            # A confirmed observation can be delivered from its frozen signal fields.
            text = body
        else:
            snapshot = self.feed.store.build_snapshot(symbol, as_of_ms=now)
            phase_ctx = self._fresh_phase_context(symbol, snapshot.price, breakout_item=breakout_item)
            previous = self.coin_states.get(symbol, now, max_age_ms=180_000)
            market = build_coin_state(
                snapshot, feed=self.feed, samples=self.feed.pump_dump_oi(symbol),
                positions=getattr(self.external_snapshot, "hyperliquid_positions", None),
                hl_wallet_coverage=getattr(self.external_snapshot, "hl_wallet_coverage", None),
                phase=phase_ctx,
                trends=previous.structure_trends if previous else None,
                zones=previous.active_zones if previous else (), coin_states=self.coin_states,
            )
            self.coin_states.publish(market)
            anomalies = await self.repo.recent_card_anomalies(symbol, now)
            text = with_market_context(
                body, market.market_context(), anomalies=anomalies,
                show_oi=show_oi, market_price=snapshot.price, as_of_ms=now,
            )
        if isinstance(self.bot, TelegramOutbox):
            await self.bot.send(
                text, topic=topic, phase_signal_id=phase_signal_id,
                minute_alert_id=minute_alert_id, zone_alert_keys=zone_alert_keys,
            )
        else:
            await self.bot.send(text, topic=topic)
        return True

    async def _major_moves_loop(self) -> None:
        if self.feed is None or self.bot is None:
            raise RuntimeError('Market feed or Telegram bot is not initialized')
        await self._history_ready.wait()
        cooldowns = await self.repo.major_move_cooldowns()
        last_checked: dict[str, int] = {}
        while not self._stop.is_set():
            for key, stamp in tuple(self._major_move_acks.items()):
                await self.repo.mark_major_move_delivered(*key, stamp)
                cooldowns[key] = stamp
                self._major_move_acks.pop(key)
            now = _exchange_now_ms()
            for symbol in MAJOR_MOVE_THRESHOLDS:
                await self._check_major_move(symbol, now, cooldowns, last_checked)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=5)
            except TimeoutError:
                pass

    async def _check_major_move(self, symbol, now, cooldowns, last_checked):
        latest = self.feed.store.latest_candle(symbol, "1m", as_of_ms=now,
                                               require_taker_buy_quote=False)
        if latest is None or latest.ts_ms <= last_checked.get(symbol, -1) or now - latest.ts_ms > 2 * MINUTE:
            return
        bars = self.feed.store.candles(symbol, "1m", as_of_ms=now, max_items=30,
                                       require_taker_buy_quote=False)
        move = next((candidate for candidate in detect_major_moves(symbol, bars)
                     if major_move_allowed(
                         symbol, candidate, cooldowns,
                         recent_rebound_ms=self._recent_macro_rebound_ms.get(symbol),
                         allow_sol=self.settings.tg_send_sol_major_moves,
                     )), None)
        if move is not None:
            price = f"{move.price:,.1f}".replace(",", "\u00a0")
            before = f"{move.start_price:,.1f}".replace(",", "\u00a0")
            body = f"⚡ <b>{symbol} {move.change_pct:+.1f}% за {move.minutes}м</b> · {price} (было {before})"
            link = terminal_link(symbol, tf=f"{move.minutes}m" if f"{move.minutes}m" in TIMEFRAME_MS else "15m", direction=move.direction)
            if link:
                body = f"{body}\n{link}"
            if not await self._deliver_market_event(symbol, body, topic=self.bot.zone_alert_topic()):
                return
            key = symbol, move.direction
            self._major_move_acks[key] = cooldowns[key] = move.closes_at_ms
            await self.repo.mark_major_move_delivered(*key, move.closes_at_ms)
            self._major_move_acks.pop(key)
        last_checked[symbol] = latest.ts_ms

    def _has_macro_rebound_anchor(self, symbol: str, low_px: float, high_px: float, as_of_ms: int) -> bool:
        if self._active_support_anchor(symbol, low_px, high_px, as_of_ms):
            return True
        for watch in self._zone_watches.get(symbol, {}).values():
            if watch.side == "support" and watch.tf in {"1h", "4h"} and watch.status in {"RECLAIMED", "SWEEP_PENDING"}:
                low_bound = min(watch.boundary, watch.outer_boundary) if watch.outer_boundary is not None else watch.boundary
                high_bound = max(watch.boundary, watch.outer_boundary) if watch.outer_boundary is not None else watch.boundary
                if low_bound <= high_px and high_bound >= low_px:
                    return True
        return False

    def _active_support_anchor(self, symbol: str, low_px: float, high_px: float, as_of_ms: int) -> bool:
        market = self.coin_states.get(symbol, as_of_ms, max_age_ms=180_000)
        if market is not None:
            for zone in getattr(market, "active_zones", ()):
                if getattr(zone, "side", None) != "support":
                    continue
                tf = getattr(getattr(zone, "structure", None), "timeframe", None)
                tags = getattr(zone, "tags", ()) or ()
                if tf not in {"1h", "4h"} and "DOUBLE_TRAP" not in tags:
                    continue
                if zone.low <= high_px and zone.high >= low_px:
                    return True
        return False

    async def _dispatch_macro_rebound_events(self, events) -> None:
        for event in events:
            await self._dispatch_one_macro_rebound(event)

    async def _dispatch_one_macro_rebound(self, event) -> None:
        is_rebound = event.subtype in {"SYNC_V_REBOUND", "SINGLE_V_REBOUND"}
        if is_rebound:
            self._recent_macro_rebound_ms[event.symbol] = event.ts_ms
            if event.subtype == "SYNC_V_REBOUND" and event.pair_symbol:
                self._recent_macro_rebound_ms[event.pair_symbol] = event.ts_ms
        if (not event.send_to_telegram or self.bot is None or isinstance(self.bot, TelegramOutbox)
                or _exchange_now_ms() - event.ts_ms >= self.minute_alert_config.delivery_ttl_ms):
            return
        if is_rebound:
            symbols = (event.symbol, event.pair_symbol) if event.pair_symbol else (event.symbol,)
            if any(event.ts_ms - self._last_rebound_delivery.get(symbol, 0) < 3_600_000 for symbol in symbols):
                return
        card = render_macro_rebound_card(event)
        topic = self.bot.zone_alert_topic()
        result = await self.bot.send(card, topic=topic)
        if result and is_rebound:
            self._last_rebound_delivery.update(dict.fromkeys(symbols, event.ts_ms))


    def _macro_rebound_input(self, symbol, bars, now_ms, engine) -> MacroReboundInput:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        latest = bars[-1]
        bar_close_ms = latest.ts_ms + MINUTE
        flows = tuple(self.feed.store.flow_points(symbol, as_of_ms=bar_close_ms))
        oi_samples = tuple(self.feed.pump_dump_oi(symbol))
        liquidations = tuple(self.feed.store.liquidation_points(symbol, as_of_ms=bar_close_ms))
        data_gaps = self.feed.incomplete_signal_data(symbol, now_ms)
        if "last_price" in data_gaps and now_ms - latest.ts_ms <= 2 * MINUTE and latest.close > 0:
            data_gaps = tuple(gap for gap in data_gaps if gap != "last_price")
        _, books = self.feed.diagnostic_market_inputs(symbol, bar_close_ms, include_trades=False)
        diag = thin_book_metrics(bars, None, books, as_of_ms=bar_close_ms)
        checks = diag.get("book_checks") or {}
        crossed = any(checks.get(venue) in {"crossed_book", "invalid_book"} for venue in ("binance", "bingx"))
        spread = diag.get("spread_bps_binance")
        if spread is None:
            spread = diag.get("spread_bps_bingx")
        low_bound = min((b.low for b in bars[-15:]), default=latest.low)
        state_now = engine.get_state(symbol)
        if state_now.flush_low is not None:
            low_bound = min(low_bound, state_now.flush_low)
        anchor = self._has_macro_rebound_anchor(symbol, low_bound, latest.close, bar_close_ms)
        return MacroReboundInput(
            symbol=symbol,
            bar_close_ms=bar_close_ms,
            bars_1m=bars,
            flows=flows,
            oi_samples=oi_samples,
            liquidations=liquidations,
            obi_binance=diag.get("obi_binance"),
            obi_bingx=diag.get("obi_bingx"),
            spread_bps=spread,
            thin_book_risk=bool(diag.get("thin_book_risk")),
            crossed_book=crossed,
            data_gaps=tuple(data_gaps),
            structural_anchor=anchor,
        )

    async def _macro_rebound_loop(self) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        await self._history_ready.wait()
        if checkpoint := await self.repo.load_macro_rebound_checkpoint():
            self.macro_rebound_engine.restore(checkpoint)
            for symbol, stamp in checkpoint.get("delivery_cooldowns", {}).items():
                self._last_rebound_delivery[symbol] = max(stamp, self._last_rebound_delivery.get(symbol, 0))
        logger.info("v2-macro-rebound detector registered for %s", ",".join(MACRO_REBOUND_SYMBOLS))
        while not self._stop.is_set():
            now_ms = _exchange_now_ms()
            checkpoint = self.macro_rebound_engine.checkpoint()
            working = MacroReboundEngine(self.macro_rebound_engine.config)
            working.restore(checkpoint)
            events = []
            candidates = []
            blocked_open = now_ms
            try:
                for symbol in MACRO_REBOUND_SYMBOLS:
                    history = self.feed.store.candles(
                        symbol, "1m", as_of_ms=now_ms, max_items=180, require_taker_buy_quote=False,
                    )
                    cursor = working.get_state(symbol).last_bar_ts_ms
                    if not history or history[-1].ts_ms <= cursor:
                        continue
                    latest = history[-1].ts_ms
                    start = rebound_catchup_start(cursor, latest)
                    ready = rebound_catchup_minutes(history, start_ms=start)
                    if len(ready) != (latest - start) // MINUTE + 1:
                        missing_open = start + len(ready) * MINUTE
                        blocked_open = min(blocked_open, missing_open)
                        self.feed._queue_minute_gap(symbol, missing_open, latest + MINUTE)
                    if cursor and start > cursor + MINUTE and ready:
                        working.skip_missing_prefix(symbol, start)
                        self.feed.minute_counts["macro_rebound:catchup_truncated"] += 1
                    by_open = {bar.ts_ms: i for i, bar in enumerate(history)}
                    for bar in ready:
                        index = by_open[bar.ts_ms]
                        candidates.append((bar.ts_ms, symbol, history[max(0, index - 119):index + 1]))
                for opened, symbol, bars in sorted(candidates):
                    if opened >= blocked_open:
                        break
                    inputs = self._macro_rebound_input(symbol, bars, now_ms, working)
                    events.extend(working.step_symbol(inputs))
                events.extend(working.flush_pending(blocked_open))
                state = working.checkpoint()
                if events or state != checkpoint:
                    deliveries = {}
                    queued_symbols = {}
                    for i, event in enumerate(events):
                        available = event.available_at_ms or event.ts_ms
                        observed = _exchange_now_ms()
                        tick = self.feed.store.latest_market(event.symbol)
                        last = self.feed.store.latest_candle(
                            event.symbol, "1m", as_of_ms=observed, require_taker_buy_quote=False,
                        )
                        price = None
                        if tick is not None and tick[1] is not None and 0 <= observed - tick[0] <= 15_000:
                            price = tick[1]
                        elif last is not None and 0 <= observed - last.ts_ms - MINUTE < MINUTE:
                            price = last.close
                        event = replace(event, available_at_ms=observed,
                                        available_price=price if price is not None and price > 0 else None)
                        events[i] = event
                        ttl = self.minute_alert_config.delivery_ttl_ms - max(0, observed - available)
                        if not event.send_to_telegram or ttl <= 0 or not isinstance(self.bot, TelegramOutbox):
                            continue
                        symbols = (event.symbol, event.pair_symbol) if event.pair_symbol else (event.symbol,)
                        if any(observed - max(queued_symbols.get(s, 0), self._last_rebound_delivery.get(s, 0))
                               < 3_600_000 for s in symbols):
                            continue
                        deliveries[event.signal_id] = {
                            "text": render_macro_rebound_card(event),
                            "topic": self.bot.zone_alert_topic(),
                            "parse_mode": "HTML",
                            "_transport_ttl_ms": ttl,
                        }
                        queued_symbols.update(dict.fromkeys(symbols, observed))
                    state["delivery_cooldowns"] = {**self._last_rebound_delivery, **queued_symbols}
                    await self.repo.save_macro_rebound_checkpoint(now_ms, state, events, deliveries=deliveries)
                    self.macro_rebound_engine = working
                    self._last_rebound_delivery.update(queued_symbols)
            except Exception as exc:
                events.clear()
                self._record_error("macro_rebound", exc, as_of_ms=now_ms)
            try:
                if events:
                    await self._dispatch_macro_rebound_events(events)
                if now_ms - self._last_macro_rebound_outcome_ms >= MINUTE:
                    self._last_macro_rebound_outcome_ms = now_ms
                    await self._evaluate_macro_rebound_outcomes(now_ms)
            except Exception as exc:
                self._record_error("macro_rebound_dispatch", exc, as_of_ms=now_ms)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=5)
            except TimeoutError:
                pass

    async def _load_outcome_candles(self, symbol, stamp, start, end, recent_ms, expiry_ms, archive_rows,
                                    since_ms, now_ms):
        if stamp >= recent_ms:
            window = await self.feed.signal_candles(symbol, start_ms=start, end_ms=end, history=self.history)
            return window.candles
        if stamp < expiry_ms:
            return await asyncio.to_thread(read_closed_candles, Path(self.parquet_path), symbol, "1m", start, end)
        if symbol not in archive_rows:
            archive_rows[symbol] = await asyncio.to_thread(
                read_closed_candles, Path(self.parquet_path), symbol, "1m", since_ms, now_ms,
            )
        return archive_rows[symbol]

    async def _evaluate_macro_rebound_outcomes(self, now_ms: int) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        recent_ms = now_ms - 26 * 3_600_000
        check_archive = (
            self._last_macro_rebound_archive_check is None
            or now_ms - self._last_macro_rebound_archive_check >= 3_600_000
        )
        if check_archive:
            self._last_macro_rebound_archive_check = now_ms
        expiry_ms = now_ms - 7 * 86_400_000
        since_ms = expiry_ms if check_archive else recent_ms
        pending = await self.repo.pending_macro_rebound_signals(since_ms=since_ms)
        if check_archive:
            pending.extend(await self.repo.pending_macro_rebound_signals(since_ms=0, before_ms=expiry_ms, limit=100))
        archive_rows = {}
        for row in pending:
            done = set((row.get("done_horizons") or "").split(","))
            ts_ms = row["ts_ms"]
            for label, h_ms in MACRO_REBOUND_HORIZONS.items():
                start, end = outcome_window(ts_ms, h_ms, legacy=False)
                if label in done or now_ms < end:
                    continue
                entry = row["available_price"] if row["available_at_ms"] is not None else row["entry_price"]
                if entry is None:
                    await self.repo.record_macro_rebound_outcome(
                        row["signal_id"], label, now_ms, row["entry_price"], None, None, None,
                        "CENSORED_ENTRY_UNAVAILABLE",
                    )
                    continue
                try:
                    candles = await self._load_outcome_candles(
                        row["symbol"], ts_ms, start, end, recent_ms, expiry_ms, archive_rows, since_ms, now_ms,
                    )
                except Exception as exc:
                    self._record_error("macro_rebound_outcome_candles", exc, symbol=row["symbol"])
                    continue
                outcome = evaluate_outcome_horizon(
                    direction=row["direction"], entry_price=entry,
                    candles_1m=candles, ts_ms=ts_ms, horizon_ms=h_ms,
                    sl_price=None, tp1_price=None, legacy_window=False,
                )
                if outcome is None and ts_ms < expiry_ms:
                    outcome = HorizonOutcome(None, None, None, "CENSORED_DATA_GAP")
                if outcome is not None:
                    await self.repo.record_macro_rebound_outcome(
                        row["signal_id"], label, now_ms, entry, *outcome[:4],
                    )

    def promote_to_core_hot(self, symbol, *, reason: str = "radar", score: float = 0.0) -> bool:
        if self.feed.promote_hot(symbol, reason=reason, score=score):
            put_drop_oldest(self._hot_warm_queue, symbol)
            logger.info("HOT_TRANSITION symbol=%s action=promote reason=%s", symbol, reason)
            return True
        return False

    async def _pump_radar(self) -> None:
        while not self._stop.is_set():
            self.feed.prune_hot()
            for sym in self.pump_dump_engine.prune_stale_states(_exchange_now_ms()):
                await self.repo.save_pump_dump_state(
                    None, asdict(self.pump_dump_engine.states[sym]),
                    self.pump_dump_engine.config.config_hash, delivery_status="NOT_QUEUED",
                )
            scored = await self.feed.scan_pump_radar_scored()
            for symbol in self.feed.select_radar_top_k(scored):
                put_drop_oldest(self._hot_warm_queue, symbol)
                logger.info("HOT_TRANSITION symbol=%s action=promote reason=radar", symbol)
            await asyncio.sleep(15 * 60)

    async def _warm_one_hot_symbol(self, symbol: str) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        try:
            async with asyncio.timeout(45):
                await self.feed.warm_hot_history(symbol)
                await self._await_hot_symbol_ready(symbol)
        except TimeoutError:
            gaps = self.feed.incomplete_signal_data(symbol, _exchange_now_ms(), allow_hot=True)
            if symbol in self.feed.pinned_symbols:
                self.feed.pinned_symbols[symbol]["warmup_state"] = "WARMUP_TIMEOUT"
                self.feed.pinned_symbols[symbol]["missing_fields"] = gaps
            logger.info("HOT_WARMUP_TIMEOUT symbol=%s reasons=%s", symbol, ",".join(gaps))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if self.feed.demote_hot(symbol, reason="warmup_error"):
                logger.info("HOT_TRANSITION symbol=%s action=demote reason=warmup_error", symbol)
            self._record_error("internal_trigger_snapshot", exc, symbol=symbol)
        finally:
            self._warmup_tasks.pop(symbol, None)

    async def _await_hot_symbol_ready(self, symbol: str) -> None:
        while symbol in self.feed.hot_symbols:
            stamp = _exchange_now_ms()
            gaps = self.feed.incomplete_signal_data(symbol, stamp, allow_hot=True)
            if not gaps:
                if symbol in self.feed.pinned_symbols:
                    self.feed.pinned_symbols[symbol]["warmup_state"] = "READY"
                    self.feed.pinned_symbols[symbol]["missing_fields"] = ()
                self.feed.enqueue_phase_close(symbol)
                return
            await asyncio.sleep(0.25)

    async def _warm_internal_triggers(self):
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        while not self._stop.is_set():
            symbol = await self._hot_warm_queue.get()
            if self.feed.hot_symbols.get(symbol, 0) <= time.monotonic():
                continue
            existing = self._warmup_tasks.get(symbol)
            if existing is not None and not existing.done():
                continue
            task = asyncio.create_task(self._warm_one_hot_symbol(symbol), name=f"warm-{symbol}")
            self._warmup_tasks[symbol] = task

    async def _update_zone_watches(self, snapshot, structures) -> None:
        symbol = snapshot.symbol
        if self._core_data_gaps(symbol):
            return
        minutes = closed_series(snapshot, "1m", lookback=1440)
        if not minutes:
            return
        if symbol not in self._zone_watches:
            saved = await self.repo.load_zone_watches(symbol)
            self._zone_watches[symbol] = {row["zone_id"]: ZoneWatch(**json.loads(row["state_json"]))
                                          for row in saved if row["status"] not in TERMINAL_ZONE_STATES}
            self._terminal_zones[symbol] = {row["zone_id"] for row in saved
                                            if row["status"] in TERMINAL_ZONE_STATES}
        watches = self._zone_watches[symbol]
        completed = self._terminal_zones[symbol]
        watchable = {zone.zone_id: zone for zone in structures
                     if zone.structure is not None and zone.structure.kind in COURSE_WATCH_KINDS
                     and zone.structure.timeframe in BREAKOUT_WATCH_TFS and zone.side in {"support", "resistance"}}
        active = {zone_id: zone for zone_id, zone in watchable.items() if zone.is_active}

        def outer_boundary(zone):
            return structure_bounds(zone.structure)[0 if zone.side == "support" else 1]

        def active_key(zone):
            boundary = zone.low if zone.side == "support" else zone.high
            return breakout_level_key(symbol, zone.structure.timeframe, zone.side, boundary, snapshot.tick_size)

        latest = minutes[-1].ts_ms + MINUTE
        by_close: dict[int, int] | None = None
        minute_closes: tuple[int, ...] = ()
        frames = {}
        atr_values = {}
        evidence = {}
        if any(state.status == "SWEEP_PENDING" for state in watches.values()):
            try:
                self.feed.minute_alert_oi(symbol)
            except ValueError:
                pass
        samples = self.feed.pump_dump_oi(symbol)
        changes = []
        retired = []
        next_watches = {}
        terminal_ids = []
        occupied = {active_key(active[zone_id]) for zone_id in completed if zone_id in active}
        existing_levels = set()
        precomputed_atrs = {
            "15m": snapshot.atr_15m,
            "1h": snapshot.atr_1h,
            "4h": snapshot.atr_4h,
        }
        cluster_atrs = {
            tf: (precomputed_atrs[tf] if precomputed_atrs.get(tf) is not None else atr14(closed_series(snapshot, tf)))
            for tf in BREAKOUT_WATCH_TFS
        }

        def occupied_level(level, levels):
            return any(same_breakout_level(level, other, cluster_atrs.get(level[1])) for other in levels)
        existing = sorted(watches.values(), key=lambda state: (
            state.status != "SWEEP_PENDING", state.zone_id not in active, state.zone_id,
        ))
        for initial in existing:
            zone_id = initial.zone_id
            level = breakout_level_key(symbol, initial.tf, initial.side, initial.boundary, snapshot.tick_size)
            if (initial.tf not in BREAKOUT_WATCH_TFS
                    or occupied_level(level, existing_levels) or occupied_level(level, occupied)):
                retired.append((symbol, zone_id))
                continue
            existing_levels.add(level)
            zone = watchable.get(zone_id)
            state = replace(initial, outer_boundary=outer_boundary(zone)) if zone is not None else initial
            if state.tf not in frames:
                bars = closed_series(snapshot, state.tf)
                frames[state.tf] = bars, {bar.ts_ms + TIMEFRAME_MS[state.tf]: bar for bar in bars}
            bars, zone_closes = frames[state.tf]
            has_new_minutes = state.last_ms < latest
            ready_zone_closes = [stamp for stamp in zone_closes if stamp > state.zone_close_ms]
            if has_new_minutes or ready_zone_closes:
                if by_close is None:
                    by_close = {bar.ts_ms + MINUTE: index for index, bar in enumerate(minutes)}
                    minute_closes = tuple(by_close)
                ready_minutes = minute_closes[bisect_right(minute_closes, state.last_ms):] if has_new_minutes else ()
            else:
                ready_minutes = ()
            terminal = None
            for stamp in sorted(set(ready_minutes).union(ready_zone_closes)):
                index = by_close.get(stamp) if by_close is not None else None
                minute = minutes[index] if index is not None and stamp > state.last_ms else None
                zone_close = zone_closes.get(stamp) if stamp > state.zone_close_ms else None
                if minute is not None:
                    before_ms = minute.ts_ms
                else:
                    before_ms = zone_close.ts_ms if zone_close else stamp
                atr_key = state.tf, before_ms
                if (zone_close is not None or state.sweep_atr is None) and atr_key not in atr_values:
                    atr_values[atr_key] = atr14(tuple(bar for bar in bars
                                                      if bar.ts_ms + TIMEFRAME_MS[state.tf] <= before_ms))
                atr = atr_values.get(atr_key) if zone_close is not None else state.sweep_atr or atr_values[atr_key]
                if minute is None:
                    volume, oi_qty, cvd_outlier = False, None, False
                else:
                    if stamp not in evidence:
                        evidence[stamp] = breakout_evidence(minute, minutes[max(0, index - 60):index], samples)
                    volume, oi_qty, cvd_outlier = evidence[stamp]
                state, terminal = observe_breakout(
                    state, minute, atr=atr, volume_spike=volume, oi_qty=oi_qty, cvd_anomaly=cvd_outlier,
                    zone_close=zone_close,
                )
                if state.status in TERMINAL_ZONE_STATES:
                    break
            if state.status in TERMINAL_ZONE_STATES:
                terminal_ids.append(zone_id)
                occupied.add(level)
            elif zone_id in active or state.status == "SWEEP_PENDING":
                next_watches[zone_id] = state
                occupied.add(level)
            else:
                retired.append((symbol, zone_id))
                continue
            if state != initial:
                changes.append((state, terminal))
        new_ids = sorted(zone_id for zone_id in active if zone_id not in watches and zone_id not in completed)
        archived = await self.repo.archived_zone_ids(symbol, new_ids)
        for zone_id in new_ids:
            zone = active[zone_id]
            level = active_key(zone)
            if zone_id in archived or occupied_level(level, occupied):
                continue
            boundary = zone.low if zone.side == "support" else zone.high
            state = ZoneWatch(symbol, zone_id, zone.structure.timeframe, zone.side, boundary, latest, latest,
                              outer_boundary=outer_boundary(zone))
            next_watches[zone_id] = state
            changes.append((state, None))
            occupied.add(level)
        if changes or retired:
            observed_ms = _exchange_now_ms()
            await self.repo.save_zone_watches(changes, observed_ms, retired)
            self._zone_watches[symbol] = next_watches
            completed.update(terminal_ids)
            if any(term is not None for _, term in changes):
                self._breakout_pending.set()

    async def _watch_breakouts(self) -> None:
        await self._history_ready.wait()
        while not self._stop.is_set():
            self._breakout_pending.clear()
            try:
                await self._deliver_breakout_batch(_exchange_now_ms())
            except Exception as exc:
                self._record_error("breakout_watch_delivery", exc)
            try:
                await asyncio.wait_for(self._breakout_pending.wait(), timeout=1.0)
            except TimeoutError:
                pass

    async def _deliver_breakout_batch(self, now: int) -> None:
        if self._zone_alert_acks:
            await self.repo.finish_zone_alerts([(key, stamp, None) for key, stamp in self._zone_alert_acks.items()])
            self._zone_alert_acks.clear()
        rows = await self.repo.pending_zone_alerts()
        if not rows:
            return
        if not self.settings.tg_send_raw_zone_alerts:
            await self.repo.finish_zone_alerts([
                ((row["symbol"], row["zone_id"]), None, "telegram_muted") for row in rows
            ])
            return
        cooldown = await self.repo.recently_delivered_zone_symbols(now - BREAKOUT_SYMBOL_COOLDOWN_MS)
        eligible = {}
        finished = []
        for row in rows:
            symbol = row["symbol"]
            key = symbol, row["zone_id"]
            item = json.loads(row["event_json"])
            tf = item["level_tf"]
            if item.get("kind") not in {"RECLAIMED", "DISPLACED"} and not self.settings.tg_send_early_watch:
                reason = "early_watch_suppressed"
            elif tf not in BREAKOUT_TELEGRAM_PRIORITY:
                reason = "web_only_timeframe" if tf in BREAKOUT_WATCH_TFS else "unsupported_timeframe"
            elif symbol in cooldown:
                reason = "symbol_cooldown"
            elif (row["observed_ms"] - row["event_ms"] >= self.minute_alert_config.delivery_ttl_ms
                  or now - row["observed_ms"] >= BREAKOUT_BATCH_MS + self.minute_alert_config.delivery_ttl_ms):
                reason = "expired"
            elif self.bot is None:
                reason = "telegram_unconfigured"
            else:
                previous = eligible.get(symbol)
                if previous is None or BREAKOUT_TELEGRAM_PRIORITY[tf] < BREAKOUT_TELEGRAM_PRIORITY[previous[2]["level_tf"]]:
                    eligible[symbol] = key, row["observed_ms"], item
                continue
            finished.append((key, None, reason))
        if finished:
            await self.repo.finish_zone_alerts(finished)
        if not eligible:
            return
        if self.bot is None or self.feed is None:
            raise RuntimeError('Telegram bot or market feed is not initialized')
        topic = self.bot.zone_alert_topic()
        for (kind, side), group in zone_breakout_batches(eligible.values(), now=now, interval=BREAKOUT_BATCH_MS):
            if len(group) >= 5:
                symbols = [key[0] for key, _, _ in group]
                keys = [key for key, _, _ in group]
                btc = self.feed.store.latest_candle("BTCUSDT", "15m", as_of_ms=now)
                btc_change = (f"{100 * (btc.close / btc.open - 1):+.2f}%" if btc and btc.open > 0 else "—")
                if isinstance(self.bot, TelegramOutbox):
                    await self.bot.send(
                        render_zone_breakout_batch(kind, side, symbols, btc_change),
                        topic=topic, zone_alert_keys=keys,
                    )
                else:
                    await self.bot.send(render_zone_breakout_batch(kind, side, symbols, btc_change), topic=topic)
                    await self._finish_breakout_delivery(keys)
                continue
            for key, _, item in group:
                symbol = key[0]
                meta = self.feed.store.asset_metadata(symbol)
                body = render_zone_breakout_card(symbol, item, meta.tick_size if meta else None)
                if await self._deliver_market_event(
                    symbol, body, topic=topic, breakout_item=item,
                    zone_alert_keys=(key,) if isinstance(self.bot, TelegramOutbox) else (),
                ) and not isinstance(self.bot, TelegramOutbox):
                    await self._finish_breakout_delivery([key])

    async def _finish_breakout_delivery(self, keys: list[tuple[str, str]]) -> None:
        delivered = _exchange_now_ms()
        self._zone_alert_acks.update(dict.fromkeys(keys, delivered))
        await self.repo.finish_zone_alerts([(key, delivered, None) for key in keys])
        for key in keys:
            self._zone_alert_acks.pop(key)

    def _phase_oi_updated(self, symbol: str, stamp: int) -> None:
        pending = self._phase_waiting_oi.get(symbol)
        if (pending is not None and self._phase_oi_queued.get(symbol) != pending[0]
                and pending[0] - 14_700_000 <= stamp < pending[0] + TIMEFRAME_MS["15m"]):
            self._phase_oi_queued[symbol] = pending[0]
            self.feed.enqueue_phase_close((symbol, pending[0], True))

    def _phase_close_dropped(self, item: object) -> None:
        if isinstance(item, tuple) and len(item) == 3 and item[2] is True:
            symbol, anchor, _ = item
            if self._phase_oi_queued.get(symbol) == anchor:
                self._phase_oi_queued.pop(symbol, None)

    def _potential_5m_ignition(self, symbol, event_ms):
        recent = self.feed.store.candles(symbol, "5m", as_of_ms=event_ms, max_items=6,
                                         require_taker_buy_quote=False)
        if len(recent) < 4:
            return False
        current = recent[-1]
        if current.close <= current.open:
            return False
        low = min(bar.low for bar in recent)
        previous = recent[:-1]
        avg_range = sum(bar.high - bar.low for bar in previous) / len(previous) if previous else 0.0
        return not (low <= 0 or ((current.close - low) / low < 0.08 and avg_range > 0
                                 and (current.close - current.open) < 2.5 * avg_range))

    def _phase_5m_worth_evaluating(self, state, symbol, event_ms, trigger_kind):
        if state.phase == "DUMP" and state.backside_short_plan is None:
            return False
        if state.phase in {"NEUTRAL", "COMPRESSION"}:
            return trigger_kind == "5m" and self._potential_5m_ignition(symbol, event_ms)
        return state.phase in {"PUMP_QUALIFIED", "DUMP"}

    async def _evaluate_phase_5m(self, symbol: str, closed_at: int | None, trigger_kind: str) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        now_ms = _exchange_now_ms()
        event_ms = closed_at if closed_at is not None else now_ms
        trigger_tf = "1m" if trigger_kind == "breakout_short" else "5m"
        trigger_bar = self.feed.store.latest_candle(
            symbol, trigger_tf, as_of_ms=event_ms, require_taker_buy_quote=False,
        )
        if trigger_bar is None or (closed_at is not None and trigger_bar.ts_ms + TIMEFRAME_MS[trigger_tf] != closed_at):
            return
        state = self.pump_dump_engine.get_state(symbol)
        if not self._phase_5m_worth_evaluating(state, symbol, event_ms, trigger_kind):
            return
        if self.feed.incomplete_signal_data(symbol, now_ms, allow_hot=True):
            return
        if trigger_bar.close <= 0:
            return
        snapshot = replace(self.feed.store.build_snapshot(symbol, as_of_ms=event_ms),
                           price=trigger_bar.close, price_ts_ms=event_ms)
        previous_phase = state.phase
        previous_state = asdict(state)
        working_state = SymbolPumpDumpState.from_dict(asdict(state))
        samples = tuple(self.feed.pump_dump_oi(symbol))
        liqs = tuple(self.feed.store.liquidation_points(symbol, as_of_ms=snapshot.as_of_ms))
        derivs = _shallow_derivatives(self.feed.phase_derivatives(symbol, event_ms))
        spot_flow = tuple(self.feed.pump_dump_spot_flow(symbol))
        pd_sig = await asyncio.to_thread(
            self.pump_dump_engine.evaluate_5m_state,
            working_state, snapshot, spot_flow, liqs,
            derivatives=derivs, oi_samples=samples, oi_as_of_ms=event_ms,
        )
        state = working_state
        updated = asdict(state)
        if pd_sig is not None or updated != previous_state:
            await self.repo.save_pump_dump_state(
                pd_sig, updated, self.pump_dump_engine.config.config_hash, delivery_status="NOT_QUEUED",
            )
            self.pump_dump_engine.states[symbol] = state
        self._update_hot_phase(symbol, previous_phase, state.phase)
        await self._deliver_phase_5m_signal(self.feed, symbol, pd_sig, state, now_ms)

    async def _deliver_phase_5m_signal(self, feed, symbol, pd_sig, state, now_ms):
        if (pd_sig is not None and pd_sig.send_to_telegram and self.bot is not None
                and now_ms - pd_sig.ts_ms < self.minute_alert_config.delivery_ttl_ms
                and not feed.incomplete_signal_data(symbol, now_ms, allow_hot=True)):
            meta = feed.store.asset_metadata(symbol)
            await self._deliver_market_event(
                symbol,
                render_pump_dump_card(pd_sig, state, tick_size=meta.tick_size if meta else None),
                topic=self.bot.zone_alert_topic(),
                allow_hot=True, phase_signal_id=pd_sig.signal_id, show_oi=False,
            )

    async def _phase_closes(self):
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        await self._history_ready.wait()
        now_seed = _exchange_now_ms()
        for sym, st in tuple(self.pump_dump_engine.states.items()):
            needs_seed = st.phase == "EXPANSION" and (
                st.local_invalidation is None
                or (st.range_low is None and st.base_price is not None
                    and st.macro_invalidation is not None and st.macro_invalidation > st.base_price)
            )
            if needs_seed:
                bars_15m = self.feed.store.candles(sym, "15m", as_of_ms=now_seed, require_taker_buy_quote=False)
                working = SymbolPumpDumpState.from_dict(asdict(st))
                if self.pump_dump_engine.seed_local_invalidation(working, bars_15m, self.pump_dump_engine.config):
                    await self.repo.save_pump_dump_state(
                        None, asdict(working), self.pump_dump_engine.config.config_hash, delivery_status="NOT_QUEUED",
                    )
                    self.pump_dump_engine.states[sym] = working
        for symbol in self.feed.symbols:
            self.feed.enqueue_phase_close(symbol)
        while not self._stop.is_set():
            item = await self.feed.phase_closes.get()
            self.feed.phase_closes.task_done()
            if isinstance(item, tuple) and len(item) == 3 and isinstance(item[2], str):
                try:
                    await self._evaluate_phase_5m(item[0], item[1], item[2])
                except Exception as exc:
                    self._record_error("pump_dump_5m_eval", exc, symbol=item[0])
                await asyncio.sleep(0)
                continue
            symbol, closed_at = item[:2] if isinstance(item, tuple) else (item, None)
            is_oi_retry = isinstance(item, tuple) and len(item) == 3
            if is_oi_retry:
                self._phase_close_dropped(item)
            try:
                now_ms = _exchange_now_ms()
                gaps = self.feed.incomplete_signal_data(symbol, now_ms, allow_hot=True)
                if gaps:
                    if not is_oi_retry and closed_at is not None:
                        self._phase_deferred_close.setdefault(symbol, closed_at)
                    logger.info("PHASE_SKIP symbol=%s close_ms=%s reasons=%s", symbol, closed_at, ",".join(gaps))
                    for gap in gaps:
                        self.feed.minute_counts[f"phase_skip:{gap}"] += 1
                    continue
                if not is_oi_retry and closed_at is not None:
                    deferred = self._phase_deferred_close.pop(symbol, None)
                    if deferred is not None and closed_at > deferred:
                        self.feed.enqueue_phase_close((symbol, closed_at))
                        closed_at = deferred
                state = self.pump_dump_engine.get_state(symbol)
                width = TIMEFRAME_MS["15m"]
                if not is_oi_retry and closed_at is not None and state.last_bar_ts_ms >= closed_at - width:
                    continue
                snapshot = self.feed.store.build_snapshot(symbol, as_of_ms=closed_at or now_ms)
                bars = snapshot.candles_15m or ()
                if closed_at is not None:
                    if not bars or bars[-1].ts_ms + width != closed_at:
                        logger.info("PHASE_SKIP symbol=%s close_ms=%s reasons=candle_mismatch", symbol, closed_at)
                        self.feed.minute_counts["phase_skip:candle_mismatch"] += 1
                        continue
                    snapshot = replace(snapshot, price=bars[-1].close, price_ts_ms=closed_at)
                anchor = bars[-1].ts_ms + width if bars else None
                samples = self.feed.pump_dump_oi(symbol)
                oi_as_of = now_ms if is_oi_retry else anchor
                _, oi_15, _, oi_4h = quantity_oi_deltas(samples, oi_as_of) if anchor is not None else (
                    None, None, None, None
                )
                coverage = oi_15 is not None, oi_4h is not None
                previous = asdict(state)
                oi_pending = self._phase_waiting_oi.get(symbol)
                if is_oi_retry:
                    if (oi_pending is None or oi_pending[0] != anchor or state.last_bar_ts_ms != anchor - width
                            or now_ms >= anchor + width or not any(a and not b for a, b in zip(coverage, oi_pending[2]))):
                        continue
                    if not phase_oi_retry_can_replay(state, oi_pending[1]):
                        self._phase_waiting_oi.pop(symbol, None)
                        self.feed.minute_counts["phase_skip:oi_retry_newer_5m_state"] += 1
                        continue
                    current = self.feed.store.build_snapshot(symbol, as_of_ms=now_ms)
                    if current.price is None or current.price_ts_ms is None:
                        continue
                    snapshot = replace(snapshot, price=current.price, price_ts_ms=current.price_ts_ms, as_of_ms=now_ms)
                    previous = oi_pending[1]
                    state = SymbolPumpDumpState.from_dict(previous)
                elif anchor is not None and state.last_bar_ts_ms >= anchor - width:
                    if state.phase == "EXPANSION" and state.local_invalidation is None:
                        working = SymbolPumpDumpState.from_dict(asdict(state))
                        if self.pump_dump_engine.seed_local_invalidation(working, bars, self.pump_dump_engine.config):
                            await self.repo.save_pump_dump_state(
                                None, asdict(working), self.pump_dump_engine.config.config_hash,
                                delivery_status="NOT_QUEUED",
                            )
                            self.pump_dump_engine.states[symbol] = working
                    continue
                liqs = tuple(self.feed.store.liquidation_points(symbol, as_of_ms=snapshot.as_of_ms))
                # Ordinary closes use event time; an explicit OI retry advances the snapshot above.
                derivs = _shallow_derivatives(self.feed.phase_derivatives(symbol, snapshot.as_of_ms))
                spot_flow = tuple(self.feed.pump_dump_spot_flow(symbol))
                samples_t = tuple(samples)
                working_state = SymbolPumpDumpState.from_dict(asdict(state))
                pd_sig = await asyncio.to_thread(
                    self.pump_dump_engine.evaluate_state,
                    working_state, snapshot, spot_flow, liqs, derivatives=derivs, oi_samples=samples_t,
                    oi_as_of_ms=oi_as_of,
                )
                state = working_state
                if is_oi_retry and pd_sig is not None:
                    signal_id = f"{symbol}:{pd_sig.signal_type}:{now_ms}"
                    if state.last_dump_signal_id == pd_sig.signal_id:
                        state.last_dump_signal_id = signal_id
                    state.cooldowns[pd_sig.signal_type] = now_ms
                    lag = (snapshot.price / bars[-1].close - 1) * 100 if snapshot.price and bars[-1].close > 0 else None
                    pd_sig = replace(pd_sig, signal_id=signal_id, ts_ms=now_ms, bar_close_ms=anchor,
                                     lag_move_pct=lag,
                                     rules_matched=(*pd_sig.rules_matched, "LATE_BINANCE_OI"))
                if pd_sig is not None:
                    self._signal_archive_until[symbol] = max(
                        self._signal_archive_until.get(symbol, 0),
                        pd_sig.ts_ms + 25 * 3_600_000,
                    )
                    if symbol not in self.feed.symbols:
                        tail_1m = self.feed.store.candles(
                            symbol, "1m", as_of_ms=now_ms, max_items=180, require_taker_buy_quote=False,
                        )
                        if tail_1m and await self.recorder.record_candles(symbol, "1m", tail_1m):
                            self._queued_candle[(symbol, "1m")] = max(
                                self._queued_candle.get((symbol, "1m"), -1), tail_1m[-1].ts_ms,
                            )
                batch_pending = (
                    pd_sig is not None and pd_sig.signal_type == "MARKET_DUMP_BREAKDOWN"
                    and pd_sig.send_to_telegram and isinstance(self.bot, TelegramOutbox)
                    and now_ms - pd_sig.ts_ms < self.minute_alert_config.delivery_ttl_ms
                )
                updated = asdict(state)
                if pd_sig is not None or updated != previous or is_oi_retry:
                    await self.repo.save_pump_dump_state(
                        pd_sig, updated, self.pump_dump_engine.config.config_hash,
                        delivery_status="BATCH_PENDING" if batch_pending else "NOT_QUEUED",
                    )
                    self.pump_dump_engine.states[symbol] = state
                    if batch_pending:
                        self._market_dump_pending.set()
                self._update_hot_phase(symbol, previous["phase"], state.phase)
                if pd_sig is not None and symbol not in self.feed.symbols and (
                    symbol in self.feed.pinned_symbols or symbol in self.feed.hot_symbols
                ):
                    self._priority_hot[symbol] = None
                    self._strategy_pending.set()
                if (pd_sig is None and anchor is not None and state.last_bar_ts_ms == anchor - width
                        and now_ms < anchor + width and not all(coverage)):
                    self._phase_waiting_oi[symbol] = (anchor, previous, coverage)
                else:
                    self._phase_waiting_oi.pop(symbol, None)
                if pd_sig is not None and pd_sig.send_to_telegram and self.bot is not None and not batch_pending:
                    delivery_age = _exchange_now_ms() - pd_sig.ts_ms
                    if delivery_age < self.minute_alert_config.delivery_ttl_ms:
                        if pd_sig.signal_type == "DUMP_REBOUND_LONG":
                            if pd_sig.ts_ms - self._last_rebound_delivery.get(symbol, 0) < 3_600_000:
                                continue
                            self._last_rebound_delivery[symbol] = pd_sig.ts_ms
                        meta = self.feed.store.asset_metadata(symbol)
                        await self._deliver_market_event(
                            symbol,
                            render_pump_dump_card(pd_sig, state, tick_size=meta.tick_size if meta else None),
                            topic=self.bot.zone_alert_topic(),
                            allow_hot=True, phase_signal_id=pd_sig.signal_id, show_oi=False,
                            allow_base_card=pd_sig.signal_type in SHADOW_SIGNAL_TYPES,
                        )
                    else:
                        logger.info("Pump/Dump delivery expired signal=%s age_ms=%d", pd_sig.signal_id, delivery_age)
            except Exception as exc:
                self._record_error("pump_dump_eval", exc, symbol=symbol)
            await asyncio.sleep(0)

    def _update_hot_phase(self, symbol: str, previous_phase: str, phase: str) -> None:
        if phase in {"PUMP_QUALIFIED", "EXPANSION", "PREP"}:
            self.promote_to_core_hot(symbol, reason=f"phase:{phase}")
            self.feed.touch_pin(symbol, confirmed=(phase != previous_phase))
        elif phase in {"COMPRESSION", "SHAKEOUT", "DUMP_START", "DUMP", "DUMP_QUALIFIED"}:
            self.promote_to_core_hot(symbol, reason=f"radar_phase:{phase}", score=1.0)
        elif phase == "NEUTRAL" and previous_phase != "NEUTRAL":
            task = self._warmup_tasks.pop(symbol, None)
            if task is not None and not task.done():
                task.cancel()
            if self.feed.unpin_symbol(symbol, reason=f"neutral_from_{previous_phase}") or self.feed.demote_hot(symbol):
                logger.info("HOT_TRANSITION symbol=%s action=demote reason=neutral prev_phase=%s", symbol, previous_phase)
        if phase != previous_phase and self.feed is not None and symbol not in self.feed.symbols:
            if symbol in self.feed.pinned_symbols or symbol in self.feed.hot_symbols:
                self._priority_hot[symbol] = None
                self._strategy_pending.set()

    async def _deliver_market_dump_batches(self) -> None:
        await self._history_ready.wait()
        if not isinstance(self.bot, TelegramOutbox):
            return
        while not self._stop.is_set():
            self._market_dump_pending.clear()
            if await self._flush_market_dump_queue(_exchange_now_ms()):
                await asyncio.sleep(1)
            else:
                await self._market_dump_pending.wait()

    async def _flush_market_dump_queue(self, now_ms: int) -> bool:
        if not isinstance(self.bot, TelegramOutbox):
            return False
        pending = await self.repo.pending_market_dump_batch()
        if not pending:
            return False
        cutoff_ms = now_ms - 75_000
        if pending[0]["detected_ms"] <= cutoff_ms:
            await self.repo.expire_market_dump_batch(cutoff_ms)
        pending = [row for row in pending if row["detected_ms"] > cutoff_ms]
        topic = self.bot.zone_alert_topic()
        if len({row["symbol"] for row in pending}) >= 3 and now_ms - self._market_dump_last_batch_ms >= 300_000:
            btc = self.feed.store.latest_candle("BTCUSDT", "15m", as_of_ms=now_ms) if self.feed else None
            btc_dp15 = (btc.close / btc.open - 1) * 100 if btc and btc.open > 0 else None
            unique = {row["symbol"]: SimpleNamespace(**row) for row in pending}
            await self.bot.send(
                render_market_dump_batch(list(unique.values()), btc_dp15=btc_dp15), topic=topic,
                phase_signal_ids=tuple(row["signal_id"] for row in pending),
            )
            self._market_dump_last_batch_ms = now_ms
            return True
        for row in pending:
            if now_ms - row["detected_ms"] >= 20_000:
                await self._deliver_unbatched_market_dump(row, topic)
        return bool(pending)

    async def _deliver_unbatched_market_dump(self, row, topic) -> None:
        pd_sig = SimpleNamespace(**row, rules_matched=json.loads(row["rules_json"] or "[]"))
        meta = self.feed.store.asset_metadata(pd_sig.symbol) if self.feed else None
        state = self.pump_dump_engine.states.get(pd_sig.symbol)
        body = render_pump_dump_card(pd_sig, state, tick_size=meta.tick_size if meta else None)
        if not await self._deliver_market_event(
            pd_sig.symbol, body, topic=topic, allow_hot=True,
            phase_signal_id=pd_sig.signal_id, show_oi=False,
        ):
            # Keep the confirmed observation if fresh market context is unavailable.
            await self.bot.send(body, topic=topic, phase_signal_id=pd_sig.signal_id)

    def _schedule_strategy(self, symbol: str) -> None:
        self._priority_symbols[symbol] = None
        self._strategy_pending.set()

    async def _course_closes(self) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        while not self._stop.is_set():
            self._schedule_strategy(await self.feed.structure_closes.get())

    async def _publish_hot_snapshot(self, symbol: str, now_ms: int) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        snapshot = self.feed.store.build_snapshot(symbol, as_of_ms=now_ms)
        if snapshot.price is None or not math.isfinite(snapshot.price) or snapshot.price <= 0:
            return
        derivs = _shallow_derivatives(self.feed.phase_derivatives(symbol, now_ms)) or {}
        binance_d = (derivs.get("venues") or {}).get("binanceusdm") or {}
        if derivs.get("oi_usd") is None and binance_d.get("oi_usd") is not None:
            derivs["oi_usd"] = binance_d["oi_usd"]
            derivs.setdefault("oi_venues", ["binanceusdm"])
        derivs.setdefault("as_of_ms", now_ms)

        oi_samples = tuple(self.feed.pump_dump_oi(symbol) or ())
        hot_flows_init = self.feed.store.chart_flow_points(symbol, as_of_ms=now_ms)
        fresh_phase = dict(self._fresh_phase_context(symbol, snapshot.price))
        data_gaps = tuple(self.feed.incomplete_signal_data(symbol, now_ms, allow_hot=True) or ())
        walls_raw = self.coin_states.book_walls(snapshot, self.feed)
        walls = tuple(dict(w) for w in (walls_raw or ()))
        leverage, mmr = self.feed.leverage_tier(symbol)
        ls_ratios = self.feed.long_short_ratios(symbol)
        spot_act = self.feed.spot_activity(symbol, now_ms)
        univ_status = dict(self.feed.universe_status(symbol) or {})
        premium_hist = self.feed.premium_index_history(symbol)
        mark_basis_hist = self.feed.mark_index_basis_history(symbol)
        mark_idx_raw = self.feed.breakout_mark_index(symbol, now_ms)
        mark_idx = dict(mark_idx_raw) if isinstance(mark_idx_raw, dict) else None
        funding_hist = tuple(self.feed.funding_history(symbol) or ())
        pred_fund = dict(self.feed.predicted_fundings(symbol) or {})
        hlp_pos = self.feed.hlp_position_usd(symbol)
        detached_feed = _DetachedFeedView(
            store=_DetachedStoreView(derivs),
            leverage=leverage,
            mmr=mmr,
            ls_ratios_val=ls_ratios,
            spot_act_val=spot_act,
            univ_status_val=univ_status,
            premium_hist_val=premium_hist,
            mark_basis_hist_val=mark_basis_hist,
            mark_idx_val=mark_idx,
            funding_hist_val=funding_hist,
            pred_fund_val=pred_fund,
            hlp_pos_val=hlp_pos,
            data_gaps_val=data_gaps,
        )
        detached_coin_states = _DetachedCoinStatesView(walls=walls)
        raw_positions = getattr(self.external_snapshot, "hyperliquid_positions", None)
        positions = tuple(raw_positions) if isinstance(raw_positions, list) else raw_positions
        raw_hl_cov = getattr(self.external_snapshot, "hl_wallet_coverage", None)
        hl_cov = dict(raw_hl_cov) if isinstance(raw_hl_cov, dict) else raw_hl_cov
        live = {
            tf: {
                "ts_ms": bar.ts_ms, "open": bar.open, "high": bar.high, "low": bar.low,
                "close": bar.close, "volume": bar.volume,
                "quote_volume": bar.quote_volume, "taker_buy_quote": bar.taker_buy_quote,
            }
            for tf in TIMEFRAME_MS
            if (bar := self.feed.live_candle(symbol, tf)) is not None
            and bar.ts_ms <= now_ms < bar.ts_ms + TIMEFRAME_MS[tf]
        }
        _, raw_books = self.feed.diagnostic_market_inputs(symbol, now_ms, include_trades=False)
        books = {venue: dict(frame) if isinstance(frame, dict) else frame for venue, frame in raw_books.items()}
        pd_st = self.pump_dump_engine.states.get(symbol)
        pd_meta = None
        if pd_st is not None:
            pd_meta = {
                "tags": tuple(pd_st.tags) if pd_st.tags else (),
                "macro_invalidation": pd_st.macro_invalidation or pd_st.last_protected_hl,
                "local_invalidation": pd_st.local_invalidation,
                "local_hl_5m": pd_st.local_hl_5m,
                "local_invalidation_ts_ms": pd_st.local_invalidation_ts_ms,
                "backside_short_plan": pd_st.backside_short_plan,
                "continuation_long_plan": pd_st.continuation_long_plan,
                "pump_trade_plan": pd_st.pump_trade_plan,
            }
        breadth = self.coin_states.core_breadth(self.feed.symbols, now_ms)

        def _compute_hot_payload():
            snap_local = snapshot
            bars_1m = snap_local.candles_1m or ()
            hot_flows = list(hot_flows_init)
            if snap_local.futures_cvd_15m is None and bars_1m:
                recent = [
                    2.0 * b.taker_buy_quote - b.quote_volume
                    for b in bars_1m[-15:]
                    if b.ts_ms + MINUTE >= now_ms - 16 * MINUTE
                    and b.quote_volume is not None and b.taker_buy_quote is not None
                    and math.isfinite(b.quote_volume) and math.isfinite(b.taker_buy_quote)
                    and 0.0 <= b.taker_buy_quote <= b.quote_volume
                ]
                if recent:
                    snap_local = replace(snap_local, futures_cvd_15m=sum(recent))
            if not hot_flows and bars_1m:
                sample_ts = [int(ts) for ts, _ in oi_samples]
                sample_vals = [float(qty) for _, qty in oi_samples]
                cum_perp = 0.0
                for b in bars_1m[-240:]:
                    if (b.quote_volume is not None and b.taker_buy_quote is not None
                            and math.isfinite(b.quote_volume) and math.isfinite(b.taker_buy_quote)
                            and 0.0 <= b.taker_buy_quote <= b.quote_volume):
                        cum_perp += 2.0 * b.taker_buy_quote - b.quote_volume
                    close_ts = b.ts_ms + MINUTE
                    qty = _causal_oi_at(sample_ts, sample_vals, close_ts) if sample_ts else None
                    oi_usd = qty * b.close if qty is not None and b.close > 0 else None
                    hot_flows.append(FlowPoint(ts_ms=close_ts, spot_cvd=None, futures_cvd=cum_perp, oi_usd=oi_usd))

            built_state = build_coin_state(
                snap_local, feed=detached_feed, samples=oi_samples,
                positions=positions, hl_wallet_coverage=hl_cov,
                phase=fresh_phase, coin_states=detached_coin_states, data_gaps=data_gaps,
            )
            tags = dict(built_state.context_tags)
            if tags.get("absorption_ratio") is None and len(bars_1m) >= 6:
                tail = bars_1m[-21:]
                last_bar = tail[-1]
                vol = last_bar.quote_volume
                base = [
                    b.quote_volume for b in tail[:-1]
                    if b.quote_volume is not None and math.isfinite(b.quote_volume) and b.quote_volume > 0
                ]
                if (vol is not None and math.isfinite(vol) and vol > 0 and len(base) >= 5
                        and last_bar.high > last_bar.low and median(base) > 0):
                    tags["absorption_ratio"] = vol / median(base) * (
                        1.0 - min(1.0, abs(last_bar.close - last_bar.open) / (last_bar.high - last_bar.low))
                    )
            if pd_meta is not None and pd_meta["tags"]:
                tags["pump_dump_tags"] = pd_meta["tags"]
            tags["core_breadth"] = breadth
            built_state = replace(built_state, context_tags=tags)
            return snap_local, built_state, hot_flows, thin_book_metrics(bars_1m, None, books, as_of_ms=now_ms)

        snap_local, state_raw, hot_flows, thin_book = await asyncio.to_thread(_compute_hot_payload)
        state = self.coin_states.publish(state_raw)

        def _serialize_hot_snapshot():
            bid = snap_local.bids[0][0] if snap_local.bids else 0.0
            ask = snap_local.asks[0][0] if snap_local.asks else 0.0
            spread = 20_000 * (ask - bid) / (ask + bid) if 0 < bid <= ask else None
            orderbook_ok, wide_spread = primary_book_checklist(snap_local.bids, snap_local.asks)
            market = {
                **thin_book,
                **daily_volume_reference(snap_local),
                "orderbook_wide_spread": wide_spread,
                "risk_tags": ["THIN_BOOK_RISK"] if thin_book["thin_book_risk"] else [],
                "stop_liquidation_magnets": {},
                "spread_bps": spread,
                "derivatives": derivs or None,
                "live_candles": live,
                "price_ts_ms": snap_local.price_ts_ms,
                "flow_anchor_issues": (),
                "latest_anomaly": None,
                "checklist": {
                    "price": snap_local.price is not None,
                    "atr": snap_local.atr_15m is not None,
                    "atr_by_tf": {
                        "15m": snap_local.atr_15m is not None,
                        "1h": snap_local.atr_1h is not None,
                        "4h": snap_local.atr_4h is not None,
                    },
                    "orderbook": "wide_spread" if wide_spread else orderbook_ok,
                    "oi": derivs.get("oi_usd") is not None or bool(oi_samples),
                },
                "universe": {"symbol_contour": state.universe},
                "backside_short_plan": pd_meta["backside_short_plan"] if pd_meta is not None else None,
                "continuation_long_plan": pd_meta["continuation_long_plan"] if pd_meta is not None else None,
                "pump_trade_plan": pd_meta["pump_trade_plan"] if pd_meta is not None else None,
            }
            market["coin_state"] = {
                **state.market_context(),
                **({
                    "macro_invalidation": pd_meta["macro_invalidation"],
                    "local_invalidation": pd_meta["local_invalidation"],
                    "local_hl_5m": pd_meta["local_hl_5m"],
                    "local_invalidation_ts_ms": pd_meta["local_invalidation_ts_ms"],
                    "backside_short_plan": pd_meta["backside_short_plan"],
                    "continuation_long_plan": pd_meta["continuation_long_plan"],
                    "pump_trade_plan": pd_meta["pump_trade_plan"],
                } if pd_meta is not None else {}),
            }
            return CoinAnalysisSnapshot.from_analysis(
                snap_local, state, SimpleNamespace(structure_trends={}, structure_levels=()), [], hot_flows,
                market=market,
            )

        snap_row = await asyncio.to_thread(_serialize_hot_snapshot)
        await self._publish_coin_snapshot(snap_row)

    async def _data_pipeline(self) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        next_zone_prune = 0.0
        while not self._stop.is_set():
            now_ms = _exchange_now_ms()
            if self._history_ready.is_set() and time.monotonic() >= next_zone_prune:
                cutoff = now_ms - 3 * TIMEFRAME_MS["1d"]
                for symbol, zone_id in await self.repo.prune_zone_watches(cutoff, BREAKOUT_WATCH_TFS):
                    completed = self._terminal_zones.get(symbol)
                    if completed is not None:
                        completed.discard(zone_id)
                next_zone_prune = time.monotonic() + 3_600
            self._strategy_pending.clear()
            scheduled = time.monotonic() - self._last_analyzed >= 60
            if self._history_ready.is_set() and (scheduled or self._priority_symbols):
                pending = dict.fromkeys(self.feed.symbols if scheduled else ())
                if scheduled:
                    self._last_analyzed = time.monotonic()
                while pending or self._priority_symbols:
                    if self._priority_symbols:
                        symbol = next(iter(self._priority_symbols))
                        del self._priority_symbols[symbol]
                    else:
                        symbol = next(iter(pending))
                    pending.pop(symbol, None)
                    if symbol not in self.feed.symbols:
                        continue
                    now_ms = _exchange_now_ms()
                    try:
                        snapshot = self.feed.store.build_snapshot(symbol, as_of_ms=now_ms)
                        fresh_phase = self._fresh_phase_context(symbol, snapshot.price)
                        result = await analyze_market(snapshot, self.feed, self.external_snapshot,
                            self.repo,
                            phase_context={**fresh_phase,
                                           "stop_buffer_fraction": self.settings.course_stop_buffer_fraction,
                                           "adverse_flush_oi_pct": self.settings.course_adverse_flush_oi_pct,
                                           **self.feed.pump_regime(symbol)},
                            admit_course=self._admit_course, retire_pending=self._retire_course_pending,
                            coin_states=self.coin_states, level_engine=self._level_engine,
                            publish_snapshot=self._publish_coin_snapshot,
                            bar_decisions=self._course_bar_decisions,
                            archive_decisions=self.course_archive.submit if self.course_archive.enabled else None)
                        gaps = result.get("course_data_gaps", ())
                        self._course_global_gaps.update(gaps)
                        if "1m" in gaps:
                            slot = snapshot.as_of_ms // 60_000
                            if self._gap_slots.get(symbol) != slot:
                                self._gap_slots[symbol] = slot
                                self._unique_gap_slots["symbol_minutes"] += 1
                                if snapshot.as_of_ms % 60_000 < 10_000:
                                    self._unique_gap_slots["first_seen_in_first_10s"] += 1
                            if self._repair_slots.get(symbol) != slot and "history_warmup" not in gaps:
                                missing = self.feed.store.find_candle_gaps(
                                    symbol, "1m", as_of_ms=snapshot.as_of_ms, lookback_bars=14,
                                )
                                # Allow the just-closed bar to arrive before scheduling REST repair.
                                due = [(start, end) for start, end in missing if end <= snapshot.as_of_ms - 10_000
                                       or start < (slot - 1) * 60_000]
                                if due:
                                    self._repair_slots[symbol] = slot
                                    self._unique_gap_slots["repair_requests"] += 1
                                    self.feed.request_minute_repair(symbol, due[0][0], due[-1][1])
                        for tf in result.get("course_affected_tfs", ()):
                            self._course_readiness_skips[tf].update(gaps)
                        strategy_counts = result.get("strategy_results_by_strategy", {})
                        self.reject_diagnostics.record(
                            snapshot.as_of_ms, strategy_counts,
                            result.get("degraded_fields_by_strategy", {}),
                            result.get("structure_decisions", ()),
                            result.get("course_structure_counts"),
                        )
                    except Exception as exc:
                        self._record_error("strategy_evaluation", exc, symbol=symbol, as_of_ms=now_ms)
                        continue
                    try:
                        await self._update_zone_watches(snapshot, result["structure_levels"])
                    except Exception as exc:
                        self._record_error("breakout_watch", exc, symbol=symbol, as_of_ms=now_ms)
                    await asyncio.sleep(0.01)
                if scheduled:
                    try:
                        await self._evaluate_pump_dump_outcomes(now_ms)
                    except Exception as exc:
                        self._record_error("pump_dump_outcomes", exc)
            hot_scheduled = time.monotonic() - self._last_hot_published >= 40.0
            if self.feed is not None and (hot_scheduled or self._priority_hot):
                hot_now_m = time.monotonic()
                core_set = set(self.feed.symbols)
                hot_targets = (
                    (set(self.feed.pinned_symbols) | {s for s, exp in self.feed.hot_symbols.items() if exp > hot_now_m})
                    - core_set
                )
                if hot_scheduled:
                    self._last_hot_published = hot_now_m
                    for sym in sorted(hot_targets):
                        self._priority_hot[sym] = None
                while self._priority_hot:
                    sym = next(iter(self._priority_hot))
                    del self._priority_hot[sym]
                    if sym not in hot_targets:
                        continue
                    try:
                        await self._publish_hot_snapshot(sym, _exchange_now_ms())
                    except Exception as exc:
                        self._record_error("hot_snapshot_publish", exc, symbol=sym)
                    await asyncio.sleep(0.01)
            try:
                await asyncio.wait_for(self._strategy_pending.wait(), timeout=2.0)
            except TimeoutError:
                pass

    async def _diagnose_outcomes(self) -> None:
        from execution.outcome_diagnostics import classify_outcome, diagnosis_deadline

        while not self._stop.is_set():
            now = _exchange_now_ms()
            for raw_row in await self.repo.pending_outcome_diagnostics(now):
                row = raw_row if isinstance(raw_row, dict) else dict(raw_row)
                exit_ts = row.get("exit_ts_ms")
                if not exit_ts:
                    continue
                anchor = ((exit_ts - 1) // MINUTE) * MINUTE
                bars = await asyncio.to_thread(
                    read_closed_candles, Path(self.parquet_path), row["symbol"], "1m", anchor,
                    max(anchor + MINUTE, diagnosis_deadline(row)),
                )
                btc = await asyncio.to_thread(
                    read_closed_candles, Path(self.parquet_path), "BTCUSDT", "1m", anchor - 14 * MINUTE, anchor + MINUTE,
                )
                await self.repo.save_outcome_tags(row["id"], classify_outcome(row, bars, btc))
            for raw_row in await self.repo.pending_missed_diagnostics(now):
                await self._diagnose_missed_trade(raw_row, now)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=180)
            except TimeoutError:
                pass

    async def _diagnose_missed_trade(self, raw_row, now: int) -> None:
        row = raw_row if isinstance(raw_row, dict) else dict(raw_row)
        closed_at = row.get("closed_at_ms")
        if not closed_at:
            return
        interval = TIMEFRAME_MS.get(row.get("structure_tf") or "15m", TIMEFRAME_MS["15m"])
        start = (closed_at + MINUTE - 1) // MINUTE * MINUTE
        end = min(now, start + min(12 * interval, TIMEFRAME_MS["1d"]))
        bars = await asyncio.to_thread(
            read_closed_candles, Path(self.parquet_path), row["symbol"], "1m", start, end,
        )
        sign = 1 if row["direction"] == "LONG" else -1
        touched = any(sign * ((bar.high if sign > 0 else bar.low) - row["tp1_price"]) >= 0 for bar in bars)
        await self.repo.save_missed_tags(row["id"], ["MISSED_BY_TICKS"] if touched else [])

    async def _publish_runtime_system(self) -> None:
        from delivery.web_api import ReadOnlySQLitePool, scalp_projection
        from engine.watchdog import MINUTE_BOUNDARY_GRACE_MS, audit_runtime

        pool = ReadOnlySQLitePool(self.db_path, size=1)
        await pool.open()
        audit = {}
        pid = os.getpid()
        clk_tck = os.sysconf(os.sysconf_names["SC_CLK_TCK"])
        prev_proc_ticks: tuple[float, int, int] | None = None

        def read_proc_metrics() -> dict[str, Any]:
            nonlocal prev_proc_ticks
            rss_bytes = pss_bytes = threads = None
            try:
                for line in Path("/proc/self/status").read_text().splitlines():
                    if line.startswith("VmRSS:"):
                        rss_bytes = int(line.split()[1]) * 1024
                    elif line.startswith("Threads:"):
                        threads = int(line.split()[1])
            except OSError:
                pass
            try:
                for line in Path("/proc/self/smaps_rollup").read_text().splitlines():
                    if line.startswith("Pss:"):
                        pss_bytes = int(line.split()[1]) * 1024
                        break
            except OSError:
                pass
            cpu_pct = main_cpu_pct = None
            try:
                now_mono = time.monotonic()
                proc_parts = Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()
                proc_ticks = int(proc_parts[11]) + int(proc_parts[12])
                mt_parts = Path(f"/proc/{pid}/task/{pid}/stat").read_text().rsplit(")", 1)[1].split()
                mt_ticks = int(mt_parts[11]) + int(mt_parts[12])
                if prev_proc_ticks is not None:
                    prev_t, prev_p, prev_m = prev_proc_ticks
                    dt = now_mono - prev_t
                    if dt > 0.1:
                        cpu_pct = round(100.0 * (proc_ticks - prev_p) / clk_tck / dt, 2)
                        main_cpu_pct = round(100.0 * (mt_ticks - prev_m) / clk_tck / dt, 2)
                prev_proc_ticks = (now_mono, proc_ticks, mt_ticks)
            except (OSError, IndexError, ValueError):
                pass
            return {
                "engine_rss_bytes": rss_bytes,
                "engine_pss_bytes": pss_bytes,
                "engine_threads": threads,
                "engine_cpu_pct": cpu_pct,
                "engine_main_thread_cpu_pct": main_cpu_pct,
            }

        rss_samples: deque[tuple[float, int]] = deque(maxlen=240)
        last_trim_mono = time.monotonic()
        last_wal_noop: tuple[int, int, int] | None = None
        last_wal_check_mono = 0.0
        try:
            while not self._stop.is_set():
                stamp = _exchange_now_ms()
                now_mono = time.monotonic()
                writer = self.recorder.status()
                gaps = self.feed.core_signal_gaps(stamp)
                spot_stale_count, spot_stale_anchors = self.feed.spot_freshness(stamp)
                # Read mutable feed state before awaits can advance it beyond the sample timestamp.
                market_coverage = self.feed.flow_coverage(stamp)
                spot_stale_symbols = self.feed.spot_stale_symbols(stamp)[:5]
                # Grant delivery grace only when the entire preceding candle tail is continuous.
                btc_gaps = gaps.get("BTCUSDT", ())
                pending_btc_closes = tuple(
                    tf for tf in btc_gaps
                    if tf in {"1m", "5m"}
                    and stamp % TIMEFRAME_MS[tf] < MINUTE_BOUNDARY_GRACE_MS
                    and self.feed.store.has_continuous_candles(
                        "BTCUSDT", tf, as_of_ms=stamp - stamp % TIMEFRAME_MS[tf] - 1, min_bars=14,
                    )
                )
                readiness = self._watchdog_monitor.record_readiness(
                    stamp, gaps,
                    other_ready=self._history_ready.is_set() and bool(self.feed.symbols)
                    and writer["worker_running"] and not writer["retrying"]
                    and spot_stale_count <= 10 and not spot_stale_anchors,
                    pending_btc_closes=pending_btc_closes,
                    booting=not bool(self.feed.symbols),
                    warming=not self._history_ready.is_set(),
                )
                if readiness["lifecycle_state"] == "READY":
                    freeze_warm_objects()
                if now_mono - last_trim_mono >= 300.0:
                    await asyncio.to_thread(malloc_trim)
                    self._course_bar_decisions.prune(set(self.feed.symbols) | set(self.feed.hot_symbols))
                    last_trim_mono = now_mono
                if now_mono - last_wal_check_mono >= 60.0:
                    try:
                        last_wal_noop = await self.repo.wal_checkpoint_noop()
                    except Exception as exc:
                        last_wal_noop = None
                        self._record_error("wal_checkpoint_noop", exc, as_of_ms=stamp)
                    last_wal_check_mono = now_mono
                if stamp - audit.get("as_of_ms", 0) >= 180_000:
                    previous_audit = audit
                    audit = await audit_runtime(pool.fetch_all, self.feed, self.recorder, self.db_path, stamp)
                    audit["delta"] = {
                        key: audit[key] - previous_audit[key] if key in previous_audit else None
                        for key in ("wal_bytes", "vst_snapshots", "queue_drops_total")
                    }
                lag_now = asyncio.get_running_loop().time()
                proc_metrics = read_proc_metrics()
                rss_now = proc_metrics.get("engine_rss_bytes")
                rss_slope_mb_per_hr: float | None = None
                if isinstance(rss_now, int):
                    rss_samples.append((now_mono, rss_now))
                    if len(rss_samples) >= 2:
                        dt_hr = (rss_samples[-1][0] - rss_samples[0][0]) / 3600.0
                        if dt_hr >= 0.05:
                            rss_slope_mb_per_hr = round(
                                ((rss_samples[-1][1] - rss_samples[0][1]) / (1024.0 * 1024.0)) / dt_hr, 2,
                            )
                health = {
                    **self._loop_lag.metrics(lag_now),
                    "signal_logic_version": SIGNAL_LOGIC_VERSION,
                    "vst_mode": self.settings.vst_mode,
                    "course_audit": self.course_archive.status(),
                    "course_1m_gap_observations": dict(self._unique_gap_slots),
                    "course_global_data_gaps": dict(self._course_global_gaps),
                    "course_readiness_skips": {tf: dict(counts) for tf, counts in self._course_readiness_skips.items()},
                    "rest_circuit_breaker_openings": {
                        venue: breaker.openings for venue, breaker in self.feed.transport.rest_breakers.items()
                    },
                    "watchdog": {**audit, "readiness": readiness}, "engine_pid": os.getpid(),
                    **proc_metrics,
                    "asyncio_tasks_count": len(asyncio.all_tasks()),
                    "ccxt_clients_count": self.feed.transport.ccxt_ws_clients_count(),
                    "fd_count": read_fd_count(),
                    "cgroup_memory_events": read_cgroup_memory_events(),
                    "rss_slope_mb_per_hr": rss_slope_mb_per_hr,
                    "gc_pause_max_ms": gc_pause_max_ms(reset=True),
                    "sqlite_pending_writes": self.repo.pending_writes,
                    "parquet_queue_depth": self.recorder.pending_records,
                    "wal_checkpoint_noop": (
                        {"busy": last_wal_noop[0], "log": last_wal_noop[1], "checkpointed": last_wal_noop[2]}
                        if last_wal_noop is not None else None
                    ),
                    "lifecycle_state": readiness["lifecycle_state"],
                    "warmup_elapsed_s": readiness["warmup_elapsed_s"],
                    "venues": self.feed.venue_stats(), **asdict(self.feed.stats), "as_of_ms": stamp,
                    "clock_offset_ms": self.feed.clock_offset_ms or 0,
                    "ok": readiness["ok"],
                    "queue_drops_total": self.feed.queue_drops_total,
                    "queue_drops": dict(self.feed.queue_drops),
                    "market_coverage": market_coverage,
                    "queue_drops_by_queue": self.feed.queue_drops_by_queue,
                    "bingx_books": self.feed.bingx_book_health(stamp),
                    "course_core_count": len(self.feed.symbols),
                    "core_symbols": self.feed.symbols,
                    "ready_core_count": len(self.feed.symbols) - len(gaps),
                    "fresh_tickers": self.feed.fresh_ticker_count(stamp),
                    "spot_stale_count": spot_stale_count,
                    "spot_stale_anchors": spot_stale_anchors,
                    "spot_stale_symbols": spot_stale_symbols,
                    "ws_lag_ms": self.feed.stats.latest_ws_delay_ms,
                    "ws_decode_errors": self.feed.stats.decode_errors,
                    "parquet_writer": writer,
                    "runtime_errors": dict(self._runtime_errors),
                    "universe": {key: value for key, value in self.feed.universe_status().items()
                                 if key.endswith("_count") or key in ("pinned", "radar", "hot_tracked")},
                    "minute_status": self.feed.minute_status(),
                    "binance_trade_age_ms": (max(0, stamp - self.feed.last_binance_trade_ms)
                                             if self.feed.last_binance_trade_ms else None),
                    "integrations": self._health_integrations(),
                }
                await self.repo.publish_runtime_snapshot(
                    "system", "health", stamp, meteorjson.dumps(health).decode("utf-8"),
                )
                if self.bot is not None:
                    health_eval = {**health, "loop_lag_window_end_ms": int(lag_now * 1000)}
                    if self._loop_lag.started_at is None or lag_now - self._loop_lag.started_at < WINDOW_SECONDS:
                        health_eval["loop_lag_p95_ms"] = None
                    for alert_key, alert_msg in self._watchdog_monitor.check(health_eval, stamp):
                        try:
                            await self.bot.send(
                                alert_msg,
                                topic="Демо / Сервис",
                                chat_id=self.settings.telegram_system_chat_id,
                                topic_id=self.settings.telegram_system_topic_id,
                                urgent=True,
                            )
                        except Exception as exc:
                            self._record_error(f"watchdog_alert_{alert_key}", exc)
                macro = self.external_snapshot
                if macro is not None:
                    payload = {"as_of_ms": macro.as_of_ms, "metrics": macro.macro, "freshness": macro.macro_freshness}
                    await self.repo.publish_runtime_snapshot("system", "macro", macro.as_of_ms,
                                                             json.dumps(payload, allow_nan=False))
                scalp = await scalp_projection(pool.fetch_all, stamp)
                scalp_json = await asyncio.to_thread(
                    lambda data=scalp: meteorjson.dumps(data, option=meteorjson.OPT_NON_STR_KEYS).decode(),
                )
                await self.repo.publish_runtime_snapshot("system", "scalp", stamp, scalp_json)
                rejects_json = json.dumps(self.reject_diagnostics.snapshot(as_of_ms=stamp), allow_nan=False)
                await self.repo.publish_runtime_snapshot("system", "rejects", stamp, rejects_json)
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=30)
                except TimeoutError:
                    pass
        finally:
            await pool.close()

    async def _publish_coin_snapshot(self, snapshot) -> None:
        events = ()
        payload_json = snapshot.payload_json
        if self.feed is not None:
            store = self.feed.store
            minutes = store.candles(
                snapshot.symbol, "1m", as_of_ms=snapshot.as_of_ms,
                max_items=5, require_taker_buy_quote=False,
            )
            cutoff = snapshot.as_of_ms // MINUTE * MINUTE - 5 * MINUTE
            final_1m = [
                {
                    "ts_ms": bar.ts_ms, "open": bar.open, "high": bar.high,
                    "low": bar.low, "close": bar.close, "volume": bar.volume,
                    "quote_volume": bar.quote_volume, "taker_buy_quote": bar.taker_buy_quote,
                    "bar_status": "final",
                }
                for bar in minutes if bar.ts_ms >= cutoff
            ]

            def _attach_final_1m(raw: str = payload_json, rows: list[dict[str, Any]] = final_1m) -> str:
                payload = meteorjson.loads(raw)
                payload["final_candles_1m"] = rows
                return meteorjson.dumps(payload).decode("utf-8")

            payload_json = await asyncio.to_thread(_attach_final_1m)
            if snapshot.symbol in LIQUIDATION_HISTORY_SYMBOLS:
                events = store.liquidation_points(snapshot.symbol, as_of_ms=snapshot.as_of_ms)
        await self.repo.publish_runtime_snapshot(
            "coin", snapshot.symbol, snapshot.as_of_ms, payload_json, liquidation_events=events,
        )

    async def _refresh_external(self) -> None:
        try:
            self.external_snapshot = await self.external_feeds.fetch()
        except Exception as exc:
            self._record_error("external_feed_refresh", exc)
        else:
            calendar = (self.external_snapshot.macro or {}).get("macro_calendar")
            if isinstance(calendar, list):
                await self.repo.sync_macro_events(calendar, _exchange_now_ms())
        if self.web_app is not None:
            self.web_app.state.external_snapshot = self.external_snapshot
        self._refresh_integration_status()

    async def _persist_asset_metadata(self) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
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

    @staticmethod
    def _pump_outcome_variants(row, label, outcome, args):
        if outcome.failure_tag == "CENSORED_DATA_GAP":
            return {}
        if row["signal_type"] not in SHADOW_SIGNAL_TYPES and row["signal_type"] != "BSE_SHORT":
            return {}
        distances = row["vwap_dist_pct"]
        variants = {}
        for rule, options in (
            ("be_after_1r", {"be_after_1r": True}),
            ("vwap_reclaim_exit", {"reclaim_vwap": row["entry_price"] / (1 + distances / 100)}
             if distances is not None and distances > -100 else None),
        ):
            if options is not None and (variant := evaluate_outcome_horizon(**args, **options)) is not None:
                variants[f"{label}:{rule}"] = variant
        return variants

    async def _evaluate_pump_dump_outcomes(self, now_ms: int) -> None:
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        recent_ms = now_ms - 26 * 3_600_000
        check_archive = self._last_pump_archive_check is None or now_ms - self._last_pump_archive_check >= 3_600_000
        if check_archive:
            self._last_pump_archive_check = now_ms
        expiry_ms = now_ms - 7 * 86_400_000
        since_ms = expiry_ms if check_archive else recent_ms
        pending = await self.repo.pending_pump_dump_signals(since_ms=since_ms)
        if check_archive:
            pending.extend(await self.repo.pending_pump_dump_signals(since_ms=0, before_ms=expiry_ms, limit=100))
        archive_rows = {}
        for row in pending:
            if row["direction"] not in {"LONG", "SHORT"}:
                continue
            done = set((row.get("done_horizons") or "").split(","))
            ts_ms = row["ts_ms"]
            require_entry = row["outcome_method"] == "entry_touch_v2"
            cfg = self.pump_dump_engine.config
            legacy = row["outcome_method"] is None and row["config_hash"] not in {cfg.config_hash, cfg.legacy_config_hash}
            for label, h_ms in OUTCOME_HORIZONS.items():
                start, end = outcome_window(ts_ms, h_ms, legacy=legacy)
                if label in done or now_ms < end:
                    continue
                try:
                    candles = await self._load_outcome_candles(
                        row["symbol"], ts_ms, start, end, recent_ms, expiry_ms, archive_rows, since_ms, now_ms,
                    )
                except Exception as exc:
                    self._record_error("pump_dump_outcome_candles", exc, symbol=row["symbol"])
                    continue
                args = {
                    "direction": row["direction"], "entry_price": row["entry_price"],
                    "candles_1m": candles, "ts_ms": ts_ms, "horizon_ms": h_ms,
                    "sl_price": row["sl_price"], "tp1_price": row["tp1_price"], "legacy_window": legacy,
                    "require_entry": require_entry, "cost_pct": pump_round_trip_cost_pct(row["spread_bps"]),
                }
                outcome = evaluate_outcome_horizon(**args)
                if outcome is None and ts_ms < expiry_ms:
                    outcome = HorizonOutcome(None, None, None, "CENSORED_DATA_GAP")
                if outcome is not None:
                    variants = self._pump_outcome_variants(row, label, outcome, args)
                    await self.repo.record_pump_dump_outcome(
                        row["signal_id"], label, now_ms, row["entry_price"], outcome, variants=variants,
                    )

    async def _vst_snapshot_retention_loop(self) -> None:
        while not self._stop.is_set():
            stamp = time.time_ns() // 1_000_000
            while not self._stop.is_set() and await self.repo.prune_vst_snapshots(stamp):
                await asyncio.sleep(0.25)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=15 * 60)
            except TimeoutError:
                pass

    async def _bingx_vst_loop(self) -> None:
        if self.settings.vst_mode != "active":
            return
        key, secret = self.settings.bingx_api_key, self.settings.bingx_api_secret
        if not (key and secret):
            raise RuntimeError("BingX demo mode is active without credentials")
        watermark = await self.repo.get_or_init_vst_watermark(_exchange_now_ms())
        async with BingXVSTClient(key, secret) as client:
            self._vst_client = client
            adapter = BingXVSTAdapter(
                client, self.repo, self.settings, self._vst_status,
                signal_data_complete=lambda symbol: not self._core_data_gaps(symbol),
                observed_entry_touch=self.feed.trade_touches.entry_touch,
                closed_candles=lambda symbol, tf, as_of_ms: self.feed.store.candles(
                    symbol, tf, as_of_ms=as_of_ms, max_items=60, require_taker_buy_quote=False,
                ),
            )
            await self._reconcile_demo_until_stopped(adapter, watermark)

    async def _reconcile_demo_until_stopped(self, adapter: BingXVSTAdapter, watermark: int) -> None:
        while not self._stop.is_set():
            self._vst_pending.clear()
            try:
                await adapter.step(watermark)
            except (VSTRejected, VSTUnavailable) as exc:
                if self._vst_status.get("last_error") != str(exc):
                    logger.warning("BingX VST reconcile: %s", exc)
                self._vst_status.update(authenticated=False, submission_enabled=False, last_error=str(exc))
                await asyncio.sleep(20)
            else:
                if not self._vst_pending.is_set():
                    try:
                        await asyncio.wait_for(self._vst_pending.wait(), timeout=3)
                    except TimeoutError:
                        pass

    def _health_integrations(self) -> dict[str, Any]:
        self._refresh_integration_status()
        hl = dict(self.integrations.get("hyperliquid") or {})
        return {
            "telegram": {
                "enabled": bool(self.settings.telegram_token and self.settings.telegram_chat_id),
                "trade_followup_enabled": self.settings.telegram_trade_followup_enabled,
                "minute_alerts_enabled": self.bot is not None and self.bot.minute_alerts_enabled(),
                "raw_zone_alerts_enabled": self.bot is not None and self.settings.tg_send_raw_zone_alerts,
            },
            "bingx_vst": {key: self._vst_status.get(key) for key in (
                "enabled", "vst_mode", "authenticated", "last_reconcile_ms", "open_positions_count", "open_orders_count",
            )},
            "macro": dict(self.integrations.get("macro") or {}),
            "hyperliquid": hl,
        }

    def _refresh_integration_status(self) -> None:
        macro = getattr(self.external_snapshot, "macro", {}) or {}
        available_macro = [key for key, value in macro.items() if value is not None]
        topics_missing = [topic for topic in TOPICS if topic not in self.settings.telegram_topic_ids]
        hl = self.external_feeds.hyperliquid
        self.integrations.update({
            "telegram": {
                "enabled": self.bot is not None,
                "trade_followup_enabled": self.settings.telegram_trade_followup_enabled,
                "trade_followup_watermark_ms": self._followup_watermark_ms,
                "token_present": bool(self.settings.telegram_token),
                "chat_id_present": bool(self.settings.telegram_chat_id),
                "topics_configured": len(self.settings.telegram_topic_ids),
                "topics_missing": topics_missing,
                "minute_alerts_enabled": self.bot.minute_alerts_enabled() if self.bot is not None else False,
                "terminal_zone_alert_route": (
                    (self.bot.zone_alert_topic() or "main_chat_without_thread_id")
                    if self.bot is not None and self.settings.tg_send_raw_zone_alerts else None
                ),
                "topics_fallback": {
                    topic: ("main_chat_without_thread_id" if topic == "Коллы дня" or (
                        topic == MINUTE_ALERT_TOPIC and self.settings.send_minute_alerts_to_main
                    ) else "no_automatic_fallback") for topic in topics_missing
                },
                "warning": ("Минутные алерты отключены без топика «Паттерны» или SEND_MINUTE_ALERTS_TO_MAIN"
                            if self.bot is not None and not self.bot.minute_alerts_enabled() else None),
                "poll_errors": self.bot.poll_errors if self.bot is not None else 0,
                "last_success_ms": self.bot.last_success_ms if self.bot is not None else None,
            },
            "bingx_vst": self._vst_status,
            "macro": {
                "configured_sources": list(DEFAULT_MACRO_ENDPOINTS),
                "available_metrics": available_macro,
                "unavailable_metrics": [key for key in DEFAULT_MACRO_ENDPOINTS if key not in available_macro],
                "feed_errors": self.external_feeds.macro.error_count,
                "errors_by_source": dict(self.external_feeds.macro.errors_by_source),
                "last_error_by_source": dict(self.external_feeds.macro.last_error_by_source),
            },
            "hyperliquid": {
                "public_info_available": bool(
                    hl.wallets and (
                        hl.last_batch_successful_wallets > 0
                        or hl.last_batch_positions > 0
                        or bool(hl._position_cache)
                    )
                ),
                "configured_wallets": len(hl.wallets),
                "cached_wallets": len(hl._position_cache),
                "batch_size": hl.wallet_batch_size,
                "last_batch_successful_wallets": hl.last_batch_successful_wallets,
                "last_batch_failed_wallets": hl.last_batch_failed_wallets,
                "positions_in_snapshot": hl.last_batch_positions,
                "last_refresh_ms": getattr(self.external_snapshot, "as_of_ms", None),
                "catalog_loaded": getattr(self.external_snapshot, "hyperliquid_catalog_loaded", None),
                "errors_by_reason": dict(hl.errors_by_reason),
            },
        })

    async def _external_refresh_loop(self) -> None:
        while not self._stop.is_set():
            await self._refresh_external()
            self._external_first_refresh.set()
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=300)
            except TimeoutError:
                pass

    async def _macro_reminders_loop(self) -> None:
        if self.bot is None:
            raise RuntimeError(TELEGRAM_BOT_NOT_INITIALIZED)
        await self._external_first_refresh.wait()
        moscow = timezone(timedelta(hours=3))
        while not self._stop.is_set():
            for event_id, ack in tuple(self._macro_acks.items()):
                await self.repo.mark_macro_notified(event_id, *ack)
                self._macro_acks.pop(event_id)
            now = _exchange_now_ms()
            for row in await self.repo.due_macro_events(now + 15 * MINUTE, now + 20 * MINUTE):
                stamp = _exchange_now_ms()
                left = (row["ts_ms"] - stamp) // MINUTE
                if left < 15:
                    continue
                release = datetime.fromtimestamp(row["ts_ms"] / 1000, tz=moscow).strftime("%H:%M")
                name = escape(row["event_name"])
                forecast, previous = (escape(str(row[key])) if row[key] not in (None, "") else "—"
                                      for key in ("forecast", "previous"))
                message = await self.bot.send(
                    f"💼 Через {left} мин ({release} МСК) — {name} · важность {row['impact']}"
                    f" · прогноз {forecast} / пред. {previous}", topic="Новости и макро / Календарь",
                )
                event_id = row["event_id"]
                ack = _exchange_now_ms(), message["message_id"]
                self._macro_acks[event_id] = ack
                await self.repo.mark_macro_notified(event_id, *ack)
                self._macro_acks.pop(event_id)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=30)
            except TimeoutError:
                pass

    def _make_telegram(self) -> Optional[TelegramBot]:
        token = self.settings.telegram_token
        chat_id = self.settings.telegram_chat_id
        if not token or not chat_id:
            return None
        if self.feed is None or self.renderer is None:
            raise RuntimeError('Market feed or chart renderer is not initialized')

        async def coin4h(symbol: str) -> tuple[bytes, str] | str:
            snap = await self.feed.on_demand_rest(symbol)
            caption = f"Разбор {snap.symbol} · цена {snap.price if snap.price is not None else '—'}"
            try:
                async with asyncio.timeout(8):
                    selection = await asyncio.to_thread(LevelEngine().build, snap)
                    card = await self.renderer.render("coin4h", {
                        "symbol": snap.symbol, "candles": closed_series(snap, "4h", lookback=100),
                        "zones": self._level_engine.course_chart_zones(snap, selection.structure_levels, "4h"),
                    })
            except (ValueError, TimeoutError):
                return caption
            return card.png, caption

        async def liq(symbol: str) -> dict[str, Any]:
            snap = await self.feed.on_demand_rest(symbol)
            leverage, mmr = self.feed.leverage_tier(snap.symbol)
            ls_ratios = self.feed.long_short_ratios(snap.symbol)
            cex = cex_input_from_binance_quantity(
                snap, self.feed.pump_dump_oi(snap.symbol),
                max_leverage=leverage, maintenance_margin_pct=mmr, long_short_ratios=ls_ratios,
            )
            result = LiquidationMapEngine().build(as_of_ms=snap.as_of_ms, reference_price=snap.price,
                hyperliquid_positions=getattr(self.external_snapshot, "hyperliquid_positions", None),
                hl_wallet_coverage=getattr(self.external_snapshot, "hl_wallet_coverage", None),
                cex=cex, tick_size=snap.tick_size, atr_1h=snap.atr_1h, symbol=snap.symbol)
            return {"symbol": symbol, "top_magnet": result.top_magnet.price if result.top_magnet else None,
                    "bottom_magnet": result.bottom_magnet.price if result.bottom_magnet else None,
                    "cascade_threshold": result.cascade_threshold}

        return TelegramBot(token=token, chat_id=chat_id,
                           topic_ids=self.settings.telegram_topic_ids,
                           send_minute_alerts_to_main=self.settings.send_minute_alerts_to_main,
                           repository=self.repo, command_handlers={"coin4h": coin4h, "liq": liq})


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
        parser.add_argument("--mode", choices=("all", "engine", "delivery"), default="all")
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
