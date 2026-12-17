"""EdgeHunter v2 runtime pipeline module."""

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
from execution.bingx_vst_executor import (
    BingXVSTClient,
    BingXVSTError,
    BingXVSTExecutor,
    BingXVSTUnavailable,
    OrderIntent,
    persist_queued_intent,
)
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




class ExecutionAndHealthMixin:
    # Dynamically composed into EdgeHunterApp.
    def __getattr__(self, name: str) -> Any: ...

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
        from strategies.course import check_live_entry_gate
        live_price = None
        if self.feed is not None and hasattr(self.feed, "store"):
            market = self.feed.store.latest_market(plan.symbol)
            if market is not None and len(market) > 1:
                live_price = market[1]
        if live_price is not None:
            gate_reject = check_live_entry_gate(plan, live_price, getattr(plan, "structure_atr", None))
            if gate_reject is not None:
                return gate_reject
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
                await self._enqueue_vst_intent(plan, as_of_ms)
            self._vst_pending.set()
        return reason

    async def _enqueue_vst_intent(self, plan: Any, as_of_ms: int) -> None:
        if self.settings.vst_mode != "active":
            return
        from core.trading_rules import order_expiry_ms, resolve_target_price
        if plan.entry is None or plan.sl is None or plan.tp1 is None:
            logger.warning("Skipping VST OrderIntent for %s: incomplete plan levels (entry=%s sl=%s tp1=%s)",
                           plan.symbol, plan.entry, plan.sl, plan.tp1)
            return
        entry_mode = getattr(plan, "entry_mode", "limit")
        order_type = "MARKET" if entry_mode == "next_open" else "LIMIT"
        tf = getattr(plan, "structure_tf", "15m")
        is_counter = bool(getattr(plan, "tp1_full", False))
        risk_mult = 0.5 if (tf == "15m" or is_counter) else 1.0
        expires_at = order_expiry_ms(as_of_ms, tf, entry_mode)
        tp1_val = float(plan.tp1)
        tp2_val = float(plan.tp2) if getattr(plan, "tp2", None) is not None else None
        target_val = resolve_target_price(tp1_price=tp1_val, tp2_price=tp2_val, tp1_full=is_counter)
        if target_val is None:
            logger.warning("Skipping VST OrderIntent for %s: resolved target_price is None", plan.symbol)
            return
        intent = OrderIntent(
            intent_id=f"vst:{plan.signal_id}",
            signal_id=plan.signal_id,
            symbol=plan.symbol,
            direction=plan.direction,
            timeframe=tf,
            order_type=order_type,
            entry_price=float(plan.entry),
            sl_price=float(plan.sl),
            tp1_price=tp1_val,
            tp2_price=tp2_val,
            target_price=float(target_val),
            risk_multiplier=risk_mult,
            created_at_ms=as_of_ms,
            expires_at_ms=int(expires_at),
        )
        await asyncio.to_thread(persist_queued_intent, self.db_path, intent)

    def _watch_course_entry(self, row):
        if row.get("admitted_at_ms") is not None and row.get("entry_price"):
            self.feed.trade_touches.watch_entry(
                row["signal_id"], row["symbol"], row["direction"], row["entry_price"], row["admitted_at_ms"],
            )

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
                if now_mono - last_wal_check_mono >= 300.0:
                    try:
                        last_wal_noop = await self.repo.wal_checkpoint("PASSIVE")
                    except Exception as exc:
                        last_wal_noop = None
                        self._record_error("wal_checkpoint_passive", exc, as_of_ms=stamp)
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
        client = BingXVSTClient(key, secret)
        self._vst_client = client
        executor = BingXVSTExecutor(client, self.db_path, self.settings, self._vst_status)
        try:
            await executor.start()
            await self._run_vst_executor_until_stopped(executor)
        finally:
            await executor.stop()
            self._vst_client = None

    async def _run_vst_executor_until_stopped(self, executor: BingXVSTExecutor) -> None:
        last_reconcile = 0.0
        while not self._stop.is_set():
            try:
                await executor.process_queued_intents()
                if time.monotonic() - last_reconcile >= 45.0:
                    await executor.reconcile()
                    last_reconcile = time.monotonic()
            except (BingXVSTError, BingXVSTUnavailable) as exc:
                if self._vst_status.get("last_error") != str(exc):
                    logger.warning("BingX VST executor error: %s", exc)
                self._vst_status.update(authenticated=False, submission_enabled=False, last_error=str(exc))
                await asyncio.sleep(15)
                continue
            except Exception as exc:
                logger.exception("Unexpected error in BingX VST executor loop: %s", exc)
                self._record_error("bingx_vst_executor", exc)
                self._vst_status["last_error"] = f"{type(exc).__name__}: {str(exc)[:180]}"
                await asyncio.sleep(5)
                continue
            self._vst_pending.clear()
            try:
                await asyncio.wait_for(self._vst_pending.wait(), timeout=5.0)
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
                "macro_feed_ok": self.external_feeds.macro.error_count == 0 and bool(available_macro),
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

