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
from collections.abc import AsyncIterator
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




class DataPipelineMixin:
    # Dynamically composed into EdgeHunterApp.
    def __getattr__(self, name: str) -> Any: ...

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

        async def archive_rows(read_many, read_one, label, *window, symbol_batch=8) -> AsyncIterator[tuple[str, Any]]:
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
                "local_invalidation_ts_ms": pd_st.local_invalidation_ts_ms,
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
                "pump_trade_plan": pd_meta["pump_trade_plan"] if pd_meta is not None else None,
            }
            market["coin_state"] = {
                **state.market_context(),
                **({
                    "macro_invalidation": pd_meta["macro_invalidation"],
                    "local_invalidation": pd_meta["local_invalidation"],
                    "local_invalidation_ts_ms": pd_meta["local_invalidation_ts_ms"],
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
                assert self.feed is not None
                pending = dict.fromkeys(self.feed.symbols if scheduled else ())
                if scheduled:
                    self._last_analyzed = time.monotonic()
                batch: list[str] = []
                seen_batch: set[str] = set()
                while self._priority_symbols:
                    sym = next(iter(self._priority_symbols))
                    del self._priority_symbols[sym]
                    if sym in self.feed.symbols and sym not in seen_batch:
                        seen_batch.add(sym)
                        batch.append(sym)
                for sym in pending:
                    if sym in self.feed.symbols and sym not in seen_batch:
                        seen_batch.add(sym)
                        batch.append(sym)
                sem = asyncio.Semaphore(8)

                async def _process_symbol(symbol: str) -> None:
                    assert self.feed is not None
                    async with sem:
                        if self._stop.is_set():
                            return
                        sym_now_ms = _exchange_now_ms()
                        try:
                            snapshot = self.feed.store.build_snapshot(symbol, as_of_ms=sym_now_ms)
                            fresh_phase = self._fresh_phase_context(symbol, snapshot.price)
                            result = await analyze_market(
                                snapshot, self.feed, self.external_snapshot, self.repo,
                                phase_context={**fresh_phase,
                                               "stop_buffer_fraction": self.settings.course_stop_buffer_fraction,
                                               "adverse_flush_oi_pct": self.settings.course_adverse_flush_oi_pct,
                                               **self.feed.pump_regime(symbol)},
                                admit_course=self._admit_course, retire_pending=self._retire_course_pending,
                                coin_states=self.coin_states, level_engine=self._level_engine,
                                publish_snapshot=self._publish_coin_snapshot,
                                bar_decisions=self._course_bar_decisions,
                                archive_decisions=self.course_archive.submit if self.course_archive.enabled else None,
                            )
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
                                    due = [(start, end) for start, end in missing if end <= snapshot.as_of_ms - 10_000
                                           or start < (slot - 1) * 60_000]
                                    if due:
                                        self._repair_slots[symbol] = slot
                                        self._unique_gap_slots["repair_requests"] += 1
                                        self.feed.request_minute_repair(symbol, due[0][0], due[-1][1])
                            if "history_warmup" not in gaps:
                                for gap_tf in ("5m", "15m", "1h", "4h"):
                                    if gap_tf in gaps:
                                        for g_start, g_end in self.feed.store.find_candle_gaps(
                                            symbol, gap_tf, as_of_ms=snapshot.as_of_ms, lookback_bars=24,
                                        ):
                                            self.feed.request_candle_repair(symbol, gap_tf, g_start, g_end)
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
                            self._record_error("strategy_evaluation", exc, symbol=symbol, as_of_ms=sym_now_ms)
                            return
                        try:
                            await self._update_zone_watches(snapshot, result["structure_levels"])
                        except Exception as exc:
                            self._record_error("breakout_watch", exc, symbol=symbol, as_of_ms=sym_now_ms)

                if batch:
                    await asyncio.gather(*(_process_symbol(sym) for sym in batch))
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

    async def _external_refresh_loop(self) -> None:
        while not self._stop.is_set():
            await self._refresh_external()
            self._external_first_refresh.set()
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=300)
            except TimeoutError:
                pass

