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




class DetectorPipelineMixin:
    # Dynamically composed into EdgeHunterApp.
    def __getattr__(self, name: str) -> Any: ...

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
            if symbol in self.feed.symbols:
                self._schedule_strategy(symbol)
            if channel == "internal_trigger":
                self.feed.minute_counts["internal_trigger"] += 1
        if opened and self.feed is not None:
            self.feed.touch_pin(symbol, confirmed=False)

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
                    if stamp not in evidence and index is not None:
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

    async def _phase_closes(self):
        if self.feed is None:
            raise RuntimeError(MARKET_FEED_NOT_INITIALIZED)
        await self._history_ready.wait()
        for symbol in self.feed.symbols:
            self.feed.enqueue_phase_close(symbol)
        while not self._stop.is_set():
            item = await self.feed.phase_closes.get()
            self.feed.phase_closes.task_done()
            if isinstance(item, tuple) and len(item) == 3 and isinstance(item[2], str):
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

    @staticmethod
    def _pump_outcome_variants(row, label, outcome, args):
        if outcome.failure_tag == "CENSORED_DATA_GAP":
            return {}
        if row["signal_type"] not in SHADOW_SIGNAL_TYPES:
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

