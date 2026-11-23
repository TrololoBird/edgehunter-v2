import asyncio
import html
import json
import logging
import math
import errors
import os
import platform
import statistics
import time
import zlib
import copy
from types import SimpleNamespace
from collections import deque
from typing import Dict, List, Optional, Set, Tuple

import polars as pl

from config import CONFIG
from core.regime import tag as rule_regime
from levels import RESAMPLE_QUALITY, atr_of, resample
from positioning import Positioning
import scenarios
from macro import Macro
from storage import atomic_write
from watchdog import LoopWatchdog
from zones import RawLevel, build_raw, merge
from fetcher import DataFetcher, MarketData
from flow import FUTURES_VENUES
from indicators import (TIER0_COLUMNS, calculate_tier0_metrics, compute_indicators_batch, merge_live_candle, minute_delta,
                        seasonal_scale)
from notifier import Notifier
from scorer import MarketEventScorer, score_closed, signals_from_rows
from strategies import STRATEGIES, confirm
from strategies.structure import PART_COLUMNS, build_maps, part_candles, trend_w_of
from netstate import NETWORK
from extdata import us_session
from memory_guard import pressured, snapshot as memory_snapshot
from task_supervisor import TaskSupervisor
from signal_priority import SignalBatcher
from signal_book import SignalBook, TrackedSignal
from strategies.strategy_levels import closed_bars, level_bounds, ls_share
from strategies.scalp_confluence import h1_extreme_details

logger = logging.getLogger(__name__)



def play_alert_sound(level: str = "normal"):
    """Play Windows system sound asynchronously (non-blocking)."""
    if platform.system() != "Windows":
        return
    try:
        import winsound
        if level == "high":
            winsound.PlaySound("SystemHand", winsound.SND_ALIAS | winsound.SND_ASYNC)
        else:
            winsound.PlaySound("SystemAsterisk", winsound.SND_ALIAS | winsound.SND_ASYNC)
    except Exception as e:
        errors.report('scanner.play_alert_sound', e, "Could not play sound")


def _orb_shadow_row(found: Dict):
    """eng-150: what journal.record_entry reads of a card, for the 13:30 UTC ORB variant (vetoed 'variant_orb_open',
    the stop the opposite Stretch level, no targets: the replay's hold8_r measures it)."""
    from types import SimpleNamespace
    sig = dict(found)
    return SimpleNamespace(symbol=found['symbol'], direction=found['direction'], group_key=found['setup'], mode='orb',
                           sig=sig, levels={'entry': found['anchor_level'], 'sl': found['anchor_extreme'],
                                            'tp1': None, 'tp2': None, 'tp3': None},
                           plan={'no_tp': True, 'tf': '15m'}, entered_at=found['event_ts'] / 1000,
                           created=found['anchor_ts'] / 1000, vetoed='variant_orb_open', confirms={},
                           of_confirm=None, limit_variant=False, is_benchmark_variant=True)


def make_entry_intent(s):
    """Freeze the small mutable card fields before scheduling executor work."""
    return SimpleNamespace(
        symbol=s.symbol, group_key=s.group_key, mode=s.mode, direction=s.direction,
        created=getattr(s, 'created', None), entered_at=getattr(s, 'entered_at', None),
        last_price=getattr(s, 'last_price', None), vetoed=bool(getattr(s, 'vetoed', False)),
        finished=bool(getattr(s, 'finished', False)),
        levels=copy.deepcopy(getattr(s, 'levels', None)),
        plan=copy.deepcopy(getattr(s, 'plan', None)),
        sig=dict(getattr(s, 'sig', None) or {}),
        units=list(getattr(s, 'units', None) or []),
        is_benchmark_variant=bool(getattr(s, 'is_benchmark_variant', False)),
    )

class _FrameLookup:
    """
    dict-like .get(symbol, include_live=False) for the tracked cards.  Closed 15m candles are the default; only a
    strategy that explicitly opts into ``follows_live_candle`` receives the in-progress OHLC.
    `parts` = the closed frame split per symbol once per heavy pass: filtering the whole universe's frame for every
    card on every scan blocked the event loop for over a second with ~40 cards.
    """

    def __init__(self, parts: Dict[str, pl.DataFrame], markets: Dict[str, MarketData]):
        self.parts = parts
        self.markets = markets
        self._memo: Dict[tuple, Optional[pl.DataFrame]] = {}

    def get(self, symbol: str, include_live: bool = False) -> Optional[pl.DataFrame]:
        # one lookup serves one scan: a coin's frame is built once however many cards / gates ask for it
        cache_key = (symbol, bool(include_live))
        if cache_key in self._memo:
            return self._memo[cache_key]
        part = self.parts.get(symbol)
        if part is None or part.is_empty():
            self._memo[cache_key] = None
            return None
        md = self.markets.get(symbol)
        live = md.live_candle('futures') if include_live and md else None
        if live and live['timestamp'] > part['timestamp'][-1]:
            # (measured: this diagonal concat ~2 ms; part.clear(1) + vstack of the ~110-column frame 67 ms)
            row = {c: live.get(c) for c in ('timestamp', 'open', 'high', 'low', 'close')}
            row.update(symbol=symbol, atr=part['atr'][-1])
            part = pl.concat([part, pl.DataFrame([row])], how='diagonal_relaxed')
        self._memo[cache_key] = part
        return part


def _rr_text(lv: Dict) -> str:
    """R:R for a log line: to TP1 and blended, or 'none' (the Turtles have no target: rr_tp1 None crashed the entry's
    output and its demo order, live AAVE 2026-10-02 04:33)."""
    if lv.get('rr_tp1') is None:
        return 'none (trailing exit)'
    blend = lv.get('rr_blend')
    return f"{lv['rr_tp1']:.1f}" + (f" (blended {blend:.1f})" if blend is not None else '')




class Scanner:
    """
    Orchestration:
    - Tier-0 loop (every check_interval_sec): raw impulse metrics from the streams of every venue, anomaly flags
      with hysteresis, hot symbols (order books / Hyperliquid trades), footprints of cards in the zone;
    - scan loop (every scan_interval_sec): merge kline rows; the heavy Polars pass (indicators + phase scores of
      CLOSED 15m candles) only runs when a candle closed or history changed; the light pass every scan joins the
      cached scores with live Tier-0 metrics, feeds the signal book, journal, notifications and dashboard;
    - universe loop: re-selects the top symbols hourly; state loop: persists open cards / whale histograms.
    """

    def __init__(self, journal=None):
        self.fetcher = DataFetcher()
        self.health: Dict = {}                   # the last Health reading (/api/health)
        self.scorer = MarketEventScorer()
        self.web = None   # webui.WebUI, attached by main.py
        self.journal = journal
        self.notifier = Notifier()
        self.notifier.check = self._entry_still_actionable
        from executor import DemoExecutor
        self.demo = DemoExecutor()
        self.demo.alert = lambda text: self.notifier.post(html.escape(text), topic='demo')
        self.demo.card_is_open = lambda card_id: not getattr(self, '_state_loaded', False) or any(
            card_id in (f"{s.symbol}|{s.group_key}|{int(s.entered_at or 0)}", f"{s.symbol}|{s.group_key}|c{int(s.created)}")
            and not s.finished for s in self.book.signals.values())
        self._limits_synced = 0.0
        from extdata import ExternalData
        self.ext = ExternalData(self.fetcher)
        self.fetcher.external_data = self.ext
        self.book = SignalBook()
        self.market_data: Dict[str, MarketData] = {}
        self._running = False
        self._tasks: List[asyncio.Task] = []
        self._baseline_task: Optional[asyncio.Task] = None
        self._started_at = time.time()
        self._previous_keys: Set[Tuple[str, str]] = set()
        # Heavy-pass cache: closed-candle rows per symbol, the closed futures indicator frame, its signature
        self._rows: Dict[str, Dict] = {}
        self._cb_median: Optional[float] = None        # the universe's median Coinbase premium (the USDT basis)
        self._futures_closed = pl.DataFrame()
        self._frame_parts: Dict[str, pl.DataFrame] = {}
        self._heavy_signature = None
        self.last_heavy_sec = 0.0
        self.last_scan_sec = 0.0
        self.last_tier0_sec = 0.0
        # Aggregated multi-venue futures / extra-spot flow per closed 15m candle: symbol -> deque[(ts, fut, spot)]
        self._agg_hist: Dict[str, deque] = {}
        self._agg_last_ts: Dict[str, int] = {}
        self._hot: List[str] = []
        # Deterministic regime is telemetry only; it never vetoes a signal.
        self.regime: Optional[str] = 'unknown'
        self._background: set = set()
        # Level maps (zones.py) of coins with open cards: symbol -> raw levels, and the inputs they were built from
        self.watchdog = LoopWatchdog()
        self.positioning = Positioning(self.fetcher)
        self.macro = Macro()
        # wide watch (eng-57): 1h candles of every Binance perpetual OUTSIDE the universe -> pump / dump monitor + journal
        self._level_raw: Dict[str, List[RawLevel]] = {}
        self._level_sig: Dict[str, tuple] = {}
        self.book.levels_of = self._levels_of
        # 1h candles of the coin: the 8 days every coin has (hourly), else a card coin's level-map history
        self.book.daily_of = lambda symbol: (lambda md: md.d1 if md else None)(self.market_data.get(symbol))
        self.book.tf_atr_of = self._tf_atrs
        self.book.h4_of = lambda symbol: (lambda md: md.h4 if md else None)(self.market_data.get(symbol))
        self.book.htf_of = lambda symbol: (lambda md: (md.h1 or md.htf_klines) if md else None)(self.market_data.get(symbol))
        self.book.context_of = lambda symbol: self._contexts.get(symbol)
        self.book.band_of = self._opposite_band
        # eng-137 (audit A02): the entry minute judged on the trades after the entry
        self.book.track_from = self.fetcher.track_from
        self.book.tracked_of = self.fetcher.tracked_of
        self.book.untrack = self.fetcher.untrack
        self.book.plan_key_of = self._plan_key
        self.book.map_ready_of = self._level_map_ready
        self.book.btc_bias_of = self._btc_bias
        self.book.market_state_of = lambda: self.market_state
        self._micro: Dict[str, tuple] = {}
        self.fetcher.log_liquidations = self.journal is not None
        # Generic market context derived from closed-candle maps for telemetry and position management.
        self._contexts: Dict[str, object] = {}
        self.market_state: Dict[str, float] = {}
        self._quick_raw: Dict[str, List[RawLevel]] = {}
        self._context_poll = 0.0
        self._context_sig: Dict[str, tuple] = {}
        # crypto_maniac's OI robot: the last final minute checked and the last signal per coin (his 3h cooldown)
        self._context_task: Optional[asyncio.Task] = None
        self._maps_pool = None          # ProcessPoolExecutor (one worker) for level maps: see _maps_executor
        self._recorder_pool = None      # isolated from maps: recording must survive a map-worker crash
        self._pool_metrics = {
            'maps_passes': 0, 'maps_jobs': 0, 'maps_payload_bytes': 0,
            'maps_wall_ms': 0.0, 'maps_max_payload_bytes': 0,
            'maps_max_wall_ms': 0.0, 'maps_broken': 0,
        }
        self._rank_cache: tuple = (0.0, {})

    async def initialize(self):
        logger.info("Initializing scanner...")
        # The watchdog covers the start-up too (market lists, symbol checks run on this loop)
        self._heartbeat_task = asyncio.create_task(self.watchdog.heartbeat(), name='scanner-watchdog-heartbeat')
        self.watchdog.start()
        await self.fetcher.initialize()
        # The venues' instrument lists first: the universe is the candidates' data-complete subset, and their
        # mappings are price-checked against Binance before anything is subscribed
        candidates = await self.fetcher.fetch_candidates()
        self.fetcher.symbol_map.set_universe({s: self.fetcher.futures_exchange.markets[s] for s in candidates
                                              if s in self.fetcher.futures_exchange.markets})
        await self.fetcher.load_venues()
        symbols = self.fetcher.select_universe(candidates)
        self._load_state()
        # Coins with open cards stay in the universe until their cards finish (as on the hourly refresh); a restored
        # card on a coin that left the top list had no data and broke the hot-symbol update
        carried = sorted({s.symbol for s in self.book.signals.values() if not s.finished} - set(symbols))
        carried = [s for s in carried if s in self.fetcher.futures_exchange.markets]
        if carried:
            logger.info(f"Keeping {len(carried)} coins with open cards outside the top list: {carried[:10]}")
            symbols = symbols + carried
        self.market_data = self.fetcher.create_market_data(symbols)

        # Streams first: Tier-0 warms up while the candle history downloads in the background
        await self.fetcher.start_websockets(symbols)
        self.watchdog.arm()
        self._started_at = time.time()
        self._baseline_task = asyncio.create_task(self.fetcher.fetch_rest_baselines(symbols), name='fetcher-rest-baselines')
        self._positioning_tasks = await self.positioning.start()
        logger.info(f"Scanner initialized for {len(self.market_data)} symbols (history loading in background)")

    def start(self):
        self._running = True
        loops = [self.tier0_loop(), self.scan_loop(), self.universe_loop(), self.positioning_loop(), self.state_loop(),
                 self.levels_loop(), self.event_risk_loop()]
        if CONFIG.fred_enabled:
            loops.append(self.macro_loop())
        # The WebUI's pinned analysis uses Briefing.analyze even in data-only
        # mode; only its scheduled publication loop is controlled by enabled.
        from briefing import Briefing
        self.briefing = Briefing(self)
        if CONFIG.briefing.enabled:
            loops.append(self.briefing.loop())
        loops.append(self._panel_prewarm_loop())
        if self.demo.enabled:
            loops.append(self.demo.reconcile_loop(lambda: self._running))
            loops.append(self._demo_report_loop())
        running = lambda: self._running
        loops += [self.ext.deribit_loop(running), self.ext.funding_loop(running), self.ext.books_loop(running),
                  self.ext.macro_loop(running), self.ext.upbit_loop(running),
                  self._seed_okx_later()]
        if CONFIG.recorder.enabled:
            import recorder
            loops.append(recorder.record_loop(self.fetcher, self._recorder_executor, CONFIG.recorder.root,
                                              lambda: self._running))
        if self.journal:
            loops.append(self.journal.evaluate_loop(self.fetcher))
        self._tasks = [asyncio.create_task(c, name=f'scanner-loop-{i}') for i, c in enumerate(loops)]
        self.notifier.resume()                  # audit B05: trading messages a previous run left undelivered

    async def _seed_okx_later(self):
        # This is a long-lived owned task.  A one-shot coroutine returning is
        # interpreted by the supervisor as failure and gets restarted forever.
        await asyncio.sleep(5)                  # the streams' start time is known by then
        while self._running:
            await self.ext.seed_okx_flow()
            await asyncio.sleep(900)

    def _background_task(self, coro):
        if not hasattr(self, '_task_supervisor'):
            self._task_supervisor = TaskSupervisor('scanner')
        task = self._task_supervisor.create(coro, 'background')
        self._background.add(task)
        task.add_done_callback(self._background_done)
        return task

    def _background_done(self, task):
        self._background.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.error("Scanner background task failed: %r", exc, exc_info=exc)

    def _background_thread(self, fn, *args):
        task = asyncio.create_task(asyncio.to_thread(fn, *args))
        self._background.add(task)
        task.add_done_callback(self._background_done)
        return task

    async def _panel_prewarm_loop(self):
        """audit-80: the classic indicator panel of every coin with a live card, both directions, computed in a thread
        right after the 15m / 1h closes, so the confirmation asked on the loop finds it cached (strategies/ind_panel:
        rolling windows over 500 candles stalled the loop 1-2s at the closes)."""
        while self._running:
            await asyncio.sleep(20)
            try:
                syms = {s.symbol for s in self.book.signals.values() if not s.finished}
                now_ms = time.time() * 1000
                mds = [self.market_data[x] for x in syms if x in self.market_data]
                if mds:
                    await asyncio.to_thread(lambda: [self.fetcher.indicator_panel(md, 1, now_ms) for md in mds])
            except Exception as e:
                errors.report('scanner.panel_prewarm', e)

    async def _demo_report_loop(self):
        """audit-80: yesterday's demo trades per strategy to the demo topic at 00:05 UTC, and an alert (never a block)
        once today's closed trades lost CONFIG.executor.day_alert_r R."""
        cfg = CONFIG.executor
        sent_day, alerted_day = int(time.time() // 86400), None
        while self._running:
            await asyncio.sleep(300)
            try:
                day = int(time.time() // 86400)
                if cfg.daily_summary and day != sent_day and time.time() % 86400 >= 300:
                    sent_day = day
                    rows = await asyncio.to_thread(self.demo.day_summary, (day - 1) * 86_400_000)
                    if rows:
                        total = sum(r[3] or 0 for r in rows)
                        lines = [f"{k}: {n} сд., {w or 0} в плюс, {r or 0:+.2f}R"
                                 + (f", проскальз. {sl:+.1f} бп" if sl is not None else '') for k, n, w, r, sl in rows]
                        n_usd, usd = await asyncio.to_thread(self.demo.usd_without_r, (day - 1) * 86_400_000)
                        if n_usd:
                            lines.append(f"без R (UNTRACKED и т.п.): {n_usd} сд., {usd:+.2f} $")
                        self.notifier.post(f"📊 Демо за вчера ({CONFIG.journal.logic_version}): <b>{total:+.2f}R</b>\n"
                                           + "\n".join(lines), topic='demo')
                if cfg.day_alert_r > 0 and alerted_day != day:
                    today = await asyncio.to_thread(self.demo.day_summary, day * 86_400_000)
                    total = sum(r[3] or 0 for r in today)
                    if total <= -cfg.day_alert_r:
                        alerted_day = day
                        self.notifier.post(f"⚠️ Демо: за сегодня {total:+.2f}R (порог −{cfg.day_alert_r:g}R)", topic='demo')
            except Exception as e:
                errors.report('scanner.demo_report', e)

    async def stop(self):
        self._running = False
        self.watchdog.stop()
        supervisor = getattr(self, '_task_supervisor', None)
        if supervisor is not None:
            # Cancel owned background work through the same registry used for
            # creation; the legacy set below still covers startup tasks.
            await supervisor.cancel(timeout=30.0)
        tasks = [t for t in (*self._tasks, self._baseline_task, getattr(self, '_heartbeat_task', None),
                             *getattr(self, '_positioning_tasks', []), self._context_task, *self._background) if t]
        for task in tasks:
            task.cancel()
        # return_exceptions: a task that already died with an error must not skip closing the streams below
        for result in await asyncio.gather(*tasks, return_exceptions=True):
            if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
                logger.error(f"Task ended with an error: {result!r}")
        # Consumers may still be awaiting run_in_executor futures. Close process
        # pools only after their tasks have observed cancellation; otherwise a
        # normal shutdown races those futures and turns them into BrokenProcessPool.
        if self._maps_pool is not None:
            self._maps_pool.shutdown(wait=False, cancel_futures=True)
        if self._recorder_pool is not None:
            self._recorder_pool.shutdown(wait=False, cancel_futures=True)
        self._save_state()
        await self.notifier.close()
        await self.demo.close()
        await self.ext.close()
        await self.positioning.close()
        await self.fetcher.stop()
        logger.info("Scanner stopped gracefully")

    # ------------------------------------------------------------------ Tier-0 / hot symbols

    async def tier0_loop(self):
        """Fast loop: Tier-0 raw anomaly detection, hot-symbol subscriptions, footprints."""
        while self._running:
            try:
                started = time.monotonic()
                self.fetcher.maintain()
                await self._check_tier0()
                self.last_tier0_sec = time.monotonic() - started
                await self._update_hot()
                self.fetcher.set_footprint(self.book.zone_symbols())
            except Exception as e:
                logger.error(f"Tier-0 check error: {e}", exc_info=True)
            await asyncio.sleep(CONFIG.tier0.check_interval_sec)

    def _tier0_metrics(self, now_ms: float) -> Dict[str, Dict[str, float]]:
        """Tier-0 metrics of every symbol: core (price / OI / RVOL) + order flow of all venues."""
        snapshot = self.fetcher.flow.snapshot(int(now_ms // 1000))
        whales = self.fetcher.whales
        out = {}
        for symbol, md in self.market_data.items():
            # the 24h averages scaled to this hour of the day / week (relative volume and volatility at time)
            vol_scale = seasonal_scale(md.season, now_ms, 'vol')
            ret_scale = seasonal_scale(md.season, now_ms, 'ret')
            m = calculate_tier0_metrics(md.ticker_samples, md.oi_samples, md.minute_klines, now_ms,
                                        ret_std=md.ret_std * ret_scale if md.ret_std else md.ret_std, oi_std=md.oi_std,
                                        ret_center=md.ret_center, ret_scale=md.ret_scale * ret_scale if md.ret_scale else md.ret_scale,
                                        oi_center=md.oi_center, oi_scale=md.oi_scale,
                                        avg_minute_usd=md.avg_minute_usd * vol_scale if md.avg_minute_usd else md.avg_minute_usd)
            flow = snapshot.get(symbol) or {}
            mapped_venues = self.fetcher.flow_venues_of(symbol)
            flow_quality = self.fetcher.flow.quality(
                symbol, int(now_ms // 1000), CONFIG.tier0.window_sec, symbol_venues=mapped_venues)
            has_flow = bool(flow_quality.get('ok'))
            has_aggregate_flow = bool(flow_quality.get('aggregate_ok'))
            ticker_fresh = bool(md.ticker_samples and now_ms - md.ticker_samples[-1][0] <= 60_000)
            minute_fresh = bool(md.minute_klines and now_ms - md.minute_klines[-1][0] <= 120_000)
            oi_interval = CONFIG.timeframe.oi_update_interval_sec * 1000
            oi_fresh = bool(md.oi_samples and now_ms - md.oi_samples[-1][0] <= 3 * oi_interval)
            m['flow_quality_ok'] = 1.0 if has_flow else 0.0
            m['flow_aggregate_quality_ok'] = 1.0 if has_aggregate_flow else 0.0
            m['oi_quality_ok'] = 1.0 if oi_fresh else 0.0
            # Core quality is deliberately conservative: a zero-valued snapshot is not evidence of a healthy feed.
            # OI has its own flag because methods that do not use OI remain journalable while OI-required methods veto.
            m['data_quality_ok'] = 1.0 if ticker_fresh and minute_fresh and has_flow else 0.0
            m['whale_net_5m'] = whales.net_units(symbol, CONFIG.tier0.window_sec, now_ms) if has_aggregate_flow else None
            m['cluster'] = float(whales.cluster(symbol, now_ms)) if has_aggregate_flow else None
            for key in ('liq_long_5m', 'liq_short_5m', 'agg_cvd_5m', 'top_venue_share', 'top_venue_net', 'venues_active'):
                val = flow.get(key) if has_aggregate_flow else None
                m[key] = val
            for key in ('gross_flow_5m', 'net_flow_5m', 'venues_flow_active', 'net_venues_active',
                        'top_gross_venue_share', 'net_top_venue_share'):
                val = flow.get(key) if has_aggregate_flow else None
                m[key] = val
            m['futures_cvd_5m'] = flow.get('cvd_5m') if flow_quality.get('binance_ok') else None
            spot_delta = minute_delta(md.spot_minute_klines, now_ms)
            spot_flow = flow.get('agg_spot_cvd_5m') if has_flow else None
            m['spot_cvd_5m'] = None if (not has_flow and spot_delta == 0.0) else (spot_delta + (float(spot_flow) if spot_flow is not None else 0.0))
            m['spot_delta_candle_5m'] = spot_delta
            m['spot_cvd_event_5m'] = spot_flow
            m['spot_cvd_source'] = 'flow_snapshot_plus_1m_ohlcv' if spot_flow is not None else '1m_ohlcv_taker_aggregate'
            m['agg_oi_change_5m'] = self.fetcher.deriv_snapshot(symbol, now_ms)['agg_oi_change_5m']
            # eng-88: OI over 15 / 60 minutes beside the 5m one (an OI build is a fast 5m step or a running hour)
            from fetcher import oi_change
            samples = list(md.oi_samples)
            for label, minutes in (('oi_chg_15m', 15), ('oi_chg_60m', 60)):
                v = oi_change(samples, now_ms, minutes)
                m[label] = v
            # eng-89: rush orders of the last 10 / 30 s; the 5m futures flow against the visible book within 1% on its
            # side (Cont-Kukanov-Stoikov: short-horizon impact scales with the order-flow imbalance over the depth)
            m.update(self.fetcher.rush.stats(symbol, now_ms))
            from journal import present
            cvd = present(m.get('agg_cvd_5m'), m.get('futures_cvd_5m'))
            ratio = (self.fetcher.depth.sweep_vs_depth(symbol, abs(cvd), 1 if cvd > 0 else -1, band=0.01)
                     if cvd is not None and cvd != 0 else None)
            m['flow_depth_5m'] = None if ratio is None else float(ratio) * (1 if cvd > 0 else -1)
            m['top_venue'] = flow.get('top_venue', '') if has_aggregate_flow else ''
            m['top_gross_venue'] = flow.get('top_gross_venue', '') if has_aggregate_flow else ''
            out[symbol] = m
            self._journal_rush(symbol, md, m, now_ms)
        return out

    def _journal_rush(self, symbol: str, md, m: Dict, now_ms: float) -> None:
        """eng-89: a burst of rush orders (30 s count >= rush_min_n and z >= rush_z against the coin's last hour) is
        journaled as a RUSH BUY / RUSH SELL row (kind 'rush': data only, never a card or an alert) - the journal's ret_*
        then show what followed the first seconds of an event."""
        cfg = CONFIG.tier0
        if self.fetcher.symbol_warmup_remaining_sec(symbol) > 0:
            return
        if not self.journal or m.get('rush_n_30s', 0) < cfg.rush_min_n or m.get('rush_z_30s', 0) < cfg.rush_z:
            return
        net = m.get('rush_net_30s', 0.0)
        if not net:
            return
        d = 1 if net > 0 else -1
        last = getattr(self, '_rush_logged', None)
        if last is None:
            last = self._rush_logged = {}
        if now_ms - last.get((symbol, d), 0) < cfg.rush_cooldown_sec * 1000:
            return
        price = md.last_price
        if not price:
            return
        last[(symbol, d)] = now_ms
        # audit (2nd part): in a thread like every other journal write - the journal's lock held by the evaluation
        # thread blocked the Tier-0 loop here
        row = dict(m, volume_24h=md.quote_volume_24h or None)
        row['top_ratio'] = self.positioning.ratios.get(symbol, {}).get('binance_top_pos')
        row['oi_venues'] = self.fetcher.deriv_snapshot(symbol, now_ms).get('oi_venues')

        def write(row=row):
            try:
                self.journal.record_rush(symbol, d, price, row)
            except Exception as e:
                logger.debug(f"Rush journal {symbol}: {e!r}")
        self._background_thread(write)

    async def _check_tier0(self):
        if not self.market_data:
            return
        now_ms = time.time() * 1000
        metrics = self._tier0_metrics(now_ms)
        symbols = list(metrics)
        def finite_or_none(value):
            if value is None:
                return None
            try:
                number = float(value)
            except (TypeError, ValueError, OverflowError):
                return None
            return number if math.isfinite(number) else None

        frame = pl.DataFrame(
            {c: [finite_or_none(metrics[s].get(c)) for s in symbols] for c in TIER0_COLUMNS},
            schema={c: pl.Float64 for c in TIER0_COLUMNS},
        )
        flagged = self.scorer.flag_tier_0_anomaly(frame)
        flags = flagged['is_tier_0_anomaly'].to_list()
        trigger_cols = [c for c in flagged.columns if c.startswith('t0_')]
        triggers = flagged.select(trigger_cols).rows()

        check_time = now_ms / 1000
        for symbol, is_anomaly, fired in zip(symbols, flags, triggers):
            md = self.market_data.get(symbol)
            if md is None:          # left the universe during the await above (hourly refresh)
                continue
            m = metrics[symbol]
            if is_anomaly:
                md.tier0_last_trigger = check_time
            # Hysteresis: stay anomalous for anomaly_hold_sec after the last trigger
            held = is_anomaly or check_time - md.tier0_last_trigger < CONFIG.tier0.anomaly_hold_sec
            if held and not md.is_tier_0_anomaly:
                reasons = ','.join(c[3:] for c, on in zip(trigger_cols, fired) if on)
                liq_text = '/'.join(
                    f'{float(value):,.0f}' if value is not None and math.isfinite(float(value)) else '—'
                    for value in (m.get('liq_long_5m'), m.get('liq_short_5m')))
                whale_value = m.get('whale_net_5m')
                whale_text = f'{float(whale_value):+.1f}' if whale_value is not None else '—'
                logger.info(
                    f"Tier-0 anomaly [{reasons}]: {symbol} | RVOL_1m={m['rvol_1m']:.2f} | OI_5m={m['oi_change_5m']:+.2%} | "
                    f"Price_5m={m['price_change_5m']:+.2%} (z {m['price_z']:+.1f}) | whales {whale_text} | "
                    f"liq L/S {liq_text}"
                )
            md.tier0 = m
            md.is_tier_0_anomaly = held

    async def _update_hot(self):
        """
        Hot symbols (order books, Hyperliquid trades): cards in a trade > in the zone > watching > anomalies /
        structured bursts, at most depth.max_symbols. A subscription younger than tier2_min_age_sec, or wanted within
        tier2_hold_sec, is kept so a slot is not re-subscribed and dropped every few seconds.
        """
        cfg = CONFIG.tier0
        now = time.time()
        wanted: Dict[str, int] = {s: p for s, p in self.book.hot_symbols().items() if s in self.market_data}
        for symbol, md in self.market_data.items():
            structured_burst = (max(md.current_long_score, md.current_short_score) >= CONFIG.scoring.tier2_min_score and
                                md.tier0.get('rvol_1m', 0.0) > CONFIG.scoring.micro_burst_rvol)
            if md.is_tier_0_anomaly or structured_burst:
                wanted.setdefault(symbol, 3 if md.is_tier_0_anomaly else 4)
        for symbol in wanted:
            md = self.market_data.get(symbol)
            if md is not None:
                md.tier2_wanted_at = now
        keep = [s for s in self._hot if s in self.market_data and (
            s in wanted or now - self.market_data[s].tier2_wanted_at < cfg.tier2_hold_sec
            or now - self.market_data[s].tier2_since < cfg.tier2_min_age_sec)]
        slots = CONFIG.depth.max_symbols
        # free slots: coins with a setup in the last 3 hours (most recent first), then the pinned coins - the systems
        # entering at their signal's close (ORB, VA80, Bollinger, pump) never had a waiting card, so their coin had no
        # synced book at the entry (2026-10-05: 13 of 25 slots used, `_book` missing on nearly every entry)
        fillers = [s for s in self.market_data if s.split('/')[0] in set(CONFIG.exchange.pinned_bases)]
        for s in fillers:
            if len(wanted) >= slots:
                break
            wanted.setdefault(s, 6)
        ranked = sorted(wanted.items(), key=lambda kv: (kv[1], kv[0]))
        new = list(keep)
        for symbol, priority in ranked:
            if symbol in new:
                continue
            if len(new) >= slots:
                # Evict the idle kept symbol with the lowest priority for a higher-priority newcomer
                idle = [s for s in new if s not in wanted and now - self.market_data[s].tier2_since >= cfg.tier2_min_age_sec]
                if idle and priority <= 3:
                    victim = min(idle, key=lambda s: self.market_data[s].tier2_wanted_at)
                else:
                    # eng-139 (audit C18): slots full of wanted coins - a lower-priority one yields to a higher one
                    # (a card in a trade, priority 0, does not wait for the victim's min age)
                    lower = [s for s in new if wanted.get(s, 99) > priority and (
                        priority == 0 or now - self.market_data[s].tier2_since >= cfg.tier2_min_age_sec)]
                    if not lower:
                        continue
                    victim = max(lower, key=lambda s: (wanted.get(s, 99), -self.market_data[s].tier2_wanted_at))
                new.remove(victim)
            new.append(symbol)
            self.market_data[symbol].tier2_since = now
        if set(new) != set(self._hot):
            self._hot = new
            await self.fetcher.set_hot(new)

    # ------------------------------------------------------------------ phase scan

    async def scan_loop(self):
        logger.info("Starting scan loop...")
        while self._running:
            try:
                start = time.time()
                await self._perform_scan()
                elapsed = time.time() - start
                self.last_scan_sec = elapsed
                await asyncio.sleep(max(0, CONFIG.timeframe.scan_interval_sec - elapsed))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Scan error: {e}", exc_info=True)
                await asyncio.sleep(5)

    @staticmethod
    def _merge_frames(pending: List[tuple]) -> List[Tuple[pl.DataFrame, bool]]:
        """Worker thread: append finalized candles to their frames -> [(frame, needs_backfill)]."""
        out = []
        for _, _, df, rows, finalized in pending:
            needs = False
            for row in rows:
                df, needs_backfill = merge_live_candle(df, row, finalized)
                needs = needs or needs_backfill
            out.append((df, needs))
        return out

    def _frame_quality(self, symbol: str, frame: Optional[pl.DataFrame]) -> Dict:
        from history_coverage import coverage

        if frame is None or frame.is_empty():
            return {'state': 'LOADING', 'ready': False, 'missing_bars': 0}
        tf = CONFIG.timeframe.rest_timeframe
        required, calculation_bars = self.fetcher._history_requirements(tf)
        rows = frame.select(['timestamp', 'open', 'high', 'low', 'close', 'volume']).iter_rows()
        md = self.market_data.get(symbol)
        return coverage(rows, tf, int(time.time() * 1000), required=required,
                        calculation_bars=calculation_bars,
                        listed_ms=getattr(md, 'listed_ms', None))

    async def _merge_rows(self) -> Tuple[Dict, Dict, Dict, Dict, tuple]:
        """Merge stream kline rows into the frames; returns closed-only frames, funding, closed_until, signature."""
        spot_frames, futures_frames, funding, closed_until = {}, {}, {}, {}
        signature = []
        # Only FINALIZED candles are merged: scoring reads closed candles, and the card plans take the in-progress
        # candle straight from md.live_klines (_FrameLookup). Until the REST history is in, rows stay queued and the
        # symbol is Tier-0 only. At a 15m close all ~600 frames get a candle: the Polars appends run in a worker
        # thread (on the loop they blocked it ~1.6s at every close).
        pending: List[tuple] = []
        for symbol, md in self.market_data.items():
            for market in ('spot', 'futures') if md.baseline_ready else ():
                if market in md.backfill_wanted:
                    self.fetcher.request_backfill(symbol, market, md.backfill_wanted.pop(market))
                rows = []
                for row in md.drain_kline_rows(market, include_live=False):
                    if market == 'futures':
                        row['open_interest'] = md.open_interest or None
                    if row == md.last_merged.get(market):
                        continue  # the live candle did not change since the last scan
                    md.last_merged[market] = row
                    rows.append(row)
                if rows:
                    pending.append((symbol, market, md.frame(market), rows, md.finalized_until[market]))
        if pending:
            merged = await asyncio.to_thread(self._merge_frames, pending)
            for (symbol, market, before, rows, finalized), (df, needs_backfill) in zip(pending, merged):
                md = self.market_data.get(symbol)
                if md is None:
                    continue
                if md.frame(market) is not before:
                    # A REST backfill replaced the frame meanwhile: apply the rows to the new one (rare, small)
                    df = md.frame(market)
                    for row in rows:
                        df, needs = merge_live_candle(df, row, finalized)
                        needs_backfill = needs_backfill or needs
                md.set_frame(market, df)
                md.history_version += 1  # cache keys change even when a closed candle was corrected in place
                if needs_backfill:
                    self.fetcher.request_backfill(symbol, market)
        for symbol, md in self.market_data.items():
            if not md.baseline_ready:
                continue
            frame_quality_states = {}
            for market, target in (('spot', spot_frames), ('futures', futures_frames)):
                df = md.frame(market)
                if df is None or df.is_empty():
                    frame_quality_states[market] = 'LOADING'
                    continue
                frame_quality = self._frame_quality(symbol, df)
                if md.incomplete[market]:
                    self.fetcher.request_backfill(symbol, market, max(md.incomplete[market]))
                    frame_quality = {**frame_quality, 'state': 'DATA_GAP', 'ready': False,
                                     'missing_bars': max(frame_quality['missing_bars'], len(md.incomplete[market]))}
                frame_quality_states[market] = frame_quality['state']
                if market == 'futures':
                    self.fetcher.update_base_frame_quality(symbol, frame_quality)
                if frame_quality['state'] not in ('READY', 'LISTING_TOO_RECENT'):
                    continue
                final = md.finalized_until[market]
                # The in-progress candle is always the last row: slicing it off is free (no copy)
                target[symbol] = df if df['timestamp'][-1] <= final else df.head(df.height - 1)
            funding[symbol] = (md.funding_rate, md.predicted_funding)
            closed_until[symbol] = md.closed_until
            signature.append((symbol, md.finalized_until['spot'], md.finalized_until['futures'], md.history_version,
                              tuple((m, frame_quality_states.get(m, 'LOADING')) for m in ('spot', 'futures')),
                              len(md.incomplete['spot']), len(md.incomplete['futures'])))
        return spot_frames, futures_frames, funding, closed_until, tuple(signature)

    def _accumulate_agg(self):
        """
        On each closed 15m futures candle, store its multi-venue futures net flow and extra-spot net flow. All
        symbols closing the same candle are computed in ONE vectorized pass (per-symbol passes copied the whole
        buffer 300 times and blocked the event loop for ~8s at every 15m close).
        """
        flow = self.fetcher.flow
        now_sec = int(time.time())
        started_sec = int(self._started_at)
        extra_spot = [v for v in flow.venues if v not in FUTURES_VENUES]
        by_ts: Dict[int, List[str]] = {}
        for symbol, md in self.market_data.items():
            ts = md.finalized_until['futures']
            if not ts or self._agg_last_ts.get(symbol) == ts:
                continue
            self._agg_last_ts[symbol] = ts
            if ts // 1000 >= started_sec:     # the buffers must cover the whole candle
                by_ts.setdefault(ts, []).append(symbol)
        for ts, symbols in by_ts.items():
            start, end = ts // 1000, (ts + 900_000) // 1000
            fut = flow.candle_net(FUTURES_VENUES, start, end, now_sec)
            spot = flow.candle_net(extra_spot, start, end, now_sec) if extra_spot else None
            for symbol in symbols:
                row = flow.rows.get(symbol)
                if row is None:
                    continue
                self._agg_hist.setdefault(symbol, deque(maxlen=CONFIG.timeframe.rest_lookback_candles)).append(
                    (ts, float(fut[row]), float(spot[row]) if spot is not None else 0.0))

    def _agg_extras(self) -> Dict[str, Dict[str, float]]:
        window = CONFIG.metrics.spot_perp_window
        need = CONFIG.venues.agg_min_candles
        out = {}
        for symbol, hist in self._agg_hist.items():
            recent = list(hist)[-window:]
            out[symbol] = {'agg_fut_delta_1h': sum(f for _, f, _ in recent),
                           'agg_spot_extra_1h': sum(s for _, _, s in recent),
                           'agg_ready': 1.0 if len(hist) >= need else 0.0}
        return out

    @staticmethod
    def _heavy_pass(spot_frames: Dict, futures_frames: Dict, funding: Dict, tier0: Dict, closed_until: Dict,
                    extras: Dict) -> Tuple[pl.DataFrame, Dict[str, Dict]]:
        spot_all = compute_indicators_batch(spot_frames, funding)
        futures_all = compute_indicators_batch(futures_frames, funding)
        rows = score_closed(spot_all, futures_all, tier0, closed_until, extras)
        return futures_all, rows

    @staticmethod
    def _filter_candle_signals(signals, futures_frames):
        """A queued structured signal expires when its candle inputs become unavailable."""
        return [(symbol, signal) for symbol, signal in signals
                if not signal['is_structured'] or symbol in futures_frames]

    @staticmethod
    def _ema(values, period):
        if len(values) < period:
            return None
        alpha = 2.0 / (period + 1.0)
        value = sum(values[:period]) / period
        for item in values[period:]:
            value += alpha * (item - value)
        return value

    def _v2_strategy_signals(self, now_ms):
        """Create at most one close-confirmed v2 signal per strategy, symbol and source candle."""
        from symbols import price_tick_size, snap_price

        if not hasattr(self, '_v2_strategy_last'):
            self._v2_strategy_last = {}
        made = []
        names = ('trend_call', 'scalp_confluence')
        seen = {name: {} for name in names}
        def mark(name, stage, symbol):
            seen[name].setdefault(stage, set()).add(symbol)
        forming, rejected = [], []
        symbols = list(self.market_data.items())
        for name in names:
            seen[name]['universe'] = {symbol for symbol, _ in symbols}
        for symbol, md in symbols:
            levels = list(self._level_raw.get(symbol) or self._quick_raw.get(symbol) or [])
            if not levels:
                for name in names: mark(name, 'no_level_map', symbol)
                continue
            for name in names: mark(name, 'level_map', symbol)
            h1 = closed_bars(md.h1, 3_600_000, now_ms)
            h4 = closed_bars(md.h4, 14_400_000, now_ms)
            q15 = closed_bars(md.m15_long, 900_000, now_ms)
            if len(h1) < 22 or len(h4) < 51 or len(q15) < 2:
                for name in names: mark(name, 'insufficient_closed_bars', symbol)
                continue
            for name in names: mark(name, 'closed_bars', symbol)
            tick = price_tick_size(self.fetcher.futures_exchange, symbol)
            ratios = self.positioning.ratios.get(symbol, {})
            crowd = ls_share(ratios.get('binance_global'))
            for name in names: mark(name, 'ls_global' if crowd is not None else 'missing_ls_global', symbol)
            # The raw level map is already confirmed as-of its closed-candle cut.
            pocs = [float(v.price) for v in levels if 'poc' in str(v.kind).lower() or 'poc' in str(v.label).lower()]
            atr = self._tf_atrs(symbol, md).get('1h')
            if not atr or atr <= 0:
                for name in names: mark(name, 'missing_atr_1h', symbol)
                continue
            for name in names: mark(name, 'atr_1h', symbol)
            poc = min(pocs, key=lambda p: abs(p - h1[-1][4])) if pocs else None
            mark('trend_call', 'poc' if poc is not None else 'missing_poc', symbol)

            # TrendCall: closed H4 price/EMA50 and a two-swing directional structure, POC location,
            # opposite retail positioning, then a fresh closed H1 close through the nearest map barrier.
            h4c = [float(c[4]) for c in h4]
            ema50 = self._ema(h4c, 50)
            if ema50 is not None:
                mark('trend_call', 'ema50_ready', symbol)
                for direction in (1, -1):
                    structure = (h4[-1][3] > h4[-2][3] and h4[-2][3] > h4[-3][3]) if direction > 0 else \
                                (h4[-1][2] < h4[-2][2] and h4[-2][2] < h4[-3][2])
                    trend_ok = h4[-1][4] > ema50 if direction > 0 else h4[-1][4] < ema50
                    poc_ok = poc is not None and (h1[-1][4] > poc if direction > 0 else h1[-1][4] < poc)
                    crowd_ok = crowd is not None and (crowd <= .38 if direction > 0 else crowd >= .62)
                    if structure and trend_ok:
                        mark('trend_call', 'h4_trend_structure', symbol)
                    if structure and trend_ok and poc_ok:
                        mark('trend_call', 'context_without_ls', symbol)
                    context_ok = structure and trend_ok and poc_ok and crowd_ok
                    if context_ok: mark('trend_call', 'context', symbol)
                    prev, last = h1[-2], h1[-1]
                    barriers = [v for v in levels if (getattr(v, 'side', 0) == 1 if direction > 0
                                                       else getattr(v, 'side', 0) == -1)]
                    crossed = [v for v in barriers if direction * (float(v.price) - prev[4]) > 0
                               and direction * (last[4] - float(v.price)) > 0]
                    if crossed: mark('trend_call', 'h1_breakout', symbol)
                    if not context_ok:
                        if crossed:
                            failed = []
                            if not structure: failed.append('нет H4 структуры')
                            if not trend_ok: failed.append('нет совпадения H4 EMA50')
                            if not poc_ok: failed.append('цена не по нужную сторону POC')
                            if crowd is None: failed.append('нет ls_global')
                            elif not crowd_ok: failed.append('ls_global не против толпы')
                            rejected.append({'symbol': symbol, 'setup': 'TREND CALL LONG' if direction > 0 else 'TREND CALL SHORT',
                                             'direction': direction, 'reason': '; '.join(failed)})
                            mark('trend_call', 'rejected', symbol)
                        continue
                    if not crossed:
                        if barriers:
                            barrier = min(barriers, key=lambda v: abs(float(v.price) - float(h1[-1][4])))
                            forming.append({'symbol': symbol, 'setup': 'TREND CALL LONG' if direction > 0 else 'TREND CALL SHORT',
                                'direction': direction, 'reason': f'контекст готов; ждём закрытие 1h за {float(barrier.price):g} ({barrier.label})',
                                'score': 3, 'max': 4, 'reasons': ['✓ H4 EMA50 + структура', '✓ POC', '✓ ls_global против толпы']})
                            mark('trend_call', 'forming', symbol)
                        continue
                    level = min(crossed, key=lambda v: abs(float(v.price) - prev[4]))
                    lo, hi = level_bounds(level)
                    stop = lo - .05 * atr if direction > 0 else hi + .05 * atr
                    candidates = sorted({float(v.price) for v in levels
                                         if direction * (float(v.price) - last[4]) > 0},
                                        reverse=direction < 0)
                    if not candidates:
                        rejected.append({'symbol': symbol, 'setup': 'TREND CALL LONG' if direction > 0 else 'TREND CALL SHORT',
                                         'direction': direction, 'reason': 'пробой закрыт, но нет реальной цели'})
                        mark('trend_call', 'rejected', symbol)
                        continue
                    targets = candidates[:3]
                    while len(targets) < 3:
                        targets.append(targets[-1])
                    entry = float(last[4])
                    if tick:
                        entry, stop = snap_price(entry, tick), snap_price(stop, tick)
                        targets = [snap_price(v, tick) for v in targets]
                    setup = 'TREND CALL LONG' if direction > 0 else 'TREND CALL SHORT'
                    ts = int(last[0]) + 3_600_000
                    key = (symbol, setup)
                    if self._v2_strategy_last.get(key) == ts:
                        continue
                    self._v2_strategy_last[key] = ts
                    made.append((symbol, {'is_setup': True, 'setup': setup, 'direction': direction,
                        'alert_type': 'LONG' if direction > 0 else 'SHORT', 'event_ts': ts, 'anchor_ts': ts,
                        'anchor_close': entry, 'is_structured': False, 'data_quality_ok': md.tier0.get('data_quality_ok'),
                        'strategy_levels': {'entry': entry, 'stop': stop, 'targets': targets, 'level': float(level.price),
                            'zone_lo': lo, 'zone_hi': hi,
                            'ts': ts, 'source': f"H1 close through {level.label}",
                            'target_sources': [str(v.label) for v in sorted(levels, key=lambda x: direction * float(x.price))
                                               if direction * (float(v.price) - entry) > 0][:3]},
                        'reason': ['closed H4 EMA50/structure', 'POC side', 'LS global contra-crowd'],
                        'long_score': int(direction > 0), 'short_score': int(direction < 0)}))
                    mark('trend_call', 'generated', symbol)

            # ScalpConfluence uses closed H1 context; counter-trend candidates need a stronger
            # deterministic exhaustion signal instead of being excluded by the trend checklist.
            closes = [float(c[4]) for c in h1]
            ema20 = self._ema(closes, 20)
            if ema20 is None:
                mark('scalp_confluence', 'missing_h1_ema', symbol)
                continue
            prior_ema20 = self._ema(closes[-24:-4], 20)
            if prior_ema20 is None:
                mark('scalp_confluence', 'missing_h1_trend_window', symbol)
                continue
            trend_dir = 1 if closes[-1] > ema20 and ema20 > prior_ema20 else \
                        -1 if closes[-1] < ema20 and ema20 < prior_ema20 else 0
            if trend_dir: mark('scalp_confluence', 'h1_trend', symbol)
            last15 = q15[-1]
            key_levels = [v for v in levels if ('poc' in str(v.kind).lower() or 'poc' in str(v.label).lower()
                         or any(tag in str(v.label).upper() for tag in ('PDH', 'PDL', 'PWH', 'PWL', 'ASIA', 'LONDON', 'NEW YORK'))
                         or 'swing_1h' in str(v.kind).lower())]
            if key_levels: mark('scalp_confluence', 'key_levels', symbol)
            for direction in ((trend_dir, -trend_dir) if trend_dir else (1, -1)):
                setup = 'SCALP LONG' if direction > 0 else 'SCALP SHORT'
                positioning_ok = crowd is not None and (crowd <= .38 if direction > 0 else crowd >= .62)
                extreme = h1_extreme_details(h1, direction)
                extreme_ok = extreme['extreme']
                aligned = direction == trend_dir
                strong_reversal = bool(extreme['strong']) and not aligned
                held = [v for v in key_levels if float(last15[3]) <= float(v.price) <= float(last15[2])
                        and (float(last15[4]) >= float(v.price) if direction > 0 else
                             float(last15[4]) <= float(v.price))]
                if not held:
                    continue
                mark('scalp_confluence', 'key_level_hold_15m', symbol)
                level = min(held, key=lambda v: abs(float(v.price) - float(last15[4])))
                confirmations = 1 + int(extreme_ok) + int(positioning_ok) + int(aligned or strong_reversal)
                required = 3 if aligned else 4
                if confirmations >= 2: mark('scalp_confluence', 'confirmations_2plus', symbol)
                qualifies = confirmations >= required and (aligned or strong_reversal)
                if qualifies: mark('scalp_confluence', 'trigger_gate', symbol)
                if not qualifies:
                    if crowd is None:
                        rejected.append({'symbol': symbol, 'setup': setup, 'direction': direction,
                                         'reason': '15m удержание уровня, но отсутствует ls_global'})
                        mark('scalp_confluence', 'rejected_missing_ls', symbol)
                    elif confirmations >= 2:
                        missing = []
                        if not extreme_ok: missing.append('нет экстремума H1')
                        if not aligned and not strong_reversal: missing.append('контртренд без сильного экстремума')
                        if not positioning_ok: missing.append('ls_global не против толпы')
                        forming.append({'symbol': symbol, 'setup': setup, 'direction': direction,
                            'reason': 'уровень удержан на 15m; ' + '; '.join(missing or ['ждём подтверждение']),
                            'score': confirmations, 'max': required, 'reasons': [f'✓ key level held: {level.label}']})
                        mark('scalp_confluence', 'forming', symbol)
                    continue
                lo, hi = level_bounds(level)
                entry = float(last15[4])
                stop = (min(lo, float(last15[3])) - .05 * atr) if direction > 0 else \
                       (max(hi, float(last15[2])) + .05 * atr)
                targets = sorted({float(v.price) for v in levels if direction * (float(v.price) - entry) > 0},
                                 reverse=direction < 0)[:2]
                if not targets:
                    rejected.append({'symbol': symbol, 'setup': setup, 'direction': direction,
                                     'reason': '15m триггер сработал, но нет реальной цели'})
                    mark('scalp_confluence', 'rejected_geometry', symbol)
                    continue
                while len(targets) < 2:
                    targets.append(targets[-1])
                targets.append(targets[-1])
                if tick:
                    entry, stop = snap_price(entry, tick), snap_price(stop, tick)
                    targets = [snap_price(v, tick) for v in targets]
                setup = 'SCALP LONG' if direction > 0 else 'SCALP SHORT'
                if direction * (entry - stop) <= 0 or any(direction * (target - entry) <= 0 for target in targets):
                    rejected.append({'symbol': symbol, 'setup': setup, 'direction': direction,
                                     'reason': 'stop/target расположен не на допустимой стороне входа'})
                    mark('scalp_confluence', 'rejected_geometry', symbol)
                    continue
                ts = int(last15[0]) + 900_000
                key = (symbol, setup)
                if self._v2_strategy_last.get(key) == ts:
                    continue
                self._v2_strategy_last[key] = ts
                reasons = [f"✓ key level held: {level.label}"]
                if extreme_ok:
                    reasons.append(f"✓ H1 extreme (RSI {extreme['rsi']:.1f}; BB/pinbar)")
                if positioning_ok:
                    reasons.append('✓ ls_global against crowd')
                reasons.append('✓ agrees with H1 EMA trend' if aligned else
                               '✓ counter-trend exhaustion: RSI <=25/>=75 or BB touch + pinbar')
                made.append((symbol, {'is_setup': True, 'setup': setup, 'direction': direction,
                    'alert_type': 'LONG' if direction > 0 else 'SHORT', 'event_ts': ts, 'anchor_ts': ts,
                    'anchor_close': entry, 'is_structured': False, 'data_quality_ok': md.tier0.get('data_quality_ok'),
                    'strategy_levels': {'entry': entry, 'stop': stop, 'targets': targets, 'level': float(level.price),
                            'zone_lo': lo, 'zone_hi': hi,
                        'ts': ts, 'source': f"15m close holds {level.label}",
                        'target_sources': [str(v.label) for v in levels if direction * (float(v.price) - entry) > 0][:2],
                        'reasons': reasons}, 'reason': reasons,
                    'long_score': int(direction > 0), 'short_score': int(direction < 0)}))
                mark('scalp_confluence', 'generated', symbol)
        self.strategy_funnel = {name: {stage: len(symbols_) for stage, symbols_ in values.items()}
                                for name, values in seen.items()}
        self.strategy_forming = forming[:200]
        self.strategy_vetoed = rejected[:200]
        return made

    async def _perform_scan(self):
        spot_frames, futures_frames, funding, closed_until, signature = await self._merge_rows()
        self._accumulate_agg()
        tier0 = {s: md.tier0 for s, md in self.market_data.items()}

        # Heavy pass only when a candle closed / history changed: closed-candle scores don't change in between
        memory_shed = pressured()
        if memory_shed:
            logger.warning("Memory pressure: shedding heavy scanner pass (%s)", memory_snapshot())
        if signature != self._heavy_signature and not memory_shed:
            started = time.time()
            from copy import deepcopy
            frame_snapshot = lambda frames: {key: value.clone() for key, value in frames.items()}
            snapshot = (frame_snapshot(spot_frames), frame_snapshot(futures_frames), dict(funding),
                        deepcopy(tier0), dict(closed_until), deepcopy(self._agg_extras()))
            futures_all, rows = await asyncio.to_thread(self._heavy_pass, *snapshot)
            self._futures_closed, self._rows, self._heavy_signature = futures_all, rows, signature
            parts = await asyncio.to_thread(self._split_frame, futures_all)
            # Swap closed-candle frames as one snapshot after the heavy pass completes.
            self._frame_parts = parts
            self.last_heavy_sec = time.time() - started
            await self._schedule_context_refresh()
            self._update_volatility(futures_all)
            self._update_market_state(futures_all)
            # Regimes only once every symbol's history is in: during the cold start each heavy pass saw a
            # different subset of coins and the label flipped every few seconds
            # Regime is assigned deterministically in _enrich for telemetry only.
            logger.debug(f"Heavy pass: {len(rows)} symbols in {self.last_heavy_sec:.2f}s")
        elif self._frame_parts and time.time() - self._context_poll > 60:
            # between candle closes: rebuild the quick maps whose higher-timeframe histories arrived (the signature
            # carries their sizes; unchanged coins are skipped)
            self._context_poll = time.time()
            await self._schedule_context_refresh()

        invalidated = self._rows.keys() - futures_frames.keys()
        for symbol in invalidated:
            self._rows.pop(symbol)
        if invalidated:
            self._heavy_signature = None
        signals = signals_from_rows(self._rows, tier0)
        signals.extend(self._v2_strategy_signals(int(time.time() * 1000)))
        candidates = len(signals)
        if not hasattr(self, '_signal_batcher'):
            self._signal_batcher = SignalBatcher(500)
        premiums = [p for md in self.market_data.values() if (p := self._coinbase_premium(md)) is not None]
        self._cb_median = statistics.median(premiums) if len(premiums) >= 10 else None
        for md in self.market_data.values():
            md.current_long_score = md.current_short_score = 0
        for symbol, sig in signals:
            md = self.market_data.get(symbol)
            if md is None:
                continue
            md.current_long_score, md.current_short_score = sig['long_score'], sig['short_score']
            self._enrich(symbol, md, sig)

        # Before the Tier-0 warm-up ends, the metric window is incomplete; hold all cards and journal writes.
        warmed_up = time.time() - self._started_at >= CONFIG.tier0.warmup_sec
        current_keys = {(symbol, sig['alert_type']) for symbol, sig in signals if not sig.get('is_setup')}
        signals = self._filter_candle_signals(self._signal_batcher.add(signals), futures_frames)
        persistent = [(symbol, sig) for symbol, sig in signals
                      if sig['is_structured'] or sig.get('is_setup') or (symbol, sig['alert_type']) in self._previous_keys]
        self._previous_keys = current_keys

        now = time.time()
        created, entries = self.book.update(
            persistent if warmed_up else [], _FrameLookup(self._frame_parts, self.market_data), self._price_of,
            self._minute_candles, now, confirm_of=self.fetcher.confirmations,
        )
        funnel = getattr(self, 'strategy_funnel', {})
        for name, setups in (('trend_call', ('TREND CALL LONG', 'TREND CALL SHORT')),
                             ('scalp_confluence', ('SCALP LONG', 'SCALP SHORT'))):
            gated = {symbol for symbol, setup, _, _ in self.book.vetoed if setup in setups}
            if gated:
                funnel.setdefault(name, {})['signalbook_vetoed'] = len(gated)
        self.strategy_funnel = funnel
        written = None
        if self.journal:
            if warmed_up:
                journal_persistent = [(symbol, sig) for symbol, sig in persistent
                                      if self.fetcher.symbol_warmup_remaining_sec(symbol) <= 0]
                written = await self.journal.arecord(
                    journal_persistent,
                    {symbol: self._price_of(symbol) for symbol, _ in journal_persistent})
                for tracked in entries:
                    await self.journal.arecord_entry(tracked)
            for tracked in self.book.finished_now:
                logger.info(f"Card {tracked.symbol} {tracked.group_key}: {tracked.status} - {tracked.finish_reason}")
                await self.journal.arecord_card(tracked)
            # the market baseline: every USDT perpetual (REST mark prices), not only the streamed universe
            # only fresh marks: during the 2026-10-06 outage the last REST marks were written every 5 min for 13h
            # (BTC 85770 flat), a flat market baseline for every signal in that window
            fresh = time.time() - self.fetcher.market_marks_at < 120
            await self.journal.asnapshot_universe((self.fetcher.market_marks if fresh else None) or
                                                  {s: self._price_of(s) for s in self.market_data})
            if self.fetcher.liq_log:
                events, self.fetcher.liq_log = self.fetcher.liq_log, []
                await self.journal.arecord_liquidations(events)
        await self._output(created, [e for e in entries if not e.vetoed])
        self.signal_diagnostics = {
            'state': ('WARMING_UP' if not warmed_up else
                      'CANDLE_INPUTS_READY' if self._rows else 'CANDLE_INPUTS_UNAVAILABLE'),
            'assessed_ms': int(time.time() * 1000),
            'candle_scored_symbols': len(self._rows), 'tier0_symbols': len(tier0),
            'candidates': candidates, 'passed_persistence': len(persistent) if warmed_up else 0,
            'journal_written': written,
            'journal_written_since_start': getattr(self, 'signal_diagnostics', {}).get(
                'journal_written_since_start', 0) + (written or 0),
            'registered_strategies': len(STRATEGIES),
            'strategy_funnel': getattr(self, 'strategy_funnel', {}),
        }
        if self.demo.enabled:
            # Demo orders off the scan: each call is a few REST round trips
            for tracked in entries:
                if not tracked.vetoed and warmed_up:
                    self._background_task(self.demo.on_entry(make_entry_intent(tracked)))
            if warmed_up and time.time() - self._limits_synced >= 30:
                # resting BingX limits for the waiting touch cards (Seiden's line, the Silver Bullet's CE)
                self._limits_synced = time.time()
                waiting = [s for s in self.book.signals.values() if not s.finished and not s.entered_at
                           and s.status in ('WATCH', 'ZONE') and self.demo.is_limit_plan(s)]
                self._background_task(self.demo.sync_limits(waiting))
                # eng-171: virtual TP1 / TP2 exits missed while the bot was down
                self._background_task(self.demo.sync_targets(
                    [s for s in self.book.signals.values() if s.entered_at and not s.finished and s.best_target]))
            for tracked, event in self.book.events:
                if event == 'RESTOP':
                    self._background_task(self.demo.on_restop(tracked))
                elif event == 'PARTIAL':
                    self._background_task(self.demo.on_partial(tracked))
                elif event in ('TP1', 'TP2'):
                    self._background_task(self.demo.on_target(tracked, int(event[2])))
            for tracked in self.book.finished_now:
                self._background_task(self.demo.on_finish(tracked))

    def _opposite_band(self, symbol: str, direction: int, asof_ms: Optional[int] = None) -> Optional[float]:
        """BB(20, 2) of the closed 4h candles (eng-84: the W / M is read on 4h; was 15m): the upper band for a long,
        the lower for a short (Bollinger exit). The 4h candles are built from the coin's closed 1h candles; asof_ms:
        only the 4h candles closed by then (the 1m exit loop judges each minute on the band it could see)."""
        from strategies.structure import bars_4h
        md = self.market_data.get(symbol)
        h1 = list(getattr(md, 'h1', None) or [])
        cut = int(asof_ms) if asof_ms is not None else (int(h1[-1][0]) + 3_600_000 if h1 else 0)
        closes = [c[4] for c in bars_4h(h1, cut)[-20:]] if h1 else []
        if len(closes) < 20:
            return None
        mean = sum(closes) / 20
        sd = (sum((x - mean) ** 2 for x in closes) / 20) ** 0.5       # population sigma (Bollinger)
        return mean + direction * 2 * sd

    def _recorder_executor(self):
        """Dedicated process: recorder failures must not poison level-map computation."""
        if self._recorder_pool is None or getattr(self._recorder_pool, '_broken', False):
            if self._recorder_pool is not None:
                self._recorder_pool.shutdown(wait=False, cancel_futures=True)
            import multiprocessing, os
            from concurrent.futures import ProcessPoolExecutor
            from watchdog import exit_with_parent
            context_name = 'spawn'
            self._recorder_pool = ProcessPoolExecutor(
                max_workers=1, mp_context=multiprocessing.get_context(context_name),
                max_tasks_per_child=200, initializer=exit_with_parent, initargs=(os.getpid(),))
        return self._recorder_pool

    def _maps_executor(self):
        """
        One worker PROCESS for level maps (zones.build_raw and generic market contexts, pure Python): in threads they held the
        GIL after every 15m close while ~300 maps were rebuilt, and the loop stalled 1-4s.
        """
        if self._maps_pool is not None and getattr(self._maps_pool, '_broken', False):
            # a worker that died (killed when RAM ran out) breaks the pool for good: every later map failed until a
            # restart (live 2026-09-30 23:28) - a new pool instead
            logger.warning("Maps worker process died: starting a new one")
            self._maps_pool.shutdown(wait=False, cancel_futures=True)
            self._maps_pool = None
        if self._maps_pool is None:
            import multiprocessing
            import os
            from concurrent.futures import ProcessPoolExecutor
            from watchdog import exit_with_parent
            context_name = 'spawn'
            self._maps_pool = ProcessPoolExecutor(max_workers=1, mp_context=multiprocessing.get_context(context_name),
                                                  max_tasks_per_child=200,
                                                  initializer=exit_with_parent, initargs=(os.getpid(),))
        return self._maps_pool

    def _map_job(self, symbol: str, part: pl.DataFrame, with_context: bool, now_ms: float) -> tuple:
        """
        Inputs of one map, copied on the loop (the deques change under the loop; a copy is consistent); the 15m frame is
        sent as its few needed columns and turned into candles in the worker.
        """
        md = self.market_data[symbol]
        history = self._level_history_status(symbol)
        qualities = history.get('timeframes') or {}
        good = lambda tf: (qualities.get(tf) or {}).get('quality') == 'VALID_COMPLETE'
        # What crosses to the process is pickled on a feeder thread (GIL): only liquidations of the 24h the map reads,
        # and no 4-day 5m history for a quick map of a coin whose full map (levels_loop) already has it
        liq = [e for e in md.liq_events if now_ms - e[0] <= 86_400_000]
        candles_4d = list(md.htf_5m) if good('5m') and (not with_context or symbol not in self._level_raw) else []
        h1 = list(md.h1) if good('1h') else []
        htf_klines = list(md.htf_klines) if good('1h') else []
        daily = list(md.d1) if good('1d') else []
        h4 = list(md.h4) if good('4h') else []
        weekly = list(md.w1) if good('1w') else []
        day_pocs = list(md.day_pocs) if good('5m') else []
        return (symbol, part.select(PART_COLUMNS), h1, htf_klines, list(md.htf_oi), liq, now_ms,
                candles_4d, with_context, daily, h4, weekly, day_pocs)

    LEVEL_HISTORY_TIMEFRAMES = ('15m', '1h', '4h', '1d', '1w')

    def _level_history_status(self, symbol: str) -> Dict:
        return self.fetcher.history_status(symbol)

    def _level_history_signature(self, symbol: str, status: Optional[Dict] = None) -> tuple:
        md = self.market_data.get(symbol)
        status = status or self._level_history_status(symbol)
        parts = status.get('timeframes') or {}
        return (getattr(md, 'history_version', 0), status.get('state'),
                tuple((tf, (parts.get(tf) or {}).get('quality'), (parts.get(tf) or {}).get('latest_closed_ms'))
                      for tf in self.LEVEL_HISTORY_TIMEFRAMES))

    def _level_history_ready(self, symbol: str, status: Optional[Dict] = None) -> bool:
        status = status or self._level_history_status(symbol)
        parts = status.get('timeframes') or {}
        if any((parts.get(tf) or {}).get('quality') != 'VALID_COMPLETE' for tf in ('15m', '1h')):
            return False
        # The active frame itself feeds level construction. Validate it too;
        # the independent long-history buffer alone is not proof of continuity.
        return self._frame_quality(symbol, self._frame_parts.get(symbol))['state'] == 'READY'

    def _level_quality(self, symbol: str, status: Optional[Dict] = None) -> Dict:
        status = status or self._level_history_status(symbol)
        parts = status.get('timeframes') or {}
        if not self._level_history_ready(symbol, status):
            return {'state': 'UNAVAILABLE', 'required': ['15m', '1h']}
        optional = ('4h', '1d', '1w', '5m')
        unavailable = [tf for tf in optional if (parts.get(tf) or {}).get('quality') != 'VALID_COMPLETE']
        return {'state': 'VALID_PARTIAL' if unavailable else 'VALID_COMPLETE',
                'missing_optional_timeframes': unavailable,
                'four_hour_source': '4h' if '4h' not in unavailable else 'derived_from_validated_1h',
                'volume_profile_source': '5m' if '5m' not in unavailable else '1h_approximation'}

    def _level_map_ready(self, symbol: str) -> bool:
        return symbol in self._level_raw and self._level_history_ready(symbol)

    def _scenario_history_ready(self, symbol: str) -> bool:
        """The scenario's required 1h ladder must have 200 contiguous, fresh bars."""
        from history_coverage import coverage

        md = self.market_data.get(symbol)
        if md is None:
            return False
        status = self.fetcher.history_status(symbol).get('timeframes') or {}
        if (status.get('1h') or {}).get('quality') != 'VALID_COMPLETE':
            return False
        now_ms = int(time.time() * 1000)
        listed_ms = getattr(md, 'listed_ms', None)
        return coverage(md.h1, '1h', now_ms, required=200, calculation_bars=200,
                        listed_ms=listed_ms)['state'] == 'READY'

    def _scenario_context_inputs(self, symbol: str) -> Dict:
        """Optional daily/30d contexts are included only when their own bars are contiguous and fresh."""
        from history_coverage import coverage

        md = self.market_data.get(symbol)
        if md is None or not self._scenario_history_ready(symbol):
            return {'ready': False, 'daily': None, 'hourly_30d': None, 'state': 'UNAVAILABLE'}
        now_ms = int(time.time() * 1000)
        listed_ms = getattr(md, 'listed_ms', None)
        daily = md.htf_1d or md.d1
        daily_ok = bool(daily) and coverage(daily, '1d', now_ms, required=20,
                                              calculation_bars=20, listed_ms=listed_ms)['state'] == 'READY'
        hourly_30d = md.htf_1h_30d
        hourly_30d_ok = bool(hourly_30d) and coverage(
            hourly_30d, '1h', now_ms, required=720, calculation_bars=200,
            listed_ms=listed_ms)['state'] == 'READY'
        partial = not daily_ok or not hourly_30d_ok
        return {'ready': True, 'daily': daily if daily_ok else None,
                'hourly_30d': hourly_30d if hourly_30d_ok else None,
                'state': 'VALID_PARTIAL' if partial else 'VALID_COMPLETE',
                'missing_optional_timeframes': [tf for tf, ok in (('1d', daily_ok), ('30d_1h', hourly_30d_ok)) if not ok]}

    def scenario_depth_slip(self, symbol: str) -> Optional[float]:
        notional = CONFIG.levels.slippage_notional_usd
        values = [self.fetcher.depth.slippage_bps(symbol, notional, side) for side in (-1, 1)]
        fresh = [value for value in values if value is not None and value >= 0]
        return max(fresh) if fresh else None

    async def _build_scenario_if_history_stable(self, guard_symbol: str, *args, **kwargs):
        """Build a scenario from a stable history snapshot.

        ``scenarios.build`` also accepts ``symbol`` as a keyword. Keep the
        guard key separate so forwarding that keyword does not bind the same
        argument twice.
        """
        md = self.market_data.get(guard_symbol)
        if md is None or not self._scenario_history_ready(guard_symbol):
            return None
        version = md.history_version
        from copy import deepcopy
        args_snapshot, kwargs_snapshot = deepcopy(args), deepcopy(kwargs)
        result = await asyncio.to_thread(scenarios.build, *args_snapshot, **kwargs_snapshot)
        if md.history_version != version or not self._scenario_history_ready(guard_symbol):
            return None
        return result

    async def _build_maps(self, jobs: List[tuple]) -> Dict[str, tuple]:
        if not jobs:
            return {}
        from concurrent.futures.process import BrokenProcessPool
        out_all: Dict[str, tuple] = {}
        for offset in range(0, len(jobs), 30):
            batch = jobs[offset:offset + 30]
            started = time.perf_counter()
            try:
                # Keep IPC bounded. A full universe payload reached 38 MB and
                # held both parent and worker copies during a context refresh.
                payload_bytes = await asyncio.to_thread(
                    lambda: len(__import__('pickle').dumps(batch, protocol=5)))
                out = await asyncio.get_running_loop().run_in_executor(self._maps_executor(), build_maps, batch)
                elapsed_ms = (time.perf_counter() - started) * 1000
                metrics = self._pool_metrics
                metrics['maps_passes'] += 1
                metrics['maps_jobs'] += len(batch)
                metrics['maps_payload_bytes'] = payload_bytes
                metrics['maps_max_payload_bytes'] = max(metrics['maps_max_payload_bytes'], payload_bytes)
                metrics['maps_wall_ms'] = elapsed_ms
                metrics['maps_max_wall_ms'] = max(metrics['maps_max_wall_ms'], elapsed_ms)
                for err in out.pop('__errors__', ()):
                    errors.report('scanner.maps', RuntimeError(err), f"Level map failed: {err}")
                out_all.update(out)
            except BrokenProcessPool:
                self._pool_metrics['maps_broken'] += 1
                logger.warning(f"Maps worker died during a pass of {len(batch)} maps: retried on the next pass")
                return {}
        return out_all

    async def _schedule_context_refresh(self) -> None:
        """Replace a context refresh only after the previous writer has stopped."""
        previous = self._context_task
        if previous is not None and not previous.done():
            previous.cancel()
            try:
                await previous
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                logger.warning("Previous context refresh failed while replacing it: %r", exc)
        self._context_task = asyncio.create_task(self._refresh_contexts(), name="scanner-context-refresh")

    async def _refresh_contexts(self):
        """Quick level maps / sweep pools of every coin whose closed 15m candles changed (worker process)."""
        while True:
            parts = self._frame_parts
            now_ms = time.time() * 1000
            jobs, signatures = [], {}
            for symbol, part in parts.items():
                if symbol not in self.market_data or part.is_empty():
                    continue
                md = self.market_data[symbol]
                history = self._level_history_status(symbol)
                if not self._level_history_ready(symbol, history):
                    self._quick_raw.pop(symbol, None)
                    self._context_sig.pop(symbol, None)
                    self._contexts.pop(symbol, None)
                    self._level_raw.pop(symbol, None)
                    self._level_sig.pop(symbol, None)
                    continue
                # + the higher-timeframe histories: after a start the first quick map is built before the 1h / 4h /
                # daily / weekly candles load and held no level of theirs until the next 15m close (eng-69)
                # audit D04: the newest bar of each timeframe too - a full buffer replaces a bar without changing its length
                history_signature = self._level_history_signature(symbol, history)
                signature = (md.history_version, history_signature, part['timestamp'][-1], part.height,
                             len(md.h1), len(md.h4), len(md.d1), len(md.w1),
                             len(md.day_pocs), md.h1[-1][0] if md.h1 else 0, md.h4[-1][0] if md.h4 else 0,
                             md.d1[-1][0] if md.d1 else 0, md.w1[-1][0] if md.w1 else 0)
                if self._context_sig.get(symbol) == signature:
                    continue
                jobs.append(self._map_job(symbol, part, True, now_ms))
                signatures[symbol] = signature
            try:
                results = await self._build_maps(jobs)
            except Exception as e:
                logger.warning(f"Quick level maps failed: {e}")
                return
            for symbol, (raw, context) in results.items():
                if symbol not in self.market_data:
                    continue
                if self._level_history_signature(symbol) != signatures[symbol][1]:
                    continue  # history changed while the process worker was building the map
                self._context_sig[symbol] = signatures[symbol]
                self._quick_raw[symbol] = raw
                self._contexts[symbol] = context
            if parts is self._frame_parts:
                return

    @staticmethod
    def _split_frame(frame: pl.DataFrame) -> Dict[str, pl.DataFrame]:
        if frame.is_empty() or 'symbol' not in frame.columns:
            return {}
        return {key[0]: part for key, part in frame.partition_by('symbol', as_dict=True, maintain_order=True).items()}

    def _update_volatility(self, futures_all: pl.DataFrame):
        """Typical 15m price / OI moves from the heavy pass (Tier-0 z-scores)."""
        if futures_all.is_empty() or 'ret_std' not in futures_all.columns:
            return
        history = futures_all.group_by('symbol', maintain_order=True).agg(
            pl.col('close').tail(97).alias('_close_history'),
            pl.col('open_interest').tail(97).alias('_oi_history'))
        from indicators import robust_location_scale
        for symbol, closes, oi_values in history.iter_rows():
            md = self.market_data.get(symbol)
            if md is None:
                continue
            returns = [b / a - 1 for a, b in zip(closes, closes[1:]) if a and a > 0 and b is not None]
            oi_returns = [b / a - 1 for a, b in zip(oi_values, oi_values[1:])
                          if a is not None and b is not None and a > 0]
            md.ret_center, md.ret_scale = robust_location_scale(returns)
            md.oi_center, md.oi_scale = robust_location_scale(oi_returns)
            md.ret_std, md.oi_std = None, None

    def _tf_atrs(self, symbol: str, md=None) -> Dict[str, float]:
        """Wilder's ATR14 (levels.atr_of, the bot's one ATR) of the coin's closed 1h / 4h / daily candles."""
        md = md if md is not None else self.market_data.get(symbol)
        out: Dict[str, float] = {}
        if md is None:
            return out
        now_ms = time.time() * 1000
        for tf, rows, period in (('1h', md.h1, 3_600_000), ('4h', md.h4, 14_400_000), ('1d', md.d1, 86_400_000)):
            closed = [r for r in list(rows)[-200:] if r[0] + period <= now_ms]
            if len(closed) >= 15:
                out[tf] = atr_of(closed)
        return out

    def _update_market_state(self, futures_all: pl.DataFrame):
        """
        The market every setup trades in (a feature, journaled and learned): the universe's median 15m-close move
        over the last 1h / 4h and BTC's last 1h - one market factor explains about half of all coins' moves.
        """
        if futures_all.is_empty():
            return
        # audit (2nd part): the closes 1h / 4h before the last candle BY TIME - tail(5) / tail(17) took the frame's
        # first row when a coin had fewer candles (a 45-minute move read as 4h); no such candle -> null, left out
        ts_last = pl.col('timestamp').last()
        last = futures_all.group_by('symbol', maintain_order=True).agg(
            (pl.col('close').last() / pl.col('close').filter(pl.col('timestamp') == ts_last - 3_600_000).first() - 1)
            .alias('r1h'),
            (pl.col('close').last() / pl.col('close').filter(pl.col('timestamp') == ts_last - 14_400_000).first() - 1)
            .alias('r4h'),
            (pl.col('close').last() / pl.col('close').filter(pl.col('timestamp') == ts_last - 86_400_000).first() - 1)
            .alias('r1d'))
        r1d = last['r1d'].drop_nulls()
        r1h = last['r1h'].drop_nulls()
        r4h = last['r4h'].drop_nulls()
        btc = last.filter(pl.col('symbol') == 'BTC/USDT:USDT')
        # Weekly breadth: the share of the universe above its weekly EMA (a slow market state the 1h regimes miss;
        # 5-15% in April-July 2026, 75% in September)
        trends = [trend_w_of(md.w1_ref, self._price_of(s)) for s, md in self.market_data.items()]
        trends = [t for t in trends if t is not None]
        self.market_state = {
            'mkt_1h': float(r1h.median()) if len(r1h) else None,
            'mkt_4h': float(r4h.median()) if len(r4h) else None,
            'btc_1h': float(btc['r1h'][0]) if btc.height and btc['r1h'][0] is not None else None,
            'btc_4h': float(btc['r4h'][0]) if btc.height and btc['r4h'][0] is not None else None,
            # eng-145: the 24h moves for the falling-market long veto (SignalBook._market_down)
            'mkt_1d': float(r1d.median()) if len(r1d) else None,
            'btc_1d': float(btc['r1d'][0]) if btc.height and btc['r1d'][0] is not None else None,
            'breadth_w': sum(t > 0 for t in trends) / len(trends) if len(trends) >= 20 else None,
        }
        self.market_state.update(self._shadow_market())

    def _shadow_market(self) -> Dict:
        """
        eng-149 (plan eng-148, stages 2.4 / 3.8; journal only, no rule reads them):
        - btc_below_ema50_4h: BTC's last closed 4h close under the EMA50 of its 4h closes;
        - liq_cascade_2h: the universe's long liquidations of the last 2h over the 2h average of the 22h before
          (a falling-market cascade at >= 3, the heuristic of the plan's market_down variant);
        - mkt_down_alt: 1 when either holds - the shadow variant of market_down (BTC 4h EMA50 or a cascade);
        - smt_majors: ICT SMT between BTC and ETH on the last 24 closed 1h candles: +1 = one made a new low of the
          window and the other did not (bullish), -1 = the same at the highs, 0 = none.
        """
        out = {'btc_below_ema50_4h': None, 'liq_cascade_2h': None, 'mkt_down_alt': None, 'smt_majors': None}
        now_ms = time.time() * 1000
        btc = self.market_data.get('BTC/USDT:USDT')
        if btc is not None:
            closed = [c[4] for c in btc.h4 if c[0] + 14_400_000 <= now_ms]
            if len(closed) >= 100:
                k, ema = 2 / 51, sum(closed[:50]) / 50
                for x in closed[50:]:
                    ema += k * (x - ema)
                out['btc_below_ema50_4h'] = int(closed[-1] < ema)
        recent = before = 0.0
        # eng-151: from the fetcher's 5m buckets (the per-coin event deques overflow on BTC / ETH within a day)
        for b, usd in list(self.fetcher.liq_long_5m.items()):
            age = now_ms - (b + 300_000)
            if -300_000 < age <= 7_200_000 - 300_000:
                recent += usd
            elif 7_200_000 - 300_000 < age <= 86_400_000 - 300_000:
                before += usd
        # the 22h baseline must be covered (after a restart the buckets refill over a day: None until then)
        first = self.fetcher.liq_live_since      # review eng-151: the OKX backfill's old buckets do not cover the day
        if before > 0 and first is not None and now_ms - first >= 86_400_000:
            out['liq_cascade_2h'] = recent / (before / 11)
        flags = [v for v in (out['btc_below_ema50_4h'],
                             None if out['liq_cascade_2h'] is None else int(out['liq_cascade_2h'] >= 3)) if v is not None]
        out['mkt_down_alt'] = int(any(flags)) if flags else None
        eth = self.market_data.get('ETH/USDT:USDT')
        if btc is not None and eth is not None:
            a = [c for c in btc.h1 if c[0] + 3_600_000 <= now_ms][-25:]
            b = [c for c in eth.h1 if c[0] + 3_600_000 <= now_ms][-25:]
            if len(a) == 25 and len(b) == 25 and a[-1][0] == b[-1][0]:
                lo_a, lo_b = a[-1][3] < min(c[3] for c in a[:-1]), b[-1][3] < min(c[3] for c in b[:-1])
                hi_a, hi_b = a[-1][2] > max(c[2] for c in a[:-1]), b[-1][2] > max(c[2] for c in b[:-1])
                out['smt_majors'] = 1 if lo_a != lo_b else -1 if hi_a != hi_b else 0
        return out

    @staticmethod
    def _shadow_coin(md: MarketData) -> Dict:
        """
        eng-149 (plan eng-148, stages 3.5 / 3.7 / 0.4; journal only): Crabel's narrow-range days on the last closed
        daily candle (nr4 / nr7: its range is the smallest of the last 4 / 7; inside_day: inside the day before), and
        the coin's volatility regime on closed 1h candles - atr_ratio = ATR(14) / the mean ATR(14) of the last 100
        hours, vol_regime = 'climax' (>= 1.8), 'compression' (<= 0.7), 'trend' (efficiency ratio of 14h >= 0.4)
        or 'range' (heuristic cuts, a label to split by, not a rule).
        """
        out = {'nr4': None, 'nr7': None, 'inside_day': None, 'atr_ratio': None, 'vol_regime': None}
        now_ms = time.time() * 1000
        days = [c for c in md.d1 if c[0] + 86_400_000 <= now_ms]
        if len(days) >= 7:
            rng = [c[2] - c[3] for c in days[-7:]]
            out['nr4'] = int(rng[-1] <= min(rng[-4:]))
            out['nr7'] = int(rng[-1] <= min(rng))
            out['inside_day'] = int(days[-1][2] <= days[-2][2] and days[-1][3] >= days[-2][3])
        h1 = [c for c in md.h1 if c[0] + 3_600_000 <= now_ms][-128:]
        if len(h1) >= 128:
            from levels import wilder_of
            tr = [max(c[2], p[4]) - min(c[3], p[4]) for p, c in zip(h1, h1[1:])]
            atr = [wilder_of(tr[:i], 14) for i in range(14, len(tr) + 1)]
            atr = [value for value in atr if value is not None]
            base = sum(atr[-100:]) / min(100, len(atr)) if atr else 0.0
            if base > 0 and atr:
                ratio = atr[-1] / base
                closes = [c[4] for c in h1[-15:]]
                path = sum(abs(y - x) for x, y in zip(closes, closes[1:]))
                er = abs(closes[-1] - closes[0]) / path if path else 0.0
                out['atr_ratio'] = ratio
                out['vol_regime'] = 'climax' if ratio >= 1.8 else 'compression' if ratio <= 0.7 \
                    else 'trend' if er >= 0.4 else 'range'
        return out

    def _positioning_features(self, symbol: str, md: MarketData) -> Dict:
        """
        eng-52 journal features (Compass review; context only, no rule uses them except the premium in `crowded`):
        the mark-vs-index premium over the last hour and its z-score against 24h (Binance's funding is stuck at 0.01%
        inside the premium's neutral band), the 1h funding mode (Binance moves a contract to hourly funding after a
        capped settlement), OI / 24h volume (leverage), Kaufman's efficiency ratio and the Choppiness index of the
        last 14 hours, and the coin's 24h return net of BTC x beta in its own residual std (relative strength).
        """
        import math
        out: Dict = {}
        oi5, p5 = (md.tier0 or {}).get('oi_change_5m'), (md.tier0 or {}).get('price_change_5m')
        out['liq_proxy'] = max(0.0, -oi5) if oi5 is not None and p5 is not None and p5 < 0 else 0.0 \
            if oi5 is not None else None
        hist = list(md.premium_hist)
        if len(hist) >= 20:
            now = hist[-1][0]
            last_h = [p for t, p in hist if now - t <= 3_600_000]
            vals = [p for _, p in hist]
            mean = sum(vals) / len(vals)
            sd = (sum((v - mean) ** 2 for v in vals) / len(vals)) ** 0.5
            out['prem_1h'] = sum(last_h) / len(last_h) if last_h else None
            out['prem_z'] = (out['prem_1h'] - mean) / sd if sd > 0 and out['prem_1h'] is not None else None
        hours = self.fetcher.funding_interval_hours.get(symbol)
        out['funding_1h'] = 1.0 if hours == 1 else 0.0 if hours else None
        out['funding_interval_h'] = float(hours) if hours else None          # audit C12: the cost model's interval
        state = (self.fetcher.venue_derivs.get(symbol) or {}).get('binance')
        out['oi_vol'] = state.oi_usd / md.quote_volume_24h if state is not None and state.oi_usd and \
            md.quote_volume_24h and time.time() * 1000 - state.oi_ts < 600_000 else None     # audit N18: a fresh OI
        h1 = list(md.h1)[-15:]
        if len(h1) == 15:
            closes = [c[4] for c in h1]
            path = sum(abs(b - a) for a, b in zip(closes, closes[1:]))
            out['er_1h'] = abs(closes[-1] - closes[0]) / path if path else None
            trs = [max(c[2] - c[3], abs(c[2] - p[4]), abs(c[3] - p[4])) for p, c in zip(h1, h1[1:])]
            span = max(c[2] for c in h1[1:]) - min(c[3] for c in h1[1:])
            out['chop_1h'] = 100 * math.log10(sum(trs) / span) / math.log10(14) if span > 0 and sum(trs) > 0 else None
        btc = self.market_data.get('BTC/USDT:USDT')
        if btc is not None and not symbol.startswith('BTC/') and len(md.h1) >= 169 and len(btc.h1) >= 169:
            a = {int(c[0]): c[4] for c in list(md.h1)[-169:]}
            b = {int(c[0]): c[4] for c in list(btc.h1)[-169:]}
            ts = sorted(set(a) & set(b))
            ra = [a[y] / a[x] - 1 for x, y in zip(ts, ts[1:])]
            rb = [b[y] / b[x] - 1 for x, y in zip(ts, ts[1:])]
            if len(ra) >= 100:
                mb = sum(rb) / len(rb)
                vb = sum((x - mb) ** 2 for x in rb)
                beta = sum((x - mb) * (y - sum(ra) / len(ra)) for x, y in zip(rb, ra)) / vb if vb else 1.0
                resid = [y - beta * x for x, y in zip(rb, ra)]
                sd = (sum(e * e for e in resid) / len(resid)) ** 0.5
                r24 = sum(resid[-24:])
                out['rs_btc_z'] = r24 / (sd * 24 ** 0.5) if sd > 0 else None
        return out

    def _btc_momentum(self) -> Optional[float]:
        """eng-100: BTC's return over the last regime_days CLOSED daily candles (the market regime), None without them."""
        md = self.market_data.get('BTC/USDT:USDT')
        n = CONFIG.exchange.regime_days
        if md is None or len(md.d1) <= n:
            return None
        now_ms = time.time() * 1000
        closed = [c for c in md.d1 if c[0] + 86_400_000 <= now_ms]
        if len(closed) <= n or not closed[-1 - n][4]:
            return None
        return float(closed[-1][4] / closed[-1 - n][4] - 1)

    def _btc_bias(self) -> Optional[int]:
        """
        eng-59: BTC's ICT bias (weekly, else daily: the close beyond the previous candle's high / low), the direction
        altcoins' ICT models trade with (SignalBook._against_day: 'against_btc').
        """
        md = self.market_data.get('BTC/USDT:USDT')
        if md is None:
            return None
        seen = False
        for bars in (md.w1, md.d1):
            if len(bars) >= 2:
                seen = True
                prev, last = bars[-2], bars[-1]
                bias = 1 if last[4] > prev[2] else -1 if last[4] < prev[3] else 0
                if bias:
                    return bias
        # 0 = known and neutral (inside both previous candles), None = no data (journaled NULL was both)
        return 0 if seen else None

    def _enrich(self, symbol: str, md: MarketData, sig: Dict):
        """Live context that is not part of the scored row."""
        sig['btc_mom_7d'] = self._btc_momentum()                  # eng-100: the market regime (executor risk)
        sig.update(self.market_state)
        sig.update(self._shadow_coin(md))                         # eng-149: NR4 / NR7 / volatility regime (journal)
        sig.update(self.ext.market_view())
        sig['us_session'] = us_session(time.time())               # eng-133: computed at the card, not cached
        sig.update(self.ext.of(symbol))
        sig['kimchi_prem'] = self.ext.kimchi(symbol, self._price_of(symbol))   # eng-134: shadow only
        sig.update(self.fetcher.icebergs.features(symbol))
        ctx = self._contexts.get(symbol)
        sig['coin_trend'] = ctx.trend if ctx is not None else None
        # ICT's daily bias: yesterday closed above the day before's high = bullish (the draw is the next buy-side
        # liquidity), below its low = bearish, inside = none (the 1h trend decides then)
        if len(md.d1) >= 2:
            prev, last = md.d1[-2], md.d1[-1]
            sig['daily_bias'] = 1 if last[4] > prev[2] else -1 if last[4] < prev[3] else 0
        # the trend of every higher timeframe (EMA20 slope, structure.coin_trend): Elder's tide is ~5x the leg's
        # timeframe (15m leg -> 1h, 1h -> 4h, 4h -> daily), Seiden's curve and Wyckoff's context read the daily one
        from strategies.structure import coin_trend
        sig['trend_4h'] = coin_trend(md.h4) if len(md.h4) >= 30 else None
        sig['trend_1d'] = coin_trend(md.d1) if len(md.d1) >= 30 else None
        # the weekly one, the top of ICT's top-down order (week -> day -> entry)
        if len(md.w1) >= 2:
            prev, last = md.w1[-2], md.w1[-1]
            sig['weekly_bias'] = 1 if last[4] > prev[2] else -1 if last[4] < prev[3] else 0
        sig['vol_ratio'] = ctx.vol_ratio if ctx is not None else None
        sig['btc_bias'] = self._btc_bias()
        # eng-59: VPIN / volume entropy / the leading venue of the last hour, once a minute per coin (~6 ms each:
        # every scan for 70 coins would cost the loop ~0.4s)
        minute = int((time.time() - zlib.crc32(symbol.encode()) % 60) // 60)      # coins spread over the minute
        cached = self._micro.get(symbol)
        if cached is None or cached[0] != minute:
            try:
                cached = (minute, self.fetcher.flow.micro_features(symbol, list(md.minute_klines)))
            except Exception as e:                   # context only: never break a scan
                logger.debug(f"micro features {symbol}: {e!r}")
                cached = (minute, {})
            self._micro[symbol] = cached
        sig.update(cached[1])
        sig.update(self._positioning_features(symbol, md))
        # eng-53: Binance's Monitoring Tag / a scheduled delisting (longs vetoed 'event_risk'), the nearness to the
        # 52-week high (Jia et al. 2025: predicts next week's cross-section; ours: rank IC +0.09, t 2.9, quintile
        # spread n.s.), the coin's 24h volume rank (reversal after extremes is an illiquid-coin effect)
        risk = getattr(self, 'event_risk', None)
        sig['event_risk'] = risk.of(symbol) if risk is not None else None
        news = risk.news_of(symbol) if risk is not None else None     # eng-135: shadow (the veto rides event_risk)
        sig['news'], sig['news_age_h'] = (news['kind'], news['age_h']) if news else (None, None)
        closes = [c[4] for c in list(md.d1)[-365:]]
        price = self._price_of(symbol)
        sig['near52'] = price / max(closes) if len(closes) >= 250 and price and max(closes) > 0 else None
        vols = sorted((m.quote_volume_24h or 0.0 for m in self.market_data.values()), reverse=True)
        sig['vol_rank'] = float(1 + sum(1 for v in vols if v > (md.quote_volume_24h or 0.0))) if vols else None
        sig['trend_w'] = trend_w_of(md.w1_ref, self._price_of(symbol))
        sig['volume_24h'] = md.quote_volume_24h or None
        sig['tier2_active'] = md.trades_subscribed
        sig['futures_cvd'] = sig.get('futures_cvd_5m', 0.0)
        sig['flow_aggregate_quality_ok'] = md.tier0.get('flow_aggregate_quality_ok')
        sig['spot_cvd_source'] = md.tier0.get('spot_cvd_source')
        for key in ('spot_delta_candle_5m', 'spot_cvd_event_5m'):
            sig[key] = md.tier0.get(key)
        sig['whales'] = self.fetcher.whales.flow(symbol, CONFIG.sweeps.window_sec)
        sig['whale_size'] = self.fetcher.whales.whale_size(symbol)
        sig['has_spot'] = bool(md.spot_symbol)
        sig['top_venue'] = md.tier0.get('top_venue', '')
        for key in ('gross_flow_5m', 'net_flow_5m', 'venues_flow_active', 'net_venues_active',
                    'top_gross_venue_share', 'net_top_venue_share'):
            sig[key] = md.tier0.get(key)
        sig['top_gross_venue'] = md.tier0.get('top_gross_venue', '')
        ratios = self.positioning.ratios.get(symbol, {})
        sig['top_ratio'] = ratios.get('binance_top_pos')
        sig['ls_global'] = ratios.get('binance_global')
        sig['ls_top'] = ratios.get('binance_top_acc')
        sig['ls_bybit'] = ratios.get('bybit')
        sig['ls_okx'] = ratios.get('okx')
        hl = self.positioning.hl_summary(symbol)
        sig.update(hl)
        # the tracked accounts' net position: 0 when none of them holds the coin; no value only where the coin
        # is not listed on Hyperliquid (or before the first positions refresh)
        on_hl = 'hyperliquid' in self.fetcher.symbol_map.by_key.get(symbol, {}) and self.positioning.hl_current()
        sig['hl_net_usd'] = hl['hl_long_usd'] - hl['hl_short_usd'] if on_hl else None
        # relative to the universe median: the raw premium is USD vs USDT and carries the USDT basis (~a few bp)
        premium = self._coinbase_premium(md)
        sig['cb_premium'] = premium - self._cb_median if premium is not None and self._cb_median is not None else None
        now = time.gmtime()
        sig['hour_utc'], sig['weekend'] = now.tm_hour, int(now.tm_wday >= 5)
        sig['basis'] = md.basis
        sig['book_eaten'] = md.book_eaten
        depth = self.fetcher.depth.metrics(symbol)
        sig['depth_imb'] = depth.get('imbalance_1') if depth else None
        sig['depth'] = depth
        derivs = self.fetcher.deriv_snapshot(symbol)
        sig['agg_oi_change_1h'] = derivs['agg_oi_change_1h']
        sig['agg_funding_8h'] = derivs['agg_funding_8h']
        # Keep settled/predicted/mixed funding provenance beside the numeric
        # aggregate; a rate without its settlement kind is not decision-safe.
        sig['agg_funding_kind'] = derivs.get('agg_funding_kind', 'unknown')
        sig['oi_venues'] = derivs['oi_venues']
        trend = sig.get('mkt_1h') or sig.get('btc_1h')
        vol = sig.get('vol_ratio')
        self.regime = rule_regime(trend=trend, volatility=vol)
        sig['regime'] = self.regime
        if sig.get('funding_rate') is None:
            sig['funding_rate'] = md.funding_rate

    def _coinbase_premium(self, md: MarketData) -> Optional[float]:
        """
        Coinbase USD price vs Binance spot (USDT): the live Coinbase trade when it is fresh, else Coinbase's last price
        from the bulk products call (at most two calls old); no value only for a coin not listed on Coinbase.
        """
        now_ms = time.time() * 1000
        max_age = CONFIG.positioning.coinbase_max_age_sec * 1000
        spot = md.spot_minute_klines[-1] if md.spot_minute_klines else None
        if not spot or now_ms - spot[0] > max_age + 60_000:
            return None
        if md.coinbase_price and now_ms - md.coinbase_ts <= max_age:
            coinbase = md.coinbase_price
        elif md.coinbase_rest_price and now_ms - md.coinbase_rest_ts <= 2 * self.fetcher.COINBASE_PRODUCTS_INTERVAL_SEC * 1000:
            coinbase = md.coinbase_rest_price
        else:
            return None
        # Binance spot is quoted in the unprefixed coin (PEPE), the key's unit may be 1000PEPE
        binance = spot[4] * self.fetcher.symbol_map.key_multiplier.get(md.symbol, 1.0)
        return coinbase / binance - 1 if binance else None

    async def _minute_hole_pass(self) -> None:
        """Repair missing closed minutes, prioritising the worst symbols.

        The old fixed 15-symbol/10-minute cadence could not catch up after a
        reconnect wave across the universe.  The budget is configurable and
        the per-symbol retry interval is short enough to keep the queue moving
        while the REST gate still controls exchange weight.
        """
        try:
            now_ms = int(time.time() * 1000)
            holes = {s: len(self.fetcher.minute_holes(md.minute_klines, md.minute_closed_until,
                                                       listed_ms=md.listed_ms))
                     for s, md in list(self.market_data.items())}
            bad = sorted(((n, s) for s, n in holes.items() if n), reverse=True)
            if not bad:
                return
            left, done = 0, 0
            last = self.__dict__.setdefault('_hole_patched', {})
            for n, s in bad:
                if done >= CONFIG.timeframe.hole_repair_coins_per_pass:
                    break
                md = self.market_data.get(s)
                if md is None or now_ms - last.get(s, 0) < CONFIG.timeframe.hole_repair_retry_sec * 1000:
                    continue
                last[s] = now_ms
                done += 1
                left += await self.fetcher.patch_minute_holes(s, md, now_ms)
            if not done:
                return
            top = ", ".join(f"{s.split('/')[0]} {n}" for n, s in bad[:8])
            logger.info(f"Minute holes: {len(bad)} coins, {sum(n for n, _ in bad)} minutes missing in the last 4h "
                        f"(worst: {top}); refilled {done} coins, {left} minutes still missing there")
        except Exception as e:
            logger.warning(f"Minute holes pass: {e!r}")

    async def _btc_m5(self) -> List:
        """eng-160b: BTC's last 290 closed 5m candles for the beta residual (pd_vs_btc_resid), cached per 5 minutes."""
        now = time.time() * 1000
        cached = getattr(self, '_btc_m5_cache', None)
        if cached and int(now // 300_000) == int(cached[0] // 300_000):
            return cached[1]                 # eng-163 (audit F-06): refreshed at each 5m boundary, not 300 s after a fetch
        try:
            k = await self.fetcher._fetch_klines('futures', 'BTC/USDT:USDT', '5m', 290, priority=1)
            if not k:
                raise ValueError('BTC 5m candles failed validation')
            rows = [[int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4])] for x in k or [] if int(x[6]) < now]
            self._btc_m5_cache = (now, rows)
            return rows
        except Exception as e:
            logger.debug(f"BTC 5m for the beta residual: {e!r}")
            return []

    def _minute_candles(self, symbol: str):
        """FINAL futures 1m candles only: entry triggers are closes, and a running minute's close is just the live price."""
        md = self.market_data.get(symbol)
        if md is None:
            return []
        return [c for c in list(md.minute_klines) if c[0] <= md.minute_closed_until]

    PRICE_MAX_AGE_SEC = 60

    def _price_of(self, symbol: str) -> Optional[float]:
        """
        Freshest futures price: the latest ticker sample or the 1m kline close, whichever is newer. None when both
        are older than PRICE_MAX_AGE_SEC, so a stalled stream never drives SL/TP decisions with a frozen price.
        """
        md = self.market_data.get(symbol)
        if md is None:
            return None
        now_ms = time.time() * 1000
        candidates = []
        if md.ticker_samples:
            ts, price, _ = md.ticker_samples[-1]
            candidates.append((ts, price))
        if md.minute_klines:
            candle = md.minute_klines[-1]
            # audit C03: the kline's price is dated by its last stream event; without one, a final candle by its close
            # and a forming one by its open (open + 60s made a stale forming candle 'now' and beat a newer trade)
            ev_open, ev_ms = getattr(md, 'kline_event', (0, 0.0))
            if ev_open == candle[0] and ev_ms:
                ts = min(now_ms, ev_ms)
            elif candle[0] <= getattr(md, 'minute_closed_until', 0):
                ts = min(now_ms, candle[0] + 60_000)
            else:
                ts = candle[0]
            candidates.append((ts, candle[4]))
        fresh = [(ts, p) for ts, p in candidates if p and now_ms - ts <= self.PRICE_MAX_AGE_SEC * 1000]
        return float(max(fresh)[1]) if fresh else None

    # ------------------------------------------------------------------ level maps (zones.py)

    def _candles_15m(self, symbol: str) -> Tuple[List[List[float]], Optional[float]]:
        """Closed 15m futures candles [ts, o, h, l, c, quote_vol, taker_buy] and the latest ATR."""
        return self._part_candles(self._frame_parts.get(symbol))

    @staticmethod
    def _part_candles(part: Optional[pl.DataFrame]) -> Tuple[List[List[float]], Optional[float]]:
        return part_candles(part)

    def _build_levels(self, symbol: str) -> Tuple[List[RawLevel], Optional[float], List[List[float]]]:
        md = self.market_data.get(symbol)
        candles, atr = self._candles_15m(symbol)
        if md is None or not candles or not atr:
            return [], atr, candles
        if not self._level_history_ready(symbol):
            return [], atr, candles
        # the map the plans use (worker-built: 1h swings, previous day / week, sessions, 4h / daily / weekly FVG / OB /
        # breakers); the page built its own map from the card-only 1h history - for a coin without a card it held no
        # 1h / 4h / daily / weekly level at all (BTC 2026-10-05: only 15m zones next to the weekly levels of the owner's
        # analyst). The fallback builds the same inputs as Scanner._map_job.
        raw = self._level_raw.get(symbol) or self._quick_raw.get(symbol)
        if raw:
            return list(raw), atr, candles
        h1 = list(md.h1) if len(md.h1) >= len(md.htf_klines) else list(md.htf_klines)
        raw = build_raw(candles, h1, md.htf_oi, list(md.liq_events), atr, time.time() * 1000,
                        candles_4d=list(md.htf_5m) or h1[-96:], candles_1d=list(md.d1), candles_4h=list(md.h4),
                        candles_1w=list(md.w1), day_pocs=md.day_pocs, symbol=symbol)
        return raw, atr, candles

    async def levels_loop(self):
        """
        Keep the level map of every coin with an open card: 1h history (REST, hourly), rebuilt in a worker thread
        when a 15m candle closed, the 1h history changed or refresh_sec passed.
        """
        while self._running:
            await asyncio.sleep(15)
            try:
                symbols = sorted({s.symbol for s in self.book.signals.values() if not s.finished})
                for symbol in list(self._level_raw):
                    if symbol not in symbols:
                        self._level_raw.pop(symbol, None)
                        self._level_sig.pop(symbol, None)
                jobs, signatures = [], {}
                now_ms = time.time() * 1000
                for symbol in symbols:
                    md = self.market_data.get(symbol)
                    if md is None:
                        continue
                    await self.fetcher.load_htf(symbol)
                    history = self._level_history_status(symbol)
                    if not self._level_history_ready(symbol, history):
                        self._level_raw.pop(symbol, None)
                        self._level_sig.pop(symbol, None)
                        continue
                    history_signature = self._level_history_signature(symbol, history)
                    signature = (md.closed_until, md.htf_loaded, md.history_version, history_signature,
                                 int(time.time() // CONFIG.zones.refresh_sec))
                    if self._level_sig.get(symbol) == signature:
                        continue
                    part = self._frame_parts.get(symbol)
                    if part is not None and not part.is_empty():
                        jobs.append(self._map_job(symbol, part, False, now_ms))
                        signatures[symbol] = signature
                # Full maps of the card coins in the maps worker process (pure Python: off the GIL of the loop)
                for symbol, (raw, _) in (await self._build_maps(jobs)).items():
                    if (raw and symbol in self.market_data and
                            self._level_history_signature(symbol) == signatures[symbol][3]):
                        self._level_raw[symbol], self._level_sig[symbol] = raw, signatures[symbol]
                        # Snapshot of the liquidation levels this map expects (forward test, see journal.py)
                        levels = [(l.kind, l.price, l.side, l.size) for l in raw + self._live_levels(symbol)
                                  if l.kind in ('liq_est', 'liq_hl')]
                        if self.journal and levels:
                            await self.journal.arecord_liq_levels(int(now_ms), symbol, self._price_of(symbol), levels)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"Level maps failed: {e}", exc_info=True)

    def _live_levels(self, symbol: str) -> List[RawLevel]:
        """Fresh local book observations and selected-account Hyperliquid estimates for chart overlays."""
        depth = self.fetcher.depth.metrics(symbol) or {}
        out = self.positioning.hl_levels(symbol, self._price_of(symbol))
        now_ms = int(time.time() * 1000)
        for level in out:
            level.source = 'hyperliquid_selected_accounts'
            level.created_at = int(self.positioning.hl_ts * 1000)
            level.updated_at = int(self.positioning.hl_ts * 1000)
        if depth.get('bid_wall'):
            out.append(RawLevel(depth['bid_wall'], 'wall', 'bid wall', -1, source='binance_orderbook',
                                created_at=now_ms, updated_at=now_ms))
        if depth.get('ask_wall'):
            out.append(RawLevel(depth['ask_wall'], 'wall', 'ask wall', +1, source='binance_orderbook',
                                created_at=now_ms, updated_at=now_ms))
        # Heatmap: resting liquidity that stayed in the book (not a flashed wall)
        for price, side, usd in self.fetcher.depth.liquidity_bands(symbol):
            out.append(RawLevel(price, 'book', f"{'bid' if side > 0 else 'ask'} liquidity ${usd / 1e3:,.0f}k",
                                -side, usd, source='binance_orderbook_heatmap', created_at=now_ms, updated_at=now_ms))
        return out

    def _plan_key(self, symbol: str) -> Optional[tuple]:
        """
        Everything a card's plan is computed from; the book recomputes the plan only when this changes. Items 1-3 are
        the live 15m candle (only leg plans follow it: signal_book.LIVE_KEY).
        """
        md = self.market_data.get(symbol)
        part = self._frame_parts.get(symbol)
        if md is None or part is None:
            return None
        live = md.live_candle('futures') or {}
        depth = self.fetcher.depth.metrics(symbol) or {}
        walls = (depth.get('bid_wall'), depth.get('ask_wall'))
        return (id(part), live.get('timestamp'), live.get('high'), live.get('low'),
                md.history_version, self._level_history_signature(symbol),
                self._level_sig.get(symbol), self._context_sig.get(symbol), md.htf_loaded,
                self.positioning.hl_ts, walls,
                self.fetcher.depth.bands_version(symbol))

    def _levels_of(self, symbol: str) -> Optional[List[RawLevel]]:
        # The full map of a card coin (1h history, liquidation estimates), else the quick map of its 15m candles
        # eng-105: without order-book WALLS - of ~1000 walls tracked on BTC / ETH / SOL / XRP / BNB in 10 minutes ~800
        # were pulled, ~170 shrank, 2 were traded through and NONE was filled (30-60 s lives): no target / level for a
        # plan (the chart still draws them)
        live = [l for l in self._live_levels(symbol) if l.kind != 'wall']
        if not self._level_history_ready(symbol):
            return live or None
        levels = (self._level_raw.get(symbol) or self._quick_raw.get(symbol, [])) + live
        return levels or None

    async def coin_detail(self, symbol: str) -> Dict:
        """One coin for the web page: candles, the level map (the card's plan when there is one), open cards."""
        md = self.market_data[symbol]
        start_history_version = md.history_version
        # The page must not wait for REST (3 requests, one of weight 10, queued behind the rate budget: ~40s when
        # many coins were opened): answer with what is in memory, load the history in the background, and the page
        # asks again while htf_loaded is 0
        if not md.htf_loaded:
            self.fetcher.load_htf_background(symbol)
        raw, atr, candles = await asyncio.to_thread(self._build_levels, symbol)
        level_inputs_ready = self._level_history_ready(symbol)
        if md.history_version != start_history_version or not level_inputs_ready:
            raw = []
        minutes = list(md.minute_klines)            # closed minutes + the forming one (updated in place)

        def forming(rows, tf_ms):
            # the in-progress candle of tf_ms built from the minute stream (the page showed 15m / 1h candles only
            # once they closed): replaces / extends the last bar of `rows`
            if not minutes:
                return rows
            start = int(minutes[-1][0]) // tf_ms * tf_ms
            part = [m for m in minutes if m[0] >= start]
            rows = [r for r in rows if r[0] < start]
            # the minute ring holds 10h: a 4h / daily candle that began earlier opens at the previous close (its
            # high / low before the ring are unknown - approximated by the part we hold)
            o = part[0][1] if minutes[0][0] <= start or not rows else rows[-1][4]
            bar = [start, o, max(o, max(m[2] for m in part)), min(o, min(m[3] for m in part)), part[-1][4], 0.0, 0.0]
            return rows + [bar]
        candles = forming(candles, 900_000)
        cards = [s for s in self.book.signals.values() if s.symbol == symbol]
        # the full map (all timeframes) on every chart; the card's own zone / targets / levels are drawn over it (the
        # card plan's zone list held a handful of zones - TAO 4 - and the chart lost its levels)
        zones = merge(raw + self._live_levels(symbol), atr, symbol=symbol) if atr else []
        if level_inputs_ready and not zones:
            for s in cards:
                if s.plan and s.plan.get('zones'):
                    zones = s.plan['zones']
                    break
        price = self._price_of(symbol)
        if price and atr:
            # the 1h chart spans days: the window reaches 3 daily ATRs (25 x the 15m ATR was ~3% - levels vanished)
            span = max(25 * atr, 3 * (self._tf_atrs(symbol).get('1d') or 0.0))
            zones = [z for z in zones if abs(z.price - price) <= span]
        from webui import card_view
        now = time.time()
        # 5m: the 4-day REST history (level-map input) extended by the live 1m stream
        stream_5m = resample(list(md.minute_klines), 5, complete=False)   # display: the forming bar too
        history_5m = [c for c in md.htf_5m if not stream_5m or c[0] < stream_5m[0][0]]
        candles_5m = history_5m + stream_5m
        # 1h: 4 days, so a leg of hours or days is visible whole
        # every coin has 200 closed 1h candles (md.h1); the card-only REST history was empty for the rest (no chart, no
        # events on the 1h); + the forming hour
        base_1h = list(md.h1)[-120:] if len(md.h1) >= len(md.htf_klines) else list(md.htf_klines)
        if len(base_1h) < 24 and candles:
            # the 1h history loads a few minutes after a start (all coins, 2 requests each): until then the 1h chart
            # showed only the forming candle - the closed 15m candles grouped into complete hours stand in for it
            hours = {}
            for c in candles:
                hours.setdefault(int(c[0]) // 3_600_000 * 3_600_000, []).append(c)
            base_1h = [[t, g[0][1], max(x[2] for x in g), min(x[3] for x in g), g[-1][4], sum(x[5] for x in g)]
                       for t, g in sorted(hours.items()) if len(g) == 4]
        candles_1h = forming(base_1h, 3_600_000)
        # the two-sided scenario card (1h ladder, descriptive geometric baseline)
        btc = self.market_data.get('BTC/USDT:USDT')
        btc_closes = [c[4] for c in btc.h1] if btc and btc.h1 else None
        scenario_inputs = self._scenario_context_inputs(symbol)
        scenario_ready = scenario_inputs['ready']
        scenario_state = scenario_inputs['state'] if scenario_ready else 'UNAVAILABLE'
        scenario_missing = list(scenario_inputs.get('missing_optional_timeframes', []))
        btc_valid = bool(btc and self._scenario_history_ready(btc.symbol))
        if not symbol.startswith('BTC/') and not btc_valid:
            scenario_missing.append('BTC 1h context')
            scenario_state = 'VALID_PARTIAL' if scenario_ready else 'UNAVAILABLE'
        scenario_reason = None if scenario_ready else 'required_1h_history_not_valid_complete'
        try:
            if scenario_ready:
                scenario_reason = 'valid_history_but_no_scenario_levels'
                scenario = await self._build_scenario_if_history_stable(
                    symbol, list(md.h1), price, now * 1000,
                    btc_closes if btc_valid or symbol.startswith('BTC/') else None,
                    (), self.macro.features(now * 1000) if CONFIG.fred_enabled else {}, scenario_inputs['daily'],
                    scenario_inputs['hourly_30d'], symbol=symbol,
                    volume_24h=md.quote_volume_24h or None,
                    depth_slip_bps=self.scenario_depth_slip(symbol),
                    tick_size=__import__('symbols').price_tick_size(self.fetcher.futures_exchange, symbol),
                    btc_candles_1h=list(btc.h1) if btc_valid and btc else None,
                    raw_levels=raw, level_atr=atr)
                if md.history_version != start_history_version or not self._scenario_history_ready(symbol):
                    scenario = None
                    scenario_reason = 'history_changed_during_calculation'
                if scenario is not None:
                    scenario_reason = None
                    if CONFIG.fred_enabled:
                        scenario['macro'] = self.macro.snapshot(now * 1000)
                    scenario['data_quality'] = {'state': scenario_state,
                                                'missing_optional_context': scenario_missing}
            else:
                scenario = None
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"scenario for {symbol} failed: {e}")
            scenario = None
            scenario_reason = f'scenario_calculation_error:{type(e).__name__}'
        return {
            'scenario': scenario,
            'analytics_quality': {
                'levels': self._level_quality(symbol).get('state') if level_inputs_ready and
                           md.history_version == start_history_version else 'UNAVAILABLE',
                'level_details': self._level_quality(symbol) if level_inputs_ready and
                                 md.history_version == start_history_version else {'state': 'UNAVAILABLE'},
                'scenario': (scenario_state if scenario is not None else 'UNAVAILABLE'),
                'scenario_reason': scenario_reason,
                'history_version': md.history_version,
                'baseline_attempted': md.baseline_attempted,
                'baseline_loaded': md.baseline_loaded,
                'baseline_validated': md.baseline_validated,
                'history_validated': md.history_validated,
            },
            'symbol': symbol, 'price': price, 'atr': atr,
            'candles_15m': candles,
            'candles_5m': candles_5m,
            'candles_1h': candles_1h,
            # 4h / daily from their own REST histories (200 / 370 closed candles) + the forming one from the minutes
            'candles_4h': forming([list(r) for r in md.h4][-200:], 14_400_000) if len(md.h4) else [],
            'candles_1d': forming([list(r) for r in md.d1][-370:], 86_400_000) if len(md.d1) else [],
            'zones': [z.as_dict() for z in zones],
            'cards': [card_view(s, now, md.d1) for s in cards],
            'liquidations': [list(e) for e in md.liq_events if now * 1000 - e[0] <= 86_400_000][-300:],
            'heatmap': self.fetcher.depth.heatmap(symbol),
            'htf_loaded': md.htf_loaded,
            'flow_15m': self._flow_series(md),
            'funding': md.funding_rate,
        }

    @staticmethod
    def _flow_series(md) -> List:
        """[[open ms, open interest (base), futures taker delta USD, spot taker delta USD]] of the last 500 15m candles
        (the chart's OI / CVD panes; the page accumulates the deltas into CVD over the visible window)."""
        fut = md.futures_df
        if fut is None or fut.is_empty():
            return []
        fut = fut.tail(500).select(['timestamp', 'open_interest', 'taker_delta'])
        spot = {}
        if md.spot_df is not None and not md.spot_df.is_empty():
            spot = dict(md.spot_df.tail(500).select(['timestamp', 'taker_delta']).iter_rows())
        return [[int(t), oi, fd, spot.get(t)] for t, oi, fd in fut.iter_rows()]

    # ------------------------------------------------------------------ background loops

    async def event_risk_loop(self):
        """Binance's Monitoring Tag and scheduled perpetual delistings (event_risk.py), hourly; the Binance / Upbit
        announcements (eng-135) every 2 minutes; all off the loop."""
        from event_risk import EventRisk
        self.event_risk = getattr(self, 'event_risk', None) or EventRisk()
        last_full = 0.0
        while self._running:
            try:
                if time.time() - last_full >= 3600:
                    await asyncio.to_thread(self.event_risk.refresh)
                    last_full = time.time()
                await asyncio.to_thread(self.event_risk.refresh_news)
            except Exception as e:
                logger.warning(f"Event risk refresh failed: {e!r}")
            await asyncio.sleep(120)

    async def macro_loop(self):
        """FRED macro context (US10Y, dollar index, Brent) for the scenario card, refreshed every 6h off the loop."""
        while self._running:
            try:
                ok = await asyncio.to_thread(self.macro.refresh)
                if not ok:
                    logger.warning("Macro context (FRED) unavailable; scenario cards run without it")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"Macro refresh failed: {e}")
            await asyncio.sleep(6 * 3600)

    async def universe_loop(self):
        """Re-select the universe hourly: new listings join, dropped coins leave (open cards finish first)."""
        while self._running:
            try:
                # hourly, or a minute after Binance announced a listing / status change (!contractInfo)
                await asyncio.wait_for(self.fetcher.contract_event.wait(), CONFIG.exchange.universe_refresh_sec)
                self.fetcher.contract_event.clear()
                await asyncio.sleep(60)
            except asyncio.TimeoutError:
                pass
            try:
                symbols = await self.fetcher.fetch_top_symbols()
                keep = {s.symbol for s in self.book.signals.values() if not s.finished}
                added, removed = self.fetcher.apply_universe(symbols, keep)
                if not added and not removed:
                    continue
                logger.info(f"Universe refresh: +{len(added)} {added[:10]} / -{len(removed)} {removed[:10]}")
                self.market_data = self.fetcher.markets
                for s in removed:
                    self._rows.pop(s, None)
                    self._agg_hist.pop(s, None)
                    self._quick_raw.pop(s, None)
                    self._context_sig.pop(s, None)
                self._heavy_signature = None
                await self.fetcher.restart_streams(list(self.market_data))
                if added:
                    self.fetcher._spawn(self.fetcher.fetch_rest_baselines(added))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if not NETWORK.failed("universe refresh", e):
                    logger.warning(f"Universe refresh failed: {e}")

    async def positioning_loop(self):
        """
        Long / short ratios (Binance, Bybit, OKX; context and journal features): coins with open cards every
        positioning_cache_sec, every other universe coin every positioning_universe_sec, cards first.
        """
        cfg = CONFIG.rest
        while self._running:
            await asyncio.sleep(30)
            try:
                # eng-168y: the pinned / briefing coins first - their positioning is in every briefing and analysis
                pinned = [f"{b}/USDT:USDT" for b in CONFIG.exchange.pinned_bases if f"{b}/USDT:USDT" in self.market_data]
                cards = list(dict.fromkeys(pinned + sorted({s.symbol for s in self.book.signals.values() if not s.finished})))
                due = [s for s in cards if self.positioning.ratio_age(s) >= cfg.positioning_cache_sec]
                due += [s for s in self.market_data
                        if s not in cards and self.positioning.ratio_age(s) >= cfg.positioning_universe_sec]
                if due:
                    await self.positioning.refresh_ratios(due)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                errors.report('scanner.positioning_loop', e, "Positioning refresh failed")

    async def state_loop(self):
        """Every minute: persist state and log a health line (loop timings, per-venue message rates)."""
        last_counts: Dict[str, int] = {}
        last_bytes: Dict[str, int] = {}
        last_memory = 0.0
        try:
            import psutil
            proc = psutil.Process()
            proc.cpu_percent(None)   # the first reading only starts the measurement
        except Exception as e:
            errors.report('scanner.psutil', e, 'Health line without cpu / memory')
            proc = None
        while self._running:
            await asyncio.sleep(60)
            await asyncio.to_thread(self._save_state)
            status = self.fetcher.venue_status()
            rates = []
            for venue, st in sorted(status.items()):
                count = st.get('messages', 0)
                lag = (st.get('lag_ms') or 0) / 1000
                kb = (st.get('bytes', 0) - last_bytes.get(venue, 0)) / 60 / 1024
                last_bytes[venue] = st.get('bytes', 0)
                rate = f"{venue} {(count - last_counts.get(venue, 0)) / 60:.0f}/s {kb:.0f}KB/s"
                state = st.get('health_state', 'UNKNOWN')
                if state in ('DISCONNECTED', 'STALE', 'UNKNOWN'):
                    rate += f" {state}"
                if lag > 1.5:
                    rate += f" lag {lag:.1f}s"
                rates.append(rate)
                last_counts[venue] = count
            process, cpu, rss = "", None, None
            if proc is not None:
                # cpu: % of one core over the last minute (read once: a second call measures since the first)
                cpu, rss = proc.cpu_percent(None), proc.memory_info().rss / 2**20
                process = f", cpu {cpu:.0f}%, mem {rss:.0f}MB"
            failed = errors.health_text()
            import macro_calendar
            macro_bad = macro_calendar.coverage(time.time() * 1000)
            if macro_bad:
                failed = (failed + '; ' if failed else '') + f"macro veto degraded: {macro_bad}"
            gc_line = self.watchdog.gc_text()
            candle_history = self.fetcher.history_diagnostics()
            # the same reading for /api/health (external monitoring, the dashboard's health tab)
            self.health = {'ts': time.time(), 'tier0_sec': self.last_tier0_sec, 'scan_sec': self.last_scan_sec,
                           'heavy_sec': self.last_heavy_sec, 'books': len(self._hot), 'streams': rates,
                           'venue_status': status,
                           'rest_book_status': {f"{key[0]}|{key[1]}": value
                                                for key, value in self.ext.rest_book_status().items()},
                           'open_interest_status': self.fetcher.oi_diagnostics(),
                           'flow_coverage': self.fetcher.flow.coverage_diagnostics(
                               self.fetcher.universe_symbols, self.fetcher.flow_venues_of,
                               window_sec=CONFIG.tier0.window_sec),
                           'kline_stream_status': self.fetcher.kline_diagnostics(),
                           'candle_history': candle_history,
                           'signals': getattr(self, 'signal_diagnostics', {'state': 'INITIALIZING'}),
                           'recorder_status': dict(getattr(__import__('recorder'), 'RECORDER_STATUS', {})),
                           'down': [venue for venue, st in sorted(status.items())
                                    if st.get('health_state', 'UNKNOWN') in ('DISCONNECTED', 'STALE', 'UNKNOWN')],
                           'cpu_pct': cpu, 'rss_mb': rss,
                           'backfill': dict(getattr(self.fetcher, 'backfill_stats', {})),
                           'okx_flow_seed': dict(getattr(self.ext, 'okx_seed_stats', {})),
                           'raw_event_log': self.fetcher.raw_log.diagnostics(),
                           'depth_diagnostics': dict(self.fetcher.depth.diagnostics()),
                           'pool_metrics': dict(getattr(self, '_pool_metrics', {})),
                           'backfill_jobs': {
                               'counts': dict(__import__('collections').Counter(
                                   str(v.get('state')) for v in getattr(self.fetcher, '_backfill_state', {}).values())),
                               'active': {
                                   f'{k[0]}|{k[1]}': v for k, v in getattr(self.fetcher, '_backfill_state', {}).items()
                                   if v.get('state') in ('queued', 'running')
                               },
                           },
                           'gc': gc_line, 'errors': failed}
            await self._minute_hole_pass()
            bf = getattr(self.fetcher, 'backfill_stats', {})
            hr = getattr(self.fetcher, 'history_recovery_stats', {})
            bf_text = (f"; backfill req {bf.get('requested', 0)} attempted {bf.get('attempted', 0)} "
                       f"verified {bf.get('verified', 0)} failed {bf.get('failed', 0)}")
            logger.info(f"Health: tier0 {self.last_tier0_sec:.2f}s, scan {self.last_scan_sec:.2f}s "
                        f"(heavy {self.last_heavy_sec:.2f}s), books {len(self._hot)}{process}, "
                        f"1m gaps patched {RESAMPLE_QUALITY['patched']} / dropped "
                        f"{RESAMPLE_QUALITY['dropped']} (main process), streams " + ", ".join(rates)
                        + bf_text + (f"; {gc_line}" if gc_line else '') + (f"; {failed}" if failed else '')
                        + (f"; candle recovery {hr.get('recovered', 0)} verified / {hr.get('incomplete', 0)} partial / "
                           f"{hr.get('failed', 0)} failed" if hr else ''))
            if time.time() - last_memory >= 1800:
                # where the memory sits (process classes + the bot's own structures), every 30 minutes (the walk holds
                # the GIL for 1-2 s: it showed in the watchdog's thread stacks every 10 minutes)
                last_memory = time.time()
                try:
                    import memreport
                    # off the loop: walking the containers took 1.2s (2026-10-05); a container changing size while
                    # it is read raises, reported and retried in 10 minutes
                    logger.info("memory report: %s", await asyncio.to_thread(memreport.linux_memory_status))
                except Exception as e:
                    errors.report('scanner.memreport', e)

    def _save_state(self):
        if not getattr(self, '_state_loaded', False):
            # a stop during start-up, before _load_state: saving now would overwrite the open cards with an empty
            # book, and the demo then closes every position as an orphan (2026-10-21 12:06 -> 11 ORPHAN closes)
            logger.warning("State not saved: the start-up stopped before the saved state was loaded")
            return
        path = CONFIG.journal.state_path
        try:
            state = {'saved_at': time.time(), 'book': self.book.state(), 'whales': self.fetcher.whales.state()}
            atomic_write(path, json.dumps(state).encode('utf-8'))
        except Exception as e:
            logger.warning(f"State save failed: {e}")

    def _load_state(self):
        path = CONFIG.journal.state_path
        if not os.path.exists(path):
            self._state_loaded = True
            return
        try:
            with open(path, encoding='utf-8') as f:
                state = json.load(f)
            self.book.load_state(state.get('book'), time.time())
            self.fetcher.whales.load_state(state.get('whales'))
            open_cards = sum(1 for s in self.book.signals.values() if not s.finished)
            logger.info(f"State restored: {open_cards} open cards, {len(state.get('whales') or {})} whale histograms")
            self._state_loaded = True
        except Exception as e:
            # keep the file and never close demo trades as orphans this run (their stops stay on BingX); the state
            # stays unsaved until a restart reads it, so a bad read cannot wipe the open cards
            logger.warning(f"State restore failed ({e}); state is not saved and orphans are not closed this run")
            try:
                import shutil
                shutil.copy2(path, path + '.bad')
            except OSError:
                pass

    # ------------------------------------------------------------------ output

    def _market_context(self) -> Dict[str, Dict]:
        """BTC / ETH price, 5m move and funding for the header."""
        context = {}
        for symbol in ('BTC/USDT:USDT', 'ETH/USDT:USDT'):
            md = self.market_data.get(symbol)
            price = self._price_of(symbol)
            if md is not None and price:
                context[symbol.split('/')[0]] = {
                    'price': price,
                    'change_5m': md.tier0.get('price_change_5m', 0.0),
                    'funding': md.funding_rate,
                }
        return context

    def _warmup_status(self) -> str:
        parts = []
        loaded = self.fetcher.baselines_loaded()
        if loaded < len(self.market_data):
            parts.append(f"history {loaded}/{len(self.market_data)}")
        warmup_left = CONFIG.tier0.warmup_sec - (time.time() - self._started_at)
        if warmup_left > 0:
            parts.append(f"warm-up {int(warmup_left // 60)}:{int(warmup_left % 60):02d} (no signals yet)")
        return " | ".join(parts)

    CONFIRM_RU = {'flow': 'поток', 'spot': 'спот', 'oi': 'OI', 'orderflow': 'ордерфлоу', 'vsa': 'VSA',
                  'htf_zone': 'зона ст.ТФ', 'smt': 'SMT', 'killzone': 'килзона'}
    EVENT_RU = {'ENTRY': 'вход', 'ZONE': 'в зоне', 'TP1': 'TP1', 'TP2': 'TP2', 'TP3': 'TP3', 'SL': 'стоп',
                'CLOSED': 'закрыта', 'INVALID': 'отменена', 'RESTOP': 'стоп перенесён', 'PARTIAL': 'половина зафиксирована'}

    @staticmethod
    def _why_ru(reason: Optional[str]) -> str:
        r = reason or ''
        for en, ru in (("the method's session ended", 'конец сессии метода'), ('time stop', 'по времени (нет движения)'),
                       ('trade open', 'по времени (лимит жизни сделки)'), ('opposite Bollinger band', 'дошли до противоположной полосы Боллинджера'),
                       ('Turtles', 'выход по каналу Turtles'), ('Connors', 'выход Connors (SMA5)'),
                       ('opposite', 'противоположный сигнал'), ('older signal logic', 'смена версии логики')):
            if en in r:
                return ru
        return r or 'по правилу метода'

    @staticmethod
    def _card_key(s) -> str:
        return f"{s.symbol}|{s.group_key}|{s.created:.3f}"

    def _entry_still_actionable(self, item) -> Optional[str]:
        """The notifier's retry check of a queued ENTRY (audit 2026-10-18 P1): None while the trade is open and the price
        still pays the plan's minimum R:R to TP1 against its stop (strategies.geometry's rule); else why not."""
        from strategies.geometry import _min_rr
        s = next((x for x in self.book.signals.values() if self._card_key(x) == item.get('card')), None)
        if s is None or s.finished or not s.entered_at:
            return f"the trade is no longer open ({s.status if s else 'card gone'})"
        lv, d, p = s.levels or {}, s.direction, s.last_price
        if not p or (s.plan or {}).get('no_stop') or not isinstance(lv.get('tp1'), (int, float)) or lv.get('rr_tp1') is None:
            return None
        risk, reward = d * (p - lv['sl']), d * (lv['tp1'] - p)
        if risk <= 0 or reward <= 0:
            return f"the price {p:.6g} is already beyond the stop / TP1"
        if reward / risk < _min_rr(s.plan or {}):
            return f"R:R from the price {p:.6g} is {reward / risk:.2f}, below the plan's minimum"
        return None

    def _notify(self):
        """Card events for Telegram / toasts in Russian (the owner, 2026-10-07: the English one-liner with internal
        confirmation keys and the no-target placeholders as TPs was unreadable)."""
        def px(p):
            return f"{p:.6g}"
        for s, event in self.book.events:
            side = '🟢 ЛОНГ' if s.direction > 0 else '🔴 ШОРТ'
            name = s.symbol.replace(':USDT', '').replace('/USDT', '')
            title = f"{side} {name} · {s.group_key} — {self.EVENT_RU.get(event, event)}"
            lv = s.levels or {}
            if event == 'ENTRY' and lv:
                e = lv['entry']
                if (s.plan or {}).get('no_stop'):
                    # audit B10: a system without a stop (Connors): 'sl' is only the R unit, never an order to place
                    lines = [f"Вход {px(e)} · стопа нет (система выходит по правилу; расчётная единица риска R = "
                             f"{px(lv['sl'])}, {(lv['sl'] / e - 1) * 100:+.1f}%, не ставить как стоп)"]
                else:
                    lines = [f"Вход {px(e)} · стоп {px(lv['sl'])} ({(lv['sl'] / e - 1) * 100:+.1f}%)"]
                if (s.plan or {}).get('no_tp') or lv.get('rr_tp1') is None:
                    exit_ru = {'bollinger': 'выход у противоположной полосы Боллинджера',
                               'breakout': 'выход по противоположному каналу Дончиана (Turtles)',
                               'orb': 'выход в конце торговой сессии (Crabel)',
                               'connors': 'выход по закрытию дня за SMA5 (Connors)'}
                    lines.append("Целей нет: " + exit_ru.get(self.book.strategy(s).name if self.book.strategy(s)
                                                             else '', lv.get('tp1_src') or 'выход по правилу метода'))
                else:
                    tps = [lv[k] for k in ('tp1', 'tp2', 'tp3') if isinstance(lv.get(k), (int, float))]
                    uniq = list(dict.fromkeys(tps))
                    lines.append("Цели " + " · ".join(f"{px(t)} ({(t / e - 1) * 100:+.1f}%)" for t in uniq)
                                 + f" · R:R {lv['rr_tp1']:.1f}" + (f" (средний {lv['rr_blend']:.1f})"
                                                                   if lv.get('rr_blend') is not None else ''))
                conf = [f"{self.CONFIRM_RU[k]} {'✓' if confirm.positive(v) else '✗'}"
                        for k, v in (s.confirms or {}).items()
                        if k in self.CONFIRM_RU and v is not None and v != confirm.NA]
                if conf:
                    lines.append("Подтверждения: " + ", ".join(conf))
                if lv.get('obstacle_r') is not None and lv.get('rr_tp1'):
                    # audit 2026-10-18 P2 #7: the nearest strong zone before TP1 (diagnostic, not a rule)
                    lines.append(f"Уровень на пути к цели 1: {lv['obstacle_r']:.2f}R из {lv['rr_tp1']:.2f}R "
                                 f"({str(lv.get('obstacle_src') or '')[:60]})")
                text = "\n".join(lines)
            elif event == 'ZONE' and s.plan:
                text = f"Зона {px(s.plan['zone_lo'])}–{px(s.plan['zone_hi'])}, ждём триггер {s.plan['trigger_minutes']}m"
            else:
                # what happened to the trade, against its entry - the follow-up of the entry message
                r = s.final_r if s.finished_at and s.final_r is not None else s.r_now
                r_txt = f" · {r:+.2f}R" if r is not None else ''
                head = f"Вход {px(lv['entry'])} → сейчас {px(s.last_price)}{r_txt}" if lv.get('entry') else \
                    f"Цена {px(s.last_price)}{r_txt}"
                if event.startswith('TP'):
                    k = event[2:]
                    rest = (f"\nСтоп теперь {px(lv['sl'])}" if lv.get('sl') and not (s.plan or {}).get('no_stop') else '') + \
                        (f", следующая цель {px(lv['tp' + str(int(k) + 1)])}" if k in ('1', '2')
                         and isinstance(lv.get('tp' + str(int(k) + 1)), (int, float)) else '')
                    text = f"Цель {k} взята {px(lv.get('tp' + k, s.last_price))}\n{head}{rest}"
                elif event == 'SL':
                    text = f"Стоп {px(lv.get('sl', s.last_price))} — сделка закрыта\n{head}"
                elif event == 'CLOSED':
                    text = f"Сделка закрыта: {self._why_ru(s.finish_reason)}\n{head}"
                elif event == 'RESTOP':
                    text = f"Стоп перенесён на {px(lv['sl'])} ({lv.get('sl_src') or 'трейлинг'})\n{head}"
                elif event == 'PARTIAL':
                    text = f"Половина позиции зафиксирована на +1R\n{head}"
                else:
                    text = head
            self.notifier.send(event, title, text + "\n<i>механические правила, не совет</i>", card=self._card_key(s))

    async def _output(self, created: List[TrackedSignal], entries: List[TrackedSignal]):
        # Sound on entries (the actionable moment), not on every new setup
        for tracked in entries:
            play_alert_sound("high" if tracked.direction < 0 else "normal")
        self._notify()

        if self.web is not None:
            self.web.publish()
        for t in created:
            logger.info(f"SETUP {t.symbol} {t.group_key} {'long' if t.direction > 0 else 'short'} @ {t.price_at_signal:.6g}")
        for t in entries:
            lv = t.levels
            fmt = lambda value: f'{value:.6g}' if value is not None else '—'
            logger.info(f"ENTRY {t.symbol} {t.group_key} entry {fmt(lv.get('entry'))} SL {fmt(lv.get('sl'))} ({lv.get('sl_src')}) "
                        f"TP1 {fmt(lv.get('tp1'))} ({lv.get('tp1_src')}) TP2 {fmt(lv.get('tp2'))} TP3 {fmt(lv.get('tp3'))} "
                        f"R:R {_rr_text(lv)} | confirms {t.confirms}")
