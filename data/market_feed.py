"""CCXT-backed market ingestion and the Binance strategy snapshot projection."""

from __future__ import annotations

import asyncio
import ccxt
import logging
import math
import time
from collections import Counter, deque
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, replace
from typing import Any, cast

from core.retry_delay import jitter_uniform
from core.math_utils import wilder_atr
from core.types import Candle, MarketSnapshot
from data.binance_ws import (
    BinanceFuturesDepthStream,
    BinanceFuturesHotStream,
    BinanceGlobalStream,
    BinanceMacroKlinesStream,
    BinanceMinuteFirehose,
    BinanceSpotTradesStream,
)
from data.ccxt_transport import (
    DerivativePoint,
    MultiExchangeTransport,
    RestStageTimeout,
    batch_oi_allows_fallback,
    log_rest_failure,
    aggregate_derivatives,
)
from core.instruments import InstrumentId, split_contract_base
from data.live_touch_tracker import ActiveTradeTouchTracker
from data.feed_values import (
    BINANCE, CORE_ROTATION_SECONDS, MINUTE_MS, MIN_RADAR_TURNOVER, now_ms, number, set_clock_offset_ms,
)
from data.universe_manager import UniverseManager
from data.gap_recovery import GapRecovery
from engine.microstructure import (
    MinuteAlertConfig,
    MinuteBaseline,
    detect_creeping_impulse,
    liquidity_rejection,
)
from engine.market_diagnostics import book_imbalance, funding_provenance, primary_book_checklist
from snapshot.store import TIMEFRAME_MS, SnapshotStore, venues_mask

logger = logging.getLogger(__name__)
FLOW_FRESH_MAX_AGE_MS = 180_000
TRADE_SHARD_SIZE = 20
BYBIT_LIQUIDATION_PRIORITY = (
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "BNBUSDT",
    "SUIUSDT", "AVAXUSDT", "LINKUSDT", "LTCUSDT",
)
DIRECT_CANDLE_MAX_AGE_S = 15.0
SPOT_HEALTH_ANCHORS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
EVENT_QUEUE_MAXSIZE = 5_000
CLOCK_REFRESH_SECONDS = 300
MAX_CLOCK_RTT_MS = 1_000
PUBLIC_CONTEXT_REFRESH_S = 900.0
HLP_VAULT_ADDRESS = "0xdfc24b077bc1425ad1dea75bcb6f8158e10df303"
HL_PUBLIC_POLL_SECONDS = 180.0
HL_PREDICTED_FUNDING_TTL_S = 2 * HL_PUBLIC_POLL_SECONDS


def _symbol_chunks(symbols: list[str], size: int = 25) -> list[list[str]]:
    return [symbols[i:i + size] for i in range(0, len(symbols), size)]


def put_drop_oldest(queue: asyncio.Queue, item: object, *, on_drop=None) -> int:
    """Return the number of dropped items when the event queue reaches capacity."""
    dropped = 0
    if queue.full():
        evicted = queue.get_nowait()
        queue.task_done()
        dropped = 1
        if on_drop is not None:
            on_drop(evicted)
    queue.put_nowait(item)
    return dropped


def alert_oi_deltas(history, stamp, current):
    points = sorted((ts, qty) for ts, qty in history if ts <= stamp and qty > 0)
    if not points:
        raise ValueError("неполная история OI")
    result = []
    for horizon, tolerance in ((300_000, 150_000), (900_000, 300_000), (3_600_000, 300_000)):
        target = stamp - horizon
        ts, qty = min(points, key=lambda point, cutoff=target: abs(point[0] - cutoff))
        if abs(ts - target) > tolerance:
            raise ValueError("неполная история OI")
        result.append((current / qty - 1) * 100)
    return tuple(result)


def assign_trade_shards(previous: dict[str, dict[str, str]], desired: dict[str, str],
                        prefix: str) -> dict[str, dict[str, str]]:
    planned = {key: {symbol: desired[symbol] for symbol in members if symbol in desired}
               for key, members in previous.items()}
    assigned = {symbol for members in planned.values() for symbol in members}
    unassigned = deque(symbol for symbol in dict.fromkeys((*SPOT_HEALTH_ANCHORS, *desired))
                       if symbol in desired and symbol not in assigned)
    if not previous and unassigned:
        shard_count = math.ceil(len(unassigned) / TRADE_SHARD_SIZE)
        for index, symbol in enumerate(unassigned):
            key = f"{prefix}:{index % shard_count}"
            planned.setdefault(key, {})[symbol] = desired[symbol]
    else:
        # Reuse vacancies in changed shards before modifying an intact subscription.
        for key in sorted(planned, key=lambda key: planned[key] == previous[key]):
            _fill_trade_shard(planned[key], unassigned, desired)
        index = 0
        while unassigned:
            key = f"{prefix}:{index}"
            index += 1
            if key not in planned:
                planned[key] = {}
                _fill_trade_shard(planned[key], unassigned, desired)

    return {key: members for key, members in planned.items() if members}


def _fill_trade_shard(members: dict[str, str], unassigned: deque[str], desired: dict[str, str]) -> None:
    while unassigned and len(members) < TRADE_SHARD_SIZE:
        symbol = unassigned.popleft()
        members[symbol] = desired[symbol]


@dataclass(frozen=True, slots=True)
class FeedStats:
    symbols_loaded: int
    ws_connections: int
    ws_messages: int
    decode_errors: int
    invalid_candles: int
    oi_history_errors: int
    latest_ws_delay_ms: int | None
    ws_uptime_s: float | None
    ws_reconnects: int = 0
    ws_stream_errors: int = 0
    rest_poll_errors: int = 0
    spot_symbols_loaded: int = 0
    spot_symbols_missing: int = 0
    ws_streams_scheduled: int = 0
    ws_streams_active: int = 0


@dataclass(frozen=True, slots=True)
class WatchOI:
    deltas: tuple[float, ...] | None
    oi_stale: bool


def historical_alt_oi_point(row, price_by_ts, *, qty_scale: float) -> DerivativePoint | None:
    stamp = number(row.get("timestamp"))
    if stamp is None:
        return None
    ts = int(stamp)
    usd, qty = number(row.get("openInterestValue")), number(row.get("openInterestAmount"))
    if usd is None and qty is not None and qty > 0:
        price_ts = max((t for t in price_by_ts if 0 <= ts - t <= TIMEFRAME_MS["15m"]), default=None)
        if price_ts is not None:
            usd = qty * qty_scale * price_by_ts[price_ts]
    if (usd is None or usd <= 0) and (qty is None or qty <= 0):
        return None
    return DerivativePoint(ts, usd if usd is not None and usd > 0 else None, oi_qty=qty)


def accept_exchange_event(stamps: dict[str, int], symbol: str, event_ms: object) -> bool:
    if type(event_ms) is not int or event_ms <= 0 or event_ms < stamps.get(symbol, 0):
        return False
    stamps[symbol] = event_ms
    return True


class MarketFeed(UniverseManager, GapRecovery):
    def __init__(self, *, transport: MultiExchangeTransport | None = None, top_n: int = 70,
                 on_demand: bool = False, minute_alert_config: MinuteAlertConfig | None = None) -> None:
        self.transport: Any = transport
        self.on_recovered_candles: Any = None
        self.on_binance_oi_update: Any = None
        self.on_phase_close_dropped: Any = None
        self._owns_transport = transport is None
        self.store = SnapshotStore()
        self.top_n = top_n
        self.on_demand = on_demand
        self.minute_alert_config = minute_alert_config or MinuteAlertConfig()
        self.clock_offset_ms: int | None = None
        self._minute_ws_closed: dict[str, int] = {}
        self.symbols: tuple[str, ...] = ()
        self.spot_symbols: tuple[str, ...] = ()
        self.spot_market_symbols: dict[str, str] = {}
        self._stop = asyncio.Event()
        self._futures_cvd: dict[str, float] = {}
        self._futures_cvd_trade_ts: dict[str, int] = {}
        self._futures_trade_streams: dict[str, str] = {}
        self._spot_cvd: dict[str, float] = {}
        self._spot_cvd_trade_ts: dict[str, int] = {}
        self._spot_turnover: dict[str, float] = {}
        self._spot_trade_streams: dict[str, str] = {}
        self._spot_trade_codes: dict[str, str] = {}
        self._trade_shards: dict[
            str, tuple[dict[str, str], BinanceFuturesHotStream | BinanceSpotTradesStream, asyncio.Task]
        ] = {}
        self._stream_updates: dict[str, int] = {}
        self._last_hot_refresh_ms: int | None = None
        self.binance_oi_cycle_ms: int | None = None
        self._spot_seed_cutoffs: dict[str, int] = {}
        self._unseeded_spot_minutes: dict[str, dict[int, tuple[float, float]]] = {}
        self._spot_flow: dict[str, deque[tuple[int, float, float]]] = {}
        self._binance_oi_qty: dict[str, dict[int, float]] = {}
        self._ls_ratio_history: dict[str, dict[int, float]] = {}
        self._leverage_tiers: dict[str, tuple[float | None, float]] = {}
        self._funding_history: dict[str, tuple[tuple[int, float], ...]] = {}
        self._mark_index_basis_history: dict[str, deque[tuple[int, float]]] = {}
        self._premium_index_history: dict[str, dict[int, float]] = {}
        self._public_context_at: dict[str, float] = {}
        self._hl_predicted_fundings: dict[str, dict[str, float]] = {}
        self._hl_predicted_fundings_at = -math.inf
        self._hlp_positions: dict[str, float] = {}
        self._hlp_targets: tuple[str, ...] | None = None
        self._public_sem = asyncio.Semaphore(5)
        self._binance_oi_warm_sem = asyncio.Semaphore(2)
        self._secondary_sem = asyncio.Semaphore(5)
        self._binance_fapi_sem = asyncio.Semaphore(5)
        self._messages = 0
        self._stream_errors = 0
        self._rest_errors = 0
        self._reconnects = 0
        self._latest_ws_delay = None
        self._ticker_updates: dict[str, int] = {}
        self._ticker_events: dict[str, int] = {}
        self._mark_events: dict[str, int] = {}
        self._global_ingest: dict[str, tuple[int, int]] = {}
        self.last_binance_trade_ms: int | None = None
        self._started = None
        self.received: Counter = Counter()
        self._cvd_seed_cutoffs: dict[str, int] = {}
        self._unseeded_trade_minutes: dict[str, dict[int, float]] = {}
        self.minute_symbols: dict[str, str] = {}
        self._core_soft_failures: set[str] = set()
        self._minute_catalog_changed = asyncio.Event()
        self._minute_history: dict[str, deque] = {}
        self._minute_baselines: dict[str, MinuteBaseline] = {}
        self._minute_seen: dict[tuple, int] = {}
        self._pending_minute_closed: list[tuple] = []
        self._minute_closed_event = asyncio.Event()
        self._minute_analytics_task: asyncio.Task | None = None
        self.minute_events = asyncio.Queue(maxsize=EVENT_QUEUE_MAXSIZE)
        self.phase_closes = asyncio.Queue(maxsize=EVENT_QUEUE_MAXSIZE)
        self.on_phase_close_dropped = None
        self.structure_closes: asyncio.Queue[str] = asyncio.Queue(maxsize=EVENT_QUEUE_MAXSIZE)
        self.minute_counts = Counter()
        self.queue_drops: Counter = Counter({"minute_events": 0, "phase_closes": 0, "structure_closes": 0})
        self._minute_ticker_24h = {}
        self._radar_funding: dict[str, tuple[int, float, float | None, int | None]] = {}
        self._all_spot_markets: dict[str, str] = {}
        self._alert_live_oi = {}
        self._alert_history = {}
        self._alert_oi_locks = {}
        self._alert_oi_tasks = {}
        self._invalid_candles = 0
        self._stream_keys: set[str] = set()
        self._scheduled_stream_keys: set[str] = set()
        self._stream_conn_counts: Counter = Counter()
        self._force_order_seen: set[tuple] = set()
        self._force_order_ring: deque[tuple] = deque(maxlen=1024)
        self._agg_trade_ids: dict[tuple[str, str], int] = {}
        self._agg_trade_waiting: set[tuple[str, str]] = set()
        self._cvd_reseed_after: dict[tuple[str, str], int] = {}
        self._trade_cursors: dict[tuple[str, str], tuple[int, set]] = {}
        self._last_book: dict[tuple[str, str], float] = {}
        self._diagnostic_trade_minutes: dict[tuple[str, str], dict[int, tuple[float, float]]] = {}
        self._derivative_funding: dict[InstrumentId, DerivativePoint] = {}
        self._secondary_market: dict[tuple[str, str, str], object] = {}
        self._bingx_book_history: dict[str, deque[dict]] = {}
        self._on_demand_at: dict[str, int] = {}
        self._on_demand_tasks: dict[str, asyncio.Task[MarketSnapshot]] = {}
        self._live_candles: dict[tuple[str, str], Candle] = {}
        self._direct_live_candles: dict[tuple[str, str], tuple[Candle, float]] = {}
        self._live_bucket_aggs: dict[tuple[str, str], tuple[int, int, int, float, float, float, float, float | None, float | None, bool]] = {}
        self._mark_index: dict[str, tuple[int, float, float]] = {}
        self.hot_symbols: dict[str, float] = {}
        self.pinned_symbols: dict[str, dict] = {}
        self._radar_scheduled: dict[str, tuple[float, float]] = {}
        self._radar_promotions: dict[str, tuple[float, float]] = {}
        self.radar_symbols: dict[str, tuple[float, float]] = {}
        self.pin_no_slot_count: int = 0
        self._pin_no_slot_symbols: dict[str, int] = {}
        self._watch_oi_last_attempt: dict[str, int] = {}
        self._minute_gaps: dict[str, tuple[int, int]] = {}
        self._macro_gaps: dict[tuple[str, str], tuple[int, int]] = {}
        self._bingx_book_symbols: set[str] = set()
        self._gap_pending = asyncio.Event()
        self._gap_inflight: str | None = None
        self.on_recovered_candles = None
        self.on_binance_oi_update = None
        self._direct_streams = ()
        self._radar_stream: BinanceMinuteFirehose | None = None
        self._direct_reconnects = 0
        self._direct_errors = 0
        self._direct_decode_errors = 0
        self._core_warming: set[str] = set()
        self._core_rotation_deadline: dict[str, float] = {}
        self.trade_touches = ActiveTradeTouchTracker()
        self._tracked_tasks: set[asyncio.Task] = set()
        self._outside_universe_since: dict[str, float] = {}

    def bingx_book_status(self, symbol: str, stamp: int) -> str:
        if symbol not in self._bingx_book_symbols:
            return "not_subscribed"
        book = self._secondary_market.get(("bingx", symbol, "book"))
        if not isinstance(book, dict):
            return "missing_book"
        if not book.get("bids") or not book.get("asks"):
            return "empty_side"
        age_ms = stamp - int(book.get("ts_ms") or 0)
        if age_ms > 15_000 or age_ms < 0:
            return "stale_book"
        return "ok"

    def bingx_book_summary(self, stamp: int) -> dict:
        counts: Counter = Counter()
        for symbol in self.symbols:
            counts[self.bingx_book_status(symbol, stamp)] += 1
        subscribed = sum(1 for symbol in self.symbols if symbol in self._bingx_book_symbols)
        healthy = counts.get("ok", 0)
        return {
            "subscribed": subscribed,
            "core_total": len(self.symbols),
            "coverage": f"{subscribed}/{len(self.symbols)}",
            "healthy": healthy,
            "health": f"{healthy}/{subscribed}",
            "statuses": dict(counts),
        }

    @property
    def stats(self) -> FeedStats:
        streams = self._direct_streams if self._radar_stream is None else (*self._direct_streams, self._radar_stream)
        streams = (*streams, *(stream for _, stream, _ in self._trade_shards.values()))
        reconnects = self._direct_reconnects + sum(stream.errors for stream in streams)
        stream_errors = self._direct_errors + sum(stream.errors + stream.message_errors for stream in streams)
        decode_errors = self._direct_decode_errors + sum(stream.decode_errors for stream in streams)
        return FeedStats(len(self.symbols), len(self._stream_keys), self._messages, decode_errors, self._invalid_candles, 0,
                         self._latest_ws_delay,
                         time.monotonic() - self._started if self._started is not None else None,
                         self._reconnects + reconnects, self._stream_errors + stream_errors, self._rest_errors,
                         len(self.spot_symbols), len(self.symbols) - len(self.spot_symbols),
                         len(self._scheduled_stream_keys), len(self._stream_keys))

    def ticker_updated_at(self, symbol: str) -> int | None:
        return self._ticker_updates.get(symbol)

    def fresh_ticker_count(self, as_of_ms: int) -> int:
        return sum(
            0 <= as_of_ms - self._ticker_updates[symbol] <= 120_000
            for symbol in self.symbols if symbol in self._ticker_updates
        )

    def flow_coverage(self, as_of_ms: int) -> dict:
        spot_expected = set(self.spot_symbols)
        futures_missing = []
        spot_missing = []
        candles_missing = []
        minute_history_incomplete = []
        oi_stale = []
        futures_trade_stale = []
        spot_trade_stale = []
        spot_feed_stale = []
        for symbol in self.symbols:
            spot_live, futures_live = self._append_flow_trade_coverage(
                symbol, as_of_ms, spot_expected, futures_missing, spot_missing,
            )
            if not futures_live:
                futures_trade_stale.append(symbol)
            if symbol in spot_expected and not spot_live:
                spot_trade_stale.append(symbol)
            if symbol in spot_expected and not self.spot_feed_live(symbol, as_of_ms):
                spot_feed_stale.append(symbol)
            no_candle, no_baseline, stale_oi = self._flow_history_gaps(symbol, as_of_ms)
            if no_candle:
                candles_missing.append(symbol)
            if no_baseline:
                minute_history_incomplete.append(symbol)
            if stale_oi:
                oi_stale.append(symbol)
        core_ready, core_total = self.core_signal_readiness(as_of_ms)
        return {"course_signal_ready": core_ready, "course_signal_total": core_total,
                "futures_missing": futures_missing, "spot_missing": spot_missing,
                "minute_candles_missing": candles_missing, "minute_history_incomplete": minute_history_incomplete,
                "binance_oi_stale": oi_stale, "spot_expected": len(spot_expected),
                "futures_trade_stale": futures_trade_stale, "spot_trade_stale": spot_trade_stale,
                "spot_feed_stale": spot_feed_stale, "binance_oi_cycle_ms": self.binance_oi_cycle_ms,
                "hot_refresh_completed_ms": self._last_hot_refresh_ms,
                "bingx_books": self.bingx_book_summary(as_of_ms),
                "clock_offset_ms": self.clock_offset_ms}

    def _append_flow_trade_coverage(self, symbol, as_of_ms, spot_expected, futures_missing, spot_missing):
        futures_live = self._trade_stream_live(BINANCE, symbol, as_of_ms)
        spot_live = self._trade_stream_live("binance-spot", symbol, as_of_ms)
        if not futures_live or symbol not in self._futures_cvd:
            futures_missing.append(symbol)
        if symbol in spot_expected and (not spot_live or symbol not in self._spot_cvd):
            spot_missing.append(symbol)
        return spot_live, futures_live

    def _flow_history_gaps(self, symbol: str, as_of_ms: int) -> tuple[bool, bool, bool]:
        candle = self.store.latest_candle(symbol, "1m", as_of_ms=as_of_ms)
        candle_missing = candle is None or as_of_ms - candle.ts_ms > 180_000
        base = self._minute_baselines.get(symbol)
        baseline_missing = base is None or as_of_ms - base.end_ms > 75_000 or (
            symbol in self._minute_gaps or symbol == self._gap_inflight
        )
        latest_oi_ms = max(self._binance_oi_qty.get(symbol, ()), default=0)
        return candle_missing, baseline_missing, not 0 <= as_of_ms - latest_oi_ms <= 300_000

    def _spot_shard_live(self, symbol: str, as_of_ms: int) -> bool:
        shard = self._spot_trade_streams.get(symbol)
        key = ("binance-spot", symbol)
        if (shard is None or not self._stream_conn_counts[shard] or key in self._agg_trade_waiting
                or key in self._cvd_reseed_after
                or self._spot_trade_codes.get(symbol) != self.spot_market_symbols.get(symbol)):
            return False
        shard_stamp = self._stream_updates.get(shard)
        return shard_stamp is not None and 0 <= as_of_ms - shard_stamp <= FLOW_FRESH_MAX_AGE_MS

    def spot_feed_live(self, symbol: str, as_of_ms: int) -> bool:
        return self._spot_shard_live(symbol, as_of_ms)

    def _spot_stale_parts(self, as_of_ms: int) -> tuple[set[str], list[str]]:
        stale = {symbol for symbol in self.symbols
                 if symbol in self.spot_market_symbols and not self.spot_feed_live(symbol, as_of_ms)}
        anchors = [
            symbol for symbol in SPOT_HEALTH_ANCHORS
            if symbol in self.symbols and not (
                self.spot_feed_live(symbol, as_of_ms)
                and (symbol not in self.spot_market_symbols or self._trade_stream_live("binance-spot", symbol, as_of_ms))
            )
        ]
        return stale, anchors

    def spot_freshness(self, as_of_ms: int) -> tuple[int, list[str]]:
        stale, anchors = self._spot_stale_parts(as_of_ms)
        return len(stale.union(anchors)), anchors

    def spot_stale_symbols(self, as_of_ms: int) -> list[str]:
        stale, anchors = self._spot_stale_parts(as_of_ms)
        return sorted(stale.union(anchors))

    def _trade_stream_live(self, venue: str, symbol: str, as_of_ms: int) -> bool:
        if venue == "binance-spot":
            if not self._spot_shard_live(symbol, as_of_ms):
                return False
        else:
            shard = self._futures_trade_streams.get(symbol)
            key = (venue, symbol)
            if (shard is None or not self._stream_conn_counts[shard] or key in self._agg_trade_waiting
                    or key in self._cvd_reseed_after):
                return False
        key = (venue, symbol)
        latest = self._trade_cursors.get(key, (None, None))[0]
        return latest is not None and 0 <= as_of_ms - latest <= FLOW_FRESH_MAX_AGE_MS

    def _record_stream_update(self, key: str, stamp: int) -> None:
        self._stream_updates[key] = stamp

    def spot_activity(self, symbol: str, as_of_ms: int) -> str | None:
        if symbol not in self.spot_market_symbols:
            return None
        if not self.spot_feed_live(symbol, as_of_ms):
            return "feed_stale"
        trade = self._trade_cursors.get(("binance-spot", symbol), (0, None))[0]
        return "quiet" if as_of_ms - trade > FLOW_FRESH_MAX_AGE_MS else "active"

    def incomplete_signal_data(self, symbol: str, stamp: int, *, allow_hot: bool = False) -> tuple[str, ...]:
        if allow_hot and self.hot_symbols.get(symbol, 0) > time.monotonic() and symbol not in self.symbols:
            return self._incomplete_hot_signal_data(symbol, stamp)
        if symbol not in self.symbols:
            return ("outside_core",)
        return self._incomplete_core_signal_data(symbol, stamp)

    def _incomplete_hot_signal_data(self, symbol: str, stamp: int) -> tuple[str, ...]:
        missing = []
        if not 0 <= stamp - self._ticker_updates.get(symbol, 0) <= 60_000:
            missing.append("last_price")
        if not self._has_hot_minute_window(symbol, stamp):
            missing.append("1m")
        bars_15m = self.store.candles(symbol, "15m", as_of_ms=stamp, max_items=14, require_taker_buy_quote=False)
        w15 = TIMEFRAME_MS["15m"]
        if (len(bars_15m) < 14
                or any(bars_15m[i].ts_ms - bars_15m[i - 1].ts_ms != w15 for i in range(1, len(bars_15m)))
                or not 0 <= stamp - (bars_15m[-1].ts_ms + w15) <= w15 + 3_000):
            missing.append("15m")
        oi_hist = self._binance_oi_qty.get(symbol, {})
        anchor = stamp // 300_000 * 300_000
        if (not any(0 <= stamp - t <= 180_000 for t in oi_hist)
                or not any(0 <= (anchor - 300_000) - t <= 300_000 for t in oi_hist)):
            missing.append("binance_oi")
        return tuple(missing)

    def _has_hot_minute_window(self, symbol: str, stamp: int) -> bool:
        if self.store.has_continuous_candles(symbol, "1m", as_of_ms=stamp, min_bars=2):
            return True
        bars = self.store.candles(symbol, "1m", as_of_ms=stamp, max_items=2, require_taker_buy_quote=False)
        return (len(bars) == 2 and bars[-1].ts_ms - bars[0].ts_ms == 60_000
                and 0 <= stamp - (bars[-1].ts_ms + 60_000) <= 63_000)

    def _incomplete_core_signal_data(self, symbol: str, stamp: int) -> tuple[str, ...]:
        missing = []
        if symbol in self._core_warming and time.monotonic() < self._core_rotation_deadline.get(symbol, math.inf):
            missing.append("history_warmup")
        if not 0 <= stamp - self._ticker_updates.get(symbol, 0) <= 60_000:
            missing.append("last_price")
        missing.extend(self._incomplete_core_candles(symbol, stamp))
        missing.extend(self._incomplete_core_context(symbol, stamp))
        return tuple(missing)

    def _incomplete_core_candles(self, symbol: str, stamp: int) -> list[str]:
        missing = []
        for tf, width in TIMEFRAME_MS.items():
            if tf in ("1m", "5m", "15m", "1h", "4h"):
                if not self.store.has_continuous_candles(symbol, tf, as_of_ms=stamp, min_bars=14):
                    missing.append(tf)
            else:
                candle = self.store.latest_candle(symbol, tf, as_of_ms=stamp, require_taker_buy_quote=False)
                if candle is None or not 0 <= stamp - candle.ts_ms - width < width + 3_000:
                    missing.append(tf)
        return missing

    def _incomplete_core_context(self, symbol: str, stamp: int) -> tuple[str, ...]:
        missing = []
        book = self.store.latest_book(symbol, as_of_ms=stamp, max_age_ms=30_000)
        if (book is None or not primary_book_checklist(book.bids, book.asks)[0]
                or time.monotonic() - self._last_book.get((BINANCE, symbol), 0) > 30):
            missing.append("orderbook")
        if (not self._trade_stream_live(BINANCE, symbol, stamp)
                or self.store.latest_cvd(symbol, "futures_cvd", as_of_ms=stamp) is None):
            missing.append("futures_flow")
        if symbol in self.spot_market_symbols and (
                not self.spot_feed_live(symbol, stamp)
                or self.store.latest_cvd(symbol, "spot_cvd", as_of_ms=stamp) is None):
            missing.append("spot_flow")
        anchor = stamp // 300_000 * 300_000
        history = self._binance_oi_qty.get(symbol, {})
        if (not any(anchor - 600_000 <= t <= anchor - 300_000 for t in history)
                or not any(0 <= stamp - t <= 180_000 for t in history)):
            missing.append("binance_oi")
        return tuple(missing)

    def core_signal_readiness(self, stamp: int) -> tuple[int, int]:
        core = self.symbols
        return sum(not self.incomplete_signal_data(symbol, stamp) for symbol in core), len(core)

    def core_signal_gaps(self, stamp: int) -> dict[str, tuple[str, ...]]:
        return {symbol: missing for symbol in self.symbols
                if (missing := self.incomplete_signal_data(symbol, stamp))}

    def secondary_market(self, symbol: str) -> dict:
        result = {}
        for (venue, name, kind), value in self._secondary_market.items():
            if name == symbol:
                result.setdefault(venue, {})[kind] = value
        return result

    def venue_stats(self) -> dict:
        result = {}
        for name, instruments in self.transport.instruments.items():
            client = self.transport.clients[name]
            liq_supported = (name == BINANCE or bool(client.has.get("watchLiquidationsForSymbols"))
                             or (name == "bybit" and bool(client.has.get("watchLiquidations"))))
            result[name] = {
                "markets": len(instruments),
                "received": {key: value for (venue, key), value in self.received.items() if venue == name},
                "liquidations_supported": liq_supported,
                "http_429": client.budget.http_429,
            }
        return result

    async def __aenter__(self):
        if self.transport is None:
            self.transport = MultiExchangeTransport()
            await self.transport.__aenter__()
        try:
            await self.discover_symbols()
        except BaseException:
            if self._owns_transport:
                await self.transport.close()
            raise
        return self

    async def __aexit__(self, *_):
        await self.stop()
        if self._owns_transport and self.transport is not None:
            await self.transport.close()


    def pump_regime(self, symbol: str) -> dict:
        stamp = now_ms()
        funding = funding_provenance(self.phase_derivatives(symbol, stamp), as_of_ms=stamp)
        ticker_ms, _, move = self._minute_ticker_24h.get(symbol, (0, None, None))
        return {
            "move_24h_pct": move if 0 <= stamp - ticker_ms <= 120_000 else None,
            **funding,
            "funding_hours": funding["funding_interval_h"],
            "funding_8h": funding["binance_funding_8h"],
        }

    async def scan_pump_radar_scored(self) -> list[tuple[float, str]]:
        rates, intervals = await asyncio.gather(
            self.transport.rest(BINANCE, "fetch_funding_rates", weight=10),
            self.transport.rest(BINANCE, "fetch_funding_intervals"),
        )
        stamp = now_ms()
        scores = []
        for name, unified in self.minute_symbols.items():
            quote_ts, quote, change = self._minute_ticker_24h.get(name, (0, None, None))
            if not 0 <= stamp - quote_ts <= 120_000 or quote is None or quote < MIN_RADAR_TURNOVER:
                continue
            rate = rates.get(unified, {})
            hours = funding_hours(intervals.get(unified, {})) or funding_hours(rate) or 8.0
            raw = number(rate.get("fundingRate"))
            next_funding = number((rate.get("info") or {}).get("nextFundingTime"))
            self._radar_funding[name] = (stamp, hours, raw, int(next_funding) if next_funding else None)
            if name in self.hot_symbols and quote is not None:
                self._metadata(name, quote, has_spot=name in self._all_spot_markets)
            score = self._radar_score(change, hours, raw)
            if score is not None:
                scores.append((score, name))
        return sorted(scores, key=lambda item: (-item[0], item[1]))

    @staticmethod
    def _radar_score(change: float | None, hours: float, raw: float | None) -> float | None:
        components = []
        if change is not None:
            components.append(abs(change) / 18)
        if hours == 1:
            components.append(1.0)
        if raw is not None:
            components.append(abs(raw) * 8 / hours / 0.0005)
        if components and (score := max(components)) >= 1:
            return score
        return None

    async def scan_pump_radar(self) -> list[str]:
        return [name for _, name in await self.scan_pump_radar_scored()]

    def phase_derivatives(self, symbol: str, stamp: int) -> dict:
        data = self.store.derivatives(symbol, as_of_ms=stamp) or {}
        venues = dict(data.get("venues", {}))
        venue = dict(venues.get(BINANCE, {}))
        radar = self._radar_funding.get(symbol)
        if radar is not None and 0 <= stamp - radar[0] <= 16 * 60_000:
            observed, hours, rate, next_funding = radar
            if observed >= (venue.get("funding_observed_at_ms") or 0):
                venue.update({
                    "funding_hours": hours, "funding": rate,
                    "funding_observed_at_ms": observed, "next_funding_ms": next_funding,
                    "funding_max_age_ms": 16 * 60_000,
                })
        if venue.get("oi_usd") is None:
            if (estimated := self._recent_binance_oi_usd(symbol, stamp)) is not None:
                venue["oi_usd"] = estimated
        extra: dict[str, float] = {}
        mi = self._mark_index.get(symbol)
        if mi is not None and 0 <= stamp - mi[0] <= 60_000 and mi[1] > 0 and mi[2] > 0:
            extra["mark_price"] = float(mi[1])
            extra["basis_pct"] = (float(mi[1]) - float(mi[2])) / float(mi[2]) * 100.0
        if venue:
            venues[BINANCE] = venue
        result = {**data, **extra, "venues": venues}
        return {**result, **funding_provenance(result, as_of_ms=stamp)}

    def _recent_binance_oi_usd(self, symbol: str, stamp: int) -> float | None:
        oi_series = self._binance_oi_qty.get(symbol, {})
        latest_ts = max((ts for ts in oi_series if 0 <= stamp - ts <= 300_000), default=None)
        if latest_ts is None:
            return None
        qty = oi_series[latest_ts]
        market = self.store.latest_market(symbol)
        px = market[1] if market is not None and 0 <= stamp - market[0] <= 15_000 else None
        if px is None:
            candle = self.store.latest_candle(symbol, "1m", as_of_ms=stamp, require_taker_buy_quote=False)
            px = candle.close if candle is not None else None
        return float(qty) * float(px) if px is not None and px > 0 and qty > 0 else None

    async def warm_hot_history(self, symbol: str) -> None:
        _, volume, _ = self._minute_ticker_24h.get(symbol, (0, None, None))
        self._metadata(symbol, volume, has_spot=symbol in self._all_spot_markets)
        await asyncio.gather(
            self._load_one(symbol, "1m", 120), self._load_one(symbol, "15m", 160),
            self._load_one(symbol, "1h", 120), self._load_oi(symbol),
        )
        instrument = self.transport.instruments.get(BINANCE, {}).get(symbol)
        if instrument is not None:
            try:
                rate = await self.transport.rest(BINANCE, "fetch_funding_rate", instrument.symbol, weight=1)
                if isinstance(rate, dict):
                    stamp = now_ms()
                    hours = funding_hours(rate) or 8.0
                    raw = number(rate.get("fundingRate"))
                    next_funding = number((rate.get("info") or {}).get("nextFundingTime"))
                    self._radar_funding[symbol] = (stamp, hours, raw, int(next_funding) if next_funding else None)
            except Exception as exc:
                self._rest_errors += 1
                logger.warning("Funding warmup failed for %s (%s)", symbol, type(exc).__name__)
        await self._live_alert_oi(symbol, interactive=False)
        if self.on_recovered_candles is not None:
            bars_1m = self.store.candles(symbol, "1m", as_of_ms=now_ms(), max_items=120,
                                         require_taker_buy_quote=False)
            if bars_1m:
                await self.on_recovered_candles(symbol, "1m", bars_1m)


    async def _load_one(self, symbol: str, timeframe: str, limit: int, *, interactive=False) -> None:
        request_as_of_ms = now_ms()
        rows = await self.transport.binance_klines(symbol, timeframe, limit, interactive=interactive)
        response_as_of_ms = now_ms()
        self._ingest_klines(
            symbol, timeframe, rows, as_of_ms=request_as_of_ms,
            provisional_as_of_ms=response_as_of_ms,
        )


    def _ingest_klines(
        self, symbol, timeframe, rows, *, as_of_ms, install=True, provisional_as_of_ms=None,
    ):
        candles = []
        for row in rows:
            try:
                candle = Candle(int(row[0]), *map(float, row[1:6]), float(row[7]), float(row[10]))
                values = (candle.open, candle.high, candle.low, candle.close, candle.volume)
                if (not all(math.isfinite(v) for v in values) or candle.ts_ms < 0
                        or candle.high < max(candle.open, candle.close, candle.low)
                        or candle.low > min(candle.open, candle.close)):
                    raise ValueError("Некорректный диапазон свечи")
                close_ms = int(row[6])
                if close_ms < as_of_ms:
                    candles.append(candle)
                elif install and timeframe in TIMEFRAME_MS:
                    self._install_provisional_kline(symbol, timeframe, candle, close_ms, provisional_as_of_ms)
            except (IndexError, TypeError, ValueError, OverflowError) as exc:
                self._invalid_candles += 1
                logger.warning("Skipping invalid CCXT candle %s %s: %s", symbol, timeframe, exc)
        if candles and install:
            self.store.merge_candles(symbol, timeframe, candles)

        return candles

    def _install_provisional_kline(self, symbol, timeframe, candle, close_ms, provisional_as_of_ms):
        if provisional_as_of_ms is not None and close_ms < provisional_as_of_ms:
            return
        key = symbol, timeframe
        previous = self._live_candles.get(key)
        if previous is None or previous.ts_ms < candle.ts_ms:
            self._live_candles[key] = candle

    def pump_dump_oi(self, symbol: str) -> tuple[tuple[int, float], ...]:
        return tuple(sorted(self._binance_oi_qty.get(symbol, {}).items()))

    @asynccontextmanager  # type: ignore[arg-type]
    async def _alert_oi_lock(self, symbol, *, fast=False):
        lock = self._alert_oi_locks.setdefault(symbol, asyncio.Lock())
        try:
            async with asyncio.timeout(1 if fast else None):
                await lock.acquire()
        except TimeoutError as exc:
            raise RestStageTimeout("lock", exc) from exc
        try:
            yield
        finally:
            lock.release()

    async def _live_alert_oi(self, symbol, *, interactive, fast=False):
        async with self._alert_oi_lock(symbol, fast=fast):
            stamp, qty = self._alert_live_oi.get(symbol, (0, None))
            if qty is None or now_ms() - stamp >= 55_000:
                row = await self.transport.rest(
                    BINANCE, "fapiPublicGetOpenInterest", {"symbol": symbol},
                    interactive=interactive, weight=1, watch_oi=fast,
                )
                qty = number(row.get("openInterest"))
                if qty is None or qty <= 0:
                    raise ValueError("некорректное количество контрактов")
                stamp = now_ms()
                self._alert_live_oi[symbol] = stamp, qty
                self._append_binance_oi_qty(symbol, stamp, qty)
            return stamp, qty

    def minute_alert_oi(self, symbol) -> WatchOI:
        now = now_ms()
        stamp, qty = self._alert_live_oi.get(symbol, (0, None))
        deltas = None
        if qty is not None:
            try:
                as_of = now if now - stamp < 55_000 else stamp
                deltas = alert_oi_deltas(self._alert_history.get(symbol, ()), as_of, qty)
            except ValueError:
                pass
        if deltas is not None and now - stamp < 55_000:
            return WatchOI(deltas, oi_stale=False)
        if symbol not in self._alert_oi_tasks and now - self._watch_oi_last_attempt.get(symbol, 0) >= 5_000:
            self._watch_oi_last_attempt[symbol] = now
            task = self._start_task(self._refresh_minute_alert_oi(symbol))
            self._alert_oi_tasks[symbol] = task
            task.add_done_callback(lambda finished: self._clear_alert_oi_task(symbol, finished))
        return WatchOI(deltas, oi_stale=True)

    def _clear_alert_oi_task(self, symbol, task):
        self._alert_oi_tasks.pop(symbol, None)
        if not task.cancelled() and (exc := task.exception()) is not None:
            log_rest_failure(logger, BINANCE, f"breakout_watch OI {symbol}", exc)

    async def _refresh_minute_alert_oi(self, symbol):
        _, qty = await self._live_alert_oi(symbol, interactive=True, fast=True)
        async with self._alert_oi_lock(symbol, fast=True):
            stamp = now_ms()
            try:
                return alert_oi_deltas(self._alert_history.get(symbol, ()), stamp, qty)
            except ValueError:
                rows = await self.transport.rest(
                    BINANCE, "fapiDataGetOpenInterestHist",
                    {"symbol": symbol, "period": "5m", "limit": 13},
                    interactive=True, weight=1, watch_oi=True,
                )
                history = tuple((int(row["timestamp"]), float(row["sumOpenInterest"])) for row in rows)
                self._alert_history[symbol] = history
                try:
                    return alert_oi_deltas(history, now_ms(), qty)
                except ValueError:
                    # Newly listed / illiquid symbols lack 1h of 5m OI buckets; back off 15m.
                    self._watch_oi_last_attempt[symbol] = now_ms() + 895_000
                    return None

    async def refresh_hot_alert_oi(self):
        while not self._stop.is_set():
            started = time.monotonic()
            self.prune_hot()
            active = tuple(self.hot_symbols)
            for result in await asyncio.gather(*(
                self._live_alert_oi(s, interactive=False) for s in active
            ), return_exceptions=True):
                if isinstance(result, Exception):
                    self.minute_counts["hot_oi_error"] += 1
            await asyncio.sleep(max(0, 60 - (time.monotonic() - started)))

    def pump_dump_spot_flow(self, symbol: str) -> tuple[tuple[int, float, float], ...]:
        return tuple(self._spot_flow.get(symbol, ()))

    def _append_binance_oi_qty(self, symbol: str, stamp: int, amount: float | None) -> None:
        if amount is None or not math.isfinite(amount) or amount <= 0:
            return
        series = self._binance_oi_qty.setdefault(symbol, {})
        if series.get(stamp) == amount:
            return
        series[stamp] = amount
        cutoff = max(series) - 26 * 3_600_000
        for old in tuple(series):
            if old < cutoff:
                del series[old]
        if self.on_binance_oi_update is not None:
            self.on_binance_oi_update(symbol, stamp)

    def long_short_ratios(self, symbol: str) -> dict[int, float]:
        return dict(self._ls_ratio_history.get(symbol, ()))

    def funding_history(self, symbol: str) -> tuple[tuple[int, float], ...]:
        return self._funding_history.get(symbol, ())

    def premium_index_history(self, symbol: str) -> tuple[tuple[int, float], ...]:
        return tuple(sorted(self._premium_index_history.get(symbol, {}).items()))

    def mark_index_basis_history(self, symbol: str) -> tuple[tuple[int, float], ...]:
        return tuple(self._mark_index_basis_history.get(symbol, ()))

    def predicted_fundings(self, symbol: str) -> dict[str, float]:
        if time.monotonic() - self._hl_predicted_fundings_at >= HL_PREDICTED_FUNDING_TTL_S:
            return {}
        return dict(self._hl_predicted_fundings.get(self._hl_coin_key(symbol), ()))

    def hlp_position_usd(self, symbol: str) -> float | None:
        return self._hlp_positions.get(self._hl_coin_key(symbol))

    def _hl_coin_key(self, symbol: str) -> str:
        instrument = (self.transport.instruments.get(BINANCE, {}).get(symbol)
                      if self.transport is not None else None)
        if instrument is not None:
            return instrument.asset.base.upper()
        base = symbol.upper().removesuffix("USDT")
        return split_contract_base(base)[0]

    @staticmethod
    def _normalize_hl_coin(coin: str) -> str:
        upper = coin.upper()
        if upper.startswith("K") and len(upper) > 1:
            base, mult = split_contract_base(f"1000{upper[1:]}")
            if mult == 1000:
                return base
        return upper

    async def _refresh_hyperliquid_public_info(self) -> None:
        import os

        vault = os.getenv("EDGEHUNTER_HL_HLP_VAULT", HLP_VAULT_ADDRESS).strip() or HLP_VAULT_ADDRESS
        while not self._stop.is_set():
            try:
                pf_raw = await self.transport.hyperliquid_predicted_fundings()
                self._hl_predicted_fundings = {
                    self._normalize_hl_coin(coin): vals for coin, vals in pf_raw.items()
                }
                self._hl_predicted_fundings_at = time.monotonic()
            except Exception as exc:
                self._rest_errors += 1
                log_rest_failure(logger, "hyperliquid", "predictedFundings", exc)
            try:
                targets = self._hlp_targets or (vault,)
                results = await asyncio.gather(
                    *(self.transport.hyperliquid_clearinghouse_positions(addr) for addr in targets),
                    return_exceptions=True,
                )
                merged: dict[str, float] = {}
                for res in results:
                    if isinstance(res, dict):
                        for coin, usd in res.items():
                            norm = self._normalize_hl_coin(coin)
                            merged[norm] = merged.get(norm, 0.0) + usd
                if not merged and self._hlp_targets is None:
                    # HLP parent vault delegates inventory to child strategy vaults; discover active ones once.
                    children = await self.transport.hyperliquid_hlp_children(vault)
                    if children:
                        child_res = await asyncio.gather(
                            *(self.transport.hyperliquid_clearinghouse_positions(addr) for addr in children),
                            return_exceptions=True,
                        )
                        active_children = []
                        for addr, res in zip(children, child_res):
                            if isinstance(res, dict) and res:
                                active_children.append(addr)
                                for coin, usd in res.items():
                                    norm = self._normalize_hl_coin(coin)
                                    merged[norm] = merged.get(norm, 0.0) + usd
                        self._hlp_targets = tuple(active_children) if active_children else children
                elif self._hlp_targets is None and merged:
                    self._hlp_targets = (vault,)
                if merged or self._hlp_targets is not None:
                    self._hlp_positions = {k: v for k, v in merged.items() if abs(v) > 0.0}
            except Exception as exc:
                self._rest_errors += 1
                log_rest_failure(logger, "hyperliquid", "HLP clearinghouseState", exc)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=HL_PUBLIC_POLL_SECONDS)
                return
            except asyncio.TimeoutError:
                pass

    def _ingest_oi_rows(self, symbol: str, rows: list[dict], *, store_flow: bool = True) -> None:
        for row in rows:
            value, stamp = number(row.get("openInterestValue")), row.get("timestamp")
            if store_flow and value is not None and stamp is not None:
                self.store.append_flow(symbol, stamp, spot_cvd=None, futures_cvd=None, oi_binance_usd=value)
                self.store.append_oi(symbol, stamp, value)
            if stamp is not None:
                raw = row.get("info") or {}
                amount = number(raw.get("sumOpenInterest"))
                if amount is None:
                    amount = number(row.get("openInterestAmount"))
                self._append_binance_oi_qty(symbol, stamp, amount)

    async def _load_oi(self, symbol: str, *, interactive: bool = False) -> None:
        instrument = self.transport.instruments[BINANCE][symbol]
        # 26 hours includes the 24-hour impulse origin even between hourly closes.
        history_limit = 104
        for attempt in range(3):
            try:
                async with self._binance_oi_warm_sem, asyncio.timeout(12):
                    hist_15m = await self.transport.open_interest_history(
                        instrument, "15m", history_limit, interactive=interactive,
                    )
                    await asyncio.sleep(0.15)
                    hist_5m = await self.transport.open_interest_history(
                        instrument, "5m", 4, interactive=interactive,
                    )
                    await asyncio.sleep(0.15)
                break
            except (TimeoutError, ccxt.NetworkError):
                if attempt == 2:
                    raise
                await asyncio.sleep(0.5 * 2**attempt)
        else:
            return
        self._ingest_oi_rows(symbol, hist_15m, store_flow=True)
        self._ingest_oi_rows(symbol, hist_5m, store_flow=True)
        if not interactive:
            await self._load_secondary_oi(instrument, hist_15m)

    async def _load_secondary_oi(self, instrument, history_15m) -> None:
        price_by_ts = {}
        for row in history_15m:
            stamp = row.get("timestamp")
            val = number(row.get("openInterestValue"))
            amt = number((row.get("info") or {}).get("sumOpenInterest")) or number(row.get("openInterestAmount"))
            if stamp is not None and val is not None and amt is not None and amt > 0:
                price_by_ts[int(stamp)] = val / amt

        alts = [alt for alt in self.transport.by_asset.get(instrument.asset, ()) if alt.venue in ("bybit", "okx")]
        if alts:
            await asyncio.gather(*(self._record_secondary_oi(alt, instrument, price_by_ts) for alt in alts), return_exceptions=True)

    async def _record_secondary_oi(self, alt, instrument, price_by_ts) -> None:
        async with self._secondary_sem:
            try:
                alt_rows = await self.transport.open_interest_history(alt, "15m", 96, interactive=False)
            except Exception as exc:
                log_rest_failure(logger, alt.venue, f"OI hist {alt.symbol}", exc)
                return
            contract_scale = 1.0 if alt.venue == "bybit" else float(alt.contract_size or 1.0)
            qty_scale = contract_scale * alt.multiplier / instrument.multiplier
            points = [historical_alt_oi_point(row, price_by_ts, qty_scale=qty_scale) for row in alt_rows]
            for point in sorted((p for p in points if p is not None), key=lambda p: p.ts_ms):
                self.transport.record_derivative(alt, point)

    async def _load_ls_ratio(self, symbol: str, *, limit: int = 96, interactive: bool = False) -> None:
        rows = await self.transport.top_long_short_position_history(
            symbol, "15m", limit, interactive=interactive,
        )
        if not rows:
            return
        series = self._ls_ratio_history.setdefault(symbol, {})
        latest_ratio = None
        latest_ts = -1
        for row in rows:
            ts_ms = int(row["ts_ms"])
            series[ts_ms] = float(row["long_share"])
            if ts_ms >= latest_ts:
                latest_ts = ts_ms
                latest_ratio = row.get("long_short_ratio")
        cutoff = max(series) - 26 * 3_600_000
        for old in tuple(series):
            if old < cutoff:
                del series[old]
        if latest_ratio is not None:
            old_mkt = self.store.latest_market(symbol) or (0, None, None, None, None)
            self.store.set_market_values(
                symbol, ts_ms=now_ms(), price=None, update_last=False,
                funding_rate=old_mkt[2], ls_global=old_mkt[3], top_ratio=float(latest_ratio),
            )

    async def _load_leverage_tiers(self, symbol: str, *, interactive: bool = False) -> None:
        if symbol in self._leverage_tiers:
            return
        instrument = self.transport.instruments.get(BINANCE, {}).get(symbol)
        if instrument is None:
            return
        self._leverage_tiers[symbol] = await self.transport.public_leverage_tiers(
            instrument.asset, native_symbol=symbol, interactive=interactive,
        )

    async def _load_funding_history(self, symbol: str, *, limit: int = 24, interactive: bool = False) -> None:
        instrument = self.transport.instruments.get(BINANCE, {}).get(symbol)
        if instrument is None:
            return
        rows = await self.transport.funding_rate_history(instrument, limit=limit, interactive=interactive)
        if rows:
            self._funding_history[symbol] = tuple(rows[-48:])

    async def _load_premium_index_history(self, symbol: str, *, limit: int = 96, interactive: bool = False) -> None:
        rows = await self.transport.premium_index_ohlcv(symbol, "15m", limit=limit, interactive=interactive)
        if not rows:
            return
        series = self._premium_index_history.setdefault(symbol, {})
        stamp = now_ms()
        for ts_ms, val in rows:
            close_ms = ts_ms + TIMEFRAME_MS["15m"]
            if close_ms <= stamp:
                series[close_ms] = val
        cutoff = stamp - 26 * 3_600_000
        for old in tuple(series):
            if old < cutoff:
                del series[old]

    async def _hydrate_public_context(
        self, symbol: str, *, full: bool = True, refresh_funding: bool = False, interactive: bool = False,
    ) -> None:
        async def run_lsr():
            async with self._public_sem:
                await self._load_ls_ratio(symbol, limit=96 if full else 4, interactive=interactive)

        async def run_basis():
            async with self._binance_fapi_sem:
                await self._load_premium_index_history(symbol, limit=96 if full else 4, interactive=interactive)

        async def run_tiers():
            async with self._secondary_sem:
                await self._load_leverage_tiers(symbol, interactive=interactive)

        async def run_funding():
            async with self._binance_fapi_sem:
                await self._load_funding_history(symbol, limit=24, interactive=interactive)

        tasks: list[tuple[str, Any]] = [
            ("ls_ratio", run_lsr()),
            ("basis", run_basis()),
        ]
        if symbol not in self._leverage_tiers:
            tasks.append(("leverage_tiers", run_tiers()))
        if full or refresh_funding or symbol not in self._funding_history:
            tasks.append(("funding_hist", run_funding()))
        results = await asyncio.gather(*(coro for _, coro in tasks), return_exceptions=True)
        for (op, _), res in zip(tasks, results):
            if isinstance(res, Exception):
                self._rest_errors += 1
                log_rest_failure(logger, BINANCE, f"{op} {symbol}", res)
        self._public_context_at[symbol] = time.monotonic()

    async def prime_history(self, *, limit: int = 499, symbols: tuple[str, ...] | None = None) -> None:
        if self.clock_offset_ms is None:
            await self._sync_binance_clock()
        symbols = self.symbols if symbols is None else symbols
        semaphore = asyncio.Semaphore(8)
        stamp = now_ms()

        async def load(symbol, tf):
            if tf == "oi":
                try:
                    await self._load_oi(symbol)
                except Exception as exc:
                    self._rest_errors += 1
                    log_rest_failure(logger, BINANCE, f"prime {symbol} oi", exc)
                return
            async with semaphore:
                try:
                    await self._prime_candle_history(symbol, tf, stamp, limit)
                except Exception as exc:
                    self._rest_errors += 1
                    log_rest_failure(logger, BINANCE, f"prime {symbol} {tf}", exc)

        spot_sem = asyncio.Semaphore(6)

        async def seed_spot(symbol: str) -> None:
            spot_code = self.spot_market_symbols.get(symbol)
            if not spot_code:
                return
            async with spot_sem:
                await self._seed_spot_cvd_from_1m(symbol, spot_code, as_of_ms=now_ms())

        await asyncio.gather(
            *(load(s, tf) for tf in (*TIMEFRAME_MS, "oi") for s in symbols),
            *(self._hydrate_public_context(s, full=True) for s in symbols),
            *(seed_spot(s) for s in symbols),
            return_exceptions=True,
        )
        end_ms = now_ms()
        for symbol in symbols:
            self._seed_futures_cvd_from_closed_1m(symbol, as_of_ms=end_ms)
            self._prime_minute_baseline(symbol, end_ms)
        self._core_warming.difference_update(symbols)
        for symbol in symbols:
            self._core_rotation_deadline.pop(symbol, None)

    def _prime_minute_baseline(self, symbol: str, end_ms: int) -> None:
        if symbol in self._minute_baselines:
            return
        bars = self.store.candles(symbol, "1m", as_of_ms=end_ms, max_items=60, require_taker_buy_quote=True)
        if bars:
            history = deque(bars[-60:], maxlen=60)
            baseline = MinuteBaseline.from_bars(tuple(history))
            if baseline is not None:
                self._minute_history[symbol] = history
                self._minute_baselines[symbol] = baseline

    async def _prime_candle_history(self, symbol: str, tf: str, stamp: int, limit: int) -> None:
        req_limit = self._prime_history_limit(symbol, tf, stamp, limit)
        if req_limit is None:
            return
        await self._load_one(symbol, tf, req_limit)
        if tf in ("5m", "15m", "1h", "4h"):
            for g_start, g_end in self.store.find_candle_gaps(
                symbol, tf, as_of_ms=stamp, lookback_bars=min(limit, 120),
            ):
                self._queue_macro_gap(symbol, tf, g_start, g_end)

    def request_candle_repair(self, symbol: str, timeframe: str, start_ms: int, end_ms: int) -> None:
        if timeframe == "1m":
            self.request_minute_repair(symbol, start_ms, end_ms)
        elif timeframe in ("5m", "15m", "1h", "4h", "1d", "1w"):
            self._queue_macro_gap(symbol, timeframe, start_ms, end_ms)

    def _prime_history_limit(self, symbol: str, tf: str, stamp: int, limit: int) -> int | None:
        width = TIMEFRAME_MS[tf]
        existing = self.store.candles(symbol, tf, as_of_ms=stamp, max_items=limit, require_taker_buy_quote=False)
        if not existing or any(
            after.ts_ms - before.ts_ms != width for before, after in zip(existing, existing[1:])
        ):
            return limit
        missing = (stamp - (existing[-1].ts_ms + width)) // width
        if tf == "1m":
            if (missing <= 0 and len(existing) >= 240
                    and all(b.quote_volume is not None and b.taker_buy_quote is not None for b in existing[-240:])):
                return None
            return limit
        if missing <= 0 and len(existing) >= min(limit, 50):
            return None
        if len(existing) >= min(limit, 120):
            return min(limit, max(2, int(missing) + 2))
        return limit

    def resolve_symbol(self, symbol: str) -> str:
        clean = symbol.upper().replace("/", "").replace(":USDT", "").replace("-", "").strip()
        if clean and not clean.endswith("USDT"):
            clean = f"{clean}USDT"
        instruments = self.transport.instruments.get(BINANCE, {}) if self.transport else {}
        if clean in instruments:
            return clean
        for prefix in ("1000", "1000000"):
            prefixed = f"{prefix}{clean}"
            if prefixed in instruments:
                return prefixed
        raise ValueError(f"Пара {clean} не найдена на Binance USD-M Futures")

    def needs_on_demand_refresh(self, symbol: str, *, as_of_ms: int) -> bool:
        if symbol not in self.store.symbols or self.store.asset_metadata(symbol) is None:
            return True
        for tf in ("15m", "1h", "4h"):
            bars = self.store.candles(symbol, tf, as_of_ms=as_of_ms, max_items=14)
            if len(bars) < 14 or as_of_ms - bars[-1].ts_ms >= 2 * TIMEFRAME_MS[tf]:
                return True
        age = as_of_ms - self._on_demand_at.get(symbol, 0)
        if symbol not in self.symbols and age > 45_000:
            return True
        if symbol in self.symbols and self.store.latest_book(symbol, as_of_ms=as_of_ms) is None and age > 45_000:
            return True
        return False

    async def on_demand_rest(self, symbol: str, *, limit: int = 499) -> MarketSnapshot:
        symbol = self.resolve_symbol(symbol)
        task = self._on_demand_tasks.get(symbol)
        if task is None:
            task = self._start_task(self._fetch_on_demand(symbol, limit=limit))
            self._on_demand_tasks[symbol] = task
            task.add_done_callback(lambda done: self._finish_on_demand(symbol, done))
        return await asyncio.shield(task)

    def _finish_on_demand(self, symbol: str, task: asyncio.Task[MarketSnapshot]) -> None:
        if self._on_demand_tasks.get(symbol) is task:
            del self._on_demand_tasks[symbol]
        if not task.cancelled():
            task.exception()

    async def _fetch_on_demand(self, symbol: str, *, limit: int = 499) -> MarketSnapshot:
        tfs = tuple(TIMEFRAME_MS)
        kline_results = await asyncio.gather(
            *(self._load_one(symbol, tf, limit, interactive=True) for tf in tfs),
            return_exceptions=True,
        )
        stamp = now_ms()
        core = {tf: self.store.candles(symbol, tf, as_of_ms=stamp, max_items=14)
                for tf in ("15m", "1h", "4h")}
        core_ok = all(
            len(bars) >= 14 and 0 <= stamp - bars[-1].ts_ms - TIMEFRAME_MS[tf] < TIMEFRAME_MS[tf]
            for tf, bars in core.items()
        )
        if not core_ok:
            fallback = await self._load_secondary_ohlcv(symbol, limit=min(limit, 300))
            if fallback is not None:
                return fallback
            errors = [res for res in kline_results if isinstance(res, Exception)]
            diag = {tf: (len(b), stamp - b[-1].ts_ms - TIMEFRAME_MS[tf] if b else None) for tf, b in core.items()}
            raise RuntimeError(f"Не удалось получить свежие 15m, 1h и 4h свечи: {diag} errs={[repr(e) for e in errors[:2]]}") from (
                errors[0] if errors else None
            )

        has_spot, spot_code = self._install_on_demand_metadata(symbol)
        instrument = self.transport.instruments[BINANCE][symbol]
        extras = await asyncio.gather(
            self.transport.rest(BINANCE, "fetch_order_book", instrument.symbol, 20,
                                interactive=True, weight=2),
            self.transport.rest(BINANCE, "fetch_ticker", instrument.symbol,
                                interactive=True, weight=2),
            self._load_oi(symbol, interactive=True),
            self._hydrate_public_context(symbol, full=True, interactive=True),
            return_exceptions=True,
        )
        book_res, ticker_res, oi_res, _ctx_res = extras
        self._install_on_demand_quote(symbol, book_res, ticker_res)
        if isinstance(oi_res, Exception):
            logger.debug("On-demand OI %s skipped: %s", symbol, oi_res)
        self._seed_futures_cvd_from_closed_1m(symbol, as_of_ms=now_ms())
        if has_spot and spot_code and symbol not in self.symbols:
            await self._seed_spot_cvd_from_1m(symbol, spot_code, as_of_ms=now_ms())
        self._on_demand_at[symbol] = now_ms()
        return self.store.build_snapshot(symbol, as_of_ms=now_ms())

    def _install_on_demand_metadata(self, symbol: str) -> tuple[bool, str | None]:
        has_spot = symbol in self.spot_symbols
        spot_code: str | None = None
        if not has_spot and self.transport._spot is not None:
            spot_client = self.transport._spot
            candidate = f"{spot_client.safe_currency_code(symbol.removesuffix('USDT'))}/USDT"
            if candidate in spot_client.markets:
                has_spot = True
                spot_code = candidate
        metadata = self.store.asset_metadata(symbol)
        ticker_ms, volume, _ = self._minute_ticker_24h.get(symbol, (0, None, None))
        if now_ms() - ticker_ms > 120_000:
            volume = metadata.adv_24h if metadata else None
        self._metadata(symbol, volume, has_spot=has_spot)
        return has_spot, spot_code

    def _install_on_demand_quote(self, symbol: str, book_res, ticker_res) -> None:
        if isinstance(book_res, dict) and book_res.get("bids") and book_res.get("asks"):
            bids = tuple(map(tuple, book_res["bids"][:20]))
            asks = tuple(map(tuple, book_res["asks"][:20]))
            self.store.append_book(symbol, book_res.get("timestamp") or now_ms(), bids, asks)
        price = number(ticker_res.get("last")) if isinstance(ticker_res, dict) else None
        if price is not None:
            old = self.store.latest_market(symbol) or (0, None, None, None, None)
            self.store.set_market_values(symbol, ts_ms=now_ms(), price=price,
                                         funding_rate=old[2], ls_global=old[3], top_ratio=old[4])

    async def _load_secondary_ohlcv(self, symbol: str, *, limit: int = 300) -> MarketSnapshot | None:
        instrument = self.transport.instruments[BINANCE][symbol]
        candidates = [i for i in self.transport.by_asset.get(instrument.asset, ())
                      if i.venue in ("bybit", "okx", "bingx")]
        for alt in candidates:
            client = self.transport.clients.get(alt.venue)
            if client is None or not client.has.get("fetchOHLCV"):
                continue
            results = await asyncio.gather(
                *(self.transport.rest(alt.venue, "fetch_ohlcv", alt.symbol, tf, None, limit,
                                      interactive=True, weight=2)
                  for tf in TIMEFRAME_MS),
                return_exceptions=True,
            )
            stamp = now_ms()
            store = SnapshotStore((symbol,))
            self._merge_secondary_history(store, symbol, instrument, alt, results, stamp)
            snapshot = store.build_snapshot(symbol, as_of_ms=stamp)
            if snapshot.price and all(
                bars is not None and len(bars) >= 14 and 0 <= stamp - bars[-1].ts_ms - TIMEFRAME_MS[tf] < TIMEFRAME_MS[tf]
                for tf, bars in (("15m", snapshot.candles_15m), ("1h", snapshot.candles_1h),
                                 ("4h", snapshot.candles_4h))
            ):
                logger.info("On-demand %s chart loaded via %s", symbol, alt.venue)
                return cast(MarketSnapshot, replace(snapshot, source_venue=alt.venue))
        return None

    @staticmethod
    def _merge_secondary_history(store, symbol, instrument, alt, results, stamp) -> None:
        for tf, rows in zip(TIMEFRAME_MS, results):
            if isinstance(rows, Exception) or not rows:
                continue
            width = TIMEFRAME_MS[tf]
            for row in rows:
                try:
                    ts = int(row[0])
                    if ts + width <= stamp:
                        o, h, l, c, v = map(float, row[1:6])
                        scale = instrument.multiplier / alt.multiplier
                        store.append_candle(symbol, tf, Candle(
                            ts, o * scale, h * scale, l * scale, c * scale, v / scale,
                        ))
                except (IndexError, TypeError, ValueError):
                    continue

    async def _seed_spot_cvd_from_1m(self, symbol: str, spot_code: str, *, as_of_ms: int) -> None:
        spot = self.transport._spot
        mapped_code = self.spot_market_symbols.get(symbol)
        if spot is None or (mapped_code is not None and mapped_code != spot_code):
            return
        try:
            market = spot.market(spot_code)
            rows = await self.transport.rest("binance-spot", "public_get_klines",
                                             {"symbol": market["id"], "interval": "1m", "limit": 240})
        except Exception as exc:
            logger.debug("Spot 1m seed %s failed: %s", symbol, exc)
            return
        if symbol in self._spot_seed_cutoffs or self.spot_market_symbols.get(symbol) != mapped_code:
            return
        values = self._closed_spot_cvd_deltas(rows, as_of_ms)
        cutoff = max(values, default=0)
        key = ("binance-spot", symbol)
        if not cutoff or cutoff < self._cvd_reseed_after.get(key, 0):
            return
        suffix = []
        stamp = cutoff
        while stamp in values:
            suffix.append((stamp, *values[stamp]))
            stamp -= MINUTE_MS
        cumulative = turnover = 0.0
        self.store.reset_cvd(symbol, "spot_cvd")
        for close_ts, delta, quote in reversed(suffix):
            cumulative += delta
            turnover += quote
            self.store.append_flow(symbol, close_ts, spot_cvd=cumulative, futures_cvd=None, oi_usd=None)
        self._spot_seed_cutoffs[symbol] = cutoff
        for minute, (delta, quote) in self._unseeded_spot_minutes.pop(symbol, {}).items():
            if minute >= cutoff:
                cumulative += delta
                turnover += quote
        self._spot_cvd[symbol] = cumulative
        self._spot_turnover[symbol] = turnover
        self._cvd_reseed_after.pop(key, None)

    @staticmethod
    def _closed_spot_cvd_deltas(rows, as_of_ms: int) -> dict[int, tuple[float, float]]:
        values = {}
        for row in rows or ():
            try:
                close_ts = int(row[6]) + 1
                quote, buy = float(row[7]), float(row[10])
            except (IndexError, TypeError, ValueError):
                continue
            if close_ts <= as_of_ms and 0 <= buy <= quote < math.inf:
                values[close_ts] = (2 * buy - quote, quote)
        return values

    def server_now_ms(self) -> int | None:
        offset = self.clock_offset_ms
        return time.time_ns() // 1_000_000 + offset if offset is not None else None

    async def _sync_binance_clock(self) -> None:
        local_start_ms = time.time_ns() // 1_000_000
        started = time.monotonic_ns()
        try:
            async with asyncio.timeout(MAX_CLOCK_RTT_MS / 1000):
                response = await self.transport.rest(BINANCE, "fapiPublicGetTime")
            rtt_ms = (time.monotonic_ns() - started) // 1_000_000
            server_ms = int(response["serverTime"])
            if not 0 <= rtt_ms <= MAX_CLOCK_RTT_MS or server_ms <= 0:
                raise ValueError("invalid Binance clock sample")
            self.clock_offset_ms = server_ms - (local_start_ms + rtt_ms // 2)
            set_clock_offset_ms(self.clock_offset_ms)
        except Exception as exc:
            self.minute_counts["clock_sync_errors"] += 1
            logger.warning("Binance server time sample rejected: %s", type(exc).__name__)

    async def _refresh_binance_clock(self) -> None:
        while not self._stop.is_set():
            await asyncio.sleep(CLOCK_REFRESH_SECONDS)
            await self._sync_binance_clock()

    @staticmethod
    def _enrich_minute_candidate(
        candidate,
        prior_history: tuple[Candle, ...],
        candle: Candle,
        opened: int,
        received_server: int,
        ticker_info: tuple[int, float | None, object],
        trades: int | None,
        config: MinuteAlertConfig,
    ):
        opens = {bar.ts_ms: bar.open for bar in prior_history[-14:]}
        opens[opened] = candle.open
        prices = [opens.get(opened - (minutes - 1) * 60_000) for minutes in (1, 5, 15)]
        dp1, dp5, dp15 = [(candle.close / price - 1) * 100 if price else None for price in prices]
        ticker_ms, quote_24h, _ = ticker_info
        impulse_bars = (*prior_history[-14:], candle) if candidate.kind.startswith("CREEPING_") else (candle,)
        enriched = replace(
            candidate,
            quote_1m=candle.quote_volume,
            quote_24h=quote_24h if 0 <= received_server - ticker_ms <= 120_000 else None,
            trades=trades,
            dp1=dp1,
            dp5=dp5,
            dp15=dp15,
            high=max(bar.high for bar in impulse_bars),
            low=min(bar.low for bar in impulse_bars),
        )
        reason = liquidity_rejection(asdict(enriched), config)
        return enriched, reason

    @classmethod
    def _evaluate_closed_minute_batch(
        cls,
        batch: list[tuple],
        btc_history: tuple[Candle, ...],
        config: MinuteAlertConfig,
    ) -> tuple[list[tuple], int]:
        btc_cache: dict[int, float | None] = {}

        def _btc_return(opened_ms: int) -> float | None:
            if opened_ms in btc_cache:
                return btc_cache[opened_ms]
            btc_window = tuple(b for b in btc_history if opened_ms - 15 * MINUTE_MS <= b.ts_ms < opened_ms)
            if (
                len(btc_window) == 15
                and all(b.ts_ms == opened_ms - (15 - idx) * MINUTE_MS for idx, b in enumerate(btc_window))
                and btc_window[0].open > 0
            ):
                ret: float | None = btc_window[-1].close / btc_window[0].open - 1.0
            else:
                ret = None
            btc_cache[opened_ms] = ret
            return ret

        batch_baselines: dict[str, MinuteBaseline | None] = {}
        results: list[tuple] = []
        failures = 0
        for item in batch:
            try:
                (
                symbol,
                opened,
                stamp,
                received,
                received_server,
                fresh,
                rest_overlap,
                candle,
                prior_history,
                after_history,
                store_prior,
                prev_base,
                ticker_info,
                trades,
                ) = item
                if rest_overlap:
                    base = MinuteBaseline.from_bars(prior_history)
                elif symbol in batch_baselines:
                    base = batch_baselines[symbol]
                else:
                    base = prev_base
                ready = base is not None and base.end_ms == opened
                skip_key: str | None = None
                if received_server is None:
                    skip_key = "tier1_skip:clock_unsynced"
                elif not fresh:
                    skip_key = "tier1_skip:ingest_lag"
                elif not ready:
                    skip_key = "tier1_skip:history_gap"

                raw_candidates: list[tuple] = []
                creeping_btc_gap = False
                if ready and fresh and base is not None and received_server is not None:
                    event = base.evaluate(symbol, candle, stamp, True)
                    btc_ret = _btc_return(opened)
                    if btc_ret is not None:
                        creep = detect_creeping_impulse(
                            symbol, prior_history, candle, stamp, base.turnover,
                            btc_return_15m=btc_ret, trades_1m=trades,
                        )
                        if creep is not None:
                            raw_candidates.append(
                                cls._enrich_minute_candidate(
                                    creep, prior_history, candle, opened, received_server, ticker_info, trades, config,
                                )
                            )
                    else:
                        creeping_btc_gap = True
                    if event is not None:
                        raw_candidates.append(
                            cls._enrich_minute_candidate(
                                event, prior_history, candle, opened, received_server, ticker_info, trades, config,
                            )
                        )
                atr = wilder_atr(prior_history) if raw_candidates else None
                window = tuple(b for b in after_history if opened - b.ts_ms <= 65 * 60_000)
                baseline = MinuteBaseline.from_bars(window)
                rebuilt_bars: tuple[Candle, ...] | None = None
                if baseline is None and store_prior:
                    merged = (*store_prior, candle)
                    baseline = MinuteBaseline.from_bars(merged)
                    if baseline is not None:
                        rebuilt_bars = merged
                batch_baselines[symbol] = baseline
                results.append((
                    symbol,
                    opened,
                    received,
                    candle,
                    skip_key,
                    creeping_btc_gap,
                    raw_candidates,
                    atr,
                    baseline,
                    rebuilt_bars,
                ))
            except Exception:
                failures += 1
                logger.exception("Minute analytics failed for %s", item[0] if item else "<missing symbol>")
        return results, failures

    def _apply_closed_minute_results(self, results: list[tuple]) -> None:
        evaluated_ms = now_ms()
        for item in results:
            try:
                (
                symbol,
                opened,
                received,
                candle,
                skip_key,
                creeping_btc_gap,
                raw_candidates,
                atr,
                baseline,
                rebuilt_bars,
                ) = item
                if skip_key is not None:
                    self.minute_counts[skip_key] += 1
                if creeping_btc_gap:
                    self.minute_counts["tier1_skip:creeping_btc_history_gap"] += 1
                candidates = []
                for candidate, reason in raw_candidates:
                    key = symbol, candidate.direction, candidate.kind, True, reason
                    if self._minute_seen.get(key) != opened:
                        self._minute_seen[key] = opened
                        if candidate.kind == "BREAKOUT" and symbol not in self.symbols:
                            self.store.merge_candles(symbol, "1m", (candle,))
                        candidates.append((candidate, reason))
                self._put_event(
                    "minute_events",
                    self.minute_events,
                    (symbol, candle, True, candidates, received, evaluated_ms, atr),
                )
                if rebuilt_bars is not None:
                    history = self._minute_history.get(symbol)
                    if history is not None and (not history or history[-1].ts_ms == opened):
                        history.clear()
                        history.extend(rebuilt_bars)
                if baseline is not None:
                    prev = self._minute_baselines.get(symbol)
                    if prev is None or baseline.end_ms >= prev.end_ms:
                        self._minute_baselines[symbol] = baseline
                else:
                    prev = self._minute_baselines.get(symbol)
                    if prev is None or prev.end_ms <= opened:
                        self._minute_baselines.pop(symbol, None)
                self.minute_counts["closed"] += 1
            except Exception:
                self.minute_counts["minute_processing_errors"] += 1
                logger.exception("Minute analytics result failed for %s", item[0] if item else "<missing symbol>")

    async def _minute_analytics_worker(self) -> None:
        while not self._stop.is_set():
            await self._minute_closed_event.wait()
            if self._stop.is_set():
                return
            if len(self._pending_minute_closed) < 128:
                await asyncio.sleep(0.02)
            self._minute_closed_event.clear()
            if not self._pending_minute_closed:
                continue
            batch = self._pending_minute_closed
            self._pending_minute_closed = []
            # Refresh prev_base for items whose previous baseline may have just been installed.
            refreshed_batch = []
            for item in batch:
                if item[11] is None and not item[6]:
                    item = (*item[:11], self._minute_baselines.get(item[0]), *item[12:])
                refreshed_batch.append(item)
            btc_history = tuple(self._minute_history.get("BTCUSDT", ()))
            try:
                results, failures = await asyncio.to_thread(
                    self._evaluate_closed_minute_batch,
                    refreshed_batch,
                    btc_history,
                    self.minute_alert_config,
                )
            except Exception:
                self.minute_counts["minute_processing_errors"] += len(refreshed_batch)
                logger.exception("Minute analytics worker batch failed (%d items)", len(refreshed_batch))
                continue
            self.minute_counts["minute_processing_errors"] += failures
            self._apply_closed_minute_results(results)

    def _on_minute_update(self, row, event_ms, *, received_ms=None):
        symbol = row["s"]
        if symbol not in self.minute_symbols:
            return
        opened = int(row["t"])
        closed = row.get("x") is True
        history = self._minute_history.get(symbol, ())
        rest_overlap = bool(closed and history and history[-1].ts_ms == opened)
        if self._minute_ws_closed.get(symbol, -1) >= opened or (
            history and history[-1].ts_ms >= opened and not rest_overlap
        ):
            return
        received = (time.time_ns() // 1_000_000) if received_ms is None else received_ms
        stamp = opened + MINUTE_MS if closed else int(event_ms or received)
        offset = self.clock_offset_ms
        received_server = received + offset if offset is not None else None
        lag = received_server - stamp if received_server is not None else None
        fresh = lag is not None and (
            -500 <= lag <= self.minute_alert_config.max_ingest_lag_ms if closed else 0 <= lag < MINUTE_MS
        )
        if not closed:
            base = self._minute_baselines.get(symbol)
            # Most open-candle updates cannot meet even the turnover gate.
            if not base or base.end_ms != opened or float(row["q"]) < max(10_000, 8 * base.turnover):
                return
            candle = Candle(opened, *(float(row[k]) for k in ("o", "h", "l", "c", "v", "q", "Q")))
            candidates = []
            if fresh and received_server is not None:
                event = base.evaluate(symbol, candle, stamp, False)
                if event is not None:
                    ticker_info = self._minute_ticker_24h.get(symbol, (0, None, None))
                    trades = int(row["n"]) if row.get("n") is not None else None
                    enriched, reason = self._enrich_minute_candidate(
                        event, tuple(history), candle, opened, received_server, ticker_info, trades,
                        self.minute_alert_config,
                    )
                    key = symbol, enriched.direction, enriched.kind, False, reason
                    if self._minute_seen.get(key) != opened:
                        self._minute_seen[key] = opened
                        candidates.append((enriched, reason))
            if candidates:
                self._put_event("minute_events", self.minute_events, (symbol, candle, False, candidates, received, now_ms(), None))
            return

        candle = Candle(opened, *(float(row[k]) for k in ("o", "h", "l", "c", "v", "q", "Q")))
        trades = int(row["n"]) if row.get("n") is not None else None
        self._minute_ws_closed[symbol] = opened
        hist_deque = self._minute_history.setdefault(symbol, deque(maxlen=60))
        if rest_overlap:
            hist_deque.pop()
        prior_history = tuple(hist_deque)
        if hist_deque and hist_deque[-1].ts_ms + 60_000 != opened:
            self.minute_counts["gaps"] += 1
            self._queue_minute_gap(symbol, hist_deque[-1].ts_ms + MINUTE_MS, opened)
        hist_deque.append(candle)
        after_history = tuple(hist_deque)
        store_prior = None
        if symbol in self.symbols and len(after_history) < 60:
            store_prior = self.store.candles(symbol, "1m", as_of_ms=opened, max_items=59)
        ticker_info = self._minute_ticker_24h.get(symbol, (0, None, None))
        prev_base = None if rest_overlap else self._minute_baselines.get(symbol)
        work_item = (
            symbol,
            opened,
            stamp,
            received,
            received_server,
            fresh,
            rest_overlap,
            candle,
            prior_history,
            after_history,
            store_prior,
            prev_base,
            ticker_info,
            trades,
        )
        if self._minute_analytics_task is not None and not self._minute_analytics_task.done():
            self._pending_minute_closed.append(work_item)
            self._minute_closed_event.set()
        else:
            btc_history = tuple(self._minute_history.get("BTCUSDT", ()))
            results, failures = self._evaluate_closed_minute_batch([work_item], btc_history, self.minute_alert_config)
            self.minute_counts["minute_processing_errors"] += failures
            self._apply_closed_minute_results(results)

    def _install_warmed_minute_history(self, symbol, rows, *, cutoff):
        bars = {int(r[0]): Candle(int(r[0]), *map(float, r[1:6]), float(r[7]), float(r[10]))
                for r in rows if int(r[0]) + MINUTE_MS <= cutoff}
        bars.update({b.ts_ms: b for b in self._minute_history.get(symbol, ())})
        history = deque((bars[t] for t in sorted(bars)[-60:]), maxlen=60)
        baseline = MinuteBaseline.from_bars(tuple(history))
        if baseline:
            self._minute_history[symbol] = history
            self._minute_baselines[symbol] = baseline

    async def _warm_minute_history(self, symbols):
        sem = asyncio.Semaphore(6)

        async def warm_one(symbol: str) -> None:
            async with sem:
                if self._stop.is_set() or symbol in self._minute_baselines:
                    return
                try:
                    server_now = self.server_now_ms()
                    if server_now is None:
                        return
                    cutoff = server_now - 2_000
                    rows = await self.transport.binance_klines(symbol, "1m", 64, end_ms=cutoff)
                    self._install_warmed_minute_history(symbol, rows, cutoff=cutoff)
                except Exception as exc:
                    self.minute_counts["warm_errors"] += 1
                    logger.warning("Minute warmup %s: %s", symbol, type(exc).__name__)
                await asyncio.sleep(0.08)

        for _pass in range(2):
            pending = [s for s in symbols if s not in self._minute_baselines]
            if not pending or self._stop.is_set():
                return
            await asyncio.gather(*(warm_one(s) for s in pending))
            if _pass == 0 and any(s not in self._minute_baselines for s in symbols):
                await asyncio.sleep(30)


    def minute_status(self):
        cutoff = now_ms() - 75_000
        return {"subscribed": len(self.minute_symbols),
                "ready": sum(b.end_ms >= cutoff for b in self._minute_baselines.values()),
                "hot": len(self.hot_symbols),
                "queue": self.minute_events.qsize(), "pending_gap_symbols": len(self._minute_gaps) + int(
                    self._gap_inflight is not None and self._gap_inflight not in self._minute_gaps
                ), **self.minute_counts}

    def _on_firehose_kline(self, row: dict, event_ms: int | None, received_ms: int | None = None) -> None:
        received_ms = (time.time_ns() // 1_000_000) if received_ms is None else received_ms
        self._messages += 1
        if row.get("x") is True:
            stamp = int(row["t"])
            symbol = row["s"]
            previous = self.store.latest_candle(symbol, "1m", as_of_ms=stamp, require_taker_buy_quote=False)
            if previous is not None and stamp - previous.ts_ms > MINUTE_MS:
                self._queue_minute_gap(symbol, previous.ts_ms + MINUTE_MS, stamp)
            self._on_closed_candle(row)
        else:
            self._on_live_candle(row)
        self._observe_minute(row, event_ms, received_ms=received_ms)

    def _observe_minute(self, row: dict, event_ms: int | None, *, received_ms: int | None = None) -> None:
        try:
            self._on_minute_update(row, event_ms, received_ms=received_ms)
        except Exception:
            self.minute_counts["minute_processing_errors"] += 1
            count = self.minute_counts["minute_processing_errors"]
            if count & (count - 1) == 0:
                logger.exception("Minute analytics failed for %s at %s (%d)", row["s"], row["t"], count)
            if row.get("x") is True:
                stamp = int(row["t"])
                self._queue_minute_gap(row["s"], stamp, stamp + MINUTE_MS)

    def _on_live_candle(self, row: dict, *, direct: bool = False) -> None:
        symbol, timeframe = row.get("s"), row.get("i")
        if not symbol or timeframe not in TIMEFRAME_MS:
            return
        if symbol in self.symbols or symbol in self._on_demand_at or symbol in self.hot_symbols or timeframe == "1m":
            try:
                live = Candle(
                    int(row["t"]), *(float(row[k]) for k in ("o", "h", "l", "c", "v", "q", "Q")))
            except (KeyError, TypeError, ValueError):
                return
            if direct:
                key = symbol, timeframe
                previous = self._direct_live_candles.get(key)
                if previous is None or live.ts_ms >= previous[0].ts_ms:
                    self._direct_live_candles[key] = live, time.monotonic()
                return
            self._live_candles[(symbol, timeframe)] = live
            if timeframe == "1m" and (symbol in self.symbols or symbol in self.hot_symbols):
                self.store.set_live_minute(symbol, live, observed_ms=now_ms())
                rev = self.store.candle_version(symbol, "1m")
                for tf in ("5m", "15m", "1h", "4h"):
                    width = TIMEFRAME_MS[tf]
                    bucket_ts = (live.ts_ms // width) * width
                    # A direct macro candle owns its bucket. 1m rollups fill missing buckets.
                    macro_live = self._fresh_direct_candle((symbol, tf))
                    if macro_live is not None and macro_live.ts_ms >= bucket_ts:
                        continue
                    expected_prior = (live.ts_ms - bucket_ts) // MINUTE_MS
                    cached = self._live_bucket_aggs.get((symbol, tf))
                    if cached is None or cached[0] != rev or cached[1] != bucket_ts or cached[2] != live.ts_ms:
                        prior = tuple(b for b in self.store.candles(
                            symbol, "1m", as_of_ms=live.ts_ms, max_items=width // MINUTE_MS,
                            require_taker_buy_quote=False) if b.ts_ms >= bucket_ts)
                        bucket_complete = (
                            len(prior) == expected_prior
                            and all(b.ts_ms == bucket_ts + idx * MINUTE_MS for idx, b in enumerate(prior))
                        )
                        if not bucket_complete:
                            cached = (rev, bucket_ts, live.ts_ms, 0.0, 0.0, 0.0, 0.0, None, None, False)
                            self._live_bucket_aggs[(symbol, tf)] = cached
                            self._live_candles.pop((symbol, tf), None)
                            continue
                        if prior:
                            c_open = prior[0].open
                            c_high = max(b.high for b in prior)
                            c_low = min(b.low for b in prior)
                            c_vol = sum(b.volume for b in prior)
                            c_quote = sum(float(b.quote_volume or 0.0) for b in prior) if all(b.quote_volume is not None for b in prior) else None
                            c_buy = sum(float(b.taker_buy_quote or 0.0) for b in prior) if all(b.taker_buy_quote is not None for b in prior) else None
                            has_closed = True
                        else:
                            c_open = c_high = c_low = c_vol = 0.0
                            c_quote = c_buy = None
                            has_closed = False
                        cached = (rev, bucket_ts, live.ts_ms, c_open, c_high, c_low, c_vol, c_quote, c_buy, has_closed)
                        self._live_bucket_aggs[(symbol, tf)] = cached
                    _, _, _, c_open, c_high, c_low, c_vol, c_quote, c_buy, has_closed = cached
                    if expected_prior > 0 and not has_closed:
                        self._live_candles.pop((symbol, tf), None)
                        continue
                    if not has_closed:
                        self._live_candles[(symbol, tf)] = Candle(
                            bucket_ts, live.open, live.high, live.low, live.close,
                            live.volume, live.quote_volume, live.taker_buy_quote,
                        )
                    else:
                        self._live_candles[(symbol, tf)] = Candle(
                            bucket_ts, c_open,
                            c_high if c_high >= live.high else live.high,
                            c_low if c_low <= live.low else live.low,
                            live.close, c_vol + live.volume,
                            (c_quote + live.quote_volume) if (c_quote is not None and live.quote_volume is not None) else None,
                            (c_buy + live.taker_buy_quote) if (c_buy is not None and live.taker_buy_quote is not None) else None,
                        )

    def _fresh_direct_candle(self, key: tuple[str, str]) -> Candle | None:
        item = self._direct_live_candles.get(key)
        if item is not None and time.monotonic() - item[1] <= DIRECT_CANDLE_MAX_AGE_S:
            return item[0]
        return None

    def live_candle(self, symbol: str, timeframe: str) -> Candle | None:
        stamp = now_ms()
        if timeframe == "1d":
            return self.store.live_daily(symbol, as_of_ms=stamp)
        width = TIMEFRAME_MS.get(timeframe)
        if width is not None:
            key = symbol, timeframe
            for candle in (self._fresh_direct_candle(key), self._live_candles.get(key)):
                if candle is not None and candle.ts_ms <= stamp < candle.ts_ms + width:
                    return candle
        return None

    def restore_breakout_candle(self, symbol: str, close_ms: int) -> None:
        opened = close_ms // MINUTE_MS * MINUTE_MS - MINUTE_MS
        bars = tuple(b for b in self._minute_history.get(symbol, ()) if b.ts_ms >= opened)
        if bars and bars[0].ts_ms == opened:
            self.store.merge_candles(symbol, "1m", bars)

    def _publish_structure_close(self, symbol: str, timeframe: str, close_ms: int) -> None:
        self._put_event("structure_closes", self.structure_closes, symbol)
        if timeframe == "15m":
            self.enqueue_phase_close((symbol, close_ms))
        elif timeframe == "5m":
            self.enqueue_phase_close((symbol, close_ms, "5m"))

    def _on_closed_candle(self, row: dict) -> None:
        symbol, timeframe = row["s"], row["i"]
        if (symbol not in self.symbols and symbol not in self.hot_symbols) or timeframe not in TIMEFRAME_MS:
            return
        ts = int(row["t"])
        candle = Candle(ts, *(float(row[k]) for k in ("o", "h", "l", "c", "v", "q", "Q")))
        inserted = self.store.append_candle(symbol, timeframe, candle)
        key = symbol, timeframe
        live = self._live_candles.get(key)
        if live is not None and live.ts_ms <= ts:
            self._live_candles.pop(key, None)
        direct = self._direct_live_candles.get(key)
        if direct is not None and direct[0].ts_ms <= ts:
            self._direct_live_candles.pop(key, None)
        if not inserted:
            return
        if timeframe == "1m":
            self._publish_minute_rollups(symbol, candle)
        else:
            close_ms = ts + TIMEFRAME_MS[timeframe]
            if timeframe == "15m":
                self.enqueue_phase_close((symbol, close_ms))
            self._publish_structure_close(symbol, timeframe, close_ms)

    def _publish_minute_rollups(self, symbol: str, candle: Candle) -> None:
        rolled = self.store.rollup_from_1m(symbol, candle)
        ts = candle.ts_ms
        close_ms = ts + MINUTE_MS
        for tf in rolled:
            r_live = self._live_candles.get((symbol, tf))
            if r_live is not None and r_live.ts_ms <= ts:
                self._live_candles.pop((symbol, tf), None)
            if tf == "15m":
                self.enqueue_phase_close((symbol, close_ms))
        if rolled:
            self._put_event("structure_closes", self.structure_closes, symbol)

    async def _hot_refresh_loop(self) -> None:
        last_refresh = 0.0
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=1.0)
                return
            except asyncio.TimeoutError:
                pass
            try:
                self.prune_hot()
                now_m = time.monotonic()
                if now_m - last_refresh < 35.0:
                    continue
                last_refresh = now_m
                self.evict_idle_symbols()
            except Exception:
                logger.exception("HOT refresh housekeeping failed")
                continue
            if not await self._refresh_active_hot_symbols(now_m):
                return
            self._last_hot_refresh_ms = now_ms()

    async def _refresh_active_hot_symbols(self, now_m: float) -> bool:
        active = [s for s in self.hot_symbols if s not in self.symbols]
        for symbol in active:
            if self._stop.is_set():
                return False
            try:
                instrument = self.transport.instruments.get(BINANCE, {}).get(symbol)
                if instrument is None:
                    continue
                await self._refresh_hot_symbol_context(symbol, instrument, now_m)
            except Exception as exc:
                logger.warning("HOT refresh %s skipped: %s", symbol, type(exc).__name__)
            await asyncio.sleep(0.15)
        return True

    async def _refresh_hot_symbol_context(self, symbol, instrument, now_m: float) -> None:
        book_res = await self.transport.rest(
            BINANCE, "fetch_order_book", instrument.symbol, 20, weight=2,
        )
        if isinstance(book_res, dict) and book_res.get("bids") and book_res.get("asks"):
            self.store.append_book(
                symbol, book_res.get("timestamp") or now_ms(),
                tuple(map(tuple, book_res["bids"][:20])),
                tuple(map(tuple, book_res["asks"][:20])),
            )
        if now_m - self._public_context_at.get(symbol, 0.0) > PUBLIC_CONTEXT_REFRESH_S:
            if len(self._binance_oi_qty.get(symbol, ())) < 10:
                await self._load_oi(symbol)
            await self._hydrate_public_context(symbol, full=True)

    async def _refresh_public_context(self) -> None:
        cycle = 0
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=PUBLIC_CONTEXT_REFRESH_S)
                return
            except asyncio.TimeoutError:
                pass
            cycle += 1
            refresh_funding = (cycle % 3 == 0)
            targets = tuple(dict.fromkeys((*self.symbols, *self.hot_symbols.keys())))
            await asyncio.gather(
                *(self._hydrate_public_context(s, full=False, refresh_funding=refresh_funding) for s in targets),
                return_exceptions=True,
            )


    def _seed_futures_cvd_from_closed_1m(self, symbol: str, *, as_of_ms: int) -> int:
        """Seed causal Futures CVD history from closed REST candles before WS deltas."""
        bars = self.store.candles(symbol, "1m", as_of_ms=as_of_ms, max_items=500,
                                  require_taker_buy_quote=True)
        if not bars:
            return 0
        cutoff = bars[-1].ts_ms + TIMEFRAME_MS["1m"]
        key = (BINANCE, symbol)
        if symbol in self._cvd_seed_cutoffs or cutoff < self._cvd_reseed_after.get(key, 0):
            return 0
        start = len(bars) - 1
        while start > 0 and bars[start].ts_ms - bars[start - 1].ts_ms == MINUTE_MS:
            start -= 1
        bars = bars[start:]
        pending = self._unseeded_trade_minutes.pop(symbol, {})
        live_delta = sum(delta for minute, delta in pending.items() if minute >= cutoff)
        self._cvd_seed_cutoffs[symbol] = cutoff
        self.store.reset_cvd(symbol, "futures_cvd")
        cumulative, written = self._append_futures_cvd_history(symbol, bars, as_of_ms)
        if written:
            self._futures_cvd[symbol] = cumulative + live_delta
            self._cvd_reseed_after.pop(key, None)
            if live_delta:
                self.store.append_flow(symbol, as_of_ms, spot_cvd=None,
                                       futures_cvd=self._futures_cvd[symbol], oi_usd=None)
        return written

    def _append_futures_cvd_history(self, symbol: str, bars: tuple[Candle, ...], as_of_ms: int) -> tuple[float, int]:
        cumulative = 0.0
        written = 0
        for candle in bars:
            if candle.quote_volume is None or candle.taker_buy_quote is None:
                continue
            delta = 2.0 * candle.taker_buy_quote - candle.quote_volume
            if not math.isfinite(delta):
                continue
            cumulative += delta
            close_ts_ms = candle.ts_ms + TIMEFRAME_MS["1m"]
            if close_ts_ms <= as_of_ms:
                self.store.append_flow(symbol, close_ts_ms, spot_cvd=None,
                                       futures_cvd=cumulative, oi_usd=None)
                written += 1
        return cumulative, written

    def _start_task(self, coroutine):
        task = asyncio.create_task(coroutine)
        self._tracked_tasks.add(task)

        def on_done(finished: asyncio.Task) -> None:
            self._tracked_tasks.discard(finished)
            if not finished.cancelled():
                try:
                    exc = finished.exception()
                except asyncio.CancelledError:
                    return
                if exc is not None:
                    logger.warning("Tracked background task failed (%s): %s", type(exc).__name__, exc)

        task.add_done_callback(on_done)
        return task

    async def stop(self) -> None:
        self._stop.set()
        tasks = tuple(self._tracked_tasks - {asyncio.current_task()})
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _watch(self, venue, kind, key, method, args, consume):
        delay = 1.0
        watch_timeout_s = 300.0 if kind == "liquidations" else 90.0
        while not self._stop.is_set():
            try:
                result = await asyncio.wait_for(method(*args), timeout=watch_timeout_s)
                self._stream_keys.add(key)
                stamp = now_ms()
                if kind == "trades":
                    self._record_stream_update(key, stamp)
                else:
                    self._stream_updates[key] = stamp
                self.received[venue, kind] += 1
                self._messages += 1
                consume(result)
                delay = 1.0
            except asyncio.CancelledError:
                self._stream_keys.discard(key)
                raise
            except TimeoutError:
                if kind == "liquidations":
                    # Quiet market without liquidations is normal; CCXT Pro keepAlive owns socket health.
                    continue
                self._stream_errors += 1
                self._reconnects += 1
                self._stream_keys.discard(key)
                logger.warning("CCXT %s %s failed (TimeoutError): no update in %.0fs", venue, kind, watch_timeout_s)
                await asyncio.sleep(delay * jitter_uniform(.85, 1.15))
                delay = min(30, delay * 2)
            except Exception as exc:
                self._stream_errors += 1
                self._reconnects += 1
                self._stream_keys.discard(key)
                logger.warning("CCXT %s %s failed (%s): %s", venue, kind, type(exc).__name__, str(exc)[:180])
                await asyncio.sleep(delay * jitter_uniform(.85, 1.15))
                delay = min(30, delay * 2)

    @property
    def queue_drops_total(self) -> int:
        return sum(self.queue_drops.values())

    @property
    def queue_drops_by_queue(self) -> dict:
        return dict(self.queue_drops)

    def _put_event(self, name: str, queue: asyncio.Queue, item: object) -> None:
        self.queue_drops[name] += put_drop_oldest(queue, item)

    def enqueue_phase_close(self, item: object) -> None:
        self.queue_drops["phase_closes"] += put_drop_oldest(
            self.phase_closes, item, on_drop=self.on_phase_close_dropped,
        )

    def _bingx_book_frame(self, symbol: str, stamp: int) -> dict:
        if symbol not in self._bingx_book_symbols:
            return {"status": "not_subscribed"}
        history = self._bingx_book_history.get(symbol)
        frame = None
        if history:
            for candidate in reversed(history):
                if candidate["ts_ms"] <= stamp:
                    frame = candidate
                    break
        if frame is None:
            frame = self._secondary_market.get(("bingx", symbol, "book"))
        if not isinstance(frame, dict):
            return {"status": "missing_book"}
        if not 0 <= stamp - int(frame["ts_ms"]) <= 15_000:
            return {"status": "stale_book"}
        if not frame["bids"] or not frame["asks"]:
            return {"status": "empty_side"}
        return frame

    def bingx_book_health(self, stamp: int) -> dict:
        statuses = Counter()
        for symbol in self.symbols:
            frame = self._bingx_book_frame(symbol, stamp)
            status = frame.get("status")
            if status is None:
                _, _, status = book_imbalance(frame["bids"], frame["asks"])
            statuses[status] += 1
        return {"core": len(self.symbols), "subscribed": len(self._bingx_book_symbols.intersection(self.symbols)),
                "canary_target": 3, "canary_subscribed": len(self._bingx_book_symbols),
                "healthy": statuses["ok"], "statuses": dict(statuses)}

    def diagnostic_market_inputs(self, symbol: str, stamp: int, *, include_trades: bool = True) -> tuple[dict, dict]:
        trades = ({venue: minutes.copy() for (venue, name), minutes in self._diagnostic_trade_minutes.items()
                   if name == symbol} if include_trades else {})
        books = {}
        primary = self.store.latest_book(symbol, as_of_ms=stamp)
        if primary is not None:
            books["binance"] = {"bids": primary.bids, "asks": primary.asks}
        books["bingx"] = self._bingx_book_frame(symbol, stamp)
        return trades, books

    def _accumulate_diagnostic_trade(self, key, stamp, value, signed):
        minute = stamp // MINUTE_MS * MINUTE_MS
        buckets = self._diagnostic_trade_minutes.setdefault(key, {})
        if minute not in buckets:
            cutoff = minute - 1440 * MINUTE_MS
            while buckets and next(iter(buckets)) < cutoff:
                del buckets[next(iter(buckets))]
        quote, delta = buckets.get(minute, (0.0, 0.0))
        buckets[minute] = quote + value, delta + signed

    def _picows_connected(self, key: str) -> None:
        self._stream_conn_counts[key] += 1
        self._stream_keys.add(key)

    def _picows_disconnected(self, key: str) -> None:
        if self._stream_conn_counts[key] > 0:
            self._stream_conn_counts[key] -= 1
        if self._stream_conn_counts[key] <= 0:
            self._stream_conn_counts.pop(key, None)
            self._stream_keys.discard(key)
            venue = "binance-spot" if key.startswith("binance-spot:") else BINANCE
            streams = self._spot_trade_streams if venue == "binance-spot" else self._futures_trade_streams
            self._agg_trade_waiting.update((venue, symbol) for symbol, shard in streams.items()
                                           if shard == key and (venue, symbol) in self._trade_cursors)

    def _picows_data_frame(self, key: str) -> None:
        self._record_stream_update(key, now_ms())

    def _on_picows_macro_kline(self, row: dict, _event_ms: int | None) -> None:
        self._messages += 1
        if row.get("x") is True:
            symbol, timeframe = row.get("s"), row.get("i")
            if symbol and timeframe in ("5m", "15m", "1h", "4h", "1d", "1w"):
                stamp = int(row["t"])
                width = TIMEFRAME_MS[timeframe]
                previous = self.store.latest_candle(symbol, timeframe, as_of_ms=stamp, require_taker_buy_quote=False)
                if previous is not None and stamp - previous.ts_ms > width:
                    self._queue_macro_gap(symbol, timeframe, previous.ts_ms + width, stamp)
            self._on_closed_candle(row)
        else:
            self._on_live_candle(row, direct=True)

    def _accept_agg_trade(self, venue: str, symbol: str, stamp: int, agg_id: int) -> bool:
        key = (venue, symbol)
        previous = self._agg_trade_ids.get(key)
        if previous is None and key in self._trade_cursors:
            # The ingest cursor survives planned rotations and can still detect a gap.
            previous = max(self._trade_cursors[key][1], default=None)
        if previous is not None and agg_id <= previous:
            return False
        if previous is not None and agg_id != previous + 1:
            # Mark a local discontinuity and schedule minute re-anchoring without wiping RAM CVD history.
            self._cvd_reseed_after[key] = (stamp // MINUTE_MS + 1) * MINUTE_MS
            self.minute_counts[f"agg_trade_gap:{venue}"] += 1
            previous_stamp = self._trade_cursors.get(key, (stamp, None))[0]
            buckets = self._diagnostic_trade_minutes.get(key, {})
            for minute in tuple(buckets):
                if minute >= previous_stamp // MINUTE_MS * MINUTE_MS:
                    del buckets[minute]
        self._agg_trade_ids[key] = agg_id
        self._agg_trade_waiting.discard(key)
        return True

    def _on_picows_futures_trade(
        self, shard_key: str, symbol: str, stamp: int, agg_id: int, price: float, qty: float, side: str,
    ) -> None:
        if self._futures_trade_streams.get(symbol) != shard_key:
            return
        self.trade_touches.observe(symbol, stamp, agg_id, price)
        if not self._accept_agg_trade(BINANCE, symbol, stamp, agg_id):
            return
        self._messages += 1
        self.received[BINANCE, "trades"] += 1
        self._stream_keys.add(shard_key)
        self._record_stream_update(shard_key, now_ms())
        self._ingest_trade(BINANCE, symbol, stamp, agg_id, price, qty, price * qty, side)

    def _on_picows_spot_trade(
        self, shard_key: str, symbol: str, stamp: int, agg_id: int, price: float, qty: float, side: str,
    ) -> None:
        if self._spot_trade_streams.get(symbol) != shard_key:
            return
        if not self._accept_agg_trade("binance-spot", symbol, stamp, agg_id):
            return
        self._messages += 1
        self.received["binance-spot", "trades"] += 1
        self._stream_keys.add(shard_key)
        self._record_stream_update(shard_key, now_ms())
        self._ingest_trade("binance-spot", symbol, stamp, agg_id, price, qty, price * qty, side)

    def _on_picows_depth20(
        self,
        symbol: str,
        stamp: int,
        bids: tuple[tuple[float, float], ...],
        asks: tuple[tuple[float, float], ...],
    ) -> None:
        if self._ingest_book(BINANCE, symbol, stamp or now_ms(), bids, asks):
            self._messages += 1
            self.received[BINANCE, "books"] += 1

    def _on_picows_force_order(self, msg: dict) -> None:
        # Binance shares this stream with COIN-M after the migration.
        if msg.get("st") == 2:
            return
        order = msg.get("o")
        if not isinstance(order, dict):
            return
        name = order.get("s")
        if not name or name not in self.symbols:
            return
        raw_side = order.get("S")
        if raw_side not in {"BUY", "SELL"}:
            return
        ap = number(order.get("ap"))
        if ap is None or ap <= 0:
            return
        price = ap
        # Prefer the last fill over the accumulated fill on partial executions.
        qty = number(order.get("l"))
        qty_source = "last_fill"
        if qty is None or qty <= 0:
            qty = number(order.get("z"))
            qty_source = "cumulative_fill"
        ts_val = order.get("T") or msg.get("E")
        if price is None or price <= 0 or qty is None or qty <= 0 or ts_val is None:
            return
        ts_ms = int(ts_val)
        dedupe_key = (name, ts_ms, raw_side, price, qty)
        if dedupe_key in self._force_order_seen:
            return
        if len(self._force_order_ring) == self._force_order_ring.maxlen:
            self._force_order_seen.discard(self._force_order_ring[0])
        self._force_order_ring.append(dedupe_key)
        self._force_order_seen.add(dedupe_key)
        self.store.append_liquidation(
            name, ts_ms=ts_ms, price=price, notional_usd=price * qty,
            side="long" if raw_side == "SELL" else "short", venue=BINANCE,
            price_kind="avg_fill", qty_source=qty_source,
        )
        self.received[BINANCE, "liquidation_events"] += 1
        self._messages += 1

    def _ingest_trade(
        self,
        venue: str,
        symbol: str,
        stamp: int,
        identity: object,
        price: float | None,
        amount: float | None,
        value: float | None,
        side: str,
    ) -> None:
        if value is None and price is not None and amount is not None:
            value = price * amount
        if not symbol or stamp is None or value is None or side not in {"buy", "sell"}:
            return
        if not math.isfinite(value):
            return
        key = venue, symbol
        if not self._stage_unique_trade(key, stamp, identity):
            return
        signed = value if side == "buy" else -value
        if value > 0 and stamp >= self._cvd_reseed_after.get(key, 0):
            self._accumulate_diagnostic_trade(key, stamp, value, signed)
        if venue not in {BINANCE, "binance-spot"}:
            return
        self._latest_ws_delay = max(0, now_ms() - stamp)
        if venue == BINANCE:
            self.last_binance_trade_ms = max(self.last_binance_trade_ms or 0, stamp)
            self._apply_binance_futures_cvd(symbol, stamp, signed)
        else:
            self._apply_binance_spot_cvd(symbol, stamp, signed, value)

    def _stage_unique_trade(self, key: tuple[str, str], stamp: int, identity: object) -> bool:
        last, seen = self._trade_cursors.get(key, (0, set()))
        if stamp < last or (stamp == last and identity in seen):
            return False
        if stamp > last:
            seen = set()
        seen.add(identity)
        self._trade_cursors[key] = (stamp, seen)
        return True

    def _apply_binance_futures_cvd(self, symbol: str, stamp: int, signed: float) -> None:
        cutoff = self._cvd_seed_cutoffs.get(symbol)
        if cutoff is not None and stamp < cutoff:
            return
        if cutoff is None:
            pending = self._unseeded_trade_minutes.setdefault(symbol, {})
            minute = stamp // 60_000 * 60_000
            pending[minute] = pending.get(minute, 0.0) + signed
            if len(pending) > 120:
                del pending[min(pending)]
            return
        self._futures_cvd[symbol] = self._futures_cvd.get(symbol, 0.0) + signed
        self._futures_cvd_trade_ts[symbol] = max(self._futures_cvd_trade_ts.get(symbol, 0), stamp)

    def _apply_binance_spot_cvd(self, symbol: str, stamp: int, signed: float, value: float) -> None:
        cutoff = self._spot_seed_cutoffs.get(symbol)
        if cutoff is not None and stamp < cutoff:
            return
        if cutoff is None:
            pending = self._unseeded_spot_minutes.setdefault(symbol, {})
            minute = stamp // 60_000 * 60_000
            delta, quote = pending.get(minute, (0., 0.))
            pending[minute] = delta + signed, quote + value
            if len(pending) > 120:
                del pending[min(pending)]
            return
        self._spot_cvd[symbol] = self._spot_cvd.get(symbol, 0.0) + signed
        self._spot_turnover[symbol] = self._spot_turnover.get(symbol, 0.0) + value
        self._spot_cvd_trade_ts[symbol] = max(self._spot_cvd_trade_ts.get(symbol, 0), stamp)

    def _trades(self, venue, rows, names):
        for row in rows:
            symbol = names.get(row.get("symbol"))
            stamp = row.get("timestamp")
            side, value = row.get("side"), number(row.get("cost"))
            price, amount = number(row.get("price")), number(row.get("amount"))
            identity = row.get("id") or (side, row.get("price"), row.get("amount"))
            if not symbol or stamp is None or side not in {"buy", "sell"}:
                continue
            self._ingest_trade(venue, symbol, stamp, identity, price, amount, value, side)

    def _ingest_book(
        self,
        venue: str,
        name: str,
        stamp: int,
        bids: tuple[tuple[float, float], ...],
        asks: tuple[tuple[float, float], ...],
    ) -> bool:
        key = venue, name
        current = time.monotonic()
        if current - self._last_book.get(key, 0) < 0.35:
            return False
        self._last_book[key] = current
        if venue == BINANCE:
            self.store.append_book(name, stamp, bids, asks)
        else:
            book_frame = {"ts_ms": stamp, "bids": bids, "asks": asks}
            self._secondary_market[venue, name, "book"] = book_frame
            if venue == "bingx":
                self._bingx_book_history.setdefault(name, deque(maxlen=32)).append(book_frame)
        return True

    def _book(self, venue, book, names):
        name = names.get(book.get("symbol"))
        if not name:
            return
        bids = tuple(map(tuple, book["bids"][:20]))
        asks = tuple(map(tuple, book["asks"][:20]))
        self._ingest_book(venue, name, book.get("timestamp") or now_ms(), bids, asks)

    def _on_global_tickers(self, rows: list[dict], received_ms: int) -> None:
        for row in rows:
            name, raw_stamp = row.get("s"), row.get("E")
            if (not name or raw_stamp is None or (name not in self.minute_symbols and name not in self.symbols and name not in self.hot_symbols)
                    or not accept_exchange_event(self._ticker_events, name, raw_stamp)):
                continue
            stamp = int(raw_stamp)
            self._global_ingest["ticker"] = (stamp, received_ms)
            quote = number(row.get("q"))
            if name in self.minute_symbols:
                self._minute_ticker_24h[name] = (stamp, quote, number(row.get("P")))
            if not name or (name not in self.symbols and name not in self.hot_symbols):
                continue
            price = number(row.get("c"))
            if price is not None:
                self._ticker_updates[name] = stamp
                old = self.store.latest_market(name) or (0, None, None, None, None)
                self.store.set_market_values(name, ts_ms=stamp, price=price,
                                             funding_rate=old[2], ls_global=old[3], top_ratio=old[4])

    def breakout_mark_index(self, symbol: str, as_of_ms: int) -> dict | None:
        item = self._mark_index.get(symbol)
        if item is None or not 0 <= as_of_ms - item[0] <= 15_000:
            return None
        stamp, mark, index = item
        return {"ts_ms": stamp, "mark": mark, "index": index}

    def _on_global_marks(self, rows: list[dict], received_ms: int) -> None:
        for row in rows:
            name, raw_stamp = row.get("s"), row.get("E")
            if (not name or raw_stamp is None or (name not in self.symbols and name not in self.hot_symbols)
                    or not accept_exchange_event(self._mark_events, name, raw_stamp)):
                continue
            stamp = int(raw_stamp)
            self._global_ingest["mark"] = (stamp, received_ms)
            funding = number(row.get("r"))
            mark, index = number(row.get("p")), number(row.get("i"))
            if mark is not None and index is not None and mark > 0 and index > 0:
                self._store_mark_basis(name, stamp, mark, index)
            if funding is not None:
                old = self.store.latest_market(name) or (0, None, None, None, None)
                self.store.set_market_values(
                    name, ts_ms=stamp,
                    price=None, update_last=False,
                    funding_rate=funding, ls_global=old[3], top_ratio=old[4],
                )

    def _store_mark_basis(self, name, stamp, mark, index):
        self._mark_index[name] = (stamp, mark, index)
        basis = (mark - index) / index
        history = self._mark_index_basis_history.get(name)
        if history is None:
            history = self._mark_index_basis_history[name] = deque(maxlen=26 * 60)
        if not history or stamp // 60_000 > history[-1][0] // 60_000:
            history.append((stamp, basis))
        self.store.set_flow_aux(name, ts_ms=stamp, mark_price=mark, basis_pct=basis * 100.0)

    def _liquidations(self, venue, rows, names):
        for event in self.transport.new_liquidations(venue, rows):
            name = names.get(event.instrument.symbol)
            if name:
                market = self.transport.instruments[BINANCE][name]
                price = event.price / event.instrument.multiplier * market.multiplier
                self.store.append_liquidation(name, ts_ms=event.ts_ms, price=price,
                                              notional_usd=event.notional_usd, side=event.side, venue=venue,
                                              price_kind=event.price_kind, qty_source=event.qty_source)
                self.received[venue, "liquidation_events"] += 1

    async def _poll_derivatives(self, venue, instruments, names):
        limit = asyncio.Semaphore(8)
        oi_retry_at: dict[str, float] = {}
        while not self._stop.is_set():
            cycle_start = time.monotonic()
            try:
                rates = await self.transport.rest(
                    venue, "fetch_funding_rates", weight=20 if venue == "hyperliquid" else 10,
                )
            except Exception as exc:
                rates = {}
                self._rest_errors += 1
                log_rest_failure(logger, venue, "funding", exc)
            rates_observed_at = now_ms()
            intervals = None
            bulk_oi = None
            skip_single_oi = venue == "hyperliquid"
            try:
                if venue == BINANCE:
                    intervals = await self.transport.rest(venue, "fetch_funding_intervals")
                if venue == "okx":
                    bulk_oi = await self.transport.rest(
                        venue, "fetch_open_interests", [i.symbol for i in instruments], weight=20)
                    if not isinstance(bulk_oi, dict):
                        raise ValueError("invalid batch OI response")
            except Exception as exc:
                self._rest_errors += 1
                log_rest_failure(logger, venue, "derivatives metadata", exc)
                bulk_oi = None
                skip_single_oi = venue in {"okx", "hyperliquid"} and not batch_oi_allows_fallback(exc)
            async def fetch_oi(instrument):
                async with limit:
                    try:
                        return await self._live_alert_oi(instrument.native_id, interactive=False)
                    except Exception as exc:
                        return exc

            live_oi = {}
            if venue == BINANCE:
                points = await asyncio.gather(*(fetch_oi(i) for i in instruments))
                live_oi = dict(zip(instruments, points))
                self.binance_oi_cycle_ms = round((time.monotonic() - cycle_start) * 1000)

            async def publish(instrument):
                name = names[instrument.symbol]
                try:
                    rate = rates.get(instrument.symbol) or {}
                    hours = funding_hours(rate, venue=venue)
                    if venue == BINANCE and hours is None and intervals is not None:
                        hours = funding_hours(intervals.get(instrument.symbol, {}))
                        if hours is None and instrument.symbol not in intervals:
                            hours = 8.0
                    next_funding = next_funding_time(rate, venue=venue)
                    funding_rate = number(rate.get("fundingRate"))
                    if funding_rate is not None:
                        # Funding has its own clock, including when the OI endpoint fails.
                        self._derivative_funding[instrument] = DerivativePoint(
                            rates_observed_at, None, funding_rate, hours, rates_observed_at,
                            int(next_funding) if next_funding else None,
                        )
                        self.received[venue, "funding"] += 1
                        if venue == BINANCE:
                            old = self.store.latest_market(name) or (0, None, None, None, None)
                            self.store.set_market_values(
                                name, ts_ms=now_ms(), price=None, update_last=False,
                                funding_rate=funding_rate, ls_global=old[3], top_ratio=old[4],
                            )
                    if venue == "bybit":
                        # The ticker reports current OI. The single OI endpoint is historical.
                        raw = rate.get("info") or {}
                        row = {"openInterestValue": raw.get("openInterestValue"),
                               "openInterestAmount": raw.get("openInterest"),
                               "timestamp": rate.get("timestamp") or rates_observed_at}
                    elif venue == "hyperliquid":
                        row = {"openInterestAmount": (rate.get("info") or {}).get("openInterest"),
                               "timestamp": rates_observed_at}
                    elif venue == BINANCE:
                        point = live_oi[instrument]
                        if isinstance(point, Exception):
                            raise point
                        stamp, qty = point
                        row = {"openInterestAmount": qty, "timestamp": stamp}
                    elif bulk_oi is not None:
                        row = bulk_oi.get(instrument.symbol) or {}
                    elif skip_single_oi or oi_retry_at.get(instrument.symbol, 0) > time.monotonic():
                        return
                    else:
                        try:
                            row = await self.transport.rest(venue, "fetch_open_interest", instrument.symbol)
                        except Exception as exc:
                            if venue == "bingx" and any(code in str(exc) for code in ("109418", "109415")):
                                oi_retry_at[instrument.symbol] = time.monotonic() + 3600
                            raise
                        oi_retry_at.pop(instrument.symbol, None)

                    oi = number(row.get("openInterestValue"))
                    amount = number(row.get("openInterestAmount"))
                    if oi is None and amount is not None and (mark := number(rate.get("markPrice"))) is not None:
                        oi = amount * float(instrument.contract_size or 1.0) * mark
                    stamp = row.get("timestamp") or now_ms()
                    if oi is not None:
                        self.transport.record_derivative(instrument, DerivativePoint(stamp, oi))
                        self.received[venue, "oi"] += 1
                    if venue == BINANCE:
                        self._append_binance_oi_qty(name, stamp, amount)
                        if oi is not None:
                            self.store.append_flow(name, stamp, spot_cvd=None, futures_cvd=None, oi_binance_usd=oi)
                            self.store.append_oi(name, stamp, oi)
                except Exception as exc:
                    self._rest_errors += 1
                    log_rest_failure(logger, venue, f"OI {instrument.native_id}", exc)
                finally:
                    self._publish_derivatives(name, instrument.asset)

            async def bounded_publish(instrument):
                async with limit:
                    await publish(instrument)

            await asyncio.gather(*(bounded_publish(i) for i in instruments))
            if venue == BINANCE:
                for symbol in self.symbols:
                    stamp = now_ms()
                    deriv = self.store.derivatives(symbol, as_of_ms=stamp)
                    agg_oi = deriv.get("oi_usd") if deriv else None
                    if agg_oi is not None:
                        self.store.append_flow(
                            symbol, stamp, spot_cvd=None, futures_cvd=None,
                            oi_agg_usd=agg_oi, oi_venues_mask=deriv.get("oi_venues_mask", 0),
                        )
            await asyncio.sleep(max(0, 60 * jitter_uniform(.85, 1.15) - (time.monotonic() - cycle_start)))

    def _publish_derivatives(self, symbol, asset):
        now = now_ms()
        baseline = now - 86_400_000
        current = {}
        previous = {}
        for instrument in self.transport.by_asset[asset]:
            key = instrument.venue
            if key in current:
                continue
            self._collect_derivative_sample(instrument, now, baseline, current, previous)
        oi, change, funding = aggregate_derivatives(
            current, previous, now_ms=now, max_age_ms=300_000, previous_as_of_ms=baseline)
        fresh = {key: point for key, point in current.items()
                 if 0 <= now - point.ts_ms <= 300_000 and point.oi_usd is not None and point.oi_usd > 0}
        funding_venues = [key for key, point in fresh.items()
                          if point.funding_hours and point.funding_rate is not None]
        data = {
            "as_of_ms": now,
            "oi_venues": sorted(fresh), "oi_venues_mask": venues_mask(sorted(fresh)),
            "funding_venues": sorted(funding_venues),
            "oi_usd": oi, "oi_change_24h_pct": change, "funding_8h": funding,
            "venues": {key: {"ts_ms": point.ts_ms, "oi_usd": point.oi_usd, "oi_qty": point.oi_qty,
                             "funding": point.funding_rate, "funding_hours": point.funding_hours,
                             "funding_observed_at_ms": point.funding_observed_at_ms,
                             "next_funding_ms": point.next_funding_ms}
                       for key, point in current.items()},
        }
        self.store.set_derivatives(symbol, {**data, **funding_provenance(data, as_of_ms=now)})

    def _collect_derivative_sample(self, instrument, now, baseline, current, previous) -> None:
        key = instrument.venue
        series = self.transport.oi_samples.get(instrument)
        rate = self._derivative_funding.get(instrument)
        if rate is not None and not 0 <= now - rate.ts_ms <= 300_000:
            rate = None
        if series:
            current[key] = series[-1] if rate is None else replace(
                rate, ts_ms=series[-1].ts_ms, oi_usd=series[-1].oi_usd,
            )
            for point in reversed(series):
                if point.ts_ms <= baseline:
                    previous[key] = point
                    break
        elif rate is not None:
            current[key] = rate

    async def _recover_trade_cvd(self) -> None:
        limit = asyncio.Semaphore(4)

        while not self._stop.is_set():
            stamp = now_ms()
            spot_jobs = []
            for (venue, symbol), cutoff in tuple(self._cvd_reseed_after.items()):
                if symbol not in self.symbols:
                    self._cvd_reseed_after.pop((venue, symbol), None)
                elif stamp >= cutoff:
                    if venue == BINANCE:
                        self._seed_futures_cvd_from_closed_1m(symbol, as_of_ms=stamp)
                    elif len(spot_jobs) < 12 and (code := self.spot_market_symbols.get(symbol)):
                        spot_jobs.append(self._recover_spot_trade_cvd(symbol, code, stamp, cutoff, limit))
            if spot_jobs:
                await asyncio.gather(*spot_jobs)
            await asyncio.sleep(2.0)

    async def _recover_spot_trade_cvd(self, symbol: str, code: str, stamp: int, cutoff: int, limit: asyncio.Semaphore) -> None:
        async with limit:
            await self._seed_spot_cvd_from_1m(symbol, code, as_of_ms=stamp)
        key = ("binance-spot", symbol)
        if self._cvd_reseed_after.get(key) == cutoff:
            # Failed requests go to the back so one failing symbol cannot starve the rest.
            self._cvd_reseed_after.pop(key)
            self._cvd_reseed_after[key] = cutoff

    async def _supervise_flow(self) -> None:
        while not self._stop.is_set():
            try:
                await self._flush_flow()
            except Exception:
                logger.exception("Flow sampler failed; retrying")
                await asyncio.sleep(2)

    async def _flush_flow(self):
        while not self._stop.is_set():
            for idx, symbol in enumerate(self.symbols, start=1):
                self._append_live_flow_sample(symbol)
                if idx % 18 == 0:
                    await asyncio.sleep(0)
            await asyncio.sleep(1)

    def _append_live_flow_sample(self, symbol: str) -> None:
        futures_cvd = self._futures_cvd.get(symbol) if symbol in self._cvd_seed_cutoffs else None
        stamp = now_ms()
        if stamp % 60_000 == 0:
            stamp += 1
        spot_cvd = self._spot_cvd.get(symbol)
        futures_live = self._trade_stream_live(BINANCE, symbol, stamp)
        spot_live = self.spot_feed_live(symbol, stamp)
        self.store.set_flow_cvd_freshness(symbol, spot_live=spot_live, futures_live=futures_live)
        if not futures_live:
            futures_cvd = None
        if not spot_live:
            spot_cvd = None
        else:
            self.store.set_flow_aux(
                symbol, ts_ms=stamp, spot_quote_volume=self._spot_turnover.get(symbol, 0.0),
            )
        self.store.append_flow(symbol, stamp, spot_cvd=spot_cvd,
                               futures_cvd=futures_cvd, oi_usd=None)
        if spot_cvd is not None:
            self._spot_flow.setdefault(symbol, deque(maxlen=1800)).append(
                (stamp, spot_cvd, self._spot_turnover.get(symbol, 0.0)))

    async def run(self, *, duration_s=None, rotation_interval_s: float = CORE_ROTATION_SECONDS):
        if rotation_interval_s <= 0:
            raise ValueError("rotation_interval_s must be positive")
        await self._sync_binance_clock()
        self._started = time.monotonic()
        deadline = self._started + duration_s if duration_s is not None else math.inf
        rotate_at = self._started + rotation_interval_s
        flow = self._start_task(self._supervise_flow())
        recovery = self._start_task(self._recover_trade_cvd())
        gaps = self._start_task(self._gap_recovery_loop())
        try:
            await self._run_market_subscriptions(deadline, rotate_at, rotation_interval_s)
        finally:
            flow.cancel()
            recovery.cancel()
            gaps.cancel()
            await asyncio.gather(flow, recovery, gaps, return_exceptions=True)
            await self._retire_trade_shards(tuple(self._trade_shards))
            self._futures_trade_streams.clear()
            self._spot_trade_streams.clear()

    async def _run_market_subscriptions(self, deadline, rotate_at, rotation_interval_s):
        added = ()
        await self._reconcile_trade_shards()
        while not self._stop.is_set() and time.monotonic() < deadline:
            current = (self.symbols, frozenset(self.minute_symbols), self.spot_market_symbols.copy())
            refresh = self._start_task(self._rotate_universe(rotate_at, current, rotation_interval_s))
            self.transport.catalog_updated.clear()
            streams = self._start_task(self._run_subscriptions(added))
            catalog = self._start_task(self.transport.catalog_updated.wait())
            try:
                done, _ = await asyncio.wait((streams, refresh, catalog), return_when=asyncio.FIRST_COMPLETED,
                                             timeout=max(0, deadline - time.monotonic()) if math.isfinite(deadline) else None)
                if streams in done:
                    streams.result()
                if refresh in done:
                    added = refresh.result()
                    rotate_at = time.monotonic() + rotation_interval_s
                elif catalog in done:
                    added = ()
                else:
                    return
            finally:
                for task in (refresh, streams, catalog):
                    task.cancel()
                await asyncio.gather(refresh, streams, catalog, return_exceptions=True)
            await self._reconcile_trade_shards()
            clients = (*self.transport.clients.values(), await self.transport.binance_spot())
            try:
                async with asyncio.timeout(10.0):
                    await asyncio.gather(*(client.close_ws_clients() for client in clients), return_exceptions=True)
            except TimeoutError:
                logger.warning("Timed out closing CCXT WS clients during rotation")
            for client in clients:
                client.orderbooks.clear()
            retained = set(self.symbols) | self.hot_symbols.keys() | self.minute_symbols.keys()
            self._derivative_funding.clear()
            self._direct_live_candles.clear()
            for cache in (
                self._spot_flow, self._binance_oi_qty, self._ls_ratio_history, self._premium_index_history, self._mark_index_basis_history,
                self._funding_history, self._bingx_book_history,
                self._public_context_at, self._mark_index, self._ticker_updates, self._ticker_events, self._mark_events,
            ):
                for symbol in cache.keys() - retained:
                    cache.pop(symbol, None)
            for symbol in self._alert_oi_locks.keys() - retained:
                if not self._alert_oi_locks[symbol].locked() and symbol not in self._alert_oi_tasks:
                    self._alert_oi_locks.pop(symbol)
            for cache in (self._diagnostic_trade_minutes, self._trade_cursors, self._secondary_market):
                for key in tuple(cache):
                    if key[1] not in retained:
                        cache.pop(key, None)
            for cache in (self._live_candles, self._direct_live_candles, self._live_bucket_aggs):
                for key in tuple(cache):
                    if key[0] not in retained:
                        cache.pop(key, None)
            self._stream_keys.intersection_update(self._trade_shards)
            for cache in (self._stream_conn_counts, self._stream_updates):
                for key in cache.keys() - self._trade_shards.keys():
                    cache.pop(key)
            self._last_book.clear()
            self._bingx_book_symbols.clear()

    def _reset_cvd_seed(self, symbol: str, *, venue: str | None = None) -> None:
        for channel in (BINANCE, "binance-spot") if venue is None else (venue,):
            if channel == BINANCE:
                caches = (self._cvd_seed_cutoffs, self._futures_cvd, self._unseeded_trade_minutes,
                          self._futures_cvd_trade_ts)
                field = "futures_cvd"
            else:
                caches = (self._spot_seed_cutoffs, self._spot_cvd, self._unseeded_spot_minutes,
                          self._spot_turnover, self._spot_flow, self._spot_cvd_trade_ts)
                field = "spot_cvd"
            for cache in caches:
                cache.pop(symbol, None)
            key = channel, symbol
            self._trade_cursors.pop(key, None)
            self._agg_trade_ids.pop(key, None)
            self._agg_trade_waiting.discard(key)
            self._cvd_reseed_after.pop(key, None)
            self._diagnostic_trade_minutes.pop(key, None)
            self.store.reset_cvd(symbol, field)

    async def _retire_trade_shards(self, keys) -> None:
        retired = [self._trade_shards.pop(key) for key in keys]
        for _, stream, task in retired:
            stream.stop()
            task.cancel()
        await asyncio.gather(*(task for _, _, task in retired), return_exceptions=True)
        for key, (_, stream, _) in zip(keys, retired, strict=True):
            self._scheduled_stream_keys.discard(key)
            self._stream_keys.discard(key)
            self._stream_conn_counts.pop(key, None)
            self._stream_updates.pop(key, None)
            self._direct_reconnects += stream.errors
            self._direct_errors += stream.errors + stream.message_errors
            self._direct_decode_errors += stream.decode_errors

    async def _reconcile_trade_shards(self) -> None:
        spot_codes = self.spot_market_symbols.copy()
        spot = await self.transport.binance_spot() if spot_codes else None
        spot_symbols = ({symbol: str(spot.market(code)["id"]).upper()
                         for symbol, code in spot_codes.items()} if spot is not None else {})
        for venue, prefix, desired, routes in (
            (BINANCE, "binanceusdm:hot", {symbol: symbol for symbol in self.symbols}, self._futures_trade_streams),
            ("binance-spot", "binance-spot:trades", spot_symbols, self._spot_trade_streams),
        ):
            previous = {key: members for key, (members, _, _) in self._trade_shards.items()
                        if key.startswith(prefix + ":")}
            planned = assign_trade_shards(previous, desired, prefix)
            changed = tuple(key for key, members in previous.items() if members != planned.get(key))
            retired = tuple(key for key in changed if key not in planned)
            await self._retire_trade_shards(retired)
            for key in changed:
                for symbol, instrument in previous[key].items():
                    if desired.get(symbol) != instrument:
                        routes.pop(symbol, None)
                        self._reset_cvd_seed(symbol, venue=venue)
            if venue == "binance-spot":
                self._spot_trade_codes = spot_codes
            started = 0
            for key, members in planned.items():
                if key in self._trade_shards:
                    if key in changed:
                        old, stream, task = self._trade_shards[key]
                        for symbol, instrument in members.items():
                            routes[symbol] = key
                            if old.get(symbol) != instrument and (venue, symbol) in self._trade_cursors:
                                self._agg_trade_waiting.add((venue, symbol))
                        stream.update_trade_members(key, members)
                        self._trade_shards[key] = members, stream, task
                    continue
                options = {
                    "shard_keys": (key,),
                    "on_connected": self._picows_connected, "on_disconnected": self._picows_disconnected,
                    "on_data_frame": self._picows_data_frame, "chunk_size": TRADE_SHARD_SIZE,
                }
                stream: BinanceFuturesHotStream | BinanceSpotTradesStream
                if venue == BINANCE:
                    stream = BinanceFuturesHotStream(tuple(members), on_agg_trade=self._on_picows_futures_trade,
                                                     **options)
                else:
                    stream = BinanceSpotTradesStream({spot_id: symbol for symbol, spot_id in members.items()},
                                                     on_agg_trade=self._on_picows_spot_trade, **options)
                self._agg_trade_waiting.update((venue, symbol) for symbol in members
                                               if (venue, symbol) in self._trade_cursors)
                routes.update((symbol, key) for symbol in members)
                self._scheduled_stream_keys.add(key)
                stream.update_trade_members(key, members)
                self._trade_shards[key] = members, stream, self._start_task(stream.run())
                started += 1
            logger.info("Binance aggTrade shards venue=%s sizes=%s reused=%d started=%d retired=%d",
                        venue, tuple(len(members) for members in planned.values()),
                        len(planned) - started, started, len(retired))


    async def _maintain_secondary_ws(self) -> None:
        last_dns_clear = time.monotonic()
        last_catalog_reload = time.monotonic()
        while not self._stop.is_set():
            await asyncio.sleep(30.0)
            now_mono = time.monotonic()
            if now_mono - last_dns_clear >= 1800.0:
                self.transport.clear_dns_caches()
                last_dns_clear = now_mono
            if now_mono - last_catalog_reload >= 4 * 3600.0:
                await self.transport.reload_secondary_catalogs()
                last_catalog_reload = now_mono

    async def _run_bingx_generation(self, client, specs, spawn) -> None:
        generation = 0
        while not self._stop.is_set():
            generation += 1
            started = time.monotonic()
            jobs = [spawn("bingx", key, *spec) for key, spec in specs]
            try:
                while not self._stop.is_set():
                    done, _ = await asyncio.wait(jobs, timeout=30, return_when=asyncio.FIRST_COMPLETED)
                    current = time.monotonic()
                    stale = sorted(
                        symbol for symbol in self._bingx_book_symbols
                        if current - max(started, self._last_book.get(("bingx", symbol), 0.0)) > 60
                    )
                    if done or stale:
                        logger.warning("Recycling BingX WS generation=%d stopped=%d stale_books=%s",
                                       generation, len(done), ",".join(stale))
                        break
            finally:
                for job in jobs:
                    job.cancel()
                await asyncio.gather(*jobs, return_exceptions=True)
                try:
                    async with asyncio.timeout(10):
                        await client.close_ws_clients()
                except Exception as exc:
                    logger.warning("BingX WS close failed: %s", type(exc).__name__)
                    client.clients.clear()
                client.orderbooks.clear()
                for symbol in self._bingx_book_symbols:
                    self._last_book.pop(("bingx", symbol), None)
                    self._bingx_book_history.pop(symbol, None)
                    self._secondary_market.pop(("bingx", symbol, "book"), None)
            if time.monotonic() - started < 5:
                await asyncio.sleep(5)

    async def _run_radar_minutes(self) -> None:
        chunk_size = 180
        while not self._stop.is_set():
            self._minute_catalog_changed.clear()
            radar = sorted(self.minute_symbols.keys() - set(self.symbols))
            stream = BinanceMinuteFirehose(
                radar,
                on_kline=self._on_firehose_kline,
                on_connected=self._picows_connected,
                on_disconnected=self._picows_disconnected,
                on_data_frame=self._picows_data_frame,
                chunk_size=chunk_size,
                shard_keys=tuple(f"binanceusdm:minute:radar:{index}"
                                 for index in range(math.ceil(len(radar) / chunk_size))),
            )
            self._radar_stream = stream
            self._scheduled_stream_keys.update(stream.shard_keys)
            stream_task = self._start_task(stream.run())
            warmup = self._start_task(self._warm_minute_history(radar))
            changed = self._start_task(self._minute_catalog_changed.wait())
            try:
                done, _ = await asyncio.wait((stream_task, changed), return_when=asyncio.FIRST_COMPLETED)
                if stream_task in done:
                    stream_task.result()
            finally:
                stream.stop()
                for task in (stream_task, warmup, changed):
                    task.cancel()
                await asyncio.gather(stream_task, warmup, changed, return_exceptions=True)
                self._scheduled_stream_keys.difference_update(stream.shard_keys)
                for key in stream.shard_keys:
                    self._stream_updates.pop(key, None)
                self._direct_reconnects += stream.errors
                self._direct_errors += stream.errors + stream.message_errors
                self._direct_decode_errors += stream.decode_errors
                self._radar_stream = None

    async def _run_subscriptions(self, added):
        self._minute_analytics_task = self._start_task(self._minute_analytics_worker())
        jobs = [
            self._start_task(self._refresh_binance_clock()),
            self._start_task(self._maintain_secondary_ws()),
            self._minute_analytics_task,
        ]
        if added:
            jobs.append(self._start_task(self.prime_history(symbols=added)))

        bingx_specs = []
        next_key = 0

        def spawn(venue, key, kind, method, args, consume):
            self._scheduled_stream_keys.add(key)

            async def run_stream():
                try:
                    await self._watch(venue, kind, key, method, args, consume)
                finally:
                    self._scheduled_stream_keys.discard(key)
                    self._stream_keys.discard(key)
                    self._stream_updates.pop(key, None)

            return self._start_task(run_stream())

        def start(venue, kind, method, args, consume):
            nonlocal next_key
            next_key += 1
            key = f"{venue}:{kind}:{next_key}"
            spec = (kind, method, args, consume)
            if venue == "bingx":
                bingx_specs.append((key, spec))
            else:
                jobs.append(spawn(venue, key, *spec))

        binance = self.transport.clients[BINANCE]
        binance.on_closed_candle = self._on_closed_candle
        binance.on_live_candle = self._on_live_candle
        refs = {self.transport.instruments[BINANCE][s].asset: s for s in reversed(self.symbols)}
        direct_keys: list[str] = []
        try:
            for venue, client in self.transport.clients.items():
                instruments = []
                for asset, ref in refs.items():
                    rows = [i for i in self.transport.by_asset[asset] if i.venue == venue]
                    if venue == BINANCE:
                        rows = [self.transport.instruments[BINANCE][ref]]
                    if len(rows) == 1:
                        instruments.append(rows[0])
                if venue == BINANCE:
                    instruments = [self.transport.instruments[BINANCE][symbol] for symbol in self.symbols]
                    names = {i.symbol: i.native_id for i in instruments}
                else:
                    names = {i.symbol: refs[i.asset] for i in instruments}
                symbols = list(names)
                if not symbols:
                    continue
                jobs.append(self._start_task(self._poll_derivatives(venue, instruments, names)))
                if venue != BINANCE:
                    if venue == "okx" and client.has.get("watchLiquidationsForSymbols"):
                        client.on_liquidation_frame = lambda rows, n=names: self._liquidations("okx", rows, n)
                        start(venue, "liquidations", client.watch_liquidations_for_symbols, (None,), lambda _: None)
                    elif venue == "bybit" and client.has.get("watchLiquidations"):
                        by_core = {ref: market for market, ref in names.items()}
                        priority = dict.fromkeys((*BYBIT_LIQUIDATION_PRIORITY, *self.symbols))
                        selected = [by_core[ref] for ref in priority if ref in by_core][:12]
                        selected_names = {market: names[market] for market in selected}
                        client.on_liquidation_frame = lambda rows, n=selected_names: self._liquidations("bybit", rows, n)
                        logger.info("WS Bybit allLiquidation symbols=%d", len(selected))
                        for market in selected:
                            start(venue, "liquidations", client.watch_liquidations,
                                  (market, None, None, {"method": "allLiquidation"}), lambda _: None)
                    elif client.has.get("watchLiquidationsForSymbols"):
                        chunks = _symbol_chunks(symbols, 25)
                        logger.info("WS batched watch_liquidations_for_symbols venue=%s chunks=%d symbols=%d",
                                    venue, len(chunks), len(symbols))
                        for chunk in chunks:
                            start(venue, "liquidations", client.watch_liquidations_for_symbols, (chunk,),
                                  lambda rows, v=venue, n=names: self._liquidations(v, rows, n))
                    # Canary subscriptions bound the cost of secondary CCXT Pro feeds; prioritize anchors.
                    anchor_rank = {"BTCUSDT": 0, "ETHUSDT": 1, "SOLUSDT": 2}
                    ordered_syms = sorted(
                        symbols,
                        key=lambda s, rank=anchor_rank, symbol_names=names: rank.get(symbol_names[s], 3),
                    )
                    canary_syms = ordered_syms[:3]
                    if client.has.get("watchTickers") and canary_syms:
                        logger.info("WS canary watch_tickers venue=%s symbols=%d", venue, len(canary_syms))
                        def put_tickers(rows, v=venue, n=names):
                            if isinstance(rows, dict):
                                if "symbol" in rows:
                                    sym = rows.get("symbol")
                                    if sym in n:
                                        self._secondary_market[v, n[sym], "ticker"] = rows
                                else:
                                    for sym, item in rows.items():
                                        if sym in n:
                                            self._secondary_market[v, n[sym], "ticker"] = item
                        start(venue, "ticker", client.watch_tickers, (canary_syms,), put_tickers)
                    self._start_secondary(start, venue, client, canary_syms, names)
            if bingx_specs:
                jobs.append(self._start_task(self._run_bingx_generation(
                    self.transport.clients["bingx"], bingx_specs, spawn,
                )))
            firehose = BinanceMinuteFirehose(
                self.symbols,
                on_kline=self._on_firehose_kline,
                on_connected=self._picows_connected,
                on_disconnected=self._picows_disconnected,
                on_data_frame=self._picows_data_frame,
                chunk_size=180,
            )
            global_stream = BinanceGlobalStream(
                on_mark_prices=self._on_global_marks,
                on_tickers=self._on_global_tickers,
                on_force_order=self._on_picows_force_order,
                on_connected=self._picows_connected,
                on_disconnected=self._picows_disconnected,
                on_data_frame=self._picows_data_frame,
            )
            for stream in (firehose, global_stream):
                self._scheduled_stream_keys.update(stream.shard_keys)
                direct_keys.extend(stream.shard_keys)
            futures_depth = BinanceFuturesDepthStream(
                self.symbols,
                on_depth20=self._on_picows_depth20,
                on_connected=lambda k: self._picows_connected(k),
                on_disconnected=self._picows_disconnected,
                on_data_frame=lambda k: self._picows_data_frame(k),
                chunk_size=180,
            )
            for key in futures_depth.shard_keys:
                self._scheduled_stream_keys.add(key)
                direct_keys.append(key)

            macro_klines = BinanceMacroKlinesStream(
                self.symbols,
                on_kline=self._on_picows_macro_kline,
                on_connected=lambda k: self._picows_connected(k),
                on_disconnected=self._picows_disconnected,
                on_data_frame=self._picows_data_frame,
                chunk_size=30,
            )
            for key in macro_klines.shard_keys:
                self._scheduled_stream_keys.add(key)
                direct_keys.append(key)

            self._direct_streams = (firehose, global_stream, futures_depth, macro_klines)
            jobs.extend(self._start_task(run()) for run in (
                firehose.run,
                global_stream.run,
                futures_depth.run,
                macro_klines.run,
                self._hot_refresh_loop,
                self._refresh_public_context,
                self._refresh_hyperliquid_public_info,
                self._run_radar_minutes,
            ))
            await self._stop.wait()
        finally:
            for key in direct_keys:
                self._scheduled_stream_keys.discard(key)
            for stream in self._direct_streams:
                stream.stop()
                self._direct_reconnects += stream.errors
                self._direct_errors += stream.errors + stream.message_errors
                self._direct_decode_errors += stream.decode_errors
            self._direct_streams = ()
            binance.on_closed_candle = None
            binance.on_live_candle = None
            for venue in ("okx", "bybit"):
                if (client := self.transport.clients.get(venue)) is not None:
                    client.on_liquidation_frame = None
            for job in jobs:
                job.cancel()
            await asyncio.gather(*jobs, return_exceptions=True)

    def _start_secondary(self, start, venue, client, symbols, names):
        if venue == "bingx":
            self._bingx_book_symbols.update(names[s] for s in symbols if s in names)

        def put(symbol, kind, data):
            if symbol in names:
                self._secondary_market[venue, names[symbol], kind] = data

        if client.has.get("watchOrderBookForSymbols"):
            logger.info("WS batched watch_order_book_for_symbols venue=%s symbols=%d", venue, len(symbols))
            for chunk in _symbol_chunks(symbols, 25):
                start(venue, "books", client.watch_order_book_for_symbols, (chunk,),
                      lambda book: self._book(venue, book, names))
        if client.has.get("watchTradesForSymbols"):
            def put_trades(rows):
                self._trades(venue, rows, names)
                for row in rows:
                    put(row.get("symbol"), "trades", row)
            for chunk in _symbol_chunks(symbols, 25):
                start(venue, "trades", client.watch_trades_for_symbols, (chunk,), put_trades)
        if client.has.get("watchOHLCVForSymbols"):
            def put_candles(rows):
                for symbol, candles in rows.items():
                    put(symbol, "candles", candles)
            for chunk in _symbol_chunks(symbols, 25):
                start(venue, "candles", client.watch_ohlcv_for_symbols,
                      ([[symbol, "1m"] for symbol in chunk],), put_candles)
        def put_single_trades(rows, symbol):
            self._trades(venue, rows, names)
            if rows:
                put(symbol, "trades", rows[-1])

        use_batched_tickers = bool(client.has.get("watchTickers"))
        for symbol in symbols:
            if not client.has.get("watchOrderBookForSymbols"):
                start(venue, "books", client.watch_order_book, (symbol,),
                      lambda book: self._book(venue, book, names))
            if not client.has.get("watchTradesForSymbols"):
                start(venue, "trades", client.watch_trades, (symbol,),
                      lambda rows, sym=symbol: put_single_trades(rows, sym))
            if not client.has.get("watchOHLCVForSymbols"):
                start(venue, "candles", client.watch_ohlcv, (symbol, "1m"),
                      lambda rows, sym=symbol: put(sym, "candles", rows))
            if not use_batched_tickers:
                start(venue, "ticker", client.watch_ticker, (symbol,),
                      lambda row, sym=symbol: put(sym, "ticker", row))


def funding_hours(rate, *, venue=None):
    info = rate.get("info") or {}
    if venue == "bybit" and (hours := number(info.get("fundingIntervalHour"))) is not None and hours > 0:
        return hours
    value = rate.get("interval")
    if isinstance(value, str) and value.endswith("h"):
        return number(value[:-1])
    return number(info.get("fundingIntervalHours"))


def next_funding_time(rate, *, venue):
    return (number((rate.get("info") or {}).get("nextFundingTime"))
            or number(rate.get("nextFundingTimestamp"))
            or (number(rate.get("fundingTimestamp")) if venue == "hyperliquid" else None))
