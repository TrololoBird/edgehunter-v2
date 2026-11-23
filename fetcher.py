from security import safe_urlopen
import asyncio
import bisect
import gc
import logging
import math
import errors
import time
import zlib
import json
import os
from collections import deque
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Tuple

import ccxt.async_support as ccxt
import numpy as np
import polars as pl

from config import CONFIG
from raw_event_log import RawEventLog
from data_quality import quality
from depth import DepthBook
from strategies import confirm
from flow import SPOT_VENUES, Footprint, FlowStore, Sweep, SweepTracker, WhaleBook, absorption_in, minute_atr_15m
from indicators import RAW_SCHEMA, TIMEFRAME_MS, empty_raw_frame, merge_live_candle, seasonal_factors
from ratelimit import RATE_LIMIT_ERRORS, BanState, RestGate
from symbols import SymbolMap, VenueMarket, split_base
from netstate import NETWORK
from venues import BinanceStream, VENUE_MARKETS, VENUE_STREAMS, venue_market_rows

logger = logging.getLogger(__name__)

MARKETS = ('spot', 'futures')
MINUTE_MS = 60_000


def oi_change(samples, now_ms: int, minutes: int) -> Optional[float]:
    """Return a fresh OI change over the requested window, or None across a data gap."""
    if not samples:
        return None
    target = now_ms - minutes * MINUTE_MS
    old = [(ts, value) for ts, value in samples if ts <= target]
    if (not old or not old[-1][1] or target - old[-1][0] > 3 * MINUTE_MS
            or now_ms - samples[-1][0] > 3 * MINUTE_MS):
        return None
    return samples[-1][1] / old[-1][1] - 1


def normalize_binance_liquidation(order: dict) -> Optional[Tuple[int, float, float, int]]:
    """Return (exchange_ms, avg_execution_price, executed_notional, side_liquidated) for filled force orders only."""
    if not isinstance(order, dict) or order.get('X') != 'FILLED':
        return None
    try:
        event_ms = int(order['T'])
        price = float(order['ap'])
        executed = float(order['z'])
        side = 1 if order['S'] == 'SELL' else -1 if order['S'] == 'BUY' else 0
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    if (event_ms <= 0 or side == 0 or not math.isfinite(price) or price <= 0
            or not math.isfinite(executed) or executed <= 0):
        return None
    return event_ms, price, price * executed, side


@dataclass
class MarketData:
    symbol: str
    spot_df: "pl.DataFrame" = field(default=None)
    futures_df: "pl.DataFrame" = field(default=None)
    # ``funding_rate`` is the last rate reported as settled/paid.  The mark
    # stream's ``r`` is a separate estimate for the next settlement and is
    # kept in ``predicted_funding``.  They must not be silently substituted.
    funding_rate: float = 0.0
    predicted_funding: float = 0.0
    open_interest: float = 0.0
    trades_subscribed: bool = False  # order book (hot symbol) subscription active
    current_long_score: int = 0
    current_short_score: int = 0
    volume_multiplier: float = 1.0
    spot_symbol: str = ""
    # Tier-0 raw samples: (ts_ms, last_price, rolling_24h_quote_volume) from the futures miniTicker (1/s),
    # and (ts_ms, open_interest). A few minutes deep.
    ticker_samples: deque = field(default_factory=lambda: deque(maxlen=400))
    oi_samples: deque = field(default_factory=lambda: deque(maxlen=64))
    tier0: dict = field(default_factory=dict)
    is_tier_0_anomaly: bool = False
    tier2_wanted_at: float = 0.0
    tier2_since: float = 0.0
    tier0_last_trigger: float = 0.0
    tier2_denied: bool = False
    # Kline stream state per market: latest in-progress candle, finalized candles waiting to be merged,
    # and the open time of the newest candle known to be final
    live_klines: dict = field(default_factory=dict)
    closed_klines: dict = field(default_factory=lambda: {m: [] for m in MARKETS})
    finalized_until: dict = field(default_factory=lambda: {m: 0 for m in MARKETS})
    # 1m candles [open_time_ms, open, high, low, close, quote_volume, taker_buy_quote], latest last: futures (Tier-0
    # RVOL_1m, the LTF trigger, absorption) and spot (live spot CVD)
    # The minute buffer is a rolling live window; consumers select the time range they need from it.
    minute_klines: deque = field(default_factory=lambda: deque(maxlen=600))
    # Open time of the newest FINAL futures 1m candle (kline x=true): the last deque entry may still be running
    minute_closed_until: int = 0
    # Closed minute timestamps already folded into a 15m bucket.  A late/out-of-order websocket delivery must not be
    # counted a second time; corrected values are rebuilt from the keyed minute buffer.
    _closed_seen: dict = field(default_factory=lambda: {m: set() for m in MARKETS})
    _closed_seen_order: dict = field(default_factory=lambda: {m: deque(maxlen=5000) for m in MARKETS})
    # audit C03: (open time, event time ms) of the latest futures 1m kline update - its price is as fresh as the event,
    # not as the candle's schedule
    kline_event: tuple = (0, 0.0)
    kline_buckets_published: int = 0
    kline_buckets_incomplete: int = 0
    kline_events_seen: int = 0
    kline_events_valid: int = 0
    kline_events_invalid: int = 0
    # Binance kline clock domains are deliberately separate: E is event time,
    # t/T describe the candle interval, and received_ms is our local clock.
    kline_last_exchange_ms: int = 0
    kline_last_candle_open_ms: int = 0
    kline_last_candle_close_ms: int = 0
    kline_last_receive_ms: float = 0.0
    kline_last_latency_ms: Optional[float] = None
    spot_minute_klines: deque = field(default_factory=lambda: deque(maxlen=60))
    _alt_minute: Optional[list] = None          # the Bybit spot minute being built [ts, o, h, l, c, q, Q]
    avg_minute_usd: float = 0.0
    # Intraday periodicity (indicators.seasonal_factors, 4 weeks of 1h candles, refreshed daily)
    season: Optional[Dict] = None
    quote_volume_24h: float = 0.0
    # 15m candles built from closed 1m candles per market: the bucket being filled, and markets whose last bucket
    # missed minutes (stream gap) and needs a REST backfill
    minute_bucket: dict = field(default_factory=dict)
    bucket_done: dict = field(default_factory=dict)   # market -> start of the last finalized 15m bucket
    backfill_wanted: dict = field(default_factory=dict)   # market -> open time of the candle REST must replace
    # market -> open times of candles built from an incomplete set of minutes, not yet replaced by REST: scoring
    # sees the history only up to the first of them
    incomplete: dict = field(default_factory=lambda: {m: set() for m in MARKETS})
    # market -> (frame key, the frame cut before the first incomplete candle): see Scanner._merge_rows
    scored_cut: dict = field(default_factory=dict)
    # Listing time (futures onboardDate, ms): a listing younger than 24h spreads its 24h volume over fewer minutes
    listed_ms: int = 0
    # Last kline row merged per market (skip re-merging an unchanged live candle)
    last_merged: dict = field(default_factory=dict)
    # Finalized 15m rows recently received per market, re-applied after a backfill snapshot replaces the frame
    recent_closed: dict = field(default_factory=lambda: {m: deque(maxlen=8) for m in MARKETS})
    # Set once the REST candle history is loaded; until then only Tier-0 runs for the symbol
    baseline_ready: bool = False
    baseline_attempted: bool = False
    baseline_loading: bool = False
    baseline_loaded: bool = False
    baseline_error: Optional[str] = None
    baseline_validated: bool = False
    history_validated: bool = False
    # Bumped whenever the REST history of a frame is (re)loaded: the scanner's heavy pass must rerun
    history_version: int = 0
    # Typical 15m move of price / OI (std of 15m changes, from the last heavy scan): Tier-0 z-scores
    ret_std: Optional[float] = None
    oi_std: Optional[float] = None
    ret_center: Optional[float] = None
    ret_scale: Optional[float] = None
    oi_center: Optional[float] = None
    oi_scale: Optional[float] = None
    # Mark / index price and basis from REST premiumIndex every 30s (no whole-market stream: bandwidth)
    mark_price: float = 0.0
    index_price: float = 0.0
    # (ts_ms, mark / index - 1) every premiumIndex pass: Binance's funding sits at 0.01% while the premium is inside
    # [-0.04%, +0.06%] (its formula), so the premium itself carries the positioning (eng-52)
    premium_hist: deque = field(default_factory=lambda: deque(maxlen=2880))
    # Largest whale sweep / visible depth it hit (> 1 = it ate the book), with its time
    book_eaten: float = 0.0
    book_eaten_ts: float = 0.0
    # Observed liquidations (ts_ms, price in Binance units, usd, side liquidated, venue): swept pools (zones.py)
    liq_events: deque = field(default_factory=lambda: deque(maxlen=2000))
    # Last Coinbase (USD) trade price in Binance units and its time: the Coinbase premium
    coinbase_price: float = 0.0
    coinbase_ts: float = 0.0
    # Coinbase's last price from the bulk products call (a coin without a recent live trade still has a premium)
    coinbase_rest_price: float = 0.0
    coinbase_rest_ts: float = 0.0
    # Level-map inputs loaded only for coins with cards: 1h klines (raw Binance rows) and 1h OI (ts_ms, oi_usd)
    htf_klines: list = field(default_factory=list)
    # the scenario card's higher-timeframe range: 200 daily candles and 30 days of 1h candles (load_htf)
    htf_1d: list = field(default_factory=list)
    htf_1h_30d: list = field(default_factory=list)
    htf_oi: list = field(default_factory=list)
    # 4 days of 5m candles for the 4-day volume profile (card coins only)
    htf_5m: list = field(default_factory=list)
    htf_loaded: float = 0.0
    # 1h candles of EVERY universe coin (~8 days, hourly): liquidity pools of the higher timeframes (previous day /
    # week, sessions, 1h swings) and the coin's own trend for the strategies; [ts, o, h, l, c, quote_vol, taker_buy]
    h1: list = field(default_factory=list)
    h1_loaded: float = 0.0
    # Longer histories of crypto_maniac's systems (strategies/maniac.py): 499 closed 1h / 15m candles (refreshed
    # hourly with h1; h1 itself stays the last h1_candles of it for everything else)
    h1_long: object = field(default_factory=list)      # np.ndarray (n, 7) once loaded
    m15_long: object = field(default_factory=list)
    # OI (coins) every 5 minutes over the last day (the OI robot's 1h / 24h OI growth): seeded from openInterestHist
    oi_5m: deque = field(default_factory=lambda: deque(maxlen=300))
    # Weekly trend reference (strategies.structure.weekly_ref: EMA of the closed weekly closes, weekly return std), a
    # context feature only (trend_w / breadth_w in the journal); reloaded after each weekly close
    w1_ref: Optional[tuple] = None
    w1_loaded: float = 0.0
    # 210 closed daily candles [open_time, o, h, l, c, quote_vol] of every universe coin (Connors' RSI(2) is a daily
    # system: SMA200 + RSI(2) of DAILY closes), reloaded once per UTC day by _daily_candles_loop
    d1: list = field(default_factory=list)
    d1_day: int = 0
    # POCs of the last completed UTC days from their 5m candles [(day_ms, poc)], refreshed once a day for every coin
    # (`_day_pocs_loop`): the map's naked POCs (Dalton) - 1h candles put a POC percents off, and 5m history is held
    # only for card coins
    day_pocs: list = field(default_factory=list)
    day_pocs_day: int = 0
    # 200 closed 4h candles (~33 days, ICT's main point-of-interest timeframe) and the 60 closed weekly candles
    h4: list = field(default_factory=list)
    h4_slot: int = 0
    w1: list = field(default_factory=list)


    def alt_spot_trade(self, ts_ms: int, price: float, usd: float, side: int):
        """A Bybit spot trade into the current minute; a new minute closes the last one into spot_minute_klines."""
        minute = ts_ms // 60_000 * 60_000
        cur = self._alt_minute
        if cur is not None and minute > cur[0]:
            self.spot_minute_klines.append(cur)
            cur = None
        if cur is None:
            cur = self._alt_minute = [minute, price, price, price, price, 0.0, 0.0, 0.0]
        elif minute < cur[0]:
            return
        cur[2], cur[3], cur[4] = max(cur[2], price), min(cur[3], price), price
        cur[5] += usd
        cur[7] += usd / price if price else 0.0
        if side > 0:
            cur[6] += usd
    def frame(self, market: str) -> Optional[pl.DataFrame]:
        return self.spot_df if market == 'spot' else self.futures_df

    def set_frame(self, market: str, df: pl.DataFrame):
        if market == 'spot':
            self.spot_df = df
        else:
            self.futures_df = df

    @property
    def basis(self) -> float:
        return self.mark_price / self.index_price - 1 if self.mark_price and self.index_price else 0.0

    def record_ticker(self, ticker: dict, now_ms: Optional[float] = None):
        """ticker: {'last', 'quoteVolume'} (ccxt shape: the REST 24h tickers every few minutes)."""
        quote_vol = ticker.get('quoteVolume')
        now_ms = now_ms or time.time() * 1000
        if quote_vol is not None:
            self.quote_volume_24h = float(quote_vol)
            minutes_listed = (now_ms - self.listed_ms) / 60_000 if self.listed_ms else 1440
            self.avg_minute_usd = self.quote_volume_24h / min(1440.0, max(1.0, minutes_listed))
        if ticker.get('last'):
            self.record_price(float(ticker['last']), now_ms)

    def record_price(self, price: float, now_ms: float):
        """Last futures trade price, one sample per second (Tier-0 5m price change)."""
        if self.ticker_samples and now_ms - self.ticker_samples[-1][0] < 1000:
            self.ticker_samples[-1] = (self.ticker_samples[-1][0], price, self.quote_volume_24h)
            return
        self.ticker_samples.append((now_ms, price, self.quote_volume_24h))

    def record_oi(self, ts_ms: float, open_interest: float):
        if not math.isfinite(float(ts_ms)) or not math.isfinite(float(open_interest)) or open_interest <= 0:
            return
        if self.oi_samples and self.oi_samples[-1][0] >= ts_ms:
            return
        self.oi_samples.append((ts_ms, float(open_interest)))
        if not self.oi_5m or ts_ms // 300_000 > self.oi_5m[-1][0] // 300_000:
            self.oi_5m.append((ts_ms, float(open_interest)))

    def seed_minutes(self, market: str, rows: List[List[float]], now_ms: int):
        """
        Closed 1m candles from REST merged over the streamed ones (REST is the closed authoritative value): flows, RVOL, absorption,
        the entry trigger and its confirmations work right after a start instead of after an hour of streaming.
        The futures closes also seed the price samples of Tier-0's 5m price change.
        """
        target = self.minute_klines if market == 'futures' else self.spot_minute_klines
        closed = sorted((r for r in rows if r[0] + 60_000 <= now_ms), key=lambda r: r[0])
        if not closed:
            return
        merged = {c[0]: c for c in target}
        merged.update({r[0]: r for r in closed})
        candles = sorted(merged.values(), key=lambda c: c[0])[-target.maxlen:]
        target.clear()
        target.extend(candles)
        if market == 'futures':
            self.minute_closed_until = max(self.minute_closed_until, closed[-1][0])
            samples = {ts: (ts, price, qv) for ts, price, qv in self.ticker_samples}
            for c in closed[-10:]:
                samples.setdefault(c[0] + 59_999, (c[0] + 59_999, c[4], self.quote_volume_24h))
            ordered = sorted(samples.values())[-self.ticker_samples.maxlen:]
            self.ticker_samples.clear()
            self.ticker_samples.extend(ordered)

    def seed_oi(self, samples: List[Tuple[float, float]]):
        """Older OI samples (REST history) merged under the live ones: the 5m OI change is known right after start."""
        valid = [(float(t), float(v)) for t, v in samples
                 if math.isfinite(float(t)) and math.isfinite(float(v)) and float(t) > 0 and float(v) > 0]
        merged = {ts: oi for ts, oi in list(self.oi_samples) + valid}
        self.oi_samples.clear()
        self.oi_samples.extend(sorted(merged.items()))
        # the day of 5m points under the live ones, one per 5-minute bucket
        buckets = {}
        for ts, oi in sorted(list(self.oi_5m) + valid):
            buckets.setdefault(int(ts) // 300_000, (ts, oi))
        self.oi_5m.clear()
        self.oi_5m.extend(buckets[k] for k in sorted(buckets))

    @property
    def last_price(self) -> Optional[float]:
        return self.ticker_samples[-1][1] if self.ticker_samples else None

    def apply_kline(self, market: str, k: dict, event_ms: Optional[float] = None,
                    received_ms: Optional[float] = None):
        self.kline_events_seen += 1
        local_receive_ms = float(received_ms if received_ms is not None else time.time() * 1000)
        try:
            if not isinstance(k, dict) or k.get('i') not in ('1m', CONFIG.timeframe.rest_timeframe):
                raise ValueError('invalid Binance kline interval or payload')
            step = 60_000 if k['i'] == '1m' else TIMEFRAME_MS
            ts_raw, end_raw = float(k['t']), float(k['T'])
            ts, end = int(ts_raw), int(end_raw)
            event_raw = float(event_ms)
            event_timestamp = int(event_raw)
            o, h, low, c = (float(k[key]) for key in ('o', 'h', 'l', 'c'))
            volume, quote = float(k['v']), float(k['q'])
            taker_base, taker_quote = float(k['V']), float(k['Q'])
            trade_count = float(k['n'])
            if (not math.isfinite(ts_raw) or ts_raw != ts or not math.isfinite(end_raw) or end_raw != end
                    or not math.isfinite(event_raw) or event_raw != event_timestamp or event_timestamp <= 0
                    or not all(math.isfinite(v) for v in (o, h, low, c, volume, quote, taker_base, taker_quote, trade_count))
                    or ts <= 0 or ts % step or end != ts + step - 1
                    or min(o, h, low, c) <= 0 or low > min(o, c) or h < max(o, c) or low > h
                    or volume < 0 or quote < 0 or taker_base < 0 or taker_quote < 0 or trade_count < 0
                    or trade_count != int(trade_count)
                    or taker_base > volume + max(1e-12, volume * 1e-9)
                    or taker_quote > quote + max(1e-8, quote * 1e-9)):
                raise ValueError('invalid Binance websocket kline values or timestamps')
        except (KeyError, TypeError, ValueError, OverflowError):
            self.kline_events_invalid += 1
            return
        self.kline_events_valid += 1
        self.kline_last_exchange_ms = event_timestamp
        self.kline_last_candle_open_ms = ts
        self.kline_last_candle_close_ms = end
        self.kline_last_receive_ms = local_receive_ms
        self.kline_last_latency_ms = local_receive_ms - event_timestamp
        if k.get('i') == '1m':
            candle = [int(k['t']), float(k['o']), float(k['h']), float(k['l']), float(k['c']), float(k['q']), float(k['Q']),
                      float(k.get('v', 'nan'))]                   # base volume (coins), NaN if absent
            target = self.minute_klines if market == 'futures' else self.spot_minute_klines
            if not k.get('x') and candle[0] in self._closed_seen[market]:
                return  # A delayed forming update must not replace a closed minute.
            previous = next((c for c in target if c[0] == candle[0]), None)
            keyed = {int(c[0]): c for c in target}
            keyed[candle[0]] = candle
            ordered = sorted(keyed.values(), key=lambda c: c[0])[-target.maxlen:]
            target.clear()
            target.extend(ordered)
            if market == 'futures' and target and target[-1][0] == candle[0]:
                self.kline_event = (candle[0], local_receive_ms)
            if k.get('x'):
                if market == 'futures':
                    self.minute_closed_until = max(self.minute_closed_until, candle[0])
                seen = self._closed_seen[market]
                if candle[0] in seen:
                    if previous != candle:
                        self._replace_closed_bucket(market, candle[0] // TIMEFRAME_MS * TIMEFRAME_MS)
                else:
                    seen.add(candle[0])
                    order = self._closed_seen_order[market]
                    order.append(candle[0])
                    if len(order) == order.maxlen:
                        keep = set(order)
                        seen.intersection_update(keep)
                    bucket_start = candle[0] // TIMEFRAME_MS * TIMEFRAME_MS
                    if bucket_start <= self.bucket_done.get(market, -1):
                        self._replace_closed_bucket(market, bucket_start)
                    else:
                        self._add_closed_minute(market, candle, float(k.get('v') or 0.0))
            return

        quote_vol = float(k['q'])
        row = {
            'timestamp': int(k['t']),
            'open': float(k['o']),
            'high': float(k['h']),
            'low': float(k['l']),
            'close': float(k['c']),
            'volume': float(k['v']),
            'quote_volume': quote_vol,
            'taker_delta': 2 * float(k['Q']) - quote_vol,
            'open_interest': None,
        }
        if k.get('x'):
            self._publish_closed_kline(market, row)
        else:
            self.live_klines[market] = row

    def _publish_closed_kline(self, market: str, row: dict) -> None:
        start = row['timestamp']
        self.closed_klines[market] = [r for r in self.closed_klines[market] if r['timestamp'] != start]
        self.closed_klines[market].append(row)
        self.incomplete[market].discard(start)
        recent = self.recent_closed[market]
        self.recent_closed[market] = deque(
            (r for r in recent if r['timestamp'] != start), maxlen=recent.maxlen)
        self.recent_closed[market].append(dict(row))
        self.finalized_until[market] = max(self.finalized_until[market], start)
        live = self.live_klines.get(market)
        if live and live['timestamp'] <= start:
            del self.live_klines[market]

    def _add_closed_minute(self, market: str, c: List[float], base_volume: float):
        """
        Build the 15m candle from closed 1m candles (open of the first, high / low extremes, close of the last,
        summed quote and taker-buy volume): exactly the exchange's 15m candle, without a second kline stream per
        symbol (the 15m stream pushed as often as the 1m one and doubled the bandwidth).
        """
        start = int(c[0]) // TIMEFRAME_MS * TIMEFRAME_MS
        bucket = self.minute_bucket.get(market)
        if start <= self.bucket_done.get(market, -1) or (bucket is not None and start < bucket['timestamp']):
            # audit D10: a minute of an already finalized bucket re-delivered after the next one began must not close
            # the current bucket as incomplete (the late repeat is not a new minute)
            return
        if bucket is not None and bucket['timestamp'] != start:
            self._finalize_bucket(market, bucket)   # its last minute never closed (stream gap)
            bucket = None
        if bucket is None:
            bucket = self.minute_bucket[market] = {
                'timestamp': start, 'open': c[1], 'high': c[2], 'low': c[3], 'close': c[4], 'volume': 0.0,
                'quote_volume': 0.0, 'taker_buy': 0.0, 'minutes': 0, 'first_minute': int(c[0]), 'seen': set(),
            }
        if int(c[0]) in bucket['seen']:
            # audit N19: a re-delivered minute is applied once - counted twice it hid a missing minute (14 unique
            # minutes read as 15 = complete, no backfill) and doubled its volume
            return
        bucket['seen'].add(int(c[0]))
        bucket['high'] = max(bucket['high'], c[2])
        bucket['low'] = min(bucket['low'], c[3])
        bucket['close'] = c[4]
        bucket['volume'] += base_volume
        bucket['quote_volume'] += c[5]
        bucket['taker_buy'] += c[6]
        bucket['minutes'] += 1
        if int(c[0]) == start + TIMEFRAME_MS - 60_000:
            self._finalize_bucket(market, bucket)

    def _replace_closed_bucket(self, market: str, start: int) -> None:
        """Rebuild a 15m aggregate after a late correction to an already closed minute."""
        target = self.minute_klines if market == 'futures' else self.spot_minute_klines
        rows = sorted((c for c in target if start <= c[0] < start + TIMEFRAME_MS
                       and c[0] in self._closed_seen[market]), key=lambda c: c[0])
        if not rows:
            return
        complete = {int(c[0]) for c in rows} == set(range(start, start + TIMEFRAME_MS, 60_000))
        if not complete or not all(len(c) > 7 and math.isfinite(c[7]) for c in rows):
            return  # Existing finalized data must survive a correction with insufficient inputs.
        row = {'timestamp': start, 'open': rows[0][1], 'high': max(c[2] for c in rows),
               'low': min(c[3] for c in rows), 'close': rows[-1][4],
               'volume': sum(c[7] for c in rows), 'quote_volume': sum(c[5] for c in rows),
               'taker_delta': sum(2 * c[6] - c[5] for c in rows), 'open_interest': None}
        self._publish_closed_kline(market, row)
        self.kline_buckets_published += 1

    def _finalize_bucket(self, market: str, bucket: dict):
        self.minute_bucket.pop(market, None)
        start = bucket['timestamp']
        self.bucket_done[market] = start
        if bucket['seen'] != set(range(start, start + TIMEFRAME_MS, 60_000)):
            self.backfill_wanted[market] = max(self.backfill_wanted.get(market, 0), start)
            self.incomplete[market].add(start)
            self.kline_buckets_incomplete += 1
            return
        self._replace_closed_bucket(market, start)

    def live_candle(self, market: str) -> Optional[dict]:
        """The in-progress 15m candle: the closed minutes of the bucket plus the live minute."""
        minutes = self.minute_klines if market == 'futures' else self.spot_minute_klines
        if not minutes:
            return None
        live = minutes[-1]
        start = int(live[0]) // TIMEFRAME_MS * TIMEFRAME_MS
        bucket = self.minute_bucket.get(market)
        if bucket is not None and bucket['timestamp'] == start:
            return {'timestamp': start, 'open': bucket['open'], 'high': max(bucket['high'], live[2]),
                    'low': min(bucket['low'], live[3]), 'close': live[4]}
        return {'timestamp': start, 'open': live[1], 'high': live[2], 'low': live[3], 'close': live[4]}

    def drain_kline_rows(self, market: str, include_live: bool = True) -> List[dict]:
        """Finalized candles since the last scan, then (optionally) the in-progress one."""
        rows = self.closed_klines[market]
        self.closed_klines[market] = []
        live = self.live_klines.get(market) if include_live else None
        if live and (not rows or live['timestamp'] > rows[-1]['timestamp']):
            rows.append(dict(live))
        return rows

    @property
    def closed_until(self) -> int:
        """Open time of the newest finalized candle of the base market (spot when listed, else futures)."""
        return self.finalized_until['spot' if self.spot_symbol else 'futures']


@dataclass
class VenueDeriv:
    oi_usd: float = 0.0
    funding_8h: Optional[float] = None
    funding_kind: str = "unknown"  # settled | predicted | unknown
    mark: Optional[float] = None
    ts: float = 0.0
    # audit N18: each field's own age - a fresh mark kept a stale OI / funding 'fresh' through the shared ts
    oi_ts: float = 0.0
    funding_ts: float = 0.0
    # (ts_ms, open interest in COINS), sampled at most every 10s, ~70 min deep. Coins, not USD: the USD value moves
    # with price, so "OI rising" on a rally was true without a single new position (the OI confirmation of a
    # breakout read the price itself); oi_usd stays the venue's weight in the aggregate
    samples: deque = field(default_factory=lambda: deque(maxlen=420))


def _pct_change(samples: deque, now_ms: float, window_ms: float) -> Optional[float]:
    """Change of the last sample vs the first one at least ~window old (time-ordered samples, bisect lookup)."""
    last_idx = bisect.bisect_right(samples, now_ms, key=lambda s: s[0]) - 1
    if last_idx < 1 or now_ms - samples[last_idx][0] > 3 * 60_000:
        return None
    last_ts, last = samples[last_idx]
    target = last_ts - window_ms
    # Prefer the newest sample at or before the window start (sparse samples: Binance OI once a minute) as long
    # as it is not much older; else the first one inside the window if it still spans >= 80% of it
    idx = bisect.bisect_right(samples, target, key=lambda s: s[0]) - 1
    if idx >= 0 and samples[idx][0] >= target - 0.5 * window_ms:
        base_ts, base = samples[idx]
    elif idx + 1 < len(samples) and samples[idx + 1][0] <= last_ts - 0.8 * window_ms:
        base_ts, base = samples[idx + 1]
    else:
        return None
    return last / base - 1 if base else None


def _top_strikes(rows: list, n: int = 4) -> list:
    """The strikes holding the most option open interest (in coins) over the two nearest Deribit expiries:
    [(strike, oi, calls share, expiry 'DDMMMYY')]."""
    by_exp: Dict[str, Dict[float, list]] = {}
    for r in rows:
        parts = (r.get('instrument_name') or '').split('-')      # BTC-27DEC26-90000-C
        if len(parts) != 4 or not r.get('open_interest'):
            continue
        k = by_exp.setdefault(parts[1], {}).setdefault(float(parts[2]), [0.0, 0.0])
        k[0 if parts[3] == 'C' else 1] += float(r['open_interest'])
    import datetime as _dt
    def exp_key(s):
        try:
            return _dt.datetime.strptime(s, '%d%b%y')
        except ValueError:
            return _dt.datetime.max
    out = []
    for exp in sorted(by_exp, key=exp_key)[:2]:
        for strike, (c, p) in by_exp[exp].items():
            out.append((strike, c + p, c / (c + p) if c + p else 0.0, exp))
    return sorted(out, key=lambda x: -x[1])[:n]


_RESAMPLE_CACHE: Dict[Tuple[str, int], Tuple[tuple, List]] = {}   # indicator_panel's resampled minute bars


class DataFetcher:
    """
    Binance REST (ccxt, through RestGate) for candle history, OI and journal outcomes; own WebSocket clients
    (venues.py) for everything live:
    - Binance spot + futures klines (15m, 1m), futures aggTrade for every symbol (CVD, sweeps / whales,
      footprint), !forceOrder@arr (liquidations), !markPrice@arr@1s (funding, mark, basis), !miniTicker@arr
      (price + 24h volume, Tier-0) and <sym>@depth20@500ms for hot symbols (dynamic);
    - Bybit / OKX / Hyperliquid / Bitget futures and Coinbase spot: trades, liquidations, OI and funding mapped
      onto the Binance universe (symbols.SymbolMap), aggregated in flow.FlowStore.
    """

    FUNDING_INFO_REFRESH_SEC = 3600
    HISTORY_RECOVERY_MAX_ATTEMPTS = 8
    # Exhaustion is a circuit breaker, not a permanent stop. After one quiet
    # window the affected history job may make another bounded attempt cycle.
    HISTORY_RECOVERY_COOLDOWN_SEC = 900

    def liq_bucket(self, ts_ms: int, usd: float, side: int, live: bool = False):
        """eng-151: one long liquidation into its 5m bucket (stale buckets pruned at each new bucket)."""
        if live and self.liq_live_since is None:
            self.liq_live_since = int(ts_ms)
        if side != 1 or not usd:
            return
        b = int(ts_ms) // 300_000 * 300_000
        if b not in self.liq_long_5m:
            cut = b - 90_000_000
            for k in [k for k in self.liq_long_5m if k < cut]:
                del self.liq_long_5m[k]
        self.liq_long_5m[b] = self.liq_long_5m.get(b, 0.0) + usd

    def __init__(self):
        self.raw_log = RawEventLog()
        self.options: Dict[str, Dict] = {}        # eng-72: Deribit DVOL / strikes of BTC, ETH
        self.spot_exchange: Optional[ccxt.Exchange] = None
        # Universe selection inputs (fetch_candidates) and the market baseline's mark prices (every USDT perpetual)
        self.spreads: Dict[str, float] = {}
        self.book_slip: Dict[str, float] = {}     # eng-124: bps of a max_notional market order through the book
        self.baseline_ids: set = set()
        self.market_marks: Dict[str, float] = {}
        self.market_marks_at = 0.0               # when market_marks were fetched (stale marks are no baseline)
        self.futures_exchange: Optional[ccxt.Exchange] = None
        self._light_lock = asyncio.Lock()
        self._light_cache: Dict[str, Tuple[float, Dict]] = {}     # web analysis of coins outside the universe
        self.venue_exchanges: Dict[str, ccxt.Exchange] = {}
        self.markets: Dict[str, MarketData] = {}
        self.universe_symbols: set = set()
        self._symbol_added_at: Dict[str, float] = {}
        self._running = False
        self._tasks: List[asyncio.Task] = []
        self._task_failures: Dict[str, str] = {}
        self._background_tasks: set = set()
        self._book_snapshot_tasks: set = set()
        self._binance_streams: List[BinanceStream] = []
        # Order books of the hot symbols, spread over several sockets (one depth20 stream is ~1.5 KB every 500ms:
        # twenty on one socket reached its ~60 KB/s limit and Binance dropped it)
        self._depth_streams: List[BinanceStream] = []
        self.venue_streams: Dict[str, object] = {}
        # (market type, exchange id upper-case) -> futures symbol key of MarketData
        self._binance_keys: Dict[Tuple[str, str], str] = {}
        self._backfill_pending: set = set()
        self._backfill_retry_at: Dict[Tuple[str, str], float] = {}
        self.backfill_stats: Dict[str, int] = {
            'requested': 0, 'attempted': 0, 'applied': 0, 'verified': 0,
            'failed': 0, 'deferred': 0, 'jobs_attempted': 0,
            'jobs_applied': 0, 'jobs_failed': 0, 'jobs_deferred': 0,
            'job_retries': 0,
        }
        self._backfill_state: Dict[Tuple[str, str], Dict[str, object]] = {}
        self._backfill_semaphore = asyncio.Semaphore(3)
        self._history_status: Dict[str, Dict[str, object]] = {}
        self._history_status_versions: Dict[str, int] = {}
        self._history_repair_state: Dict[Tuple[str, str], Dict[str, object]] = {}
        self.history_recovery_stats: Dict[str, int] = {
            'checks': 0, 'requests': 0, 'recovered': 0, 'incomplete': 0, 'failed': 0,
            'job_unexpected': 0, 'loop_failures': 0,
        }
        self.history_recovery_last_error: Optional[str] = None
        self.history_recovery_loop_backoff = 5.0
        self.funding_interval_hours: Dict[str, int] = {}
        self.streams_started_ms = 0               # the flow windows before it are seeded from REST klines
        # set by a Binance listing / contract status event (!contractInfo): the universe is re-selected early
        self.contract_event = asyncio.Event()
        # eng-81: the whole-market arrays (mark / funding, 24h volumes) as streams; REST only while they are quiet
        self.marks_stream_at = 0.0
        self.volumes_stream_at = 0.0
        self._vol24: Dict[str, float] = {}
        self.reference_prices: Dict[str, float] = {}
        self._htf_loading: set = set()
        self._deriv_cache: Dict[str, Tuple[float, Dict[str, float]]] = {}
        self.funding_info_updated: float = 0.0
        self.oi_last_updated: Dict[str, float] = {}

        ban = BanState()  # one IP: a ban on spot also stops futures calls
        self.gates = {
            'futures': RestGate('binance futures', CONFIG.rest.futures_weight_limit, ban, 'X-MBX-USED-WEIGHT-1M'),
            'spot': RestGate('binance spot', CONFIG.rest.spot_weight_limit, ban, 'X-MBX-USED-WEIGHT-1M'),
        }
        self._positioning_calls: deque = deque()

        # Order flow state (flow.py) and the cross-venue symbol map
        self.symbol_map = SymbolMap()
        # rows for the universe plus coins joining / held by open cards (it doubles if ever exceeded): 320 rows for a
        # 70-coin universe held ~60 MB of empty ring buffers
        self.flow = FlowStore(capacity=CONFIG.exchange.max_pairs + 40)
        self.whales = WhaleBook()
        self.whale_book = self.whales
        from flow import RushBook
        self.rush = RushBook()                     # eng-89: rush orders (one taker order eating several levels)
        self.rush_book = self.rush
        # eng-137 (audit A02): the trades after a card's entry, for the rest of its entry minute (the minute's 1m
        # high / low may have traded BEFORE the entry). symbol -> {entry ms: tracker}; the Binance aggregate trade id
        # 'a' must run on without a gap since the entry, else the tracker is not proof (ok = False)
        self.entry_trackers: Dict[str, Dict[int, Dict]] = {}
        self._last_agg: Dict[str, int] = {}
        self.sweeps = SweepTracker(self._on_sweep)
        self.footprint = Footprint()
        self.depth = DepthBook(on_resync=self._resync)
        from iceberg import IcebergDetector
        self.icebergs = IcebergDetector()
        # Live liquidations of every venue since the scanner last journaled them: (symbol, ts_ms, price, usd, side, venue)
        self.liq_log: List[tuple] = []
        # eng-151 (external audit #4): the universe's long liquidations in 5m buckets {bucket_ms: usd} over ~25h for
        # liq_cascade_2h - the per-coin liq_events deque (maxlen 2000) drops the window's early hours on BTC / ETH
        self.liq_long_5m: Dict[int, float] = {}
        self.liq_live_since: Optional[int] = None   # the first live liquidation (the OKX backfill is older)
        self.log_liquidations = False     # set by the scanner when a journal takes them
        self.venue_derivs: Dict[str, Dict[str, VenueDeriv]] = {}
        self._zone_atr: Dict[str, float] = {}
        self._iceberg_fed: Dict[str, float] = {}
        self._no_oi_logged: Dict[str, float] = {}     # symbol -> when "no OI history" was last logged (_warn_no_oi)
        # (epoch seconds, BTC dominance %, USDT dominance %) every 5 min, a day kept (CoinGecko /global)
        self.dominance: deque = deque(maxlen=300)

    # ------------------------------------------------------------------ setup

    async def initialize(self) -> None:
        logger.info("Initializing REST exchanges...")
        # Each instance loads only its own market type: by default both load spot + linear + inverse (~280 MB)
        # eng-169e: 'swap' (perpetuals) - since ccxt 4.5.89 Binance's 'future' means the dated contracts only; the bot
        # trades the USDT perpetuals (the same 795 tickers today, the meaning no longer depends on ccxt's word)
        spot_config = {'enableRateLimit': True, 'options': {'defaultType': 'spot', 'fetchMarkets': {'types': ['spot']}}}
        futures_config = {'enableRateLimit': True, 'options': {'defaultType': 'swap', 'fetchMarkets': {'types': ['linear']}}}
        self.spot_exchange = getattr(ccxt, CONFIG.exchange.exchange_id)(spot_config)
        self.futures_exchange = getattr(ccxt, CONFIG.exchange.exchange_id)(futures_config)
        await asyncio.gather(self._load_markets_off_loop(self.spot_exchange, spot_config),
                             self._load_markets_off_loop(self.futures_exchange, futures_config))
        logger.info(f"Loaded {len(self.spot_exchange.markets)} spot, {len(self.futures_exchange.markets)} futures markets")

    @staticmethod
    async def _load_markets_off_loop(exchange, config: dict):
        """
        ccxt parses market lists (thousands of dicts) synchronously; on the event loop that blocked everything for
        ~2s at start. A synchronous ccxt instance loads them in a worker thread and the async one receives the result.
        """
        def load():
            import ccxt as ccxt_sync   # imported in the worker thread: the import alone takes ~1s
            sync = getattr(ccxt_sync, exchange.id)(config)
            sync.load_markets()
            return sync.markets, sync.currencies

        for attempt in range(1, 4):
            try:
                markets, currencies = await asyncio.to_thread(load)
                exchange.set_markets(markets, currencies)
                return
            except Exception as e:
                if attempt == 3:
                    raise
                logger.info(f"{exchange.id} market list failed ({type(e).__name__}); retry {attempt}")
                await asyncio.sleep(3 * attempt)

    async def load_venues(self):
        """
        Instrument lists and last prices of the other venues, loaded and parsed in worker threads (synchronous ccxt:
        parsing thousands of markets on the event loop blocked it); failures only disable that venue. Mappings
        whose price shows a different token under the same ticker are dropped before anything is subscribed.
        """
        def fetch(venue: str):
            import ccxt as ccxt_sync   # imported in the worker thread: the import alone takes ~1s
            eid, options, _ = VENUE_MARKETS[venue]
            exchange = getattr(ccxt_sync, eid)({'enableRateLimit': True, 'options': options, 'timeout': 30_000})
            exchange.load_markets()
            rows = venue_market_rows(venue, exchange.markets)
            prices: Dict[str, float] = {}
            try:
                for symbol, t in exchange.fetch_tickers().items():
                    market = exchange.markets.get(symbol) or {}
                    native = (market.get('info') or {}).get('name') if venue == 'hyperliquid' else market.get('id')
                    price = t.get('last') or t.get('close') or t.get('bid')
                    if native and price:
                        prices[native] = float(price)
            except Exception as e:
                logger.info(f"{venue}: tickers unavailable for the price check ({type(e).__name__}); "
                            f"live trades are checked instead")
            return rows, prices

        async def load(venue: str):
            for attempt in range(1, 4):
                try:
                    rows, prices = await asyncio.wait_for(
                        asyncio.to_thread(fetch, venue), timeout=CONFIG.rest.venue_load_timeout_sec)
                    break
                except Exception as e:
                    if attempt == 3:
                        logger.warning(f"{venue}: market list unavailable ({type(e).__name__} {e}); venue disabled")
                        return
                    await asyncio.sleep(3 * attempt)
            self.symbol_map.add_venue(venue, rows, spot=venue in ('coinbase', 'bybit_spot'))
            dropped = self.symbol_map.verify_prices(venue, prices, self.reference_prices)
            if dropped:
                logger.info(f"Symbol map: {venue} {', '.join(dropped)} dropped (a different token under the same ticker)")

        await asyncio.gather(*[load(v) for v in CONFIG.venues.enabled if v in VENUE_MARKETS])

    # ------------------------------------------------------------------ REST

    def _gate_for(self, exchange) -> RestGate:
        if exchange is self.spot_exchange:
            return self.gates['spot']
        if exchange is self.futures_exchange:
            return self.gates['futures']
        for venue, ex in self.venue_exchanges.items():
            if ex is exchange:
                return self.gates[venue]
        return self.gates['futures']

    async def _rest_call(self, exchange, method: str, *args, priority: int = 1, weight: float = 1, **kwargs):
        """Every REST call: proactive weight budget per priority, shared pause on 429/418 (ratelimit.RestGate)."""
        started = time.time_ns()
        try:
            result = await self._gate_for(exchange).call(exchange, method, *args, weight=weight, priority=priority, **kwargs)
        except Exception as exc:
            self.raw_log.append_rest(venue=getattr(exchange, 'id', 'ccxt'), endpoint=method,
                                     params_hash=repr((args, kwargs)), sent_wall_time_ns=started,
                                     response_wall_time_ns=time.time_ns(), status=None,
                                     error=type(exc).__name__)
            raise
        try:
            import orjson
            payload = orjson.dumps(result)
        except Exception:
            payload = repr(result).encode('utf-8', 'replace')
        self.raw_log.append_rest(venue=getattr(exchange, 'id', 'ccxt'), endpoint=method,
                                 params_hash=repr((args, kwargs)), sent_wall_time_ns=started,
                                 response_wall_time_ns=time.time_ns(), status=200, payload=payload)
        return result

    # ------------------------------------------------------------------ funding / OI

    async def _refresh_funding_info(self):
        """Funding interval per symbol (/fapi/v1/fundingInfo lists only non-default ones; default is 8h)."""
        if time.time() - self.funding_info_updated < self.FUNDING_INFO_REFRESH_SEC:
            return
        try:
            info = await self._rest_call(self.futures_exchange, 'fapiPublicGetFundingInfo', priority=1)
        except Exception as e:
            if not NETWORK.failed("Binance fundingInfo", e):
                logger.warning(f"Failed to fetch funding info: {e}")
            return
        intervals = {}
        for item in info:
            ccxt_symbol = self._binance_to_ccxt_symbol(item.get('symbol') or '')
            hours = int(item.get('fundingIntervalHours') or 8)
            if ccxt_symbol and hours > 0:
                intervals[ccxt_symbol] = hours
        self.funding_interval_hours = intervals
        self.funding_info_updated = time.time()

    async def _funding_info_loop(self):
        while self._running:
            await self._refresh_funding_info()
            await asyncio.sleep(300)

    async def fetch_open_interest(self, symbol: str) -> Optional[Tuple[float, float]]:
        binance_symbol = self._ccxt_to_binance_symbol(symbol)
        if not binance_symbol:
            self.quality_state = getattr(self, 'quality_state', {})
            self.quality_state[('oi', symbol)] = quality(time.time(), None, 300, 900, 'binance', 'invalid_symbol')
            return None
        try:
            res = await self._rest_call(self.futures_exchange, 'fapiPublicGetOpenInterest', {'symbol': binance_symbol},
                                        priority=1)
        except Exception as e:
            errors.report('fetcher.fetch_open_interest', e, f"OI fetch failed for {symbol}")
            self.quality_state = getattr(self, 'quality_state', {})
            previous = self.quality_state.get(('oi', symbol))
            self.quality_state[('oi', symbol)] = quality(time.time(), previous.fetched_at if previous else None,
                                                        300, 900, 'binance', type(e).__name__)
            return None
        now = time.time()
        self.quality_state = getattr(self, 'quality_state', {})
        previous = self.quality_state.get(('oi', symbol))
        try:
            value = float(res['openInterest'])
            event_ms = float(res['time'])
            if not math.isfinite(value) or value <= 0 or not math.isfinite(event_ms) or event_ms <= 0:
                raise ValueError('invalid open-interest value or exchange timestamp')
        except (KeyError, TypeError, ValueError, OverflowError) as e:
            self.quality_state[('oi', symbol)] = quality(now, previous.fetched_at if previous else None,
                                                        300, 900, 'binance', f'invalid_response:{type(e).__name__}')
            return None
        self.oi_last_updated[symbol] = event_ms / 1000
        self.oi_received_at = getattr(self, 'oi_received_at', {})
        self.oi_received_at[symbol] = now
        self.quality_state[('oi', symbol)] = quality(now, event_ms / 1000, 300, 900, 'binance')
        return value, event_ms

    async def _oi_loop(self):
        """
        Binance has no OI stream: poll every symbol once per oi_update_interval_sec, each at its own evenly spread
        slot, with a few requests in flight. Sequential polling took ~0.4s per request over this link, so one pass
        over 300 symbols took ~2 minutes and the 5m OI change often found no baseline sample.
        """
        interval = CONFIG.timeframe.oi_update_interval_sec
        in_flight = asyncio.Semaphore(8)

        async def poll(symbol: str, delay: float):
            await asyncio.sleep(delay)
            oi = None
            # A single transient REST/rate-limit failure must not leave a
            # symbol without an OI point for the whole polling cycle.
            for attempt in range(3):
                async with in_flight:
                    oi = await self.fetch_open_interest(symbol)
                if oi:
                    break
                if attempt < 2:
                    await asyncio.sleep(0.5 * (attempt + 1))
            md = self.markets.get(symbol)
            if oi and md is not None:
                oi, event_ms = oi
                md.open_interest = oi
                md.record_oi(event_ms, oi)
                if md.last_price:
                    self._record_venue_oi(symbol, 'binance', oi * md.last_price, event_ms, native=oi)

        while self._running:
            symbols = list(self.markets)
            if not symbols:
                await asyncio.sleep(1)
                continue
            started = time.time()
            step = interval / len(symbols)
            await asyncio.gather(*[poll(s, i * step) for i, s in enumerate(symbols)], return_exceptions=True)
            await asyncio.sleep(max(0.0, interval - (time.time() - started)))

    def _record_venue_oi(self, key: str, venue: str, oi_usd: float, ts_ms: float, native: Optional[float] = None):
        """native: the venue's own contract count when known (Binance) - audit C08: native rebuilt as USD (x last) /
        mark turned a constant OI into native x last / mark, a false change whenever last and mark moved apart."""
        state = self.venue_derivs.setdefault(key, {}).setdefault(venue, VenueDeriv())
        state.oi_usd, state.ts, state.oi_ts = oi_usd, ts_ms, ts_ms
        price = state.mark or self._binance_price(key)
        value = native if native else (oi_usd / price if price else None)
        if value and (not state.samples or ts_ms - state.samples[-1][0] >= 10_000):
            state.samples.append((ts_ms, value))

    async def _binance_rest_tickers_loop(self):
        """
        Funding / mark / index for every contract (premiumIndex, weight 10) every 30s and the 24h volumes (weight 40)
        every 5 min: the same numbers the whole-market streams pushed every second, at a tiny share of the bandwidth.
        """
        last_volumes = 0.0
        while self._running:
            try:
                if time.time() - self.marks_stream_at > 15:
                    await self._update_premium_index()
                if time.time() - last_volumes >= 300 and time.time() - self.volumes_stream_at > 15:
                    await self._update_24h_volumes()
                    last_volumes = time.time()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if not NETWORK.failed("Binance REST tickers", e):
                    logger.warning(f"Binance REST tickers failed ({type(e).__name__}): {e}")
            await asyncio.sleep(CONFIG.timeframe.bulk_funding_interval_sec)

    async def _update_premium_index(self):
        rows = await self._rest_call(self.futures_exchange, 'fapiPublicGetPremiumIndex', priority=1, weight=10)
        now_ms = time.time() * 1000
        # Mark prices of every USDT perpetual (the market baseline of the journal: universe snapshots)
        self.market_marks = {m['symbol']: float(m.get('markPrice') or 0.0) for m in rows
                             if m.get('symbol') in self.baseline_ids and float(m.get('markPrice') or 0.0) > 0}
        self.market_marks_at = time.time()
        for m in rows:
            key = self._binance_keys.get(('futures', m.get('symbol')))
            md = self.markets.get(key)
            if md is None:
                continue
            md.mark_price, md.index_price = float(m.get('markPrice') or 0.0), float(m.get('indexPrice') or 0.0)
            if md.mark_price and md.index_price:
                md.premium_hist.append((now_ms, md.mark_price / md.index_price - 1))
            # REST ``lastFundingRate`` is the most recently settled rate, not
            # the next settlement estimate.  Keep it separate from mark-price
            # stream ``r`` below.
            rate = float(m.get('lastFundingRate') or 0.0) * 8 / self.funding_interval_hours.get(key, 8)
            md.funding_rate = rate
            state = self.venue_derivs.setdefault(key, {}).setdefault('binance', VenueDeriv())
            if now_ms >= (state.funding_ts or 0):
                state.funding_8h, state.funding_kind, state.funding_ts = rate, 'settled', now_ms
            state.mark, state.ts = md.mark_price, now_ms

    async def _update_24h_volumes(self):
        rows = await self._rest_call(self.futures_exchange, 'fapiPublicGetTicker24hr', priority=1, weight=40)
        now_ms = time.time() * 1000
        # eng-59: every USDT perpetual's 24h volume - the pools rank a coin in the whole market, not in the universe
        self.market_volumes = [float(t.get('quoteVolume') or 0.0) for t in rows
                               if str(t.get('symbol', '')).endswith('USDT')]
        for t in rows:
            md = self.markets.get(self._binance_keys.get(('futures', t.get('symbol'))))
            if md is not None:
                md.record_ticker({'quoteVolume': float(t.get('quoteVolume') or 0.0)}, now_ms)

    BULK_DERIV_URLS = {
        'bybit': 'https://api.bybit.com/v5/market/tickers?category=linear',
        'bitget': 'https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES',
        'bitget_funding': 'https://api.bitget.com/api/v2/mix/market/current-fund-rate?productType=USDT-FUTURES',
    }
    BULK_DERIV_INTERVAL_SEC = 30

    async def _bulk_deriv_loop(self):
        """
        OI and funding of every Bybit / Bitget contract in one public REST call per venue every 30s (2 requests a
        minute, far below their limits), instead of ticker streams pushing thousands of messages a second.
        """
        import aiohttp
        venues = [v for v in self.BULK_DERIV_URLS if v.split('_')[0] in CONFIG.venues.enabled]
        if not venues:
            return
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as session:
            while self._running:
                for venue in venues:
                    try:
                        async with session.get(self.BULK_DERIV_URLS[venue]) as resp:
                            payload = await resp.json(content_type=None)
                        self._apply_bulk_deriv(venue, payload)
                    except asyncio.CancelledError:
                        raise
                    except Exception as e:
                        errors.report('fetcher._bulk_deriv_loop', e, f"{venue} bulk tickers failed")
                await asyncio.sleep(self.BULK_DERIV_INTERVAL_SEC)

    COINBASE_PRODUCTS_URL = 'https://api.coinbase.com/api/v3/brokerage/market/products?product_type=SPOT'
    COINBASE_PRODUCTS_INTERVAL_SEC = 60

    async def _coinbase_prices_loop(self):
        """
        Last prices of every Coinbase spot product in one public call a minute: the Coinbase premium of a coin whose
        live trades are older than coinbase_max_age_sec (thin USD books trade minutes apart) comes from it.
        """
        import aiohttp
        if 'coinbase' not in CONFIG.venues.enabled:
            return
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=20)) as session:
            while self._running:
                # only the universe's products (the full list is ~1.2 MB: 20 KB/s of a link that is the constraint)
                ids = self.symbol_map.natives('coinbase')
                if not ids:
                    await asyncio.sleep(self.COINBASE_PRODUCTS_INTERVAL_SEC)
                    continue
                try:
                    async with session.get(self.COINBASE_PRODUCTS_URL, params=[('product_ids', i) for i in ids]) as resp:
                        payload = await resp.json(content_type=None)
                    now_ms = time.time() * 1000
                    for p in payload.get('products') or []:
                        market = self.symbol_map.lookup('coinbase', p.get('product_id', ''))
                        md = self.markets.get(market.key) if market is not None else None
                        try:
                            price = float(p.get('price') or 0)
                        except (TypeError, ValueError):
                            price = 0.0
                        if md is None or price <= 0 or p.get('trading_disabled'):
                            continue
                        md.coinbase_rest_price = price / market.multiplier * self.symbol_map.key_multiplier.get(market.key, 1.0)
                        md.coinbase_rest_ts = now_ms
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.info(f"Coinbase products failed ({type(e).__name__} {e})")
                await asyncio.sleep(self.COINBASE_PRODUCTS_INTERVAL_SEC)

    def _apply_bulk_deriv(self, venue: str, payload: dict):
        def num(value) -> float:
            try:
                return float(value)
            except (TypeError, ValueError):
                return 0.0
        if venue == 'bybit':
            for t in (payload.get('result') or {}).get('list', []):
                market = self.symbol_map.lookup('bybit', t.get('symbol', ''))
                if market is None:
                    continue
                hours = num(t.get('fundingIntervalHour')) or 8.0
                funding = t.get('fundingRate')
                # singleOpenInterestValue: one side, comparable with the other venues
                oi = num(t.get('singleOpenInterestValue')) or (num(t.get('openInterestValue')) or 0) / 2 or None   # audit E07: both sides -> one
                self.on_deriv(market, oi_usd=oi or None, mark=num(t.get('markPrice')) or None,
                              funding_8h=num(funding) * 8 / hours if funding not in (None, '') else None,
                              funding_kind='predicted')
        elif venue == 'bitget':
            for t in payload.get('data') or []:
                market = self.symbol_map.lookup('bitget', t.get('symbol', ''))
                if market is None:
                    continue
                mark = num(t.get('markPrice'))
                # holdingAmount is in coins; funding comes from current-fund-rate (it knows each interval)
                self.on_deriv(market, oi_usd=num(t.get('holdingAmount')) * mark or None, mark=mark or None,
                              native_oi=num(t.get('holdingAmount')) or None)
        elif venue == 'bitget_funding':
            for t in payload.get('data') or []:
                market = self.symbol_map.lookup('bitget', t.get('symbol', ''))
                funding = t.get('fundingRate')
                if market is None or funding in (None, ''):
                    continue
                hours = num(t.get('fundingRateInterval')) or 8.0
                self.on_deriv(market, funding_8h=num(funding) * 8 / hours, funding_kind='predicted')

    DERIV_CACHE_MS = 10_000

    def deriv_snapshot(self, key: str, now_ms: Optional[float] = None) -> Dict[str, object]:
        """
        Aggregated positioning across venues: OI change over 5m / 1h (each venue's % change weighted by its current
        OI in USD, so unit and contract-size differences cancel), OI-weighted funding, its settled/predicted/mixed
        provenance, and venues reporting.
        Cached per coin for DERIV_CACHE_MS: the inputs update every 10-60s, and recomputing all venues' windows
        for 300 coins on every 2s Tier-0 pass was a tenth of the event loop's busy time (profiled).
        """
        now_ms = time.time() * 1000 if now_ms is None else now_ms
        cached = self._deriv_cache.get(key)
        if cached is not None and 0 <= now_ms - cached[0] < self.DERIV_CACHE_MS:
            return cached[1]
        out = self._deriv_snapshot(key, now_ms)
        self._deriv_cache[key] = (now_ms, out)
        return out

    def _deriv_snapshot(self, key: str, now_ms: float) -> Dict[str, object]:
        states = self.venue_derivs.get(key, {})
        # None, not 0, while no venue has the history for a window yet (0 would read "OI flat")
        out = {'agg_oi_change_5m': None, 'agg_oi_change_1h': None, 'agg_funding_8h': None,
               'agg_funding_kind': 'unknown', 'agg_funding_observations': 0, 'oi_venues': 0}
        for label, window in (('agg_oi_change_5m', 300_000), ('agg_oi_change_1h', 3_600_000)):
            num = den = 0.0
            for state in states.values():
                if not state.oi_usd or not 0 <= now_ms - state.oi_ts < 600_000:
                    continue  # the current weight cannot stand in for an unavailable historical weight
                change = _pct_change(state.samples, now_ms, window)
                if change is not None and state.oi_usd:
                    num += change * state.oi_usd
                    den += state.oi_usd
            out[label] = num / den if den else None
        num = den = 0.0
        funding_kinds = set()
        funding_count = 0
        for state in states.values():
            if state.funding_8h is not None and state.oi_usd and 0 <= now_ms - state.funding_ts < 600_000 \
                    and 0 <= now_ms - state.oi_ts < 600_000:
                num += state.funding_8h * state.oi_usd
                den += state.oi_usd
                funding_kinds.add(state.funding_kind or 'unknown')
                funding_count += 1
        out['agg_funding_8h'] = num / den if den else None
        out['agg_funding_observations'] = funding_count
        if len(funding_kinds) == 1:
            out['agg_funding_kind'] = next(iter(funding_kinds))
        elif len(funding_kinds) > 1:
            out['agg_funding_kind'] = 'mixed'
        out['oi_venues'] = sum(1 for s in states.values() if s.oi_usd and 0 <= now_ms - s.oi_ts < 600_000)
        return out

    def _binance_to_ccxt_symbol(self, binance_symbol: str) -> Optional[str]:
        if binance_symbol.endswith('USDT'):
            return f"{binance_symbol[:-4]}/USDT:USDT"
        return None

    def _ccxt_to_binance_symbol(self, ccxt_symbol: str) -> Optional[str]:
        if ccxt_symbol.endswith(':USDT'):
            return f"{ccxt_symbol.split('/')[0]}USDT"
        return None

    # ------------------------------------------------------------------ positioning (top trader ratio)

    # ------------------------------------------------------------------ symbols / baselines

    async def fetch_top_symbols(self) -> List[str]:
        """The universe: the candidates' data-complete subset (fetch_candidates -> select_universe)."""
        return self.select_universe(await self.fetch_candidates(), current=set(self.markets))

    async def fetch_candidates(self) -> List[str]:
        """
        USD-M perpetuals above the volume floor, most liquid first; refreshes the reference prices (the other venues'
        mapping check), the spreads (bookTicker, weight 5) and the ids of every USDT perpetual (market baseline).
        """
        # audit V05: before the loop - every ticker skipped as inactive left it unset for the final log
        floor = CONFIG.exchange.min_24h_quote_volume_usd
        tickers = await self._rest_call(self.futures_exchange, 'fetch_tickers', priority=0, weight=40)
        quote = CONFIG.exchange.quote_currency
        excluded_types = set(CONFIG.exchange.excluded_underlying_types)
        excluded = 0

        usdt_pairs = []
        for s, t in tickers.items():
            if not (s.endswith(f"/{quote}") or s.endswith(f"/{quote}:{quote}")):
                continue
            market = self.futures_exchange.markets.get(s) or {}
            pinned = market.get('base') in CONFIG.exchange.pinned_bases
            if not pinned and (market.get('info', {}).get('underlyingType') in excluded_types or
                               market.get('base') in CONFIG.exchange.excluded_bases):
                excluded += 1
                continue
            if market.get('swap') is False:
                continue
            info = t.get('info', {})
            quote_vol_raw = (
                t.get('quoteVolume') or t.get('quoteAssetVolume') or
                info.get('quoteVolume') or info.get('quoteAssetVolume') or 0
            )
            try:
                quote_vol = float(quote_vol_raw)
            except (TypeError, ValueError):
                quote_vol = 0.0
            is_active = t.get('active', info.get('active', True))
            # audit B04: the markets reference carries the trading status (ticker has none): a SETTLING / closed contract
            # is no candidate; the status is read only when the market states it
            status = str((market.get('info') or {}).get('status') or 'TRADING').upper()
            if market.get('active') is False or status != 'TRADING':
                continue
            if (pinned or quote_vol >= floor) and is_active:
                # pinned coins first (CONFIG.exchange.pinned_bases), then by volume
                usdt_pairs.append((s, float('inf') if pinned else quote_vol))

        # Last prices of the universe: the reference for the other venues' symbol mapping check
        self.reference_prices = {s: float(t['last']) for s, t in tickers.items() if t.get('last')}
        usdt_pairs.sort(key=lambda x: x[1], reverse=True)
        by_id = {m.get('id'): s for s, m in self.futures_exchange.markets.items()}
        # Every USDT perpetual except stocks / pre-IPO: the market baseline of the journal (universe snapshots)
        self.baseline_ids = {m.get('id') for s, m in self.futures_exchange.markets.items()
                             if s.endswith(f"/{quote}:{quote}") and m.get('swap') is not False
                             and (m.get('info') or {}).get('underlyingType') not in excluded_types}
        try:
            book = await self._rest_call(self.futures_exchange, 'fapiPublicGetTickerBookTicker', priority=0, weight=5)
            spreads = {}
            for b in book or []:
                bid, ask = float(b.get('bidPrice') or 0), float(b.get('askPrice') or 0)
                if bid > 0 and ask >= bid and b.get('symbol') in by_id:
                    spreads[by_id[b['symbol']]] = (ask - bid) / ((ask + bid) / 2)
            self.spreads = spreads
        except RATE_LIMIT_ERRORS:
            raise
        except Exception as e:
            logger.warning(f"Spreads unavailable for the universe selection ({type(e).__name__} {e}); previous kept")
        self.candidate_volume = {s: v for s, v in usdt_pairs}
        await self._refresh_book_slippage([s for s, _ in usdt_pairs], by_id)
        logger.info(f"Universe candidates: {len(usdt_pairs)} perpetuals >= ${floor:,.0f} "
                    f"24h volume (excluded {excluded} stock / pre-IPO contracts)")
        return [s for s, _ in usdt_pairs]

    def _book_too_thin(self, s: str, volume_24h: Optional[float]) -> bool:
        """The 20 levels of the book do not hold one max_notional order (its slippage is unmeasurable); a thin but
        measurable book stays - its slippage goes into the costs (levels.BOOK_SLIP) and the R:R decides."""
        return getattr(self, 'book_slip', {}).get(s) == float('inf')

    async def _refresh_book_slippage(self, candidates: List[str], by_id: Dict[str, str]):
        """
        eng-124: the tradable universe needs order-book depth AT THE POSITION SIZE, not only volume / spread (CoinAPI,
        tradable universe): per candidate the slippage of a market order of executor.max_notional_usd walked through
        the REST book (20 levels, weight 2), worst side, in bps -> self.book_slip and levels.BOOK_SLIP, the floor of the
        coin's slippage in the costs (R:R, sizing). select_universe drops only a coin whose 20 levels do not hold the
        order. Unknown (no book / failed call) passes, as an unknown spread does.
        """
        ids = {s: i for i, s in by_id.items()}
        notional = CONFIG.executor.max_notional_usd
        limit = int(CONFIG.exchange.max_pairs * 1.5)
        out: Dict[str, float] = {}

        def walk(levels, mid):
            left, cost = notional, 0.0
            for px, qty in levels:
                px, qty = float(px), float(qty)
                take = min(left, px * qty)
                cost += take * abs(px - mid) / mid
                left -= take
                if left <= 0:
                    return 1e4 * cost / notional
            return None                       # the 20 levels do not hold the order: deeper than measured

        async def one(s):
            try:
                book = await self._rest_call(self.futures_exchange, 'fapiPublicGetDepth',
                                             {'symbol': ids[s], 'limit': 20}, priority=0, weight=2)
                bids, asks = book.get('bids') or [], book.get('asks') or []
                if not bids or not asks:
                    return
                mid = (float(bids[0][0]) + float(asks[0][0])) / 2
                a, b = walk(asks, mid), walk(bids, mid)
                out[s] = float('inf') if a is None or b is None else max(a, b)
            except RATE_LIMIT_ERRORS:
                raise
            except Exception as e:
                errors.report('fetcher.depth_walk', e, f"Depth failed for {s}")
        await asyncio.gather(*(one(s) for s in candidates[:limit] if s in ids))
        if out:
            import levels
            self.book_slip = out
            levels.BOOK_SLIP.clear()
            levels.BOOK_SLIP.update(out)

    def select_universe(self, candidates: List[str], current: Optional[set] = None) -> List[str]:
        """
        The most liquid candidates with complete data (CONFIG.exchange): a Binance spot pair, enough other futures
        venues, enough history, a tradable spread; at most max_pairs. Venue coverage comes from every venue's
        instrument list (SymbolMap.coverage), so it is known for coins that are not in the universe yet.
        """
        cfg = CONFIG.exchange
        markets = {s: self.futures_exchange.markets[s] for s in candidates if s in self.futures_exchange.markets}
        coverage = self.symbol_map.coverage(markets)
        now_ms = time.time() * 1000
        excluded: Dict[str, int] = {}
        selected: List[str] = []
        volume = getattr(self, 'candidate_volume', {})
        # eng-102, hysteresis: a coin already in the universe stays while it passes the rules and ranks within 125% of
        # the limit - coins at the edge (WIF, SYRUP, NIL) swapped in and out every hour and each swap restarted EVERY
        # stream (21 restarts a day: flow gaps, incomplete 15m candles, a backfill of the whole universe)
        current = current or set()
        spare = int(cfg.max_pairs * 1.25)
        reserve: List[str] = []
        for s in candidates:
            if s not in markets:
                continue
            if markets[s].get('base') in cfg.pinned_bases:
                selected.append(s)               # pinned: in the universe whatever its data coverage
                continue
            if volume.get(s, float('inf')) < cfg.min_24h_quote_volume_usd:
                continue
            if len(selected) + len(reserve) >= spare:
                # audit N20: the main universe is full, but the pass goes on - a break here never reached the
                # lower-volume candidates of the small-cap pool (87 current majors: 0 small caps instead of 10)
                continue
            futures_venues = [v for v in coverage.get(s, []) if v not in SPOT_VENUES]
            listed = int((markets[s].get('info') or {}).get('onboardDate') or 0)
            spread = self.spreads.get(s)
            reason = None
            if cfg.require_spot and not self._spot_symbol_for(s) and 'bybit_spot' not in coverage.get(s, []):
                reason = 'no spot pair'
            elif len(futures_venues) < cfg.min_futures_venues:
                reason = f'< {cfg.min_futures_venues} other futures venues'
            elif listed and now_ms - listed < cfg.min_listing_days * 86_400_000:
                reason = f'listed < {cfg.min_listing_days}d'
            elif cfg.max_spread > 0 and spread is not None and spread > cfg.max_spread:
                reason = f'spread > {cfg.max_spread:.2%}'
            elif self._book_too_thin(s, volume.get(s)):
                reason = 'book < one order'
            if reason:
                excluded[reason] = excluded.get(reason, 0) + 1
                continue
            if len(selected) < cfg.max_pairs:
                selected.append(s)
            elif s in current:
                reserve.append(s)
        selected += reserve
        self.whales.set_ranks(selected)
        logger.info(f"Universe: {len(selected)} coins with complete data of {len(candidates)} candidates; "
                    f"excluded {excluded}")
        return selected

    def _to_spot_symbol(self, futures_symbol: str) -> str:
        """Convert futures symbol (BTC/USDT:USDT) to spot symbol (BTC/USDT)."""
        if ':' in futures_symbol:
            return futures_symbol.split(':')[0]
        return futures_symbol

    def _normalize_1000x_symbol(self, futures_symbol: str) -> str:
        """Normalize 1000x futures symbol to spot equivalent, e.g. 1000PEPE/USDT:USDT -> PEPE/USDT."""
        # audit (2nd part): the one tested prefix parser - base[4:] made 10000WEN '0WEN', 1000000MOG '000MOG'
        coin, quote = self._to_spot_symbol(futures_symbol).partition('/')[::2]
        return f"{split_base(coin)[0]}/{quote}" if quote else coin

    def needs_alt_spot(self, key: str) -> bool:
        """A universe coin whose spot market is Bybit's (no Binance spot pair): its Bybit spot trades are streamed."""
        return key in self.markets and not self._spot_symbol_for(key) and \
            'bybit_spot' in self.symbol_map.venues_of(key)

    def _spot_symbol_for(self, futures_symbol: str) -> Optional[str]:
        """Spot pair for a futures symbol: same name, else the un-prefixed 1000x name (1000PEPE -> PEPE)."""
        for candidate in (self._to_spot_symbol(futures_symbol), self._normalize_1000x_symbol(futures_symbol)):
            market = self.spot_exchange.markets.get(candidate)
            if market and market.get('active', True):
                return candidate
        return None

    def get_volume_multiplier(self, symbol: str) -> float:
        """The contract's coin multiplier: 1000 for 1000PEPE, 1e4 for 10000WEN, 1e6 for 1000000MOG / 1MBABYDOGE, else 1."""
        return split_base(self._to_spot_symbol(symbol).split('/')[0])[1]

    async def _fetch_klines(self, market: str, symbol: Optional[str], interval: Optional[str] = None,
                            limit: Optional[int] = None, *, priority: int = 0) -> List:
        # Raw Binance klines (not fetch_ohlcv): they carry quote volume and taker buy quote volume
        exchange = self.spot_exchange if market == 'spot' else self.futures_exchange
        if not symbol or symbol not in exchange.markets:
            return []
        method = 'publicGetKlines' if market == 'spot' else 'fapiPublicGetKlines'
        limit = limit or CONFIG.timeframe.rest_lookback_candles
        tf = interval or CONFIG.timeframe.rest_timeframe
        try:
            rows = await self._rest_call(exchange, method, {
                'symbol': exchange.market(symbol)['id'],
                'interval': tf,
                'limit': limit,
            }, priority=priority, weight=2 if market == 'spot' else
                # Binance futures klines: 1 below 100 candles, 2 to 499, 5 to 1000, 10 above (the 600-minute seed is 5)
                1 if limit < 100 else 2 if limit < 500 else 5 if limit <= 1000 else 10)
            return self._validate_binance_klines(rows, tf)
        except RATE_LIMIT_ERRORS:
            raise
        except Exception as e:
            errors.report('fetcher._fetch_klines', e, f"Klines fetch skipped for {symbol}")
            return []

    @staticmethod
    def _validate_binance_klines(rows, timeframe: str, now_ms: Optional[int] = None) -> List:
        """Validate and deduplicate a Binance kline page before it reaches a cache or analytics buffer.

        Exact duplicate rows are idempotently collapsed. Conflicting duplicates, out-of-order timestamps,
        malformed OHLCV values, misaligned opens, or impossible close times reject the whole page.
        """
        from history_coverage import TF_MS

        step = TF_MS.get(timeframe)
        if step is None:
            raise ValueError(f'unsupported Binance kline timeframe: {timeframe}')
        if not isinstance(rows, (list, tuple)):
            raise ValueError('kline response is not a row array')
        now_ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
        out, seen = [], {}
        previous_ts = None
        weekly_anchor = 4 * 86_400_000
        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) < 12:
                raise ValueError('malformed Binance kline row')
            try:
                ts_raw = float(row[0])
                close_ts_raw = float(row[6])
                ts, close_ts = int(ts_raw), int(close_ts_raw)
                values = tuple(float(row[i]) for i in (1, 2, 3, 4, 5, 7, 9, 10))
                trades_raw = float(row[8])
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError('nonnumeric Binance kline field') from exc
            if (not math.isfinite(ts_raw) or ts_raw != ts or not math.isfinite(close_ts_raw)
                    or close_ts_raw != close_ts or not all(math.isfinite(v) for v in values)
                    or not math.isfinite(trades_raw) or trades_raw < 0 or trades_raw != int(trades_raw)):
                raise ValueError('nonfinite or nonintegral Binance kline field')
            expected_anchor = weekly_anchor if timeframe == '1w' else 0
            if ts <= 0 or ts % step != expected_anchor or close_ts != ts + step - 1:
                raise ValueError('misaligned Binance kline timestamps')
            o, h, low, c, base_vol, quote_vol, taker_base, taker_quote = values
            if (min(o, h, low, c) <= 0 or base_vol < 0 or quote_vol < 0 or taker_base < 0 or taker_quote < 0
                    or h < max(o, c) or low > min(o, c) or low > h
                    or taker_base > base_vol + max(1e-12, base_vol * 1e-9)
                    or taker_quote > quote_vol + max(1e-8, quote_vol * 1e-9)):
                raise ValueError('impossible Binance OHLCV values')
            signature = (ts, *values, int(trades_raw), close_ts)
            if ts in seen:
                if seen[ts] != signature:
                    raise ValueError('conflicting duplicate Binance kline')
                continue
            if previous_ts is not None and ts < previous_ts:
                raise ValueError('out-of-order Binance kline timestamps')
            previous_ts = ts
            seen[ts] = signature
            out.append(list(row))
        return out

    async def fetch_minute_klines(self, futures_symbol: str, start_ms: int, count: int) -> Optional[List]:
        """
        `count` futures 1m klines starting with the first full minute after start_ms (journal outcomes), so the
        signal's own minute never leaks into the outcome. None when the request failed (retry later), [] when the
        exchange has no data.
        """
        try:
            rows = await self._rest_call(self.futures_exchange, 'fapiPublicGetKlines', {
                'symbol': self.futures_exchange.market(futures_symbol)['id'],
                'interval': '1m',
                'startTime': -(-start_ms // 60_000) * 60_000,
                'limit': count,
            }, priority=2, weight=1 if count < 100 else 2)
            return self._validate_binance_klines(rows, '1m')
        except Exception as e:
            errors.report('fetcher.fetch_minute_klines', e, f"Minute klines failed for {futures_symbol}")
            return None

    @staticmethod
    def minute_holes(minutes, closed_until: int, window: int = 240, listed_ms: Optional[int] = None) -> List[int]:
        """eng-161: the missing closed minutes inside a 1m buffer (after its first minute, within the last `window`
        minutes up to closed_until) - the holes levels.resample drops 5m / 15m bars for ('1m gaps dropped')."""
        if not closed_until or window <= 0:
            return []
        end = int(closed_until) // 60_000 * 60_000
        start = max(0, end - (window - 1) * 60_000)
        if listed_ms and listed_ms > 0:
            start = max(start, int(listed_ms) // 60_000 * 60_000)
        have = set()
        for candle in minutes or ():
            try:
                ts = int(candle[0])
            except (IndexError, TypeError, ValueError, OverflowError):
                continue
            if start <= ts <= end and ts % 60_000 == 0:
                have.add(ts)
        return [t for t in range(start, end + 1, 60_000) if t not in have]

    async def patch_minute_holes(self, symbol: str, md, now_ms: int) -> int:
        """eng-161: refill the futures 1m holes of a universe coin from REST (a stream reconnect leaves them for good:
        seed_minutes ran only at start-up / join). Returns the minutes still missing afterwards."""
        holes = self.minute_holes(md.minute_klines, md.minute_closed_until,
                                  listed_ms=getattr(md, 'listed_ms', None))
        if not holes:
            return 0
        self.backfill_stats['attempted'] += 1
        count = min(1000, (int(md.minute_closed_until) - holes[0]) // 60_000 + 1)
        rows = await self.fetch_minute_klines(symbol, holes[0] - 1, count)
        if rows:
            before = len(holes)
            md.seed_minutes('futures', [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7]),
                                         float(k[10]), float(k[5])] for k in rows], now_ms)
            after = len(self.minute_holes(md.minute_klines, md.minute_closed_until,
                                          listed_ms=getattr(md, 'listed_ms', None)))
            self.backfill_stats['applied'] += max(0, before - after)
            if after == 0:
                self.backfill_stats['verified'] += 1
            else:
                self.backfill_stats['deferred'] += 1
            return after
        self.backfill_stats['failed'] += 1
        return len(self.minute_holes(md.minute_klines, md.minute_closed_until,
                                     listed_ms=getattr(md, 'listed_ms', None)))

    async def _fetch_oi_history(self, futures_symbol: str) -> List:
        # /futures/data/openInterestHist: weight 0, own limit of 1000 requests / 5 min
        try:
            return await self._rest_call(
                self.futures_exchange, 'fetch_open_interest_history', futures_symbol,
                CONFIG.timeframe.rest_timeframe, None, CONFIG.timeframe.rest_lookback_candles, priority=0, weight=0,
            )
        except RATE_LIMIT_ERRORS:
            raise
        except Exception as e:
            errors.report('fetcher._fetch_oi_history', e, f"OI history skipped for {futures_symbol}")
            return []

    async def _seed_minutes(self, symbol: str, md: MarketData):
        """The streams' 1m history (futures 4h, spot 1h) from REST at start-up / when a coin joins (MarketData.seed_minutes)."""
        now_ms = int(time.time() * 1000)
        spot_symbol = self._spot_symbol_for(symbol)
        jobs = [('futures', symbol, md.minute_klines.maxlen)]
        if spot_symbol:
            jobs.append(('spot', spot_symbol, md.spot_minute_klines.maxlen))
        for market, sym, limit in jobs:
            rows = await self._fetch_klines(market, sym, '1m', limit + 1)
            md.seed_minutes(market, [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7]),
                                      float(k[10]), float(k[5])] for k in rows or []], now_ms)
            # REST OHLCV taker aggregates stay in candle history and are not
            # inserted into the event-flow ring as individual executions.

    async def _seed_oi(self, symbol: str, md: MarketData):
        """
        The last day of 5m OI history (289 points, weight 0): Tier-0's 5m OI change and the entries' 1h OI
        confirmation work from the start (with 3 points every confirmation of the first hour had no OI reading), and
        the OI robot's 24h OI growth (MarketData.oi_5m).
        """
        binance_symbol = self._ccxt_to_binance_symbol(symbol)
        if not binance_symbol:
            return
        try:
            rows = await self._rest_call(self.futures_exchange, 'fapiDataGetOpenInterestHist',
                                         {'symbol': binance_symbol, 'period': '5m', 'limit': 289}, priority=1, weight=0)
        except RATE_LIMIT_ERRORS:
            raise
        except Exception as e:
            errors.report('fetcher._seed_oi', e, f"OI history seed skipped for {symbol}")
            return
        # openInterestHist timestamps are period END times: the OI at that moment
        points = []
        for row in rows or []:
            if not isinstance(row, dict):
                continue
            try:
                event_ms, amount = int(row['timestamp']), float(row['sumOpenInterest'])
            except (KeyError, TypeError, ValueError, OverflowError):
                continue
            if event_ms > 0 and math.isfinite(amount) and amount > 0:
                points.append((event_ms, amount))
        md.seed_oi(points)
        # the same hour (coins) under Binance's live samples in the venue aggregate: agg 1h OI works from the start
        state = self.venue_derivs.setdefault(symbol, {}).setdefault('binance', VenueDeriv())
        merged = dict(p for p in points if p[1]) | dict(state.samples)
        state.samples.clear()
        state.samples.extend(sorted(merged.items())[-state.samples.maxlen:])
        price = md.last_price or self._binance_price(symbol)
        if not state.oi_usd and state.samples and price:
            # audit (2nd part): the venue's weight in the aggregate OI change - 0 until the first live sample made the
            # seeded points count for nothing
            state.oi_ts, coins = state.samples[-1]
            state.oi_usd = coins * price

    def load_htf_background(self, symbol: str):
        """load_htf without waiting for it (at most one request set per coin in flight)."""
        if symbol in self._htf_loading:
            return
        self._htf_loading.add(symbol)
        task = self._spawn(self.load_htf(symbol))
        task.add_done_callback(lambda _t: self._htf_loading.discard(symbol))

    async def load_htf(self, symbol: str) -> bool:
        """
        1h klines (~4 days) and 1h open-interest history of one card coin for the level map (zones.py), refreshed at
        most every zones.htf_refresh_sec. Klines weigh 1 (limit < 100), openInterestHist 0 (own 1000 / 5 min limit).
        """
        md = self.markets.get(symbol)
        binance_symbol = self._ccxt_to_binance_symbol(symbol)
        if md is None or not binance_symbol or time.time() - md.htf_loaded < CONFIG.zones.htf_refresh_sec:
            return False
        n = CONFIG.zones.htf_candles
        try:
            klines, oi, k5, k1d, k30 = await asyncio.gather(
                self._fetch_klines('futures', symbol, '1h', n, priority=1),
                self._rest_call(self.futures_exchange, 'fapiDataGetOpenInterestHist',
                                {'symbol': binance_symbol, 'period': '1h', 'limit': min(n, 500)}, priority=2, weight=0),
                # Request one extra because the newest Binance row is usually
                # still forming and _closed_only drops it. The consumer requires
                # 1,152 closed observations, not 1,151.
                self._fetch_klines('futures', symbol, '5m', 4 * 288 + 1, priority=1),
                # the higher-timeframe range of the scenario card (limit 100-500 weighs 2, 500-1000 weighs 5)
                self._fetch_klines('futures', symbol, '1d', 200, priority=1),
                # Keep 720 closed bars after _closed_only drops the forming row.
                self._fetch_klines('futures', symbol, '1h', 720 + 1, priority=1),
            )
            if not klines or not k5 or not k1d or not k30:
                raise ValueError(f'incomplete validated candle set for {symbol}')
        except Exception as e:
            errors.report('fetcher.load_htf', e, f"1h history failed for {symbol}")
            md.htf_loaded = time.time() - CONFIG.zones.htf_refresh_sec + 300  # retry in 5 min
            return False
        md.htf_klines = [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7]), float(k[10]), float(k[5])]
                         for k in self._closed_only(klines or [])]
        # OI in COINS: in USD a rally with no new contract read as "positions opened" (phantom liquidation clusters)
        md.htf_oi = [(int(r['timestamp']), float(r.get('sumOpenInterest') or 0.0)) for r in (oi or [])]
        md.htf_5m = [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7]), float(k[10]), float(k[5])]
                     for k in self._closed_only(k5 or [])]
        md.htf_1d = [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7])]
                     for k in self._closed_only(k1d or [])]
        md.htf_1h_30d = [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7])]
                         for k in self._closed_only(k30 or [])]
        md.htf_loaded = time.time()
        md.history_version += 1
        return True

    async def chart_candles(self, symbol: str) -> Optional[Dict]:
        """15m and 5m candles of any futures symbol for the web chart (coins no longer in the universe)."""
        binance_symbol = self._ccxt_to_binance_symbol(symbol)
        if not binance_symbol:
            return None
        try:
            k15, k5, k1h = await asyncio.gather(*[
                self._fetch_klines('futures', symbol, tf, 99, priority=0)
                for tf in ('15m', '5m', '1h')])
            if not k15 or not k5 or not k1h:
                raise ValueError(f'incomplete validated chart candles for {symbol}')
        except Exception as e:
            errors.report('fetcher.chart_candles', e, f"Chart candles failed for {symbol}")
            return None
        rows = lambda ks: [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7]), float(k[10]), float(k[5])]
                           for k in ks or []]
        c15 = rows(k15)
        return {'symbol': symbol, 'price': c15[-1][4] if c15 else None, 'atr': None, 'candles_15m': c15,
                'candles_5m': rows(k5), 'candles_1h': rows(k1h), 'zones': [], 'cards': [], 'liquidations': [], 'htf_loaded': 0,
                'note': 'coin is not in the current universe: no level map'}

    async def light_candles(self, symbol: str) -> Optional[Dict]:
        """Fetch closed Binance Futures candles for an external analysis and report insufficient history explicitly."""
        hit = self._light_cache.get(symbol)
        if hit and time.time() - hit[0] < 300:
            return hit[1]
        binance_symbol = self._ccxt_to_binance_symbol(symbol)
        ex = self.futures_exchange
        if not binance_symbol or ex is None or symbol not in (ex.markets or {}):
            return None
        async with self._light_lock:
            hit = self._light_cache.get(symbol)
            if hit and time.time() - hit[0] < 300:
                return hit[1]
            try:
                timeframes = (('15m', 499), ('1h', 499), ('4h', 499), ('1d', 399), ('1w', 99))
                pages = await asyncio.gather(*[
                    self._fetch_klines('futures', symbol, tf, limit, priority=3)
                    for tf, limit in timeframes])
            except Exception as exc:
                errors.report('fetcher.light_candles', exc, f"Light candles failed for {symbol}")
                return {'error': f'Не удалось загрузить историю Binance Futures для {symbol}'}
        def rows(page):
            return [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7])]
                    for k in (page or [])]
        m15, h1, h4, d1, w1 = (rows(page) for page in pages)
        now_ms = time.time() * 1000
        widths = {'15m': 900_000, '1h': 3_600_000, '4h': 14_400_000, '1d': 86_400_000}
        rows_by_tf = {'15m': m15, '1h': h1, '4h': h4, '1d': d1}
        counts = {tf: sum(1 for candle in data if candle[0] + widths[tf] <= now_ms)
                  for tf, data in rows_by_tf.items()}
        required = {'15m': 120, '1h': 120, '4h': 120, '1d': 60}
        missing = [f'{tf} {counts[tf]}/{minimum}' for tf, minimum in required.items()
                   if counts[tf] < minimum]
        if missing:
            return {'error': 'Недостаточно закрытой истории Binance Futures: ' + ', '.join(missing),
                    'counts': counts}
        out = {'m15': m15, 'h1': h1, 'h4': h4, 'd1': d1, 'w1': w1,
               'price': h1[-1][4], 'fetched_at': time.time(), 'counts': counts}
        if len(self._light_cache) > 64:
            self._light_cache.clear()
        self._light_cache[symbol] = (time.time(), out)
        return out

    @staticmethod
    def _closed_only(klines: List) -> List:
        """
        Drop the in-progress candle (and one that closed < 3s ago, which REST may still be completing): frames hold
        closed candles only; a partial REST row taken for a closed one gave candles with a few seconds of volume.
        """
        cutoff = time.time() * 1000 - 3000
        return [k for k in klines if int(k[6]) < cutoff]

    async def _load_frame(self, market: str, futures_symbol: str) -> Tuple[pl.DataFrame, int]:
        """REST candles (closed only) for one market as RAW_SCHEMA plus the open time of the newest one."""
        if market == 'spot':
            klines = self._closed_only(await self._fetch_klines('spot', self._spot_symbol_for(futures_symbol)))
            return self._klines_to_df(klines), self._last_closed_open_time(klines)

        klines, oi_history = await asyncio.gather(
            self._fetch_klines('futures', futures_symbol), self._fetch_oi_history(futures_symbol)
        )
        klines = self._closed_only(klines)
        df = self._attach_oi_history(self._klines_to_df(klines), oi_history)
        return df, self._last_closed_open_time(klines)

    def _new_market_data(self, s: str) -> MarketData:
        return MarketData(
            symbol=s,
            spot_df=empty_raw_frame(),
            futures_df=empty_raw_frame(),
            volume_multiplier=self.get_volume_multiplier(s),
            spot_symbol=self._spot_symbol_for(s) or "",
            listed_ms=int((self.futures_exchange.markets.get(s) or {}).get('info', {}).get('onboardDate') or 0),
        )

    def create_market_data(self, symbols: List[str]) -> Dict[str, MarketData]:
        """Empty MarketData per symbol so streams can start before the REST history arrives."""
        self.markets = {s: self._new_market_data(s) for s in symbols}
        added_at = time.monotonic()
        self._symbol_added_at = {s: added_at for s in symbols}
        self.universe_symbols = set(symbols)
        self._history_status = {}
        self._history_status_versions = {}
        self._history_repair_state = {}
        self.flow.register(symbols)
        self.symbol_map.set_universe({s: self.futures_exchange.markets[s] for s in symbols})
        return self.markets

    def symbol_warmup_remaining_sec(self, symbol: str, duration_sec: float = 60.0) -> float:
        """Seconds remaining in this symbol's post-universe-add warmup window."""
        added_at = self._symbol_added_at.get(symbol)
        return max(0.0, float(duration_sec) - (time.monotonic() - added_at)) if added_at is not None else 0.0

    def flow_venues_of(self, symbol: str) -> set:
        """Mapped trade venues, excluding Hyperliquid unless its native trade channel is live."""
        venues = set(self.symbol_map.venues_of(symbol))
        hl_market = self.symbol_map.by_key.get(symbol, {}).get('hyperliquid')
        hl_stream = self.venue_streams.get('hyperliquid')
        if (hl_market is None or hl_stream is None
                or not hl_stream.dynamic_subscription_active(('trades', hl_market.native))):
            venues.discard('hyperliquid')
        return venues

    def _active_market_data(self, symbol: str, md: MarketData) -> bool:
        """Reject a recovery result for an object that left the active universe while REST was in flight."""
        if hasattr(self, 'markets') and self.markets.get(symbol) is not md:
            return False
        active = getattr(self, 'universe_symbols', None)
        return active is None or symbol in active

    def apply_universe(self, symbols: List[str], keep: Iterable[str] = ()) -> Tuple[List[str], List[str]]:
        """
        Switch to a new universe: new symbols get MarketData, dropped ones are removed unless listed in `keep`
        (open cards finish on the old data). Returns (added, removed); the caller restarts streams and loads history.
        """
        keep = set(keep)
        previous_universe = set(getattr(self, 'universe_symbols', ()))
        self.universe_symbols = set(symbols)
        added = [s for s in symbols if s not in self.markets]
        removed = [s for s in self.markets if s not in symbols and s not in keep]
        newly_active = set(symbols) - previous_universe
        added_at = time.monotonic()
        for s in newly_active:
            self._symbol_added_at[s] = added_at
        for s in added:
            self.markets[s] = self._new_market_data(s)
        for s in removed:
            self.markets.pop(s, None)
            self._symbol_added_at.pop(s, None)
            self.flow.unregister(s)
            self.depth.forget(s)
            self.footprint.disable(s)
            self.whales.forget(s)
            self.rush.forget(s)
            self.venue_derivs.pop(s, None)
        current = set(self.markets)
        status_versions = getattr(self, '_history_status_versions', None)
        if status_versions is None:
            self._history_status_versions = status_versions = {}
        for stale in set(self._history_status) - current:
            self._history_status.pop(stale, None)
            status_versions.pop(stale, None)
        for key in [key for key in self._history_repair_state if key[0] not in current]:
            self._history_repair_state.pop(key, None)
        for s in newly_active:
            # A kept MarketData object may re-enter after being outside the
            # stream universe. Its old health snapshot cannot prove current
            # coverage; force a fresh assessment before reporting it ready.
            self._history_status.pop(s, None)
            status_versions.pop(s, None)
        self.flow.register(added)
        self.symbol_map.set_universe({s: self.futures_exchange.markets[s] for s in self.markets
                                      if s in self.futures_exchange.markets})
        external_data = getattr(self, 'external_data', None)
        if external_data is not None:
            external_data.prune_book_status(self.depth.active())
        return added, removed

    async def _hourly_candles_loop(self):
        """
        1h candles (limit 200 = ~8 days, weight 2) of every universe coin, refreshed a minute after each hour: the
        pools of previous day / week / sessions and the coins' trends must exist for all 300 coins, not only for card
        coins (~600 weight per hour against a ~1400 / minute budget). Waits for the 15m history first (priority).
        """
        cfg = CONFIG.timeframe
        logger.info('1h history loader started')
        while self._running and self.baselines_loaded() < len(self.markets) * 0.9:
            await asyncio.sleep(10)
        while self._running:
            started = time.time()
            expected_open = (int(started) // 3600 - 1) * 3_600_000
            symbols = [s for s, md in self.markets.items()
                       if not md.h1 or md.h1[-1][0] < expected_open]
            logger.info('1h history loader pass: %d symbols', len(symbols))
            sem = asyncio.Semaphore(8)

            async def one(symbol: str):
                binance_symbol = self._ccxt_to_binance_symbol(symbol)
                md = self.markets.get(symbol)
                if not binance_symbol or md is None:
                    return
                parse = lambda rows: [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7]),
                                       float(k[10]), float(k[5])] for k in self._closed_only(rows or [])]
                async with sem:
                    try:
                        # limit 499 weighs 2 like 200 did: the long history of crypto_maniac's 1h systems
                        rows = await self._fetch_klines('futures', symbol, '1h', cfg.long_history_candles, priority=1)
                        rows_15m = await self._fetch_klines('futures', symbol, '15m', cfg.long_history_candles, priority=1)
                    except Exception as e:
                        errors.report('fetcher.candles_1h', e, f"1h / 15m candles failed for {symbol}")
                        return
                if not rows or not rows_15m:
                    errors.report('fetcher.candles_1h', ValueError('empty or invalid validated candle page'),
                                  f"1h / 15m candles failed for {symbol}")
                    return
                # the long histories as float arrays (~28 KB a coin instead of ~150 KB of candle lists: 6 GB box)
                hourly = parse(rows)
                md.h1 = hourly[-cfg.h1_candles:]
                md.h1_long = np.asarray(hourly, dtype=np.float64)
                md.m15_long = np.asarray(parse(rows_15m), dtype=np.float64)
                md.h1_loaded = time.time()
                md.history_version += 1

            await asyncio.gather(*(one(s) for s in symbols))
            if symbols:
                logger.info(f"1h candles loaded for {sum(1 for s in symbols if self.markets.get(s) and self.markets[s].h1)} "
                            f"of {len(symbols)} symbols in {time.time() - started:.0f}s")
            # The histories loaded so far are long-lived: move them out of the cyclic GC's reach. Full (gen 2)
            # collections scanned millions of candle lists and stalled the loop 1-3s (watchdog: 'gc 3.1s (gen 2)');
            # frozen objects are still freed by reference counting when dropped
            logger.debug(f"gc: {gc.get_freeze_count()} objects frozen")
            # next pass one minute after the next full hour (the new 1h candle is closed then)
            now = time.time()
            await asyncio.sleep(max(60.0, 3600 - now % 3600 + 60))

    async def _h4_candles_loop(self):
        """200 closed 4h candles of every universe coin (limit 200, weight 2) after each 4h close and for joining coins."""
        logger.info('4h history loader started')
        while self._running and self.baselines_loaded() < len(self.markets) * 0.9:
            await asyncio.sleep(10)
        while self._running:
            now = time.time()
            slot = int(now // 14_400)
            symbols = [s for s, md in self.markets.items() if md.h4_slot < slot]
            logger.info('4h history loader pass: %d symbols', len(symbols))
            sem = asyncio.Semaphore(4)

            async def one(symbol: str):
                binance_symbol = self._ccxt_to_binance_symbol(symbol)
                md = self.markets.get(symbol)
                if not binance_symbol or md is None:
                    return
                async with sem:
                    try:
                        rows = await self._fetch_klines('futures', symbol, '4h', 200, priority=2)
                    except Exception as e:
                        errors.report('fetcher.candles_4h', e, f"4h candles failed for {symbol}")
                        return
                if not rows:
                    errors.report('fetcher.candles_4h', ValueError('empty or invalid validated candle page'),
                                  f"4h candles failed for {symbol}")
                    return
                # audit D15: the same 8-field schema as the 1h REST candles (quote, taker-buy quote, base volume)
                md.h4 = [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7]), float(k[10]),
                          float(k[5])] for k in self._closed_only(rows or [])]
                md.h4_slot = slot
                md.history_version += 1

            if symbols and now - slot * 14_400 >= 60:
                await asyncio.gather(*(one(s) for s in symbols))
            await asyncio.sleep(300)

    async def _daily_candles_loop(self):
        """
        Up to 500 daily candles per universe coin (weight 5) once per UTC day.
        The live v2 consumers need at most 370 bars; longer legacy strategy
        candidates are quarantined. Keeping the request to the consumed window
        also avoids old corrupt Binance taker-volume fields invalidating an
        otherwise usable daily candle page.
        """
        logger.info('daily history loader started')
        while self._running and self.baselines_loaded() < len(self.markets) * 0.9:
            await asyncio.sleep(10)
        while self._running:
            now = time.time()
            day = int(now // 86400)
            symbols = [s for s, md in self.markets.items() if md.d1_day < day]
            sem = asyncio.Semaphore(4)

            async def one(symbol: str):
                binance_symbol = self._ccxt_to_binance_symbol(symbol)
                md = self.markets.get(symbol)
                if not binance_symbol or md is None:
                    return
                async with sem:
                    try:
                        rows = await self._fetch_klines('futures', symbol, '1d', 500, priority=2)
                    except Exception as e:
                        errors.report('fetcher.candles_1d', e, f"daily candles failed for {symbol}")
                        return
                if not rows:
                    errors.report('fetcher.candles_1d', ValueError('empty or invalid validated candle page'),
                                  f"daily candles failed for {symbol}")
                    return
                md.d1 = [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7])]
                         for k in self._closed_only(rows or [])]
                md.d1_day = day
                md.history_version += 1

            if symbols and now - day * 86400 >= 60:
                await asyncio.gather(*(one(s) for s in symbols))
                logger.info(f"Daily candles: {sum(1 for s in symbols if len(self.markets.get(s).d1 or []) >= 202) if symbols else 0}"
                            f" of {len(symbols)} coins have >= 202 closed days")
                # review: what the detectors actually get - closed unique days, gaps, the span (limit 1500)
                stats = []
                for s_ in symbols:
                    d1 = (self.markets.get(s_) or MarketData(symbol=s_)).d1 or []
                    ts = [int(c[0]) for c in d1]
                    stats.append((len(ts), len(set(ts)), sum(1 for a_, b_ in zip(ts, ts[1:]) if b_ - a_ != 86_400_000),
                                  ts[0] if ts else None, ts[-1] if ts else None))
                if stats:
                    lens = sorted(x[0] for x in stats)
                    longest = max(stats, key=lambda x: x[0])
                    logger.info(f"Daily candles: length min {lens[0]} / median {lens[len(lens) // 2]} / max {lens[-1]}, "
                                f"{sum(1 for x in stats if x[0] >= 1500)} coins with 1500, duplicates in "
                                f"{sum(1 for x in stats if x[1] != x[0])}, gaps in {sum(1 for x in stats if x[2])}; "
                                f"longest {time.strftime('%Y-%m-%d', time.gmtime(longest[3] / 1000)) if longest[3] else '-'}"
                                f" .. {time.strftime('%Y-%m-%d', time.gmtime(longest[4] / 1000)) if longest[4] else '-'}")
            await asyncio.sleep(300)

    async def _dominance_loop(self):
        """
        BTC and USDT dominance (CoinGecko /global, free, no key) every 5 minutes: rising together = risk-off, falling
        together = money into altcoins (practice, not a measured rule: journaled as `_dom` on every entry until the
        journal can judge it; the archive has no dominance history).
        """
        import urllib.error
        import urllib.request
        url = 'https://api.coingecko.com/api/v3/global'
        backoff = 0
        while self._running:
            try:
                def fetch():
                    req = urllib.request.Request(url, headers={'User-Agent': 'edgehunter'})
                    with safe_urlopen(req, timeout=CONFIG.rest.total_timeout_sec) as resp:
                        return json.load(resp)
                payload = await asyncio.to_thread(fetch)
                if not isinstance(payload, dict):
                    raise ValueError(f'CoinGecko /global answered {str(payload)[:150]}')
                data = payload.get('data') or {}
                pct = data.get('market_cap_percentage') or {}
                if 'btc' in pct and 'usdt' in pct:
                    self.dominance.append((time.time(), float(pct['btc']), float(pct['usdt'])))
                backoff = 0
            except urllib.error.HTTPError as e:
                # CoinGecko's free endpoint returns 429 when a restart wave or
                # another caller shares the IP.  Honour Retry-After and stop
                # retrying every five minutes until the window expires.
                try:
                    retry_after = int(e.headers.get('Retry-After', '0') or 0)
                except (TypeError, ValueError):
                    retry_after = 0
                backoff = min(3600, max(300, retry_after, backoff * 2 or 300))
                errors.report('fetcher.dominance', e, f'cooldown {backoff}s')
            except Exception as e:
                backoff = 300
                errors.report('fetcher.dominance', e, f'retry in {backoff}s')
            await asyncio.sleep(backoff or 300)

    async def _external_loop(self):
        """
        eng-72, public sources off the Binance REST budget (urllib in a thread; the funding interval is already handled:
        _funding_info normalises every rate to 8h):
        - ForexFactory's week calendar hourly (macro_calendar.LIVE: USD high / medium events; the high ones join the
          entry blackout, the briefing lists them);
        - Deribit every 5 min: DVOL (30-day implied volatility) of BTC / ETH, and every 30 min the option open interest
          by strike of the nearest expiries (self.options: context for the briefing - unproven as levels).
        """
        import urllib.request
        import macro_calendar

        def get(url):
            req = urllib.request.Request(url, headers={'User-Agent': 'edgehunter'})
            with safe_urlopen(req, timeout=CONFIG.rest.total_timeout_sec) as resp:
                return json.load(resp)
        last = {'cal': 0.0, 'strikes': 0.0, 'official': 0.0}
        while self._running:
            now = time.time()
            if now - last['official'] > 6 * 3600:
                # eng-168t: the official schedules (BLS / ISM / FOMC) - the blackout's primary source
                last['official'] = now
                try:
                    import official_calendar
                    st = await asyncio.to_thread(official_calendar.refresh)
                    logger.info("Official calendar: " + ', '.join(
                        f"{k} {v.get('n', 0)} ev" + (f" ERR {v['error']}" if v.get('error') else '')
                        for k, v in st['sources'].items()))
                except Exception as e:
                    errors.report('fetcher.official_calendar', e)
            if now - last['cal'] > 3600:
                # cached on disk: the feed answers 429 to frequent callers (each restart refetched it)
                cache = os.path.join('models', 'ff_calendar.json')
                try:
                    if os.path.exists(cache) and now - os.path.getmtime(cache) < 3 * 3600:
                        with open(cache, encoding='utf-8') as fh:
                            rows = json.load(fh)
                    else:
                        rows = await asyncio.to_thread(get, 'https://nfs.faireconomy.media/ff_calendar_thisweek.json')
                        from storage import atomic_write
                        atomic_write(cache, json.dumps(rows).encode('utf-8'))
                    macro_calendar.set_live(rows, os.path.getmtime(cache) if os.path.exists(cache) else None)
                except Exception as e:
                    errors.report('fetcher.calendar', e)
                last['cal'] = now                      # a failure waits an hour too (429)
            for cur in ('BTC', 'ETH'):
                try:
                    end = int(now * 1000)
                    d = await asyncio.to_thread(get, 'https://www.deribit.com/api/v2/public/get_volatility_index_data'
                                                f'?currency={cur}&resolution=3600&start_timestamp={end - 26 * 3_600_000}'
                                                f'&end_timestamp={end}')
                    data = (d.get('result') or {}).get('data') or []
                    if data:
                        o = self.options.setdefault(cur, {})
                        o['dvol'], o['dvol_24h'] = data[-1][4], data[0][4]
                    if now - last['strikes'] > 1800:
                        b = await asyncio.to_thread(get, 'https://www.deribit.com/api/v2/public/get_book_summary_by_'
                                                    f'currency?currency={cur}&kind=option')
                        self.options.setdefault(cur, {})['strikes'] = _top_strikes(b.get('result') or [])
                except Exception as e:
                    errors.report('fetcher.deribit', e, cur)
            if now - last['strikes'] > 1800:
                last['strikes'] = now
            await asyncio.sleep(300)

    def htf_bias(self, md: 'MarketData', now_ms: float) -> Optional[Dict]:
        """The top-down bias of the coin and of BTC (strategies/bias.py) from their closed daily / 4h / weekly candles:
        {'coin': {...}, 'btc': {...}, 'range_mid': the coin's 20-day range middle}."""
        from strategies import bias as htf
        try:
            out = {}
            cache = self.__dict__.setdefault('_bias_cache', {})
            for tag, m in (('coin', md), ('btc', self.markets.get('BTC/USDT:USDT'))):
                if m is None:
                    continue
                # the daily / 4h / weekly part changes only when one of those candles closes (every 4h boundary is
                # also the day's and the week's) or the lists are reloaded: cached.
                key = (m.symbol, int(now_ms // 14_400_000), len(m.d1), len(m.h4), len(m.w1),
                       m.d1[-1][0] if m.d1 else 0, m.h4[-1][0] if m.h4 else 0, m.w1[-1][0] if m.w1 else 0)
                hit = cache.get(m.symbol) if isinstance(m, MarketData) else None
                if hit is not None and hit[0] == key:
                    part = hit[1]
                else:
                    st = htf.state(htf.closed(list(m.d1), 86_400_000, now_ms),
                                   htf.closed(list(m.h4), 14_400_000, now_ms),
                                   htf.closed(list(m.w1), 7 * 86_400_000, now_ms))
                    part = (htf.describe(st, htf.bias_of(st)), htf.bias_of(st, daily_method=True), htf.range_mid(st))
                    if isinstance(m, MarketData):        # not a briefing proxy (spliced history) under the coin
                        cache[m.symbol] = (key, part)
                out[tag] = dict(part[0])
                out[tag]['bias_daily'] = part[1]     # the tide of daily methods
                if tag == 'coin':
                    out['range_mid'] = part[2]
            return out
        except Exception as e:
            errors.report('fetcher.htf_bias', e, md.symbol)
            return None

    def dominance_reading(self) -> Optional[Dict]:
        """{btc_d, usdt_d, btc_d_1h, usdt_d_1h, btc_d_4h, usdt_d_4h} (changes in percentage points) or None."""
        if not self.dominance:
            return None
        now, btc, usdt = self.dominance[-1]
        out = {'btc_d': round(btc, 3), 'usdt_d': round(usdt, 3)}
        for tag, sec in (('1h', 3600), ('4h', 14400)):
            past = [x for x in self.dominance if now - x[0] >= sec - 150]
            if past:
                out[f'btc_d_{tag}'] = round(btc - past[-1][1], 3)
                out[f'usdt_d_{tag}'] = round(usdt - past[-1][2], 3)
        return out

    async def _day_pocs_loop(self):
        """
        Each universe coin's POCs of its last 4 completed UTC days, from 5 days of 5m candles (limit 1440, weight 10),
        once per UTC day a few minutes after the close and for coins that join (~700 weight a day).
        """
        from zones import day_poc
        while self._running and self.baselines_loaded() < len(self.markets) * 0.9:
            await asyncio.sleep(10)
        while self._running:
            now = time.time()
            day = int(now // 86400)
            symbols = [s for s, md in self.markets.items() if md.day_pocs_day < day]
            sem = asyncio.Semaphore(2)

            async def one(symbol: str):
                binance_symbol = self._ccxt_to_binance_symbol(symbol)
                md = self.markets.get(symbol)
                if not binance_symbol or md is None:
                    return
                async with sem:
                    try:
                        rows = await self._fetch_klines('futures', symbol, '5m', 1440, priority=2)
                    except Exception as e:
                        errors.report('fetcher.day_pocs', e, f"5m candles failed for {symbol}")
                        return
                if not rows:
                    errors.report('fetcher.day_pocs', ValueError('empty or invalid validated candle page'),
                                  f"5m candles failed for {symbol}")
                    return
                candles = [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7])]
                           for k in self._closed_only(rows or [])]
                md.day_pocs = day_poc(candles, day * 86_400_000)
                md.day_pocs_day = day

            if symbols and now - day * 86400 >= 180:
                await asyncio.gather(*(one(s) for s in symbols))
                logger.info(f"Day POCs: {sum(1 for s in symbols if self.markets.get(s) and self.markets[s].day_pocs)}"
                            f" of {len(symbols)} coins")
            await asyncio.sleep(300)

    async def _weekly_candles_loop(self):
        """
        Weekly candles of every universe coin (limit 60, weight 1): the weekly trend reference (weekly_ref), loaded
        once per weekly candle (Monday 00:00 UTC) and for coins that join; hourly check, ~150 weight a week.
        """
        from strategies.structure import weekly_ref
        while self._running and self.baselines_loaded() < len(self.markets) * 0.9:
            await asyncio.sleep(10)
        while self._running:
            now = time.time()
            week_start = (now // 86400 - (now // 86400 + 3) % 7) * 86400      # this week's Monday 00:00 UTC
            symbols = [s for s, md in self.markets.items() if md.w1_loaded < week_start + 60]
            sem = asyncio.Semaphore(4)

            async def one(symbol: str):
                binance_symbol = self._ccxt_to_binance_symbol(symbol)
                md = self.markets.get(symbol)
                if not binance_symbol or md is None:
                    return
                async with sem:
                    try:
                        rows = await self._fetch_klines('futures', symbol, '1w', 60, priority=2)
                    except Exception as e:
                        errors.report('fetcher.candles_1w', e, f"weekly candles failed for {symbol}")
                        return
                if not rows:
                    errors.report('fetcher.candles_1w', ValueError('empty or invalid validated candle page'),
                                  f"weekly candles failed for {symbol}")
                    return
                closed = self._closed_only(rows or [])
                md.w1_ref = weekly_ref([float(k[4]) for k in closed])
                md.w1 = [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7])] for k in closed]
                md.w1_loaded = time.time()
                md.history_version += 1

            if symbols and now >= week_start + 60:
                await asyncio.gather(*(one(s) for s in symbols))
                logger.info(f"Weekly trend: {sum(1 for s in symbols if self.markets.get(s) and self.markets[s].w1_ref)} "
                            f"of {len(symbols)} coins have >= {CONFIG.strategies.trend_w_ema} closed weeks")
            await asyncio.sleep(3600)

    async def _seasonal_loop(self):
        """
        Each coin's time-of-day volume / volatility profile from its last 4 weeks of 1h candles (limit 672, weight 5),
        once a day after the 15m history (indicators.seasonal_factors): Tier-0's RVOL and z-scores compare a minute
        with the same hour instead of the flat 24h average. New coins get theirs on the next pass.
        """
        while self._running and self.baselines_loaded() < len(self.markets) * 0.9:
            await asyncio.sleep(10)
        while self._running:
            started = time.time()
            sem = asyncio.Semaphore(4)

            async def one(symbol: str):
                md = self.markets.get(symbol)
                if md is None:
                    return
                async with sem:
                    rows = await self._fetch_klines('futures', symbol, '1h', 672)
                md.season = seasonal_factors([[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]),
                                               float(k[7]), float(k[10]), float(k[5])] for k in self._closed_only(rows or [])])

            await asyncio.gather(*(one(s) for s in list(self.markets)))
            logger.info(f"Seasonal profiles: {sum(1 for md in self.markets.values() if md.season)} of "
                        f"{len(self.markets)} coins in {time.time() - started:.0f}s")
            await asyncio.sleep(24 * 3600)

    def baselines_loaded(self) -> int:
        return sum(1 for md in self.markets.values() if md.baseline_ready)

    @staticmethod
    def _history_rows(md: MarketData, timeframe: str) -> List:
        if timeframe == '1m':
            return [r for r in md.minute_klines if r[0] <= md.minute_closed_until]
        if timeframe == '5m':
            return md.htf_5m
        if timeframe == '15m':
            return md.m15_long
        if timeframe == '1h':
            return md.h1_long if len(md.h1_long) else md.h1
        if timeframe == '4h':
            return md.h4
        if timeframe == '1d':
            return md.d1
        if timeframe == '1w':
            return md.w1
        return []

    @staticmethod
    def _history_requirements(timeframe: str) -> Tuple[int, int]:
        # Requirements are bounded to the history actually retained/consumed by
        # the live pipeline; they do not assert full instrument lifetime history.
        return {
            '1m': (240, 600), '5m': (1152, 1200), '15m': (200, 502),
            '1h': (200, 672), '4h': (30, 202), '1d': (200, 500), '1w': (20, 60),
        }[timeframe]

    def _baseline_frame_validated(self, symbol: str, frame: pl.DataFrame) -> bool:
        assessed = self._baseline_frame_assessment(symbol, frame)
        return assessed['state'] in ('READY', 'LISTING_TOO_RECENT')

    def _baseline_frame_assessment(self, symbol: str, frame: pl.DataFrame) -> Dict:
        from history_coverage import coverage

        timeframe = CONFIG.timeframe.rest_timeframe
        if frame is None or frame.is_empty():
            return {'timeframe': timeframe, 'state': 'LOADING', 'ready': False, 'missing_bars': 0,
                    'gaps': [], 'invalid_bars': 0, 'latest_closed_ms': None, 'quality': 'RECOVERING'}
        required, calculation_bars = self._history_requirements(timeframe)
        rows = frame.select(['timestamp', 'open', 'high', 'low', 'close', 'volume']).iter_rows()
        market = self.futures_exchange.markets.get(symbol) or {}
        listed_ms = (market.get('info') or {}).get('onboardDate')
        assessed = coverage(rows, timeframe, int(time.time() * 1000), required=required,
                            calculation_bars=calculation_bars, listed_ms=listed_ms)
        assessed['quality'] = 'VALID_COMPLETE' if assessed['state'] == 'READY' else \
            'VALID_PARTIAL' if assessed['state'] == 'LISTING_TOO_RECENT' else 'RECOVERING'
        return assessed

    def _assess_history(self, symbol: str, md: MarketData, error: Optional[str] = None) -> Dict:
        from history_coverage import coverage

        now_ms = int(time.time() * 1000)
        # Coverage scans multiple retained frames for every active symbol.
        # The recovery loop, scanner and health endpoint can ask for the same
        # assessment several times in one pass; repeating the full row walk on
        # the event loop caused multi-second stalls. Reuse only an assessment
        # for the same candle revision, and for at most 3 seconds. This is a
        # freshness bound on the quality summary, not a substitute for data.
        cached = self._history_status.get(symbol)
        if (error is None and cached is not None
                and getattr(self, '_history_status_versions', {}).get(symbol) == md.history_version
                and 0 <= now_ms - int(cached.get('assessed_ms') or 0) < 3_000):
            return dict(cached)
        market = self.futures_exchange.markets.get(symbol) or {}
        listed_ms = (market.get('info') or {}).get('onboardDate') or md.listed_ms
        active = ('1m', '15m', '1h', '4h', '1d', '1w')
        if CONFIG.timeframe.rest_timeframe not in active:
            active += (CONFIG.timeframe.rest_timeframe,)
        if md.htf_loaded or md.htf_5m:
            active += ('5m',)
        timeframes = {}
        for tf in active:
            required, _ = self._history_requirements(tf)
            part = coverage(self._history_rows(md, tf), tf, now_ms, required=required,
                            calculation_bars=min(required, 200), listed_ms=listed_ms)
            repair = self._history_repair_state.get((symbol, tf), {})
            state = part['state']
            if state == 'READY':
                quality_state = 'VALID_COMPLETE'
            elif state == 'LISTING_TOO_RECENT':
                quality_state = 'VALID_PARTIAL'
            elif (int(repair.get('attempts', 0)) >= self.HISTORY_RECOVERY_MAX_ATTEMPTS
                  and not self._history_recovery_available(repair)):
                quality_state = 'UNAVAILABLE'
            elif (not md.baseline_ready and int(self._history_repair_state.get((symbol, 'baseline'), {}).get('attempts', 0))
                  >= self.HISTORY_RECOVERY_MAX_ATTEMPTS and not self._history_recovery_available(
                    self._history_repair_state.setdefault((symbol, 'baseline'), {'attempts': 0}))):
                quality_state = 'UNAVAILABLE'
            elif not md.baseline_ready:
                quality_state = 'RECOVERING'
            else:
                quality_state = 'RECOVERING'
            timeframes[tf] = {**part, 'quality': quality_state,
                              'last_attempt_ms': int(repair.get('last_attempt', 0) * 1000) or None,
                              'attempts': int(repair.get('attempts', 0)),
                              'last_error': repair.get('error')}
        base_tf = CONFIG.timeframe.rest_timeframe
        if base_tf in timeframes:
            frame_quality = self._baseline_frame_assessment(symbol, md.futures_df)
            if md.incomplete['futures']:
                frame_quality.update(state='DATA_GAP', ready=False, quality='RECOVERING',
                                     missing_bars=max(frame_quality['missing_bars'], len(md.incomplete['futures'])))
            existing = timeframes[base_tf]
            existing['long_history_quality'] = existing['quality']
            frame_state = frame_quality['quality']
            if frame_state in ('VALID_COMPLETE', 'VALID_PARTIAL'):
                existing.update(frame_quality)
            else:
                base_repair = self._history_repair_state.get((symbol, 'base_frame'), {})
                existing.update(frame_quality)
                existing['attempts'] = int(base_repair.get('attempts', 0))
                existing['last_attempt_ms'] = int(base_repair.get('last_attempt', 0) * 1000) or None
                existing['quality'] = ('UNAVAILABLE' if int(base_repair.get('attempts', 0))
                                       >= self.HISTORY_RECOVERY_MAX_ATTEMPTS and
                                       not self._history_recovery_available(base_repair) else 'RECOVERING')
                existing['last_error'] = md.baseline_error or base_repair.get('error') or existing.get('last_error')
        required_ready = all(v['quality'] in ('VALID_COMPLETE', 'VALID_PARTIAL') for v in timeframes.values())
        md.history_validated = required_ready
        if required_ready and md.baseline_ready:
            state = 'VALID_COMPLETE' if all(v['quality'] == 'VALID_COMPLETE' for v in timeframes.values()) else 'VALID_PARTIAL'
        elif not md.baseline_ready:
            state = 'RECOVERING'
        elif any(v['quality'] == 'UNAVAILABLE' for v in timeframes.values()):
            state = 'UNAVAILABLE'
        elif any(v['quality'] == 'RECOVERING' for v in timeframes.values()):
            state = 'RECOVERING'
        else:
            state = 'VALID_PARTIAL'
        status = {'ready': required_ready and md.baseline_ready, 'state': state,
                  'progress_pct': round(sum(v['progress_pct'] for v in timeframes.values()) / max(1, len(timeframes)), 1),
                  'assessed_ms': now_ms, 'timeframes': timeframes, 'error': error}
        self._history_status[symbol] = status
        versions = getattr(self, '_history_status_versions', None)
        if versions is None:
            self._history_status_versions = versions = {}
        versions[symbol] = md.history_version
        return status

    def history_status(self, symbol: str) -> Dict:
        """Current per-symbol candle coverage; ready covers only configured live windows."""
        md = self.markets.get(symbol)
        if md is None:
            return {'ready': False, 'state': 'UNAVAILABLE', 'reason': 'outside_universe',
                    'progress_pct': 0, 'timeframes': {}}
        return self._assess_history(symbol, md)

    def update_base_frame_quality(self, symbol: str, assessment: Dict) -> None:
        """Publish the scan-frame contract immediately so health never waits for the slower recovery poll."""
        md = self.markets.get(symbol)
        if md is None:
            return
        timeframe = CONFIG.timeframe.rest_timeframe
        status = self._history_status.setdefault(symbol, {'ready': False, 'state': 'RECOVERING',
                                                           'timeframes': {}, 'assessed_ms': int(time.time() * 1000)})
        expected_timeframes = ['1m', '15m', '1h', '4h', '1d', '1w']
        if timeframe not in expected_timeframes:
            expected_timeframes.append(timeframe)
        if md.htf_loaded or md.htf_5m:
            expected_timeframes.append('5m')
        for tf in expected_timeframes:
            status.setdefault('timeframes', {}).setdefault(tf, {'timeframe': tf, 'state': 'LOADING',
                                                                 'quality': 'RECOVERING', 'missing_bars': 0,
                                                                 'last_error': None})
        repair = self._history_repair_state.get((symbol, timeframe), {})
        part = dict(assessment)
        # Scanner._frame_quality returns the coverage state (READY /
        # LISTING_TOO_RECENT), while REST assessments also add `quality`.
        # Normalize both representations here so state=READY cannot coexist
        # with quality=RECOVERING.
        state_quality = {'READY': 'VALID_COMPLETE', 'LISTING_TOO_RECENT': 'VALID_PARTIAL'}
        assessed_quality = assessment.get('quality') or state_quality.get(assessment.get('state'))
        if assessed_quality not in ('VALID_COMPLETE', 'VALID_PARTIAL', 'UNAVAILABLE', 'RECOVERING'):
            assessed_quality = 'RECOVERING'
        part.update({'quality': assessed_quality,
                     'attempts': int(repair.get('attempts', 0)),
                     'last_attempt_ms': int(repair.get('last_attempt', 0) * 1000) or None,
                     'last_error': md.baseline_error or repair.get('error')})
        status.setdefault('timeframes', {})[timeframe] = part
        qualities = [value.get('quality') for value in status['timeframes'].values()]
        status['ready'] = bool(qualities) and all(q in ('VALID_COMPLETE', 'VALID_PARTIAL') for q in qualities)
        if not status['ready']:
            status['state'] = 'UNAVAILABLE' if 'UNAVAILABLE' in qualities else 'RECOVERING'
        elif 'VALID_PARTIAL' in qualities:
            status['state'] = 'VALID_PARTIAL'
        else:
            status['state'] = 'VALID_COMPLETE'
        status['assessed_ms'] = int(time.time() * 1000)
        md.baseline_validated = part['quality'] in ('VALID_COMPLETE', 'VALID_PARTIAL')
        md.history_validated = status['ready']

    def history_diagnostics(self) -> Dict:
        """Compact health summary; detailed rows are capped to avoid large websocket/API payloads."""
        states, by_tf, unready = {}, {}, []
        expected = self.universe_symbols
        now_ms = int(time.time() * 1000)
        partial_symbols = []
        current_readings = {symbol: self._history_status.get(symbol) for symbol in expected}
        current_markets = [self.markets[s] for s in expected if s in self.markets]
        for symbol, reading in current_readings.items():
            if reading is None:
                reading = {'state': 'RECOVERING', 'ready': False, 'timeframes': {}}
            state = str(reading.get('state', 'UNKNOWN'))
            states[state] = states.get(state, 0) + 1
            if state == 'VALID_PARTIAL':
                md = self.markets.get(symbol)
                listed_ms = int(getattr(md, 'listed_ms', 0) or 0) or None
                timeframes = reading.get('timeframes') or {}
                partial_symbols.append({
                    'symbol': symbol,
                    'listed_ms': listed_ms,
                    'listing_age_days': round(max(0, now_ms - listed_ms) / 86_400_000, 3)
                    if listed_ms else None,
                    'incomplete_timeframes': {
                        tf: {'quality': part.get('quality'), 'missing_bars': int(part.get('missing_bars', 0))}
                        for tf, part in timeframes.items() if part.get('quality') != 'VALID_COMPLETE'
                    },
                })
            if not reading.get('timeframes') and len(unready) < 50:
                unready.append({'symbol': symbol, 'timeframe': 'history', 'state': state,
                                'missing_bars': 0, 'last_error': getattr(self.markets.get(symbol), 'baseline_error', None)})
            for timeframe, part in reading.get('timeframes', {}).items():
                quality_state = str(part.get('quality', 'UNKNOWN'))
                if quality_state in ('VALID_COMPLETE', 'VALID_PARTIAL'):
                    continue
                counts = by_tf.setdefault(timeframe, {})
                counts[quality_state] = counts.get(quality_state, 0) + 1
                if len(unready) < 50:
                    unready.append({'symbol': symbol, 'timeframe': timeframe, 'state': quality_state,
                                    'missing_bars': int(part.get('missing_bars', 0)),
                                    'last_error': part.get('last_error')})
        if not expected or any(self._history_status.get(s) is None for s in expected):
            overall = 'RECOVERING'
        elif states.get('UNAVAILABLE'):
            overall = 'UNAVAILABLE'
        elif states.get('RECOVERING'):
            overall = 'RECOVERING'
        elif states.get('VALID_PARTIAL'):
            overall = 'VALID_PARTIAL'
        else:
            overall = 'VALID_COMPLETE'
        return {'state': overall, 'ok': bool(expected) and overall in ('VALID_COMPLETE', 'VALID_PARTIAL'),
                'symbols_expected': len(expected), 'symbols_assessed': sum(1 for s in expected if s in self._history_status),
                'active_universe_count': len(expected), 'partial_symbols': partial_symbols,
                'stale_status_entries': len(set(self._history_status) - expected), 'states': states,
                'baseline_attempted': sum(bool(md.baseline_attempted) for md in current_markets),
                'baseline_loading': sum(bool(md.baseline_loading) for md in current_markets),
                'baseline_loaded': sum(bool(md.baseline_loaded) for md in current_markets),
                'baseline_validated': sum(bool(md.baseline_validated) for md in current_markets),
                'history_validated': sum(bool(md.history_validated) for md in current_markets),
                'incomplete_timeframes': by_tf, 'unready': unready,
                'recovery': dict(self.history_recovery_stats),
                'last_recovery_error': self.history_recovery_last_error,
                'background_task_failures': dict(list(getattr(self, '_task_failures', {}).items())[-20:])}

    def kline_diagnostics(self) -> Dict:
        return {'buckets_published': sum(md.kline_buckets_published for md in self.markets.values()),
                'buckets_incomplete': sum(md.kline_buckets_incomplete for md in self.markets.values()),
                'events_seen': sum(md.kline_events_seen for md in self.markets.values()),
                'events_valid': sum(md.kline_events_valid for md in self.markets.values()),
                'events_rejected': sum(md.kline_events_invalid for md in self.markets.values()),
                'symbols_with_rejections': sum(1 for md in self.markets.values() if md.kline_events_invalid),
                'last_exchange_ms': max((md.kline_last_exchange_ms for md in self.markets.values()), default=0) or None,
                'last_event_ms': max((md.kline_last_exchange_ms for md in self.markets.values()), default=0) or None,
                'last_candle_open_ms': max((md.kline_last_candle_open_ms for md in self.markets.values()), default=0) or None,
                'last_candle_close_ms': max((md.kline_last_candle_close_ms for md in self.markets.values()), default=0) or None,
                'last_receive_ms': max((md.kline_last_receive_ms for md in self.markets.values()), default=0) or None,
                'last_latency_ms': next((md.kline_last_latency_ms for md in self.markets.values()
                                         if md.kline_last_receive_ms == max((x.kline_last_receive_ms for x in self.markets.values()), default=0)), None)}

    async def _recover_history_window(self, symbol: str, md: MarketData, timeframe: str) -> Dict:
        """Fetch one bounded Binance history window, merge idempotently, then verify coverage again."""
        _, limit = self._history_requirements(timeframe)
        state = self._history_repair_state.setdefault((symbol, timeframe), {'attempts': 0})
        if not self._history_recovery_available(state):
            return self._assess_history(symbol, md, state.get('error') or 'retry_budget_exhausted')
        state['last_attempt'] = time.time()
        state['attempts'] = int(state.get('attempts', 0)) + 1
        state['total_attempts'] = int(state.get('total_attempts', 0)) + 1
        self.history_recovery_stats['requests'] += 1
        try:
            current = self._assess_history(symbol, md)['timeframes'].get(timeframe, {})
            step = {'1m': 60_000, '5m': 300_000, '15m': 900_000, '1h': 3_600_000,
                    '4h': 14_400_000, '1d': 86_400_000, '1w': 604_800_000}[timeframe]
            gap = (current.get('gaps') or [None])[0] if current.get('state') == 'DATA_GAP' else None
            if gap:
                # Binance's documented startTime/endTime range lets us request
                # only the missing segment. Bound each repair page so long gaps
                # make incremental progress under the shared REST weight gate.
                gap_start = int(gap['start_ms'])
                count = min(1000, int(gap['missing_bars']))
                gap_end = gap_start + (count - 1) * step
                exchange = self.futures_exchange
                market = exchange.market(symbol)
                rows = await self._rest_call(exchange, 'fapiPublicGetKlines', {
                    'symbol': market['id'], 'interval': timeframe, 'startTime': gap_start,
                    'endTime': gap_end + step - 1, 'limit': count,
                }, priority=2, weight=1 if count < 100 else 2 if count < 500 else 5)
                normalized = self._validate_binance_klines(rows, timeframe)
                now_ms = int(time.time() * 1000)
                closed = [r for r in normalized if int(r[6]) < now_ms - 3000]
                expected = list(range(gap_start, gap_end + step, step))
                if [int(r[0]) for r in closed] != expected:
                    raise ValueError(f'incomplete backfill page: expected {len(expected)} {timeframe} bars, received {len(closed)}')
            else:
                rows = await self._fetch_klines('futures', symbol, timeframe, limit, priority=2)
                normalized = self._validate_binance_klines(rows, timeframe)
                now_ms = int(time.time() * 1000)
                closed = [r for r in normalized if int(r[6]) < now_ms - 3000]
            if not rows:
                raise ValueError(f'empty Binance {timeframe} response')
            if not closed:
                raise ValueError(f'no closed Binance {timeframe} rows')
            if not self._active_market_data(symbol, md):
                state.update(error='symbol_left_active_universe')
                return {'ready': False, 'state': 'UNAVAILABLE', 'error': state['error'], 'timeframes': {}}
            parsed = [[int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4]),
                       float(k[7]), float(k[10]), float(k[5])] for k in closed]
            if timeframe == '1m':
                md.seed_minutes('futures', parsed, now_ms)
            else:
                existing = self._history_rows(md, timeframe)
                merged = {int(r[0]): list(r) for r in existing}
                if timeframe == '1d':
                    merged.update({int(r[0]): [*r[:5], r[5]] for r in parsed})
                    result = [merged[t] for t in sorted(merged)][-limit:]
                    md.d1 = result
                else:
                    merged.update({int(r[0]): r for r in parsed})
                    result = [merged[t] for t in sorted(merged)][-limit:]
                    if timeframe == '5m':
                        md.htf_5m = result
                    elif timeframe == '15m':
                        md.m15_long = np.asarray(result, dtype=np.float64)
                    elif timeframe == '1h':
                        md.h1 = result[-200:]
                        md.h1_long = np.asarray(result, dtype=np.float64)
                    elif timeframe == '4h':
                        md.h4 = result
                    elif timeframe == '1w':
                        md.w1 = [[*r[:5], r[5]] for r in result]
                        from strategies.structure import weekly_ref
                        md.w1_ref = weekly_ref([float(r[4]) for r in md.w1])
                        md.w1_loaded = time.time()
            md.history_version += 1
            assessed = self._assess_history(symbol, md)
            part = assessed['timeframes'].get(timeframe, {})
            if part.get('quality') in ('VALID_COMPLETE', 'VALID_PARTIAL'):
                state.update(attempts=0, next_attempt=0.0, error=None, exhausted=False, exhausted_at=None)
                self.history_recovery_stats['recovered'] += 1
            else:
                self._history_retry_after_attempt(state, f'post_fetch_{part.get("state", "unknown")}')
                self.history_recovery_stats['incomplete'] += 1
            return assessed
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Network/timeout/rate-limit and malformed-content errors are job-local.
            # Cancellation remains control flow and is intentionally not caught.
            self._record_history_recovery_failure(symbol, timeframe, exc)
            return self._assess_history(symbol, md, self._history_repair_state[(symbol, timeframe)]['error'])

    async def _recover_baseline(self, symbol: str, md: MarketData) -> bool:
        """Retry a failed/empty cold-start frame load as an isolated recovery job."""
        state = self._history_repair_state.setdefault((symbol, 'baseline'), {'attempts': 0})
        if not self._history_recovery_available(state):
            return False
        state['attempts'] = int(state.get('attempts', 0)) + 1
        state['total_attempts'] = int(state.get('total_attempts', 0)) + 1
        state['last_attempt'] = time.time()
        md.baseline_attempted = True
        md.baseline_loading = True
        self.history_recovery_stats['requests'] += 1
        try:
            async with self._backfill_semaphore:
                (spot_df, spot_final), (futures_df, futures_final) = await asyncio.gather(
                    self._load_frame('spot', symbol), self._load_frame('futures', symbol))
            if futures_df is None or futures_df.is_empty():
                raise ValueError('baseline recovery returned no futures candles')
            if not self._active_market_data(symbol, md):
                state.update(error='symbol_left_active_universe')
                return False
            md.spot_df, md.futures_df = spot_df, futures_df
            md.finalized_until = {'spot': max(md.finalized_until['spot'], spot_final),
                                  'futures': max(md.finalized_until['futures'], futures_final)}
            await asyncio.gather(self._seed_oi(symbol, md), self._seed_minutes(symbol, md))
            md.history_version += 1
            md.baseline_loaded = md.baseline_ready = True
            md.baseline_error = None
            md.baseline_validated = self._baseline_frame_validated(symbol, futures_df)
            self._history_repair_state.pop((symbol, 'baseline'), None)
            self.history_recovery_stats['recovered'] += 1
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            md.baseline_error = f'{type(exc).__name__}: {exc}'[:500]
            self._record_history_recovery_failure(symbol, 'baseline', exc)
            return False
        finally:
            md.baseline_loading = False

    async def _recover_base_frame(self, symbol: str, md: MarketData) -> bool:
        """Recover the exact base scan frame, then validate its whole consumed tail before replacing it."""
        state = self._history_repair_state.setdefault((symbol, 'base_frame'), {'attempts': 0})
        if not self._history_recovery_available(state):
            return False
        state['attempts'] = int(state.get('attempts', 0)) + 1
        state['total_attempts'] = int(state.get('total_attempts', 0)) + 1
        state['last_attempt'] = time.time()
        self.history_recovery_stats['requests'] += 1
        try:
            async with self._backfill_semaphore:
                df, final = await self._load_frame('futures', symbol)
                if df is None or df.is_empty():
                    raise ValueError('base-frame recovery returned no futures candles')
                gaps = self._frame_missing_ranges(df, CONFIG.timeframe.rest_timeframe)
                for _ in range(8):
                    if not gaps:
                        break
                    df, gaps = await self._repair_frame_gap(symbol, 'futures', df)
                if gaps:
                    raise ValueError(f'base-frame repair left {sum(g[2] for g in gaps)} internal gaps')
                quality = self._baseline_frame_assessment(symbol, df)
                if quality['state'] not in ('READY', 'LISTING_TOO_RECENT'):
                    raise ValueError(f'base-frame coverage not ready after recovery: {quality["state"]}')
                # Preserve only stream candles newer than the REST snapshot; older rows are superseded by REST.
                for row in list(md.recent_closed['futures']):
                    if row['timestamp'] > final:
                        df, _ = merge_live_candle(df, dict(row), row['timestamp'])
                if self._frame_missing_ranges(df, CONFIG.timeframe.rest_timeframe):
                    raise ValueError('stream reconciliation reintroduced an internal base-frame gap')
                quality = self._baseline_frame_assessment(symbol, df)
                if quality['state'] not in ('READY', 'LISTING_TOO_RECENT'):
                    raise ValueError(f'base-frame coverage failed after stream reconciliation: {quality["state"]}')
            if self.markets.get(symbol) is not md:
                raise ValueError('symbol left the active market map during base-frame recovery')
            md.set_frame('futures', df)
            md.finalized_until['futures'] = max(md.finalized_until['futures'], final)
            md.incomplete['futures'] = {ts for ts in md.incomplete['futures'] if ts > final}
            md.last_merged.pop('futures', None)
            md.history_version += 1
            md.baseline_loaded = md.baseline_ready = md.baseline_validated = True
            md.baseline_error = None
            self._history_repair_state.pop((symbol, 'base_frame'), None)
            self.history_recovery_stats['recovered'] += 1
            return True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._record_history_recovery_failure(symbol, 'base_frame', exc)
            return False

    async def _load_initial_baseline(self, symbol: str, md: MarketData) -> bool:
        """Cold-start load with distinct attempted/loaded/validated state and fail-closed readiness."""
        md.baseline_attempted = True
        md.baseline_loading = True
        try:
            (spot_df, spot_final), (futures_df, futures_final) = await asyncio.gather(
                self._load_frame('spot', symbol), self._load_frame('futures', symbol))
            if futures_df is None or futures_df.is_empty():
                raise ValueError('initial baseline returned no futures candles')
            if not self._active_market_data(symbol, md):
                md.baseline_error = 'symbol_left_active_universe'
                return False
            md.spot_df, md.futures_df = spot_df, futures_df
            md.history_version += 1
            await asyncio.gather(self._seed_oi(symbol, md), self._seed_minutes(symbol, md))
            md.finalized_until = {'spot': max(md.finalized_until['spot'], spot_final),
                                  'futures': max(md.finalized_until['futures'], futures_final)}
            md.baseline_loaded = md.baseline_ready = True
            md.baseline_validated = self._baseline_frame_validated(symbol, futures_df)
            md.baseline_error = None
            return True
        except asyncio.CancelledError:
            md.baseline_loaded = md.baseline_ready = False
            raise
        except Exception as exc:
            md.baseline_loaded = md.baseline_ready = md.baseline_validated = False
            md.baseline_error = f'{type(exc).__name__}: {exc}'[:500]
            logger.warning('Failed to fetch baselines for %s: %s', symbol, exc)
            return False
        finally:
            md.baseline_loading = False

    @staticmethod
    def _history_retry_delay(attempt: int) -> float:
        return min(300.0, 5.0 * (2 ** min(max(0, int(attempt) - 1), 6)))

    def _history_recovery_available(self, state: Dict[str, object], now: Optional[float] = None) -> bool:
        """Whether a bounded recovery attempt is due; reopen exhausted jobs after a cooldown."""
        now = time.time() if now is None else float(now)
        attempts = int(state.get('attempts', 0))
        if attempts >= self.HISTORY_RECOVERY_MAX_ATTEMPTS:
            exhausted_at = float(state.get('exhausted_at') or now)
            state.setdefault('exhausted_at', exhausted_at)
            if now < exhausted_at + self.HISTORY_RECOVERY_COOLDOWN_SEC:
                state['exhausted'] = True
                state['next_attempt'] = exhausted_at + self.HISTORY_RECOVERY_COOLDOWN_SEC
                return False
            state.update(attempts=0, exhausted=False, exhausted_at=None,
                         next_attempt=now, cycle=int(state.get('cycle', 0)) + 1)
        return now >= float(state.get('next_attempt', 0.0))

    def _history_retry_after_attempt(self, state: Dict[str, object], error: Optional[str] = None) -> None:
        attempts = int(state.get('attempts', 0))
        state['error'] = error
        if attempts >= self.HISTORY_RECOVERY_MAX_ATTEMPTS:
            exhausted_at = time.time()
            state.update(exhausted=True, exhausted_at=exhausted_at,
                         next_attempt=exhausted_at + self.HISTORY_RECOVERY_COOLDOWN_SEC)
        else:
            state.update(exhausted=False, exhausted_at=None,
                         next_attempt=time.time() + self._history_retry_delay(attempts))

    def _record_history_recovery_failure(self, symbol: str, timeframe: str, exc: Exception,
                                         *, unexpected: bool = False) -> None:
        state = self._history_repair_state.setdefault((symbol, timeframe), {'attempts': 0})
        attempt = int(state.get('attempts', 0))
        if unexpected:
            attempt += 1
            state['total_attempts'] = int(state.get('total_attempts', 0)) + 1
        error = f'{type(exc).__name__}: {exc}'[:500]
        exhausted = attempt >= self.HISTORY_RECOVERY_MAX_ATTEMPTS
        state.update(attempts=attempt, error=error, updated=time.time(), exhausted=exhausted)
        self._history_retry_after_attempt(state, error)
        self.history_recovery_stats['failed'] += 1
        if unexpected:
            self.history_recovery_stats['job_unexpected'] += 1
        self.history_recovery_last_error = f'{symbol} {timeframe}: {error}'
        errors.report('fetcher.history_recovery', exc, f'{symbol} {timeframe}')

    async def _run_history_recovery_jobs(self, candidates: List[tuple], semaphore=None) -> List:
        """Run independent symbol/timeframe repairs without allowing one job to cancel its siblings."""
        semaphore = semaphore or asyncio.Semaphore(4)

        async def bounded(item):
            _, _, symbol, md, timeframe = item
            try:
                async with semaphore:
                    if timeframe == 'baseline':
                        return await self._recover_baseline(symbol, md)
                    if timeframe == 'base_frame':
                        return await self._recover_base_frame(symbol, md)
                    return await self._recover_history_window(symbol, md, timeframe)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._record_history_recovery_failure(symbol, timeframe, exc, unexpected=True)
                return None

        tasks = [asyncio.create_task(bounded(item), name=f'history-recovery:{item[2]}:{item[4]}')
                 for item in candidates]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for index, (item, result) in enumerate(zip(candidates, results)):
            if isinstance(result, asyncio.CancelledError):
                # A cancelled child is job-local. Cancellation of this parent
                # propagates from gather itself and is not converted here.
                self._record_history_recovery_failure(
                    item[2], item[4], RuntimeError('recovery child cancelled unexpectedly'), unexpected=True)
                results[index] = None
                continue
            if isinstance(result, BaseException):
                # Defensive: bounded jobs isolate ordinary exceptions. Anything
                # that reaches here is retained in diagnostics and siblings ran.
                self._record_history_recovery_failure(item[2], item[4], result, unexpected=True)
        return results

    async def _history_recovery_loop(self):
        """Detect and rate-limit repairs for gaps in active candle histories, validating before publication."""
        semaphore = asyncio.Semaphore(4)
        while self._running:
            try:
                candidates = []
                active_symbols = set(getattr(self, 'universe_symbols', self.markets))
                for symbol in sorted(active_symbols):
                    md = self.markets.get(symbol)
                    if md is None:
                        continue
                    self.history_recovery_stats['checks'] += 1
                    assess_retry = self._history_repair_state.setdefault((symbol, 'assessment'), {'attempts': 0})
                    if not self._history_recovery_available(assess_retry):
                        continue
                    if not md.baseline_ready:
                        if md.baseline_loading:
                            continue
                        repair = self._history_repair_state.setdefault((symbol, 'baseline'), {'attempts': 0})
                        if self._history_recovery_available(repair):
                            candidates.append((0, 0, symbol, md, 'baseline'))
                        continue
                    try:
                        status = self._assess_history(symbol, md)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        self._record_history_recovery_failure(symbol, 'assessment', exc, unexpected=True)
                        continue
                    else:
                        self._history_repair_state.pop((symbol, 'assessment'), None)
                    for tf, reading in status['timeframes'].items():
                        if reading['quality'] in ('VALID_COMPLETE', 'VALID_PARTIAL', 'UNAVAILABLE'):
                            continue
                        job_tf = 'base_frame' if tf == CONFIG.timeframe.rest_timeframe else tf
                        repair = self._history_repair_state.setdefault((symbol, job_tf), {'attempts': 0})
                        if not self._history_recovery_available(repair):
                            continue
                        rank = {'INVALID': 0, 'DATA_GAP': 1, 'STALE': 2, 'LOADING': 3}.get(reading['state'], 4)
                        candidates.append((rank, -int(reading['missing_bars']), symbol, md, job_tf))
                candidates.sort(key=lambda item: (item[0], item[1], item[2], item[4]))
                selected = candidates[:8]
                if selected:
                    await self._run_history_recovery_jobs(selected, semaphore)
                self.history_recovery_loop_backoff = 5.0
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # A pass-level bug must not permanently kill the long-lived repair loop.
                self.history_recovery_stats['loop_failures'] += 1
                self.history_recovery_last_error = f'loop: {type(exc).__name__}: {exc}'[:500]
                logger.exception('History recovery pass failed; it will retry')
                await asyncio.sleep(self.history_recovery_loop_backoff)
                self.history_recovery_loop_backoff = min(300.0, self.history_recovery_loop_backoff * 2)

    async def fetch_rest_baselines(self, symbols: List[str]):
        """
        Background cold start: fill candle history symbol by symbol (highest volume first) with bounded
        concurrency plus a fixed delay; the RestGate budget keeps the burst below Binance's weight limit.
        Streams and Tier-0 already run meanwhile; a symbol joins phase scoring once its history is in.
        """
        semaphore = asyncio.Semaphore(CONFIG.rest.baseline_concurrency)
        started = time.time()
        await self._refresh_funding_info()
        try:
            await self._update_24h_volumes()
        except Exception as e:
            if not NETWORK.failed("Binance 24h volumes", e):
                logger.warning(f"24h volumes unavailable: {e}")

        async def fetch_symbol(futures_symbol: str):
            md = self.markets.get(futures_symbol)
            if md is None:
                return
            async with semaphore:
                try:
                    await self._load_initial_baseline(futures_symbol, md)
                finally:
                    done = sum(1 for s in symbols if s in self.markets and self.markets[s].baseline_ready)
                    if done % 50 == 0 or done == len(symbols):
                        logger.info(f"REST baselines: {done}/{len(symbols)}")
                    await asyncio.sleep(CONFIG.rest.baseline_delay_sec)

        await asyncio.gather(*[fetch_symbol(s) for s in symbols])
        logger.info(f"REST baselines loaded for {len(symbols)} symbols in {time.time() - started:.0f}s")
        # Long-lived start-up objects (frames' Python side, market lists, deques) leave the cyclic GC's scope: a
        # full collection over them paused the event loop for ~1s (watchdog: 'gc 1.1s (gen 2)'). No gc.collect()
        # first: that full collection on the loop was itself the ~1s pause

    BACKFILL_DELAYS_SEC = (0, 5, 15, 45, 120, 300)

    def request_backfill(self, symbol: str, market: str, need_ts: int = 0):
        """
        Re-download a symbol's candles after a stream gap (reconnect, missed candle close); `need_ts` = open time of
        a candle the snapshot must contain (REST publishes a closed candle a few seconds late: retry until it does).
        """
        key = (symbol, market)
        if key in self._backfill_pending or not self._running or time.time() < self._backfill_retry_at.get(key, 0):
            return
        self.backfill_stats['requested'] += 1
        now = time.time()
        if len(self._backfill_state) > 1000:
            self._backfill_state = {k: v for k, v in self._backfill_state.items()
                                    if v.get('state') in ('queued', 'running') or now - float(v.get('updated', 0)) < 3600}
        self._backfill_state[key] = {'state': 'queued', 'need_ts': int(need_ts or 0),
                                     'attempts': 0, 'updated': now, 'reason': None}
        self._backfill_pending.add(key)
        self._spawn(self._backfill(symbol, market, need_ts))

    def _spawn(self, coro):
        task = asyncio.create_task(coro, name='fetcher-background')
        self._background_tasks.add(task)
        task.add_done_callback(self._background_done)
        return task

    def _background_done(self, task):
        self._background_tasks.discard(task)
        self._book_snapshot_tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.error("DataFetcher background task failed: %r", exc, exc_info=exc)

    @staticmethod
    def _frame_missing_ranges(df: pl.DataFrame, timeframe: str) -> List[Tuple[int, int, int]]:
        """Return (first missing open, last missing open, count) for a sorted candle frame."""
        from history_coverage import TF_MS

        step = TF_MS.get(timeframe)
        if step is None or df is None or df.is_empty() or 'timestamp' not in df.columns:
            return []
        stamps = [int(ts) for ts in df['timestamp'].to_list()]
        if stamps != sorted(set(stamps)):
            raise ValueError('candle frame timestamps are duplicated or unordered')
        if any(ts % step for ts in stamps):
            raise ValueError('candle frame contains a misaligned timestamp')
        gaps = []
        for previous, current in zip(stamps, stamps[1:]):
            if current - previous > step:
                count = (current - previous) // step - 1
                gaps.append((previous + step, current - step, count))
        return gaps

    async def _repair_frame_gap(self, symbol: str, market: str, df: pl.DataFrame) -> Tuple[pl.DataFrame, List[Tuple[int, int, int]]]:
        """Backfill exactly one internal gap from Binance REST, then leave the caller to revalidate the frame."""
        from history_coverage import TF_MS

        timeframe = CONFIG.timeframe.rest_timeframe
        step = TF_MS.get(timeframe)
        gaps = self._frame_missing_ranges(df, timeframe)
        if not gaps or step is None:
            return df, gaps
        start, _, missing_count = gaps[0]
        count = min(1000, missing_count)
        end = start + (count - 1) * step
        exchange = self.spot_exchange if market == 'spot' else self.futures_exchange
        request_symbol = self._spot_symbol_for(symbol) if market == 'spot' else symbol
        if not request_symbol or request_symbol not in exchange.markets:
            raise ValueError(f'no Binance {market} symbol for {symbol}')
        method = 'publicGetKlines' if market == 'spot' else 'fapiPublicGetKlines'
        rows = await self._rest_call(exchange, method, {
            'symbol': exchange.market(request_symbol)['id'], 'interval': timeframe,
            'startTime': start, 'endTime': end + step - 1, 'limit': count,
        }, priority=1, weight=2 if market == 'spot' else 1 if count < 100 else 2 if count < 500 else 5)
        validated = self._validate_binance_klines(rows, timeframe)
        now_ms = int(time.time() * 1000)
        closed = [row for row in validated if int(row[6]) < now_ms - 3000]
        expected = list(range(start, end + step, step))
        if [int(row[0]) for row in closed] != expected:
            raise ValueError(f'incomplete {market} frame backfill: expected {len(expected)}, received {len(closed)}')
        patch = self._klines_to_df(closed)
        repaired = pl.concat([df, patch], how='diagonal_relaxed').unique(subset='timestamp', keep='last').sort('timestamp')
        return repaired, self._frame_missing_ranges(repaired, timeframe)

    async def _backfill(self, symbol: str, market: str, need_ts: int = 0):
        key = (symbol, market)
        state = self._backfill_state.setdefault(key, {'state': 'queued', 'attempts': 0})
        try:
            for delay in self.BACKFILL_DELAYS_SEC:
                await asyncio.sleep(delay)
                state.update(state='running', updated=time.time(), attempts=int(state.get('attempts', 0)) + 1)
                self.backfill_stats['jobs_attempted'] += 1
                self.backfill_stats['attempted'] += 1
                try:
                    async with self._backfill_semaphore:
                        df, final = await self._load_frame(market, symbol)
                        await asyncio.sleep(CONFIG.rest.baseline_delay_sec)
                except Exception as e:
                    # Unsupported/invalid symbols are permanent until the next universe rebuild; retrying them
                    # six times only wastes REST budget and floods the log.
                    import ccxt
                    if isinstance(e, (ccxt.BadSymbol, ccxt.BadRequest, ccxt.InvalidNonce)):
                        logger.info(f"Backfill skipped permanently for {symbol} ({market}): {type(e).__name__}")
                        self._backfill_retry_at[key] = time.time() + 3600
                        state.update(state='failed', updated=time.time(), reason=type(e).__name__)
                        self.backfill_stats['jobs_failed'] += 1
                        self.backfill_stats['failed'] += 1
                        return
                    errors.report('fetcher._backfill', e, f"Backfill attempt failed for {symbol} ({market})")
                    state.update(state='queued', updated=time.time(), reason=type(e).__name__)
                    self.backfill_stats['job_retries'] += 1
                    continue
                md = self.markets.get(symbol)
                if md is None:
                    state.update(state='failed', updated=time.time(), reason='symbol_removed')
                    self.backfill_stats['jobs_failed'] += 1
                    self.backfill_stats['failed'] += 1
                    return
                if df.is_empty() or final < need_ts:
                    state.update(state='queued', updated=time.time(),
                                 reason='empty_response' if df.is_empty() else 'not_published')
                    self.backfill_stats['jobs_deferred'] += 1
                    self.backfill_stats['deferred'] += 1
                    continue   # the candle to replace is not published yet: next attempt
                try:
                    gaps = self._frame_missing_ranges(df, CONFIG.timeframe.rest_timeframe)
                    if gaps:
                        df, gaps = await self._repair_frame_gap(symbol, market, df)
                except asyncio.CancelledError:
                    raise
                except (ValueError, KeyError, IndexError, TypeError, OverflowError) as e:
                    errors.report('fetcher._backfill_validation', e, f"Backfill validation failed for {symbol} ({market})")
                    state.update(state='queued', updated=time.time(), reason=f'validation:{type(e).__name__}')
                    self.backfill_stats['job_retries'] += 1
                    continue
                if gaps:
                    state.update(state='queued', updated=time.time(), reason=f'internal_gaps:{sum(g[2] for g in gaps)}')
                    self.backfill_stats['jobs_deferred'] += 1
                    self.backfill_stats['deferred'] += 1
                    continue
                # REST is the authority for the candles it has; only complete stream candles NEWER than the snapshot
                # (closed while it was in flight) are applied on top. Re-applying older stream rows put an incomplete
                # candle back over the correct REST one.
                for row in list(md.recent_closed[market]):
                    if row['timestamp'] > final:
                        df, _ = merge_live_candle(df, dict(row), row['timestamp'])
                md.set_frame(market, df)
                md.incomplete[market] = {ts for ts in md.incomplete[market] if ts > final}
                md.history_version += 1
                md.last_merged.pop(market, None)  # re-apply the live candle on top of the new snapshot
                md.finalized_until[market] = max(md.finalized_until[market], final)
                state.update(state='verified', updated=time.time(), reason=None)
                self.backfill_stats['jobs_applied'] += 1
                self.backfill_stats['applied'] += 1
                self.backfill_stats['verified'] += 1
                logger.debug(f"Backfilled {market} candles for {symbol}")
                return
            state.update(state='failed', updated=time.time(), reason='retry_exhausted')
            self.backfill_stats['jobs_failed'] += 1
            self.backfill_stats['failed'] += 1
            (logger.debug if NETWORK.down else logger.warning)(f"Backfill failed for {symbol} ({market}) after {len(self.BACKFILL_DELAYS_SEC)} attempts")
            self._backfill_retry_at[key] = time.time() + 600
        finally:
            state['updated'] = time.time()
            self._backfill_pending.discard(key)

    @staticmethod
    def _last_closed_open_time(klines: List) -> int:
        now_ms = time.time() * 1000
        closed = [int(k[0]) for k in klines if int(k[6]) < now_ms]
        return max(closed) if closed else 0

    def _klines_to_df(self, klines: List) -> pl.DataFrame:
        """Binance kline rows -> RAW_SCHEMA (base volume in the instrument's own units)."""
        if not klines:
            return empty_raw_frame()
        # [openTime, open, high, low, close, volume, closeTime, quoteVolume, trades, takerBuyBase, takerBuyQuote, ignore]
        return pl.DataFrame({
            'timestamp': [int(k[0]) for k in klines],
            'open': [float(k[1]) for k in klines],
            'high': [float(k[2]) for k in klines],
            'low': [float(k[3]) for k in klines],
            'close': [float(k[4]) for k in klines],
            'volume': [float(k[5]) for k in klines],
            'quote_volume': [float(k[7]) for k in klines],
            'taker_delta': [2 * float(k[10]) - float(k[7]) for k in klines],
            'open_interest': [None] * len(klines),
        }, schema=RAW_SCHEMA)

    def _attach_oi_history(self, df: pl.DataFrame, oi_history: List) -> pl.DataFrame:
        """Put OI snapshots onto candles: openInterestHist timestamps are period END times, so 12:15:00 closes the 12:00 candle."""
        points = [
            ((int(h['timestamp']) - 1) // TIMEFRAME_MS * TIMEFRAME_MS, float(h['openInterestAmount']))
            for h in oi_history if h.get('timestamp') and h.get('openInterestAmount') is not None
        ]
        if df.is_empty() or not points:
            return df
        oi_df = pl.DataFrame(points, schema={'timestamp': pl.Int64, 'oi_hist': pl.Float64}, orient='row')
        oi_df = oi_df.unique(subset='timestamp', keep='last')
        return (
            df.join(oi_df, on='timestamp', how='left', maintain_order='left')   # polars 2: joins keep no order by default
            .with_columns(pl.col('oi_hist').alias('open_interest'))
            .select(list(RAW_SCHEMA))
        )

    # ------------------------------------------------------------------ websockets

    async def start_websockets(self, symbols: List[str]):
        self._running = True
        self.universe_symbols = set(symbols)
        await self._start_binance_streams(symbols)
        await self._start_venue_streams()
        for name, loop in (('history-recovery', self._history_recovery_loop), ('oi', self._oi_loop), ('funding-info', self._funding_info_loop),
                           ('bulk-deriv', self._bulk_deriv_loop), ('coinbase-prices', self._coinbase_prices_loop),
                           ('book-sync', self._book_sync_loop), ('binance-tickers', self._binance_rest_tickers_loop),
                           ('hourly-candles', self._hourly_candles_loop), ('seasonal', self._seasonal_loop),
                           ('weekly-candles', self._weekly_candles_loop), ('daily-candles', self._daily_candles_loop),
                           ('day-pocs', self._day_pocs_loop), ('dominance', self._dominance_loop),
                           ('external', self._external_loop), ('h4-candles', self._h4_candles_loop)):
            task = asyncio.create_task(loop(), name=f'fetcher-{name}')
            task.add_done_callback(self._loop_task_done)
            self._tasks.append(task)

    def _loop_task_done(self, task: asyncio.Task) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is None:
            return
        name = task.get_name()
        self._task_failures[name] = f'{type(exc).__name__}: {exc}'[:500]
        if name == 'fetcher-history-recovery':
            self.history_recovery_stats['loop_failures'] += 1
            self.history_recovery_last_error = self._task_failures[name]
        logger.error('DataFetcher loop task %s terminated unexpectedly: %r', name, exc, exc_info=exc)

    def _binance_plans(self, symbols: List[str]) -> List[Tuple[str, str, List[str], int]]:
        """(market, name, raw stream names, streams per socket) of the static Binance groups; fills _binance_keys."""
        ids = {'spot': [], 'futures': []}
        self._binance_keys = {}
        for symbol in symbols:
            fut_id = self.futures_exchange.market(symbol)['id']
            ids['futures'].append(fut_id)
            self._binance_keys[('futures', fut_id)] = symbol
            spot_symbol = self._spot_symbol_for(symbol)
            if spot_symbol:
                spot_id = self.spot_exchange.market(spot_symbol)['id']
                ids['spot'].append(spot_id)
                self._binance_keys[('spot', spot_id)] = symbol
        logger.info(f"Binance streams for {len(ids['spot'])} spot, {len(ids['futures'])} futures symbols")
        self.streams_started_ms = self.streams_started_ms or int(time.time() * 1000)
        # Bandwidth matters more than message counts here: the link to Binance measured ~150 KB/s in total and a
        # single socket ~40-70 KB/s, beyond which the server's buffer fills and it drops the connection. So:
        # only 1m klines (15m candles are built from them), no whole-market ticker arrays (funding / mark / 24h
        # volume come from REST), and every stream group split over several sockets.
        plans = [
            ('spot', 'Binance spot klines', [f"{i.lower()}@kline_1m" for i in ids['spot']], 120),
            ('futures', 'Binance futures klines', [f"{i.lower()}@kline_1m" for i in ids['futures']], 120),
            # Every taker order (CVD, sweeps, footprint, price) and all liquidations
            ('futures', 'Binance futures trades', [f"{i.lower()}@aggTrade" for i in ids['futures']] + ['!forceOrder@arr', '!contractInfo'], 40),
        ]
        if CONFIG.ws.market_arrays:
            # eng-81 (the VPS): mark / index / funding of every contract each second and every 24h volume, ~100 KB/s
            # each; the REST loop stays as the fallback when a stream goes quiet (_binance_rest_tickers_loop)
            plans.append(('futures', 'Binance market arrays', ['!markPrice@arr@1s', '!miniTicker@arr'], 2))
        return plans

    async def _start_binance_streams(self, symbols: List[str]):
        for market, name, streams, per_socket in self._binance_plans(symbols):
            stream = BinanceStream(self, self.symbol_map, market, streams, name)
            stream.subs_per_connection = per_socket
            self._binance_streams.append(stream)
            await stream.start()
        if not self._depth_streams:
            for k in range(CONFIG.depth.sockets):
                stream = BinanceStream(self, self.symbol_map, 'futures', [], f'Binance order books {k + 1}', 'futures_public')
                self._depth_streams.append(stream)
                await stream.start(dynamic=True)

    async def _start_venue_streams(self):
        for venue in CONFIG.venues.enabled:
            cls = VENUE_STREAMS.get(venue)
            if cls is None or not self.symbol_map.natives(venue):
                continue
            stream = cls(self, self.symbol_map)
            self.venue_streams[venue] = stream
            await stream.start(dynamic=venue == 'hyperliquid')

    async def restart_streams(self, symbols: List[str]):
        """After a universe change: every static stream moves to the new symbol set by diff (audit-80: the sockets
        stay up; only a group that did not exist yet is started)."""
        previously_active = set(getattr(self, 'universe_symbols', ()))
        self.universe_symbols = set(symbols)
        for symbol in self.universe_symbols - previously_active:
            self._history_status.pop(symbol, None)
        by_name = {st.name: st for st in self._binance_streams}
        for market, name, streams, per_socket in self._binance_plans(symbols):
            st = by_name.get(name)
            if st is None:
                st = BinanceStream(self, self.symbol_map, market, streams, name)
                st.subs_per_connection = per_socket
                self._binance_streams.append(st)
                await st.start()
                continue
            st.streams = streams
            if not await st.update_static(streams):
                await st.stop()
                await st.start()
        for venue, stream in list(self.venue_streams.items()):
            await stream.restart(dynamic=venue == 'hyperliquid')

    # ------------------------------------------------------------------ entry-minute trades (audit A02)

    def track_from(self, symbol: str, since_ms: int) -> None:
        """Start collecting the Binance futures trades of `symbol` from `since_ms` (a card's entry) to the end of its
        minute (the trades kept, so a query's interval is exact - audit C04)."""
        last = self._last_agg.get(symbol)
        self.entry_trackers.setdefault(symbol, {})[int(since_ms)] = {
            'since': int(since_ms), 'until': int(since_ms) // 60_000 * 60_000 + 60_000, 'last': last,
            'ok': last is not None, 'trades': [], 'seen_ms': 0}

    @staticmethod
    def _track_trade(trackers: Dict[int, Dict], agg, ts: int, price: float) -> None:
        for tr in trackers.values():
            if agg is None or tr['last'] is None or int(agg) != tr['last'] + 1:
                tr['ok'] = False         # a lost aggregate trade (reconnect, dropped message): no proof any more
            if agg is not None:
                tr['last'] = int(agg)
            if tr['since'] <= ts < tr['until']:
                tr['trades'].append((ts, price))
            tr['seen_ms'] = max(tr['seen_ms'], ts)

    def tracked_of(self, symbol: str, since_ms: int, until_ms: int) -> Optional[Dict]:
        """The trades of `symbol` in [since_ms, until_ms): {'hi', 'lo'} (None when no trade), 'pending' while no
        trade at / after until_ms arrived yet, None when not tracked or a trade was lost. audit C04: a trade at /
        after until_ms closes the observation but is not part of the interval."""
        tr = (self.entry_trackers.get(symbol) or {}).get(int(since_ms))
        if tr is None or not tr['ok'] or until_ms > tr['until']:
            return None
        if tr['seen_ms'] < until_ms:
            return {'pending': True}
        px = [p for ts, p in tr['trades'] if since_ms <= ts < until_ms]
        return {'hi': max(px) if px else None, 'lo': min(px) if px else None}

    def _resync(self, symbol: str):
        self.icebergs.invalidate(symbol)

    def untrack(self, symbol: str, since_ms: int) -> None:
        trackers = self.entry_trackers.get(symbol)
        if trackers:
            trackers.pop(int(since_ms), None)
            if not trackers:
                self.entry_trackers.pop(symbol, None)

    # ------------------------------------------------------------------ stream sinks (hot path)

    def on_binance(self, market_type: str, stream: str, data, recv_ms: float):
        if isinstance(data, list):
            if stream.startswith('!miniTicker'):
                for t in data:
                    sym = str(t.get('s', ''))
                    if sym.endswith('USDT'):
                        self._vol24[sym] = float(t.get('q') or 0.0)
                    md = self.markets.get(self._binance_keys.get(('futures', sym)))
                    if md is not None:
                        # the 24h volume only: the price comes from the aggTrades (the ticker's close lags them)
                        md.record_ticker({'quoteVolume': float(t['q'])}, recv_ms)
                self.market_volumes = list(self._vol24.values())
                self.volumes_stream_at = time.time()
            elif stream.startswith('!markPrice'):
                now_s = time.time()
                for m in data:
                    sym = m.get('s')
                    mark = float(m.get('p') or 0.0)
                    if sym in self.baseline_ids and mark > 0:
                        self.market_marks[sym] = mark
                    key = self._binance_keys.get(('futures', sym))
                    md = self.markets.get(key)
                    if md is None:
                        continue
                    md.mark_price, md.index_price = mark, float(m.get('i') or 0.0)
                    # the premium history keeps its 30s spacing (premium_z / prem_1h were measured on it)
                    if md.mark_price and md.index_price and (not md.premium_hist or
                                                             recv_ms - md.premium_hist[-1][0] >= 30_000):
                        md.premium_hist.append((recv_ms, md.mark_price / md.index_price - 1))
                    # r: the live estimate of the next funding rate.  It is not
                    # a settled payment and cannot be charged to a historical
                    # trade without settlement-event data.
                    rate = float(m.get('r') or 0.0) * 8 / self.funding_interval_hours.get(key, 8)
                    md.predicted_funding = rate
                    state = self.venue_derivs.setdefault(key, {}).setdefault('binance', VenueDeriv())
                    if recv_ms >= (state.funding_ts or 0):
                        state.funding_8h, state.funding_kind, state.funding_ts = rate, 'predicted', recv_ms
                    state.mark, state.ts = md.mark_price, recv_ms
                self.market_marks_at = now_s
                self.marks_stream_at = now_s
            return

        event = data.get('e')
        if event == 'aggTrade':
            key = self._binance_keys.get(('futures', data['s']))
            if key is None:
                return
            price = float(data['p'])
            usd = price * float(data['q'])
            side = -1 if data['m'] else 1  # m: buyer is maker -> taker SELL
            ts = int(data['T'])
            agg = data.get('a')
            trackers = self.entry_trackers.get(key)
            if trackers:
                self._track_trade(trackers, agg, ts, price)
            if agg is not None:
                self._last_agg[key] = int(agg)
            self.flow.trade('binance', key, ts, usd, side, recv_ms)
            self.sweeps.add('binance', key, ts, price, usd, side)
            fills = int(data['l']) - int(data['f']) + 1 if 'l' in data and 'f' in data else 1
            self.rush.on_trade(key, ts, side, usd, price, max(1, fills))
            md = self.markets.get(key)
            if md is not None:
                md.record_price(price, ts)
            if key in self.footprint.bucket:
                self.footprint.add(key, ts, price, usd, side)
            if key in self.icebergs.levels:
                book = self.depth.books.get(key)
                if book is not None and book.synced:
                    self.icebergs.on_trade(key, ts, price, usd, side)
            if key in self.depth.books:
                self.depth.on_trade(key, ts, price, float(data['q']), side)
        elif event == 'kline':
            md = self.markets.get(self._binance_keys.get((market_type, data.get('s'))))
            if md is not None:
                md.apply_kline(market_type, data.get('k'), data.get('E'), received_ms=recv_ms)
        elif event == 'contractInfo':
            if data.get('ct') == 'PERPETUAL' and str(data.get('s', '')).endswith('USDT'):
                logger.info(f"Binance contract event: {data.get('s')} {data.get('cs')}")
                self.contract_event.set()
        elif event == 'forceOrder':
            o = data['o']
            key = self._binance_keys.get(('futures', o.get('s')))
            if key is not None:
                normalized = normalize_binance_liquidation(o)
                if normalized is None:
                    return
                event_ms, price, usd, side_liq = normalized
                self.flow.liquidation('binance', key, event_ms, usd, side_liq, recv_ms)
                md = self.markets.get(key)
                if md is not None and price:
                    md.liq_events.append((event_ms, price, usd, side_liq, 'binance'))
                    self.liq_bucket(event_ms, usd, side_liq, live=True)
                    if self.log_liquidations:
                        self.liq_log.append((key, event_ms, price, usd, side_liq, 'binance'))
        elif event == 'depthUpdate':
            key = self._binance_keys.get(('futures', data.get('s')))
            if key is not None:
                self.depth.on_diff(key, data)
                # iceberg tracking reads the near book at most once a second (depth20 gave it every 500ms; the top
                # of a few-thousand-level book on every diff event is wasted work)
                now_s = recv_ms / 1000
                if now_s - self._iceberg_fed.get(key, 0.0) >= 1.0:
                    self._iceberg_fed[key] = now_s
                    bids, asks = self.depth.top(key)
                    if bids or asks:
                        self.icebergs.on_book(key, bids, asks, int(data.get('E') or recv_ms))

    def _binance_price(self, key: str) -> Optional[float]:
        md = self.markets.get(key)
        return md.last_price if md else None

    def on_venue_message(self, venue: str, recv_ms: float, symbol: Optional[str] = None):
        self.flow.activity(venue, recv_ms, symbol)

    def on_venue_transport(self, venue: str, connection_id: str, connected: bool, ts_ms: float):
        self.flow.transport(venue, connection_id, connected, ts_ms)

    def on_trade(self, market: VenueMarket, ts_ms: int, price: float, size: float, side: int, recv_ms: float):
        if not market.verified and not self.symbol_map.check_price(market, price, self._binance_price(market.key)):
            return
        usd = self.symbol_map.usd(market, price, size)
        self.flow.trade(market.venue, market.key, ts_ms, usd, side, recv_ms)
        if market.venue == 'bybit_spot':
            md = self.markets.get(market.key)
            if md is not None:
                # the coin's spot 1m candles from Bybit (no Binance spot klines exist for it): spot confirmations
                md.alt_spot_trade(ts_ms, price / market.multiplier * self.symbol_map.key_multiplier.get(market.key, 1.0),
                                  usd, side)
        if market.venue == 'coinbase':
            md = self.markets.get(market.key)
            if md is not None:
                md.coinbase_price = price / market.multiplier * self.symbol_map.key_multiplier.get(market.key, 1.0)
                md.coinbase_ts = ts_ms
        if not market.spot:
            self.sweeps.add(market.venue, market.key, ts_ms, price, usd, side)

    def on_liquidation(self, market: VenueMarket, ts_ms: int, price: float, size: float, side_liq: int, recv_ms: float):
        usd = self.symbol_map.usd(market, price, size)
        self.flow.liquidation(market.venue, market.key, ts_ms, usd, side_liq, recv_ms)
        md = self.markets.get(market.key)
        if md is not None and price:
            binance_price = price / market.multiplier * self.symbol_map.key_multiplier.get(market.key, 1.0)
            md.liq_events.append((ts_ms, binance_price, usd, side_liq, market.venue))
            self.liq_bucket(ts_ms, usd, side_liq, live=True)
            if self.log_liquidations:
                self.liq_log.append((market.key, ts_ms, binance_price, usd, side_liq, market.venue))

    def on_deriv(self, market: VenueMarket, oi_usd: Optional[float] = None, funding_8h: Optional[float] = None,
                 mark: Optional[float] = None, ts_ms: Optional[float] = None, native_oi: Optional[float] = None,
                 funding_kind: str = 'unknown'):
        if mark and not market.verified and not self.symbol_map.check_price(market, mark, self._binance_price(market.key)):
            return
        now_ms = time.time() * 1000
        state = self.venue_derivs.setdefault(market.key, {}).setdefault(market.venue, VenueDeriv())
        # audit D01: the exchange's event time stamps the field (a delayed message is not 'now'); a clock ahead of ours
        # is capped at now; a message older than what is stored is dropped, it must not roll the series back
        ev_ms = min(float(ts_ms), now_ms) if ts_ms else now_ms
        if funding_8h is not None and ev_ms >= (state.funding_ts or 0):
            state.funding_8h, state.funding_kind, state.funding_ts = funding_8h, str(funding_kind), ev_ms
        if mark:
            state.mark = mark
        state.ts = now_ms
        if oi_usd and ev_ms >= (state.oi_ts or 0):
            # audit D11: the venue's own coin count when it sends one - rebuilt from USD / Binance's price a basis move
            # read as OI growth
            self._record_venue_oi(market.key, market.venue, oi_usd, ev_ms, native=native_oi or None)

    def _on_sweep(self, sweep: Sweep):
        # A liquidation is executed as a MARKET order and prints in the same trade stream: a "whale buy" during a
        # short squeeze was the shorts' forced buying (live eng-6: 36% of WHALES BUY / 52% of WHALES SELL rows had the
        # opposite side liquidated in the same 5 minutes). A sweep whose size is mostly forced flow of its side in
        # the same seconds on the same venue is not an independent whale decision. Public liquidation streams vary in
        # coverage and are partial observations; unmatched venues never suppress this sweep.
        # Checked only for sweeps big enough to count (notable / whale size): thousands of small sweeps a second each
        # read every venue's ring, and with the machine short of RAM those reads paged and stalled the loop
        whale, notable = self.whales.thresholds(sweep.symbol)
        if sweep.usd >= (notable or whale):
            from flow import LIQ_LONG, LIQ_SHORT
            forced = self.flow.symbol_range(sweep.symbol, LIQ_SHORT if sweep.side > 0 else LIQ_LONG,
                                            int(sweep.t_first // 1000) - 1, int(sweep.t_last // 1000) + 2,
                                            now_sec=int(sweep.t_last // 1000) + 1, venues=(sweep.venue,))
            if forced >= CONFIG.sweeps.forced_share * sweep.usd:
                return
        self.whales.add(sweep)
        if sweep.usd >= whale and sweep.venue == 'binance':
            ratio = self.depth.sweep_vs_depth(sweep.symbol, sweep.usd, sweep.side)
            md = self.markets.get(sweep.symbol)
            if ratio is not None and md is not None and ratio >= md.book_eaten:
                md.book_eaten, md.book_eaten_ts = ratio, time.time()

    def maintain(self, now: Optional[float] = None):
        """Periodic housekeeping from the Tier-0 loop: close finished sweeps, decay whale histograms."""
        now = now or time.time()
        self.sweeps.flush(now * 1000)
        self.icebergs.prune(now * 1000)
        self.whales.maintain(now)
        for md in self.markets.values():
            if md.book_eaten and now - md.book_eaten_ts > CONFIG.tier0.display_hold_sec:
                md.book_eaten = 0.0

    # ------------------------------------------------------------------ hot symbols: order books, footprint

    async def set_hot(self, symbols: Iterable[str]):
        """Order books (Binance) and Hyperliquid trades for the hot symbols only."""
        symbols = [s for s in symbols if s in self.markets]
        if self._depth_streams:
            # A symbol always goes to the same socket (stable hash): changing the hot set moves no other subscription
            n = len(self._depth_streams)
            wanted: List[set] = [set() for _ in range(n)]
            for s in symbols:
                native = self.futures_exchange.market(s)['id'].lower()
                # the diff stream (a local book, depth.py): depth20 showed BTC +-0.07%
                wanted[zlib.crc32(native.encode()) % n].add(f"{native}@depth@500ms")
            for stream, subs in zip(self._depth_streams, wanted):
                await stream.set_dynamic(subs)
        for s, md in self.markets.items():
            md.trades_subscribed = s in symbols
        for s in list(self.depth.books):
            if s not in symbols:
                self.depth.drop(s)
        for s in symbols:
            book = self.depth.books.get(s)
            if book is None:
                self.depth.start(s)
            elif not book.synced:
                book.snapshot_wanted = True
        hl = self.venue_streams.get('hyperliquid')
        if hl is not None:
            natives = [m.native for s in symbols if (m := self.symbol_map.by_key.get(s, {}).get('hyperliquid'))]
            await hl.set_dynamic({('trades', n) for n in natives[:CONFIG.venues.hyperliquid_trades_max]})

    async def _book_sync_loop(self):
        """
        Local books of the hot symbols (depth.py): a 1000-level REST snapshot (weight 20) for every book whose diff
        stream is buffering - at its start and after a sequence gap. The snapshot is taken a second after the first
        buffered event (Binance: buffer first, then fetch, so the snapshot overlaps the buffered events).
        """
        sem = asyncio.Semaphore(2)

        async def one(symbol: str):
            book = self.depth.books.get(symbol)
            if book is None:
                return
            book.snapshot_wanted = False
            async with sem:
                try:
                    snap = await self._rest_call(self.futures_exchange, 'fapiPublicGetDepth',
                                                 {'symbol': self._ccxt_to_binance_symbol(symbol), 'limit': 1000},
                                                 priority=1, weight=20)
                    self.depth.set_snapshot(symbol, snap or {})
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    book.snapshot_wanted = True
                    # shutdown closed the ccxt instance under an in-flight call: not an error
                    if not self._running or type(e).__name__ == 'ExchangeClosedByUser':
                        return
                    errors.report('fetcher.book_snapshot', e, f"{symbol} 1000-level snapshot")

        while self._running:
            await asyncio.sleep(1.0)
            for symbol in self.depth.wanting_snapshot():
                book = self.depth.books.get(symbol)
                if book is not None and book.buffer and time.time() * 1000 - int(book.buffer[0].get('E') or 0) >= 1000:
                    task = asyncio.create_task(one(symbol))
                    self._book_snapshot_tasks.add(task)
                    task.add_done_callback(self._background_done)

    def set_footprint(self, zone: Dict[str, float]):
        """
        Footprint accumulation for EVERY universe coin (the last Footprint.KEEP_MINUTES), bucketed by
        `footprint_bucket_pct` of price (one fixed bucket per coin: a size change would mix two grids). Before
        (2026-10-05) only cards waiting in a zone had one, so the systems entering at their signal's close (ORB,
        Bollinger, VA80, pump, OI signal: 14 positive order-flow readings in 217 entries) were never judged by it.
        `zone`: symbol -> the card's 15m ATR, kept for the absorption test.
        """
        for s in list(self.footprint.bucket):
            if s not in self.markets:
                self.footprint.disable(s)
        for s, md in self.markets.items():
            if s not in self.footprint.bucket:
                price = md.last_price
                if price:
                    self.footprint.enable(s, price * CONFIG.orderflow.footprint_bucket_pct)
        self._zone_atr = {s: atr for s, atr in zone.items() if atr}

    def orderflow_confirm(self, symbol: str, since_ms: int, until_ms: int, direction: int) -> Optional[str]:
        """
        Order-flow confirmation of an entry in the zone: 'imbalance' (stacked diagonal imbalances on the trade side
        in the footprint) or 'absorption' (a heavy 1m delta AGAINST the trade that barely moved price: the
        aggressive side was absorbed by resting orders). None when neither happened.
        """
        cfg = CONFIG.orderflow
        if self.footprint.stacked_imbalance(symbol, since_ms, direction, until_ms) >= cfg.stacked_levels:
            return 'imbalance'
        md = self.markets.get(symbol)
        atr = self._zone_atr.get(symbol) or (minute_atr_15m(md.minute_klines, until_ms) if md is not None else None)
        if md is not None and atr and absorption_in(md.minute_klines, since_ms, until_ms, direction, atr):
            return 'absorption'
        if self.footprint.finished_auction(symbol, since_ms, until_ms, direction):
            return 'finished_auction'
        return None

    def _warn_no_oi(self, symbol: str, strategy: str, md: MarketData, derivs: Dict, until_ms: int):
        """No OI reading for a confirmation: once per coin per 30 minutes (it was logged on every 10 s evaluation of an
        open card), with what the samples looked like - oi_change() needs two samples >= 5 minutes apart inside the
        hour and the newest one <= 3 minutes old."""
        now = time.time()
        if now - self._no_oi_logged.get(symbol, 0.0) < 1800:
            return
        self._no_oi_logged[symbol] = now
        window = [t for t, v in md.oi_samples if until_ms - confirm.HOUR_MS <= t <= until_ms and v]
        newest = md.oi_samples[-1][0] if md.oi_samples else 0
        logger.warning(
            f"Confirmations: no OI history for {symbol} strategy={strategy}: {len(md.oi_samples)} samples, {len(window)} in the last hour "
            f"spanning {(window[-1] - window[0]) / 60_000 if window else 0:.1f} min, newest "
            f"{(until_ms - newest) / 1000 if newest else float('nan'):.0f}s old, last REST poll "
            f"{now - self.oi_last_updated.get(symbol, 0.0):.0f}s ago, venues with OI {derivs['oi_venues']}")

    def confirmations(self, symbol: str, strategy: str, direction: int, since_ms: int, until_ms: int,
                      extreme_ms: Optional[int] = None) -> Dict:
        """Entry confirmations (strategies.confirm): flow, spot, OI, order flow at the extreme."""
        md = self.markets.get(symbol)
        if md is None:
            return {}
        # the footprint holds its last KEEP_MINUTES: an extreme older than that is read as the flow into the entry
        of_since = max(extreme_ms or since_ms, until_ms - Footprint.KEEP_MINUTES * 60_000)
        orderflow = self.orderflow_confirm(symbol, of_since, until_ms, direction)
        spot = list(md.spot_minute_klines) if self._spot_symbol_for(symbol) or self.needs_alt_spot(symbol) else None
        # OI over the last hour: across venues (OI-weighted, as the phases' agg_oi_change_1h) when >= 2 report, else
        # Binance's samples (seeded with the last hour at start-up); the entry is evaluated at its trigger, i.e. now
        derivs = self.deriv_snapshot(symbol, until_ms)
        if derivs['oi_venues'] >= 2 and derivs['agg_oi_change_1h'] is not None:
            oi = derivs['agg_oi_change_1h']
        else:
            oi = confirm.oi_change(list(md.oi_samples), until_ms - confirm.HOUR_MS, until_ms)
        if oi is None and confirm.OI_EXPECT.get(strategy):
            self._warn_no_oi(symbol, strategy, md, derivs, until_ms)
        # Multi-venue deltas over the evaluate() window (since the extreme, at most the last hour): Binance's candles
        # alone called a move "against" while Bybit / OKX bought more than Binance sold
        from flow import BUY, FUTURES_VENUES, SELL
        start = max(extreme_ms if extreme_ms is not None else since_ms, until_ms - confirm.HOUR_MS)
        a, b, now_sec = int(start // 1000), int(until_ms // 1000), int(time.time())

        def venue_delta(venues) -> Optional[float]:
            """Net taker USD of the venues whose ring covers the window; None when none does (no reading, not 0)."""
            row = self.flow.rows.get(symbol)
            if row is None:
                return None
            total, counted = 0.0, 0
            for v in venues:
                vf = self.flow.venues.get(v)
                # a venue whose ring is shorter than the window (Bitget / Hyperliquid / spot venues keep 15 min)
                # would add only its last part: left out rather than a partial sum skewing the total
                # ... or that started recording after the window began (a restart / reconnect): capacity is not coverage
                if vf is None or b - a > vf.H or not vf.covers(a, b, row):
                    continue
                total += vf.row_range_sum(BUY, row, a, b, now_sec) - vf.row_range_sum(SELL, row, a, b, now_sec)
                counted += 1
            return total if counted else None

        flow_usd = venue_delta(FUTURES_VENUES)
        spot_usd = None
        if spot is not None:
            if self.needs_alt_spot(symbol):
                # None (the 15-min spot rings do not cover the window) -> evaluate() reads the Bybit-built 1m candles
                spot_usd = venue_delta(('bybit_spot', 'coinbase'))
            else:
                # eng-169d: a stalled Binance spot stream and no Coinbase reading = no spot reading (was 0 -> False)
                own, cb = confirm.covered_delta(spot, start, until_ms), venue_delta(('coinbase',))
                spot_usd = None if own is None and cb is None else (own or 0.0) + (cb or 0.0)
        out = confirm.evaluate(strategy, direction, list(md.minute_klines), spot, oi, since_ms, until_ms,
                               extreme_ms, orderflow, flow_usd=flow_usd, spot_usd=spot_usd)
        # the window the readings were taken over (journaled: a REST check can recompute them exactly)
        out['_window'] = [int(since_ms), int(until_ms), int(extreme_ms) if extreme_ms is not None else None]
        # The indicator panel is journaled as descriptive context, not as an entry vote.
        out['_ind'] = self.indicator_panel(md, direction, until_ms)
        out['_dom'] = self.dominance_reading()
        out['_bias'] = self.htf_bias(md, until_ms)
        # the local book's readings at the entry (hot coins only; features, not a vote until the journal proves one):
        # depth imbalance, what was pulled / filled within 1% in the last 5 minutes, the impact of a $50k market order
        book = self.depth.metrics(symbol)
        if book:
            out['_book'] = {k: round(v, 4) for k, v in book.items()
                            if k.startswith(('imbalance_', 'bid_pulled', 'bid_filled', 'ask_pulled', 'ask_filled'))}
            out['_book']['slip_50k_bps'] = self.depth.slippage_bps(symbol, 50_000, direction)
        return out

    @staticmethod
    def indicator_panel(md: 'MarketData', direction: int, until_ms: int) -> Dict:
        """{'15m': {rule: bool}, '1h': {...}} on the candles closed by until_ms: the 499-candle REST histories
        (refreshed hourly) extended by the 1m stream's closed buckets since."""
        from levels import resample
        from strategies.ind_panel import panel, content_digest
        # a snapshot: this runs in the prewarm thread while the loop appends to the deque (a bare iteration raised
        # 'deque mutated during iteration'); list() copies it in one C call under the GIL
        minutes = [list(c[:8]) for c in list(md.minute_klines) if c[0] + 60_000 <= until_ms]
        recent_digest = content_digest(minutes[-180:])
        out = {}
        for tf, size, hist in (('15m', 15, md.m15_long), ('1h', 60, md.h1_long)):
            hist = hist.copy() if hasattr(hist, 'copy') else tuple(hist)
            base = [list(r) for r in hist if r[0] + size * 60_000 <= until_ms] if len(hist) else []
            last = base[-1][0] if base else 0
            # the pure-Python resample of the minute ring was run for each direction and every 20 s by the prewarm
            # thread (the GIL it held stalled the loop 1-3 s): once per (coin, tf, last minute, bucket)
            # audit V07: + the minutes' content - a REST-revised minute (same timestamps, same count) served stale bars
            rkey = (len(minutes), minutes[0][0] if minutes else 0, minutes[-1][0] if minutes else 0,
                    int(until_ms // (size * 60_000)), recent_digest)
            hit = _RESAMPLE_CACHE.get((md.symbol, size))
            if hit is not None and hit[0] == rkey:
                bars = hit[1]
            else:
                bars = resample(minutes, size, until_ms)
                if len(_RESAMPLE_CACHE) > 1500:
                    _RESAMPLE_CACHE.clear()
                _RESAMPLE_CACHE[(md.symbol, size)] = (rkey, bars)
            base += [list(b) for b in bars if b[0] > last]
            try:
                out[tf] = panel(base, direction, key=(md.symbol, tf))
            except Exception as e:
                errors.report('fetcher.indicator_panel', e, f"{md.symbol} {tf}")
        return out

    def venue_status(self) -> Dict[str, Dict]:
        status = self.flow.venue_status()

        def connection_state(streams, stale):
            counts = [getattr(stream, 'connected', None) for stream in streams]
            known = [value for value in counts
                     if isinstance(value, (int, float)) and math.isfinite(value) and value >= 0]
            total = sum(known)
            if stale:
                return total if len(known) == len(counts) else None, 'STALE'
            if total > 0:
                return total, 'CONNECTED'
            if len(known) == len(counts) and counts:
                return 0, 'DISCONNECTED'
            return None, 'UNKNOWN'

        for venue, stream in self.venue_streams.items():
            entry = status.setdefault(venue, {})
            stale = entry.get('silent_sec') is not None and entry['silent_sec'] > 120
            connected, health_state = connection_state([stream], stale)
            details = stream.diagnostics() if hasattr(stream, 'diagnostics') else {'name': venue, 'health_state': 'UNKNOWN'}
            entry.update(connected=connected, bytes=getattr(stream, 'bytes', 0), health_state=health_state,
                         stream_diagnostics=[details])
        binance = list(self._binance_streams) + self._depth_streams
        # Binance's forceOrder stream is a sampled public feed, not a complete
        # liquidation tape.  Counts/sums derived from it are explicitly
        # partial lower-bound observations.
        bentry = status.setdefault('binance', {})
        stale = bentry.get('silent_sec') is not None and bentry['silent_sec'] > 120
        connected, health_state = connection_state(self._binance_streams, stale)
        bentry.update(connected=connected, bytes=sum(getattr(s, 'bytes', 0) for s in binance), liq_sampled=True,
                      health_state=health_state,
                      stream_diagnostics=[s.diagnostics() if hasattr(s, 'diagnostics') else
                                          {'name': getattr(s, 'name', 'binance'), 'health_state': 'UNKNOWN'}
                                          for s in binance])
        for venue in set(self.flow.venues) - set(self.venue_streams) - {'binance'}:
            entry = status[venue]
            entry.setdefault('health_state', 'NOT_CONFIGURED')
        return status

    def oi_diagnostics(self, now_ms: Optional[float] = None) -> Dict[str, Dict[str, object]]:
        """Per-symbol exchange measurement and local receipt timestamps for the latest OI sample."""
        now_ms = time.time() * 1000 if now_ms is None else float(now_ms)
        result = {}
        quality_states = getattr(self, 'quality_state', {})
        receive_times = getattr(self, 'oi_received_at', {})
        for symbol, market in self.markets.items():
            sample = market.oi_samples[-1] if market.oi_samples else None
            state = quality_states.get(('oi', symbol))
            measured_ms = float(sample[0]) if sample else None
            received_ms = float(receive_times[symbol]) * 1000 if symbol in receive_times else None
            result[symbol] = {
                'source': 'binance_rest_open_interest',
                'exchange_ts_ms': measured_ms,
                'receive_ts_ms': received_ms,
                'age_sec': max(0.0, (now_ms - measured_ms) / 1000) if measured_ms is not None else None,
                'quality_state': getattr(getattr(state, 'state', None), 'value', 'missing'),
                'quality_error': getattr(state, 'error', None),
            }
        return result

    # ------------------------------------------------------------------ stop

    async def stop(self):
        self._running = False
        streams = list(self._binance_streams) + self._depth_streams + \
            list(self.venue_streams.values())
        await asyncio.gather(*[s.stop() for s in streams], return_exceptions=True)
        tasks = self._tasks + list(self._background_tasks)
        for task in tasks:
            task.cancel()
        # Bounded waits: a hung socket must not keep the process from exiting
        if tasks:
            done, pending = await asyncio.wait(tasks, timeout=CONFIG.rest.shutdown_timeout_sec)
            for task in pending:
                task.cancel()
            for task in done:
                if not task.cancelled():
                    task.exception()
        exchanges = [self.spot_exchange, self.futures_exchange, *self.venue_exchanges.values()]
        closes = [asyncio.ensure_future(ex.close()) for ex in exchanges if ex]
        if closes:
            done, pending = await asyncio.wait(closes, timeout=CONFIG.rest.shutdown_timeout_sec)
            for task in pending:
                task.cancel()
            for task in done:
                task.exception()  # retrieve, so failed closes are not reported as "never retrieved"
        logger.info("DataFetcher stopped gracefully")
