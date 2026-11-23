"""
All tunables, as frozen dataclasses reached through the global CONFIG.

Local overrides: an optional `config.local.toml` next to this file replaces individual values without code edits,
e.g.

    [tier0]
    rvol_1m_threshold = 6.0

    [notify]
    enabled = true
    telegram_token = "..."
    telegram_chat_id = "..."

Unknown sections/keys or values of the wrong type are rejected at start-up (load_overrides).
"""
import dataclasses
import logging
import os
from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Tuple

logger = logging.getLogger(__name__)

# Legacy report groupings are intentionally empty in v2.  A strategy source
# contract must define any future reporting taxonomy explicitly.
STRUCTURAL_GROUP_A = frozenset()
STRUCTURAL_GROUP_B = frozenset()


@dataclass(frozen=True)
class ExchangeConfig:
    exchange_id: str = "binance"
    quote_currency: str = "USDT"
    # Universe selection is an operational data-availability filter.  It is
    # not a claim that the resulting set represents the whole market.
    max_pairs: int = 70           # maximum market-data universe size, bounded by available resources
    min_24h_quote_volume_usd: float = 10_000_000
    require_spot: bool = True
    min_futures_venues: int = 2          # of Bybit, OKX, Bitget, Hyperliquid
    min_listing_days: int = 9
    # BTC's closed-candle 7-day return is retained as market context for entry-risk checks.
    regime_days: int = 7
    # eng-126: 0 = off - the spread is inside the measured book slippage (levels.BOOK_SLIP), priced into every R:R;
    # the 10 / 30 bp caps had no source
    max_spread: float = 0.0
    # Binance exchangeInfo `underlyingType` values to skip: tokenized stocks (US/HK/KR/CN) and pre-IPO shares.
    # They sit flat outside their exchange's trading hours and trip squeeze/flat-price phases.
    excluded_underlying_types: tuple = ('EQUITY', 'HK_EQUITY', 'KR_EQUITY', 'CN_EQUITY', 'PREMARKET', 'COMMODITY')
    # Tokenized gold / silver trade the metal, not crypto flows (PAXG / XAUT were flagged 'whales' on metal hedges)
    excluded_bases: tuple = ('PAXG', 'XAUT', 'XAU', 'XAG', 'XPT', 'XPD')
    # Pinned coins (the owner's, 2026-10-01): always in the universe and in EVERY strategy's pool, whatever the volume,
    # spot pair, venue count or the exclusions above say (XAU = Binance's gold TradFi perpetual: no spot pair, so the
    # strategies that require spot veto it 'no_data'). BNB / DOGE / HYPE added: the largest perpetual volumes after them
    pinned_bases: tuple = ('BTC', 'ETH', 'XAU', 'CL', 'XRP', 'SOL', 'SUI', 'BNB', 'DOGE', 'HYPE', 'XAG', 'BZ')
    # The universe (top max_pairs by 24h volume) is re-selected this often: new listings join, dropped coins leave
    universe_refresh_sec: int = 3600


@dataclass(frozen=True)
class TimeframeConfig:
    # 99, not 100: Binance futures klines cost weight 1 below limit=100 and 2 from 100
    rest_lookback_candles: int = 501
    rest_timeframe: str = "15m"
    # Retained higher-timeframe market context used by the scanner and history recovery.
    h1_candles: int = 200
    long_history_candles: int = 499
    scan_interval_sec: int = 10
    bulk_funding_interval_sec: int = 30
    oi_update_interval_sec: int = 60
    # Closed-minute repair: keep the queue moving across the whole universe
    # instead of retrying only 15 coins every ten minutes (which let gaps grow
    # faster than REST could repair them after a reconnect wave).
    hole_repair_coins_per_pass: int = 30
    hole_repair_retry_sec: int = 120


@dataclass(frozen=True)
class MetricsConfig:
    rvol_window: int = 50
    bbw_squeeze_lookback: int = 125
    bbw_squeeze_tolerance: float = 1.05
    squeeze_recent: int = 12
    oi_change_window: int = 12
    oi_short_window: int = 4
    cvd_divergence_lookback: int = 20
    price_flat_window: int = 10
    local_high_window: int = 50
    spring_lookback: int = 20
    spot_perp_window: int = 4


@dataclass(frozen=True)
class ScoringConfig:
    micro_burst_rvol: float = 1.5
    # Hot symbols (order book) also include structured setups: Score >= tier2_min_score AND RVOL_1m > micro_burst_rvol
    tier2_min_score: int = 3


@dataclass(frozen=True)
class Tier0Config:
    """Raw impulse detection that ignores phases/Score. Any single condition flags an anomaly."""
    # 5x the average minute, and only on a minute that traded at least rvol_min_minute_usd: on thin coins a 3x
    # minute is routine noise (in a 7h run it fired on 258 of 300 coins with no edge over the market)
    rvol_1m_threshold: float = 5.0
    rvol_min_minute_usd: float = 25_000
    # 5m price / OI moves: an anomaly needs BOTH the absolute floor and a z-score of the coin's own typical 5m move
    # (std of 15m changes over ~24h / sqrt(3)); 2% in 5m is noise for a memecoin and an event for BTC
    oi_change_5m_threshold: float = 0.008
    price_change_5m_threshold: float = 0.0   # eng-123: the 1% floor was ours - the measured z >= 6 alone
    # Conservative anomaly threshold; this is not a calibrated trading threshold.
    price_z_threshold: float = 6.0
    oi_z_threshold: float = 6.0
    # the rules that flag an anomaly (the rest are journaled features): rvol / whales / venue measured x1.0
    flag_rules: tuple = ('price', 'oi', 'cluster', 'liq')
    window_sec: int = 300
    # No signals / journal rows this long after a start: the 5m flow windows are seeded from REST 1m klines (Binance),
    # so a minute is enough for the streams to connect (was window_sec = 5 minutes)
    warmup_sec: int = 60
    check_interval_sec: float = 2.0
    # Keep hot-symbol (order book) subscriptions this long after the last trigger
    tier2_hold_sec: int = 300
    # A 5m price impulse is directional only if OI rose at least this much (new positions) and futures CVD agrees
    impulse_oi_min: float = 0.003
    impulse_oi_z: float = 2.0
    impulse_oi_floor: float = 0.0015
    # Net whale flow over 5m, in units of the symbol's whale size, that counts as an anomaly
    whale_net_units: float = 3.0
    # |Px 5m| below this with an RVOL spike = absorption (volume hits resting orders, price doesn't move)
    absorption_max_move: float = 0.005
    # Anomalies stay on screen this long after their last trigger
    display_hold_sec: int = 600
    # Hysteresis: a symbol stays anomalous this long after its last trigger (RVOL hovering at the threshold
    # otherwise flips the flag every 2s check)
    anomaly_hold_sec: int = 60
    # Hot-symbol eviction: only subscriptions not triggered for this long, and at least this old, can be evicted
    tier2_min_age_sec: int = 60
    # Algos fire at :00/:15/:30/:45 (quarter-hour bursts, +30% volume): an RVOL-only trigger is ignored this long
    # after each quarter-hour boundary
    quarter_boundary_ignore_sec: int = 45
    # eng-89: RUSH rows (journal only): a 30 s burst of rush orders of at least rush_min_n and z >= rush_z against the
    # coin's previous hour, once per coin / side per rush_cooldown_sec
    rush_min_n: int = 5
    rush_z: float = 10.0          # eng-98: 6 logged ~90 rows an hour, 81% of them z 6-10 (the liquid coins' background)
    rush_cooldown_sec: int = 600


@dataclass(frozen=True)
class SweepConfig:
    """
    Whale detection on taker sweeps: prints of one side with the same trade time (one taker order walking several
    price levels, the Aggr technique) or within sweep_merge_ms are merged before sizing. The whale size per coin is
    the rolling `percentile` of its sweep sizes (log-histogram decayed hourly), never below the liquidity-tier floor.
    """
    sweep_merge_ms: int = 300
    percentile: float = 0.995
    min_samples: int = 300
    hist_decay_per_hour: float = 0.97
    # USD sizes by 24h-volume rank used ONLY until a coin has min_samples sweeps (eng-57; were floors under the measured
    # p99.5 - hand-set numbers overriding the coin's own distribution): top floor_top_n_1 coins, top floor_top_n_2, rest
    floor_top_n_1: int = 2
    floor_top_usd_1: float = 500_000
    floor_top_n_2: int = 30
    floor_top_usd_2: float = 100_000
    floor_rest_usd: float = 25_000
    # Algo cluster (TWAP-like): >= cluster_min_count notable (>= cluster_percentile) sweeps of one side within
    # cluster_window_sec, summing to at least one whale size
    cluster_percentile: float = 0.99
    cluster_window_sec: int = 60
    cluster_min_count: int = 8
    # ... summing to at least this many whale sizes, with this share of the notable sweeps on one side
    cluster_min_whales: float = 2.0
    cluster_side_share: float = 0.8
    window_sec: int = 900
    # a sweep with forced flow of its side (liquidations) >= this share of its size is not a whale's decision
    forced_share: float = 0.5


@dataclass(frozen=True)
class LiquidationConfig:
    """Liquidations (Binance !forceOrder@arr is SAMPLED: at most one per symbol per second; Bybit/OKX add more)."""
    window_sec: int = 300
    # A liquidation cascade: liquidations over window_sec >= this share of the coin's average minute volume
    # and at least cascade_min_usd
    cascade_avg_minute_share: float = 1.0
    # Minimum observed USD volume required before the liquidation-cascade flag can fire.
    cascade_min_usd: float = 200_000


@dataclass(frozen=True)
class DepthConfig:
    """
    Local order books (Binance <sym>@depth@500ms diff stream + a 1000-level snapshot, depth.py) of the hot symbols
    only: open cards and active anomalies. Measured 2026-10-05: ~4.3 KB/s per book (depth20 was ~2 KB/s).
    """
    max_symbols: int = 25          # (was 40: the laptop; pinned + open cards first)
    # Sockets the books are spread over (one socket carries ~40-70 KB/s)
    sockets: int = 6
    band_pcts: tuple = (0.005, 0.01)
    # A wall: a single level >= wall_multiple x the median level notional within +-wall_range_pct, counted after it
    # stood wall_min_age_sec (book depth refills within 5-10s of a trade: a 10s-old level said little)
    wall_multiple: float = 5.0
    wall_range_pct: float = 0.02
    wall_min_age_sec: float = 30.0
    # eng-105: a wall is no market maker's quote at the touch (2026-10-14: BTC's 'bid wall' sat $12 under the mid, the
    # top levels are always the largest) - at least wall_min_dist_pct from the mid and outside the best wall_skip_levels
    wall_min_dist_pct: float = 0.0015
    wall_skip_levels: int = 10
    # Diff streams push on change: a book is stale after this long without an event
    stale_sec: int = 60
    # Keep only the actionable near-book window.  Diff streams can contain
    # changed levels outside the original snapshot; retaining them forever
    # made the Python dicts grow with uptime.
    prune_range_pct: float = 0.05
    max_levels_per_side: int = 2000
    # Heatmap: the whole local book within +-heat_range_pct, bucketed by heat_bucket_pct of price, every
    # heat_snapshot_sec, heat_snapshots kept (2h); a bucket is a liquidity band when it held >= heat_band_multiple x the
    # snapshot's median bucket in >= heat_band_presence of the snapshots of heat_band_window_sec (at least
    # heat_band_min_snapshots) and was not mostly pulled (depth._bands)
    heat_bucket_pct: float = 0.001
    heat_range_pct: float = 0.05
    heat_snapshot_sec: float = 30.0
    heat_snapshots: int = 240
    heat_band_window_sec: int = 1800
    heat_band_multiple: float = 4.0
    heat_band_presence: float = 0.8
    heat_band_min_snapshots: int = 20
    heat_band_max_per_side: int = 3


@dataclass(frozen=True)
class OrderflowConfig:
    """Spot-vs-perp veto and footprint / absorption confirmation of entries."""
    # Perp-led: 1h spot and perp flows disagree in sign, or spot net flow < this share of the perp net flow
    perp_led_spot_share: float = 0.25
    veto_perp_led: bool = True
    # "Crowded" (journal.crowded): funding >= +0.03% / 8h for longs (<= -0.01% for shorts) or a Coinbase discount
    # >= 0.05% for longs, with OI +0.5% over the last hour
    crowded_funding_long: float = 0.0003
    crowded_funding_short: float = -0.0001
    crowded_cb_discount: float = 0.0005
    # Binance's funding formula: F = 0.01% while the premium is within [-0.04%, +0.06%] (eng-52)
    crowded_premium_long: float = 0.0006
    crowded_premium_short: float = 0.0004
    crowded_oi_1h: float = 0.005
    # Footprint price bucket as a share of the 15m ATR, diagonal imbalance ratio and consecutive levels
    # footprint price bucket of every coin: 5 bps (~0.05 x the 15m ATR of a mid-volatility coin)
    footprint_bucket_pct: float = 0.0005
    imbalance_ratio: float = 3.0
    stacked_levels: int = 3
    # Absorption: a 1m delta >= this percentile of the last hour's |delta| with the minute's range <= max_move ATR
    absorption_percentile: float = 0.9
    absorption_max_move_atr: float = 0.2
    # True: entries without absorption / stacked imbalance on the trade side are vetoed (still journaled).
    # False: the order-flow confirmation is recorded and shown, and required only once the journal proves entries
    # without it lose (promote_confirmations). Measured live on 2026-09-26 as a fixed veto it rejected 37 of 52
    # triggers and 9 of 11 cards then ran to TP1 without an entry.
    require_orderflow_confirm: bool = False
    # CVD divergence at a reversal's extreme: the previous swing is looked for this far back
    divergence_lookback_min: int = 60
    # Entry confirmations required by configuration ('<strategy>:<confirmation>', strategies/confirm.py).
    # Detector requirements are defined separately by each detector.
    required_confirmations: tuple = ()
    # strategies whose source has no confirmation rule: min_confirmations does not apply (the Turtles: eng-31)
    confirm_exempt: tuple = ('breakout',)
    # A confirmation becomes required for a strategy once its entries WITHOUT it have >= promote_min_clusters
    # independent results (15m clusters) and a 90% interval of the 4h Edge entirely below 0 (journal, hourly)
    # Disabled in v2.  A live journal must not turn a dependent subgroup
    # result into a new trading rule without a pre-declared, out-of-sample
    # comparison.
    promote_confirmations: bool = False
    promote_min_clusters: int = 30
    # an entry needs at least this many positive confirmations (flow / spot / oi / orderflow); 0 = off
    # eng-58: 0 (was 1) - one positive of five ~50/50 readings passes ~95% of entries: a filter in name only, set from
    # one bucket (0 of 4: -0.44R on 67 entries). Confirmations stay journaled; vetoes_table / features_table judge them
    min_confirmations: int = 0


@dataclass(frozen=True)
class LevelsConfig:
    """Two-timeframe model (levels.py): 15m impulse + Fibonacci context, 5m structure-shift entry. Rules, not advice."""
    # HTF impulse: largest leg of the last N 15m candles, >= impulse_min_atr ATR and >= impulse_min_candles long
    htf_lookback_candles: int = 48          # 12h: where the leg's END is searched
    # The leg's START is searched back over 1h history up to this far (a move of hours / days is measured whole)
    leg_lookback_hours: int = 96
    # eng-57: derived, not chosen - a reversal's first target is 0.382 of its leg and must pay >= 1 R over the stop
    # floor (min_stop_atr): leg >= min_stop_atr / 0.382 = 2.62 ATR (was the rounded 3.0). levels.min_leg_atr()
    impulse_min_atr: float = 0.0
    impulse_min_candles: int = 4            # 1h
    # ... and at least this big in price: at night ATR shrinks and a 0.5% drift can measure 7 ATR
    # eng-57: derived (levels.min_leg_move): the first target, 0.382 of the leg, must cover cost_guard x the round-trip
    # cost (fees + 2 x slippage at the reference liquidity, 0.2%): cost_guard x 0.2% / 0.382 (0.52% at cost_guard 1;
    # the 1.57% of eng-57 was at the old 3)
    impulse_min_move: float = 0.0
    # the risk must be at least this many round-trip costs (geometry; was a literal 3 in two places, 5 in eng-44)
    # eng-108: 1 (the 3 was source-less). Audit 2026-10-18: a POLICY cap on the cost share, not a break-even condition -
    # expectancy is p x win - (1 - p) x loss - cost, so a trade with costs above 1 R can still be positive (p 0.8,
    # win 3 R, cost 1.2 R: +1 R) and one below it negative. Vetoes when risk < cost_guard x the round-trip cost
    cost_guard: float = 1.0
    # Continuation: look for the trigger once the pullback reaches this retracement zone of the impulse
    # The pullback band of a continuation: 0.382-0.618 of the leg (a deeper retrace is a trend failure, not an entry);
    # the zone is a real map level inside it, else the EMA20 of the leg's timeframe (Raschke's "Holy Grail"
    # pullback); no level and no EMA20 inside: no card ('no_level'). Automated tests found no edge in Fibonacci
    # ratios themselves (ESWA 2021): a Fibonacci-only zone was a line with nothing behind it.
    continuation_zone: tuple = (0.62, 0.79)        # ICT OTE (was Raschke / Fibonacci 0.382-0.618)
    # a continuation card is INVALID once the pullback retraces deeper than this share of the leg (was the leg's start)
    continuation_invalid: float = 1.0              # ICT: beyond the impulse's start (was 0.786)
    # eng-112: the event-study window (10 min before .. 45 min after; Lund University FOMC study; Volmex 2024: BTC
    # volatility rises into CPI / FOMC and falls after) - was an invented 30 / 60
    macro_before_min: int = 10
    macro_after_min: int = 45
    # eng-100: this many minutes before a high-impact US release an open intraday trade in profit has its
    # stop at break-even + costs, one flat / in loss is closed at market (stops are run both ways in the first minutes);
    # the multi-day systems (Turtles, Connors) keep theirs
    macro_guard_min: int = 0         # eng-123: the open-trade guard has no source - off (the entry window stays)
    # audit (ICT OTE Primer 10:45-14:46, 37:49-38:03): the first take profit at the PRIOR HIGH (the impulse's end, 1.0
    # of the leg A->B from A), then the -27% / -62% extensions of that leg (1.272 / 1.618 from A); was C + k x leg from
    # the pullback (low 100 / high 120 / C 104.2: TP1 124.2 instead of 120) and an extra 1.2 no source names
    continuation_targets: tuple = (1.0, 1.272, 1.618)
    # Reversal: price must still be within this retracement of the reversed leg's end (accumulation: a bit wider)
    reversal_zone_max: float = 0.236
    # must stay below the first reversal target (0.382), or there is no room left for the trade
    reversal_targets: tuple = (0.382, 0.5, 0.618)
    # LTF trigger on ltf_minutes candles built from the 1m stream (15m -> 5m keeps the 3-5x step between timeframes
    # and leaves a human time to act): close beyond the high/low of the last ltf_break_lookback candles up to the
    # zone extreme, with net taker flow of the last ltf_flow_candles candles after that extreme in the trade's direction
    ltf_break_lookback: int = 5
    ltf_flow_candles: int = 3
    # Stop = structure + a volatility buffer (hybrid): beyond the farthest of the structural zone the entry comes from
    # (its wick-defined edge), the deepest wick that tested it and a stop pool right behind, then by this many ATRs of
    # the anchor's timeframe. 0.1 sat where stops cluster (Osler, NY Fed SR150) and inside the 0.1-1.0 ATR pierce this
    # bot itself calls a sweep: 47% of 15m-swing stops at 0.1 ATR were followed by the +2 ATR move (history, 2026-09)
    stop_buffer_atr: float = 0.3
    # ... and never closer than this many 15m ATRs to the entry: live, stops < 1 ATR (the low of 2-3 5m candles)
    # were hit on 8 of 10 entries while their paper R:R read 9-23
    min_stop_atr: float = 1.0
    # eng-91: no trade whose stop is farther than this from the entry (the Turtles / Connors exempt; geometry.stop_too_far)
    # eng-108: removed (0 = off) - an invented 10%; the size is set by the stop, so a stop-out loses 1 R whatever its width
    max_stop_pct: float = 0.0
    # eng-69: the stop sits beyond its structure by max(measured pierce, this x ATR of the structure timeframe)
    # eng-113 (eng-69: "beyond the zone with a 3-5% margin" - on altcoins' 4h zones ~1.5 ATR of the
    # zone's timeframe): the stop sits beyond its structure by max(measured pierce, this x the structure tf's ATR)
    zone_buffer_atr: float = 0.0     # eng-123: the sources: 'slightly beyond the distal line', no size - the measured pierce
    # eng-147 (the owner, journal eng-135..144: sweep stops 2-7 ATR(15m) from stacked buffers): once stop_beyond moved
    # the stop past a pool / swing (that pool's p90 already covered), only this many ATRs of the working timeframe
    # beyond it, not a second full pierce; otherwise the measured pierce, capped at pierce_cap_atr ATRs (the pierce
    # model is a % of price per coin, not tied to its volatility)
    moved_pad_atr: float = 0.2
    pierce_cap_atr: float = 0.5
    # eng-147: the trigger's close farther than this many ATRs of the working timeframe beyond the zone's edge (the
    # anchor level) = an entry at the end of the impulse candle: vetoed 'trigger_overshoot' (journal eng-135..144:
    # 11 such entries -7.00R; the threshold was read off that sample). 0 = off
    max_trigger_overshoot_atr: float = 0.6   # eng-148: journal reference only (trigger_over_atr), no longer blocks
    # Entries with R:R to TP1 below this are LOW RR: with veto_low_rr they are journaled as vetoed entries
    # (vetoed='low_rr') and the card keeps waiting, so the screen only shows entries worth taking by hand
    # 2:1, the practitioners' minimum for intraday trades (breakeven win rate 33% before costs); was 1.0
    # eng-112: the formula, not the practitioners' 2: a positive expectancy p x R:R - (1 - p) > 0; with no measured p
    # (geometry.HIT_RATE) p = 0.5 -> R:R > 1 net of costs. A method's own minimum from its source stays (Strategy.min_rr)
    min_rr_tp1: float = 1.0
    veto_low_rr: bool = True
    # eng-169k: a first target nearer than this R:R (net of costs) is stepped over to the next level; none -> low_rr
    min_tp1_rr: float = 0.5
    # Manual execution: the journal replays entries filled this long after the trigger, plus slippage
    fill_delay_sec: int = 30
    slippage_bps: float = 5.0
    # Slippage grows as liquidity falls (square-root impact): slippage_bps x sqrt(slippage_ref_volume / 24h volume),
    # between slippage_bps and slippage_max_bps. A hypothesis, not a measurement: 5 bps for BTC and a $10M coin alike
    # understated the cost of the small ones (spreads up to 10 bps, thin books in cascades)
    slippage_ref_volume: float = 500e6
    slippage_max_bps: float = 25.0
    # eng-71: the square-root impact law (Toth et al. 2011, Almgren): half the spread + Y x daily sigma x sqrt(Q / V)
    # for an order of Q USD in a market trading V USD a day (Y ~ 0.5-1, sigma ~ 4% for crypto) - the old 5 x
    # sqrt($500M / V) ignored the order size and put a $10k order on a $20M coin at 25 bps a side (true ~5 bps),
    # inflating every plan's cost (low_rr / cost guard). Used where the 24h volume is known.
    slippage_notional_usd: float = 10_000.0
    slippage_half_spread_bps: float = 1.0
    slippage_impact_sigma: float = 0.04
    # A target (a resting limit order) counts as filled in the journal's replay only once price traded this far
    # THROUGH it: a touch fills only part of the queue (backtests that fill limits on a touch overstate the result)
    target_through_bps: float = 2.0
    # Spring "test": average 1m volume of the pullback <= this share of the spring candle's average minute
    spring_test_volume_ratio: float = 1.0    # eng-119: the source's 'lower volume' (the 0.6 was ours)
    # eng-55 Wyckoff's test also NARROWS the spread (StockCharts Wyckoff tutorial, tradingwyckoff: ranges 40-70%
    # smaller than the spring's): the pullback's average 15m range <= this x the spring candle's range scaled to 15m
    spring_test_spread_ratio: float = 0.6
    # audit A04, the data-quality policy of a bucket INSIDE a 1m history with minutes missing (a stream reconnect;
    # the 1m buffer is not backfilled): kept only when its first and last minute are there (open / close exact) and
    # >= this share of its minutes is (high / low / volume at most understated by the gap); otherwise dropped and
    # counted (levels.RESAMPLE_QUALITY). A partial LEADING bucket is always dropped
    resample_min_coverage: float = 0.8
    # Lifetimes: waiting for the pullback, waiting for the trigger inside the zone, managing the trade
    watch_ttl_sec: int = 6 * 3600
    # A new card waits this long for the coin's 1h history / level map before its first plan is taken anyway
    plan_wait_sec: int = 180
    zone_ttl_sec: int = 3 * 3600
    trade_ttl_sec: int = 8 * 3600
    # eng-48: the first third must earn at least this net R:R at TP1 (methods with a minimum R:R > 0): a blend let
    # TP1s 0.1-0.3% away pass on a TP3 13% away (BCH VA80 0.09, VIRTUAL -0.10 on 2026-10-02)
    # eng-86: off again. eng-85's 1.0 was reasoned, not measured: the laptop journal (30.09-11.10, 961 closed entries) had
    # rr_tp1 < 0.5 near zero (+0.07R) and >= 1.5 at -0.6..-0.74R - the floor kept the worse buckets
    # eng-147 (the owner): on again - the VPS journal eng-135..144 had 8 entries with TP1 < 1R at -4.74R
    opposing_min_gap_r: float = 0.3   # eng-151: a 1R step meeting an opposing zone >= this past the previous target stops before it (heuristic)
    min_rr_tp1_floor: float = 0.0    # eng-148: eng-147's global 1R floor off (vetoed TP1 >= 1R lost more); rr_tp1 + strat_class journaled
    # Finished signals stay on screen this long
    finished_display_sec: int = 1800


@dataclass(frozen=True)
class ZonesConfig:
    """
    Level map (zones.py): support / resistance, liquidity pools, estimated liquidation clusters, volume profile,
    order-book walls, VWAP and Fibonacci levels, merged into zones weighted by confluence. Built only for coins
    with cards. The weights are hypotheses; the journal stores which sources each target came from.
    """
    refresh_sec: int = 900
    # 1h candles / 15m OI snapshots per card coin; the level map selects one OI snapshot per hour.
    htf_refresh_sec: int = 3600
    htf_candles: int = 99
    # Swing points: a high/low with this many lower highs / higher lows on each side
    swing_width_15m: int = 2         # eng-123: Bill Williams' 2/2 fractal (3 was ours)
    swing_width_1h: int = 2
    # Equal highs / lows (stop pools): >= 2 swings within this many ATR of each other
    equal_tolerance_atr: float = 0.15
    # Volume profile: price buckets per ATR, value area share, HVN = bucket volume >= this multiple of the median
    profile_buckets_per_atr: float = 4.0
    value_area: float = 0.7
    hvn_ratio: float = 2.0
    lvn_ratio: float = 0.6           # LVN: a profile valley <= this x the nodes on both sides
    # Liquidation estimate: leverage tiers and the share of new OI assumed at each; maintenance margin share
    liq_leverages: tuple = (10, 25, 50, 100)
    liq_leverage_weights: tuple = (0.3, 0.35, 0.25, 0.1)
    liq_maintenance: float = 0.005
    liq_est_enabled: bool = False       # modelled clusters stay off until symbol-specific inputs are validated
    # Clusters are summed in buckets of this share of price (at least ATR/2); a cluster is a level when it holds at
    # least liq_min_oi_share of the coin's current OI, the largest liq_max_per_side per side
    liq_bucket: float = 0.004
    liq_min_oi_share: float = 0.003
    liq_max_per_side: int = 6
    # Observed liquidations: a price bucket with at least this USD in 24h is a swept pool
    liq_observed_min_usd: float = 250_000
    # Levels closer than this many ATR merge into one zone
    merge_atr: float = 0.3
    # A merged local zone is limited in both volatility and price terms. Wide individual sources remain separate.
    max_merge_atr: float = 2.0
    max_merge_pct: float = 0.02
    # Descriptive display weights only. They are not calibrated probabilities or evidence that a level will hold.
    weights: tuple = (('swing_1h', 1.0), ('flip_1h', 1.0), ('swing_15m', 1.0), ('equal', 1.0), ('pdhl', 1.0), ('poc', 1.0),
                      ('va', 1.0), ('hvn', 1.0), ('liq_est', 0.5), ('liq_hit', 1.0), ('wall', 1.0),
                      ('vwap', 1.0), ('fib', 0.5), ('range', 1.5), ('liq_hl', 2.0), ('book', 1.0), ('round', 1.0),
                      ('swing_1d', 2.5), ('htf', 2.5), ('lvn', 1.0),
                      # Higher-timeframe reference levels; weights are presentation heuristics.
                      ('swing_1w', 3.0), ('pmhl', 2.5), ('year', 3.0),
                      # Multi-timeframe geometric zones; weights are presentation heuristics.
                      ('fvg_15m', 1.0), ('fvg_1h', 1.0), ('fvg_4h', 1.5), ('fvg_1d', 2.5),
                      ('ob_15m', 1.0), ('ob_1h', 1.0), ('ob_4h', 2.0), ('ob_1d', 3.0),
                      ('breaker_15m', 1.0), ('breaker_1h', 1.0), ('breaker_4h', 2.0), ('breaker_1d', 3.0),
                      ('fvg_1w', 3.5), ('ob_1w', 4.0), ('breaker_1w', 4.0), ('open', 1.0),
                      ('bpr_1h', 1.5), ('bpr_4h', 2.5))
    # Round-number levels / pools within this many ATR of price (zones.round_levels)
    round_span_atr: float = 3.0
    # Targets: a zone must be at least this strong to be an obstacle (TP1/TP2); TP3 prefers pools / liquidations
    min_strength: float = 2.5
    min_target_atr: float = 0.0      # eng-121: no 1-ATR spacing of ours - the R:R formula judges a near target
    # Stop: beyond an equal-high/low pool or liquidation cluster within this many ATR behind the invalidation
    stop_pool_atr: float = 0.6
    max_stop_atr: float = 3.0
    # Continuation zone: strongest support inside the Fibonacci zone, +- this many ATR
    zone_half_atr: float = 0.25


@dataclass(frozen=True)
class PositioningConfig:
    """Other traders' positioning (positioning.py): long/short ratios, Hyperliquid large accounts."""
    # Hyperliquid: the most active accounts by monthly volume with at least this equity
    hl_accounts: int = 300
    hl_min_account_usd: float = 100_000
    hl_accounts_refresh_sec: int = 24 * 3600
    # The leaderboard file is ~40 MB: downloaded at this capped rate so the market streams keep their bandwidth
    hl_download_bytes_per_sec: int = 1_000_000
    hl_positions_refresh_sec: int = 300
    # info requests weigh 2 of 1200 per minute: stay far below
    hl_requests_per_min: int = 240
    # A liquidation bucket of the tracked accounts becomes a level from this size
    hl_min_level_usd: float = 250_000
    hl_accounts_path: str = "hl_accounts.json"
    # Coinbase premium: its USD price vs Binance spot (USDT), only when both traded within this many seconds
    coinbase_max_age_sec: int = 60


@dataclass(frozen=True)
class StrategiesConfig:
    """Small set of compatibility settings still read by persisted-card management."""
    # Admission stays closed. New playbooks are not enabled through TOML alone.
    enabled: tuple = ()
    shadow_vetoes: tuple = ()
    disabled_setups: tuple = ()
    archive_negative: tuple = ()

    # Shared market context and historical position lifecycle settings.
    trend_ema: int = 20
    trend_slope_bars: int = 4
    trend_w_ema: int = 20
    recent_atr_candles: int = 14
    # Keep the complete available hourly structure history for sweep context.
    sweep_swing_hours: int = 100_000
    sweep_sessions: tuple = (('Asia', 'Asia/Tokyo', 9, 18), ('London', 'Europe/London', 8, 17),
                             ('New York', 'America/New_York', 8, 17))
    structural_lifetimes: bool = True
    be_after_1r: bool = True
    be_cost: float = 0.0015
    ema_trail_after_tp1: bool = False
    prizrak_body_confirmations: int = 2
    prizrak_structural_setups: tuple = ('SWEEP HIGH', 'SWEEP LOW', 'SD DEMAND', 'SD SUPPLY', 'PO3 LONG', 'PO3 SHORT',
                                        'SPRING', 'UTAD', 'VA80 LONG', 'VA80 SHORT', 'AUCTION LONG', 'AUCTION SHORT')
    prizrak_trap_be: bool = True
    time_stop_bars: int = 24
    crowd_max: int = 0
    crowd_tag: int = 6
    smt_session: tuple = ('America/New_York', '02:00', '05:00', '07:00', '10:00')


@dataclass(frozen=True)
class MarketConfig:
    """
    Market crowd of a setup: how many coins produced a directional setup of the same direction within
    cluster_window_sec (live: BTC swept a 15m high and six alts "swept" theirs in the same 5m candle - one market move,
    the alts' setups are its beta). Every confirmed setup stays a card (no limit on their number: the journal and the
    the crowd is journaled (`market_crowd`) and stats.py
    splits Edge by it (>= cluster_min = a market move).
    """
    cluster_min: int = 5
    cluster_window_sec: int = 300


@dataclass(frozen=True)
class WebConfig:
    """Browser dashboard (webui.py), bound to localhost only."""
    enabled: bool = True
    host: str = "127.0.0.1"
    port: int = 8765
    open_browser: bool = True


@dataclass(frozen=True)
class RestConfig:
    """REST pacing. Binance futures: 2400 weight/min per IP, spot: 6000/min."""
    # Futures klines (limit 99) weigh 1 and openInterestHist 0, so 15 parallel symbols stay far below the limit
    baseline_concurrency: int = 40
    baseline_delay_sec: float = 0.05
    max_retries: int = 3
    connect_timeout_sec: float = 10.0
    read_timeout_sec: float = 30.0
    total_timeout_sec: float = 45.0
    retry_timeout_sec: float = 5.0
    shutdown_timeout_sec: float = 10.0
    venue_load_timeout_sec: float = 90.0
    # Proactive budget: stay below this share of the weight limit (read from X-MBX-USED-WEIGHT-1M); lower priorities
    # get a smaller share (priority 0 = candles/backfill, 1 = OI polling, 2 = journal outcomes / positioning ratios)
    budget_share: float = 0.7
    priority_shares: tuple = (1.0, 0.8, 0.55)
    futures_weight_limit: int = 2400
    spot_weight_limit: int = 6000
    # Top-trader position ratio (own limit 1000 requests / 5 min shared by all /futures/data endpoints)
    positioning_budget_per_5m: int = 500
    positioning_cache_sec: int = 300
    # Every other universe coin (journal features of all rows): ~150 coins x 3 calls = 450 per pass
    positioning_universe_sec: int = 300


@dataclass(frozen=True)
class WSConfig:
    ping_interval: int = 20
    handshake_timeout_sec: float = 15.0
    # eng-81: Binance's whole-market arrays (!markPrice@arr@1s, !miniTicker@arr) as streams - off on a thin link
    market_arrays: bool = True


@dataclass(frozen=True)
class VenuesConfig:
    """
    Extra exchanges that enrich the Binance universe (trades -> aggregated CVD / sweeps, liquidations, OI, funding).
    The universe itself stays the Binance USD-M top list; other venues are mapped onto it by base coin.
    """
    enabled: tuple = ('bybit', 'okx', 'hyperliquid', 'bitget', 'coinbase', 'bybit_spot')
    # Hyperliquid allows 1000 subscriptions: asset contexts for every coin, trades only for this many hot coins
    hyperliquid_trades_max: int = 70   # = the universe (max_pairs)
    # Bitget: at most this many channels per connection (their recommendation is < 50)
    bitget_channels_per_connection: int = 45
    # Mapping sanity: a coin is dropped for a venue when its price differs from Binance by more than this
    max_price_deviation: float = 0.1
    # Per-second flow history: long for the big venues (1h windows), short for the rest
    flow_history_sec: int = 3600
    flow_history_short_sec: int = 900
    # Aggregated 15m flow columns are used by scoring once this many candles were accumulated live
    agg_min_candles: int = 20
    # ONE-VENUE anomaly: this share of the 5m net flow came from one venue while it moved the price
    one_venue_share: float = 0.8
    one_venue_min_usd: float = 250_000


@dataclass(frozen=True)
class RiskConfig:
    """
    Position sizing shown on an entered card (webui.sizing_view): information for the manual trader, never an order.
    - max leverage: the isolated-margin liquidation (about 1/L - maintenance away from the entry) stays at least
      liq_stop_margin x the stop distance away, so a gap through the stop is not a liquidation;
    - position size: only with account_usd > 0 (config.local.toml [risk]); notional so that the stop loses risk_pct of
      the account including the round-trip execution cost.
    """
    account_usd: float = 0.0
    risk_pct: float = 1.0
    liq_stop_margin: float = 1.5


@dataclass(frozen=True)
class NotifyConfig:
    """Optional notifications for a manual trader away from the screen (off by default)."""
    enabled: bool = True
    toast: bool = False
    telegram_token: str = ""
    telegram_chat_id: str = ""
    # A forum supergroup next to the channel (2026-10-12): every message also goes to its topic's thread there;
    # 'service' messages (feeds down, component errors) go ONLY to the group. Empty group id = channel only.
    group_chat_id: str = ""
    topic_briefing: int = 0       # briefings, cards, recap, macro reminders
    topic_signals: int = 0        # card events: ENTRY / TP / SL / CLOSED / RESTOP
    topic_alerts: int = 0         # zone reactions / breaks, 15m shocks, bias changes, anomalies
    topic_demo: int = 0           # BingX demo fills / exits / risk stop
    topic_service: int = 0        # feeds down, component errors
    # the owner: no 'in the zone, waiting for the trigger' messages - only what happened to a trade
    events: tuple = ('ENTRY', 'TP', 'SL', 'CLOSED', 'RESTOP')
    # the owner's token / channel from the environment (TELEGRAM_BOT_TOKEN / TELEGRAM_CHANNEL_ID) when these are empty


@dataclass(frozen=True)
class BriefingConfig:
    """Telegram briefings / watch alerts (briefing.py) for the coins that lead the market (the owner, 2026-10-05)."""
    enabled: bool = True
    coins: tuple = ('BTC', 'ETH', 'XAU')          # the owner 2026-10-07: forecasts only for these three
    # (HH:MM Moscow, title): before the Tokyo (03:00 MSK), London (10:00 MSK) and New York cash (16:30 MSK) opens + recap
    schedule: tuple = (('02:30', 'Сводка перед Азией'), ('09:30', 'Сводка перед Лондоном'),
                       ('16:00', 'Сводка перед Нью-Йорком'), ('23:30', 'recap'))
    span_atr_1d: float = 5.0           # zones within this many daily ATRs of the price (3 resistances / 2 supports)
    shock_z: float = 4.0               # a 15m move of >= this x the coin's typical 15m move ...
    shock_min_pct: float = 0.012       # ... and >= 1.2%
    # owner 2026-10-18: the weekly background is not 'bull' / 'bear' while the 4h trends the other way with ADX(4h) >=
    # this (BTC 'bull' in 20 of 20 briefings 10-12..10-18 with 4h down, ADX 4h 22 -> 49): it reads 'conflict' (0 = off)
    bias_h4_adx: float = 25.0


@dataclass(frozen=True)
class LoggingConfig:
    file: str = "scanner.log"
    max_bytes: int = 10 * 1024 * 1024
    backups: int = 5


@dataclass(frozen=True)
class JournalConfig:
    """Signal journal (journal.py) and outcome tracking."""
    # A clean v2 journal. The legacy database is retained only as a read-only
    # forensic artifact and is never opened by the working process.
    db_path: str = "data/signals_v2.db"
    # Same symbol + same setup is logged again only after this long
    cooldown_sec: int = 1800
    eval_interval_sec: int = 60
    # Rows evaluated per pass; one 1m-kline request fills every due horizon of a row (weight <= 2 each)
    max_evals_per_pass: int = 60
    # audit #21 (2026-10-18): an entry's outcome (p(TP1) of geometry.HIT_RATE) is replayed over the trade's real life,
    # not the 8h horizon - live trades have no clock (structural_lifetimes): 25% of demo trades ran > 8h, 10% > 29h.
    # The 8h label stays as a provisional one; OPEN / TP1 / TP2 entries are relabelled over this many hours
    outcome_life_h: int = 72
    # Stored with every row; stats.py compares only rows produced by the same signal logic
    # eng-155: eng-153 (sweep trigger) / eng-154 / eng-155 (break-even, half at +1R) went live without the bump - their
    # rows of 2026-10-24 15:12 until this bump are labelled eng-152
    # eng-162 (external audit EH-LOGIC-001): eng-156..161 changed detection / vetoes / journaling under the eng-155 label
    logic_version: str = "v2-initial"
    # eng-87: WAITING cards of this logic version or later survive a restart under a newer logic_version (relabelled to
    # it): a bump that changes only trade management / execution / the journal no longer expires them (51 waiting cards
    # expired by the bumps of 11-13.10, 108 in the laptop journal). Raise it to the new logic_version whenever a bump
    # changes how a card is detected, planned or vetoed
    # eng-162: eng-156..161 changed vetoes (against_bias blocking, crowd_max), enabled setups, detection (DUMP START,
    # small caps, median RVOL) - by the rule above the waiting cards of older versions expire at this restart
    keep_waiting_from: str = "v2-initial"
    # eng-58: strategies are judged over every logic version from this one on (57 versions in 8 days left no version
    # with 30 clusters: the verdict waited forever); card_r of rows before eng-58 was gross - stats.card_r_net nets it
    verdict_since: str = "v2-initial"
    # Prices of the whole universe are snapshotted this often: the market baseline for Edge
    # 5 min: the nearest snapshot is at most 2.5 min off the signal's window (with 15 min the 15m-horizon Edge
    # baseline could be offset by ~7.5 min at each end)
    universe_snapshot_sec: int = 300
    # Round-trip trading cost used by stats.py for net R / returns (taker 0.05% per side)
    fee_round_trip: float = 0.001
    # Open cards / sweep histograms survive restarts here
    state_path: str = "data/scanner_state_v2.json"




@dataclass(frozen=True)
class IcebergConfig:
    # iceberg.py: executed at one price >= multiple x the largest size ever shown there, >= min_usd, within window_sec
    # of the level's last execution, while nothing traded through it
    window_sec: int = 120
    multiple: float = 3.0
    min_usd: float = 50_000
    min_refills: int = 2           # book snapshots showing the level again after it was hit (a real refill)


@dataclass(frozen=True)
class ExecutorConfig:
    # Legacy executor parameters are retained only for schema compatibility.
    # No exchange orders are permitted by the default v2 profile; credentials
    # are environment-only and a separate testnet gate is required.
    enabled: bool = False
    chase_limit_atr: float = 0.5
    # eng-169e (the owner, 2026-10-26): no demo entry when BingX's price is off Binance's by more than this (VST small
    # caps drift away from the market: LAB +14%, PONS +8.5% at the exit). Measured on the demo: |basis| >= 0.6% at the
    # entry lost 0.55R a trade to its card (12 trades) against 0.06R below it. 0 = off
    max_entry_basis: float = 0.006
    # eng-170 (the owner): no cap on open positions, but a stop always has its slot. BingX holds 200 TP / SL orders per
    # account (110206); an entry that would leave fewer than tpsl_reserve free (after cancelling far TP3s) is not
    # opened, and the count is logged as a WARNING from tpsl_warn
    tpsl_cap: int = 200
    tpsl_reserve: int = 3
    tpsl_warn: int = 170
    # eng-171 (the owner): only the stop + one target rest on BingX (tp0, or TP1 without it); the later targets are
    # market reduceOnly exits on the card's TP1 / TP2 events - a position holds 2 TP / SL orders, then 1
    virtual_tps: bool = True
    api_key: str = ""
    api_secret: str = ""
    risk_pct: float = 1.0           # the stop costs this share of account_usd
    # Sizing base, not the demo balance: the demo holds ~330k VST, and 1% of that exceeded BingX's per-symbol position
    # limits (5-10k USDT on XRP / TRX at 20x). R is what is compared, so the base only has to be tradable
    account_usd: float = 10_000.0
    max_notional_usd: float = 4_000.0
    limit_wait_min: int = 15      # a touch plan's BingX limit kept this long after Binance's touch (eng-46)
    # eng-105: partial profit at +1R - partial_share of the position out at +partial_r R (an exchange take-profit
    # order); the rest keeps its stop and the method's exit (break-even after +1R is off since eng-111). Skipped where
    # the plan's TP1 is nearer than +1R. ON (0.5) since eng-155, every plan incl. trailing ones (eng-162).
    # eng-105: no resting limits - a touch of the zone only arms the entry; the trade opens at the CLOSE of
    # the trigger-timeframe candle that touched the zone and closed back on the trade's side of its line
    touch_confirm_close: bool = True
    partial_r: float = 1.0
    partial_share: float = 0.5       # eng-155 (the owner): half out at +1R, open trades and trailing plans too (eng-162)
    max_leverage: int = 5            # eng-84: 2-5x (the 3-5-7 rule); the risk is set by the stop, cross margin
    # eng-58, the account's day (prop firms: daily loss 1-5%, 2-3 trades a day, a pause after a streak). eng-125: the
    # These are opt-in research controls; a demo run remains observable unless a local config enables a limit.
    daily_loss_r: float = 0.0
    max_trades_day: int = 0
    pause_losses: int = 0
    pause_hours: float = 0.0
    strategy_kill_r: float = 0.0
    strategy_kill_n: int = 30
    day_alert_r: float = 0.0
    # owner 2026-10-18 (live demo 10-11..10-17: 3 longs in one 15 min all stopped, LDO/ATOM/VIRTUAL, ONDO/FIL/NIGHT,
    # MAGIC/ALGO/APE): at most one demo entry per direction within cluster_entry_sec (0 = off)
    cluster_entry_sec: int = 0       # eng-148, the owner: off - the demo shows every trade
    # Every setup is eligible for demo execution. Keep this empty so performance history, archive labels, and regime
    # statistics cannot turn a playbook into SETUP_OFF.
    demo_off_setups: tuple = ()
    db_path: str = "data/demo_trades_v2.db"
    daily_summary: bool = True        # per-strategy R of yesterday's demo trades to the demo topic at 00:05 UTC


@dataclass(frozen=True)
class RecorderConfig:
    # Live-only data (per-second flow of all venues, 500-level books, per-venue OI / funding) to Parquet: recorder.py
    enabled: bool = True
    root: str = os.path.join('data', 'recorder')
    # the disk filled up on 2026-09-30 (state saves failed): keep this many days, never write below this much free
    keep_days: int = 30
    min_free_gb: float = 5.0


@dataclass
class AppConfig:
    fred_enabled: bool = False
    exchange: ExchangeConfig = field(default_factory=ExchangeConfig)
    timeframe: TimeframeConfig = field(default_factory=TimeframeConfig)
    metrics: MetricsConfig = field(default_factory=MetricsConfig)
    scoring: ScoringConfig = field(default_factory=ScoringConfig)
    ws: WSConfig = field(default_factory=WSConfig)
    tier0: Tier0Config = field(default_factory=Tier0Config)
    rest: RestConfig = field(default_factory=RestConfig)
    journal: JournalConfig = field(default_factory=JournalConfig)
    sweeps: SweepConfig = field(default_factory=SweepConfig)
    liquidations: LiquidationConfig = field(default_factory=LiquidationConfig)
    depth: DepthConfig = field(default_factory=DepthConfig)
    orderflow: OrderflowConfig = field(default_factory=OrderflowConfig)
    levels: LevelsConfig = field(default_factory=LevelsConfig)
    zones: ZonesConfig = field(default_factory=ZonesConfig)
    strategies: StrategiesConfig = field(default_factory=StrategiesConfig)
    market: MarketConfig = field(default_factory=MarketConfig)
    web: WebConfig = field(default_factory=WebConfig)
    positioning: PositioningConfig = field(default_factory=PositioningConfig)
    venues: VenuesConfig = field(default_factory=VenuesConfig)
    notify: NotifyConfig = field(default_factory=NotifyConfig)
    briefing: BriefingConfig = field(default_factory=BriefingConfig)
    risk: RiskConfig = field(default_factory=RiskConfig)
    logging: LoggingConfig = field(default_factory=LoggingConfig)
    recorder: RecorderConfig = field(default_factory=RecorderConfig)
    executor: ExecutorConfig = field(default_factory=ExecutorConfig)
    iceberg: IcebergConfig = field(default_factory=IcebergConfig)


# EDGEHUNTER_CONFIG (legacy PUMP_CONFIG) points at another overrides file (a dev / test run beside the live bot, its own ports and switches)
LOCAL_CONFIG_PATH = os.environ.get('EDGEHUNTER_CONFIG') or os.environ.get('PUMP_CONFIG') or os.path.join(os.path.dirname(os.path.abspath(__file__)), 'config.local.toml')


# audit F07: the domains of the overrides that size real risk (the type check let risk_pct = NaN, partial_share = 1.5,
# max_leverage = -2 through). (low, high, low inclusive); None = unbounded
_RANGES: Dict[Tuple[str, str], Tuple[Optional[float], Optional[float], bool]] = {
    ('levels', 'resample_min_coverage'): (0.0, 1.0, False),
    ('levels', 'stop_buffer_atr'): (0.0, None, True),
    ('executor', 'partial_r'): (0.0, None, False),
    ('web', 'port'): (1, 65535, True),
    ('executor', 'risk_pct'): (0.0, 100.0, False),
    ('executor', 'partial_share'): (0.0, 1.0, True),
    ('executor', 'max_leverage'): (1, None, True),
    ('executor', 'max_notional_usd'): (0.0, None, False),
    ('executor', 'daily_loss_r'): (0.0, None, True),
    ('executor', 'max_trades_day'): (0, None, True),
    ('executor', 'pause_losses'): (0, None, True),
}


def _in_range(section: str, key: str, value):
    rng = _RANGES.get((section, key))
    if rng is not None:
        lo, hi, lo_incl = rng
        if lo is not None and (value < lo or (value == lo and not lo_incl)) or hi is not None and value > hi:
            raise ValueError(f"[{section}] {key}: {value!r} is outside its domain "
                             f"{'[' if lo_incl else '('}{lo}, {hi if hi is not None else 'inf'}]")
    return value


def _coerce(section: str, key: str, current: Any, value: Any) -> Any:
    """Type-check one override against the default's type (lists become tuples, ints are accepted for floats)."""
    if isinstance(current, bool):
        if not isinstance(value, bool):
            raise ValueError(f"[{section}] {key}: expected true/false, got {value!r}")
        return value
    if isinstance(current, tuple):
        if not isinstance(value, (list, tuple)):
            raise ValueError(f"[{section}] {key}: expected a list, got {value!r}")
        return tuple(value)
    if isinstance(current, float):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"[{section}] {key}: expected a number, got {value!r}")
        import math
        if not math.isfinite(value):
            raise ValueError(f"[{section}] {key}: must be a finite number, got {value!r}")   # audit F07: NaN passed
        return _in_range(section, key, float(value))
    if isinstance(current, int):
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"[{section}] {key}: expected an integer, got {value!r}")
        if key.endswith(('_window', '_period', '_bars', '_candles')) and value < 1:
            raise ValueError(f"[{section}] {key}: a window / period must be >= 1, got {value!r}")
        return _in_range(section, key, value)
    if isinstance(current, str):
        if not isinstance(value, str):
            raise ValueError(f"[{section}] {key}: expected a string, got {value!r}")
        return value
    raise ValueError(f"[{section}] {key}: cannot be overridden")


def apply_overrides(config: AppConfig, overrides: Dict[str, Any]) -> AppConfig:
    """Apply typed section tables and scalar AppConfig switches; reject unknown or wrongly typed values."""
    for section, values in overrides.items():
        if hasattr(config, section) and not isinstance(getattr(config, section), (dict,)) \
                and not dataclasses.is_dataclass(getattr(config, section)):
            current = getattr(config, section)
            setattr(config, section, _coerce('app', section, current, values))
            continue
        if not hasattr(config, section) or not isinstance(values, dict):
            raise ValueError(f"Unknown config section [{section}]")
        current = getattr(config, section)
        names = {f.name for f in dataclasses.fields(current)}
        changes = {}
        for key, value in values.items():
            if key not in names:
                raise ValueError(f"Unknown config key [{section}] {key}")
            changes[key] = _coerce(section, key, getattr(current, key), value)
        setattr(config, section, dataclasses.replace(current, **changes))
    return config


def load_overrides(config: AppConfig, path: str = LOCAL_CONFIG_PATH) -> AppConfig:
    if not os.path.exists(path):
        return config
    try:
        import tomllib
    except ModuleNotFoundError:                       # Python 3.10 compatibility
        import tomli as tomllib
    with open(path, 'rb') as f:
        overrides = tomllib.load(f)
    executor_overrides = overrides.get('executor') or {}
    if any(key in executor_overrides for key in ('api_key', 'api_secret')):
        raise ValueError('[executor] api_key/api_secret are environment-only; remove them from the config file')
    apply_overrides(config, overrides)
    logger.info(f"Config overrides loaded from {path}: {', '.join(f'[{s}]' for s in overrides)}")
    return config


CONFIG = load_overrides(AppConfig())
