"""Versioned v2 observation journal.

Rows carry source-manifest, feature-schema and execution-model provenance.
Reference prices, estimated replay values and exchange-confirmed fills are
separate fields. The journal refuses unmarked legacy databases.
"""
import asyncio
import bisect
import json
import logging
import math
import os
import sqlite3
import threading

import numpy as np
import time
from typing import Dict, List, Optional, Tuple

from config import CONFIG
from levels import simulate
from strategies import STRATEGIES, confirm
from scorer import LONG_PHASES, SHORT_PHASES
from sqlsafe import identifier
from core.provenance import fields as provenance_fields
from core.source_manifest import SOURCE_MANIFEST_VERSION, source_manifest_hash


# Alternative entries are measured on the same card but never become the card's primary trade.  Keep
# the reason list centralized so old rows without the explicit flag can still be classified correctly.
BENCHMARK_REASONS = frozenset({
    'flow_entry', 'reclaim_entry', 'weak_mss', 'variant_ce_limit', 'variant_fvg_edge',
    'variant_pool2', 'variant_retest', 'variant_shift', 'variant_st_stop', 'variant_orb_open',
})


def is_benchmark_reason(reason: Optional[str]) -> bool:
    text = str(reason or '')
    return text in BENCHMARK_REASONS or text.startswith('variant_')






def _anchor_json(plan: Optional[Dict]) -> Optional[str]:
    anchor = (plan or {}).get('anchor')
    return json.dumps(anchor, separators=(',', ':'), default=float) if anchor else None


def _strategy_of(group_key: str) -> Optional[str]:
    from strategies import SETUPS
    key = group_key.split(' ', 1)[1] if group_key.split(' ', 1)[0] in ('ENTRY', 'SL', 'TP3', 'CLOSED', 'INVALID', 'MISSED', 'EXPIRED') else group_key
    entry = SETUPS.get(key)
    return entry[0] if entry else None


def _policy_text(value) -> Optional[str]:
    """Store lifecycle policy values as SQLite-safe text, including structured exit specs."""
    if value is None:
        return None
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, separators=(',', ':'), sort_keys=True, default=str)
    return str(value)

logger = logging.getLogger(__name__)

FEATURE_SCHEMA_VERSION = 'features-v3'
EXECUTION_MODEL_VERSION = 'execution-v2-reference-only'

# Horizon label -> minutes after the signal
# 8h = a trade's lifetime (levels.trade_ttl_sec): entries are replayed over it (a 4h replay marked every longer trade
# to its 4h close)
HORIZONS = {'15m': 15, '1h': 60, '3h': 180, '4h': 240, '6h': 360, '8h': 480,
            '12h': 720, '24h': 1440, '2d': 2880, '3d': 4320, '7d': 10080}
# Only the short horizons run in the live loop.  The longer windows are
# evaluated by an explicit backfill/report process so a 7d request cannot
# increase scanner latency or exchange load.
LIVE_HORIZONS = {'15m': 15, '1h': 60, '3h': 180, '4h': 240, '6h': 360, '8h': 480}
# Outcome windows start at the first FULL minute after the signal; a horizon is due once its last 1m candle has
# closed, i.e. up to one minute + this margin after ts + horizon. Evaluated earlier, the last candle was still
# running and its "close" was the live price (measured: 41 of 53 rows off by up to 0.2%).
CLOSE_MARGIN_MS = 5_000


STRATEGY_CLASS = {'breakout': 'trend', 'continuation': 'trend', 'orb': 'trend', 'cup_handle': 'trend',
                  'trendline': 'structure', 'trendline_break': 'structure', 'trendline_touch': 'structure',
                  'sweep': 'structure', 'wyckoff': 'structure', 'supply_demand': 'structure',
                  'connors': 'mean_reversion', 'silver_bullet': 'structure', 'bollinger': 'mean_reversion', 'bollinger_wm': 'mean_reversion',
                  'bollinger_method3': 'mean_reversion', 'bollinger_method1': 'trend', 'market_profile': 'mean_reversion',
                  'value_area': 'mean_reversion', 'auction': 'mean_reversion', 'cascade': 'structure',
                  'pump_start': 'trend', 'dump_start': 'trend', 'pump_top': 'mean_reversion',
                  'dump_bounce': 'mean_reversion', 'pump': 'mean_reversion', 'po3': 'structure', 'oi_build': 'trend'}


def strategy_class(mode: Optional[str]) -> Optional[str]:
    """eng-148 (audit 3 / 31): the exit class a strategy belongs to, journaled for a later TP1 floor by class."""
    return STRATEGY_CLASS.get(mode or '')


def excursions(row: Dict, window: List) -> Dict:
    """eng-148 (stage 0): the trade's MFE / MAE in R up to its stop (or the window's end), over the first 10 15m bars
    (when the window covers them), and the best move in the 15 15m bars after the stop
    (post_stop_mfe_r: how often the stop was a raid that then went the trade's way). The 1m window starts at the entry."""
    e, sl, d = row.get('entry'), row.get('sl'), row.get('direction')
    if not e or not sl or d not in (-1, 1) or d * (e - sl) <= 0 or not window:
        return {}
    risk = d * (e - sl)
    # 15m bars for every timeframe (review of eng-148: 4h-tf bars need days of minutes, only survivors had them)
    bar = 15

    def fav(k):
        return d * ((float(k[2]) if d > 0 else float(k[3])) - e) / risk

    def adv(k):
        return d * ((float(k[3]) if d > 0 else float(k[2])) - e) / risk

    stop_i = next((i for i, k in enumerate(window) if adv(k) <= -1), None)
    through = CONFIG.levels.target_through_bps / 1e4
    if row.get('limit_entry'):
        # a resting limit the first hour only touched (never traded through it) - the demo / replay fill is optimistic
        hit = any((float(k[3]) < e * (1 - through)) if d > 0 else (float(k[2]) > e * (1 + through)) for k in window[:60])
        opt = {'optimistic_fill': int(not hit)}
    else:
        opt = {}
    life = window[:stop_i + 1] if stop_i is not None else window
    out = {'mfe_life_r': max(fav(k) for k in life), 'mae_life_r': max(-1.0, min(adv(k) for k in life)), **opt}
    if len(window) >= 10 * bar:
        n10 = window[:10 * bar]
        out['mfe_n10_r'], out['mae_n10_r'] = max(fav(k) for k in n10), min(adv(k) for k in n10)
    if stop_i is not None and len(window) >= stop_i + 1 + 15 * bar:
        out['post_stop_mfe_r'] = max(fav(k) for k in window[stop_i + 1:stop_i + 1 + 15 * bar])
    # stage 3 shadow (audit 14): a time stop - out at the close of the 8th working bar when the trade has not made
    # 0.4R by then and was not stopped before; 1 = it would have fired, time_stop_r = the R of that exit (before costs)
    n8 = 8 * bar
    if len(window) >= n8 and (stop_i is None or stop_i >= n8):
        fired = max(fav(k) for k in window[:n8]) < 0.4
        out['time_stop'] = int(fired)
        if fired:
            out['time_stop_r'] = d * (float(window[n8 - 1][4]) - e) / risk
    # on the first 8h for every entry (the life relabel would give only the survivors a longer window)
    out.update(_shadow_exits(row, window[:480], e, row.get('sl'), d, risk))
    return out


def _to_tp1(window: List, start: int, e: float, sl: float, tp1: float, d: int, risk: float) -> float:
    """The R of a trade from minute `start`: the stop's touch first (-1, the conservative order inside a minute), else
    TP1's touch (+R:R), else out at the window's last close."""
    for k in window[start:]:
        lo, hi = float(k[3]), float(k[2])
        if (lo <= sl) if d > 0 else (hi >= sl):
            return -1.0
        if (hi >= tp1) if d > 0 else (lo <= tp1):
            return d * (tp1 - e) / risk
    return d * (float(window[-1][4]) - e) / risk


def _shadow_exits(row: Dict, window: List, e: float, sl: float, d: int, risk: float) -> Dict:
    """
    eng-149 (plan eng-148 stage 3; journal only, before costs, to TP1 or the 8h window's end):
    - two_stop_r (audit 14): two contours - out at the close of the first 15m bar (UTC-aligned) that CLOSED beyond the
      stop, or at the touch of a far stop 0.7 ATR (the plan's working ATR, atr_entry) beyond it; base_stop_r = the
      same trade with the plain stop on the touch, on the same window (the pair to compare);
    - retest_r (audit 15; sweeps with a zone_far): the second test of the entry after the price left it by >= 0.5R
      with no 15m close beyond the zone's far edge before it - the same stop / TP1 from that re-entry.
    """
    tp1, out = row.get('tp1'), {}
    if not tp1:
        # a system without a target (ORB, Turtles, Connors): held 8h with the stop on the touch (ORB opens compared)
        stop_i = next((i for i, k in enumerate(window) if ((float(k[3]) <= sl) if d > 0 else (float(k[2]) >= sl))), None)
        if stop_i is not None or len(window) >= 480:
            out['hold8_r'] = -1.0 if stop_i is not None else d * (float(window[-1][4]) - e) / risk
        return out
    if d * (tp1 - e) <= 0:
        return out
    out['base_stop_r'] = _to_tp1(window, 0, e, sl, tp1, d, risk)
    atr = row.get('atr_entry')
    if atr and atr > 0:
        far = sl - d * 0.7 * atr
        r = None
        for k in window:
            lo, hi, close = float(k[3]), float(k[2]), float(k[4])
            if (lo <= far) if d > 0 else (hi >= far):
                r = d * (far - e) / risk
                break
            if (hi >= tp1) if d > 0 else (lo <= tp1):
                r = d * (tp1 - e) / risk
                break
            if int(k[0]) % 900_000 == 840_000 and d * (close - sl) < 0:
                r = d * (close - e) / risk          # the 15m bar's close beyond the stop
                break
        out['two_stop_r'] = r if r is not None else d * (float(window[-1][4]) - e) / risk
    far_edge = row.get('zone_far')
    if far_edge:
        left = False
        for i, k in enumerate(window):
            lo, hi, close = float(k[3]), float(k[2]), float(k[4])
            if int(k[0]) % 900_000 == 840_000 and d * (close - far_edge) < 0:
                break                               # the zone's far edge broken by a 15m body: no second test
            if not left:
                left = d * ((hi if d > 0 else lo) - e) / risk >= 0.5
            elif (lo <= e) if d > 0 else (hi >= e):
                out['retest_r'] = _to_tp1(window, i, e, sl, tp1, d, risk)
                break
    return out


def _zone_far(tracked) -> Optional[float]:
    """eng-149: the far edge of a sweep's entry zone (the FVG's far side once armed, else the zone's), None elsewhere."""
    plan = tracked.plan or {}
    if tracked.mode != 'sweep':
        return None
    lo, hi = (plan.get('fvg') or [plan.get('zone_lo'), plan.get('zone_hi')])[:2]
    if lo is None or hi is None:
        return None
    return float(min(lo, hi) if tracked.direction > 0 else max(lo, hi))


def horizon_due_ms(ts_ms: int, minutes: int) -> int:
    """Epoch ms from which the `minutes` horizon of a row logged at ts_ms can be evaluated."""
    first_minute = -(-ts_ms // 60_000) * 60_000
    return first_minute + minutes * 60_000 + CLOSE_MARGIN_MS

SCHEMA = """
CREATE TABLE IF NOT EXISTS journal_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS signals (
    id INTEGER PRIMARY KEY,
    ts_ms INTEGER NOT NULL,
    symbol TEXT NOT NULL,
    kind TEXT NOT NULL,            -- 'structured' | 'anomaly' | 'setup' | 'entry' | 'card'
    group_key TEXT NOT NULL,       -- e.g. 'BULL A', 'BULL a (partial)', 'BEAR D', 'IMPULSE UP', 'ENTRY BULL B'
    direction INTEGER NOT NULL,    -- +1 bullish, -1 bearish, 0 no direction
    price REAL NOT NULL,           -- futures last price at the signal
    long_score INTEGER, short_score INTEGER, phases TEXT, tier0 INTEGER, tier2 INTEGER,
    rvol_1m REAL, oi_change_5m REAL, price_change_5m REAL, delta_ratio REAL, funding_8h REAL,
    ret_15m REAL, ret_1h REAL, ret_3h REAL, ret_4h REAL, ret_6h REAL, ret_8h REAL,
    ret_12h REAL, ret_24h REAL, ret_2d REAL, ret_3d REAL, ret_7d REAL,
    mfe_4h REAL, mae_4h REAL,
    eval_failed INTEGER NOT NULL DEFAULT 0,
    eval_incomplete INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_signals_ts ON signals(ts_ms);
CREATE INDEX IF NOT EXISTS idx_signals_group ON signals(group_key);
CREATE TABLE IF NOT EXISTS universe (
    ts_ms INTEGER NOT NULL,
    symbol TEXT NOT NULL,
    price REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_universe_ts ON universe(ts_ms);
CREATE INDEX IF NOT EXISTS idx_universe_sym ON universe(symbol, ts_ms, price);
-- Every live liquidation of every venue (prices in Binance units) and snapshots of the liquidation LEVELS the level map
-- used (estimated clusters 'liq_est', real Hyperliquid account liquidation prices 'liq_hl'): a forward test of whether
-- liquidations happen where the map expects them once price gets there (the map drops crossed clusters, so only a
-- snapshot taken BEFORE price arrives can be checked)
CREATE TABLE IF NOT EXISTS liquidations (
    ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL, price REAL NOT NULL, usd REAL NOT NULL, side INTEGER NOT NULL,
    venue TEXT, coverage TEXT NOT NULL DEFAULT 'PARTIAL_PUBLIC_STREAM'
);
CREATE INDEX IF NOT EXISTS idx_liquidations ON liquidations(symbol, ts_ms);
CREATE TABLE IF NOT EXISTS liq_levels (
    ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL, kind TEXT NOT NULL, price REAL NOT NULL, side INTEGER, usd REAL,
    ref_price REAL
);
CREATE INDEX IF NOT EXISTS idx_liq_levels ON liq_levels(symbol, ts_ms);
-- eng-132: a strategy that did not run on a coin for want of history ('skip: history N < M'), once a coin, strategy, day
CREATE TABLE IF NOT EXISTS history_skips (
    ts_ms INTEGER NOT NULL, symbol TEXT NOT NULL, strategy TEXT NOT NULL, held INTEGER NOT NULL, needed INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_history_skips ON history_skips(ts_ms);
"""

# Columns added after the first release; created on old databases by _migrate()
EXTRA_COLUMNS = {
    **{f'ret_{label}': 'REAL' for label in HORIZONS},
    'whale_net_5m': 'REAL',
    # eng-87: a card that ended WITHOUT an entry (EXPIRED / MISSED): the entry / stop its plan had at the zone's line -
    # MISSED cards had no levels at all, so what was missed could not be measured in R
    'plan_entry': 'REAL', 'plan_sl': 'REAL',
    # eng-88: OI over 15 / 60 minutes; the 5m taker flow as a share of the 24h volume (futures net, spot net) - the
    # whale-alert channels' normalisation ("order size 5.49% of the 24h volume")
    'oi_chg_15m': 'REAL', 'oi_chg_60m': 'REAL', 'flow_pct_5m': 'REAL', 'spot_flow_pct_5m': 'REAL',
    # eng-89: rush orders (one taker order over several levels) in the last 10 / 30 s, net count, USD, z vs the last hour;
    # the 5m futures flow over the book's depth within 1% (signed)
    'rush_n_10s': 'REAL', 'rush_n_30s': 'REAL', 'rush_net_30s': 'REAL', 'rush_usd_30s': 'REAL', 'rush_z_30s': 'REAL',
    'flow_depth_5m': 'REAL',
    # eng-100: the market regime at the signal - BTC's 7-day return over closed daily candles
    'btc_mom_7d': 'REAL',
    # eng-101: the shadowed vetoes (strategies.shadow_vetoes) that would have blocked this row's setup / entry
    'shadow_veto': 'TEXT',
    # Phase 1: benchmark/variant entry rows are explicit schema data, not primary vetoes.
    'is_benchmark_variant': 'INTEGER',
    # eng-104: the one regime (strategies/regime.py) at the entry: 'range pos 0.40 adx 23.6 h1 -1 h4 -1'
    'regime2': 'TEXT',
    # eng-108: the values of removed thresholds (sweep volume / depth / pool age), journaled to look at them later
    'sweep_rvol': 'REAL', 'sweep_depth_atr': 'REAL', 'pool_age_h': 'REAL',
    # eng-124: the stop's level kind and its measured pierce p50 / p80 / p90 (% of price): '<kind> 0.120/0.250/0.400'
    'stop_pierce': 'TEXT',
    # Signal-logic version that produced the row (NULL = before versioning)
    'logic_version': 'TEXT',
    'data_quality_ok': 'INTEGER',
    'eval_incomplete': 'INTEGER NOT NULL DEFAULT 0',
    'demo_eligible': 'INTEGER',
    'quarantined': 'INTEGER', 'quarantine_reason': 'TEXT',
    # Levels of entry rows (levels.py) and their replay (levels.simulate)
    'entry': 'REAL', 'sl': 'REAL', 'tp1': 'REAL', 'tp2': 'REAL', 'tp3': 'REAL',
    'filled': 'INTEGER', 'outcome': 'TEXT', 'r_tp1': 'REAL', 'r_tp2': 'REAL',
    # mtf-4: manual fill, R:R, veto / confirmation reasons
    'entry_fill': 'REAL', 'rr_tp1': 'REAL', 'low_rr': 'INTEGER', 'vetoed': 'TEXT', 'of_confirm': 'TEXT',
    # mtf-4 features (order flow, multi-venue, positioning): stats.py splits Edge by them
    'price_z': 'REAL', 'oi_z': 'REAL', 'spot_delta_1h': 'REAL', 'perp_delta_1h': 'REAL', 'perp_led': 'INTEGER',
    'spot_cvd_5m': 'REAL', 'futures_cvd_5m': 'REAL', 'agg_cvd_5m': 'REAL', 'agg_oi_change_5m': 'REAL',
    'agg_oi_change_1h': 'REAL', 'oi_venues': 'INTEGER',
    'iceberg_reason': 'TEXT',
    'agg_ready': 'INTEGER', 'top_venue': 'TEXT', 'top_venue_share': 'REAL', 'liq_long_5m': 'REAL',
    'liq_short_5m': 'REAL', 'cluster': 'INTEGER', 'depth_imb': 'REAL', 'top_ratio': 'REAL', 'basis': 'REAL',
    'sec_into_candle': 'INTEGER',
    # Market regime is a deterministic telemetry label; the removed ML fields
    # are intentionally absent from new journals.
    'regime': 'TEXT', 'exit_ts_ms': 'INTEGER',
    'source_commit': 'TEXT', 'implementation_hash': 'TEXT', 'source_dirty': 'INTEGER',
    'feature_schema_version': 'TEXT',
    # mtf-5: level-map sources of the entry zone / targets / stop, card outcomes (kind='card') with their reason
    'zone_src': 'TEXT', 'tp1_stepped': 'INTEGER', 'trade_mfe_r': 'REAL', 'trade_mae_r': 'REAL', 'tp1_src': 'TEXT', 'tp2_src': 'TEXT', 'tp3_src': 'TEXT', 'sl_src': 'TEXT', 'reason': 'TEXT',
    'setup_ts_ms': 'INTEGER',
    # positioning.py: Binance long/short accounts (global / top), Hyperliquid large accounts' net position, Coinbase premium
    'ls_global': 'REAL', 'ls_top': 'REAL', 'hl_net_usd': 'REAL', 'cb_premium': 'REAL', 'market_crowd': 'INTEGER',
    # eng-1: the strategy and its anchor (JSON), the market / coin context (universe median and BTC moves, the coin's
    # 1h trend, last hour's ATR / ATR14) and the replay with the stop at breakeven after TP1 (exit at TP2)
    'strategy': 'TEXT', 'anchor': 'TEXT', 'mkt_1h': 'REAL', 'mkt_4h': 'REAL', 'btc_1h': 'REAL', 'btc_4h': 'REAL', 'mkt_1d': 'REAL', 'btc_1d': 'REAL', 'coin_trend': 'INTEGER',
    'contract_id': 'TEXT', 'contract_source': 'TEXT', 'geometry_source': 'TEXT', 'planned_r': 'REAL',
    'time_exit_policy': 'TEXT', 'trail_policy': 'TEXT', 'partial_policy': 'TEXT', 'risk_units_planned': 'REAL',
    'vol_ratio': 'REAL', 'r_be': 'REAL', 'outcome_h': 'INTEGER',
    # eng-2: the coin's 24h futures quote volume (liquidity: patterns on thin coins are one order's work)
    'volume_24h': 'REAL',
    # eng-4: the 8h horizon (entries replayed over the trade's life), the other venues' funding and long/short
    # ratios, time of day, the sweep candle's liquidations / OI change
    'ret_8h': 'REAL', 'agg_funding_8h': 'REAL', 'ls_bybit': 'REAL', 'ls_okx': 'REAL', 'hour_utc': 'INTEGER',
    'weekend': 'INTEGER', 'liq_on_wick': 'REAL', 'oi_change_sweep': 'REAL', 'adx': 'REAL',
    # eng-3: entry confirmations (strategies/confirm.py, JSON {name: true / false / null | order-flow kind}) and how
    # many were positive
    'confirms': 'TEXT', 'conf_n': 'INTEGER',
    # eng-137 (audit A02): how the rest of the entry minute was judged ('trades' / 'clean' / 'ambiguous') and the
    # pessimistic card R when that minute's range reached the stop with no trades to order it (= card_r otherwise)
    'entry_min': 'TEXT', 'card_r_low': 'REAL',
    # the coin's weekly trend (distance from its weekly EMA in weekly standard deviations) and the universe's share
    # above its weekly EMA: context, never a filter (the weekly EMA tested as no level of its own, 2026-09-27)
    'trend_w': 'REAL', 'breadth_w': 'REAL',
    # ICT premium / discount: the entry's place in the 48h dealing range for its direction (0 = cheapest end)
    'range_pos': 'REAL',
    # eng-147: the zone's trade-side edge at the trigger and how far the trigger close ran past it (working-tf ATRs);
    # the excursions over 4h from the ENTRY in R, signed by the direction (mfe_4h / mae_4h are raw highs / lows vs
    # the signal price, whatever the direction)
    'zone_edge': 'REAL', 'trigger_over_atr': 'REAL', 'mfe_r': 'REAL', 'mae_r': 'REAL',
    # eng-148 (stage 0): excursions in R over the trade's life (to the stop / the window's end), over 10 15m bars,
    # the best move in 15 15m bars AFTER a stop; the cost in R; the strategy class; the place
    # in the pass's crowd ranking (0 = best); the residual R:R from the trigger price; a limit fill the price only
    # touched (no trade through by a tick: optimistic on the demo)
    'mfe_life_r': 'REAL', 'mae_life_r': 'REAL', 'mfe_n10_r': 'REAL', 'mae_n10_r': 'REAL', 'post_stop_mfe_r': 'REAL',
    'cost_r': 'REAL', 'strat_class': 'TEXT', 'crowd_pos': 'INTEGER', 'rr_trigger': 'REAL', 'optimistic_fill': 'INTEGER',
    'time_stop': 'INTEGER', 'time_stop_r': 'REAL',
    # eng-149 (plan eng-148 stages 0.4 / 2.4 / 3.2 / 3.4 / 3.5 / 3.7 / 3.8; journal only): see scanner._shadow_market /
    # _shadow_coin and journal.excursions
    'btc_below_ema50_4h': 'INTEGER', 'liq_cascade_2h': 'REAL', 'mkt_down_alt': 'INTEGER', 'smt_majors': 'INTEGER',
    'nr4': 'INTEGER', 'nr7': 'INTEGER', 'inside_day': 'INTEGER', 'atr_ratio': 'REAL', 'vol_regime': 'TEXT',
    'range_tf': 'TEXT', 'range_pos_tf': 'REAL', 'range_pos_1h': 'REAL', 'zone_moved': 'TEXT', 'zone_move_atr': 'REAL', 'sl_old': 'REAL', 'sl_near': 'REAL',
    # historical Pump/Dump feature columns retained for old journal rows
    'rvol_1m_med': 'REAL', 'pd_vol_ratio_5m': 'REAL', 'pd_vol_cluster': 'INTEGER', 'pd_range_ratio': 'REAL',
    'pd_move3': 'REAL', 'pd_move6': 'REAL', 'pd_move12': 'REAL', 'pd_breakout': 'REAL', 'pd_quiet': 'REAL',
    'pd_late': 'INTEGER', 'pd_spike_fail': 'INTEGER', 'pd_phase': 'TEXT', 'pd_activation_lead_s': 'REAL',
    'smallcap': 'INTEGER', 'flow_src': 'TEXT', 'pd_base_n': 'INTEGER', 'pd_range_cluster': 'INTEGER',
    'pd_green4': 'INTEGER', 'pd_green6': 'INTEGER', 'pd_above_ema20': 'INTEGER', 'pd_ema20_slope': 'REAL',
    'pd_pullback': 'REAL', 'pd_trades_ratio_5m': 'REAL', 'pd_price_vs_ma12h': 'REAL', 'pd_vs_btc': 'REAL', 'pd_hn': 'REAL', 'pd_atr5': 'REAL', 'mss_level': 'REAL', 'pd_vpin': 'REAL', 'pd_impact_ratio': 'REAL', 'flow_15m': 'REAL', 'pd_dump_oi_regime': 'TEXT', 'pd_rolling_bar': 'INTEGER', 'rush_fill_n_30s': 'REAL', 'pd_btc_beta': 'REAL', 'pd_vs_btc_resid': 'REAL',
    'atr_entry': 'REAL', 'zone_far': 'REAL', 'two_stop_r': 'REAL', 'base_stop_r': 'REAL', 'retest_r': 'REAL',
    'hold8_r': 'REAL',
    # extdata.py: Deribit BTC DVOL and its 1h change, BTC options put / call OI; the next-funding spread across
    # Binance / Bybit / Hyperliquid (8h-equivalent); OKX / Bybit book imbalance within 0.5%
    'dvol_btc': 'REAL', 'dvol_chg_1h': 'REAL', 'pc_oi_btc': 'REAL', 'funding_spread': 'REAL',
    'okx_book_imb': 'REAL', 'bybit_book_imb': 'REAL',
    # eng-134 shadow: Upbit KRW premium % over the Binance futures price (extdata.kimchi), journal only;
    # eng-135 shadow: the coin's newest Binance / Upbit announcement (event_risk.news_of) and its age in hours
    'kimchi_prem': 'REAL', 'news': 'TEXT', 'news_age_h': 'REAL',
    # iceberg.py: hidden limit orders refilled at one price over the last 5 minutes (bid - ask USD, count)
    'iceberg_net_5m': 'REAL', 'iceberg_n_5m': 'REAL', 'daily_bias': 'REAL', 'weekly_bias': 'REAL', 'btc_bias': 'REAL', 'vpin': 'REAL', 'vol_entropy': 'REAL', 'lead_venue': 'TEXT', 'lead_corr': 'REAL', 'card_r': 'REAL', 'card_id': 'TEXT', 'funding_hours': 'REAL',
    'prem_1h': 'REAL', 'prem_z': 'REAL', 'funding_1h': 'REAL', 'oi_vol': 'REAL', 'er_1h': 'REAL', 'chop_1h': 'REAL',
    'rs_btc_z': 'REAL', 'event_risk': 'TEXT', 'near52': 'REAL', 'vol_rank': 'REAL', 'liq_proxy': 'REAL',
    'units': 'REAL', 'best_tp': 'INTEGER', 'trend_4h': 'REAL', 'trend_1d': 'REAL', 'rr_blend': 'REAL', 'rr_reason': 'TEXT',
    # P0 execution contract: stable diagnostics for a rejected level payload or
    # a risk gate that fired after plan/fill translation.
    'geometry_error': 'TEXT', 'risk_gate_reason': 'TEXT',
    'weis_ratio': 'REAL', 'tp1_min': 'REAL', 'limit_entry': 'INTEGER',
    # v2 execution semantics: planned/reference prices are separate from an
    # estimated replay fill and an exchange-confirmed fill.  A historical OHLC
    # touch can never populate actual_fill.
    'reference_price': 'REAL', 'estimated_fill': 'REAL', 'actual_fill': 'REAL',
    'execution_status': 'TEXT', 'execution_model_version': 'TEXT',
    'source_manifest_version': 'TEXT', 'source_manifest_hash': 'TEXT',
    'funding_status': 'TEXT', 'agg_funding_kind': 'TEXT',
    'return_basis': 'TEXT',
    # audit 2026-10-18: the thirds-model expectancy at the entry (exp_model, exp_note when it was only a shadow) and the
    # nearest opposing level before TP1 (obstacle_r in R from the entry, its source): diagnostics, never a filter
    'exp_model': 'REAL', 'exp_note': 'TEXT', 'obstacle_r': 'REAL', 'obstacle_src': 'TEXT',
    # eng-133 shadow features (extdata.macro_loop): TradFi perpetuals' changes %, NYSE session flag, previous VIX close,
    # Fear & Greed, spot-ETF net flow USD m (1 day / 3 days, visible from D+1 08:00 UTC): journal only, never a filter
    'xau_chg_1h': 'REAL', 'xau_chg_24h': 'REAL', 'oil_chg_1h': 'REAL', 'oil_chg_24h': 'REAL', 'spy_chg_1h': 'REAL', 'spy_chg_24h': 'REAL', 'qqq_chg_1h': 'REAL', 'qqq_chg_24h': 'REAL', 'us_session': 'REAL', 'vix_prev': 'REAL', 'fng': 'REAL', 'etf_flow_1d': 'REAL', 'etf_flow_3d': 'REAL',
}

FEATURE_KEYS = {
    # journal column: signal key
    'price_z': 'price_z', 'oi_z': 'oi_z', 'spot_delta_1h': 'spot_delta_1h', 'perp_delta_1h': 'perp_delta_1h',
    'spot_cvd_5m': 'spot_cvd_5m', 'futures_cvd_5m': 'futures_cvd_5m', 'agg_cvd_5m': 'agg_cvd_5m',
    'agg_oi_change_5m': 'agg_oi_change_5m', 'agg_oi_change_1h': 'agg_oi_change_1h', 'oi_venues': 'oi_venues',
    'top_venue': 'top_venue', 'top_venue_share': 'top_venue_share',
    'liq_long_5m': 'liq_long_5m', 'liq_short_5m': 'liq_short_5m', 'depth_imb': 'depth_imb', 'top_ratio': 'top_ratio',
    'basis': 'basis', 'regime': 'regime',
    'ls_global': 'ls_global', 'ls_top': 'ls_top', 'hl_net_usd': 'hl_net_usd', 'cb_premium': 'cb_premium',
    'market_crowd': 'market_crowd', 'mkt_1h': 'mkt_1h', 'mkt_4h': 'mkt_4h', 'btc_1h': 'btc_1h', 'btc_4h': 'btc_4h', 'mkt_1d': 'mkt_1d', 'btc_1d': 'btc_1d',
    'coin_trend': 'coin_trend', 'vol_ratio': 'vol_ratio', 'volume_24h': 'volume_24h',
    'agg_funding_8h': 'agg_funding_8h', 'agg_funding_kind': 'agg_funding_kind',
    'ls_bybit': 'ls_bybit', 'ls_okx': 'ls_okx', 'hour_utc': 'hour_utc',
    'weekend': 'weekend', 'liq_on_wick': 'liq_on_wick', 'oi_change_sweep': 'oi_change_sweep', 'adx': 'adx',
    'trend_w': 'trend_w', 'breadth_w': 'breadth_w',
    'dvol_btc': 'dvol_btc', 'dvol_chg_1h': 'dvol_chg_1h', 'pc_oi_btc': 'pc_oi_btc', 'funding_spread': 'funding_spread',
    'okx_book_imb': 'okx_book_imb', 'bybit_book_imb': 'bybit_book_imb', 'kimchi_prem': 'kimchi_prem', 'iceberg_reason': 'iceberg_reason', 'news': 'news', 'news_age_h': 'news_age_h',
    'iceberg_net_5m': 'iceberg_net_5m', 'iceberg_n_5m': 'iceberg_n_5m', 'daily_bias': 'daily_bias', 'weekly_bias': 'weekly_bias', 'btc_bias': 'btc_bias', 'vpin': 'vpin', 'vol_entropy': 'vol_entropy', 'lead_venue': 'lead_venue', 'lead_corr': 'lead_corr',
    'prem_1h': 'prem_1h', 'prem_z': 'prem_z', 'funding_1h': 'funding_1h', 'oi_vol': 'oi_vol', 'er_1h': 'er_1h',
    'chop_1h': 'chop_1h', 'rs_btc_z': 'rs_btc_z',
    'btc_below_ema50_4h': 'btc_below_ema50_4h', 'liq_cascade_2h': 'liq_cascade_2h', 'mkt_down_alt': 'mkt_down_alt',
    'smt_majors': 'smt_majors', 'nr4': 'nr4', 'nr7': 'nr7', 'inside_day': 'inside_day', 'atr_ratio': 'atr_ratio',
    'vol_regime': 'vol_regime', 'range_tf': 'range_tf', 'range_pos_tf': 'range_pos_tf', 'range_pos_1h': 'range_pos_1h', 'zone_moved': 'zone_moved',
    'zone_move_atr': 'zone_move_atr', 'sl_old': 'sl_old', 'sl_near': 'sl_near', 'event_risk': 'event_risk', 'near52': 'near52',
    'vol_rank': 'vol_rank', 'liq_proxy': 'liq_proxy',
    'rvol_1m_med': 'rvol_1m_med', 'pd_vol_ratio_5m': 'pd_vol_ratio_5m', 'pd_vol_cluster': 'pd_vol_cluster',
    'pd_range_ratio': 'pd_range_ratio', 'pd_move3': 'pd_move3', 'pd_move6': 'pd_move6', 'pd_move12': 'pd_move12',
    'pd_breakout': 'pd_breakout', 'pd_quiet': 'pd_quiet', 'pd_late': 'pd_late', 'pd_spike_fail': 'pd_spike_fail',
    'pd_phase': 'pd_phase', 'pd_activation_lead_s': 'pd_activation_lead_s', 'smallcap': 'smallcap', 'flow_src': 'flow_src',
    'pd_base_n': 'pd_base_n', 'pd_range_cluster': 'pd_range_cluster', 'pd_green4': 'pd_green4', 'pd_green6': 'pd_green6',
    'pd_above_ema20': 'pd_above_ema20', 'pd_ema20_slope': 'pd_ema20_slope', 'pd_pullback': 'pd_pullback',
    'pd_trades_ratio_5m': 'pd_trades_ratio_5m', 'pd_price_vs_ma12h': 'pd_price_vs_ma12h', 'pd_vs_btc': 'pd_vs_btc', 'pd_hn': 'pd_hn', 'pd_atr5': 'pd_atr5', 'mss_level': 'mss_level', 'pd_vpin': 'pd_vpin', 'pd_impact_ratio': 'pd_impact_ratio', 'flow_15m': 'flow_15m', 'pd_dump_oi_regime': 'pd_dump_oi_regime', 'pd_rolling_bar': 'pd_rolling_bar', 'rush_fill_n_30s': 'rush_fill_n_30s', 'pd_btc_beta': 'pd_btc_beta', 'pd_vs_btc_resid': 'pd_vs_btc_resid',
    'trend_4h': 'trend_4h', 'trend_1d': 'trend_1d', 'weis_ratio': 'weis_ratio',
    'xau_chg_1h': 'xau_chg_1h', 'xau_chg_24h': 'xau_chg_24h', 'oil_chg_1h': 'oil_chg_1h', 'oil_chg_24h': 'oil_chg_24h', 'spy_chg_1h': 'spy_chg_1h', 'spy_chg_24h': 'spy_chg_24h', 'qqq_chg_1h': 'qqq_chg_1h', 'qqq_chg_24h': 'qqq_chg_24h', 'us_session': 'us_session', 'vix_prev': 'vix_prev', 'fng': 'fng', 'etf_flow_1d': 'etf_flow_1d', 'etf_flow_3d': 'etf_flow_3d',
}

# ---------------------------------------------------------------------- classification

def price_anomaly(sig: Dict) -> bool:
    """Same rule as MarketEventScorer.flag_tier_0_anomaly for the 5m price move (floor + the coin's own z-score)."""
    t0 = CONFIG.tier0
    px, z = sig.get('price_change_5m', 0.0) or 0.0, sig.get('price_z', 0.0) or 0.0
    if abs(px) <= t0.price_change_5m_threshold:
        return False
    return abs(z) >= t0.price_z_threshold or (z == 0 and t0.price_change_5m_threshold > 0
                                              and abs(px) > 2 * t0.price_change_5m_threshold)


def oi_anomaly(sig: Dict) -> bool:
    t0 = CONFIG.tier0
    oi, z = sig.get('oi_change_5m', 0.0) or 0.0, sig.get('oi_z', 0.0) or 0.0
    if abs(oi) <= t0.oi_change_5m_threshold:
        return False
    return abs(z) >= t0.oi_z_threshold or (z == 0 and abs(oi) > 2 * t0.oi_change_5m_threshold)


def crowded(sig: Dict, direction: int) -> bool:
    """
    Diagnostic crowding predicate over funding, premium and OI observations.
    It does not measure participant leverage or establish intent, and is not a
    v2 trade filter while the source-gated registry is empty.
    """
    cfg = CONFIG.orderflow
    funding = sig.get('agg_funding_8h')
    funding = sig.get('funding_rate') if funding is None else funding
    oi = sig.get('agg_oi_change_1h')
    oi = sig.get('oi_change_1h') if oi is None else oi
    if oi is None or oi < cfg.crowded_oi_1h:
        return False
    # eng-52: Binance's funding is exactly 0.01% while the premium index sits in [-0.04%, +0.06%] (its own formula),
    # so the 1h premium beyond that band is the crowding reading; the funding rule stays for the other venues
    prem = sig.get('prem_1h')
    if direction > 0:
        premium = sig.get('cb_premium')
        return (funding is not None and funding >= cfg.crowded_funding_long) or \
            (prem is not None and prem > cfg.crowded_premium_long) or \
            (premium is not None and premium <= -cfg.crowded_cb_discount)
    return (funding is not None and funding <= cfg.crowded_funding_short) or \
        (prem is not None and prem < -cfg.crowded_premium_short)


def present(*values):
    """audit N12: the first value that was OBSERVED (not None / NaN) - a measured 0 is a value, not a missing one
    (`a or b` replaced a cancelled-out aggregate flow of 0 by Binance's one-venue flow)."""
    for v in values:
        if v is not None and v == v:
            return v
    return None


def perp_flow_5m(sig: Dict) -> float:
    """5m perp taker flow: all futures venues when several report, else Binance."""
    if (sig.get('venues_active') or 0) >= 2 and present(sig.get('agg_cvd_5m')) is not None:
        return sig['agg_cvd_5m']
    v = present(sig.get('futures_cvd_5m'), sig.get('futures_cvd'))
    return 0.0 if v is None else v


def one_venue(sig: Dict) -> bool:
    v = CONFIG.venues
    return ((sig.get('venues_active') or 0) >= 2 and (sig.get('top_venue_share') or 0) >= v.one_venue_share
            and abs(sig.get('top_venue_net') or 0) >= v.one_venue_min_usd)


def classify(sig: Dict) -> Tuple[str, str, int]:
    """
    Classify an observation row. Legacy structured/strategy labels are retained
    for read-only schema compatibility; the v2 phase and strategy paths are
    disabled and anomaly rows carry no direction.
    """
    if sig.get('is_setup'):
        return 'setup', sig['setup'], sig['direction']
    if sig.get('is_structured'):
        bull = sig['alert_type'] == 'LONG'
        side, direction = ('BULL', 1) if bull else ('BEAR', -1)
        side_phases = LONG_PHASES if bull else SHORT_PHASES
        scores = {p: sig.get(f'phase_{p.lower()}_score', 0) for p in side_phases}
        active = [p for p in sig.get('active_phases', []) if p in side_phases]
        if active:
            return 'structured', f"{side} {max(active, key=lambda p: scores[p])}", direction
        return 'structured', f"{side} {max(scores, key=scores.get).lower()} (partial)", direction

    t0 = CONFIG.tier0
    px = sig.get('price_change_5m', 0.0) or 0.0
    whales = sig.get('whale_net_5m', 0.0) or 0.0
    oi = sig.get('oi_change_5m', 0.0) or 0.0
    liq_long, liq_short = sig.get('liq_long_5m', 0.0) or 0.0, sig.get('liq_short_5m', 0.0) or 0.0
    cascade = bool(sig.get('liq_cascade'))
    if price_anomaly(sig):
        up = px > 0
        # Observed force-order activity is recorded as activity. It does not
        # identify every liquidation in the market or prove a squeeze/flush.
        if cascade and (liq_long > 0 or liq_short > 0):
            return 'anomaly', 'FORCE_ORDER_ACTIVITY', 0
        if oi < 0:
            return 'anomaly', 'PRICE_UP_OI_DOWN' if up else 'PRICE_DOWN_OI_DOWN', 0
        # A positive OI change is an expansion of open contracts. It does not
        # reveal which side initiated the contract; taker flow only supplies a
        # directional observation, never a new-long/new-short classification.
        cvd = perp_flow_5m(sig)
        oi_confirms = oi > 0
        flow_confirms = bool(cvd) and (cvd > 0) == up
        if oi_confirms and flow_confirms:
            return 'anomaly', 'PRICE_OI_EXPANSION_UP' if up else 'PRICE_OI_EXPANSION_DOWN', 0
        return 'anomaly', 'PRICE_MOVE_WITHOUT_POSITION_INFERENCE', 0
    if cascade:
        return 'anomaly', 'LIQ CASCADE', 0
    # the algo cluster is what flags (CONFIG.tier0.flag_rules); net whale sweeps alone measured x1.0, so a cluster
    # names the event even when the sweeps also add up to whales
    cluster = sig.get('cluster', 0) or 0
    if cluster:
        return 'anomaly', 'ALGO BUY' if cluster > 0 else 'ALGO SELL', 1 if cluster > 0 else -1
    if abs(whales) >= t0.whale_net_units:
        return 'anomaly', 'WHALES BUY' if whales > 0 else 'WHALES SELL', 1 if whales > 0 else -1
    if oi_anomaly(sig):
        return 'anomaly', 'OI SURGE' if oi > 0 else 'OI FLUSH', 0
    if one_venue(sig):
        return 'anomaly', 'ONE-VENUE', 0
    if abs(px) < t0.absorption_max_move:
        # A small price response is an observation. Without the order book it
        # cannot establish passive absorption or a participant's intent.
        return 'anomaly', 'FLOW_PRICE_RESPONSE_LOW', 0
    return 'anomaly', 'VOLUME SPIKE', 0


def veto_reason(group_key: str, sig: Dict) -> Optional[str]:
    """
    Why a directional setup is not shown as a card (it is still journaled with this reason, so stats.py can
    compare vetoed and passed signals): a continuation (D, F, a breakout, an impulse) driven by the perp side while
    spot disagrees.
    """
    if CONFIG.orderflow.veto_perp_led and sig.get('has_spot'):
        # Perps lead spot in price discovery (a perp-led move is the normal case, and perp taker imbalance predicts
        # 4-12h continuation): the risk is CROWDED leverage (high funding / basis with OI building predicts
        # liquidations, BIS WP 1087). Vetoed only perp-led AND crowded AND OI rising; else journaled perp_led=1.
        direction = {'BEAR D': -1, 'BULL F': 1, 'IMPULSE UP': 1, 'IMPULSE DOWN': -1}.get(group_key)
        if direction is not None:
            if group_key.startswith('IMPULSE'):
                perp = perp_flow_5m(sig)
                spot = sig.get('spot_cvd_5m') or 0.0
                led = direction * perp > 0 and (direction * spot <= 0 or abs(spot) < CONFIG.orderflow.perp_led_spot_share * abs(perp))
            else:
                led = bool(sig.get('perp_led_long') if direction > 0 else sig.get('perp_led_short'))
            if led and crowded(sig, direction):
                return 'perp_led'
    return None


# Labels that describe the same underlying event: the live candle and the 5m windows can flip an event between
# them from one scan to the next, so cooldowns and on-screen rows are kept per (symbol, family)
_FAMILIES = {
    'PRICE_OI_EXPANSION_UP': 'PRICE_OI', 'PRICE_OI_EXPANSION_DOWN': 'PRICE_OI',
    'PRICE_MOVE_WITHOUT_POSITION_INFERENCE': 'PRICE_OI',
    'PRICE_UP_OI_DOWN': 'PRICE_OI', 'PRICE_DOWN_OI_DOWN': 'PRICE_OI',
    'FORCE_ORDER_ACTIVITY': 'FORCE_ORDER', 'LIQ CASCADE': 'FORCE_ORDER',
    'ABSORPTION': 'VOLUME', 'VOLUME SPIKE': 'VOLUME',
    'OI SURGE': 'OI', 'OI FLUSH': 'OI',
    'WHALES BUY': 'WHALES', 'WHALES SELL': 'WHALES', 'ALGO BUY': 'WHALES', 'ALGO SELL': 'WHALES',
    'ONE-VENUE': 'VENUE',
}


def event_family(group_key: str) -> Tuple[str, int]:
    """
    (family, rank) of a setup label. A higher rank is a stronger reading of the same event (a confirmed impulse
    over an unconfirmed one, a fully met phase over a partial one) and is logged even inside the cooldown.
    """
    if group_key.startswith(('BULL ', 'BEAR ')):
        return group_key.split()[0], 0 if 'partial' in group_key else 1
    if group_key.startswith('ENTRY '):
        return group_key, 1
    return _FAMILIES.get(group_key, group_key), 1 if group_key in ('IMPULSE UP', 'IMPULSE DOWN', 'WHALES BUY', 'WHALES SELL') else 0


def _features(sig: Dict) -> Dict:
    out = {col: sig.get(key) for col, key in FEATURE_KEYS.items()}
    out['agg_ready'] = int(bool(sig.get('agg_ready')))
    out['cluster'] = int(sig.get('cluster') or 0)
    out['sec_into_candle'] = int(sig.get('sec_into_quarter') or 0)
    out['btc_mom_7d'] = sig.get('btc_mom_7d')
    out['shadow_veto'] = sig.get('shadow_veto')
    out['regime2'] = sig.get('regime2')
    for k in ('sweep_rvol', 'sweep_depth_atr', 'pool_age_h'):
        out[k] = sig.get(k)
    for col in ('oi_chg_15m', 'oi_chg_60m', 'rush_n_10s', 'rush_n_30s', 'rush_net_30s', 'rush_usd_30s', 'rush_z_30s',
                'flow_depth_5m'):
        v = sig.get(col)
        out[col] = None if v is None or v != v else float(v)
    vol = sig.get('volume_24h') or 0
    fut = present(sig.get('agg_cvd_5m'), sig.get('futures_cvd_5m'))
    out['flow_pct_5m'] = float(fut) / vol if vol and fut is not None else None
    out['spot_flow_pct_5m'] = float(sig['spot_cvd_5m']) / vol if vol and sig.get('spot_cvd_5m') is not None else None
    return out


def _db_value(value):
    """SQLite stores NaN as NULL but preserves infinities; make all non-finite floats explicit NULLs."""
    if isinstance(value, (float, np.floating)):
        try:
            return float(value) if math.isfinite(float(value)) else None
        except (TypeError, ValueError, OverflowError):
            return None
    return value


# ---------------------------------------------------------------------- journal

class SignalJournal:
    def __init__(self, path: str = CONFIG.journal.db_path):
        self.path = path
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._lock = threading.Lock()
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.execute("PRAGMA journal_size_limit=67108864")
        self.conn.executescript(SCHEMA)
        self._assert_v2_database()
        self._migrate()
        # after _migrate: setup_ts_ms is a migrated column on old databases (the entry lookups of finalize / card_r)
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_signals_entry ON signals(symbol, group_key, setup_ts_ms) "
                          "WHERE kind = 'entry'")
        self.conn.commit()
        # (symbol, family) -> (last logged ts, its rank); seeded from the DB so restarts respect the cooldown
        cutoff = int((time.time() - CONFIG.journal.cooldown_sec) * 1000)
        self._last_logged: Dict[Tuple[str, str], Tuple[int, int]] = {}
        for symbol, group_key, ts in self.conn.execute(
            "SELECT symbol, group_key, ts_ms FROM signals WHERE ts_ms >= ? AND kind NOT IN ('entry', 'card') ORDER BY ts_ms", (cutoff,)
        ):
            family, rank = event_family(group_key)
            self._last_logged[(symbol, family)] = (ts, rank)
        self._last_snapshot = 0.0
        self._snapshot_times: List[int] = []
        self._snapshot_cache: Dict[int, np.ndarray] = {}
        self._snapshot_times_at = 0.0
        self._symbol_index: Dict[str, int] = {}

    def _assert_v2_database(self) -> None:
        """Refuse to reinterpret an unmarked legacy journal as a v2 journal."""
        expected = {
            'runtime': 'edgehunter-v2',
            'source_manifest_version': SOURCE_MANIFEST_VERSION,
            'source_manifest_hash': source_manifest_hash(),
            'feature_schema_version': FEATURE_SCHEMA_VERSION,
            'execution_model_version': EXECUTION_MODEL_VERSION,
        }
        rows = dict(self.conn.execute("SELECT key, value FROM journal_meta"))
        if not rows:
            count = self.conn.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
            if count:
                raise RuntimeError(
                    f"refusing to open an unmarked journal with {count} rows; archive it and start a clean v2 database"
                )
            self.conn.executemany("INSERT INTO journal_meta(key, value) VALUES (?, ?)", expected.items())
            self.conn.commit()
            return
        # A strategy-registry expansion changes the manifest fingerprint. Preserve an
        # existing v2 journal only when its complete prior provenance is the known
        # empty-registry marker; row-level records retain their original source fields.
        previous_empty = {
            'source_manifest_version': 'sources-v2-empty',
            'source_manifest_hash': '18278aab1ace0c42412837c9b15800079780196a0250ea35c3e184bc722ec372',
        }
        if all(rows.get(k) == v for k, v in previous_empty.items()) and all(
                rows.get(k) == expected[k] for k in ('runtime', 'feature_schema_version', 'execution_model_version')):
            self.conn.executemany('UPDATE journal_meta SET value=? WHERE key=?',
                                  ((expected[k], k) for k in previous_empty))
            self.conn.commit()
            rows.update({k: expected[k] for k in previous_empty})
        mismatched = [k for k, v in expected.items() if rows.get(k) != v]
        if mismatched:
            raise RuntimeError(f"journal provenance mismatch: {', '.join(mismatched)}")

    def _migrate(self):
        existing = {row[1] for row in self.conn.execute("PRAGMA table_info(signals)")}
        for column, sql_type in EXTRA_COLUMNS.items():
            if column not in existing:
                safe_column = identifier(column, set(EXTRA_COLUMNS))
                self.conn.execute(f"ALTER TABLE signals ADD COLUMN {safe_column} {sql_type}")
        # Backfill the explicit benchmark flag for legacy rows.  A newly added INTEGER column is NULL on all old
        # entries; leaving it NULL would make a SQL `COALESCE(is_benchmark_variant, 0) = 0` query mix old shadow rows
        # back into the primary denominator.  The reason fallback remains in Python analytics for read-only snapshots
        # that predate this migration.
        placeholders = ','.join('?' for _ in BENCHMARK_REASONS)
        self.conn.execute(
            "UPDATE signals SET is_benchmark_variant = 1 WHERE kind = 'entry' AND "
            "(COALESCE(vetoed, '') GLOB 'variant_*' OR COALESCE(vetoed, '') IN (" + placeholders + ")) "
            "AND COALESCE(is_benchmark_variant, 0) = 0",
            tuple(BENCHMARK_REASONS),
        )
        # eng-170c migration repair: before the OI SHORT hard gate was removed, it reused the benchmark reason
        # ``flow_entry`` when flow confirmation was absent.  Do not let that one legacy primary veto become a
        # benchmark merely because its reason string collides with the real flow benchmark.  The old primary rows
        # are unambiguous in the journal: OI SHORT + flow=false + no order-flow confirmation; real flow benchmarks
        # carry flow=true and a non-null ``of_confirm``.  The predicate is intentionally narrow and idempotent.
        self.conn.execute(
            "UPDATE signals SET is_benchmark_variant = 0 WHERE kind = 'entry' "
            "AND group_key = 'ENTRY OI BUILD SHORT' AND vetoed = 'flow_entry' "
            "AND of_confirm IS NULL AND "
            "CASE WHEN json_valid(confirms) THEN COALESCE(json_extract(confirms, '$.flow'), 0) "
            "ELSE 0 END <> 1"
        )
        # Historical rows were written before the shared contract gate.  Keep them for auditability, but remove
        # malformed entries from performance metrics instead of letting them masquerade as executable trades.
        self.conn.execute(
            "UPDATE signals SET quarantined = 1, "
            "geometry_error = CASE "
            "WHEN (entry IS NOT NULL AND sl IS NOT NULL AND direction * (entry - sl) <= 0) OR "
            "     (entry_fill IS NOT NULL AND sl IS NOT NULL AND direction * (entry_fill - sl) <= 0) THEN 'wrong_stop_side' "
            "WHEN tp1 IS NOT NULL AND ((direction = 1 AND tp1 <= COALESCE(entry_fill, entry)) OR "
            "     (direction = -1 AND tp1 >= COALESCE(entry_fill, entry))) THEN 'wrong_tp1_side' "
            "ELSE geometry_error END, "
            "risk_gate_reason = CASE "
            "WHEN rr_tp1 IS NOT NULL AND rr_tp1 < 1 AND COALESCE(low_rr, 0) = 0 AND COALESCE(vetoed, '') = '' THEN 'low_rr' "
            "ELSE risk_gate_reason END, "
            "quarantine_reason = CASE "
            "WHEN (entry IS NOT NULL AND sl IS NOT NULL AND direction * (entry - sl) <= 0) OR "
            "     (entry_fill IS NOT NULL AND sl IS NOT NULL AND direction * (entry_fill - sl) <= 0) THEN 'wrong stop side' "
            "WHEN tp1 IS NOT NULL AND ((direction = 1 AND tp1 <= COALESCE(entry_fill, entry)) OR "
            "     (direction = -1 AND tp1 >= COALESCE(entry_fill, entry))) THEN 'wrong TP1 side' "
            "WHEN rr_tp1 IS NOT NULL AND rr_tp1 < 1 AND COALESCE(low_rr, 0) = 0 AND COALESCE(vetoed, '') = '' THEN 'low RR without veto' "
            "ELSE COALESCE(quarantine_reason, 'legacy malformed geometry') END "
            "WHERE kind = 'entry' AND ("
            "(entry IS NOT NULL AND sl IS NOT NULL AND direction * (entry - sl) <= 0) OR "
            "(entry_fill IS NOT NULL AND sl IS NOT NULL AND direction * (entry_fill - sl) <= 0) OR "
            "(tp1 IS NOT NULL AND ((direction = 1 AND tp1 <= COALESCE(entry_fill, entry)) OR "
            "                         (direction = -1 AND tp1 >= COALESCE(entry_fill, entry)))) OR "
            "(rr_tp1 IS NOT NULL AND rr_tp1 < 1 AND COALESCE(low_rr, 0) = 0 AND COALESCE(vetoed, '') = '')"
            ")")

    def _insert(self, rows: List[Dict]):
        if not rows:
            return
        # audit N16: the union of the batch's columns, a row's missing field NULL - the first row's columns lost the
        # setups' reason after an anomaly row, and an anomaly after a setup failed the whole batch (KeyError: reason)
        columns = list(dict.fromkeys(c for r in rows for c in r))
        self.conn.executemany(
            f"INSERT INTO signals ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))})",
            [tuple(_db_value(r.get(c)) for c in columns) for r in rows],
        )

    @staticmethod
    def _base_row(ts_ms: int, symbol: str, kind: str, group_key: str, direction: int, price: float, sig: Dict) -> Dict:
        quality_value = sig.get('data_quality_ok')
        try:
            quality_value = None if quality_value is None or not math.isfinite(float(quality_value)) else int(float(quality_value) >= 1.0)
        except (TypeError, ValueError):
            quality_value = None
        row = {
            'ts_ms': ts_ms, 'symbol': symbol, 'kind': kind, 'group_key': group_key, 'direction': direction,
            'price': price, 'long_score': sig.get('long_score', 0), 'short_score': sig.get('short_score', 0),
            'phases': ','.join(sig.get('active_phases', [])), 'tier0': int(bool(sig.get('is_tier_0_anomaly'))),
            'tier2': int(bool(sig.get('tier2_active'))), 'rvol_1m': sig.get('rvol_1m', 0.0),
            'oi_change_5m': sig.get('oi_change_5m', 0.0), 'price_change_5m': sig.get('price_change_5m', 0.0),
            'delta_ratio': sig.get('delta_ratio', 0.0), 'funding_8h': sig.get('funding_rate', 0.0),
            'funding_hours': sig.get('funding_interval_h'),           # review V09: the contract's funding interval
            'whale_net_5m': sig.get('whale_net_5m', 0.0), 'logic_version': CONFIG.journal.logic_version,
            # Missing freshness/coverage is NULL.  A default of True turned rows from a dead stream into apparently
            # valid observations and let downstream entry/statistics code treat absent quality as a pass.
            'data_quality_ok': quality_value,
            'demo_eligible': (None if sig.get('demo_eligible') is None else int(bool(sig.get('demo_eligible')))),
            'quarantined': int(bool(sig.get('quarantined'))) if sig.get('quarantined') is not None else 0,
            'quarantine_reason': sig.get('quarantine_reason'),
            'is_benchmark_variant': int(bool(sig.get('is_benchmark_variant'))),
        }
        row.update(provenance_fields())
        row['feature_schema_version'] = FEATURE_SCHEMA_VERSION
        row['source_manifest_version'] = SOURCE_MANIFEST_VERSION
        row['source_manifest_hash'] = source_manifest_hash()
        row['execution_model_version'] = EXECUTION_MODEL_VERSION
        row['return_basis'] = 'OBSERVATION_REFERENCE'
        row.update(_features(sig))
        row['contract_id'] = sig.get('contract_id') or sig.get('setup')
        return row

    def record(self, signals: List[Tuple[str, Dict]], prices: Dict[str, float]) -> int:
        """
        Store signals not logged for the same (symbol, event family) within the cooldown, unless the new label is a
        stronger reading of the event (higher rank). Returns rows added.
        """
        now_ms = int(time.time() * 1000)
        cooldown_ms = CONFIG.journal.cooldown_sec * 1000
        rows = []
        logged = {}
        with self._lock:
            for symbol, sig in signals:
                price = prices.get(symbol)
                if not price:
                    continue
                if sig.get('range_breakout'):
                    group_key, ts = sig['range_breakout'], sig['setup_ts_ms']
                    if self.conn.execute(
                        "SELECT 1 FROM signals WHERE kind = 'range_breakout' AND symbol = ? AND setup_ts_ms = ?",
                        (symbol, ts),
                    ).fetchone() or any(r['kind'] == 'range_breakout' and r['symbol'] == symbol
                                       and r['setup_ts_ms'] == ts for r in rows):
                        continue
                    row = self._base_row(now_ms, symbol, 'range_breakout', group_key, 0, price, sig)
                    for field in ('rvol_1m', 'oi_change_5m', 'price_change_5m', 'delta_ratio',
                                  'funding_8h', 'whale_net_5m'):
                        row[field] = None
                    row.update(setup_ts_ms=ts, reason=f"Closed 15m beyond 20-bar range at {sig['range_boundary']}",
                               demo_eligible=0)
                    rows.append(row)
                    continue
                kind, group_key, direction = classify(sig)
                family, rank = event_family(group_key)
                last_ts, last_rank = logged.get((symbol, family)) or self._last_logged.get((symbol, family), (0, -1))
                if now_ms - last_ts < cooldown_ms and rank <= last_rank:
                    continue
                logged[(symbol, family)] = (now_ms, rank)
                row = self._base_row(now_ms, symbol, kind, group_key, direction, price, sig)
                # card_veto: the setup did not become a card (no qualifying leg, its leg already played)
                row['vetoed'] = sig.get('card_veto') if 'card_veto' in sig else veto_reason(group_key, sig)
                row['strategy'] = _strategy_of(group_key)
                if kind == 'setup':
                    row['reason'] = sig.get('setup_note')
                row['perp_led'] = int(bool(sig.get('perp_led_long') if direction > 0 else sig.get('perp_led_short')))
                rows.append(row)
            if rows:
                self._insert(rows)
                self.conn.commit()
                # the cooldown only after the rows are saved: a failed batch is retried, not suppressed
                self._last_logged.update(logged)
        if rows:
            logger.info(f"Journal: logged {len(rows)} new signals")
        return len(rows)

    def record_entry(self, tracked) -> None:
        """
        Store a source-gated entry reference with its planned levels.  This row
        is not proof of an exchange order or fill: actual execution fields stay
        unknown until user-data events are reconciled.
        """
        from strategies import strategy_of
        if not STRATEGIES or strategy_of(getattr(tracked, 'group_key', '')) is None:
            raise ValueError("entry journaling requires a source-verified v2 strategy")
        lv = tracked.levels
        row = self._base_row(int(tracked.entered_at * 1000), tracked.symbol, 'entry', f"ENTRY {tracked.group_key}",
                             tracked.direction, lv['entry'], tracked.sig)
        # Target-less source contracts may leave target columns NULL; a
        # placeholder price must never be invented for the lifecycle.
        no_tp = bool((tracked.plan or {}).get('no_tp'))
        row.update({'entry': lv['entry'], 'sl': lv['sl'], 'tp1': None if no_tp else lv['tp1'],
                    'tp2': None if no_tp else lv['tp2'], 'tp3': None if no_tp else lv['tp3'],
                    'rr_tp1': lv.get('rr_tp1'), 'low_rr': int(bool(lv.get('low_rr'))),
                    'rr_blend': lv.get('rr_blend'), 'rr_reason': lv.get('rr_reason'),
                    'exp_model': lv.get('exp_model'), 'exp_note': lv.get('exp_note'),
                    'obstacle_r': lv.get('obstacle_r'), 'obstacle_src': lv.get('obstacle_src'),
                    'vetoed': getattr(tracked, 'vetoed', None), 'of_confirm': getattr(tracked, 'of_confirm', None),
                    'is_benchmark_variant': int(bool(getattr(tracked, 'is_benchmark_variant', False)
                                                     or is_benchmark_reason(getattr(tracked, 'vetoed', None)))),
                    'confirms': json.dumps(getattr(tracked, 'confirms', None) or {}),
                    'conf_n': sum(1 for k, v in (getattr(tracked, 'confirms', None) or {}).items()
                                  if not k.startswith('_') and confirm.positive(v)),
                    'perp_led': 0,
                    'tp1_src': lv.get('tp1_src'), 'tp2_src': lv.get('tp2_src'), 'tp3_src': lv.get('tp3_src'),
                    'tp1_stepped': lv.get('tp1_stepped'),   # eng-169k: levels stepped over to reach TP1 >= 0.5R
                    'range_pos': lv.get('range_pos'),
                    'zone_edge': lv.get('zone_edge'), 'trigger_over_atr': lv.get('trigger_over_atr'),
                    'cost_r': lv.get('cost_r'), 'rr_trigger': lv.get('rr_trigger'),
                    # eng-149: the plan's working ATR (two-contour stop) and a sweep zone's far edge (second test)
                    'atr_entry': (tracked.plan or {}).get('tf_atr') or (tracked.plan or {}).get('atr'),
                    'zone_far': _zone_far(tracked),
                    'strat_class': strategy_class(tracked.mode), 'crowd_pos': tracked.sig.get('crowd_pos'),
                    # Legacy limit intent is metadata only. v2 never treats an
                    # OHLC touch as an exchange fill.
                    'limit_entry': int(getattr(tracked, 'limit_variant', False) or
                                       ((tracked.plan or {}).get('trigger') == 'touch'
                                        and not CONFIG.executor.touch_confirm_close)),
                    'sl_src': lv.get('sl_src'), 'stop_pierce': lv.get('stop_pierce'), 'zone_src': lv.get('zone_src') or (tracked.plan or {}).get('zone_src'),
                    'setup_ts_ms': int(tracked.created * 1000), 'strategy': tracked.mode,
                    'contract_id': (tracked.plan or {}).get('contract_id') or tracked.group_key,
                    'contract_source': (tracked.plan or {}).get('contract_source'),
                    'geometry_source': lv.get('geometry_source'),
                    'geometry_error': getattr(tracked, 'geometry_error', None) or lv.get('geometry_error') or tracked.sig.get('geometry_error'),
                    'risk_gate_reason': getattr(tracked, 'risk_gate_reason', None) or lv.get('risk_gate_reason') or tracked.sig.get('risk_gate_reason'),
                    'planned_r': lv.get('rr_blend'),
                    'time_exit_policy': (tracked.plan or {}).get('time_exit') or tracked.mode,
                    'trail_policy': _policy_text((tracked.plan or {}).get('trail') or ((tracked.plan or {}).get('exit') or {}).get('tp')),
                    'partial_policy': (tracked.plan or {}).get('partial') or ('none' if (tracked.plan or {}).get('no_tp') else 'targets'),
                    'risk_units_planned': lv.get('risk_units'),
                    'anchor': _anchor_json(tracked.plan),
                    # eng-48: why it entered (the detector's note + the plan's trigger), was empty on entry rows
                    'reason': ' | '.join(str(x) for x in (tracked.sig.get('setup_note'),
                                                          (tracked.plan or {}).get('trigger'),
                                                          (tracked.plan or {}).get('entry_note')) if x) or None})
        # ``lv['entry']`` is the strategy's reference/decision price.  A
        # historical confirmation close is not an exchange fill.  Actual fill
        # fields remain NULL until an exchange acknowledgement and fill event
        # are reconciled by the execution adapter.
        row.update({'reference_price': lv.get('entry'), 'estimated_fill': None, 'actual_fill': None,
                    'execution_status': 'REFERENCE_ONLY',
                    'execution_model_version': EXECUTION_MODEL_VERSION,
                    'return_basis': 'ENTRY_REFERENCE_UNEXECUTED'})
        # eng-153 (external audit #3): the shadow benchmarks (flow_entry / reclaim_entry / weak_mss, never traded) are
        # rows of their own like variant_*: they took the card's one veto slot and the method's own later veto was lost
        shadow = "COALESCE(is_benchmark_variant, 0) = 1"
        is_shadow = bool(row.get('is_benchmark_variant'))
        with self._lock:
            if row['vetoed'] and self.conn.execute(
                    "SELECT 1 FROM signals WHERE kind = 'entry' AND symbol = ? AND group_key = ? AND setup_ts_ms = ? "
                    f"AND (vetoed IS ? OR (NOT {shadow} AND ? = 0)) "
                    "LIMIT 1",
                    (row['symbol'], row['group_key'], row['setup_ts_ms'], row['vetoed'], int(is_shadow))).fetchone():
                # eng-149: a shadow variant ('variant_*') is its own row beside the card's veto
                # eng-84: a vetoed trigger leaves the card waiting, and each later trigger of the same card was a new
                # row (live PO3 LONG: 27 'entries' = 3 setups, each a full replayed trade): one row per card
                return
            self._insert([row])
            self.conn.commit()
        logger.info(f"Journal: entry {tracked.symbol} {tracked.group_key} @ {lv['entry']:.6g}"
                    f"{' (vetoed: ' + row['vetoed'] + ')' if row['vetoed'] else ''}")

    def record_card(self, tracked) -> None:
        """
        A finished card (MISSED / EXPIRED / INVALID / TP3 / SL / CLOSED): 'card' row '<STATUS> <setup>' at the finish
        price, with the reason; the outcome loop then fills what price did in the card's direction afterwards.
        """
        price = tracked.finish_price or tracked.last_price
        if not price:
            return
        lv = tracked.levels or {}
        plan = tracked.plan or {}
        row = self._base_row(int((tracked.finished_at or time.time()) * 1000), tracked.symbol, 'card',
                             f"{tracked.status} {tracked.group_key}", tracked.direction, price, tracked.sig)
        # the card belongs to the logic that opened it (a trade kept across a version bump finishes under its version)
        if getattr(tracked, 'logic_version', None):
            row['logic_version'] = tracked.logic_version
        from signal_book import card_tp1      # lazy: signal_book imports journal
        targets = plan.get('targets') or []
        sources = plan.get('target_src') or []
        notes = getattr(tracked, 'veto_notes', None) or []
        row.update({'reason': tracked.finish_reason + (f" | {notes[-1]}" if notes else ''), 'setup_ts_ms': int(tracked.created * 1000),
                    'strategy': tracked.mode, 'contract_id': plan.get('contract_id') or tracked.group_key,
                    'contract_source': plan.get('contract_source'),
                    'geometry_source': lv.get('geometry_source'),
                    'planned_r': lv.get('rr_blend'),
                    'time_exit_policy': plan.get('time_exit') or tracked.mode,
                    'trail_policy': _policy_text(plan.get('trail') or (plan.get('exit') or {}).get('tp')),
                    'partial_policy': plan.get('partial') or ('none' if plan.get('no_tp') else 'targets'),
                    'risk_units_planned': lv.get('risk_units'),
                    'anchor': _anchor_json(tracked.plan),
                    'zone_src': plan.get('zone_src'), 'perp_led': 0,
                    'entry': lv.get('entry'), 'sl': lv.get('sl'),
                    # eng-168c: an unentered card journals the TP1 the trade would take (the system's level target)
                    'tp1': lv.get('tp1', card_tp1(plan) if targets else None),
                    'tp2': lv.get('tp2', targets[1] if len(targets) > 1 else None),
                    'tp3': lv.get('tp3', targets[2] if len(targets) > 2 else None),
                    'tp1_src': lv.get('tp1_src', sources[0] if sources else None),
                    'vetoed': ','.join(sorted(set(tracked.veto_log))) or None,
                    # the card's own result in R: the lifecycle's exit (a trailing channel, pyramided units) - the 8h
                    # replay cannot see a Turtle or Connors trade that lives for days
                    'card_r': tracked.final_r,
                    'entry_min': getattr(tracked, 'entry_min', None) or None,
                    'card_r_low': (min(tracked.r_low, tracked.final_r) if getattr(tracked, 'r_low', None) is not None
                                   and tracked.final_r is not None else tracked.final_r),
                    'units': float(len(getattr(tracked, 'units', None) or [])) or None,
                    # audit N24: the executor's own card id (symbol|setup|entered_at s) - the demo trade's exact card
                    'card_id': f"{tracked.symbol}|{tracked.group_key}|{int(tracked.entered_at)}" if tracked.entered_at else None,
                    # the furthest target the card reached (0 = none) - the TP1 / TP2 / TP3 hit rates of stats.py
                    'best_tp': int(tracked.best_target or 0) if tracked.entered_at else None})
        if not tracked.entered_at and plan.get('zone_lo') is not None and plan.get('zone_hi') is not None:
            try:
                from strategies import entry_levels_for
                line = plan['zone_hi'] if tracked.direction > 0 else plan['zone_lo']
                est = entry_levels_for(plan, line, None, tracked.direction)
                if est:
                    row.update(plan_entry=est['entry'], plan_sl=est['sl'])
                    if row.get('tp1') is None:
                        row['tp1'] = est['tp1']
            except Exception as e:
                logger.debug(f"Card plan levels {tracked.symbol}: {e!r}")
        with self._lock:
            self._insert([row])
            if tracked.entered_at and tracked.final_r is not None:
                # eng-86: the card's own exit on its ENTRY row too - a target-less method (band / session / channel exit)
                # left the entry row 'OPEN' / 'SL' only, and studies of entry rows saw card_r empty everywhere
                # eng-102: only the entry actually taken - the card's vetoed / shadow triggers (same setup_ts_ms) got
                # the trade's result and the veto studies read a later trade as the vetoed one's
                # eng-169l: trade_mfe_r / trade_mae_r - the excursion over the card's own life (entry .. its exit);
                # mfe_r (4h after the signal) and mfe_life_r (to the ORIGINAL stop) ignore the actual exit
                # eng-174: card_r_low (the P(trade) label) and the exit time (its label interval) on the entry row too
                self.conn.execute("UPDATE signals SET card_r = ?, best_tp = ?, trade_mfe_r = ?, trade_mae_r = ?, "
                                  "card_r_low = ?, exit_ts_ms = ? WHERE "
                                  "kind = 'entry' AND symbol = ? AND group_key = ? AND setup_ts_ms = ? AND vetoed IS NULL",
                                  tuple(_db_value(value) for value in (tracked.final_r, row['best_tp'], getattr(tracked, 'trade_mfe_r', None),
                                   getattr(tracked, 'trade_mae_r', None), row['card_r_low'], row['ts_ms'],
                                   tracked.symbol, f"ENTRY {tracked.group_key}", int(tracked.created * 1000))))
            self.conn.commit()
    def record_rush(self, symbol: str, direction: int, price: float, sig: Dict) -> None:
        """eng-89: a RUSH BUY / RUSH SELL row (kind 'rush'): data collection, evaluated by the ret_* horizons."""
        row = self._base_row(int(time.time() * 1000), symbol, 'rush', 'RUSH BUY' if direction > 0 else 'RUSH SELL',
                             direction, price, sig)
        with self._lock:
            self._insert([row])
            self.conn.commit()

    def snapshot_universe(self, prices: Dict[str, Optional[float]], now: Optional[float] = None) -> int:
        """Store the price of every universe coin (at most once per universe_snapshot_sec)."""
        now = now or time.time()
        if now - self._last_snapshot < CONFIG.journal.universe_snapshot_sec:
            return 0
        ts_ms = int(now * 1000)
        rows = []
        for s, price in prices.items():
            try:
                value = float(price)
            except (TypeError, ValueError, OverflowError):
                continue
            if value > 0 and math.isfinite(value):
                rows.append((ts_ms, s, value))
        if not rows:
            return 0    # no prices yet (right after a start): try again next scan, not in 15 min
        with self._lock:
            self.conn.executemany("INSERT INTO universe (ts_ms, symbol, price) VALUES (?, ?, ?)", rows)
            self.conn.commit()
        self._last_snapshot = now
        return len(rows)

    def record_history_skips(self, rows: List[Tuple]) -> None:
        """[(symbol, strategy, held, needed)] of the strategies a history gate stopped; once a day per coin and strategy."""
        now = int(time.time() * 1000)
        day = now // 86_400_000
        seen = self.__dict__.setdefault('_skip_seen', set())
        if len(seen) > 20_000:
            seen.clear()
        fresh = []
        for symbol, strategy, held, needed in rows:
            if (symbol, strategy, day) not in seen:
                seen.add((symbol, strategy, day))
                fresh.append((now, symbol, strategy, int(held), int(needed)))
        if not fresh:
            return
        with self._lock:
            self.conn.executemany("INSERT INTO history_skips (ts_ms, symbol, strategy, held, needed) VALUES (?, ?, ?, ?, ?)", fresh)
            self.conn.commit()
        logger.debug(f"skip: history shorter than needed for {len(fresh)} coin / strategy pairs")

    def record_liquidations(self, events: List[Tuple]) -> None:
        """Partial public force-order observations, never a complete liquidation tape."""
        if not events:
            return
        rows = []
        for sym, ts, price, usd, side, venue in events:
            try:
                price, usd, side, ts = float(price), float(usd), int(side), int(ts)
            except (TypeError, ValueError, OverflowError):
                continue
            if price > 0 and usd >= 0 and math.isfinite(price) and math.isfinite(usd):
                rows.append((ts, sym, price, usd, side, venue, 'PARTIAL_PUBLIC_STREAM'))
        if not rows:
            return
        with self._lock:
            self.conn.executemany("INSERT INTO liquidations (ts_ms, symbol, price, usd, side, venue, coverage) "
                                 "VALUES (?, ?, ?, ?, ?, ?, ?)", rows)
            self.conn.commit()

    def record_liq_levels(self, ts_ms: int, symbol: str, ref_price: Optional[float], levels: List[Tuple]) -> None:
        """A snapshot of a coin's liquidation levels [(kind, price, side, usd)] and the price at the time."""
        if not levels:
            return
        rows = []
        for kind, price, side, usd in levels:
            try:
                price, side, usd = float(price), int(side), float(usd)
            except (TypeError, ValueError, OverflowError):
                continue
            if price > 0 and usd >= 0 and math.isfinite(price) and math.isfinite(usd):
                rows.append((ts_ms, symbol, kind, price, side, _db_value(usd), _db_value(ref_price)))
        if not rows:
            return
        with self._lock:
            self.conn.executemany("INSERT INTO liq_levels (ts_ms, symbol, kind, price, side, usd, ref_price) "
                                  "VALUES (?, ?, ?, ?, ?, ?, ?)", rows)
            self.conn.commit()

    async def arecord_liquidations(self, events):
        return await asyncio.to_thread(self.record_liquidations, events)

    async def arecord_liq_levels(self, ts_ms, symbol, ref_price, levels):
        return await asyncio.to_thread(self.record_liq_levels, ts_ms, symbol, ref_price, levels)

    # ------------------------------------------------------------------ market baseline

    def universe_return(self, ts_ms: int, minutes: int, stat: str = 'mean') -> Optional[float]:
        """
        Return of the available universe between past-only snapshots near
        ``ts`` and ``ts + minutes``.  ``stat`` selects the arithmetic mean or
        cross-sectional median; neither is a neutral or future-proof market
        benchmark by definition.
        """
        with self._lock:
            # reload the snapshot times when a later one is needed, at most once a minute (a label still in the
            # future reran a full DISTINCT scan of the table on every call)
            if not self._snapshot_times or (self._snapshot_times[-1] < ts_ms + minutes * 60_000
                                            and time.time() - self._snapshot_times_at > 60):
                self._snapshot_times_at = time.time()
                self._snapshot_times = [t for (t,) in self.conn.execute("SELECT DISTINCT ts_ms FROM universe ORDER BY ts_ms")]

            def nearest_past(t: int) -> Optional[int]:
                """Return only a snapshot available at ``t``.

                Choosing the nearest snapshot from either side made a signal
                at time t depend on a later universe observation whenever the
                next snapshot was closer.  That is look-ahead in the market
                baseline, even though the price series itself is historical.
                """
                i = bisect.bisect_right(self._snapshot_times, t) - 1
                if i < 0:
                    return None
                snapshot = self._snapshot_times[i]
                return snapshot if t - snapshot <= 20 * 60_000 else None

            t0, t1 = nearest_past(ts_ms), nearest_past(ts_ms + minutes * 60_000)
            if t0 is None or t1 is None or t0 == t1:
                return None
            snaps = []
            for t in (t0, t1):
                if t not in self._snapshot_cache:
                    # a dense price vector over a shared symbol index (NaN = not in that snapshot)
                    pairs = self.conn.execute("SELECT symbol, price FROM universe WHERE ts_ms = ?", (t,)).fetchall()
                    for sym, _ in pairs:
                        self._symbol_index.setdefault(sym, len(self._symbol_index))
                    vec = np.full(len(self._symbol_index), np.nan)
                    vec[[self._symbol_index[sym] for sym, _ in pairs]] = [p if p else np.nan for _, p in pairs]
                    self._snapshot_cache[t] = vec
                    if len(self._snapshot_cache) > 400:
                        self._snapshot_cache.pop(next(iter(self._snapshot_cache)))
                snaps.append(self._snapshot_cache[t])
        a, b = snaps
        k = min(len(a), len(b))
        changes = b[:k] / a[:k] - 1
        changes = changes[np.isfinite(changes)]
        if len(changes) < 20:
            return None
        return float(np.median(changes) if stat == 'median' else changes.mean())

    def _labelled_rows(self, since_ms: int = 0) -> List[sqlite3.Row]:
        with self._lock:
            self.conn.row_factory = sqlite3.Row
            try:
                return self.conn.execute(
                    "SELECT * FROM signals WHERE kind NOT IN ('entry', 'card') AND direction != 0 AND ret_4h IS NOT NULL "
                    "AND logic_version = ? AND ts_ms >= ? ORDER BY ts_ms", (CONFIG.journal.logic_version, since_ms)).fetchall()
            finally:
                self.conn.row_factory = None









    def summary(self) -> Tuple[int, int]:
        """(signals logged, signals with a 4h outcome)."""
        with self._lock:
            total, done = self.conn.execute("SELECT COUNT(*), COUNT(ret_4h) FROM signals").fetchone()
        return total, done

    # ------------------------------------------------------------------ async wrappers (never block the loop)

    async def arecord(self, signals, prices) -> int:
        return await asyncio.to_thread(self.record, signals, prices)

    async def arecord_entry(self, tracked):
        await asyncio.to_thread(self.record_entry, tracked)

    async def arecord_card(self, tracked):
        await asyncio.to_thread(self.record_card, tracked)

    async def asnapshot_universe(self, prices):
        return await asyncio.to_thread(self.snapshot_universe, prices)

    async def asummary(self) -> Tuple[int, int]:
        return await asyncio.to_thread(self.summary)

    # ------------------------------------------------------------------ outcomes

    def _pending(self, limit: int, include_long: bool = False) -> List[Dict]:
        """Oldest rows with at least one horizon due and not filled yet."""
        now_ms = int(time.time() * 1000)
        # Conservative SQL bound (a whole extra minute); the exact check is horizon_due_ms in _evaluate_pass
        horizons = HORIZONS if include_long else LIVE_HORIZONS
        due = {label: now_ms - (minutes + 1) * 60_000 - CLOSE_MARGIN_MS for label, minutes in horizons.items()}
        rets = ', '.join(f"ret_{label}" for label in HORIZONS)
        pending = ' OR '.join(f"(ret_{label} IS NULL AND ts_ms <= ?)" for label in horizons)
        with self._lock:
            cursor = self.conn.execute(
                # eng-102: simulate reads limit_entry / volume_24h - without them every resting-limit entry was
                # replayed as a market fill (next minute's open + slippage) at the default liquidity's slippage
                f"SELECT id, ts_ms, symbol, price, direction, entry, sl, tp1, tp2, tp3, {rets}, kind, funding_8h, "
                f"funding_hours, limit_entry, volume_24h, anchor, atr_entry, zone_far FROM signals "
                f"WHERE COALESCE(quarantined, 0) = 0 AND eval_failed = 0 AND COALESCE(eval_incomplete, 0) = 0 "
                f"AND ({pending}) ORDER BY ts_ms LIMIT ?",
                (*[due[label] for label in horizons], limit),
            )
            columns = [c[0] for c in cursor.description]
            return [dict(zip(columns, row)) for row in cursor.fetchall()]

    def maintenance(self) -> None:
        """Daily: fold the WAL back into the database (it grew to 7 MB between automatic checkpoints) and let SQLite
        refresh its planner statistics. No VACUUM: it rewrites the 100 MB file under the lock."""
        with self._lock:
            self.conn.execute("PRAGMA wal_checkpoint(PASSIVE)")
            self.conn.execute("PRAGMA optimize")

    async def evaluate_loop(self, fetcher):
        """Fill in outcomes as horizons come due (also catches up on signals from previous runs)."""
        last_regime_stats, last_maintenance = 0.0, time.time()
        while True:
            try:
                await self._evaluate_pass(fetcher)
                await self._evaluate_life_pass(fetcher)
                if time.time() - last_maintenance >= 900:
                    last_maintenance = time.time()
                    await asyncio.to_thread(self.maintenance)
                if time.time() - last_regime_stats >= 3600:
                    last_regime_stats = time.time()
                    # audit N17: the measured p(TP1) follows the new outcomes (was computed once at the start)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"Journal evaluation error: {e}")
            await asyncio.sleep(CONFIG.journal.eval_interval_sec)

    async def _evaluate_pass(self, fetcher, include_long: bool = False):
        """
        Oldest-first across all horizons (so no horizon starves), one request per row: the 1m klines of the longest
        due horizon also cover the shorter ones.
        """
        now_ms = int(time.time() * 1000)
        horizons = HORIZONS if include_long else LIVE_HORIZONS
        for row in await asyncio.to_thread(self._pending, CONFIG.journal.max_evals_per_pass, include_long):
            due = [(label, minutes) for label, minutes in horizons.items()
                   if row[f'ret_{label}'] is None and horizon_due_ms(row['ts_ms'], minutes) <= now_ms]
            if not due:
                continue
            longest = max(minutes for _, minutes in due)
            klines = await fetcher.fetch_minute_klines(row['symbol'], row['ts_ms'], longest)
            await asyncio.to_thread(self._store_outcomes, row, due, klines)
            await asyncio.sleep(0.05)

    async def backfill_outcomes_once(self, fetcher):
        """Evaluate all configured horizons once for an offline backfill job."""
        await self._evaluate_pass(fetcher, include_long=True)

    def _store_outcomes(self, row: Dict, due: List[Tuple[str, int]], klines: Optional[List]):
        for label, minutes in due:
            self._store_outcome(row, label, minutes, klines)

    def _store_outcome(self, row: Dict, label: str, minutes: int, klines: Optional[List]):
        signal_id, ts_ms, price = row['id'], row['ts_ms'], row['price']
        if klines is None:
            return  # request failed (network, rate limit): retry on a later pass
        if len(klines) < minutes:
            # The exchange answered with too little data (e.g. delisted): give up once the horizon is well past
            if time.time() * 1000 - ts_ms > (minutes + 60) * 60_000:
                with self._lock:
                    self.conn.execute("UPDATE signals SET eval_failed = 1 WHERE id = ?", (signal_id,))
                    self.conn.commit()
            return
        window = klines[:minutes]
        if int(window[-1][0]) + 60_000 > time.time() * 1000 - 1_000:
            return  # the window's last candle has not closed yet: retry on a later pass
        t0 = int(window[0][0])
        if t0 != -(-ts_ms // 60_000) * 60_000 or any(int(k[0]) != t0 + i * 60_000 for i, k in enumerate(window)):
            # audit C12: a hole in the minutes made '15m' span 75 minutes - the horizon is a duration, not a row count.
            # An exchange gap does not heal: the row is given up, not labelled with a longer window
            with self._lock:
                self.conn.execute("UPDATE signals SET eval_failed = 1 WHERE id = ?", (signal_id,))
                self.conn.commit()
            logger.info(f"Journal: signal {signal_id} {label} not labelled: the 1m minutes have a gap")
            return
        updates = {f'ret_{label}': float(window[-1][4]) / price - 1}
        if label == '8h' and row.get('entry') is not None and row.get('direction') and row.get('kind') == 'entry':
            replay = self._replay(row, window)
            updates.update(replay)
            updates['estimated_fill'] = replay.get('entry_fill')
            updates['actual_fill'] = None
            updates['execution_status'] = replay.get('execution_status') or 'ESTIMATED_REPLAY'
        if label == '4h':
            updates['mfe_4h'] = max(float(k[2]) for k in window) / price - 1
            updates['mae_4h'] = min(float(k[3]) for k in window) / price - 1
            e, sl, d = row.get('entry'), row.get('sl'), row.get('direction')
            if e and sl and d in (-1, 1) and d * (e - sl) > 0:
                hi, lo = max(float(k[2]) for k in window), min(float(k[3]) for k in window)
                updates['mfe_r'] = d * ((hi if d > 0 else lo) - e) / (d * (e - sl))
                updates['mae_r'] = d * ((lo if d > 0 else hi) - e) / (d * (e - sl))
        if label == '8h' and row.get('entry') is not None and row.get('direction') and row.get('kind') == 'entry':
            # Entry rows: replay SL / TP on the 1m candles of the trade's whole life.
            updates.update(excursions(row, window))      # eng-148: every entry, stopped or not, on its 8h window
            updates['outcome_h'] = minutes // 60
        sets = ', '.join(f"{col} = ?" for col in updates)
        with self._lock:
            self.conn.execute(f"UPDATE signals SET {sets} WHERE id = ?",
                              (*(_db_value(value) for value in updates.values()), signal_id))
            self.conn.commit()
    @staticmethod
    def _replay(row: Dict, window: List) -> Dict:
        """Replay risk levels with an explicitly estimated, never exchange-confirmed fill."""
        # A signal-time funding quote is not a settlement history.  Applying
        # it to every future settlement fabricates financing P/L, so v2 leaves
        # funding out until settlement events are available for the whole hold.
        updates = simulate(row, row['direction'], window, use_fill=True, funding_8h=None,
                           funding_hours=None)
        updates['funding_status'] = 'UNAVAILABLE_SETTLEMENT_HISTORY'
        if row.get('tp1') is None and updates.get('outcome') in ('SL', 'OPEN'):
                # eng-84: a method without targets (Bollinger's band, Crabel's session close, the Turtles' channel) can
                # only read 'SL' / 'OPEN' here - its winners never showed (BB / ORB: 0 TP of 60). Its result is the
                # card's own exit (card rows, card_r); the entry row says so instead of counting as a stop-out
                updates['outcome'] = 'NO_TP' if updates['outcome'] == 'OPEN' else 'SL'
        return updates

    def _pending_life(self, limit: int) -> List[Dict]:
        """Entry rows whose provisional 8h outcome can still change (OPEN / TP1 / TP2; SL and TP3 are final) and
        whose full replay window (journal.outcome_life_h) has closed."""
        hours = CONFIG.journal.outcome_life_h
        due = int(time.time() * 1000) - (hours * 60 + 1) * 60_000 - CLOSE_MARGIN_MS
        since = int((time.time() - 35 * 86400) * 1000)      # HIT_RATE reads 30 days: older rows are not replayed again
        with self._lock:
            cursor = self.conn.execute(
                "SELECT id, ts_ms, symbol, price, direction, entry, sl, tp1, tp2, tp3, kind, funding_8h, funding_hours, "
                "limit_entry, volume_24h, anchor, atr_entry, zone_far FROM signals WHERE kind = 'entry' "
                "AND COALESCE(quarantined, 0) = 0 AND eval_failed = 0 AND entry IS NOT NULL "
                "AND direction IS NOT NULL AND outcome IN ('OPEN', 'TP1', 'TP2') "
                "AND COALESCE(eval_incomplete, 0) = 0 AND COALESCE(outcome_h, 8) < ? "
                "AND ts_ms <= ? AND ts_ms >= ? ORDER BY ts_ms LIMIT ?", (hours, due, since, limit))
            columns = [c[0] for c in cursor.description]
            return [dict(zip(columns, row)) for row in cursor.fetchall()]

    async def _evaluate_life_pass(self, fetcher):
        """Relabel entries over the trade's real life (audit #21): 1500-minute pages of 1m klines."""
        minutes = CONFIG.journal.outcome_life_h * 60
        done, failed = 0, 0
        for row in await asyncio.to_thread(self._pending_life, max(1, CONFIG.journal.max_evals_per_pass // 4)):
            klines: List = []
            while len(klines) < minutes:
                start = row['ts_ms'] if not klines else int(klines[-1][0]) + 1     # the next whole minute
                page = await fetcher.fetch_minute_klines(row['symbol'], start, min(1500, minutes - len(klines)))
                if page is None:
                    klines = None
                    break
                if not page:
                    break
                klines.extend(page)
                await asyncio.sleep(0.05)
            if klines is None:
                failed += 1
                continue                                   # request failed: retry on a later pass
            await asyncio.to_thread(self._store_life, row, klines, minutes)
            done += 1
        if done or failed:
            logger.info(f"Journal: {done} entries relabelled over {CONFIG.journal.outcome_life_h}h, {failed} failed")

    def _store_life(self, row: Dict, klines: List, minutes: int):
        window = klines[:minutes]
        t0 = -(-row['ts_ms'] // 60_000) * 60_000
        if (len(window) != minutes or int(window[0][0]) != t0
                or any(int(k[0]) != t0 + i * 60_000 for i, k in enumerate(window))):
            # A gap, delisting, or short REST history is not a complete life result. Keep the provisional label
            # for diagnosis, but exclude the row from performance statistics and do not retry it indefinitely.
            updates = {'outcome_h': CONFIG.journal.outcome_life_h, 'eval_incomplete': 1}
        else:
            updates = self._replay(row, window)
            updates.update(excursions(row, window))
            updates['outcome_h'] = len(window) // 60
            updates['eval_incomplete'] = 0
        sets = ', '.join(f"{col} = ?" for col in updates)
        with self._lock:
            self.conn.execute(f"UPDATE signals SET {sets} WHERE id = ?", (*updates.values(), row['id']))
            self.conn.commit()


    def close(self):
        with self._lock:
            self.conn.close()
