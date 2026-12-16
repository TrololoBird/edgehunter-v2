"""Pump/dump observations, standalone breakdowns and shadow BSE-SHORT."""

from __future__ import annotations

import hashlib
import json
import logging
import math
from copy import replace
from dataclasses import asdict, dataclass, field, fields
from typing import Callable, Any, NamedTuple, Optional, Sequence

import numpy as np

from core.math_utils import volume_weighted_average_price
from core.types import Candle, MarketSnapshot
from engine.market_diagnostics import funding_provenance
from snapshot.store import TIMEFRAME_MS, LiquidationPoint

logger = logging.getLogger(__name__)

OUTCOME_HORIZONS = {
    "15m": 900_000,
    "30m": 1_800_000,
    "1h": 3_600_000,
    "90m": 5_400_000,
    "4h": 14_400_000,
    "24h": 86_400_000,
}

SHADOW_EPISODE_COOLDOWN_MS = 6 * 3_600_000

SHADOW_SIGNAL_TYPES = frozenset({
    "PUMP_EXHAUSTION_SHORT", "PUMP_CONTINUATION_LONG", "DUMP_REBOUND_LONG", "DUMP_CONTINUATION_SHORT",
})

@dataclass(frozen=True, slots=True)
class PumpDumpConfig:
    """Calibratable thresholds for BSE-SHORT and MARKET_DUMP_BREAKDOWN."""

    vol_len: int = 48
    vol_z_ignition: float = 3.0
    swing_left: int = 3
    swing_right: int = 2
    pre_funding_sec: int = 1800
    post_funding_sec: int = 900
    min_liquidation_turnover_fraction: float = 0.0001
    cooldown_dump_ms: int = 2 * 3_600_000
    cooldown_bse_short_ms: int = 2 * 3_600_000
    market_dump_15m_pct: float = 3.5
    market_dump_1h_pct: float = 6.0
    market_dump_rvol_min: float = 2.5
    # BSE-SHORT (Section 5.2) parameters
    bse_min_pump_pct: float = 15.0
    bse_min_pump_atr_1h: float = 4.0
    bse_vol_1h_sma24_mult: float = 4.0
    bse_perp_share_min: float = 5.0
    bse_oi_to_spot24h_min: float = 2.0
    bse_funding_veto: float = -0.0005
    bse_obi_entry_max: float = -0.25
    bse_obi_emergency_exit: float = 0.45
    bse_sl_lh_atr_mult: float = 0.75
    bse_sl_min_atr_mult: float = 1.5
    bse_sl_max_atr_mult: float = 2.8
    bse_tp_r: float = 2.2
    bse_cond_time_stop_min: int = 30
    bse_cond_time_stop_min_r: float = 0.3
    bse_hard_time_stop_min: int = 90
    calculation_version: int = 7
    bleed_timeout_hours: float = 18.0

    def __post_init__(self) -> None:
        if not 12 <= self.bleed_timeout_hours <= 24:
            raise ValueError("bleed_timeout_hours must be between 12 and 24")

    @property
    def config_hash(self) -> str:
        return self.active_config_hash

    @property
    def legacy_config_hash(self) -> str:
        payload = json.dumps(asdict(self), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]

    @property
    def active_config_hash(self) -> str:
        fields = (
            "vol_len", "swing_left", "swing_right", "pre_funding_sec", "post_funding_sec",
            "bse_min_pump_pct", "bse_min_pump_atr_1h", "bse_vol_1h_sma24_mult",
            "bse_perp_share_min", "bse_oi_to_spot24h_min", "bse_funding_veto",
        )
        payload = json.dumps({name: getattr(self, name) for name in fields}, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True, slots=True)
class PumpDumpFeatures:
    symbol: str
    as_of_ms: int
    price_last: float
    bid1: Optional[float]
    ask1: Optional[float]
    is_perp_only: bool
    last_closed_15m: Optional[Candle]
    closed_15m: tuple[Candle, ...]
    closed_1h: tuple[Candle, ...]
    last_closed_5m: Optional[Candle]
    closed_5m: tuple[Candle, ...]
    closed_1m: tuple[Candle, ...]
    rvol_15m: float
    vol_z_15m: float
    eff_ratio: float
    upper_wick: float
    piv_high: Optional[float]
    piv_low: Optional[float]
    oi_coin: Optional[float]
    oi_usd: Optional[float]
    oi_chg_15m: Optional[float]
    oi_chg_30m: Optional[float]
    oi_chg_1h: Optional[float]
    oi_chg_4h: Optional[float]
    funding_raw: Optional[float]
    funding_8h_norm: Optional[float]
    funding_interval_h: Optional[float]
    funding_window_tag: str
    perp_norm_delta_15m: Optional[float]
    spot_norm_delta_15m: Optional[float]
    perp_vol_4h: Optional[float]
    spot_vol_4h: Optional[float]
    spot_vol_24h: Optional[float]
    perp_share: Optional[float]
    basis_pct: Optional[float]
    liq_short_5m_usd: float
    liq_long_5m_usd: float
    top_pos_ls_ratio: Optional[float]
    global_acc_ls_ratio: Optional[float]
    spread_bps: Optional[float]
    obi_top5: Optional[float]
    obi_20: Optional[float]
    lvi_bid: Optional[float]
    atr_15m: Optional[float]
    atr_1h: Optional[float]
    tick_size: Optional[float] = None
    oi_to_adv_24h: Optional[float] = None
    adv_24h: Optional[float] = None
    oi_samples: tuple[tuple[int, float], ...] = ()
    spot_cvd_status: str = "unavailable"
    funding_source: Optional[str] = None
    cross_venue_funding_8h: Optional[float] = None
    funding_venues_count: int = 0


@dataclass(frozen=True, slots=True)
class PumpDumpSignal:
    signal_id: str
    ts_ms: int
    symbol: str
    signal_type: str
    direction: str
    prev_state: str
    phase: str
    config_hash: str
    soft_score: int
    price_last: float
    bid1: Optional[float]
    ask1: Optional[float]
    is_perp_only: bool
    pump_pct_from_base: float
    vwap_dist_pct: Optional[float]
    poc_dist_pct: Optional[float]
    mss_level: Optional[float]
    rvol_15m: float
    vol_z_15m: float
    eff_ratio: float
    upper_wick: float
    oi_coin: Optional[float]
    oi_usd: Optional[float]
    oi_chg_15m: Optional[float]
    oi_chg_1h: Optional[float]
    oi_chg_4h: Optional[float]
    funding_8h_norm: Optional[float]
    funding_interval_h: Optional[float]
    funding_window_tag: str
    perp_norm_delta_15m: Optional[float]
    spot_norm_delta_15m: Optional[float]
    liq_short_5m_usd: float
    liq_long_5m_usd: float
    top_pos_ls_ratio: Optional[float]
    global_acc_ls_ratio: Optional[float]
    spread_bps: Optional[float]
    obi_20: Optional[float]
    lvi_bid: Optional[float]
    rules_matched: tuple[str, ...]
    binance_funding_raw: Optional[float] = None
    spot_cvd_status: str = "unavailable"
    funding_source: Optional[str] = None
    cross_venue_funding_8h: Optional[float] = None
    funding_venues_count: int = 0
    invalidated_by_signal_id: Optional[str] = None
    entry_price: float = 0.0
    sl_price: Optional[float] = None
    tp1_price: Optional[float] = None
    tp2_price: Optional[float] = None
    rr_net: Optional[float] = None
    bar_close_ms: int | None = None
    lag_move_pct: float | None = None
    oi_to_adv_24h: Optional[float] = None
    oi_adv_available: bool = False
    observation_kind: str | None = None
    is_trade_entry: bool = False
    send_to_telegram: bool = False
    macro_invalidation: Optional[float] = None
    local_invalidation: Optional[float] = None
    local_hl_5m: Optional[float] = None
    backside_short_plan: Optional[dict[str, Any]] = None
    continuation_long_plan: Optional[dict[str, Any]] = None
    pump_trade_plan: Optional[dict[str, Any]] = None
    drawdown_from_high_pct: Optional[float] = None


@dataclass(slots=True)
class SymbolPumpDumpState:
    symbol: str
    phase: str = "NEUTRAL"
    base_price: Optional[float] = None
    pump_start_ms: Optional[int] = None
    range_high: Optional[float] = None
    range_low: Optional[float] = None
    impulse_origin_price: float | None = None
    impulse_low: float | None = None
    impulse_low_ts_ms: int | None = None
    dump_peak_volume: float = 0.0
    oi_flushed: bool = False
    oi_anchor_status: str = "UNKNOWN"
    oi_expanding: bool = False
    impulse_high: Optional[float] = None
    impulse_high_ts_ms: Optional[int] = None
    bse_l1: Optional[float] = None
    bse_l1_ts_ms: Optional[int] = None
    bse_lh: Optional[float] = None
    bse_lh_ts_ms: Optional[int] = None
    bse_peak_basis: Optional[float] = None
    last_protected_hl: Optional[float] = None
    macro_invalidation: Optional[float] = None
    local_invalidation: Optional[float] = None
    local_invalidation_ts_ms: Optional[int] = None
    cum_pv: float = 0.0
    cum_v: float = 0.0
    imp_vwap: Optional[float] = None
    imp_poc: Optional[float] = None
    last_bse_reject_reason: str | None = None
    last_bse_reject_ts_ms: int | None = None
    last_bar_ts_ms: int = 0
    last_close: Optional[float] = None
    peak_oi_coin: Optional[float] = None
    fuel_state: Optional[str] = None
    pump_character: Optional[str] = None
    tags: list[str] = field(default_factory=list)
    recent_signal_ts: list[int] = field(default_factory=list)
    had_expansion_or_dump_ts: Optional[int] = None
    last_basis: Optional[float] = None
    dump_bars: int = 0
    last_dump_signal_id: Optional[str] = None
    local_hl_5m: Optional[float] = None
    last_5m_bar_ts_ms: int = 0
    drawdown_from_high_pct: Optional[float] = None
    backside_short_plan: Optional[dict[str, Any]] = None
    continuation_long_plan: Optional[dict[str, Any]] = None
    pump_trade_plan: Optional[dict[str, Any]] = None
    cooldowns: dict[str, int] = field(default_factory=dict)
    shadow_rejections: dict[str, dict[str, str | int]] = field(default_factory=dict)
    shadow_episode_cooldowns: dict[str, tuple[int | None, int]] = field(default_factory=dict)
    bid_depth_history: list[float] = field(default_factory=list)
    observation_start_ms: int | None = None
    observation_poc: float | None = None
    observation_base: float | None = None
    observation_high: float | None = None
    observation_vwap: float | None = None
    observation_exhaustion_high: float | None = None

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SymbolPumpDumpState:
        allowed = {f.name for f in fields(cls)}
        return cls(**{k: v for k, v in raw.items() if k in allowed})

    @property
    def move_pct(self) -> Optional[float]:
        reference = self.impulse_high or self.last_close
        return (reference / self.base_price - 1.0) * 100.0 if reference and self.base_price else None


def phase_oi_retry_can_replay(current: SymbolPumpDumpState, baseline: dict) -> bool:
    return (current.last_5m_bar_ts_ms == baseline.get("last_5m_bar_ts_ms", 0)
            and current.cooldowns == baseline.get("cooldowns", {}))


def _closed_bars(candles: Optional[Sequence[Candle]], tf_ms: int, as_of_ms: int) -> list[Candle]:
    if not candles:
        return []
    return [c for c in candles if c.ts_ms + tf_ms <= as_of_ms]


def _bar_notional(bar: Candle) -> float:
    if bar.quote_volume is not None and math.isfinite(bar.quote_volume) and bar.quote_volume >= 0:
        return float(bar.quote_volume)
    return float(bar.volume * bar.close) if math.isfinite(bar.volume) and bar.close > 0 else 0.0


def _atr(bars: Sequence[Candle], period: int = 14) -> Optional[float]:
    if len(bars) < period + 1:
        return None
    trs = [
        max(b.high - b.low, abs(b.high - a.close), abs(b.low - a.close))
        for a, b in zip(bars, bars[1:])
    ]
    val = sum(trs[:period]) / period
    for tr in trs[period:]:
        val += (tr - val) / period
    return val if math.isfinite(val) and val > 0 else None


def _rvol_and_z(bars: Sequence[Candle], vol_len: int) -> tuple[float, float]:
    if len(bars) < 5:
        return 1.0, 0.0
    vols = [_bar_notional(b) for b in bars[-vol_len - 1:-1]]
    cur = _bar_notional(bars[-1])
    if not vols:
        return 1.0, 0.0
    arr = np.asarray(vols, dtype=np.float64)
    med = float(np.median(arr))
    mean = float(np.mean(arr))
    std = float(np.std(arr))
    rvol = cur / med if med > 0 else 1.0
    vol_z = (cur - mean) / std if std > 0 else 0.0
    return rvol, vol_z


def _confirmed_pivots(bars: Sequence[Candle], left: int, right: int) -> tuple[Optional[float], Optional[float]]:
    if len(bars) < left + right + 1:
        return None, None
    piv_h = piv_l = None
    for i in range(left, len(bars) - right):
        h = bars[i].high
        lo = bars[i].low
        if all(h >= bars[j].high for j in range(i - left, i + right + 1) if j != i):
            piv_h = h
        if all(lo <= bars[j].low for j in range(i - left, i + right + 1) if j != i):
            piv_l = lo
    return piv_h, piv_l


def quantity_oi_deltas(
    samples: Sequence[tuple[int, float]],
    as_of_ms: int,
) -> tuple[Optional[float], Optional[float], Optional[float], Optional[float]]:
    """Return (oi_coin, oi_chg_15m_pct, oi_chg_1h_pct, oi_chg_4h_pct) strictly causally."""
    valid = [(ts, val) for ts, val in samples if ts <= as_of_ms and math.isfinite(val) and val > 0]
    if not valid:
        return None, None, None, None
    valid.sort(key=lambda item: item[0])
    cur_ts, cur_oi = valid[-1]
    if as_of_ms - cur_ts > 600_000:
        return None, None, None, None

    def change(lookback_ms: int) -> Optional[float]:
        target = cur_ts - lookback_ms
        ref = next((val for ts, val in reversed(valid) if ts <= target and target - ts <= 600_000), None)
        if ref is None or ref <= 0:
            return None
        return (cur_oi - ref) / ref * 100.0

    return cur_oi, change(900_000), change(3_600_000), change(14_400_000)


def _oi_change_window(samples: Sequence[tuple[int, float]], as_of_ms: int, lookback_ms: int) -> Optional[float]:
    valid = [(ts, val) for ts, val in samples if ts <= as_of_ms and math.isfinite(val) and val > 0]
    if not valid:
        return None
    valid.sort(key=lambda item: item[0])
    cur_ts, cur_oi = valid[-1]
    if as_of_ms - cur_ts > 600_000:
        return None
    target = cur_ts - lookback_ms
    ref = next((val for ts, val in reversed(valid) if ts <= target and target - ts <= 600_000), None)
    if ref is None or ref <= 0:
        return None
    return (cur_oi - ref) / ref * 100.0


def _norm_deltas(
    last_15m: Optional[Candle],
    spot_flow: Sequence[tuple[int, float, float]],
    as_of_ms: int,
) -> tuple[float | None, float | None, str]:
    perp_norm = None
    if (last_15m is not None and last_15m.quote_volume is not None
            and last_15m.taker_buy_quote is not None and last_15m.quote_volume > 0):
        perp_norm = (2.0 * last_15m.taker_buy_quote - last_15m.quote_volume) / last_15m.quote_volume
    points = [pt for pt in spot_flow if pt[0] <= as_of_ms and all(map(math.isfinite, pt[1:]))]
    end = max(points, key=lambda pt: pt[0], default=None)
    if end is None:
        return perp_norm, None, "unavailable"
    end_ts, end_cvd, end_turn = end
    tolerance = 120_000
    if as_of_ms - end_ts > tolerance:
        return perp_norm, None, "stale"
    target = end_ts - TIMEFRAME_MS["15m"]
    ref = max((pt for pt in points if pt[0] <= target), key=lambda pt: pt[0], default=None)
    if ref is None:
        return perp_norm, None, "unavailable"
    if target - ref[0] > tolerance:
        return perp_norm, None, "stale"
    turnover = end_turn - ref[2]
    delta = end_cvd - ref[1]
    if turnover <= 0 or not math.isfinite(delta) or not math.isfinite(turnover):
        return perp_norm, None, "unavailable"
    return perp_norm, delta / turnover, "fresh"


def _spot_volume_window(spot_flow: Sequence[tuple[int, float, float]], as_of_ms: int, window_ms: int) -> Optional[float]:
    valid = [pt for pt in spot_flow if pt[0] <= as_of_ms]
    if len(valid) < 2:
        return None
    end_ts, _, end_turn = valid[-1]
    if as_of_ms - end_ts > 120_000:
        return None
    ref = next((pt for pt in reversed(valid) if pt[0] <= end_ts - window_ms), None)
    if ref is None:
        return None
    dv = end_turn - ref[2]
    return dv if dv > 0 else None


def volume_profile_poc(bars: Sequence[Candle], start_ms: int = 0) -> float | None:
    prices = [((bar.high + bar.low + bar.close) / 3, bar.quote_volume) for bar in bars
              if bar.ts_ms >= start_ms and bar.quote_volume is not None
              and math.isfinite(bar.quote_volume) and bar.quote_volume > 0]
    prices = [(price, volume) for price, volume in prices if math.isfinite(price) and price > 0]
    if not prices:
        return None
    low, high = min(price for price, _ in prices), max(price for price, _ in prices)
    width = (high - low) / 48
    if not width:
        return low
    bins = [0.0] * 48
    for price, volume in prices:
        bins[min(47, int((price - low) / width))] += volume
    return low + (bins.index(max(bins)) + 0.5) * width


def _session_quote_bars(snapshot, tf, first, end, width):
    return {bar.ts_ms: bar for bar in (getattr(snapshot, f"candles_{tf}") or ())
            if first <= bar.ts_ms and bar.ts_ms + width <= end and (bar.ts_ms - first) % width == 0
            and bar.quote_volume is not None and math.isfinite(bar.quote_volume) and bar.quote_volume >= 0}


def _session_volume_poc(snapshot, start, end, *, current, listing_at_ms):
    coverage = 0.0
    threshold = 80 if current else 100
    for tf in ("1m", "15m", "1h"):
        width = TIMEFRAME_MS[tf]
        first = start
        if current and listing_at_ms is not None and start <= listing_at_ms < end:
            first = listing_at_ms // width * width
        count = (end - first) // width
        if not count:
            continue
        bars = _session_quote_bars(snapshot, tf, first, end, width)
        share = 100.0 * len(bars) / count
        coverage = max(coverage, share)
        if share >= threshold and min(bars) <= first + width:
            poc = volume_profile_poc(tuple(bars.values()))
            if poc is not None:
                return poc, share
    return None, coverage


def daily_volume_reference(snapshot: MarketSnapshot, *, listing_at_ms: int | None = None) -> dict[str, float]:
    day = TIMEFRAME_MS["1d"]
    today = snapshot.as_of_ms // day * day
    result: dict[str, float] = {}
    for start, end, key in ((today - day, today, "ppoc_1d"), (today, snapshot.as_of_ms, "dpoc_1d")):
        current = key == "dpoc_1d"
        poc, coverage = _session_volume_poc(snapshot, start, end, current=current, listing_at_ms=listing_at_ms)
        if poc is not None:
            result[key] = poc
        if current:
            result["session_coverage_pct"] = coverage
    return result


def _anchored_vwap(bars: Sequence[Candle], start_ms: int) -> float | None:
    return volume_weighted_average_price(tuple(bar for bar in bars if bar.ts_ms >= start_ms))


def _impulse_bars(feat: PumpDumpFeatures, start_ms: int) -> tuple[Candle, ...]:
    end = feat.as_of_ms
    segments = []
    for tf in ("1m", "5m", "15m", "1h"):
        width = TIMEFRAME_MS[tf]
        bars = {bar.ts_ms: bar for bar in getattr(feat, f"closed_{tf}")
                if start_ms <= bar.ts_ms and bar.ts_ms + width <= end}
        if bars:
            end = min(bars)
            segments.append(tuple(bars[stamp] for stamp in sorted(bars)))
    return tuple(bar for segment in reversed(segments) for bar in segment)


def _feature_price(snapshot, last_5m, last_15m):
    if snapshot.price and snapshot.price > 0:
        price_last = float(snapshot.price)
    elif last_5m:
        price_last = float(last_5m.close)
    else:
        price_last = float(last_15m.close) if last_15m else 0.0
    return price_last


def _depth_sum(levels, limit):
    return sum(q for _, q in levels[:limit] if math.isfinite(q) and q > 0)


def _depth_imbalance(bids, asks):
    total = bids + asks
    return (bids - asks) / total if total > 0 else None


def _track_bid_depth(history, current):
    if history is None:
        return None
    history.append(current)
    if len(history) > 20:
        del history[:-20]
    if len(history) < 5:
        return None
    median_depth = float(np.median(history))
    return current / median_depth if median_depth > 0 else None


def _feature_book(snapshot, bid_depth_history):
    bid1 = float(snapshot.bids[0][0]) if snapshot.bids else None
    ask1 = float(snapshot.asks[0][0]) if snapshot.asks else None
    spread_bps = (
        20_000.0 * (ask1 - bid1) / (ask1 + bid1)
        if bid1 is not None and ask1 is not None and 0 < bid1 <= ask1
        else None
    )
    if not snapshot.bids or not snapshot.asks:
        return bid1, ask1, spread_bps, None, None, None

    b5 = _depth_sum(snapshot.bids, 5)
    a5 = _depth_sum(snapshot.asks, 5)
    obi_top5 = _depth_imbalance(b5, a5)
    b20 = _depth_sum(snapshot.bids, 20)
    a20 = _depth_sum(snapshot.asks, 20)
    obi_20 = _depth_imbalance(b20, a20)
    lvi_bid = _track_bid_depth(bid_depth_history, b20)
    return bid1, ask1, spread_bps, obi_top5, obi_20, lvi_bid


def _feature_last_bar_shape(last_15m):
    eff_ratio = 0.0
    upper_wick = 0.0
    if last_15m is not None and last_15m.high > last_15m.low:
        span = last_15m.high - last_15m.low
        eff_ratio = abs(last_15m.close - last_15m.open) / span
        upper_wick = (last_15m.high - max(last_15m.open, last_15m.close)) / span
    return eff_ratio, upper_wick


def _feature_oi(oi_samples, oi_as_of_ms, as_of_ms, price_last, derivatives):
    oi_ts = oi_as_of_ms if oi_as_of_ms is not None else as_of_ms
    oi_coin, oi_15m, oi_1h, oi_4h = quantity_oi_deltas(oi_samples, oi_ts)
    oi_30m = _oi_change_window(oi_samples, oi_ts, 1_800_000)
    if oi_coin is not None and price_last > 0:
        oi_usd = oi_coin * price_last
    else:
        oi_usd = float(derivatives["oi_usd"]) if derivatives and derivatives.get("oi_usd") else None
    return oi_coin, oi_15m, oi_1h, oi_4h, oi_30m, oi_usd


def _closed_quote_turnover_24h(closed_15m, as_of_ms):
    if len(closed_15m) < 96:
        return None
    width = TIMEFRAME_MS["15m"]
    end = as_of_ms // width * width
    start = end - 96 * width
    window = closed_15m[-96:]
    if not all(bar.ts_ms == start + i * width and bar.quote_volume is not None
               and math.isfinite(bar.quote_volume) and bar.quote_volume >= 0
               for i, bar in enumerate(window)):
        return None
    total = sum(bar.quote_volume for bar in window if bar.quote_volume is not None)
    return total if math.isfinite(total) and total > 0 else None


def _feature_turnover(snapshot, derivatives, closed_15m, as_of_ms):
    adv_24h = snapshot.adv_24h
    if adv_24h is not None and math.isfinite(adv_24h) and adv_24h > 0:
        return adv_24h
    ticker_adv = (derivatives or {}).get("quote_volume_24h")
    if isinstance(ticker_adv, (float, int)) and math.isfinite(ticker_adv) and ticker_adv > 0:
        return float(ticker_adv)
    return _closed_quote_turnover_24h(closed_15m, as_of_ms)


def compute_pump_dump_features(
    snapshot: MarketSnapshot,
    spot_flow: Sequence[tuple[int, float, float]],
    liquidations: Sequence[LiquidationPoint],
    *,
    derivatives: Optional[dict[str, Any]] = None,
    oi_samples: Sequence[tuple[int, float]] = (),
    oi_as_of_ms: Optional[int] = None,
    config: PumpDumpConfig = PumpDumpConfig(),
    bid_depth_history: Optional[list[float]] = None,
) -> PumpDumpFeatures:
    as_of_ms = snapshot.as_of_ms
    closed_15m = tuple(_closed_bars(snapshot.candles_15m, TIMEFRAME_MS["15m"], as_of_ms))
    closed_1h = tuple(_closed_bars(snapshot.candles_1h, TIMEFRAME_MS["1h"], as_of_ms))
    closed_5m = tuple(_closed_bars(snapshot.candles_5m, TIMEFRAME_MS["5m"], as_of_ms))
    last_15m = closed_15m[-1] if closed_15m else None
    last_5m = closed_5m[-1] if closed_5m else None

    price_last = _feature_price(snapshot, last_5m, last_15m)
    bid1, ask1, spread_bps, obi_top5, obi_20, lvi_bid = _feature_book(snapshot, bid_depth_history)

    rvol_15m, vol_z_15m = _rvol_and_z(closed_15m, config.vol_len)
    eff_ratio, upper_wick = _feature_last_bar_shape(last_15m)
    piv_h, piv_l = _confirmed_pivots(closed_15m[-60:], config.swing_left, config.swing_right)

    oi_coin, oi_15m, oi_1h, oi_4h, oi_30m, oi_usd = _feature_oi(
        oi_samples, oi_as_of_ms, as_of_ms, price_last, derivatives,
    )

    funding = funding_provenance(
        derivatives, as_of_ms=as_of_ms,
        pre_ms=config.pre_funding_sec * 1000, post_ms=config.post_funding_sec * 1000,
    )
    raw_basis = (derivatives or {}).get("basis_pct")
    basis_pct = float(raw_basis) if raw_basis is not None else None

    perp_norm_15m, spot_norm_15m, spot_cvd_status = _norm_deltas(last_15m, spot_flow, as_of_ms)
    perp_vol_4h = sum(_bar_notional(b) for b in closed_1h[-4:]) if len(closed_1h) >= 4 else None
    spot_vol_4h = _spot_volume_window(spot_flow, as_of_ms, 14_400_000)
    spot_vol_24h = _spot_volume_window(spot_flow, as_of_ms, 86_400_000)
    perp_share = (
        perp_vol_4h / spot_vol_4h
        if perp_vol_4h is not None and spot_vol_4h is not None and spot_vol_4h > 0
        else None
    )

    liq_short_5m = sum(
        lp.notional_usd for lp in liquidations
        if as_of_ms - 300_000 <= lp.ts_ms <= as_of_ms and lp.side == "short"
    )
    liq_long_5m = sum(
        lp.notional_usd for lp in liquidations
        if as_of_ms - 300_000 <= lp.ts_ms <= as_of_ms and lp.side == "long"
    )

    is_perp_only = snapshot.has_spot_market is False
    adv_24h = _feature_turnover(snapshot, derivatives, closed_15m, as_of_ms)
    oi_to_adv = (
        oi_usd / adv_24h
        if oi_usd is not None and math.isfinite(oi_usd) and oi_usd > 0 and adv_24h is not None
        else None
    )
    return PumpDumpFeatures(
        symbol=snapshot.symbol,
        as_of_ms=as_of_ms,
        price_last=price_last,
        bid1=bid1,
        ask1=ask1,
        is_perp_only=is_perp_only,
        last_closed_15m=last_15m,
        closed_15m=closed_15m,
        closed_1h=closed_1h,
        last_closed_5m=last_5m,
        closed_5m=closed_5m,
        closed_1m=tuple(_closed_bars(snapshot.candles_1m or (), TIMEFRAME_MS["1m"], as_of_ms)),
        rvol_15m=rvol_15m,
        vol_z_15m=vol_z_15m,
        eff_ratio=eff_ratio,
        upper_wick=upper_wick,
        piv_high=piv_h,
        piv_low=piv_l,
        oi_coin=oi_coin,
        oi_usd=oi_usd,
        oi_chg_15m=oi_15m,
        oi_chg_30m=oi_30m,
        oi_chg_1h=oi_1h,
        oi_chg_4h=oi_4h,
        funding_raw=funding["binance_funding_raw"],
        funding_8h_norm=funding["binance_funding_8h"],
        funding_interval_h=funding["funding_interval_h"],
        funding_window_tag=funding["funding_window_tag"],
        funding_source=funding["funding_source"],
        cross_venue_funding_8h=funding["cross_venue_funding_8h"],
        funding_venues_count=funding["funding_venues_count"],
        perp_norm_delta_15m=perp_norm_15m,
        spot_norm_delta_15m=spot_norm_15m,
        spot_cvd_status=spot_cvd_status,
        perp_vol_4h=perp_vol_4h,
        spot_vol_4h=spot_vol_4h,
        spot_vol_24h=spot_vol_24h,
        perp_share=perp_share,
        basis_pct=basis_pct,
        liq_short_5m_usd=liq_short_5m,
        liq_long_5m_usd=liq_long_5m,
        top_pos_ls_ratio=snapshot.top_ratio,
        global_acc_ls_ratio=snapshot.ls_global,
        spread_bps=spread_bps,
        obi_top5=obi_top5,
        obi_20=obi_20,
        lvi_bid=lvi_bid,
        atr_15m=_atr(closed_15m, 14),
        atr_1h=_atr(closed_1h, 14),
        tick_size=snapshot.tick_size,
        oi_to_adv_24h=oi_to_adv,
        adv_24h=adv_24h,
        oi_samples=tuple(sorted((ts, value) for ts, value in oi_samples if ts <= as_of_ms)),
    )


class PumpDumpEngine:
    """Evaluate independent pump observations and the BSE-SHORT state machine."""

    def __init__(self, config: PumpDumpConfig = PumpDumpConfig(),
                 *, rejection_sink: Callable[[str, str, str, int], None] | None = None) -> None:
        self._rejection_sink = rejection_sink
        self.config = config
        self.states: dict[str, SymbolPumpDumpState] = {}

    def get_state(self, symbol: str) -> SymbolPumpDumpState:
        st = self.states.get(symbol)
        if st is None:
            st = SymbolPumpDumpState(symbol=symbol)
            self.states[symbol] = st
        return st

    def evaluate_state(
        self,
        st: SymbolPumpDumpState,
        snapshot: MarketSnapshot,
        spot_flow: Sequence[tuple[int, float, float]] = (),
        liquidations: Sequence[LiquidationPoint] = (),
        *,
        derivatives: Optional[dict[str, Any]] = None,
        oi_samples: Sequence[tuple[int, float]] = (),
        oi_as_of_ms: Optional[int] = None,
    ) -> Optional[PumpDumpSignal]:
        feat = compute_pump_dump_features(
            snapshot, spot_flow, liquidations,
            derivatives=derivatives, oi_samples=oi_samples, oi_as_of_ms=oi_as_of_ms,
            config=self.config, bid_depth_history=st.bid_depth_history,
        )
        return self._evaluate_15m(st, feat)

    def evaluate(
        self,
        snapshot: MarketSnapshot,
        spot_flow: Sequence[tuple[int, float, float]] = (),
        liquidations: Sequence[LiquidationPoint] = (),
        *,
        derivatives: Optional[dict[str, Any]] = None,
        oi_samples: Sequence[tuple[int, float]] = (),
        oi_as_of_ms: Optional[int] = None,
    ) -> Optional[PumpDumpSignal]:
        return self.evaluate_state(
            self.get_state(snapshot.symbol), snapshot, spot_flow, liquidations,
            derivatives=derivatives, oi_samples=oi_samples, oi_as_of_ms=oi_as_of_ms,
        )

    def evaluate_5m_state(
        self,
        st: SymbolPumpDumpState,
        snapshot: MarketSnapshot,
        spot_flow: Sequence[tuple[int, float, float]] = (),
        liquidations: Sequence[LiquidationPoint] = (),
        *,
        derivatives: Optional[dict[str, Any]] = None,
        oi_samples: Sequence[tuple[int, float]] = (),
        oi_as_of_ms: Optional[int] = None,
        breakout_price: Optional[float] = None,
    ) -> Optional[PumpDumpSignal]:
        feat = compute_pump_dump_features(
            snapshot, spot_flow, liquidations,
            derivatives=derivatives, oi_samples=oi_samples, oi_as_of_ms=oi_as_of_ms,
            config=self.config, bid_depth_history=st.bid_depth_history,
        )
        return self._evaluate_bse_5m(st, feat)

    def evaluate_5m(
        self,
        snapshot: MarketSnapshot,
        spot_flow: Sequence[tuple[int, float, float]] = (),
        liquidations: Sequence[LiquidationPoint] = (),
        *,
        derivatives: Optional[dict[str, Any]] = None,
        oi_samples: Sequence[tuple[int, float]] = (),
        oi_as_of_ms: Optional[int] = None,
        breakout_price: Optional[float] = None,
    ) -> Optional[PumpDumpSignal]:
        return self.evaluate_5m_state(
            self.get_state(snapshot.symbol), snapshot, spot_flow, liquidations,
            derivatives=derivatives, oi_samples=oi_samples, oi_as_of_ms=oi_as_of_ms,
            breakout_price=breakout_price,
        )

    def _qualify_pump(self, st: SymbolPumpDumpState, feat: PumpDumpFeatures) -> bool:
        """Section 5.2 Pump Qualification: 1h-12h expansion, Vol_1h spike, and perp dominance."""
        cfg = self.config
        h1 = feat.closed_1h
        if len(h1) < 25 or feat.atr_1h is None or feat.atr_1h <= 0:
            return False
        baseline = sum(_bar_notional(bar) for bar in h1[-25:-1]) / 24
        if baseline <= 0:
            return False
        low_bar = min(h1[-12:], key=lambda bar: bar.low)
        high_bar = max((bar for bar in h1[-12:] if bar.ts_ms >= low_bar.ts_ms), key=lambda bar: bar.high)
        perp_dom = feat.perp_share is not None and feat.perp_share >= cfg.bse_perp_share_min
        oi_dom = (feat.oi_usd is not None and feat.spot_vol_24h is not None and feat.spot_vol_24h > 0
                  and feat.oi_usd >= cfg.bse_oi_to_spot24h_min * feat.spot_vol_24h)
        spot_div = feat.is_perp_only or (feat.spot_norm_delta_15m is not None and feat.spot_norm_delta_15m <= 0)
        vertical = (
            low_bar.low > 0
            and high_bar.high - low_bar.low >= max(low_bar.low * cfg.bse_min_pump_pct / 100,
                                                   cfg.bse_min_pump_atr_1h * feat.atr_1h)
            and max(map(_bar_notional, h1[-12:])) > cfg.bse_vol_1h_sma24_mult * baseline
            and (perp_dom or oi_dom or spot_div)
        )
        if not vertical:
            gradual = self._gradual_pump_leg(h1, feat)
            if gradual is None:
                return False
            low_bar, high_bar = gradual
        origin = low_bar.low if vertical else low_bar.open

        self._update_qualified_pump(st, feat, low_bar, high_bar, origin)
        self._refresh_impulse_profile(st, feat)
        st.tags = ["BSE_PUMP_QUALIFIED"]
        return True

    @staticmethod
    def _gradual_pump_leg(h1, feat):
        if feat.oi_coin is None:
            return None
        for hours in (6, 12, 18, 24):
            leg = h1[-hours:]
            start = leg[0]
            anchor = max(
                ((ts, value) for ts, value in feat.oi_samples
                 if 0 <= start.ts_ms - ts <= TIMEFRAME_MS["15m"] and math.isfinite(value) and value > 0),
                key=lambda point: point[0], default=None,
            )
            earlier = h1[max(0, len(h1) - hours - 24):-hours]
            if (anchor is not None and start.open > 0 and leg[-1].close >= 1.25 * start.open
                    and feat.oi_coin >= anchor[1]
                    and feat.oi_coin * leg[-1].close >= 1.15 * anchor[1] * start.open and earlier
                    and sum(map(_bar_notional, leg)) / len(leg)
                    >= 1.25 * sum(map(_bar_notional, earlier)) / len(earlier)):
                return start, max(leg, key=lambda bar: bar.high)
        return None

    @staticmethod
    def _update_qualified_pump(st, feat, low_bar, high_bar, origin):
        # Initialize or update pump qualification state
        if st.phase == "NEUTRAL" or st.pump_start_ms != low_bar.ts_ms:
            st.phase = "PUMP_QUALIFIED"
            st.base_price = st.impulse_origin_price = origin
            st.pump_start_ms = low_bar.ts_ms
            st.impulse_high = high_bar.high
            st.impulse_high_ts_ms = high_bar.ts_ms
            st.bse_l1 = None
            st.bse_l1_ts_ms = None
            st.bse_lh = None
            st.bse_lh_ts_ms = None
            st.bse_peak_basis = feat.basis_pct
            st.peak_oi_coin = feat.oi_coin
        else:
            if st.impulse_high is None or high_bar.high > st.impulse_high:
                st.impulse_high = high_bar.high
                st.impulse_high_ts_ms = high_bar.ts_ms
                st.bse_l1 = None
                st.bse_l1_ts_ms = None
                st.bse_lh = None
                st.bse_lh_ts_ms = None
            if feat.basis_pct is not None:
                st.bse_peak_basis = max(st.bse_peak_basis, feat.basis_pct) if st.bse_peak_basis is not None else feat.basis_pct

    def _evaluate_bse_5m(
        self,
        st: SymbolPumpDumpState,
        feat: PumpDumpFeatures,
    ) -> Optional[PumpDumpSignal]:
        bar = feat.last_closed_5m
        if bar is None or bar.ts_ms <= st.last_5m_bar_ts_ms:
            return None
        st.last_5m_bar_ts_ms = bar.ts_ms
        st.last_close = bar.close
        if st.phase == "NEUTRAL":
            self._qualify_pump(st, feat)
        return None

    def _evaluate_15m(self, st: SymbolPumpDumpState, feat: PumpDumpFeatures) -> Optional[PumpDumpSignal]:
        bar = feat.last_closed_15m
        if bar is None or bar.ts_ms <= st.last_bar_ts_ms:
            return None
        if st.observation_base is not None and bar.ts_ms - st.last_bar_ts_ms > 12 * 3_600_000:
            self._reset_pump_observation(st)
        st.last_bar_ts_ms = bar.ts_ms
        st.last_close = bar.close
        prev_state = st.phase
        if st.phase == "DUMP" or (st.pump_start_ms is not None
                and bar.ts_ms - st.pump_start_ms >= 24 * TIMEFRAME_MS["1h"]):
            self.reset_phase(st)
        if st.phase == "NEUTRAL" and not self._qualify_dump(st, feat, bar):
            self._qualify_pump(st, feat)
        if st.phase == "PUMP_QUALIFIED":
            self._advance_qualified_pump(st, feat, bar)
        if st.phase == "DUMP_QUALIFIED":
            self._advance_qualified_dump(st, feat, bar)
        if st.phase in {"PUMP_QUALIFIED", "DUMP_QUALIFIED"}:
            self._refresh_impulse_profile(st, feat)
            signal = self._evaluate_shadow(st, feat, bar, prev_state)
            if signal is not None:
                return signal
        if st.phase == "DUMP_QUALIFIED":
            self._reset_pump_observation(st)
            return None
        return self._evaluate_pump_observations(st, feat, bar)

    def _advance_qualified_pump(self, st, feat, bar):
        if st.impulse_origin_price is None:
            st.impulse_origin_price = st.base_price
        if st.impulse_high_ts_ms is not None:
            same_peak = [item.ts_ms for item in feat.closed_15m[-5:]
                         if item.ts_ms >= st.impulse_high_ts_ms and item.high == st.impulse_high]
            if same_peak:
                st.impulse_high_ts_ms = max(same_peak)
        if st.impulse_high is None or bar.high > st.impulse_high:
            st.impulse_high, st.impulse_high_ts_ms = bar.high, bar.ts_ms
        if st.base_price and bar.close <= st.base_price:
            self.reset_phase(st)
            self._qualify_dump(st, feat, bar)

    def _advance_qualified_dump(self, st, feat, bar):
        if st.impulse_low is None or bar.low < st.impulse_low:
            st.impulse_low, st.impulse_low_ts_ms = bar.low, bar.ts_ms
            st.dump_peak_volume = max(st.dump_peak_volume, _bar_notional(bar))
            self._update_dump_oi(st, feat)
        if st.base_price and bar.close >= st.base_price:
            self.reset_phase(st)

    def _refresh_impulse_profile(self, st: SymbolPumpDumpState, feat: PumpDumpFeatures) -> None:
        start = st.pump_start_ms
        if start is None:
            return
        bars = _impulse_bars(feat, start)
        st.imp_vwap = _anchored_vwap(bars, start)
        st.imp_poc = volume_profile_poc(bars, start)

    def _qualify_dump(self, st: SymbolPumpDumpState, feat: PumpDumpFeatures, bar: Candle) -> bool:
        if feat.rvol_15m < 1.5 and feat.vol_z_15m < 2.0:
            return False
        recent = max(feat.closed_15m[-16:], key=lambda item: item.high)
        daily = max(feat.closed_1h[-24:], key=lambda item: item.high, default=recent)
        origin = recent if recent.high > 0 and bar.close <= recent.high * 0.88 else daily
        if origin is daily and (bar.ts_ms - daily.ts_ms < 6 * TIMEFRAME_MS["1h"]
                                 or daily.high <= 0 or bar.close > daily.high * 0.82):
            return False
        self.reset_phase(st)
        st.phase = "DUMP_QUALIFIED"
        st.pump_start_ms = origin.ts_ms
        st.base_price = st.impulse_origin_price = origin.high
        leg = [item for item in feat.closed_15m if item.ts_ms >= origin.ts_ms]
        low = min(leg, key=lambda item: item.low)
        st.impulse_low, st.impulse_low_ts_ms = low.low, low.ts_ms
        st.dump_peak_volume = max(_bar_notional(item) for item in leg)
        self._update_dump_oi(st, feat)
        return True

    @staticmethod
    def _update_dump_oi(st: SymbolPumpDumpState, feat: PumpDumpFeatures) -> None:
        st.oi_flushed = st.oi_expanding = False
        st.oi_anchor_status = "UNKNOWN"
        if st.pump_start_ms is None or st.impulse_low_ts_ms is None:
            return
        start, end = st.pump_start_ms, st.impulse_low_ts_ms + TIMEFRAME_MS["15m"]
        samples = [(ts, qty) for ts, qty in feat.oi_samples if ts <= end and math.isfinite(qty) and qty > 0]
        reference = max((point for point in samples if start - 900_000 <= point[0] <= start), default=None)
        terminal = max((point for point in samples if point[0] >= end - 900_000), default=None)
        if reference and terminal and terminal[0] > reference[0]:
            change = terminal[1] / reference[1] - 1
            st.oi_flushed, st.oi_expanding = change <= -0.05, change >= 0.05
            st.oi_anchor_status = "CONFIRMED"

    def _evaluate_shadow(self, st: SymbolPumpDumpState, feat: PumpDumpFeatures, bar: Candle,
                         prev_state: str) -> PumpDumpSignal | None:
        atr, vwap, poc = feat.atr_15m, st.imp_vwap, st.imp_poc
        origin = st.impulse_origin_price or st.base_price
        if not atr or not vwap or not poc or not origin or bar.close <= 0:
            prefix = "PUMP_" if st.phase == "PUMP_QUALIFIED" else "DUMP_"
            for kind in sorted(SHADOW_SIGNAL_TYPES):
                if kind.startswith(prefix):
                    self._reject_shadow(st, feat, kind, "missing_profile")
            return None
        close = bar.close
        funding = feat.funding_8h_norm
        oi = feat.oi_chg_15m
        perp, spot = feat.perp_norm_delta_15m or 0.0, feat.spot_norm_delta_15m
        def reject(kind: str, reason: str) -> None:
            self._reject_shadow(st, feat, kind, reason)

        if st.phase == "PUMP_QUALIFIED" and st.impulse_high:
            high = st.impulse_high
            kind = "PUMP_EXHAUSTION_SHORT"
            continuation = "PUMP_CONTINUATION_LONG"
            cooling = oi is not None and (oi <= 0 or (
                feat.oi_chg_30m is not None and oi < feat.oi_chg_30m / 2
            ))
            selling = perp < 0 and (close < poc or funding is not None and funding >= 0.0003)
            if high - close < 1.5 * atr:
                reject(kind, "pullback_atr")
                reject(continuation, "pullback_atr")
                return None
            if close < vwap:
                reject(continuation, "vwap_hold")
                if st.impulse_high_ts_ms is None or st.impulse_high_ts_ms >= bar.ts_ms - TIMEFRAME_MS["15m"]:
                    reject(kind, "recent_high")
                    return None
                if funding is not None and funding <= self.config.bse_funding_veto:
                    reject(kind, "SQUEEZE_FUEL_VETO")
                    return None
                if not (cooling or selling):
                    reject(kind, "oi_cooling" if perp >= 0 else "funding_or_poc")
                    return None
                stop = high + max(0.35 * atr, 0.008 * close)
                risk = stop - close
                target = poc if close - poc >= risk else close - 1.2 * risk
                midpoint = (origin + high) / 2
                if close - poc < risk and close - midpoint >= risk:
                    target = midpoint
                return self._shadow_plan(st, feat, prev_state, kind, "SHORT", stop, target, origin,
                                         0.015, 0.12, ("OI_OR_SELLING_COOLS_PUMP",))
            reject(kind, "vwap_break")
            pullback = [item.low for item in feat.closed_15m[-8:]
                        if st.impulse_high_ts_ms is not None and item.ts_ms > st.impulse_high_ts_ms]
            if not pullback or min(pullback) < origin or bar.low > max(vwap, poc) or close <= bar.open:
                reject(continuation, "pullback_structure")
                return None
            if oi is None or oi < 0:
                reject(continuation, "oi_hold")
                return None
            if perp <= 0:
                reject(continuation, "cvd")
                return None
            if funding is not None and (funding >= 0.0008 or feat.funding_interval_h == 1 and funding > 0):
                reject(continuation, "CROWDED_LONGS_VETO")
                return None
            stop = min(*pullback, vwap, poc) - max(0.35 * atr, 0.007 * close)
            target2 = max(high + 0.618 * (high - close), close + 2.2 * (close - stop))
            return self._shadow_plan(st, feat, prev_state, continuation, "LONG",
                                     stop, high, target2, 0.012, 0.075, ("VWAP_HOLD", "OI_HELD", "BUY_DELTA"))

        if st.phase != "DUMP_QUALIFIED" or not st.impulse_low:
            return None
        low = st.impulse_low
        buffer = max(0.35 * atr, 0.007 * close)
        rebound = "DUMP_REBOUND_LONG"
        continuation = "DUMP_CONTINUATION_SHORT"
        lower_wick = min(close, bar.open) - bar.low
        prev_bar = feat.closed_15m[-2] if len(feat.closed_15m) > 1 else None
        if not st.oi_flushed:
            reject(rebound, "oi_flushed")
        elif perp <= 0 and (spot is None or spot <= 0):
            reject(rebound, "cvd")
        elif close <= bar.open or not (
            lower_wick >= 0.4 * (bar.high - bar.low) or prev_bar is not None and close > prev_bar.high
        ):
            reject(rebound, "rebound_structure")
        elif funding is not None and funding >= 0.0005:
            reject(rebound, "CROWDED_LONGS_VETO")
        else:
            stop = low - buffer
            candidates = [target for target in (poc, vwap) if target - close >= close - stop]
            if not candidates:
                reject(rebound, "NO_TARGET")
            else:
                tags = ("OI_FLUSHED", "BUY_ABSORPTION")
                if (funding is not None and funding < 0) or (feat.basis_pct is not None and feat.basis_pct < 0):
                    tags += ("SHORT_SQUEEZE_FUEL",)
                signal = self._shadow_plan(st, feat, prev_state, rebound, "LONG",
                                           stop, min(candidates), low + 0.618 * (origin - low), 0.012, 0.08, tags)
                if signal is not None:
                    return signal
        bounce = [item for item in feat.closed_15m[-8:] if st.impulse_low_ts_ms is not None
                  and st.impulse_low_ts_ms < item.ts_ms <= bar.ts_ms]
        if not bounce or max(item.high for item in bounce) < min(vwap, poc) or close >= min(bar.open, vwap):
            reject(continuation, "vwap_break")
            return None
        if perp >= 0 or oi is None or oi < -0.5:
            reject(continuation, "cvd" if perp >= 0 else "oi_hold")
            return None
        if sum(_bar_notional(item) for item in bounce) >= len(bounce) * st.dump_peak_volume:
            reject(continuation, "bounce_volume")
            return None
        if funding is not None and funding <= self.config.bse_funding_veto:
            reject(continuation, "SQUEEZE_FUEL_VETO")
            return None
        stop = max(vwap, poc, *(item.high for item in bounce)) + buffer
        return self._shadow_plan(st, feat, prev_state, continuation, "SHORT",
                                 stop, low, min(low - 0.618 * (close - low), close - 2.2 * (stop - close)),
                                 0.012, 0.075, ("VWAP_REJECT", "LOW_VOLUME_BOUNCE", "SELL_DELTA"))

    def _reject_shadow(self, st: SymbolPumpDumpState, feat: PumpDumpFeatures, kind: str, reason: str) -> None:
        st.last_bse_reject_reason = reason
        st.last_bse_reject_ts_ms = feat.as_of_ms
        st.shadow_rejections[kind] = {"reason": reason, "ts_ms": feat.as_of_ms}
        if self._rejection_sink is not None:
            self._rejection_sink(st.symbol, kind, reason, feat.as_of_ms)

    def _shadow_plan(self, st: SymbolPumpDumpState, feat: PumpDumpFeatures, prev_state: str, kind: str,
                     direction: str, stop: float, tp1: float, tp2: float, min_risk: float,
                     max_risk: float, rules: tuple[str, ...]) -> PumpDumpSignal | None:
        bar = feat.last_closed_15m
        if bar is None:
            raise RuntimeError('Pump/Dump plan is missing its trigger candle')
        entry = bar.close
        side = 1 if direction == "LONG" else -1
        risk = side * (entry - stop)
        if not min_risk <= risk / entry <= max_risk or stop <= 0:
            self._reject_shadow(st, feat, kind, "SL_OUT_OF_RANGE")
            return None
        cost = entry * pump_round_trip_cost_pct(feat.spread_bps)
        tp2 = entry + side * min(side * (tp2 - entry), 5.0 * risk, 0.25 * entry)
        rr_net = (side * (tp2 - entry) - cost) / (risk + cost)
        if min(tp1, tp2) <= 0 or side * (tp1 - entry) < risk or side * (tp2 - tp1) <= 0 or rr_net < 1.8:
            self._reject_shadow(st, feat, kind, "NO_TARGET")
            return None
        anchor = st.pump_start_ms
        old_anchor, emitted = st.shadow_episode_cooldowns.get(kind, (None, st.cooldowns.get(kind, 0)))
        if (old_anchor == anchor or kind not in st.shadow_episode_cooldowns) and (
            feat.as_of_ms - emitted < SHADOW_EPISODE_COOLDOWN_MS
        ):
            self._reject_shadow(st, feat, kind, "episode_cooldown")
            return None
        st.shadow_episode_cooldowns[kind] = (anchor, feat.as_of_ms)
        st.shadow_rejections.pop(kind, None)
        plan = {"subtype": kind, "shadow": True, "entry_price": entry, "sl_price": stop,
                "tp1_price": tp1, "tp2_price": tp2, "rr_net": rr_net, "risk_pct": risk / entry * 100,
                "imp_vwap": st.imp_vwap, "imp_poc": st.imp_poc}
        st.pump_trade_plan = plan
        if kind == "PUMP_EXHAUSTION_SHORT" and feat.obi_20 is not None and feat.obi_20 < -0.25:
            rules += ("NEGATIVE_OBI",)
        return self._emit(st, feat, kind, direction, prev_state, len(rules), rules,
                          entry_price=entry, sl_price=stop, tp1_price=tp1, tp2_price=tp2,
                          rr_net=rr_net, plan=plan)

    def _evaluate_pump_observations(
        self, st: SymbolPumpDumpState, feat: PumpDumpFeatures, bar: Candle,
    ) -> PumpDumpSignal | None:
        base = st.observation_base
        if st.observation_start_ms is not None:
            st.observation_poc = volume_profile_poc(feat.closed_1m, st.observation_start_ms)
            st.observation_vwap = _anchored_vwap(_impulse_bars(feat, st.observation_start_ms), st.observation_start_ms)
        if base is not None and st.observation_high is not None:
            return self._observe_active_pump(st, feat, bar, base)
        return self._start_pump_observation(st, feat)

    def _observe_active_pump(self, st, feat, bar, base):
        high = max(st.observation_high, bar.high)
        st.observation_high = high
        drawdown = (high - bar.close) / high
        if bar.close <= base or drawdown >= 0.25:
            self._reset_pump_observation(st)
            return None
        if (
            (high - base) / base > 0.25
            and feat.oi_chg_15m is not None and feat.oi_chg_15m < -0.5
            and feat.perp_norm_delta_15m is not None and feat.perp_norm_delta_15m < 0
            and (feat.spot_cvd_status == "unavailable" if feat.spot_norm_delta_15m is None
                 else feat.spot_norm_delta_15m < 0)
            and feat.rvol_15m >= 1.5
            and (st.observation_exhaustion_high is None or high > st.observation_exhaustion_high)
            and self._cooldown_ok(st, "PUMP_EXHAUSTION", feat.as_of_ms, 1_800_000)
        ):
            st.observation_exhaustion_high = high
            return self._emit_pump_observation(
                st, feat, "PUMP_EXHAUSTION", "SHORT", "EXPANSION", ("OI_DROP", "NEG_CVD", "ACTIVE_RVOL"),
            )
        return None

    def _can_seed_early_ignition(self, st, feat, move_pct):
        return (
            5.0 <= move_pct < 25.0 and feat.rvol_15m >= 3.0
            and ((feat.oi_chg_15m or 0.0) > 1.5 or (feat.oi_chg_1h or 0.0) > 5.0)
            and (feat.perp_norm_delta_15m or 0.0) > 0
            and (feat.spot_cvd_status == "unavailable" if feat.spot_norm_delta_15m is None
                 else feat.spot_norm_delta_15m > 0)
            and self._cooldown_ok(st, "EARLY_IGNITION", feat.as_of_ms, 7_200_000)
        )

    def _start_pump_observation(self, st, feat):
        window = feat.closed_15m[-96:]
        trough = min(range(len(window)), key=lambda i: window[i].low)
        impulse = window[trough:]
        low = impulse[0].low
        start = impulse[0].ts_ms
        vwap = _anchored_vwap(_impulse_bars(feat, start), start)
        if low <= 0 or vwap is None or feat.price_last <= vwap:
            return None
        move_pct = (feat.price_last / low - 1.0) * 100.0
        early = self._can_seed_early_ignition(st, feat, move_pct)
        # An already extended move also seeded the legacy exhaustion episode.
        mature = (
            move_pct >= (18.0 if (feat.adv_24h or 0.0) >= 200_000_000 else 25.0)
            and (feat.rvol_15m >= 2.0 or (feat.oi_chg_4h or 0.0) >= 10.0)
        )
        if not (early or mature):
            return None
        st.observation_start_ms = impulse[0].ts_ms
        st.observation_poc = volume_profile_poc(feat.closed_1m, st.observation_start_ms)
        st.observation_base = low
        st.observation_high = max(item.high for item in impulse)
        st.observation_vwap = vwap
        if early:
            return self._emit_pump_observation(
                st, feat, "EARLY_IGNITION", "LONG", "NEUTRAL", ("EARLY_IGNITION", "RVOL_3X", "OI_RISE", "POS_CVD"),
            )
        return None

    @staticmethod
    def _reset_pump_observation(st: SymbolPumpDumpState) -> None:
        st.observation_start_ms = st.observation_poc = None
        st.observation_base = st.observation_high = st.observation_vwap = st.observation_exhaustion_high = None

    def _emit_pump_observation(
        self, st: SymbolPumpDumpState, feat: PumpDumpFeatures, kind: str,
        direction: str, previous: str, rules: tuple[str, ...],
    ) -> PumpDumpSignal:
        high = st.observation_high
        # Share the delivery cooldowns, but do not overwrite the current BSE geometry.
        context = replace(
            st, phase="EXPANSION", base_price=st.observation_base, impulse_high=high,
            imp_vwap=st.observation_vwap, imp_poc=st.observation_poc, bse_l1=None, local_hl_5m=None,
            drawdown_from_high_pct=(high - feat.price_last) / high * 100 if high else None,
        )
        return self._emit(context, feat, kind, direction, previous, len(rules), rules)

    def prune_stale_states(self, now_ms: int, ttl_ms: int = 12 * 3_600_000) -> list[str]:
        reset_symbols: list[str] = []
        for sym, st in self.states.items():
            if st.phase == "NEUTRAL":
                continue
            last_ts = max(st.last_bar_ts_ms, st.last_5m_bar_ts_ms)
            if last_ts <= 0 or now_ms - last_ts > ttl_ms:
                self.reset_phase(st)
                self._reset_pump_observation(st)
                reset_symbols.append(sym)
        return reset_symbols

    @staticmethod
    def seed_local_invalidation(st: SymbolPumpDumpState, closed_bars: Sequence[Candle], cfg: PumpDumpConfig) -> bool:
        return False

    @staticmethod
    def reset_phase(st: SymbolPumpDumpState) -> None:
        fresh = SymbolPumpDumpState(st.symbol)
        for name in (
            "phase", "base_price", "pump_start_ms", "range_high", "range_low",
            "impulse_high", "impulse_high_ts_ms", "bse_l1", "bse_l1_ts_ms",
            "bse_lh", "bse_lh_ts_ms", "bse_peak_basis", "last_protected_hl",
            "macro_invalidation", "local_invalidation", "local_invalidation_ts_ms",
            "local_hl_5m", "backside_short_plan", "continuation_long_plan",
            "pump_trade_plan", "cum_pv", "cum_v", "imp_vwap", "imp_poc",
            "dump_bars", "last_dump_signal_id", "peak_oi_coin", "tags",
            "impulse_origin_price", "impulse_low", "impulse_low_ts_ms", "dump_peak_volume",
            "oi_flushed", "oi_expanding", "oi_anchor_status",
            "drawdown_from_high_pct", "last_bse_reject_reason", "last_bse_reject_ts_ms",
        ):
            setattr(st, name, getattr(fresh, name))

    @staticmethod
    def _cooldown_ok(st: SymbolPumpDumpState, signal_type: str, now_ms: int, cooldown_ms: int) -> bool:
        return now_ms - st.cooldowns.get(signal_type, 0) >= cooldown_ms

    def _emit(
        self,
        st: SymbolPumpDumpState,
        feat: PumpDumpFeatures,
        signal_type: str,
        direction: str,
        prev_state: str,
        soft_score: int,
        rules: tuple[str, ...],
        *,
        entry_price: Optional[float] = None,
        sl_price: Optional[float] = None,
        tp1_price: Optional[float] = None,
        tp2_price: Optional[float] = None,
        rr_net: Optional[float] = None,
        plan: Optional[dict[str, Any]] = None,
    ) -> PumpDumpSignal:
        st.cooldowns[signal_type] = feat.as_of_ms
        st.recent_signal_ts.append(feat.as_of_ms)
        if len(st.recent_signal_ts) > 20:
            del st.recent_signal_ts[:-20]
        entry = entry_price if entry_price is not None and entry_price > 0 else feat.price_last
        base = st.base_price or entry
        pump_pct = ((st.impulse_high or entry) / base - 1.0) * 100.0 if base > 0 else 0.0
        vwap_dist = ((entry - st.imp_vwap) / st.imp_vwap * 100.0) if st.imp_vwap and st.imp_vwap > 0 else None
        if signal_type == "BSE_SHORT" and feat.last_closed_5m is not None:
            bar_close = feat.last_closed_5m.ts_ms + TIMEFRAME_MS["5m"]
        elif feat.last_closed_15m is not None:
            bar_close = feat.last_closed_15m.ts_ms + TIMEFRAME_MS["15m"]
        else:
            bar_close = feat.as_of_ms
        return PumpDumpSignal(
            signal_id=f"{feat.symbol}:{signal_type}:{feat.as_of_ms}",
            ts_ms=feat.as_of_ms,
            symbol=feat.symbol,
            signal_type=signal_type,
            direction=direction,
            prev_state=prev_state,
            phase=st.phase,
            config_hash=self.config.config_hash,
            soft_score=soft_score,
            price_last=feat.price_last,
            bid1=feat.bid1,
            ask1=feat.ask1,
            is_perp_only=feat.is_perp_only,
            pump_pct_from_base=pump_pct,
            vwap_dist_pct=vwap_dist,
            poc_dist_pct=(feat.price_last / st.imp_poc - 1) * 100 if st.imp_poc else None,
            mss_level=st.bse_l1,
            rvol_15m=feat.rvol_15m,
            vol_z_15m=feat.vol_z_15m,
            eff_ratio=feat.eff_ratio,
            upper_wick=feat.upper_wick,
            oi_coin=feat.oi_coin,
            oi_usd=feat.oi_usd,
            oi_chg_15m=feat.oi_chg_15m,
            oi_chg_1h=feat.oi_chg_1h,
            oi_chg_4h=feat.oi_chg_4h,
            funding_8h_norm=feat.funding_8h_norm,
            binance_funding_raw=feat.funding_raw,
            funding_source=feat.funding_source,
            cross_venue_funding_8h=feat.cross_venue_funding_8h,
            funding_venues_count=feat.funding_venues_count,
            funding_interval_h=feat.funding_interval_h,
            funding_window_tag=feat.funding_window_tag,
            perp_norm_delta_15m=feat.perp_norm_delta_15m,
            spot_norm_delta_15m=feat.spot_norm_delta_15m,
            spot_cvd_status=feat.spot_cvd_status,
            liq_short_5m_usd=feat.liq_short_5m_usd,
            liq_long_5m_usd=feat.liq_long_5m_usd,
            top_pos_ls_ratio=feat.top_pos_ls_ratio,
            global_acc_ls_ratio=feat.global_acc_ls_ratio,
            spread_bps=feat.spread_bps,
            obi_20=feat.obi_20,
            lvi_bid=feat.lvi_bid,
            rules_matched=rules,
            entry_price=entry,
            sl_price=sl_price,
            tp1_price=tp1_price,
            tp2_price=tp2_price,
            rr_net=rr_net,
            bar_close_ms=bar_close,
            oi_to_adv_24h=feat.oi_to_adv_24h,
            oi_adv_available=feat.oi_to_adv_24h is not None,
            observation_kind={"BSE_SHORT": "SHADOW_BSE_SHORT", "MARKET_DUMP_BREAKDOWN": "MARKET_DUMP"}.get(
                signal_type, signal_type,
            ),
            is_trade_entry=False,
            send_to_telegram=signal_type in SHADOW_SIGNAL_TYPES and plan is not None,
            local_hl_5m=st.local_hl_5m,
            backside_short_plan=plan if signal_type == "BSE_SHORT" else None,
            pump_trade_plan=plan,
            drawdown_from_high_pct=st.drawdown_from_high_pct,
        )


def outcome_window(ts_ms: int, horizon_ms: int, *, legacy: bool = False) -> tuple[int, int]:
    minute = TIMEFRAME_MS["1m"]
    start = (ts_ms + minute - 1) // minute * minute
    end = (ts_ms + horizon_ms) // minute * minute if legacy else start + horizon_ms
    return start, end


def pump_round_trip_cost_pct(spread_bps: float | None) -> float:
    return 0.001 + (spread_bps / 10_000 if spread_bps is not None else 0.0005)


class HorizonOutcome(NamedTuple):
    mfe_pct: float | None
    mae_pct: float | None
    ret_close_pct: float | None
    failure_tag: str
    net_ret_close_pct: float | None = None
    intrabar_exit_ambiguous: bool = False
    window_close_pct: float | None = None


def evaluate_outcome_horizon(
    *,
    direction: str,
    entry_price: float,
    candles_1m: Sequence[Candle],
    ts_ms: int,
    horizon_ms: int,
    sl_price: Optional[float] = None,
    tp1_price: Optional[float] = None,
    legacy_window: bool = False,
    require_entry: bool = False,
    be_after_1r: bool = False,
    reclaim_vwap: float | None = None,
    cost_pct: float | None = None,
) -> HorizonOutcome | None:
    """Require contiguous evidence through a decided exit or the whole horizon."""
    minute = TIMEFRAME_MS["1m"]
    start, end = outcome_window(ts_ms, horizon_ms, legacy=legacy_window)
    if entry_price <= 0 or direction not in {"LONG", "SHORT"} or start >= end:
        return None
    bars = {c.ts_ms: c for c in candles_1m if start <= c.ts_ms < end}
    window = []
    for stamp in range(start, end, minute):
        if stamp not in bars:
            break
        window.append(bars[stamp])
    if not window:
        return None
    complete = window[-1].ts_ms + minute == end
    long = direction == "LONG"
    entry_status = None
    entry_bar = None
    if require_entry and sl_price is not None and tp1_price is not None:
        for index, bar in enumerate(window):
            touched = bar.low <= entry_price <= bar.high
            stop = bar.low <= sl_price if long else bar.high >= sl_price
            target = bar.high >= tp1_price if long else bar.low <= tp1_price
            if touched:
                entry_bar = bar
                window = window[index:]
                if (stop or target) and bar.open != entry_price:
                    entry_status = "AMBIGUOUS_ENTRY_EXIT"
                break
            if target:
                entry_status = "MISSED_TP1_BEFORE_ENTRY"
                break
            if stop:
                entry_status = "MISSED_SL_BEFORE_ENTRY"
                break
        else:
            if not complete:
                return None
            entry_status = "NO_ENTRY_IN_WINDOW"
    if entry_status is not None:
        return HorizonOutcome(None, None, None, entry_status, intrabar_exit_ambiguous=entry_status == "AMBIGUOUS_ENTRY_EXIT")
    tag = "NO_LEVELS" if sl_price is None or tp1_price is None else "NO_EXIT_IN_WINDOW"
    exit_idx = len(window) - 1
    exit_px = window[-1].close
    initial_stop = sl_price if sl_price is not None else entry_price
    be_ambiguous = False
    if sl_price is not None and tp1_price is not None:
        be_trigger = entry_price - (sl_price - entry_price)
        for idx, bar in enumerate(window):
            open_past_sl = bar.open <= sl_price if long else bar.open >= sl_price
            open_past_tp1 = bar.open >= tp1_price if long else bar.open <= tp1_price
            if open_past_sl:
                tag = "SL_FIRST"
                exit_idx = idx
                exit_px = bar.open
                break
            if open_past_tp1:
                tag = "TP1_FIRST"
                exit_idx = idx
                exit_px = bar.open
                break
            stop = bar.low <= sl_price if long else bar.high >= sl_price
            target = bar.high >= tp1_price if long else bar.low <= tp1_price
            if stop and target:
                tag = "AMBIGUOUS_SL_TP1"
                exit_idx = idx
                exit_px = sl_price
            elif stop:
                tag = "SL_FIRST"
                exit_idx = idx
                exit_px = sl_price
            elif target:
                tag = "TP1_FIRST"
                exit_idx = idx
                exit_px = tp1_price
            elif (reclaim_vwap is not None and (bar.ts_ms + minute) % TIMEFRAME_MS["15m"] == 0
                  and bar.ts_ms + minute - TIMEFRAME_MS["15m"] >= window[0].ts_ms
                  and (bar.close < reclaim_vwap if long else bar.close > reclaim_vwap)):
                tag, exit_idx, exit_px = "VWAP_RECLAIM_EXIT", idx, bar.close
            else:
                if (be_after_1r and (bar.high >= be_trigger if long else bar.low <= be_trigger)
                        and (entry_bar is not bar or bar.open == entry_price)):
                    sl_price = entry_price
                    if bar.low <= entry_price if long else bar.high >= entry_price:
                        tag, exit_idx, exit_px = "BE_AFTER_1R", idx, entry_price
                        be_ambiguous = True
                        break
                continue
            break
        if be_after_1r and sl_price == entry_price and tag == "SL_FIRST":
            tag = "BE_AFTER_1R"
    if tag in {"NO_LEVELS", "NO_EXIT_IN_WINDOW"} and not complete:
        return None
    level_exit = tag in {"SL_FIRST", "AMBIGUOUS_SL_TP1", "TP1_FIRST", "BE_AFTER_1R"}
    partial_entry = entry_bar is not None and entry_bar.open != entry_price
    highs, lows = [entry_price], [entry_price]
    if partial_entry and (exit_idx > 0 or not level_exit):
        highs.append(entry_bar.close)
        lows.append(entry_bar.close)
    metric_bars = window[int(partial_entry):exit_idx + int(not level_exit)]
    highs.extend(c.high for c in metric_bars)
    lows.extend(c.low for c in metric_bars)
    ambiguous = be_ambiguous
    if be_ambiguous:
        # Moving the stop proves the trigger was reached even if the return path is unknown.
        trigger = entry_price - (initial_stop - entry_price)
        (highs if long else lows).append(trigger)
    if level_exit:
        bar = window[exit_idx]
        observed = (bar.open, exit_px) if not partial_entry or exit_idx else (exit_px,)
        highs.extend(observed)
        lows.extend(observed)
        ambiguous |= exit_px != bar.open and (bar.high > max(observed) or bar.low < min(observed))
    hi, lo = max(highs), min(lows)
    mfe = ((hi - entry_price) if long else (entry_price - lo)) / entry_price * 100
    mae = ((lo - entry_price) if long else (entry_price - hi)) / entry_price * 100
    ret = (exit_px - entry_price) / entry_price * (100 if long else -100)
    net = ret - cost_pct * 100 if cost_pct is not None else None
    return_scale = 100 if long else -100
    window_ret = (window[-1].close / entry_price - 1) * return_scale if complete else None
    return HorizonOutcome(mfe, mae, ret, tag, net, ambiguous, window_ret)
