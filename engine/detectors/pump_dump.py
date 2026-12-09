"""Deterministic pump dump detector."""

from __future__ import annotations
import hashlib
import json
import logging
import math
from dataclasses import asdict, dataclass, field, fields
from typing import Any, Optional, Sequence
import numpy as np
from core.math_utils import round_to_tick
from core.types import Candle, MarketSnapshot
from snapshot.store import TIMEFRAME_MS, LiquidationPoint


logger = logging.getLogger(__name__)


OUTCOME_HORIZONS = {"15m": 900_000, "1h": 3_600_000, "4h": 14_400_000, "24h": 86_400_000}


@dataclass(frozen=True, slots=True)
class PumpDumpConfig:
    """Calibratable thresholds for deterministic pump/dump phase detection."""

    bb_len: int = 20
    bb_mult: float = 2.0
    kc_len: int = 20
    kc_mult: float = 1.5
    atr_pct_len: int = 100
    atr_pct_max: float = 25.0
    min_comp_bars: int = 12
    vol_len: int = 48
    rvol_ignition: float = 4.0
    vol_z_ignition: float = 3.0
    rvol_climax: float = 7.5
    vol_z_climax: float = 3.8
    perp_norm_delta_min: float = 0.10
    oi_chg_4h_comp_pct: float = 12.0
    oi_chg_15m_ign_pct: float = 4.0
    oi_chg_15m_exhaust_pct: float = -3.0
    funding_8h_shakeout: float = -0.0008
    funding_8h_reload: float = -0.0010
    pre_funding_sec: int = 1800
    post_funding_sec: int = 900
    min_pump_pct: float = 25.0
    early_ignition_min_pct: float = 5.0
    early_ignition_max_pct: float = 25.0
    early_ignition_rvol_min: float = 3.0
    early_ignition_oi_15m_min: float = 1.5
    early_ignition_oi_1h_min: float = 5.0
    squeeze_warning_min_pct: float = 25.0
    squeeze_warning_funding_8h_max: float = -0.003
    pump_exhaustion_min_pct: float = 25.0
    pump_exhaustion_oi_15m_max: float = -0.5
    min_active_rvol: float = 1.5
    shakeout_min_pct: float = 8.0
    shakeout_max_pct: float = 22.0
    upper_wick_min: float = 0.45
    eff_max: float = 0.30
    swing_left: int = 3
    swing_right: int = 2
    spread_bps_warn: float = 25.0
    lvi_bid_warn: float = 0.35
    cooldown_compression_ms: int = 4 * 3600_000
    cooldown_ignition_ms: int = 2 * 3600_000
    cooldown_shakeout_ms: int = 3600_000
    cooldown_climax_ms: int = 1800_000
    cooldown_squeeze_ms: int = 1800_000
    cooldown_exhaustion_ms: int = 1800_000
    cooldown_dump_ms: int = 2 * 3600_000
    standalone_dump_pct: float = 8.0
    late_overextended_pct: float = 30.0
    tg_send_late_overextended_pump: bool = False
    market_dump_15m_pct: float = 3.5
    market_dump_1h_pct: float = 6.0
    market_dump_rvol_min: float = 2.5
    min_liquidation_turnover_fraction: float = 0.0001
    calculation_version: int = 6
    bleed_timeout_hours: float = 18.0

    def __post_init__(self) -> None:
        if not 12 <= self.bleed_timeout_hours <= 24:
            raise ValueError("bleed_timeout_hours must be between 12 and 24")

    @property
    def config_hash(self) -> str:
        payload = json.dumps(asdict(self), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True, slots=True)
class PumpDumpFeatures:
    symbol: str
    as_of_ms: int
    price_last: float
    bid1: Optional[float]
    ask1: Optional[float]
    is_perp_only: bool
    comp_count: int
    range_high: Optional[float]
    range_low: Optional[float]
    range_mid: Optional[float]
    rvol_15m: float
    vol_z_15m: float
    eff_ratio: float
    upper_wick: float
    oi_coin: Optional[float]
    oi_usd: Optional[float]
    oi_chg_15m: Optional[float]
    oi_chg_1h: Optional[float]
    oi_chg_4h: Optional[float]
    funding_raw: Optional[float]
    funding_8h_norm: Optional[float]
    funding_interval_h: float
    funding_window_tag: str
    sec_to_funding: Optional[int]
    perp_norm_delta_15m: Optional[float]
    spot_norm_delta_15m: Optional[float]
    liq_short_5m_usd: float
    liq_long_5m_usd: float
    top_pos_ls_ratio: Optional[float]
    global_acc_ls_ratio: Optional[float]
    spread_bps: Optional[float]
    obi_20: Optional[float]
    lvi_bid: Optional[float]
    last_closed_15m: Candle
    piv_low: Optional[float]
    piv_high: Optional[float]
    quote_volume_5m: Optional[float] = None
    compression_started_at_ms: Optional[int] = None
    impulse_24h: tuple[Candle, ...] = ()
    adv_24h: float | None = None
    oi_chg_24h: Optional[float] = None
    change_24h_pct: Optional[float] = None
    basis: Optional[float] = None
    btc_move_1h_pct: Optional[float] = None
    closed_4h_bars: tuple[Candle, ...] = ()
    closed_1h_bars: tuple[Candle, ...] = ()
    last_closed_5m: Candle | None = None
    closed_5m_bars: tuple[Candle, ...] = ()
    atr_5m: Optional[float] = None
    ema9_5m: Optional[float] = None
    rvol_5m: float = 1.0
    oi_chg_5m: Optional[float] = None
    near_overhead_res: bool = False
    tick_size: Optional[float] = None
    oi_to_adv_24h: Optional[float] = None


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
    funding_interval_h: float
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
    send_to_telegram: bool = True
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
    range_high: Optional[float] = None
    range_low: Optional[float] = None
    impulse_high: Optional[float] = None
    last_protected_hl: Optional[float] = None
    macro_invalidation: Optional[float] = None
    local_invalidation: Optional[float] = None
    local_invalidation_ts_ms: Optional[int] = None
    cum_pv: float = 0.0
    cum_v: float = 0.0
    imp_vwap: Optional[float] = None
    imp_poc: Optional[float] = None
    poc_bars: list[tuple[float, float, float]] = field(default_factory=list)
    last_bar_ts_ms: int = 0
    last_close: Optional[float] = None
    dump_low_price: Optional[float] = None
    dump_last_low_ts_ms: Optional[int] = None
    dump_peak_natr: Optional[float] = None
    peak_oi_coin: Optional[float] = None
    fuel_state: Optional[str] = None
    pump_character: Optional[str] = None
    tags: list[str] = field(default_factory=list)
    recent_signal_ts: list[int] = field(default_factory=list)
    had_expansion_or_dump_ts: Optional[int] = None
    climax_watch_high: Optional[float] = None
    last_basis: Optional[float] = None
    ignition_bars: int = 0
    ignition_vwap_streak: int = 0
    bleed_low_price: float | None = None
    bleed_last_low_ms: int | None = None
    dump_bars: int = 0
    last_dump_signal_id: Optional[str] = None
    last_climax_high: Optional[float] = None
    last_exhaustion_high: Optional[float] = None
    local_hl_5m: Optional[float] = None
    last_5m_bar_ts_ms: int = 0
    drawdown_from_high_pct: Optional[float] = None
    backside_short_plan: Optional[dict[str, Any]] = None
    continuation_long_plan: Optional[dict[str, Any]] = None
    pump_trade_plan: Optional[dict[str, Any]] = None
    compression_notified_start_ms: Optional[int] = None
    cooldowns: dict[str, int] = field(default_factory=dict)
    bid_depth_history: list[float] = field(default_factory=list)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SymbolPumpDumpState:
        allowed = {f.name for f in fields(cls)}
        return cls(**{k: v for k, v in raw.items() if k in allowed})

    @property
    def move_pct(self) -> Optional[float]:
        reference = self.impulse_high or self.last_close
        return (reference / self.base_price - 1) * 100 if reference and self.base_price else None


def _closed_bars(candles: Optional[Sequence[Candle]], tf_ms: int, as_of_ms: int) -> list[Candle]:
    if not candles:
        return []
    return [c for c in candles if c.ts_ms + tf_ms <= as_of_ms]


def _ema20(bars: tuple[Candle, ...]) -> float | None:
    if len(bars) < 20:
        return None
    ema = sum(bar.close for bar in bars[:20]) / 20
    for bar in bars[20:]:
        ema += (bar.close - ema) * (2 / 21)
    return ema


def _bleed_break(feat: PumpDumpFeatures, protected_low: float) -> str | None:
    bar = feat.last_closed_15m
    close_ms = bar.ts_ms + TIMEFRAME_MS["15m"]
    for tf, bars in (("4h", feat.closed_4h_bars), ("1h", feat.closed_1h_bars)):
        if bars and bar.ts_ms <= bars[-1].ts_ms + TIMEFRAME_MS[tf] <= close_ms and bars[-1].close < protected_low:
            return f"BLEED_{tf.upper()}_BREAK"
    return "BLEED_15M_BREAK" if bar.close < protected_low else None


def _compression_stats(bars: Sequence[Candle], cfg: PumpDumpConfig) -> tuple[int, Optional[float], Optional[float], Optional[float]]:
    n = len(bars)
    need = max(cfg.bb_len, cfg.kc_len, 15) + 5
    if n < need:
        return 0, None, None, None
    closes = np.array([b.close for b in bars], dtype=np.float64)
    highs = np.array([b.high for b in bars], dtype=np.float64)
    lows = np.array([b.low for b in bars], dtype=np.float64)
    prev_closes = np.roll(closes, 1)
    prev_closes[0] = closes[0]
    tr = np.maximum(highs - lows, np.maximum(np.abs(highs - prev_closes), np.abs(lows - prev_closes)))

    # Rolling ATR(14) / close for percentile rank
    atr14 = np.convolve(tr, np.ones(14) / 14.0, mode="full")[:n]
    natr_arr = np.where(closes > 0, atr14 / closes, 0.0)

    comp_count = 0
    start = max(cfg.bb_len, cfg.kc_len, 14)
    for idx in range(n - 1, start - 1, -1):
        bb_win = closes[idx - cfg.bb_len + 1: idx + 1]
        bb_mid = float(np.mean(bb_win))
        bb_std = float(np.std(bb_win))
        bb_upper = bb_mid + cfg.bb_mult * bb_std
        bb_lower = bb_mid - cfg.bb_mult * bb_std

        kc_mid = float(np.mean(closes[idx - cfg.kc_len + 1: idx + 1]))
        kc_atr = float(np.mean(tr[idx - cfg.kc_len + 1: idx + 1]))
        kc_upper = kc_mid + cfg.kc_mult * kc_atr
        kc_lower = kc_mid - cfg.kc_mult * kc_atr

        win_start = max(14, idx - cfg.atr_pct_len + 1)
        hist_natr = natr_arr[win_start: idx + 1]
        pct_rank = float(np.sum(hist_natr <= natr_arr[idx])) / max(1, len(hist_natr)) * 100.0
        is_sq = (bb_upper < kc_upper and bb_lower > kc_lower) or (pct_rank <= cfg.atr_pct_max)
        if not is_sq:
            break
        comp_count += 1
    if comp_count < cfg.min_comp_bars:
        return comp_count, None, None, None
    window = bars[-comp_count:]
    r_high = max(b.high for b in window)
    r_low = min(b.low for b in window)
    return comp_count, r_high, r_low, (r_high + r_low) / 2.0


def _rvol_and_z(bars: Sequence[Candle], vol_len: int) -> tuple[float, float]:
    if len(bars) < 10:
        return 1.0, 0.0
    qvols = [b.quote_volume if b.quote_volume is not None else b.volume * b.close for b in bars[-(vol_len + 1):]]
    if len(qvols) < 5:
        return 1.0, 0.0
    cur = max(0.0, float(qvols[-1]))
    hist = np.array([max(0.0, float(v)) for v in qvols[:-1]], dtype=np.float64)
    med = float(np.median(hist))
    rvol = cur / med if med > 0 else 1.0
    log_hist = np.log1p(hist)
    std = max(float(np.std(log_hist)), 1e-9)
    vol_z = (math.log1p(cur) - float(np.mean(log_hist))) / std
    return rvol, vol_z


def quantity_oi_deltas(
    samples: Sequence[tuple[int, float]], as_of_ms: int,
) -> tuple[Optional[float], Optional[float], Optional[float], Optional[float]]:
    points = [(ts, qty) for ts, qty in samples if ts <= as_of_ms and math.isfinite(qty) and qty > 0]
    if not points or as_of_ms - points[-1][0] > 300_000:
        return None, None, None, None
    latest_ts, latest_qty = points[-1]

    def change(lookback_ms: int) -> Optional[float]:
        target = latest_ts - lookback_ms
        for ts, qty in reversed(points):
            if ts <= target:
                return (latest_qty / qty - 1) * 100 if target - ts <= 300_000 else None
        return None

    return latest_qty, change(900_000), change(3_600_000), change(14_400_000)


def _oi_change_5m(samples: Sequence[tuple[int, float]], as_of_ms: int) -> Optional[float]:
    points = [(ts, qty) for ts, qty in samples if ts <= as_of_ms and math.isfinite(qty) and qty > 0]
    if not points or as_of_ms - points[-1][0] > 300_000:
        return None
    latest_ts, latest_qty = points[-1]
    target = latest_ts - 300_000
    for ts, qty in reversed(points):
        if ts <= target:
            return (latest_qty / qty - 1.0) * 100.0 if target - ts <= 300_000 else None
    return None


def _oi_change_24h(samples: Sequence[tuple[int, float]], as_of_ms: int) -> Optional[float]:
    points = [(ts, qty) for ts, qty in samples if ts <= as_of_ms and math.isfinite(qty) and qty > 0]
    if not points or as_of_ms - points[-1][0] > 300_000:
        return None
    latest_ts, latest_qty = points[-1]
    target = latest_ts - 86_400_000
    for ts, qty in reversed(points):
        if ts <= target:
            return (latest_qty / qty - 1) * 100 if target - ts <= 14_400_000 else None
    return None


def _norm_deltas(
    spot_flow: Sequence[tuple[int, float, float]], last_bar: Candle,
) -> tuple[Optional[float], Optional[float]]:
    start_ms = last_bar.ts_ms
    end_ms = start_ms + TIMEFRAME_MS["15m"]
    qvol = last_bar.quote_volume
    buy = last_bar.taker_buy_quote
    perp = 2 * buy / qvol - 1 if qvol and buy is not None and 0 <= buy <= qvol else None
    start = next((p for p in reversed(spot_flow) if start_ms - 60_000 <= p[0] <= start_ms), None)
    end = next((p for p in reversed(spot_flow) if end_ms - 60_000 <= p[0] <= end_ms), None)
    if start is None or end is None:
        return perp, None
    turnover = end[2] - start[2]
    return perp, (end[1] - start[1]) / turnover if turnover > 0 else None


def _confirmed_pivots(bars: Sequence[Candle], left: int, right: int) -> tuple[Optional[float], Optional[float]]:
    if len(bars) < left + right + 1:
        return None, None
    idx = len(bars) - 1 - right
    window = bars[idx - left: idx + right + 1]
    pivot = bars[idx]
    piv_low = pivot.low if pivot.low == min(b.low for b in window) else None
    piv_high = pivot.high if pivot.high == max(b.high for b in window) else None
    return piv_low, piv_high


def _latest_confirmed_swing_low(bars: Sequence[Candle], left: int, right: int) -> tuple[Optional[float], Optional[int]]:
    if len(bars) < left + right + 1:
        return None, None
    for idx in range(len(bars) - 1 - right, left - 1, -1):
        window = bars[idx - left: idx + right + 1]
        pivot = bars[idx]
        if pivot.low == min(b.low for b in window):
            return pivot.low, pivot.ts_ms + TIMEFRAME_MS["15m"]
    return None, None


def _atr5m(bars: Sequence[Candle], period: int = 14) -> Optional[float]:
    if len(bars) < 2:
        return None
    tail = bars[-(period + 1):]
    trs = [
        max(cur.high - cur.low, abs(cur.high - prev.close), abs(cur.low - prev.close))
        for prev, cur in zip(tail, tail[1:])
    ]
    return sum(trs) / len(trs) if trs else None


def _ema_bars(bars: Sequence[Candle], period: int) -> Optional[float]:
    if len(bars) < period:
        return None
    ema = sum(bar.close for bar in bars[:period]) / period
    alpha = 2.0 / (period + 1)
    for bar in bars[period:]:
        ema += (bar.close - ema) * alpha
    return ema


def _round_px(val: float, tick_size: Optional[float], mode: str = "nearest") -> float:
    if tick_size is not None and math.isfinite(tick_size) and tick_size > 0:
        return round_to_tick(val, tick_size, mode)
    return float(f"{val:.6g}")


def _plan_rr_metrics(
    entry: float, sl: float, tp1: float, tp2: float, *, sign: int, spread_bps: Optional[float],
) -> tuple[float, float, float]:
    spread_frac = max(0.0, float(spread_bps)) / 10_000.0 if spread_bps is not None else 0.0
    cost_pct = 0.0007 + 0.5 * spread_frac
    risk_frac = sign * (entry - sl) / entry + cost_pct
    rew1_frac = sign * (tp1 - entry) / entry - cost_pct
    rew2_frac = sign * (tp2 - entry) / entry - cost_pct
    rr_tp1 = rew1_frac / risk_frac if risk_frac > 0 else 0.0
    rr_tp2 = rew2_frac / risk_frac if risk_frac > 0 else 0.0
    return risk_frac, rr_tp1, rr_tp2


def _has_overhead_resistance(
    snapshot: MarketSnapshot, price: float, bars_1h: Sequence[Candle], bars_4h: Sequence[Candle],
) -> bool:
    if price <= 0:
        return False
    cap = price * 1.05
    for zone in getattr(snapshot, "zones", ()) or ():
        if not getattr(zone, "is_active", False) or getattr(zone, "side", None) != "resistance":
            continue
        tf = getattr(getattr(zone, "structure", None), "timeframe", None)
        if tf in {"1h", "4h", "1d", "1w"} and price < zone.low <= cap:
            return True
    for bars in (bars_4h, bars_1h):
        _, piv_hi = _confirmed_pivots(bars, 2, 2)
        if piv_hi is not None and price < piv_hi <= cap:
            return True
    return False


def _find_5m_swing_low(
    bars_5m: Sequence[Candle], base_price: Optional[float], impulse_high: Optional[float],
) -> Optional[float]:
    if not bars_5m:
        return None
    min_hl_floor = (
        base_price + 0.35 * (impulse_high - base_price)
        if base_price is not None and impulse_high is not None and impulse_high > base_price > 0
        else 0.0
    )
    high_cap = impulse_high if impulse_high is not None and impulse_high > 0 else float("inf")
    n = len(bars_5m)
    for wing in (2, 1):
        if n < 2 * wing + 1:
            continue
        for idx in range(n - 1 - wing, wing - 1, -1):
            piv = bars_5m[idx].low
            if not (min_hl_floor < piv < high_cap):
                continue
            left_ok = all(bars_5m[idx - k].low > piv for k in range(1, wing + 1))
            right_ok = all(bars_5m[idx + k].low > piv for k in range(1, wing + 1))
            if left_ok and right_ok:
                return piv
    if n >= 4:
        for span in (5, 4):
            cand = min(bar.low for bar in bars_5m[-span:])
            if min_hl_floor < cand < high_cap:
                return cand
    return None


def compute_backside_short_plan(
    *,
    impulse_high: float,
    bars_5m: Sequence[Candle],
    local_hl_5m: Optional[float],
    imp_vwap: Optional[float],
    imp_poc: Optional[float],
    base_price: Optional[float],
    atr_5m: Optional[float],
    price_now: float,
    spread_bps: Optional[float] = None,
    tick_size: Optional[float] = None,
    breakout_price: Optional[float] = None,
    as_of_ms: int = 0,
) -> Optional[dict[str, Any]]:
    """Build deterministic Backside Short plan on OTE retracement after 5m structural break."""
    if not bars_5m or impulse_high <= 0 or price_now <= 0:
        return None
    lows = [bar.low for bar in bars_5m[-3:] if bar.low > 0]
    if breakout_price is not None and breakout_price > 0:
        lows.append(breakout_price)
    if price_now > 0:
        lows.append(price_now)
    leg_low = min(lows) if lows else price_now
    leg_high = float(impulse_high)
    if leg_high <= leg_low:
        return None
    leg_span = leg_high - leg_low

    ote_low = leg_low + 0.618 * leg_span
    ote_high = leg_low + 0.705 * leg_span
    corr_low = leg_low + 0.50 * leg_span
    corr_high = leg_low + 0.786 * leg_span

    zone_low, zone_high = ote_low, ote_high
    for confluence in (local_hl_5m, imp_vwap):
        if confluence is not None and math.isfinite(confluence) and corr_low <= confluence <= corr_high:
            if confluence < zone_low:
                zone_low = confluence
            elif confluence > zone_high:
                zone_high = confluence

    if local_hl_5m is not None and math.isfinite(local_hl_5m) and ote_low <= local_hl_5m <= ote_high:
        entry_raw = local_hl_5m
    else:
        entry_raw = 0.5 * (zone_low + zone_high)

    zone_low_r = _round_px(zone_low, tick_size, "floor")
    zone_high_r = _round_px(zone_high, tick_size, "ceil")
    entry_r = _round_px(entry_raw, tick_size, "nearest")
    if zone_high_r < zone_low_r:
        zone_low_r, zone_high_r = zone_high_r, zone_low_r

    atr_buf = 0.3 * atr_5m if atr_5m is not None and math.isfinite(atr_5m) and atr_5m > 0 else 0.005 * leg_high
    sl_r = _round_px(leg_high + atr_buf, tick_size, "ceil")
    if sl_r <= entry_r:
        return None

    tp1_ceiling = min(entry_r, price_now)
    magnets = [
        lvl for lvl in (imp_vwap, imp_poc)
        if lvl is not None and math.isfinite(lvl)
        and 0 < lvl < tp1_ceiling
        and (entry_r - lvl) / entry_r >= 0.05
    ]
    tp1_raw = max(magnets) if magnets else entry_r * 0.92
    tp1_r = _round_px(tp1_raw, tick_size, "nearest")

    if base_price is not None and math.isfinite(base_price) and 0 < base_price < tp1_r * 0.97:
        tp2_raw = base_price
    else:
        ext_low = leg_low - 0.5 * leg_span
        if 0 < ext_low < tp1_r * 0.97:
            tp2_raw = ext_low
        elif base_price is not None and math.isfinite(base_price) and 0 < base_price < tp1_r:
            tp2_raw = base_price
        else:
            tp2_raw = tp1_r * 0.88
    tp2_r = _round_px(tp2_raw, tick_size, "nearest")
    if tp2_r <= 0:
        tp2_r = _round_px(tp1_r * 0.88, tick_size, "nearest")

    risk_frac, rr_tp1, rr_tp2 = _plan_rr_metrics(entry_r, sl_r, tp1_r, tp2_r, sign=-1, spread_bps=spread_bps)

    drawdown = (leg_high - price_now) / leg_high if leg_high > 0 else 0.0
    invalidation_reason: Optional[str] = None
    valid = True
    if tp1_r >= tp1_ceiling or tp2_r >= tp1_r:
        status = "INFO_TP1_PASSED"
        actionable = False
        valid = False
        invalidation_reason = "price_past_tp1"
    elif rr_tp1 < 1.5 or rr_tp2 < 2.0:
        status = "INFO_LOW_RR"
        actionable = False
        valid = False
        invalidation_reason = "low_rr"
    elif drawdown >= 0.25:
        status = "WAIT_PULLBACK_OTE"
        actionable = False
    else:
        status = "ACTIVE_OTE"
        actionable = True

    return {
        "plan_kind": "BACKSIDE_SHORT",
        "direction": "SHORT",
        "valid": valid,
        "leg_high": leg_high,
        "leg_low": leg_low,
        "local_hl_5m": local_hl_5m,
        "atr_5m": atr_5m,
        "entry_zone_low": zone_low_r if valid else None,
        "entry_zone_high": zone_high_r if valid else None,
        "entry_price": entry_r if valid else None,
        "sl_price": sl_r if valid else None,
        "tp1_price": tp1_r if valid else None,
        "tp2_price": tp2_r if valid else None,
        "risk_pct": round(risk_frac * 100.0, 2),
        "rr_tp1": round(rr_tp1, 2),
        "rr_tp2": round(rr_tp2, 2),
        "drawdown_from_high_pct": round(drawdown * 100.0, 2),
        "status": status,
        "actionable": actionable,
        "entry_retested": bool(valid and zone_low_r <= price_now <= zone_high_r),
        "invalidation_reason": invalidation_reason,
        "created_at_ms": as_of_ms,
    }


build_backside_short_plan = compute_backside_short_plan


def compute_continuation_long_plan(
    *,
    base_price: float,
    impulse_high: float,
    bars_5m: Sequence[Candle],
    ema9_5m: Optional[float],
    imp_vwap: Optional[float],
    atr_5m: Optional[float],
    spread_bps: Optional[float] = None,
    tick_size: Optional[float] = None,
    as_of_ms: int = 0,
) -> Optional[dict[str, Any]]:
    """Build Micro Pullback or TC Fibs OTE continuation LONG plan on a healthy 5m pullback."""
    if not bars_5m or impulse_high <= base_price or base_price <= 0:
        return None
    span = impulse_high - base_price
    start = max(0, len(bars_5m) - 24)
    peak_idx = max(range(start, len(bars_5m)), key=lambda i: bars_5m[i].high)
    pull_bars = bars_5m[peak_idx + 1:] if peak_idx + 1 < len(bars_5m) else bars_5m[peak_idx:]
    pull_low = min(b.low for b in pull_bars)
    retrace = (impulse_high - pull_low) / span if span > 0 else 0.0
    if not (0.12 <= retrace <= 0.85):
        return None
    bar_cur = bars_5m[-1]
    atr_buf = 0.25 * atr_5m if atr_5m is not None and math.isfinite(atr_5m) and atr_5m > 0 else 0.005 * impulse_high

    if retrace < 0.50:
        model_kind = "MICRO_PULLBACK"
        anchors = [lvl for lvl in (ema9_5m, imp_vwap) if lvl is not None and math.isfinite(lvl) and lvl > base_price]
        zone_low_raw = min([*anchors, bar_cur.low]) if anchors else bar_cur.low
        zone_high_raw = bar_cur.high
        entry_raw = bar_cur.high
        sl_raw = pull_low - atr_buf
        tp1_raw = impulse_high
        tp2_raw = impulse_high + 0.272 * span
    else:
        model_kind = "TC_FIBS_OTE"
        fib_618 = impulse_high - 0.618 * span
        fib_702 = impulse_high - 0.702 * span
        fib_786 = impulse_high - 0.786 * span
        zone_low_raw = fib_786
        zone_high_raw = fib_618
        if imp_vwap is not None and math.isfinite(imp_vwap) and fib_786 <= imp_vwap <= fib_618:
            entry_raw = imp_vwap
        else:
            entry_raw = fib_702
        sl_raw = base_price - atr_buf
        if retrace >= 0.74:
            tp1_raw = impulse_high
            tp2_raw = impulse_high + 0.272 * span
        elif retrace >= 0.66:
            tp1_raw = impulse_high + 0.272 * span
            tp2_raw = impulse_high + 0.424 * span
        else:
            tp1_raw = impulse_high + 0.424 * span
            tp2_raw = impulse_high + 0.618 * span

    entry_r = _round_px(entry_raw, tick_size, "nearest")
    zone_low_r = _round_px(zone_low_raw, tick_size, "floor")
    zone_high_r = _round_px(zone_high_raw, tick_size, "ceil")
    if zone_high_r < zone_low_r:
        zone_low_r, zone_high_r = zone_high_r, zone_low_r
    sl_r = _round_px(sl_raw, tick_size, "floor")
    tp1_r = _round_px(tp1_raw, tick_size, "nearest")
    tp2_r = _round_px(tp2_raw, tick_size, "nearest")
    if sl_r >= entry_r or sl_r <= 0 or tp1_r <= entry_r or tp2_r <= tp1_r:
        return None

    risk_frac, rr_tp1, rr_tp2 = _plan_rr_metrics(entry_r, sl_r, tp1_r, tp2_r, sign=1, spread_bps=spread_bps)
    status = "ACTIVE_CONTINUATION" if rr_tp2 >= 2.0 else "INFO_LOW_RR"
    return {
        "plan_kind": "CONTINUATION_LONG",
        "model_kind": model_kind,
        "direction": "LONG",
        "base_price": base_price,
        "impulse_high": impulse_high,
        "retrace_ratio": round(retrace, 3),
        "entry_zone_low": zone_low_r,
        "entry_zone_high": zone_high_r,
        "entry_price": entry_r,
        "sl_price": sl_r,
        "tp1_price": tp1_r,
        "tp2_price": tp2_r,
        "risk_pct": round(risk_frac * 100.0, 2),
        "rr_tp1": round(rr_tp1, 2),
        "rr_tp2": round(rr_tp2, 2),
        "status": status,
        "actionable": status == "ACTIVE_CONTINUATION",
        "invalidation_reason": None,
        "created_at_ms": as_of_ms,
    }


def _bar_notional(bar: Candle) -> float:
    quote = bar.quote_volume
    if quote is not None and bar.low * bar.volume <= quote <= bar.high * bar.volume:
        return quote
    return (bar.high + bar.low + bar.close) / 3 * bar.volume


def _impulse_poc(bars: Sequence[tuple[float, float, float]], bins_n: int = 24) -> Optional[float]:
    if not bars:
        return None
    lo = min(low for low, _, _ in bars)
    hi = max(high for _, high, _ in bars)
    if hi <= lo:
        return lo
    edges = np.linspace(lo, hi, bins_n + 1)
    buckets = np.zeros(bins_n)
    for low, high, volume in bars:
        if high <= low:
            idx = min(bins_n - 1, max(0, int(np.searchsorted(edges, low, side="right")) - 1))
            buckets[idx] += volume
        else:
            overlaps = np.maximum(0, np.minimum(edges[1:], high) - np.maximum(edges[:-1], low))
            buckets += volume * overlaps / (high - low)
    if not buckets.any():
        return None
    best = int(np.argmax(buckets))
    return float((edges[best] + edges[best + 1]) / 2)


def compute_pump_dump_features(
    snapshot: MarketSnapshot,
    spot_flow: Sequence[tuple[int, float, float]],
    liquidations: Sequence[LiquidationPoint],
    *,
    derivatives: Optional[dict[str, Any]] = None,
    oi_samples: Sequence[tuple[int, float]] = (),
    state: Optional[SymbolPumpDumpState] = None,
    cfg: PumpDumpConfig = PumpDumpConfig(),
    compression_stats: Optional[tuple[int, Optional[float], Optional[float], Optional[float]]] = None,
    oi_as_of_ms: int | None = None,
    light_5m: bool = False,
) -> Optional[PumpDumpFeatures]:
    as_of_ms = snapshot.as_of_ms
    bars_15m = _closed_bars(snapshot.candles_15m, TIMEFRAME_MS["15m"], as_of_ms)
    bars_1h = (
        () if light_5m and (state is None or state.phase not in {"NEUTRAL", "COMPRESSION", "IGNITION", "EXPANSION"})
        else _closed_bars(snapshot.candles_1h, TIMEFRAME_MS["1h"], as_of_ms)
    )
    if len(bars_15m) < 15 or snapshot.price is None or snapshot.price <= 0:
        return None

    last_15m = bars_15m[-1]
    if as_of_ms - last_15m.ts_ms >= 2 * TIMEFRAME_MS["15m"]:
        return None
    comp_source = bars_1h
    if light_5m:
        comp_count, r_high, r_low, r_mid = 0, None, None, None
    else:
        comp_count, r_high, r_low, r_mid = (
            compression_stats if compression_stats is not None else _compression_stats(comp_source, cfg)
        )
    rvol_15m, vol_z_15m = _rvol_and_z(bars_15m, cfg.vol_len)

    span = max(last_15m.high - last_15m.low, 1e-12)
    eff_ratio = abs(last_15m.close - last_15m.open) / span
    upper_wick = max(0.0, last_15m.high - max(last_15m.open, last_15m.close)) / span

    candle_close_ms = last_15m.ts_ms + TIMEFRAME_MS["15m"]
    oi_ref_ms = min(oi_as_of_ms, as_of_ms) if oi_as_of_ms is not None else candle_close_ms
    oi_coin, oi_15m, oi_1h, oi_4h = quantity_oi_deltas(oi_samples, oi_ref_ms)
    oi_5m = _oi_change_5m(oi_samples, as_of_ms)
    oi_24h = _oi_change_24h(oi_samples, oi_ref_ms)
    venue = (derivatives or {}).get("venues", {}).get("binanceusdm", {})
    mark_px, index_px = venue.get("mark_price"), venue.get("index_price")
    basis = ((float(mark_px) - float(index_px)) / float(index_px)
             if isinstance(mark_px, (int, float)) and isinstance(index_px, (int, float)) and index_px > 0 else None)
    need_overhead = (not light_5m) or (state is not None and state.phase in {"NEUTRAL", "COMPRESSION", "IGNITION", "EXPANSION"})
    bars_4h = tuple(_closed_bars(snapshot.candles_4h, TIMEFRAME_MS["4h"], as_of_ms)) if need_overhead else ()
    bars_96 = bars_15m[-96:]
    change_24h = ((bars_96[-1].close - bars_96[0].open) / bars_96[0].open * 100.0
                  if bars_96 and bars_96[0].open > 0 else None)
    bars_5m = _closed_bars(snapshot.candles_5m, TIMEFRAME_MS["5m"], as_of_ms)
    funding_ts = venue.get("funding_observed_at_ms")
    fresh_funding = (funding_ts is not None
                     and 0 <= as_of_ms - funding_ts <= venue.get("funding_max_age_ms", 300_000))
    interval_h = venue.get("funding_hours") if fresh_funding else None
    f_raw = venue.get("funding") if fresh_funding else None
    f_8h = f_raw * 8 / interval_h if f_raw is not None and interval_h else None
    next_funding_ms = venue.get("next_funding_ms") if fresh_funding else None
    sec_to_fund = None
    win_tag = "UNKNOWN"
    if interval_h and next_funding_ms:
        period_ms = round(interval_h * 3_600_000)
        if next_funding_ms - period_ms <= as_of_ms <= next_funding_ms + cfg.post_funding_sec * 1000:
            if as_of_ms >= next_funding_ms:
                win_tag = "POST_15M"
                sec_to_fund = (next_funding_ms + period_ms - as_of_ms) // 1000
            else:
                sec_to_fund = (next_funding_ms - as_of_ms) // 1000
                sec_since = (as_of_ms - (next_funding_ms - period_ms)) // 1000
                win_tag = ("PRE_30M" if sec_to_fund <= cfg.pre_funding_sec else
                           "POST_15M" if sec_since <= cfg.post_funding_sec else "NORMAL")
    perp_norm, spot_norm = _norm_deltas(spot_flow, last_15m)

    # Compare observed Binance liquidations and Binance turnover in the same closed window.
    end = last_15m.ts_ms + TIMEFRAME_MS["15m"]
    begin = end - TIMEFRAME_MS["5m"]
    minute = TIMEFRAME_MS["1m"]
    recent = {b.ts_ms: b.quote_volume for b in snapshot.candles_1m or () if begin <= b.ts_ms < end}
    volumes = [recent.get(ts) for ts in range(begin, end, minute)]
    quote_volume_5m = sum(volumes) if all(v is not None and v >= 0 for v in volumes) else None
    liq_short_5m = sum(p.notional_usd for p in liquidations
                       if p.venue == "binanceusdm" and begin <= p.ts_ms < end and p.side == "short")
    liq_long_5m = sum(p.notional_usd for p in liquidations
                      if p.venue == "binanceusdm" and begin <= p.ts_ms < end and p.side == "long")

    # L1 / L2 Orderbook
    bid1 = float(snapshot.bids[0][0]) if snapshot.bids else None
    ask1 = float(snapshot.asks[0][0]) if snapshot.asks else None
    spread_bps: Optional[float] = None
    obi_20: Optional[float] = None
    lvi_bid: Optional[float] = None
    if bid1 and ask1 and bid1 > 0 and ask1 >= bid1:
        mid = (bid1 + ask1) / 2.0
        spread_bps = (ask1 - bid1) / mid * 10_000.0
    if snapshot.bids and snapshot.asks:
        v_bid = sum(px * qty for px, qty in snapshot.bids[:20] if px > 0 and qty > 0)
        v_ask = sum(px * qty for px, qty in snapshot.asks[:20] if px > 0 and qty > 0)
        if v_bid + v_ask > 0:
            obi_20 = (v_bid - v_ask) / (v_bid + v_ask)
        if state is not None and v_bid > 0:
            if len(state.bid_depth_history) >= 12:
                med_bid = float(np.median(np.array(state.bid_depth_history, dtype=np.float64)))
                if med_bid > 0:
                    lvi_bid = v_bid / med_bid
            state.bid_depth_history.append(v_bid)
            if len(state.bid_depth_history) > 60:
                del state.bid_depth_history[:-60]

    piv_low, piv_high = (None, None) if light_5m else _confirmed_pivots(bars_15m, cfg.swing_left, cfg.swing_right)
    oi_usd = venue.get("oi_usd")
    if oi_usd is None and oi_coin is not None:
        ref_px = float(mark_px) if isinstance(mark_px, (int, float)) and mark_px > 0 else snapshot.price
        if ref_px is not None and math.isfinite(ref_px) and ref_px > 0:
            oi_usd = float(oi_coin) * float(ref_px)
    elif oi_coin is None:
        oi_usd = None
    adv_24h = snapshot.adv_24h
    if adv_24h is None or not math.isfinite(adv_24h) or adv_24h <= 0:
        cand_adv = (derivatives or {}).get("quote_volume_24h")
        if cand_adv is not None and math.isfinite(cand_adv) and cand_adv > 0:
            adv_24h = float(cand_adv)
        elif len(bars_15m) >= 48:
            sum_qv = sum(b.quote_volume for b in bars_15m[-96:] if b.quote_volume is not None and b.quote_volume > 0)
            if sum_qv > 0:
                adv_24h = float(sum_qv)
    oi_to_adv = (
        oi_usd / adv_24h
        if oi_usd is not None and adv_24h is not None and adv_24h > 0
        else None
    )
    return PumpDumpFeatures(
        symbol=snapshot.symbol,
        as_of_ms=as_of_ms,
        price_last=snapshot.price,
        bid1=bid1,
        ask1=ask1,
        is_perp_only=snapshot.has_spot_market is False,
        comp_count=comp_count,
        compression_started_at_ms=comp_source[-comp_count].ts_ms if 0 < comp_count <= len(comp_source) else None,
        range_high=r_high,
        range_low=r_low,
        range_mid=r_mid,
        rvol_15m=rvol_15m,
        vol_z_15m=vol_z_15m,
        eff_ratio=eff_ratio,
        upper_wick=upper_wick,
        oi_coin=oi_coin,
        oi_usd=oi_usd,
        oi_chg_15m=oi_15m,
        oi_chg_1h=oi_1h,
        oi_chg_4h=oi_4h,
        funding_raw=f_raw,
        funding_8h_norm=f_8h,
        funding_interval_h=interval_h or 0,
        funding_window_tag=win_tag,
        sec_to_funding=sec_to_fund,
        perp_norm_delta_15m=perp_norm,
        spot_norm_delta_15m=spot_norm,
        liq_short_5m_usd=liq_short_5m,
        liq_long_5m_usd=liq_long_5m,
        top_pos_ls_ratio=snapshot.top_ratio,
        global_acc_ls_ratio=snapshot.ls_global,
        spread_bps=spread_bps,
        obi_20=obi_20,
        lvi_bid=lvi_bid,
        last_closed_15m=last_15m,
        piv_low=piv_low,
        piv_high=piv_high,
        quote_volume_5m=quote_volume_5m,
        impulse_24h=tuple(bars_15m[-96:]), adv_24h=adv_24h,
        oi_chg_24h=oi_24h, change_24h_pct=change_24h, basis=basis,
        btc_move_1h_pct=(derivatives or {}).get("btc_move_1h_pct"),
        closed_4h_bars=bars_4h, closed_1h_bars=tuple(bars_1h),
        last_closed_5m=bars_5m[-1] if bars_5m else None,
        closed_5m_bars=tuple(bars_5m[-96:]),
        atr_5m=_atr5m(bars_5m),
        ema9_5m=_ema_bars(bars_5m[-30:], 9),
        rvol_5m=_rvol_and_z(bars_5m, min(48, len(bars_5m)))[0] if bars_5m else 1.0,
        oi_chg_5m=oi_5m,
        near_overhead_res=_has_overhead_resistance(snapshot, snapshot.price, bars_1h, bars_4h) if need_overhead else False,
        tick_size=snapshot.tick_size,
        oi_to_adv_24h=oi_to_adv,
    )


class PumpDumpEngine:
    """Per-symbol deterministic state machine emitting pump/squeeze/dump signals."""

    def __init__(self, config: PumpDumpConfig = PumpDumpConfig()) -> None:
        self.config = config
        self.states: dict[str, SymbolPumpDumpState] = {}

    def get_state(self, symbol: str) -> SymbolPumpDumpState:
        if symbol not in self.states:
            self.states[symbol] = SymbolPumpDumpState(symbol=symbol)
        return self.states[symbol]

    @staticmethod
    def _tighten_expansion_invalidation(st: SymbolPumpDumpState, bar: Candle, feat: PumpDumpFeatures) -> None:
        if st.phase != "EXPANSION" or st.base_price is None or st.base_price <= 0:
            return
        if st.last_protected_hl != st.base_price or len(feat.impulse_24h) < 4:
            return
        ref_high = max(bar.close, st.impulse_high or bar.close)
        if (ref_high - st.base_price) / st.base_price < 0.40:
            return
        cand_low = min(item.low for item in feat.impulse_24h[-4:])
        if st.base_price < cand_low < bar.close:
            st.last_protected_hl = cand_low
            st.local_invalidation = max(st.local_invalidation or 0.0, cand_low)
            st.local_invalidation_ts_ms = bar.ts_ms + TIMEFRAME_MS["15m"]

    def evaluate_state(
        self,
        st: SymbolPumpDumpState,
        snapshot: MarketSnapshot,
        spot_flow: Sequence[tuple[int, float, float]],
        liquidations: Sequence[LiquidationPoint],
        *,
        derivatives: Optional[dict[str, Any]] = None,
        oi_samples: Sequence[tuple[int, float]] = (),
        oi_as_of_ms: int | None = None,
    ) -> Optional[PumpDumpSignal]:
        """Thread-safe evaluation on an isolated SymbolPumpDumpState copy."""
        feat = compute_pump_dump_features(
            snapshot, spot_flow, liquidations, derivatives=derivatives, oi_samples=oi_samples, state=st, cfg=self.config,
            oi_as_of_ms=oi_as_of_ms,
        )
        return self._evaluate_features_on_state(st, snapshot.symbol, snapshot.as_of_ms, feat)

    def evaluate(
        self,
        snapshot: MarketSnapshot,
        spot_flow: Sequence[tuple[int, float, float]],
        liquidations: Sequence[LiquidationPoint],
        *,
        derivatives: Optional[dict[str, Any]] = None,
        oi_samples: Sequence[tuple[int, float]] = (),
        oi_as_of_ms: int | None = None,
    ) -> Optional[PumpDumpSignal]:
        st = self.get_state(snapshot.symbol)
        return self.evaluate_state(
            st, snapshot, spot_flow, liquidations,
            derivatives=derivatives, oi_samples=oi_samples, oi_as_of_ms=oi_as_of_ms,
        )

    def evaluate_5m_state(
        self,
        st: SymbolPumpDumpState,
        snapshot: MarketSnapshot,
        spot_flow: Sequence[tuple[int, float, float]],
        liquidations: Sequence[LiquidationPoint],
        *,
        derivatives: Optional[dict[str, Any]] = None,
        oi_samples: Sequence[tuple[int, float]] = (),
        oi_as_of_ms: int | None = None,
        breakout_price: Optional[float] = None,
    ) -> Optional[PumpDumpSignal]:
        """Thread-safe lightweight 5m evaluation on an isolated SymbolPumpDumpState copy."""
        if st.phase not in {"NEUTRAL", "COMPRESSION", "IGNITION", "EXPANSION", "PREP", "SHAKEOUT", "CLIMAX", "DUMP_START", "DUMP"}:
            return None
        feat = compute_pump_dump_features(
            snapshot, spot_flow, liquidations, derivatives=derivatives, oi_samples=oi_samples, state=st, cfg=self.config,
            oi_as_of_ms=oi_as_of_ms, light_5m=True,
        )
        if feat is None:
            return None
        return self._step_5m_features(st, feat, breakout_price=breakout_price, allow_trigger=True)

    def evaluate_5m(
        self,
        snapshot: MarketSnapshot,
        spot_flow: Sequence[tuple[int, float, float]],
        liquidations: Sequence[LiquidationPoint],
        *,
        derivatives: Optional[dict[str, Any]] = None,
        oi_samples: Sequence[tuple[int, float]] = (),
        oi_as_of_ms: int | None = None,
        breakout_price: Optional[float] = None,
    ) -> Optional[PumpDumpSignal]:
        """Evaluate closed 5m bars (and 1m BREAKOUT DOWN) for IGNITION -> CONTINUATION_LONG -> PREP -> DUMP_START."""
        st = self.get_state(snapshot.symbol)
        return self.evaluate_5m_state(
            st, snapshot, spot_flow, liquidations,
            derivatives=derivatives, oi_samples=oi_samples, oi_as_of_ms=oi_as_of_ms,
            breakout_price=breakout_price,
        )

    def _step_5m_features(
        self,
        st: SymbolPumpDumpState,
        feat: PumpDumpFeatures,
        *,
        breakout_price: Optional[float] = None,
        allow_trigger: bool = True,
    ) -> Optional[PumpDumpSignal]:
        bars_5m = feat.closed_5m_bars
        if not bars_5m:
            return None
        bar_5m = bars_5m[-1]
        is_new_5m = bar_5m.ts_ms > st.last_5m_bar_ts_ms
        if not is_new_5m and breakout_price is None:
            return None

        perp_5m_delta = (
            (2.0 * bar_5m.taker_buy_quote - bar_5m.quote_volume) / bar_5m.quote_volume
            if bar_5m.quote_volume and bar_5m.taker_buy_quote is not None and bar_5m.quote_volume > 0
            else None
        )

        if is_new_5m:
            st.last_5m_bar_ts_ms = bar_5m.ts_ms
            if st.phase in {"IGNITION", "EXPANSION", "PREP", "SHAKEOUT", "CLIMAX"}:
                if st.impulse_high is None or bar_5m.high > st.impulse_high:
                    st.impulse_high = bar_5m.high
                vol_5m = bar_5m.volume
                st.cum_pv += _bar_notional(bar_5m)
                st.cum_v += vol_5m
                if st.cum_v > 0:
                    st.imp_vwap = st.cum_pv / st.cum_v
                st.poc_bars.append((bar_5m.low, bar_5m.high, vol_5m))
                if len(st.poc_bars) > 360:
                    del st.poc_bars[:-360]
            short_plan = st.backside_short_plan
            if isinstance(short_plan, dict) and short_plan.get("status") not in {"INVALIDATED_SL", "MISSED_TP1"}:
                if short_plan.get("entry_zone_low") and short_plan.get("entry_zone_high"):
                    if bar_5m.high >= short_plan["entry_zone_low"] and bar_5m.low <= short_plan["entry_zone_high"]:
                        short_plan["entry_retested"] = True
                if short_plan.get("sl_price") and bar_5m.close > short_plan["sl_price"]:
                    short_plan["status"] = "INVALIDATED_SL"
                    short_plan["actionable"] = False
                    short_plan["invalidation_reason"] = "sl_reclaimed_5m"
                    if st.phase == "DUMP_START":
                        st.phase = "EXPANSION"
                        st.impulse_high = max(st.impulse_high or 0.0, bar_5m.high)
                        st.local_hl_5m = None
                        st.local_invalidation = st.macro_invalidation or st.base_price
                        st.tags = [tag for tag in st.tags if tag not in {"PREP", "DUMP_START"}]
                elif short_plan.get("tp1_price") and bar_5m.low <= short_plan["tp1_price"] and not short_plan.get("entry_retested"):
                    short_plan["status"] = "MISSED_TP1"
                    short_plan["actionable"] = False
                    short_plan["invalidation_reason"] = "tp1_without_retest"
            long_plan = st.continuation_long_plan
            if isinstance(long_plan, dict) and long_plan.get("status") not in {"INVALIDATED_SL", "COMPLETED"}:
                if long_plan.get("sl_price") and bar_5m.close < long_plan["sl_price"]:
                    long_plan["status"] = "INVALIDATED_SL"
                    long_plan["actionable"] = False
                    long_plan["invalidation_reason"] = "sl_broken_5m"
                elif long_plan.get("tp2_price") and bar_5m.high >= long_plan["tp2_price"]:
                    long_plan["status"] = "COMPLETED"
                    long_plan["actionable"] = False

        if st.phase in {"NEUTRAL", "COMPRESSION"} and is_new_5m and breakout_price is None:
            look = bars_5m[-6:]
            base_cand = st.range_low or min(b.low for b in look)
            move_frac = (bar_5m.close - base_cand) / base_cand if base_cand > 0 else 0.0
            atr_jump = feat.atr_5m is not None and feat.atr_5m > 0 and (bar_5m.close - bar_5m.open) >= 3.0 * feat.atr_5m
            rvol_ok = max(feat.rvol_5m, feat.rvol_15m) >= 5.0
            oi_rise = (feat.oi_chg_5m is not None and feat.oi_chg_5m > 0.0) or (feat.oi_chg_15m is not None and feat.oi_chg_15m > 0.0)
            spot_ok = feat.spot_norm_delta_15m is None or feat.spot_norm_delta_15m > 0.0
            delta_pos = ((perp_5m_delta is not None and perp_5m_delta > 0.10) or (feat.perp_norm_delta_15m is not None and feat.perp_norm_delta_15m > 0.10)) and spot_ok
            if bar_5m.close > bar_5m.open and (move_frac >= 0.08 or atr_jump) and rvol_ok and oi_rise and delta_pos:
                prev_state = st.phase
                leg_bars = [b for b in bars_5m[-12:] if b.low >= base_cand * 0.995] or [bar_5m]
                st.phase = "IGNITION"
                st.pump_character = "STRUCTURAL_PUMP"
                st.base_price = base_cand
                st.impulse_high = max(b.high for b in leg_bars)
                st.macro_invalidation = st.range_low or base_cand
                st.last_protected_hl = base_cand
                st.local_invalidation = base_cand
                st.local_invalidation_ts_ms = bar_5m.ts_ms + TIMEFRAME_MS["5m"]
                st.cum_pv = sum(_bar_notional(b) for b in leg_bars)
                st.cum_v = sum(b.volume for b in leg_bars)
                st.imp_vwap = st.cum_pv / st.cum_v if st.cum_v > 0 else bar_5m.close
                st.poc_bars = [(b.low, b.high, b.volume) for b in leg_bars]
                st.imp_poc = _impulse_poc(st.poc_bars)
                st.peak_oi_coin = feat.oi_coin
                st.had_expansion_or_dump_ts = feat.as_of_ms
                st.ignition_bars = 1
                st.tags = [t for t in st.tags if t not in {"NEAR_OVERHEAD_RES", "PREP", "DUMP_START"}]
                if "STRUCTURAL_PUMP" not in st.tags:
                    st.tags.append("STRUCTURAL_PUMP")
                if feat.near_overhead_res:
                    st.tags.append("NEAR_OVERHEAD_RES")
                if allow_trigger and self._cooldown_ok(st, "IGNITION", feat.as_of_ms, self.config.cooldown_ignition_ms):
                    rules = ["IGNITION_5M", "RVOL_5X", "OI_RISE", "POS_CVD"]
                    if feat.near_overhead_res:
                        rules.append("NEAR_OVERHEAD_RES")
                    return self._emit(st, feat, "IGNITION", "LONG", prev_state, len(rules), tuple(rules))
            return None

        if st.phase not in {"IGNITION", "EXPANSION", "PREP", "SHAKEOUT", "CLIMAX"}:
            return None

        prev_state = st.phase
        base = st.base_price or feat.range_mid or bar_5m.close
        pump_pct = ((st.impulse_high or bar_5m.close) - base) / base * 100.0 if base > 0 else 0.0
        ref_px = breakout_price if breakout_price is not None and breakout_price > 0 else bar_5m.close
        rvol_5m = feat.rvol_5m or _rvol_and_z(bars_5m, min(48, len(bars_5m)))[0]
        red_5m_spike = bar_5m.close < bar_5m.open and rvol_5m >= 2.0
        lost_ema_or_vwap = (feat.ema9_5m is not None and bar_5m.close < feat.ema9_5m) or (st.imp_vwap is not None and bar_5m.close < st.imp_vwap)
        funding_turning = feat.funding_8h_norm is not None and feat.funding_8h_norm >= -0.0001
        overheated = (
            "UNSUPPORTED_PUMP" in st.tags
            or st.pump_character == "UNSUPPORTED_PUMP"
            or "LATE_OI_MEATGRINDER" in st.tags
            or red_5m_spike
            or lost_ema_or_vwap
            or funding_turning
        )
        if st.phase in {"IGNITION", "EXPANSION"} and pump_pct >= 30.0 and overheated:
            st.phase = "PREP"
            if "PREP" not in st.tags:
                st.tags.append("PREP")
            if isinstance(st.continuation_long_plan, dict):
                st.continuation_long_plan["actionable"] = False

        prev_hl = st.local_hl_5m
        if prev_hl is None and len(bars_5m) >= 5:
            prev_hl = _find_5m_swing_low(bars_5m[:-1], st.base_price, st.impulse_high)
            if prev_hl is not None:
                st.local_hl_5m = prev_hl
                st.local_invalidation = prev_hl
                st.local_invalidation_ts_ms = bars_5m[-2].ts_ms + TIMEFRAME_MS["5m"]

        delta_neg = (
            (perp_5m_delta is not None and perp_5m_delta < 0.0)
            or (feat.perp_norm_delta_15m is not None and feat.perp_norm_delta_15m < 0.0)
            or (feat.spot_norm_delta_15m is not None and feat.spot_norm_delta_15m < 0.0)
        )
        oi_drop = (
            (feat.oi_chg_5m is not None and feat.oi_chg_5m <= 0.0)
            or (feat.oi_chg_15m is not None and feat.oi_chg_15m <= 0.0)
            or (feat.oi_chg_1h is not None and feat.oi_chg_1h < 0.0)
        )
        drawdown = (
            (st.impulse_high - ref_px) / st.impulse_high
            if st.impulse_high is not None and st.impulse_high > 0
            else 0.0
        )

        hl_broken = prev_hl is not None and ref_px < prev_hl
        if hl_broken and (delta_neg or oi_drop):
            if st.poc_bars:
                st.imp_poc = _impulse_poc(st.poc_bars)
            plan = compute_backside_short_plan(
                impulse_high=st.impulse_high or bar_5m.high,
                bars_5m=bars_5m,
                local_hl_5m=prev_hl,
                imp_vwap=st.imp_vwap,
                imp_poc=st.imp_poc,
                base_price=st.base_price,
                atr_5m=feat.atr_5m,
                price_now=ref_px,
                spread_bps=feat.spread_bps,
                tick_size=feat.tick_size,
                breakout_price=breakout_price,
                as_of_ms=feat.as_of_ms,
            )
            st.backside_short_plan = plan
            plan_valid = isinstance(plan, dict) and bool(plan.get("valid", True)) and bool(plan.get("actionable"))
            if plan_valid:
                st.pump_trade_plan = plan
            elif isinstance(st.pump_trade_plan, dict) and st.pump_trade_plan.get("plan_kind") == "BACKSIDE_SHORT":
                st.pump_trade_plan = None
            st.had_expansion_or_dump_ts = feat.as_of_ms
            st.dump_bars = 0
            if drawdown >= 0.25:
                st.phase = "DUMP"
            else:
                st.phase = "DUMP_START"
                if "DUMP_START" not in st.tags:
                    st.tags.append("DUMP_START")
            plan_publishable = isinstance(plan, dict) and bool(plan.get("valid", True))
            if plan_publishable and allow_trigger and self._cooldown_ok(st, "DUMP_START", feat.as_of_ms, self.config.cooldown_exhaustion_ms):
                rules = ["BREAK_5M_HL", "NEG_DELTA" if delta_neg else "OI_DROP"]
                if breakout_price is not None:
                    rules.append("MINUTE_BREAKOUT_TRIGGER")
                if drawdown >= 0.25:
                    rules.append("WAIT_PULLBACK_OTE")
                sig = self._emit(st, feat, "DUMP_START", "SHORT", prev_state, len(rules), tuple(rules))
                st.last_dump_signal_id = sig.signal_id
                return sig
            return None

        if drawdown >= 0.25 and st.phase in {"IGNITION", "EXPANSION", "PREP"}:
            if st.impulse_high:
                if st.poc_bars:
                    st.imp_poc = _impulse_poc(st.poc_bars)
                plan = compute_backside_short_plan(
                    impulse_high=st.impulse_high,
                    bars_5m=bars_5m,
                    local_hl_5m=prev_hl or st.local_invalidation,
                    imp_vwap=st.imp_vwap,
                    imp_poc=st.imp_poc,
                    base_price=st.base_price,
                    atr_5m=feat.atr_5m,
                    price_now=ref_px,
                    spread_bps=feat.spread_bps,
                    tick_size=feat.tick_size,
                    breakout_price=breakout_price,
                    as_of_ms=feat.as_of_ms,
                )
                st.backside_short_plan = plan
                if isinstance(plan, dict) and plan.get("valid", True) and plan.get("actionable"):
                    st.pump_trade_plan = plan
                elif isinstance(st.pump_trade_plan, dict) and st.pump_trade_plan.get("plan_kind") == "BACKSIDE_SHORT":
                    st.pump_trade_plan = None
            st.phase = "DUMP"
            st.had_expansion_or_dump_ts = feat.as_of_ms
            st.dump_bars = 0
            return None

        if st.phase in {"IGNITION", "EXPANSION"} and is_new_5m and st.base_price and st.impulse_high and st.impulse_high > st.base_price > 0:
            imp_vols = [_bar_notional(b) for b in bars_5m[-16:] if b.close > b.open and b.low >= st.base_price * 0.99]
            avg_imp_vol = sum(imp_vols) / len(imp_vols) if imp_vols else 0.0
            red_recent = [b for b in bars_5m[-3:] if b.close < b.open]
            vol_contracted = bool(red_recent) and avg_imp_vol > 0 and all(_bar_notional(b) < avg_imp_vol for b in red_recent)
            oi_held = (feat.oi_chg_5m is None or feat.oi_chg_5m >= -0.5) and (feat.oi_chg_15m is None or feat.oi_chg_15m >= -1.0)
            wicks = sum(1 for b in bars_5m[-3:] if b.high > b.low and (b.high - max(b.open, b.close)) / (b.high - b.low) >= 0.45)
            lost_vwap_hv = st.imp_vwap is not None and bar_5m.close < st.imp_vwap and rvol_5m >= 2.0
            is_pullback = bar_5m.close < st.impulse_high and min(b.low for b in bars_5m[-3:]) < st.impulse_high * 0.99
            if is_pullback and vol_contracted and oi_held and wicks < 2 and not lost_vwap_hv:
                cont = compute_continuation_long_plan(
                    base_price=st.base_price,
                    impulse_high=st.impulse_high,
                    bars_5m=bars_5m,
                    ema9_5m=feat.ema9_5m,
                    imp_vwap=st.imp_vwap,
                    atr_5m=feat.atr_5m,
                    spread_bps=feat.spread_bps,
                    tick_size=feat.tick_size,
                    as_of_ms=feat.as_of_ms,
                )
                if cont is not None and cont.get("actionable") and not str(cont.get("status") or "").startswith("INFO"):
                    ote_turn = True
                    if cont["model_kind"] == "TC_FIBS_OTE":
                        cvd_pos = (perp_5m_delta is not None and perp_5m_delta > 0.0) or (feat.perp_norm_delta_15m is not None and feat.perp_norm_delta_15m > 0.0)
                        oi_ok = (feat.oi_chg_5m is None or feat.oi_chg_5m >= 0.0) or (feat.oi_chg_15m is None or feat.oi_chg_15m >= 0.0)
                        ote_turn = cvd_pos and oi_ok
                    if ote_turn:
                        st.continuation_long_plan = cont
                        st.pump_trade_plan = cont
                        if st.phase == "IGNITION":
                            st.phase = "EXPANSION"
                        if allow_trigger and self._cooldown_ok(st, "CONTINUATION_LONG", feat.as_of_ms, self.config.cooldown_shakeout_ms):
                            rules = ["CONTINUATION_LONG", cont["model_kind"], "HEALTHY_PULLBACK"]
                            if feat.near_overhead_res:
                                rules.append("NEAR_OVERHEAD_RES")
                            return self._emit(st, feat, "CONTINUATION_LONG", "LONG", prev_state, len(rules), tuple(rules))

        new_hl = _find_5m_swing_low(bars_5m, st.base_price, st.impulse_high)
        if new_hl is not None and new_hl < bar_5m.close and (st.local_hl_5m is None or new_hl > st.local_hl_5m):
            st.local_hl_5m = new_hl
            st.local_invalidation = new_hl
            st.local_invalidation_ts_ms = bar_5m.ts_ms + TIMEFRAME_MS["5m"]
        return None

    def evaluate_features(
        self, symbol: str, as_of_ms: int, feat: Optional[PumpDumpFeatures],
    ) -> Optional[PumpDumpSignal]:
        """Advance one symbol using features observed at the given decision time."""
        return self._evaluate_features_on_state(self.get_state(symbol), symbol, as_of_ms, feat)

    def _evaluate_features_on_state(
        self, st: SymbolPumpDumpState, symbol: str, as_of_ms: int, feat: Optional[PumpDumpFeatures],
    ) -> Optional[PumpDumpSignal]:
        cfg = self.config
        if feat is None:
            if as_of_ms - st.last_bar_ts_ms >= 2 * TIMEFRAME_MS["15m"]:
                self.reset_phase(st)
            return None
        if feat.symbol != symbol or feat.as_of_ms != as_of_ms:
            raise ValueError("Несовпадение символа или времени признаков Pump/Dump")

        bar = feat.last_closed_15m
        is_new_bar = bar.ts_ms > st.last_bar_ts_ms
        prior_impulse_high = None
        if is_new_bar:
            if (st.last_bar_ts_ms and bar.ts_ms - st.last_bar_ts_ms > TIMEFRAME_MS["15m"]
                    and (not st.last_5m_bar_ts_ms or bar.ts_ms - st.last_5m_bar_ts_ms > TIMEFRAME_MS["15m"])):
                self.reset_phase(st)
            prior_impulse_high = st.impulse_high
            st.last_bar_ts_ms = bar.ts_ms
            st.last_close = bar.close
            if st.phase in {"IGNITION", "EXPANSION", "SHAKEOUT", "CLIMAX"}:
                if st.last_5m_bar_ts_ms < bar.ts_ms:
                    volume = bar.volume
                    st.cum_pv += _bar_notional(bar)
                    st.cum_v += volume
                    if st.cum_v > 0:
                        st.imp_vwap = st.cum_pv / st.cum_v
                    st.poc_bars.append((bar.low, bar.high, volume))
                    if len(st.poc_bars) > 120:
                        del st.poc_bars[:-120]
                    st.imp_poc = _impulse_poc(st.poc_bars)
                if st.macro_invalidation is None:
                    st.macro_invalidation = st.range_low or st.base_price or st.last_protected_hl
                if (feat.piv_low is not None and feat.piv_low > (st.last_protected_hl or 0)
                        and feat.piv_low < bar.close):
                    st.last_protected_hl = feat.piv_low
                if st.phase == "EXPANSION":
                    piv = feat.piv_low
                    piv_ts = bar.ts_ms + TIMEFRAME_MS["15m"]
                    if piv is None and st.local_invalidation is None and feat.impulse_24h:
                        piv, piv_ts = _latest_confirmed_swing_low(feat.impulse_24h, cfg.swing_left, cfg.swing_right)
                    macro_floor = st.macro_invalidation or st.range_low or st.base_price or 0.0
                    if piv is not None and piv > 0:
                        noise_buf = max(0.002 * piv, 0.25 * max(0.0, bar.high - bar.low))
                        cand_local = piv - noise_buf
                        if (cand_local >= macro_floor and cand_local < bar.close
                                and (st.local_invalidation is None or cand_local > st.local_invalidation)):
                            st.local_invalidation = cand_local
                            st.local_invalidation_ts_ms = piv_ts
                    if st.local_invalidation is None and macro_floor > 0:
                        st.local_invalidation = macro_floor
                        st.local_invalidation_ts_ms = bar.ts_ms + TIMEFRAME_MS["15m"]
                    self._tighten_expansion_invalidation(st, bar, feat)
                if st.impulse_high is None or bar.high > st.impulse_high:
                    st.impulse_high = bar.high
                if st.phase == "IGNITION":
                    st.ignition_bars += 1
                    st.ignition_vwap_streak = (
                        st.ignition_vwap_streak + 1 if st.imp_vwap is not None and bar.close > st.imp_vwap else 0
                    )
            elif st.phase in {"DUMP", "DUMP_START"}:
                st.dump_bars += 1
                if st.dump_low_price is None or bar.low <= st.dump_low_price:
                    st.dump_low_price = bar.low
                    st.dump_last_low_ts_ms = bar.ts_ms
                bar_natr = (bar.high - bar.low) / bar.close * 100.0 if bar.close > 0 else 0.0
                if st.dump_peak_natr is None or bar_natr > st.dump_peak_natr:
                    st.dump_peak_natr = bar_natr

        if not is_new_bar:
            return None

        prev_state = st.phase
        base = st.base_price or feat.range_mid or bar.close
        min_pump_pct = 18.0 if (feat.adv_24h or 0) >= 200_000_000 else cfg.min_pump_pct
        pump_pct = ((st.impulse_high or bar.close) - base) / base * 100.0 if base > 0 else 0.0
        st.recent_signal_ts = [ts for ts in st.recent_signal_ts if feat.as_of_ms - ts <= 86_400_000]
        if st.phase in {"IGNITION", "EXPANSION", "PREP", "SHAKEOUT", "CLIMAX", "DUMP_START", "DUMP"} and feat.oi_coin:
            st.peak_oi_coin = max(st.peak_oi_coin or 0.0, feat.oi_coin)
        if st.phase in {"EXPANSION", "PREP", "DUMP_START", "DUMP"}:
            st.had_expansion_or_dump_ts = feat.as_of_ms

        oi_held = (
            (feat.oi_chg_15m is not None and feat.oi_chg_15m >= -1.0)
            or (feat.oi_chg_1h is not None and feat.oi_chg_1h >= 0.0)
        )
        squeeze_fuel = (
            feat.funding_8h_norm is not None
            and feat.funding_8h_norm <= -0.0005
            and oi_held
            and (feat.oi_to_adv_24h is None or feat.oi_to_adv_24h >= 0.05)
        )
        fuel_exhausted = (
            feat.funding_8h_norm is not None
            and (abs(feat.funding_8h_norm) <= 0.0001 or feat.funding_8h_norm > 0.0005)
            and (feat.oi_chg_15m is not None and feat.oi_chg_15m < 0.0)
            and ((feat.spot_norm_delta_15m or 0.0) < 0.0 or (feat.perp_norm_delta_15m or 0.0) < 0.0)
        )
        st.fuel_state = (
            "SQUEEZE_FUEL_ACTIVE" if squeeze_fuel else
            "FUEL_EXHAUSTED" if fuel_exhausted else None
        )
        late_meatgrinder = (
            feat.change_24h_pct is not None and feat.change_24h_pct >= 20.0
            and feat.oi_chg_24h is not None and feat.oi_chg_24h >= 50.0
        )
        re_ignition_watch = (
            st.had_expansion_or_dump_ts is not None
            and feat.as_of_ms - st.had_expansion_or_dump_ts <= 14 * 86_400_000
            and st.phase in {"NEUTRAL", "COMPRESSION", "SHAKEOUT", "DUMP_START", "DUMP"}
            and (feat.oi_chg_4h or 0.0) > 5.0
            and feat.funding_8h_norm is not None and feat.funding_8h_norm < -0.0002
            and (st.last_protected_hl is None or bar.close >= st.last_protected_hl)
        )
        tags: list[str] = []
        if st.fuel_state:
            tags.append(st.fuel_state)
        if late_meatgrinder:
            tags.append("LATE_OI_MEATGRINDER")
        if re_ignition_watch:
            tags.append("RE_IGNITION_WATCH")
        if st.pump_character:
            tags.append(st.pump_character)
        if st.phase == "CLIMAX":
            tags.append("CLIMAX_SHORT_WATCH")
        if st.phase in {"PREP", "DUMP_START"}:
            tags.append(st.phase)
        if feat.near_overhead_res:
            tags.append("NEAR_OVERHEAD_RES")
        if st.phase == "POST_PUMP_BLEED":
            tags.append("POST_PUMP_BLEED")
        st.tags = tags
        prior_basis = st.last_basis
        if feat.basis is not None:
            st.last_basis = feat.basis

        sig_5m = self._step_5m_features(st, feat, allow_trigger=True)
        if sig_5m is not None:
            return sig_5m

        if st.phase == "POST_PUMP_BLEED":
            close_ms = bar.ts_ms + TIMEFRAME_MS["15m"]
            if st.bleed_low_price is None or bar.low < st.bleed_low_price:
                st.bleed_low_price, st.bleed_last_low_ms = bar.low, close_ms
            oi_stabilized = feat.oi_chg_15m >= -1 if feat.oi_chg_15m is not None else oi_held
            recovery_levels = (st.imp_vwap, _ema20(feat.closed_4h_bars))
            recovered = oi_stabilized and any(
                level is not None and bar.close > level for level in recovery_levels
            )
            timed_out = (
                st.bleed_last_low_ms is not None
                and close_ms - st.bleed_last_low_ms >= cfg.bleed_timeout_hours * TIMEFRAME_MS["1h"]
                and feat.comp_count >= cfg.min_comp_bars
            )
            if recovered or timed_out:
                self.reset_phase(st)
            return None

        invalidated_compression = False
        if st.phase == "COMPRESSION":
            broke_up = st.range_high is not None and bar.close > st.range_high
            down_break = (
                (st.range_low is not None and bar.close < st.range_low)
                or (st.base_price is not None and st.base_price > 0 and (st.base_price - bar.close) / st.base_price >= 0.025)
                or (bar.open > 0 and (bar.open - bar.close) / bar.open >= 0.025)
            )
            if not broke_up and (feat.comp_count < cfg.min_comp_bars or down_break):
                self.reset_phase(st)
                invalidated_compression = True

        if st.phase in {"NEUTRAL", "COMPRESSION"} and feat.impulse_24h:
            window = feat.impulse_24h
            trough_index = min(range(len(window)), key=lambda i: window[i].low)
            impulse = window[trough_index:]
            low = impulse[0].low
            volume = sum(item.volume for item in impulse)
            notional = sum(_bar_notional(item) for item in impulse)
            move_pct = ((feat.price_last / low - 1.0) * 100.0) if low > 0 else 0.0
            oi_supported = (
                (feat.oi_chg_15m is not None and feat.oi_chg_15m > cfg.early_ignition_oi_15m_min)
                or (feat.oi_chg_1h is not None and feat.oi_chg_1h > cfg.early_ignition_oi_1h_min)
            )
            cvd_supported = (
                (feat.perp_norm_delta_15m or 0.0) > 0
                and (feat.spot_norm_delta_15m is None or feat.spot_norm_delta_15m > 0)
            )
            if (cfg.early_ignition_min_pct <= move_pct < cfg.early_ignition_max_pct
                    and feat.rvol_15m >= cfg.early_ignition_rvol_min
                    and oi_supported and cvd_supported
                    and volume > 0 and feat.price_last > notional / volume
                    and self._cooldown_ok(st, "EARLY_IGNITION", feat.as_of_ms, cfg.cooldown_ignition_ms)):
                st.phase = "EXPANSION"
                st.had_expansion_or_dump_ts = feat.as_of_ms
                st.pump_character = "STRUCTURAL_PUMP"
                for tag in ("STRUCTURAL_PUMP", "EARLY_IGNITION"):
                    if tag not in st.tags:
                        st.tags.append(tag)
                st.base_price = low
                st.impulse_high = max(item.high for item in impulse)
                st.macro_invalidation = st.range_low or low
                st.last_protected_hl = feat.piv_low if feat.piv_low and low < feat.piv_low < bar.close else low
                st.local_invalidation = max(st.macro_invalidation, st.last_protected_hl)
                st.local_invalidation_ts_ms = bar.ts_ms + TIMEFRAME_MS["15m"]
                self._tighten_expansion_invalidation(st, bar, feat)
                st.cum_pv, st.cum_v = notional, volume
                st.imp_vwap = notional / volume
                st.peak_oi_coin = feat.oi_coin
                st.poc_bars = [(item.low, item.high, item.volume) for item in impulse]
                st.imp_poc = _impulse_poc(st.poc_bars)
                return self._emit(st, feat, "EARLY_IGNITION", "LONG", prev_state, 4,
                                  ("EARLY_IGNITION", "RVOL_3X", "OI_RISE", "POS_CVD"))

        if (st.phase == "NEUTRAL" and feat.impulse_24h
                and (feat.rvol_15m >= 2 or (feat.oi_chg_4h or 0) >= 10)):
            window = feat.impulse_24h
            trough_index = min(range(len(window)), key=lambda i: window[i].low)
            impulse = window[trough_index:]
            low = impulse[0].low
            volume = sum(item.volume for item in impulse)
            notional = sum(_bar_notional(item) for item in impulse)
            if low > 0 and feat.price_last >= (1 + min_pump_pct / 100) * low and volume > 0 and feat.price_last > notional / volume:
                st.phase = "EXPANSION"
                st.had_expansion_or_dump_ts = feat.as_of_ms
                st.pump_character = (
                    "STRUCTURAL_PUMP"
                    if feat.comp_count >= cfg.min_comp_bars or (feat.btc_move_1h_pct is not None and feat.btc_move_1h_pct >= 0.8)
                    else "UNSUPPORTED_PUMP"
                )
                if st.pump_character not in st.tags:
                    st.tags.append(st.pump_character)
                st.base_price = low
                st.impulse_high = max(item.high for item in impulse)
                st.macro_invalidation = st.range_low or low
                st.last_protected_hl = feat.piv_low if feat.piv_low and low < feat.piv_low < bar.close else low
                st.local_invalidation = max(st.macro_invalidation, st.last_protected_hl)
                st.local_invalidation_ts_ms = bar.ts_ms + TIMEFRAME_MS["15m"]
                self._tighten_expansion_invalidation(st, bar, feat)
                st.cum_pv, st.cum_v = notional, volume
                st.imp_vwap = notional / volume
                st.peak_oi_coin = feat.oi_coin
                st.poc_bars = [(item.low, item.high, item.volume) for item in impulse]
                st.imp_poc = _impulse_poc(st.poc_bars)
                actual_move_pct = (feat.price_last / low - 1.0) * 100.0
                self._step_5m_features(st, feat, allow_trigger=False)
                if actual_move_pct < cfg.late_overextended_pct and st.pump_character == "STRUCTURAL_PUMP":
                    if len(st.recent_signal_ts) <= 1 and (feat.oi_chg_15m or 0.0) >= 2.5:
                        if "EARLY_IGNITION" not in st.tags:
                            st.tags.append("EARLY_IGNITION")
                    return self._emit(st, feat, "EARLY_EXPANSION", "LONG", prev_state, 3,
                                      (f"WINDOW_MOVE_{min_pump_pct:g}PCT", "ABOVE_IMPULSE_VWAP", "EARLY_CORRIDOR"))
                return self._emit(st, feat, "LATE_OVEREXTENDED_PUMP", "LONG", prev_state, 2,
                                  (f"WINDOW_MOVE_{min_pump_pct:g}PCT", "ABOVE_IMPULSE_VWAP", "LATE_OVEREXTENDED"))

        # 1. NEUTRAL -> COMPRESSION (blocked if current bar invalidated compression or moved directionally >= 2%)
        directional_bar = bar.open > 0 and abs(bar.close / bar.open - 1.0) >= 0.02
        if (st.phase == "NEUTRAL" and prev_state == "NEUTRAL"
                and not invalidated_compression and not directional_bar
                and feat.comp_count >= cfg.min_comp_bars and feat.range_high and feat.range_low):
            if feat.range_low <= bar.close <= feat.range_high:
                st.phase = "COMPRESSION"
                st.range_high = feat.range_high
                st.range_low = feat.range_low
                st.base_price = feat.range_mid
                st.impulse_high = None
        compression_id = feat.compression_started_at_ms if feat.compression_started_at_ms is not None else 0
        if feat.comp_count < cfg.min_comp_bars:
            st.compression_notified_start_ms = None
        if (st.phase == "COMPRESSION" and st.compression_notified_start_ms is None
                and st.range_high and st.range_low and st.range_low <= bar.close <= st.range_high
                and (feat.oi_chg_4h or 0.0) >= cfg.oi_chg_4h_comp_pct):
            st.compression_notified_start_ms = compression_id
            return self._emit(st, feat, "PRE_PUMP_COMPRESSION", "NEUTRAL", prev_state, 2,
                              ("VOLATILITY_COMPRESSION", "BINANCE_OI_4H_ACCUM"))

        # 2. SHORT RELOAD invalidation from DUMP -> EXPANSION
        if st.phase == "DUMP" and st.imp_vwap and st.impulse_high:
            if (bar.close > st.imp_vwap and bar.close > st.impulse_high
                    and (feat.funding_8h_norm or 0.0) <= cfg.funding_8h_reload
                    and (feat.oi_chg_15m or 0.0) > 0):
                inv_id = st.last_dump_signal_id
                st.phase = "EXPANSION"
                st.impulse_high = bar.high
                st.last_protected_hl = feat.piv_low or st.last_protected_hl
                return self._emit(st, feat, "SIGNAL_INVALIDATED_SHORT_RELOAD", "LONG", prev_state, 3, ("RECLAIM_VWAP", "NEW_HIGH", "NEG_FUNDING"), invalidated_by=inv_id)

        # 3. COMPRESSION -> IGNITION
        if st.phase == "COMPRESSION":
            broke_range = st.range_high is not None and bar.close > st.range_high
            vol_ok = feat.rvol_15m >= cfg.rvol_ignition or feat.vol_z_15m >= cfg.vol_z_ignition
            delta_ok = (feat.perp_norm_delta_15m or 0.0) > cfg.perp_norm_delta_min
            oi_ok = feat.oi_chg_15m is not None and feat.oi_chg_15m >= cfg.oi_chg_15m_ign_pct
            pre_fund_blocked = feat.funding_window_tag == "PRE_30M" and (feat.funding_8h_norm or 0.0) <= -0.0015
            if broke_range and vol_ok and delta_ok and oi_ok and not pre_fund_blocked:
                st.phase = "IGNITION"
                st.pump_character = "STRUCTURAL_PUMP"
                if "STRUCTURAL_PUMP" not in st.tags:
                    st.tags.append("STRUCTURAL_PUMP")
                if len(st.recent_signal_ts) <= 1 and (feat.oi_chg_15m or 0.0) >= 5.0 and not late_meatgrinder:
                    if "EARLY_IGNITION" not in st.tags:
                        st.tags.append("EARLY_IGNITION")
                st.base_price = st.base_price or bar.open
                st.impulse_high = bar.high
                st.macro_invalidation = st.range_low or feat.piv_low or bar.low
                st.last_protected_hl = st.macro_invalidation
                st.local_invalidation = st.macro_invalidation
                st.local_invalidation_ts_ms = bar.ts_ms + TIMEFRAME_MS["15m"]
                volume = bar.volume
                st.cum_pv = _bar_notional(bar)
                st.cum_v = volume
                st.imp_vwap = st.cum_pv / volume if volume > 0 else None
                st.peak_oi_coin = feat.oi_coin
                st.poc_bars = [(bar.low, bar.high, volume)]
                st.imp_poc = _impulse_poc(st.poc_bars)
                st.ignition_bars = 0
                st.ignition_vwap_streak = 0
                if self._cooldown_ok(st, "PUMP_IGNITION", feat.as_of_ms, cfg.cooldown_ignition_ms):
                    rules = ["BREAK_RANGE", "RVOL_IGNITION" if feat.rvol_15m >= cfg.rvol_ignition else "VOL_Z_IGNITION", "POS_TAKER_DELTA", "BINANCE_OI_15M_RISE"]
                    if feat.liq_short_5m_usd > 0:
                        rules.append("LIQ_SHORT_OBSERVED")
                    if (feat.obi_20 or 0.0) > 0.15:
                        rules.append("OBI_BULL")
                    return self._emit(st, feat, "PUMP_IGNITION", "LONG", prev_state, len(rules), tuple(rules))
                return None
            if broke_range:
                self.reset_phase(st)

        # 4. IGNITION -> EXPANSION or false breakout -> NEUTRAL
        if st.phase == "IGNITION":
            if st.range_high and bar.close < st.range_high and st.ignition_bars <= 3:
                self.reset_phase(st)
            elif st.ignition_vwap_streak:
                new_high = prior_impulse_high is not None and bar.high > prior_impulse_high
                if new_high or st.ignition_vwap_streak >= 2:
                    st.phase = "EXPANSION"
                    st.tags.append("EXP_NEW_HIGH" if new_high else "EXP_2X_VWAP")

        # 5. EXPANSION <-> SHAKEOUT
        if st.phase == "EXPANSION" and st.impulse_high and st.imp_vwap and st.last_protected_hl:
            pullback_pct = (st.impulse_high - bar.low) / st.impulse_high * 100.0
            max_shakeout = 30.0 if squeeze_fuel else cfg.shakeout_max_pct
            holds_vwap = bar.close >= st.imp_vwap * 0.99
            holds_hl = bar.close > st.last_protected_hl
            delta_ok = (feat.perp_norm_delta_15m or 0.0) > cfg.perp_norm_delta_min
            active_flow = feat.rvol_15m >= cfg.min_active_rvol or abs(feat.oi_chg_15m or 0.0) >= 0.5
            if (cfg.shakeout_min_pct <= pullback_pct <= max_shakeout
                    and (squeeze_fuel or (holds_vwap and holds_hl and delta_ok))
                    and (feat.funding_8h_norm or 0.0) <= cfg.funding_8h_shakeout):
                st.phase = "SHAKEOUT"
                if active_flow and self._cooldown_ok(st, "SHAKEOUT_CONTINUATION", feat.as_of_ms, cfg.cooldown_shakeout_ms):
                    shake_rules = ["NEG_FUNDING"]
                    if holds_vwap:
                        shake_rules.append("HOLD_VWAP")
                    if holds_hl:
                        shake_rules.append("HOLD_HL")
                    if squeeze_fuel:
                        shake_rules.append("SQUEEZE_FUEL_ACTIVE")
                        if not (holds_vwap and holds_hl and delta_ok) or pullback_pct > cfg.shakeout_max_pct:
                            shake_rules.append("SQUEEZE_FUEL_BYPASS")
                    return self._emit(st, feat, "SHAKEOUT_CONTINUATION", "LONG", prev_state, len(shake_rules), tuple(shake_rules))
        elif st.phase == "SHAKEOUT":
            if bar.close > (st.imp_vwap or 0.0) and (feat.perp_norm_delta_15m or 0.0) > 0 and feat.rvol_15m >= 1.8:
                st.phase = "EXPANSION"

        # 6. EXPANSION / PREP / SHAKEOUT -> CLIMAX
        if st.phase in {"EXPANSION", "PREP", "SHAKEOUT"} and pump_pct >= min_pump_pct:
            climax_bar = (feat.rvol_15m >= cfg.rvol_climax or feat.vol_z_15m >= cfg.vol_z_climax) and (
                (feat.upper_wick >= cfg.upper_wick_min and feat.eff_ratio <= cfg.eff_max)
                or (bar.close < bar.open and bar.high >= (st.impulse_high or bar.high))
            )
            confirm_rules: list[str] = []
            if (feat.oi_chg_15m or 0.0) <= cfg.oi_chg_15m_exhaust_pct:
                confirm_rules.append("OI_EXHAUSTION")
            if feat.spot_norm_delta_15m is not None and feat.spot_norm_delta_15m < -0.10 and (feat.perp_norm_delta_15m or 0.0) > 0.10:
                confirm_rules.append("SPOT_PERP_CVD_DIV")
            if feat.lvi_bid is not None and feat.lvi_bid < cfg.lvi_bid_warn:
                confirm_rules.append("EMPTY_BOOK_LVI")
            if feat.spread_bps is not None and feat.spread_bps > cfg.spread_bps_warn:
                confirm_rules.append("WIDE_SPREAD")
            if feat.basis is not None and (
                feat.basis >= 0.0020
                or (prior_basis is not None and prior_basis >= 0.0015 and abs(feat.basis) <= 0.0003)
            ):
                confirm_rules.append("EXTREME_BASIS")
            if climax_bar and confirm_rules:
                st.phase = "CLIMAX"
                if "CLIMAX_SHORT_WATCH" not in st.tags:
                    st.tags.append("CLIMAX_SHORT_WATCH")
                new_high_override = st.last_climax_high is not None and bar.high >= st.last_climax_high * 1.03
                if new_high_override or self._cooldown_ok(st, "CLIMAX_WARNING", feat.as_of_ms, cfg.cooldown_climax_ms):
                    st.last_climax_high = bar.high
                    return self._emit(st, feat, "CLIMAX_WARNING", "SHORT", prev_state, 1 + len(confirm_rules), ("CLIMAX_VOLUME_REVERSAL", *confirm_rules))

        oi_exhausted = feat.oi_chg_15m is not None and feat.oi_chg_15m <= cfg.oi_chg_15m_exhaust_pct
        net_long_liquidations = feat.liq_long_5m_usd - feat.liq_short_5m_usd
        liquidation_confirmed = bool(
            feat.quote_volume_5m and net_long_liquidations >=
            feat.quote_volume_5m * cfg.min_liquidation_turnover_fraction
        )
        # 7. CLIMAX / EXPANSION / PREP / DUMP_START -> DUMP (blocked while SQUEEZE_FUEL_ACTIVE or RE_IGNITION_WATCH or green candle)
        if st.phase in {"CLIMAX", "EXPANSION", "PREP", "SHAKEOUT", "DUMP_START"} and pump_pct >= min_pump_pct and st.last_protected_hl and st.imp_vwap:
            closed_5m = feat.last_closed_5m
            break_5m = (
                closed_5m is not None
                and closed_5m.ts_ms + TIMEFRAME_MS["5m"] == bar.ts_ms + TIMEFRAME_MS["15m"]
                and closed_5m.close < st.last_protected_hl
                and bar.close <= st.last_protected_hl
            )
            mss_bear = max(bar.close, feat.price_last) < st.imp_vwap and (bar.close < st.last_protected_hl or break_5m)
            delta_bear = (feat.perp_norm_delta_15m or 0.0) < -0.12
            oi_or_liq_bear = oi_exhausted or liquidation_confirmed
            post_fund_defer = feat.funding_window_tag == "POST_15M" and (feat.funding_8h_norm or 0.0) <= -0.0025
            short_banned = squeeze_fuel or re_ignition_watch or bar.close >= bar.open
            if mss_bear and delta_bear and oi_or_liq_bear and not post_fund_defer and not short_banned:
                st.phase = "DUMP"
                st.had_expansion_or_dump_ts = feat.as_of_ms
                st.dump_bars = 0
                if self._cooldown_ok(st, "DUMP_CONFIRMATION", feat.as_of_ms, cfg.cooldown_dump_ms):
                    rules = ["SHORT_TRIGGER", "MSS_BEAR", "NEG_DELTA", "OI_EXHAUSTION" if oi_exhausted else "OBSERVED_LIQ_TURNOVER"]
                    if feat.lvi_bid is not None and feat.lvi_bid < cfg.lvi_bid_warn:
                        rules.append("SLIPPAGE_WARN")
                    sig = self._emit(st, feat, "DUMP_CONFIRMATION", "SHORT", prev_state, len(rules), tuple(rules))
                    st.last_dump_signal_id = sig.signal_id
                    return sig

        # 7b. Exhaustion / Squeeze Warning when DUMP did not confirm
        drawdown_from_high = (
            (st.impulse_high - bar.close) / st.impulse_high
            if st.impulse_high is not None and st.impulse_high > 0
            else 0.0
        )
        if st.phase in {"EXPANSION", "PREP"} and drawdown_from_high >= 0.25:
            st.phase = "DUMP"
            st.had_expansion_or_dump_ts = feat.as_of_ms
            st.dump_bars = 0
            if st.impulse_high and feat.closed_5m_bars:
                st.backside_short_plan = compute_backside_short_plan(
                    impulse_high=st.impulse_high,
                    bars_5m=feat.closed_5m_bars,
                    local_hl_5m=st.local_hl_5m or st.local_invalidation,
                    imp_vwap=st.imp_vwap,
                    imp_poc=st.imp_poc,
                    base_price=st.base_price,
                    atr_5m=feat.atr_5m,
                    price_now=bar.close,
                    spread_bps=feat.spread_bps,
                    tick_size=feat.tick_size,
                    as_of_ms=feat.as_of_ms,
                )
            return None

        if st.phase in {"EXPANSION", "PREP", "SHAKEOUT", "CLIMAX"} and pump_pct > cfg.pump_exhaustion_min_pct and drawdown_from_high < 0.25:
            exhaustion_cvd = (
                feat.perp_norm_delta_15m is not None and feat.perp_norm_delta_15m < 0
                and (feat.spot_norm_delta_15m is None or feat.spot_norm_delta_15m < 0)
            )
            new_exhaust_extreme = st.impulse_high is not None and (
                st.last_exhaustion_high is None or st.impulse_high > st.last_exhaustion_high
            )
            if (feat.oi_chg_15m is not None and feat.oi_chg_15m < cfg.pump_exhaustion_oi_15m_max
                    and exhaustion_cvd and feat.rvol_15m >= cfg.min_active_rvol
                    and new_exhaust_extreme
                    and self._cooldown_ok(st, "PUMP_EXHAUSTION", feat.as_of_ms, cfg.cooldown_exhaustion_ms)):
                st.last_exhaustion_high = st.impulse_high
                return self._emit(st, feat, "PUMP_EXHAUSTION", "SHORT", prev_state, 3,
                                  ("OI_DROP", "NEG_CVD", "ACTIVE_RVOL"))
            if (pump_pct > cfg.squeeze_warning_min_pct
                    and feat.funding_8h_norm is not None
                    and feat.funding_8h_norm <= cfg.squeeze_warning_funding_8h_max
                    and ((feat.oi_chg_15m is not None and feat.oi_chg_15m >= 0) or feat.rvol_15m >= 2.0)
                    and self._cooldown_ok(st, "SQUEEZE_WARNING", feat.as_of_ms, cfg.cooldown_squeeze_ms)):
                return self._emit(st, feat, "SQUEEZE_WARNING", "NEUTRAL", prev_state, 3,
                                  ("EXTREME_NEG_FUNDING", "SQUEEZE_PRESSURE"))

        # POST_PUMP_BLEED: closed support break, episode OI drawdown and fading volume.
        if (st.phase in {"EXPANSION", "PREP", "SHAKEOUT", "CLIMAX", "DUMP_START", "DUMP"}
                and st.peak_oi_coin and feat.oi_coin and feat.oi_coin <= 0.60 * st.peak_oi_coin
                and feat.rvol_15m < 1.5 and st.last_protected_hl is not None
                and (bleed_break := _bleed_break(feat, st.last_protected_hl))):
            st.phase = "POST_PUMP_BLEED"
            st.bleed_low_price, st.bleed_last_low_ms = bar.low, bar.ts_ms + TIMEFRAME_MS["15m"]
            if "POST_PUMP_BLEED" not in st.tags:
                st.tags.append("POST_PUMP_BLEED")
            if self._cooldown_ok(st, "POST_PUMP_BLEED", feat.as_of_ms, cfg.cooldown_dump_ms):
                return self._emit(st, feat, "POST_PUMP_BLEED", "SHORT", prev_state, 3,
                                  (bleed_break, "OI_DROP_40PCT", "FADING_VOLUME"))

        # Standalone market dump breakdown (no prior pump required).
        drop_15m = (bar.open - bar.close) / bar.open * 100.0 if bar.open > 0 else 0.0
        hi_1h = max((b.high for b in feat.closed_1h_bars[-4:]), default=bar.high)
        drop_1h = (hi_1h - bar.close) / hi_1h * 100.0 if hi_1h > 0 else 0.0
        lower_third = (bar.high - bar.low) <= 0 or (bar.close - bar.low) <= (bar.high - bar.low) / 3.0
        breakdown_lvl = st.range_low or feat.piv_low
        broke_lvl = breakdown_lvl is None or bar.close < breakdown_lvl
        spot_ok = feat.is_perp_only or feat.spot_norm_delta_15m is None or feat.spot_norm_delta_15m <= 0.15
        short_buildup = (feat.oi_chg_15m or 0.0) >= 0.5
        liq_cascade = liquidation_confirmed or oi_exhausted or (feat.oi_chg_15m is not None and feat.oi_chg_15m <= -1.0)
        standalone_phase = prev_state in {"NEUTRAL", "COMPRESSION"} and st.phase in {"NEUTRAL", "COMPRESSION"}
        reached_drop = bar.close < bar.open and (
            drop_15m >= cfg.market_dump_15m_pct or drop_1h >= cfg.market_dump_1h_pct
        )
        if standalone_phase and reached_drop:
            failed = [
                reason for reason, passed in (
                    ("close_above_lower_third", lower_third),
                    ("level_held", broke_lvl),
                    ("low_volume", feat.rvol_15m >= cfg.market_dump_rvol_min or feat.vol_z_15m >= cfg.vol_z_ignition),
                    ("perp_delta_unavailable" if feat.perp_norm_delta_15m is None else "perp_delta_below_requirement",
                     (feat.perp_norm_delta_15m or 0.0) < -0.10),
                    ("spot_buying", spot_ok),
                    ("no_oi_or_liquidation_confirmation", short_buildup or liq_cascade),
                    ("funding_window", not (feat.funding_window_tag == "POST_15M"
                                            and (feat.funding_8h_norm or 0.0) <= -0.0025)),
                ) if not passed
            ]
            if failed:
                logger.info("RADAR_DUMP_REJECT symbol=%s close_ms=%d reasons=%s drop_15m=%.2f perp_delta=%s",
                            symbol, bar.ts_ms + TIMEFRAME_MS["15m"], ",".join(failed),
                            drop_15m, feat.perp_norm_delta_15m)
        else:
            failed = []
        if standalone_phase and reached_drop and not failed:
            self.reset_phase(st)
            st.phase = "DUMP"
            st.base_price = hi_1h if hi_1h > bar.close else bar.open
            st.peak_oi_coin = feat.oi_coin
            if self._cooldown_ok(st, "MARKET_DUMP_BREAKDOWN", feat.as_of_ms, cfg.cooldown_dump_ms):
                rules = ["MARKET_DUMP_BREAKDOWN", "VOLUME_SPIKE", "NEG_TAKER_DELTA"]
                if short_buildup:
                    rules.append("SHORT_BUILDUP_DUMP")
                if liq_cascade:
                    rules.append("LIQUIDATION_CASCADE")
                sig = self._emit(st, feat, "MARKET_DUMP_BREAKDOWN", "SHORT", prev_state, len(rules), tuple(rules))
                st.last_dump_signal_id = sig.signal_id
                return sig

        macro_lvl = st.macro_invalidation or st.last_protected_hl
        if (st.phase == "EXPANSION" and st.local_invalidation is not None
                and bar.close < st.local_invalidation
                and (macro_lvl is None or bar.close >= macro_lvl)
                and self._cooldown_ok(st, "LOCAL_IMPULSE_INVALIDATION", feat.as_of_ms, cfg.cooldown_exhaustion_ms)):
            return self._emit(st, feat, "LOCAL_IMPULSE_INVALIDATION", "SHORT", prev_state, 2,
                              ("LOCAL_INVALIDATION_BREAK", "IMPULSE_STALL_WARN"))

        if (st.phase in {"EXPANSION", "PREP", "SHAKEOUT", "CLIMAX"} and
                ((st.base_price and bar.close <= st.base_price) or
                 (macro_lvl and bar.close < macro_lvl
                  and pump_pct < min_pump_pct))):
            self.reset_phase(st)

        if prev_state == "IGNITION" and st.phase == "EXPANSION":
            return self._emit(st, feat, "PUMP_EXPANSION", "LONG", prev_state, 2, ("HOLD_VWAP", "EXPANSION_CONFIRMED"))

        # 8. DUMP / DUMP_START -> NEUTRAL
        if st.phase in {"DUMP", "DUMP_START"}:
            retrace = ((st.impulse_high - bar.close) / (st.impulse_high - base)
                       if st.impulse_high and st.impulse_high > base > 0 else 0)
            max_dump_bars = 100 if st.impulse_high else 16
            if retrace >= 0.75 or st.dump_bars > max_dump_bars or (not st.impulse_high and bar.close >= base):
                self.reset_phase(st)

        return None

    def prune_stale_states(self, now_ms: int, ttl_ms: int = 12 * 3_600_000) -> list[str]:
        """Reset non-NEUTRAL states that have not been updated within ttl_ms."""
        reset_symbols: list[str] = []
        for sym, st in self.states.items():
            if st.phase == "NEUTRAL":
                continue
            last_ts = max(st.last_bar_ts_ms, st.last_5m_bar_ts_ms)
            if last_ts <= 0 or now_ms - last_ts > ttl_ms:
                self.reset_phase(st)
                reset_symbols.append(sym)
        return reset_symbols

    @staticmethod
    def seed_local_invalidation(st: SymbolPumpDumpState, closed_bars: Sequence[Candle], cfg: PumpDumpConfig) -> bool:
        """Deterministically initialize macro/local invalidation from closed swing lows without signal emission."""
        if st.phase != "EXPANSION" or not closed_bars:
            return False
        changed = False
        true_macro = st.range_low or st.base_price or st.last_protected_hl
        if st.macro_invalidation is None or (
            true_macro is not None and st.range_low is None and st.base_price is not None
            and st.macro_invalidation > st.base_price
        ):
            if st.macro_invalidation != true_macro:
                st.macro_invalidation = true_macro
                changed = True
        if st.local_invalidation is not None:
            return changed
        macro_floor = st.macro_invalidation or st.range_low or st.base_price or 0.0
        last_bar = closed_bars[-1]
        piv, piv_ts = _latest_confirmed_swing_low(closed_bars[-96:], cfg.swing_left, cfg.swing_right)
        if piv is not None and piv > 0:
            noise_buf = max(0.002 * piv, 0.25 * max(0.0, last_bar.high - last_bar.low))
            cand_local = piv - noise_buf
            if cand_local >= macro_floor and cand_local < last_bar.close:
                st.local_invalidation = cand_local
                st.local_invalidation_ts_ms = piv_ts
                return True
        if macro_floor > 0:
            st.local_invalidation = macro_floor
            st.local_invalidation_ts_ms = last_bar.ts_ms + TIMEFRAME_MS["15m"]
            return True
        return changed

    @staticmethod
    def reset_phase(st: SymbolPumpDumpState) -> None:
        fresh = SymbolPumpDumpState(st.symbol)
        for name in ("phase", "base_price", "range_high", "range_low", "impulse_high",
                     "last_protected_hl", "macro_invalidation", "local_invalidation", "local_invalidation_ts_ms",
                     "local_hl_5m", "last_5m_bar_ts_ms", "backside_short_plan", "continuation_long_plan", "pump_trade_plan",
                     "cum_pv", "cum_v", "imp_vwap", "imp_poc",
                     "poc_bars", "ignition_bars", "ignition_vwap_streak", "dump_bars", "last_dump_signal_id",
                     "last_climax_high", "last_exhaustion_high", "peak_oi_coin", "bleed_low_price", "bleed_last_low_ms"):
            setattr(st, name, getattr(fresh, name))
        st.tags = [tag for tag in st.tags if tag not in {"POST_PUMP_BLEED", "PREP", "DUMP_START", "NEAR_OVERHEAD_RES"}]

    @staticmethod
    def _cooldown_ok(st: SymbolPumpDumpState, signal_type: str, now_ms: int, cooldown_ms: int) -> bool:
        last = st.cooldowns.get(signal_type)
        return last is None or now_ms - last >= cooldown_ms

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
        invalidated_by: Optional[str] = None,
    ) -> PumpDumpSignal:
        st.cooldowns[signal_type] = feat.as_of_ms
        st.recent_signal_ts.append(feat.as_of_ms)
        extra_notice = ("REGIME_NOTICE",) if signal_type in {"ORGANIC_OR_RESTART_EXPANSION", "LATE_OVEREXTENDED_PUMP"} else ()
        merged_rules = tuple(dict.fromkeys([*rules, *extra_notice, *st.tags]))
        if st.poc_bars:
            st.imp_poc = _impulse_poc(st.poc_bars)
        pump_pct = st.move_pct or 0.0
        vwap_dist = ((feat.price_last - st.imp_vwap) / st.imp_vwap * 100.0) if st.imp_vwap else None
        poc_dist = ((feat.price_last - st.imp_poc) / st.imp_poc * 100.0) if st.imp_poc else None
        if signal_type == "CONTINUATION_LONG":
            active_plan = st.continuation_long_plan if isinstance(st.continuation_long_plan, dict) else None
        elif signal_type == "DUMP_START":
            active_plan = st.backside_short_plan if isinstance(st.backside_short_plan, dict) else None
        else:
            active_plan = st.pump_trade_plan if isinstance(st.pump_trade_plan, dict) else None
        plan = st.backside_short_plan if isinstance(st.backside_short_plan, dict) else None
        plan_valid = isinstance(active_plan, dict) and bool(active_plan.get("valid", True)) and not str(active_plan.get("status") or "").startswith("INFO")
        has_plan = signal_type in {"DUMP_START", "CONTINUATION_LONG"} and plan_valid
        published_backside = dict(plan) if (isinstance(plan, dict) and bool(plan.get("valid", True)) and not str(plan.get("status") or "").startswith("INFO")) else None
        published_active = dict(active_plan) if (isinstance(active_plan, dict) and plan_valid) else None
        entry_px = (
            float(active_plan["entry_price"])
            if has_plan and active_plan.get("entry_price")
            else feat.price_last
        )
        sl_px = float(active_plan["sl_price"]) if has_plan and active_plan.get("sl_price") else None
        tp1_px = float(active_plan["tp1_price"]) if has_plan and active_plan.get("tp1_price") else None
        tp2_px = float(active_plan["tp2_price"]) if has_plan and active_plan.get("tp2_price") else None
        rr_net = float(active_plan["rr_tp2"]) if has_plan and active_plan.get("rr_tp2") is not None else None
        dd_high_pct = (
            round((st.impulse_high - feat.price_last) / st.impulse_high * 100.0, 2)
            if st.impulse_high and st.impulse_high > 0
            else None
        )
        obs_kind = (
            "CLIMAX_WARNING" if signal_type == "CLIMAX_WARNING"
            else (active_plan.get("status") if isinstance(active_plan, dict) else None)
        )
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
            poc_dist_pct=poc_dist,
            mss_level=st.macro_invalidation or st.last_protected_hl,
            macro_invalidation=st.macro_invalidation or st.last_protected_hl,
            local_invalidation=st.local_invalidation,
            local_hl_5m=st.local_hl_5m,
            backside_short_plan=published_backside,
            continuation_long_plan=dict(st.continuation_long_plan) if (isinstance(st.continuation_long_plan, dict) and not str(st.continuation_long_plan.get("status") or "").startswith("INFO")) else None,
            pump_trade_plan=published_active,
            drawdown_from_high_pct=dd_high_pct,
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
            funding_interval_h=feat.funding_interval_h,
            funding_window_tag=feat.funding_window_tag,
            perp_norm_delta_15m=feat.perp_norm_delta_15m,
            spot_norm_delta_15m=feat.spot_norm_delta_15m,
            liq_short_5m_usd=feat.liq_short_5m_usd,
            liq_long_5m_usd=feat.liq_long_5m_usd,
            top_pos_ls_ratio=feat.top_pos_ls_ratio,
            global_acc_ls_ratio=feat.global_acc_ls_ratio,
            spread_bps=feat.spread_bps,
            obi_20=feat.obi_20,
            lvi_bid=feat.lvi_bid,
            rules_matched=merged_rules,
            invalidated_by_signal_id=invalidated_by,
            entry_price=entry_px,
            sl_price=sl_px,
            tp1_price=tp1_px,
            tp2_price=tp2_px,
            rr_net=rr_net,
            bar_close_ms=(
                feat.last_closed_5m.ts_ms + TIMEFRAME_MS["5m"]
                if signal_type in {"IGNITION", "CONTINUATION_LONG", "DUMP_START"} and feat.last_closed_5m is not None
                else feat.last_closed_15m.ts_ms + TIMEFRAME_MS["15m"]
            ),
            oi_to_adv_24h=feat.oi_to_adv_24h,
            oi_adv_available=feat.oi_to_adv_24h is not None,
            observation_kind=obs_kind,
            is_trade_entry=bool(has_plan and active_plan.get("actionable")),
            send_to_telegram=(self.config.tg_send_late_overextended_pump if signal_type == "LATE_OVEREXTENDED_PUMP" else True),
        )


def outcome_window(ts_ms: int, horizon_ms: int, *, legacy: bool = False) -> tuple[int, int]:
    minute = TIMEFRAME_MS["1m"]
    start = (ts_ms + minute - 1) // minute * minute
    end = (ts_ms + horizon_ms) // minute * minute if legacy else start + horizon_ms
    return start, end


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
) -> Optional[tuple[float, float, float, str]]:
    """Use all complete one-minute bars strictly inside the evaluation window."""
    minute = TIMEFRAME_MS["1m"]
    start, end = outcome_window(ts_ms, horizon_ms, legacy=legacy_window)
    if entry_price <= 0 or direction not in {"LONG", "SHORT"} or start >= end:
        return None
    bars = {c.ts_ms: c for c in candles_1m if start <= c.ts_ms < end}
    if any(ts not in bars for ts in range(start, end, minute)):
        return None
    window = [bars[ts] for ts in range(start, end, minute)]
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
            entry_status = "NO_ENTRY_IN_WINDOW"
    metric_bars = window
    if entry_bar is not None and entry_bar.open != entry_price:
        metric_bars = window[1:]
    closes = [entry_bar.close] if entry_bar is not None and entry_bar.open != entry_price else []
    hi = max([entry_price, *closes, *(c.high for c in metric_bars)])
    lo = min([entry_price, *closes, *(c.low for c in metric_bars)])
    close = window[-1].close
    mfe = ((hi - entry_price) if long else (entry_price - lo)) / entry_price * 100
    mae = ((lo - entry_price) if long else (entry_price - hi)) / entry_price * 100
    ret = (close - entry_price) / entry_price * (100 if long else -100)

    if entry_status is not None:
        return mfe, mae, ret, entry_status

    tag = "NO_LEVELS" if sl_price is None or tp1_price is None else "NO_EXIT_IN_WINDOW"
    if sl_price is not None and tp1_price is not None:
        for bar in window:
            stop = bar.low <= sl_price if long else bar.high >= sl_price
            target = bar.high >= tp1_price if long else bar.low <= tp1_price
            if stop and target:
                tag = "AMBIGUOUS_SL_TP1"
            elif stop:
                tag = "SL_FIRST"
            elif target:
                tag = "TP1_FIRST"
            else:
                continue
            break
    return mfe, mae, ret, tag
