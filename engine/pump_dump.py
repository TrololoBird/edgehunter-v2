"""Deterministic microstructure detector for anomalous perpetual-futures pumps, squeezes, and dumps."""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass, field
from typing import Any, Optional, Sequence

import numpy as np

from core.types import Candle, MarketSnapshot
from snapshot.store import FlowPoint, LiquidationPoint, TIMEFRAME_MS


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
    funding_8h_skew: float = -0.0005
    funding_8h_shakeout: float = -0.0008
    funding_8h_reload: float = -0.0010
    pre_funding_sec: int = 1800
    post_funding_sec: int = 900
    min_pump_pct: float = 35.0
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
    cooldown_dump_ms: int = 2 * 3600_000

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
    funding_interval_h: int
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
    funding_interval_h: int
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
    sl_price: float = 0.0
    tp1_price: float = 0.0
    tp2_price: float = 0.0
    rr_net: float = 0.0


@dataclass(slots=True)
class SymbolPumpDumpState:
    symbol: str
    phase: str = "NEUTRAL"
    base_price: Optional[float] = None
    range_high: Optional[float] = None
    range_low: Optional[float] = None
    impulse_high: Optional[float] = None
    last_protected_hl: Optional[float] = None
    cum_pv: float = 0.0
    cum_v: float = 0.0
    imp_vwap: Optional[float] = None
    imp_poc: Optional[float] = None
    poc_bars: list[tuple[float, float]] = field(default_factory=list)
    last_bar_ts_ms: int = 0
    ignition_bars: int = 0
    dump_bars: int = 0
    last_dump_signal_id: Optional[str] = None
    last_climax_high: Optional[float] = None
    cooldowns: dict[str, int] = field(default_factory=dict)
    bid_depth_history: list[float] = field(default_factory=list)


def _closed_bars(candles: Optional[Sequence[Candle]], tf_ms: int, as_of_ms: int) -> list[Candle]:
    if not candles:
        return []
    return [c for c in candles if c.ts_ms + tf_ms <= as_of_ms]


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
    misses = 0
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
        if is_sq:
            comp_count += 1
            misses = 0
        else:
            misses += 1
            if misses > 1:
                break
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


def _oi_deltas(
    flows: Sequence[FlowPoint],
    candles_15m: Sequence[Candle],
    as_of_ms: int,
    price_now: float,
) -> tuple[Optional[float], Optional[float], Optional[float], Optional[float], Optional[float]]:
    oi_pts = [(p.ts_ms, p.oi_usd) for p in flows if p.ts_ms <= as_of_ms and p.oi_usd is not None and p.oi_usd > 0]
    if not oi_pts or price_now <= 0:
        return None, None, None, None, None
    latest_ts, latest_usd = oi_pts[-1]
    latest_coin = latest_usd / price_now

    def price_at(ts: int) -> float:
        for b in reversed(candles_15m):
            if b.ts_ms <= ts:
                return b.close if b.close > 0 else price_now
        return price_now

    def chg(lookback_ms: int) -> Optional[float]:
        target = latest_ts - lookback_ms
        best = None
        for ts, usd in oi_pts:
            if ts <= target:
                best = (ts, usd)
            else:
                break
        if best is None:
            return None
        prev_coin = best[1] / price_at(best[0])
        if prev_coin <= 0:
            return None
        return (latest_coin - prev_coin) / prev_coin * 100.0

    return latest_coin, latest_usd, chg(15 * 60_000), chg(60 * 60_000), chg(4 * 3600_000)


def _norm_deltas(
    flows: Sequence[FlowPoint],
    last_bar: Candle,
    as_of_ms: int,
) -> tuple[Optional[float], Optional[float]]:
    start_ms = last_bar.ts_ms
    end_ms = min(as_of_ms, start_ms + TIMEFRAME_MS["15m"])
    perp_pts = [p.futures_cvd for p in flows if start_ms - 5000 <= p.ts_ms <= end_ms and p.futures_cvd is not None]
    spot_pts = [p.spot_cvd for p in flows if start_ms - 5000 <= p.ts_ms <= end_ms and p.spot_cvd is not None]
    qvol = last_bar.quote_volume if last_bar.quote_volume and last_bar.quote_volume > 0 else max(last_bar.volume * last_bar.close, 1.0)

    perp_norm: Optional[float] = None
    if len(perp_pts) >= 2:
        perp_norm = max(-1.0, min(1.0, (perp_pts[-1] - perp_pts[0]) / qvol))
    elif last_bar.taker_buy_quote is not None and qvol > 0:
        buy = last_bar.taker_buy_quote
        sell = max(0.0, qvol - buy)
        perp_norm = max(-1.0, min(1.0, (buy - sell) / qvol))
    else:
        span = max(last_bar.high - last_bar.low, 1e-12)
        perp_norm = max(-1.0, min(1.0, ((last_bar.close - last_bar.low) - (last_bar.high - last_bar.close)) / span))

    spot_norm: Optional[float] = None
    if len(spot_pts) >= 2:
        spot_norm = max(-1.0, min(1.0, (spot_pts[-1] - spot_pts[0]) / qvol))
    return perp_norm, spot_norm


def _confirmed_pivots(bars: Sequence[Candle], left: int, right: int) -> tuple[Optional[float], Optional[float]]:
    if len(bars) < left + right + 1:
        return None, None
    idx = len(bars) - 1 - right
    window = bars[idx - left: idx + right + 1]
    pivot = bars[idx]
    piv_low = pivot.low if pivot.low == min(b.low for b in window) else None
    piv_high = pivot.high if pivot.high == max(b.high for b in window) else None
    return piv_low, piv_high


def _impulse_poc(poc_bars: Sequence[tuple[float, float]], bins_n: int = 24) -> Optional[float]:
    if not poc_bars:
        return None
    prices = [p for p, _ in poc_bars]
    lo, hi = min(prices), max(prices)
    if hi <= lo:
        return lo
    step = (hi - lo) / bins_n
    buckets = [0.0] * bins_n
    for price, qvol in poc_bars:
        idx = min(bins_n - 1, max(0, int((price - lo) / step)))
        buckets[idx] += qvol
    best_idx = max(range(bins_n), key=lambda i: buckets[i])
    return lo + (best_idx + 0.5) * step


def compute_pump_dump_features(
    snapshot: MarketSnapshot,
    flows: Sequence[FlowPoint],
    liquidations: Sequence[LiquidationPoint],
    *,
    derivatives: Optional[dict[str, Any]] = None,
    state: Optional[SymbolPumpDumpState] = None,
    cfg: PumpDumpConfig = PumpDumpConfig(),
) -> Optional[PumpDumpFeatures]:
    as_of_ms = snapshot.as_of_ms
    bars_15m = _closed_bars(snapshot.candles_15m, TIMEFRAME_MS["15m"], as_of_ms)
    bars_1h = _closed_bars(snapshot.candles_1h, TIMEFRAME_MS["1h"], as_of_ms)
    if len(bars_15m) < 15 or snapshot.price is None or snapshot.price <= 0:
        return None

    last_15m = bars_15m[-1]
    comp_source = bars_1h if len(bars_1h) >= cfg.min_comp_bars + 20 else bars_15m
    comp_count, r_high, r_low, r_mid = _compression_stats(comp_source, cfg)
    rvol_15m, vol_z_15m = _rvol_and_z(bars_15m, cfg.vol_len)

    span = max(last_15m.high - last_15m.low, 1e-12)
    eff_ratio = abs(last_15m.close - last_15m.open) / span
    upper_wick = max(0.0, last_15m.high - max(last_15m.open, last_15m.close)) / span

    oi_coin, oi_usd, oi_15m, oi_1h, oi_4h = _oi_deltas(flows, bars_15m, as_of_ms, snapshot.price)
    perp_norm, spot_norm = _norm_deltas(flows, last_15m, as_of_ms)

    # Funding normalization & UTC settlement window
    interval_h = 8
    if derivatives and isinstance(derivatives.get("venues"), dict):
        binance_info = derivatives["venues"].get("binanceusdm") or {}
        if binance_info.get("funding_hours"):
            interval_h = max(1, int(round(float(binance_info["funding_hours"]))))
    f_raw = snapshot.funding_rate
    f_8h = f_raw * (8.0 / interval_h) if f_raw is not None else None
    period_ms = interval_h * 3600_000
    sec_to_fund = int((period_ms - (as_of_ms % period_ms)) // 1000)
    sec_since_fund = int((as_of_ms % period_ms) // 1000)
    if sec_to_fund <= cfg.pre_funding_sec:
        win_tag = "PRE_30M"
    elif sec_since_fund <= cfg.post_funding_sec:
        win_tag = "POST_15M"
    else:
        win_tag = "NORMAL"

    # Liquidations in last 5m
    liq_short_5m = sum(p.notional_usd for p in liquidations if as_of_ms - 300_000 <= p.ts_ms <= as_of_ms and p.side == "short")
    liq_long_5m = sum(p.notional_usd for p in liquidations if as_of_ms - 300_000 <= p.ts_ms <= as_of_ms and p.side == "long")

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
            state.bid_depth_history.append(v_bid)
            if len(state.bid_depth_history) > 60:
                del state.bid_depth_history[:-60]
            if len(state.bid_depth_history) >= 5:
                med_bid = float(np.median(np.array(state.bid_depth_history, dtype=np.float64)))
                if med_bid > 0:
                    lvi_bid = v_bid / med_bid

    piv_low, piv_high = _confirmed_pivots(bars_15m, cfg.swing_left, cfg.swing_right)
    return PumpDumpFeatures(
        symbol=snapshot.symbol,
        as_of_ms=as_of_ms,
        price_last=snapshot.price,
        bid1=bid1,
        ask1=ask1,
        is_perp_only=snapshot.has_spot_market is False,
        comp_count=comp_count,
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
        funding_interval_h=interval_h,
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

    def evaluate(
        self,
        snapshot: MarketSnapshot,
        flows: Sequence[FlowPoint],
        liquidations: Sequence[LiquidationPoint],
        *,
        derivatives: Optional[dict[str, Any]] = None,
    ) -> Optional[PumpDumpSignal]:
        st = self.get_state(snapshot.symbol)
        feat = compute_pump_dump_features(
            snapshot, flows, liquidations, derivatives=derivatives, state=st, cfg=self.config,
        )
        if feat is None:
            return None

        bar = feat.last_closed_15m
        is_new_bar = bar.ts_ms > st.last_bar_ts_ms
        if is_new_bar:
            st.last_bar_ts_ms = bar.ts_ms
            if st.phase in {"IGNITION", "EXPANSION", "SHAKEOUT", "CLIMAX"}:
                qvol = bar.quote_volume if bar.quote_volume is not None else bar.volume * bar.close
                tp = (bar.high + bar.low + bar.close) / 3.0
                st.cum_pv += tp * qvol
                st.cum_v += qvol
                if st.cum_v > 0:
                    st.imp_vwap = st.cum_pv / st.cum_v
                st.poc_bars.append((tp, qvol))
                if len(st.poc_bars) > 120:
                    del st.poc_bars[:-120]
                st.imp_poc = _impulse_poc(st.poc_bars)
                if feat.piv_low is not None and (st.impulse_high is None or bar.high <= st.impulse_high):
                    st.last_protected_hl = feat.piv_low
                if st.impulse_high is None or bar.high > st.impulse_high:
                    st.impulse_high = bar.high
                if st.phase == "IGNITION":
                    st.ignition_bars += 1
            elif st.phase == "DUMP":
                st.dump_bars += 1

        cfg = self.config
        prev_state = st.phase
        base = st.base_price or feat.range_mid or bar.close
        pump_pct = ((st.impulse_high or bar.close) - base) / base * 100.0 if base > 0 else 0.0

        # 1. NEUTRAL / DUMP -> COMPRESSION
        if st.phase in {"NEUTRAL", "DUMP"} and feat.comp_count >= cfg.min_comp_bars and feat.range_high and feat.range_low:
            if not (st.phase == "DUMP" and bar.close < feat.range_low):
                st.phase = "COMPRESSION"
                st.range_high = feat.range_high
                st.range_low = feat.range_low
                st.base_price = feat.range_mid
                st.impulse_high = None
                if (feat.oi_chg_4h or 0.0) >= cfg.oi_chg_4h_comp_pct and self._cooldown_ok(st, "PRE_PUMP_COMPRESSION", feat.as_of_ms, cfg.cooldown_compression_ms):
                    return self._emit(st, feat, "PRE_PUMP_COMPRESSION", "LONG", prev_state, 2, ("BB_KC_SQUEEZE", "OI_4H_ACCUM"), pump_pct)

        # 2. SHORT RELOAD invalidation from DUMP -> EXPANSION
        if st.phase == "DUMP" and st.imp_vwap and st.impulse_high:
            if (bar.close > st.imp_vwap and bar.close > st.impulse_high
                    and (feat.funding_8h_norm or 0.0) <= cfg.funding_8h_reload
                    and (feat.oi_chg_15m or 0.0) > 0):
                inv_id = st.last_dump_signal_id
                st.phase = "EXPANSION"
                st.impulse_high = bar.high
                st.last_protected_hl = feat.piv_low or st.last_protected_hl
                return self._emit(st, feat, "SIGNAL_INVALIDATED_SHORT_RELOAD", "LONG", prev_state, 3, ("RECLAIM_VWAP", "NEW_HIGH", "NEG_FUNDING"), pump_pct, invalidated_by=inv_id)

        # 3. COMPRESSION / NEUTRAL -> IGNITION
        if st.phase in {"COMPRESSION", "NEUTRAL"}:
            broke_range = st.range_high is not None and bar.close > st.range_high
            vol_ok = feat.rvol_15m >= cfg.rvol_ignition or feat.vol_z_15m >= cfg.vol_z_ignition
            delta_ok = (feat.perp_norm_delta_15m or 0.0) > cfg.perp_norm_delta_min
            oi_ok = feat.oi_chg_15m is None or feat.oi_chg_15m >= cfg.oi_chg_15m_ign_pct
            pre_fund_blocked = feat.funding_window_tag == "PRE_30M" and (feat.funding_raw or 0.0) <= -0.0015
            if broke_range and vol_ok and delta_ok and oi_ok and not pre_fund_blocked:
                st.phase = "IGNITION"
                st.base_price = feat.range_mid or st.range_low or bar.open
                st.impulse_high = bar.high
                st.last_protected_hl = st.range_low or feat.piv_low or bar.low
                qvol = bar.quote_volume if bar.quote_volume is not None else bar.volume * bar.close
                tp = (bar.high + bar.low + bar.close) / 3.0
                st.cum_pv = tp * qvol
                st.cum_v = qvol
                st.imp_vwap = tp
                st.poc_bars = [(tp, qvol)]
                st.imp_poc = tp
                st.ignition_bars = 0
                if self._cooldown_ok(st, "PUMP_IGNITION", feat.as_of_ms, cfg.cooldown_ignition_ms):
                    rules = ["BREAK_RANGE", "RVOL_IGNITION", "POS_DELTA"]
                    if feat.liq_short_5m_usd > 0:
                        rules.append("LIQ_SHORT_CLUSTER")
                    if (feat.obi_20 or 0.0) > 0.15:
                        rules.append("OBI_BULL")
                    return self._emit(st, feat, "PUMP_IGNITION", "LONG", prev_state, len(rules), tuple(rules), pump_pct)

        # 4. IGNITION -> EXPANSION or false breakout -> NEUTRAL
        if st.phase == "IGNITION":
            if st.range_high and bar.close < st.range_high and st.ignition_bars <= 3:
                st.phase = "NEUTRAL"
                st.imp_vwap = None
                st.imp_poc = None
            elif st.imp_vwap and bar.close > st.imp_vwap and (st.ignition_bars >= 2 or bar.high >= (st.impulse_high or 0.0)):
                st.phase = "EXPANSION"

        # 5. EXPANSION <-> SHAKEOUT
        if st.phase == "EXPANSION" and st.impulse_high and st.imp_vwap and st.last_protected_hl:
            pullback_pct = (st.impulse_high - bar.low) / st.impulse_high * 100.0
            if (cfg.shakeout_min_pct <= pullback_pct <= cfg.shakeout_max_pct
                    and bar.close >= st.imp_vwap * 0.99
                    and bar.close > st.last_protected_hl
                    and (feat.funding_8h_norm or 0.0) <= cfg.funding_8h_shakeout):
                st.phase = "SHAKEOUT"
                if (feat.perp_norm_delta_15m or 0.0) > cfg.perp_norm_delta_min and self._cooldown_ok(st, "SHAKEOUT_CONTINUATION", feat.as_of_ms, cfg.cooldown_shakeout_ms):
                    return self._emit(st, feat, "SHAKEOUT_CONTINUATION", "LONG", prev_state, 3, ("HOLD_VWAP", "HOLD_HL", "NEG_FUNDING"), pump_pct)
        elif st.phase == "SHAKEOUT":
            if bar.close > (st.imp_vwap or 0.0) and (feat.perp_norm_delta_15m or 0.0) > 0 and feat.rvol_15m >= 1.8:
                st.phase = "EXPANSION"

        # 6. EXPANSION / SHAKEOUT -> CLIMAX
        if st.phase in {"EXPANSION", "SHAKEOUT"} and pump_pct >= cfg.min_pump_pct:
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
            if climax_bar and confirm_rules:
                st.phase = "CLIMAX"
                new_high_override = st.last_climax_high is not None and bar.high >= st.last_climax_high * 1.03
                if new_high_override or self._cooldown_ok(st, "CLIMAX_WARNING", feat.as_of_ms, cfg.cooldown_climax_ms):
                    st.last_climax_high = bar.high
                    return self._emit(st, feat, "CLIMAX_WARNING", "SHORT", prev_state, 1 + len(confirm_rules), ("EFFORT_NO_RESULT", *confirm_rules), pump_pct)

        # 7. CLIMAX / EXPANSION -> DUMP
        if st.phase in {"CLIMAX", "EXPANSION", "SHAKEOUT"} and pump_pct >= cfg.min_pump_pct and st.last_protected_hl and st.imp_vwap:
            mss_bear = bar.close < st.last_protected_hl and bar.close < st.imp_vwap
            delta_bear = (feat.perp_norm_delta_15m or 0.0) < -0.12
            oi_or_liq_bear = (feat.oi_chg_15m is not None and feat.oi_chg_15m <= cfg.oi_chg_15m_exhaust_pct) or feat.liq_long_5m_usd > feat.liq_short_5m_usd
            post_fund_defer = feat.funding_window_tag == "POST_15M" and (feat.funding_raw or 0.0) <= -0.0025
            if mss_bear and delta_bear and oi_or_liq_bear and not post_fund_defer:
                st.phase = "DUMP"
                st.dump_bars = 0
                if self._cooldown_ok(st, "DUMP_CONFIRMATION", feat.as_of_ms, cfg.cooldown_dump_ms):
                    rules = ["MSS_BEAR", "NEG_DELTA", "LIQ_OR_OI_DUMP"]
                    if feat.lvi_bid is not None and feat.lvi_bid < cfg.lvi_bid_warn:
                        rules.append("SLIPPAGE_WARN")
                    sig = self._emit(st, feat, "DUMP_CONFIRMATION", "SHORT", prev_state, len(rules), tuple(rules), pump_pct)
                    st.last_dump_signal_id = sig.signal_id
                    return sig

        # 8. DUMP -> NEUTRAL
        if st.phase == "DUMP" and st.impulse_high and base > 0:
            retrace = (st.impulse_high - bar.close) / max(st.impulse_high - base, 1e-12)
            if retrace >= 0.75 or st.dump_bars > 100:
                st.phase = "NEUTRAL"
                st.imp_vwap = None
                st.imp_poc = None

        return None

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
        pump_pct: float,
        *,
        invalidated_by: Optional[str] = None,
    ) -> PumpDumpSignal:
        st.cooldowns[signal_type] = feat.as_of_ms
        vwap_dist = ((feat.price_last - st.imp_vwap) / st.imp_vwap * 100.0) if st.imp_vwap else None
        poc_dist = ((feat.price_last - st.imp_poc) / st.imp_poc * 100.0) if st.imp_poc else None
        entry_px, sl_px, tp1_px, tp2_px, rr_net = _trade_geometry(
            direction=direction, entry=feat.price_last, st=st, feat=feat,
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
            mss_level=st.last_protected_hl,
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
            rules_matched=rules,
            invalidated_by_signal_id=invalidated_by,
            entry_price=entry_px,
            sl_price=sl_px,
            tp1_price=tp1_px,
            tp2_price=tp2_px,
            rr_net=rr_net,
        )


def _trade_geometry(
    *,
    direction: str,
    entry: float,
    st: SymbolPumpDumpState,
    feat: PumpDumpFeatures,
) -> tuple[float, float, float, float, float]:
    if entry <= 0:
        return 0.0, 0.0, 0.0, 0.0, 0.0
    min_risk = entry * 0.01
    max_risk = entry * 0.08
    if direction == "LONG":
        struct_sl = st.last_protected_hl or st.range_low or feat.range_low
        raw_sl = (struct_sl * 0.995) if struct_sl and struct_sl < entry else entry * 0.97
        risk = max(min_risk, min(max_risk, entry - raw_sl))
        sl = entry - risk
        tp1 = entry + 1.5 * risk
        tp2 = entry + 3.0 * risk
    else:
        struct_sl = st.impulse_high or feat.last_closed_15m.high
        raw_sl = (struct_sl * 1.005) if struct_sl and struct_sl > entry else entry * 1.03
        risk = max(min_risk, min(max_risk, raw_sl - entry))
        sl = entry + risk
        tp1 = st.imp_vwap if st.imp_vwap and st.imp_vwap < entry - 1.2 * risk else entry - 1.5 * risk
        tp2 = st.imp_poc if st.imp_poc and st.imp_poc < tp1 - 0.5 * risk else entry - 3.0 * risk
    est_cost = ((feat.spread_bps or 5.0) / 10_000.0) + 0.001
    risk_pct = abs(entry - sl) / entry + est_cost
    reward_pct = abs(tp1 - entry) / entry - est_cost
    rr_net = reward_pct / risk_pct if risk_pct > 0 else 0.0
    return entry, sl, tp1, tp2, rr_net


def evaluate_outcome_horizon(
    *,
    direction: str,
    entry_price: float,
    candles_1m: Sequence[Candle],
    ts_ms: int,
    horizon_ms: int,
    spread_bps: Optional[float] = None,
    lvi_bid: Optional[float] = None,
    funding_window_tag: str = "NORMAL",
) -> Optional[tuple[float, float, float, str]]:
    """Compute directional (mfe_pct, mae_pct, ret_close_pct, failure_tag) over (ts_ms, ts_ms + horizon_ms]."""
    if entry_price <= 0:
        return None
    window = [c for c in candles_1m if ts_ms < c.ts_ms and c.ts_ms + 60_000 <= ts_ms + horizon_ms]
    if not window:
        return None
    hi = max(c.high for c in window)
    lo = min(c.low for c in window)
    close = window[-1].close
    if direction == "LONG":
        mfe = (hi - entry_price) / entry_price * 100.0
        mae = (lo - entry_price) / entry_price * 100.0
        ret = (close - entry_price) / entry_price * 100.0
    else:
        mfe = (entry_price - lo) / entry_price * 100.0
        mae = (entry_price - hi) / entry_price * 100.0
        ret = (entry_price - close) / entry_price * 100.0

    if ret > 0 and mfe >= 2.0:
        tag = "CLEAN_WIN"
    elif (spread_bps is not None and spread_bps > 25.0) or (lvi_bid is not None and lvi_bid < 0.35):
        tag = "EMPTY_BOOK_SLIPPAGE"
    elif funding_window_tag != "NORMAL" and ret < 0:
        tag = "FUNDING_WINDOW_TRAP"
    elif direction == "SHORT" and mae < -5.0 and ret < 0:
        tag = "STOPPED_BY_SHORT_RELOAD"
    else:
        tag = "NO_FOLLOW_THROUGH"
    return mfe, mae, ret, tag
