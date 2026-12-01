"""Market microstructure observations on closed bars and results from live flows."""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass, field, replace
from statistics import median
from typing import Any, Optional, Sequence

import numpy as np

from core.math_utils import modified_zscore
from core.types import Candle, MarketSnapshot, Zone
from snapshot.store import TIMEFRAME_MS, LiquidationPoint
from strategies.market_context import sampled_oi

# One-minute impulses and delivery deduplication.

SEND_RAW_VOLUME_SPIKE_TO_TELEGRAM = False

@dataclass(frozen=True, slots=True)
class MinuteImpulse:
    symbol: str
    ts_ms: int
    direction: str
    kind: str
    price: float
    turnover: float
    rvol: float
    imbalance: float
    compact_break: bool
    quote_1m: float | None = None
    quote_24h: float | None = None
    trades: int | None = None
    dp1: float | None = None
    dp5: float | None = None
    dp15: float | None = None
    high: float | None = None
    low: float | None = None
    level: float | None = None


@dataclass(frozen=True, slots=True)
class MinuteAlertConfig:
    min_quote_vol_1m_usdt: float = 150_000
    min_quote_vol_1m_spike_usdt: float = 250_000
    min_quote_vol_24h_usdt: float = 10_000_000
    min_creeping_quote_vol_15m_usdt: float = 150_000
    min_trades_1m: int = 80
    min_dp1: float = 0.6
    min_dp5: float = 1.2
    min_creeping_dp15: float = 1.2
    cooldown_ms: int = 900_000
    anti_flip_ms: int = 900_000
    delivery_ttl_ms: int = 120_000
    send_raw_volume_spike_to_telegram: bool = SEND_RAW_VOLUME_SPIKE_TO_TELEGRAM


def minute_delivery_channel(kind, config: MinuteAlertConfig):
    if kind == "WATCH" and not config.send_raw_volume_spike_to_telegram:
        return "internal_trigger"
    return "telegram"


ALERT_PRIORITY = {
    "WATCH": 0, "CREEPING_PUMP": 1, "CREEPING_DUMP": 1,
    "FOLLOW_THROUGH": 2, "BREAKOUT": 3, "CONTINUATION": 4,
}


def merge_minute_alerts(candidates, deadline=None):
    ready = candidates if deadline is None else [row for row in candidates if row["received_ms"] <= deadline]
    winner = max(ready, key=lambda row: (ALERT_PRIORITY[row["kind"]], row["quote_1m"]))
    return winner, [row for row in ready if row["id"] != winner["id"]]


def liquidity_rejection(event, config: MinuteAlertConfig) -> str | None:
    if event["kind"].startswith("CREEPING_"):
        adv = event.get("quote_24h")
        if adv is None:
            return "missing_quote_24h"
        if adv < config.min_quote_vol_24h_usdt:
            return "low_vol_24h"
        if event["turnover"] < config.min_creeping_quote_vol_15m_usdt:
            return "low_vol_15m"
        change = event.get("dp15")
        if change is None:
            return "missing_price_history"
        sign = 1 if event["direction"] == "LONG" else -1
        return "flat_price" if sign * change < config.min_creeping_dp15 else None
    minimum = (config.min_quote_vol_1m_spike_usdt if event["kind"] == "WATCH"
               else config.min_quote_vol_1m_usdt)
    for metric, threshold, reason in (
        ("quote_1m", minimum, "low_vol_1m"),
        ("quote_24h", config.min_quote_vol_24h_usdt, "low_vol_24h"),
        ("trades", config.min_trades_1m, "low_trades_1m"),
    ):
        value = event[metric]
        if value is None:
            return f"missing_{metric}"
        if value < threshold:
            return reason
    dp1, dp5 = event["dp1"], event["dp5"]
    if ((dp1 is not None and abs(dp1) >= config.min_dp1)
            or (dp5 is not None and abs(dp5) >= config.min_dp5)):
        return None
    return "missing_price_history" if dp1 is None or dp5 is None else "flat_price"


class AlertCooldownManager:
    def __init__(self, config: MinuteAlertConfig):
        self.config = config
        self.delivered = {}

    def remember(self, row):
        self.delivered[row["symbol"], row["direction"]] = row

    def reject(self, row, now):
        symbol, side = row["symbol"], row["direction"]
        same = self.delivered.get((symbol, side))
        opposite = self.delivered.get((symbol, "SHORT" if side == "LONG" else "LONG"))
        if same and now - same["ts_ms"] < self.config.cooldown_ms:
            sign = 1 if side == "LONG" else -1
            progressed = sign * (row["price"] - same["price"]) > 0
            new_stage = ALERT_PRIORITY[row["kind"]] > ALERT_PRIORITY[same["kind"]]
            confirmed_upgrade = row["kind"] == "BREAKOUT" and same["kind"] == "WATCH"
            if not (confirmed_upgrade or (progressed and new_stage)):
                return "cooldown_same_dir"
        if opposite and now - opposite["ts_ms"] < self.config.anti_flip_ms:
            extreme = opposite["high"] if side == "LONG" else opposite["low"]
            breaks = extreme is not None and (row["price"] > extreme if side == "LONG" else row["price"] < extreme)
            if (not breaks or row["quote_1m"] < 2 * opposite["quote_1m"]
                    or row["dp1"] is None or abs(row["dp1"]) < 1.2):
                return "anti_flip"
        return None


@dataclass(frozen=True, slots=True)
class MinuteBaseline:
    turnover: float
    high: float
    low: float
    recent_high: float
    recent_low: float
    end_ms: int

    @classmethod
    def from_bars(cls, bars):
        start = next((i + 1 for i in range(len(bars) - 2, -1, -1)
                      if bars[i + 1].ts_ms - bars[i].ts_ms != 60_000), 0)
        bars = tuple(bars)[start:]
        if len(bars) < 45:
            return None
        volumes = [b.quote_volume for b in bars]
        if any(v is None or v < 0 for v in volumes):
            return None
        base = median(volumes)
        if base <= 0:
            return None
        recent = bars[-3:]
        return cls(base, max(b.high for b in bars), min(b.low for b in bars),
                   max(b.high for b in recent), min(b.low for b in recent), bars[-1].ts_ms + 60_000)

    def follow_through(self, symbol, bar, stamp, breakout, history):
        age = stamp - breakout["ts_ms"]
        if bar.ts_ms != self.end_ms or not 60_000 <= age <= 2_700_000 or len(history) < 2:
            return None
        if (history[-1].ts_ms != bar.ts_ms - 60_000
                or history[-2].ts_ms != bar.ts_ms - 120_000):
            return None
        direction = breakout["direction"]
        sign = 1 if direction == "LONG" else -1
        anchor = breakout["price"]
        q, buy = bar.quote_volume, bar.taker_buy_quote
        if q is None or buy is None or not 0 <= buy <= q or q <= 0:
            return None
        delta = 2 * buy / q - 1
        # Three consecutive closes must hold the breakout; require fresh directional participation.
        if (age <= 900_000
                and all(sign * (c.close - anchor) > 0 for c in (history[-2], history[-1], bar))
                and q >= max(50_000, 2 * self.turnover)
                and sign * (bar.close / anchor - 1) >= 0.02 and sign * delta > 0):
            return MinuteImpulse(symbol, stamp, direction, "FOLLOW_THROUGH", bar.close, q,
                                 q / self.turnover, delta, False, level=anchor)
        # Require a compact range before the fresh breakout.
        boundary = self.high if sign == 1 else self.low
        recent = (history[-3], history[-2], history[-1]) if len(history) >= 3 else ()
        consolidated = bool(recent) and recent[0].ts_ms == bar.ts_ms - 180_000 and (
            min(c.low for c in recent) > 0
        ) and (
            max(c.high for c in recent) / min(c.low for c in recent) <= 1.03
        )
        if (consolidated and sign * (bar.close - boundary) > 0
                and sign * (bar.close / anchor - 1) >= 0.015
                and q >= max(50_000, 3 * self.turnover) and sign * delta >= 0.12):
            return MinuteImpulse(symbol, stamp, direction, "CONTINUATION", bar.close, q,
                                 q / self.turnover, delta, False, level=boundary)
        return None

    def evaluate(self, symbol: str, bar: Candle, stamp: int, closed: bool):
        q, buy = bar.quote_volume, bar.taker_buy_quote
        if (bar.ts_ms != self.end_ms or not bar.open > 0 or q is None or buy is None
                or not 0 <= buy <= q or q < max(10_000, 8 * self.turnover)):
            return None
        delta = 2 * buy / q - 1
        move = bar.close / bar.open - 1
        sign = 1 if move > 0 else -1
        min_delta = 0.15 if sign == -1 else 0.18
        if sign * delta < min_delta or sign * move < 0.005:
            return None
        direction = "LONG" if sign == 1 else "SHORT"
        boundary = self.high if sign == 1 else self.low
        breakout = sign * (bar.close - boundary) > 0
        min_move = 0.012 if sign == -1 else 0.015
        confirmed = closed and breakout and sign * move >= min_move and q >= 75_000
        compact = self.recent_low > 0 and self.recent_high / self.recent_low <= 1.03
        return MinuteImpulse(symbol, stamp, direction, "BREAKOUT" if confirmed else "WATCH",
                             bar.close, q, q / self.turnover, delta, compact and breakout, level=boundary)


def detect_creeping_impulse(
    symbol: str,
    history: Sequence[Candle],
    bar: Candle,
    stamp: int,
    baseline_turnover: float,
    *,
    btc_return_15m: float | None = None,
) -> MinuteImpulse | None:
    """Detect gradual multi-minute dumps/pumps via winsorized CUSUM + Kaufman ER."""
    bars = (*history, bar)
    if len(bars) < 30 or baseline_turnover <= 0 or bar.close <= 0:
        return None
    recent = bars[-31:]
    returns = []
    for prev, curr in zip(recent, recent[1:]):
        if prev.close <= 0 or curr.close <= 0 or curr.ts_ms - prev.ts_ms != 60_000:
            return None
        returns.append(curr.close / prev.close - 1.0)
    if len(returns) < 15:
        return None

    # Winsorized slow EWMA volatility prevents self-blinding during a trend.
    alpha = 2.0 / 61.0
    sigma = max(0.0010, median(abs(r) for r in returns[:15]) * 1.2533)
    s_pos_fast = s_neg_fast = 0.0
    s_pos_slow = s_neg_slow = 0.0
    for r in returns:
        z = max(-3.5, min(3.5, r / sigma))
        s_pos_fast = max(0.0, s_pos_fast + z - 0.35)
        s_neg_fast = max(0.0, s_neg_fast - z - 0.35)
        s_pos_slow = max(0.0, s_pos_slow + z - 0.20)
        s_neg_slow = max(0.0, s_neg_slow - z - 0.20)
        sigma = max(0.0010, (1.0 - alpha) * sigma + alpha * 1.2533 * min(abs(r), 3.0 * sigma))

    def _er(window: Sequence[Candle]) -> float:
        path = abs(window[0].close - window[0].open) + sum(
            abs(b.close - a.close) for a, b in zip(window, window[1:])
        )
        return abs(window[-1].close - window[0].open) / path if path > 0 else 0.0

    w15 = bars[-15:]
    w30 = bars[-30:]
    er15, er30 = _er(w15), _er(w30)
    if any(b.quote_volume is None or b.taker_buy_quote is None
           or not 0 <= b.taker_buy_quote <= b.quote_volume for b in w15):
        return None
    q15 = sum(b.quote_volume for b in w15)
    buy15 = sum(b.taker_buy_quote for b in w15)
    if q15 < 150_000:
        return None
    rvol15 = (q15 / 15.0) / baseline_turnover
    if rvol15 < 1.30:
        return None
    di15 = (2.0 * buy15 / q15 - 1.0) if q15 > 0 else 0.0

    hi60 = max(b.high for b in bars[-60:])
    lo60 = min(b.low for b in bars[-60:])
    prior_open = history[-15].open
    prior_return = history[-1].close / prior_open - 1.0 if prior_open > 0 else 0.0

    # Check creeping dump (SHORT)
    red15 = sum(1 for b in w15 if b.close < b.open) / len(w15)
    red30 = sum(1 for b in w30 if b.close < b.open) / len(w30)
    dd60 = bar.close / hi60 - 1.0 if hi60 > 0 else 0.0
    fast_dump = s_neg_fast >= 7.5 and er15 >= 0.42 and red15 >= 0.65
    slow_dump = s_neg_slow >= 9.5 and er30 >= 0.35 and red30 >= 0.60
    if (fast_dump or slow_dump) and dd60 <= -0.045 and di15 <= -0.06:
        if btc_return_15m is not None and (prior_return - btc_return_15m) > -0.020:
            return None
        return MinuteImpulse(symbol, stamp, "SHORT", "CREEPING_DUMP", bar.close, q15, rvol15, di15, False)

    # Check creeping pump (LONG)
    green15 = sum(1 for b in w15 if b.close > b.open) / len(w15)
    green30 = sum(1 for b in w30 if b.close > b.open) / len(w30)
    rally60 = bar.close / lo60 - 1.0 if lo60 > 0 else 0.0
    fast_pump = s_pos_fast >= 7.5 and er15 >= 0.42 and green15 >= 0.65
    slow_pump = s_pos_slow >= 9.5 and er30 >= 0.35 and green30 >= 0.60
    if (fast_pump or slow_pump) and rally60 >= 0.045 and di15 >= 0.06:
        if btc_return_15m is not None and (prior_return - btc_return_15m) < 0.020:
            return None
        return MinuteImpulse(symbol, stamp, "LONG", "CREEPING_PUMP", bar.close, q15, rvol15, di15, False)

    return None


# One-minute post-breakout continuation.

MINUTE = 60_000
WATCH_MINUTES = 60
OUTCOME_MINUTES = (15, 60)
HISTORY_MINUTES = WATCH_MINUTES + max(OUTCOME_MINUTES) + 5
RULE_VERSION = 5
BREAKOUT_LEVEL_TF = "1m"

LABELS = {
    "EXHAUSTION": "Покупки ослабли",
    "SWEEP": "Прокол поддержки",
    "RECLAIM": "Поддержку выкупили",
    "BREAKDOWN": "Закрытие ниже поддержки",
    "RETEST_FAILED": "Отскок под поддержкой",
    "NEW_HIGH": "Максимум обновлён",
    "AMBIGUOUS": "Максимум и поддержка в одной свече",
}


SHORT_LABELS = {
    "BOUNCE": "Отскок под поддержкой",
    "EXHAUSTION": "Продажи ослабли", "SWEEP": "Прокол сопротивления",
    "RECLAIM": "Цена вернулась под сопротивление",
    "BREAKDOWN": "Закрытие выше сопротивления",
    "RETEST_FAILED": "Не удалось вернуться под сопротивление",
    "NEW_LOW": "Минимум обновлён", "AMBIGUOUS": "Минимум и сопротивление в одной свече",
}


@dataclass(frozen=True, slots=True)
class BreakoutUpdate:
    kind: str
    ts_ms: int
    price: float
    peak: float
    support: float
    delta: float | None
    vwap: float | None
    direction: str = "LONG"
    level_tf: str = BREAKOUT_LEVEL_TF


def observe_breakout(
    candles: tuple[Candle, ...], breakout_ms: int, direction: str = "LONG",
    *, breakout_level: float | None = None,
) -> tuple[list[BreakoutUpdate], dict[int, Candle]]:
    start = breakout_ms // MINUTE * MINUTE - MINUTE
    bars = {bar.ts_ms: bar for bar in candles if bar.ts_ms >= start}
    updates = []
    if direction not in {"LONG", "SHORT"}:
        raise ValueError("Unknown breakout direction")
    signed = bars
    sign = 1 if direction == "LONG" else -1
    if sign < 0:
        signed = {ts: replace(bar, open=-bar.open, high=-bar.low, low=-bar.high, close=-bar.close)
                  for ts, bar in bars.items()}
    peak_bar = signed.get(start)
    if peak_bar is None:
        return updates, bars
    peak = peak_bar.high
    volume = turnover = 0.0
    trough = None
    support = None
    below = False
    awaiting_retest = False
    exhausted = broken = retested = swept = reclaimed = False
    previous = peak_bar
    bounced = False
    for offset in range(WATCH_MINUTES + 1):
        bar = signed.get(start + offset * MINUTE)
        if bar is None:
            break
        if bar.quote_volume is not None and bar.volume > 0:
            volume += bar.volume
            turnover += bar.quote_volume
        delta = (
            (2.0 * bar.taker_buy_quote - bar.quote_volume) / bar.quote_volume
            if bar.quote_volume and bar.taker_buy_quote is not None else None
        )
        delta = sign * delta if delta is not None else None
        kind = None
        if support is None:
            if bar.high > peak:
                peak = bar.high
                trough = None
                exhausted = False
            elif offset:
                if trough is None or bar.low < trough.low:
                    trough = bar
                if trough.low <= peak - .02 * abs(peak):
                    if bar.ts_ms > trough.ts_ms and bar.close > trough.high:
                        support = trough.low
                    elif not exhausted and bar.close <= peak - .02 * abs(peak) and delta is not None and delta < 0:
                        kind = "EXHAUSTION"
                        exhausted = True
        elif bar.high > peak:
            kind = "AMBIGUOUS" if bar.low < support else "NEW_HIGH"
        elif bar.close < support:
            if not broken:
                kind = "BREAKDOWN"
                broken = True
                awaiting_retest = True
            elif (awaiting_retest and bar.open <= support <= bar.high and not retested
                  and (sign > 0 or bar.close < previous.close)):
                kind = "RETEST_FAILED"
                retested = True
            below = True
        elif bar.close == support:
            if below:
                awaiting_retest = True
        elif bar.close > support:
            if below:
                if not reclaimed:
                    kind = "RECLAIM"
                    reclaimed = True
                below = False
                broken = retested = reclaimed = swept = awaiting_retest = False
            elif bar.low < support and not swept:
                kind = "SWEEP"
                swept = True

        if kind is not None:
            level = support if support is not None else trough.low
            output_kind = "NEW_LOW" if sign < 0 and kind == "NEW_HIGH" else kind
            updates.append(BreakoutUpdate(output_kind, bar.ts_ms + MINUTE, sign * bar.close,
                                          sign * peak, sign * level, sign * delta if delta is not None else None,
                                          turnover / volume if volume else None, direction))
        # Signed SHORT prices fall on an actual upward bounce. The low must
        # already exist before this candle, and the close must move toward support.
        if (sign < 0 and offset and not bounced and breakout_level is not None
                and peak_bar.close > -breakout_level and bar.high <= peak
                and -breakout_level < bar.close < min(previous.close, bar.open)
                and bar.close < peak):
            updates.append(BreakoutUpdate("BOUNCE", bar.ts_ms + MINUTE, -bar.close,
                                          -peak, breakout_level, -delta if delta is not None else None,
                                          turnover / volume if volume else None, direction))
            bounced = True
        if kind in {"NEW_HIGH", "AMBIGUOUS"}:
            # A fresh high invalidates these levels and starts the next swing.
            peak = bar.high
            support = trough = None
            below = awaiting_retest = False
            exhausted = broken = retested = swept = reclaimed = False
        previous = bar
    return updates, bars


def breakout_outcomes(
    bars: dict[int, Candle], available_ms: int, as_of_ms: int, direction: str = "LONG",
) -> dict[str, dict]:
    reference = (available_ms + MINUTE - 1) // MINUTE * MINUTE
    outcomes = {}
    for minutes in OUTCOME_MINUTES:
        end = reference + minutes * MINUTE
        if as_of_ms < end:
            continue
        window = [bars.get(t) for t in range(reference, end, MINUTE)]
        if any(bar is None for bar in window):
            outcomes[f"{minutes}m"] = {"status": "DATA_GAP"}
            continue
        entry = window[0].open
        if entry <= 0:
            continue
        side = "short" if direction == "LONG" else "long"
        sign = -1 if side == "short" else 1
        best = min(bar.low for bar in window) if sign < 0 else max(bar.high for bar in window)
        worst = max(bar.high for bar in window) if sign < 0 else min(bar.low for bar in window)
        outcomes[f"{minutes}m"] = {
            "status": "OK",
            "entry_ts_ms": reference,
            "entry": entry,
            f"{side}_return_pct": 100 * sign * (window[-1].close / entry - 1),
            f"{side}_mfe_pct": max(0.0, 100 * sign * (best / entry - 1)),
            f"{side}_mae_pct": min(0.0, 100 * sign * (worst / entry - 1)),
        }
    return outcomes


# Fifteen-minute phase transitions.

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
    standalone_dump_pct: float = 8.0
    min_liquidation_turnover_fraction: float = 0.0001
    calculation_version: int = 4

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
    poc_bars: list[tuple[float, float, float]] = field(default_factory=list)
    last_bar_ts_ms: int = 0
    last_close: Optional[float] = None
    ignition_bars: int = 0
    dump_bars: int = 0
    last_dump_signal_id: Optional[str] = None
    last_climax_high: Optional[float] = None
    compression_notified_start_ms: Optional[int] = None
    cooldowns: dict[str, int] = field(default_factory=dict)
    bid_depth_history: list[float] = field(default_factory=list)

    @property
    def move_pct(self) -> Optional[float]:
        reference = self.impulse_high or self.last_close
        return (reference / self.base_price - 1) * 100 if reference and self.base_price else None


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
) -> Optional[PumpDumpFeatures]:
    as_of_ms = snapshot.as_of_ms
    bars_15m = _closed_bars(snapshot.candles_15m, TIMEFRAME_MS["15m"], as_of_ms)
    bars_1h = _closed_bars(snapshot.candles_1h, TIMEFRAME_MS["1h"], as_of_ms)
    if len(bars_15m) < 15 or snapshot.price is None or snapshot.price <= 0:
        return None

    last_15m = bars_15m[-1]
    if as_of_ms - last_15m.ts_ms >= 2 * TIMEFRAME_MS["15m"]:
        return None
    comp_source = bars_1h
    comp_count, r_high, r_low, r_mid = (
        compression_stats if compression_stats is not None else _compression_stats(comp_source, cfg)
    )
    rvol_15m, vol_z_15m = _rvol_and_z(bars_15m, cfg.vol_len)

    span = max(last_15m.high - last_15m.low, 1e-12)
    eff_ratio = abs(last_15m.close - last_15m.open) / span
    upper_wick = max(0.0, last_15m.high - max(last_15m.open, last_15m.close)) / span

    candle_close_ms = last_15m.ts_ms + TIMEFRAME_MS["15m"]
    oi_coin, oi_15m, oi_1h, oi_4h = quantity_oi_deltas(oi_samples, min(oi_as_of_ms, as_of_ms) if oi_as_of_ms is not None else candle_close_ms)
    venue = (derivatives or {}).get("venues", {}).get("binanceusdm", {})
    funding_ts = venue.get("funding_observed_at_ms")
    fresh_funding = funding_ts is not None and 0 <= as_of_ms - funding_ts <= 300_000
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
        compression_started_at_ms=comp_source[-comp_count].ts_ms if 0 < comp_count <= len(comp_source) else None,
        range_high=r_high,
        range_low=r_low,
        range_mid=r_mid,
        rvol_15m=rvol_15m,
        vol_z_15m=vol_z_15m,
        eff_ratio=eff_ratio,
        upper_wick=upper_wick,
        oi_coin=oi_coin,
        oi_usd=venue.get("oi_usd") if oi_coin is not None else None,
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
    )


class PumpDumpEngine:
    """Per-symbol deterministic state machine emitting pump/squeeze/dump signals."""

    def __init__(self, config: PumpDumpConfig = PumpDumpConfig(), *, observation_only: bool = False) -> None:
        self.config = config
        self.observation_only = observation_only
        self.states: dict[str, SymbolPumpDumpState] = {}

    def get_state(self, symbol: str) -> SymbolPumpDumpState:
        if symbol not in self.states:
            self.states[symbol] = SymbolPumpDumpState(symbol=symbol)
        return self.states[symbol]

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
        feat = compute_pump_dump_features(
            snapshot, spot_flow, liquidations, derivatives=derivatives, oi_samples=oi_samples, state=st, cfg=self.config,
            oi_as_of_ms=oi_as_of_ms,
        )
        return self.evaluate_features(snapshot.symbol, snapshot.as_of_ms, feat)

    def evaluate_features(
        self, symbol: str, as_of_ms: int, feat: Optional[PumpDumpFeatures],
    ) -> Optional[PumpDumpSignal]:
        """Advance one symbol using features observed at the given decision time."""
        st = self.get_state(symbol)
        if feat is None:
            if as_of_ms - st.last_bar_ts_ms >= 2 * TIMEFRAME_MS["15m"]:
                self.reset_phase(st)
            return None
        if feat.symbol != symbol or feat.as_of_ms != as_of_ms:
            raise ValueError("Несовпадение символа или времени признаков Pump/Dump")

        bar = feat.last_closed_15m
        is_new_bar = bar.ts_ms > st.last_bar_ts_ms
        if is_new_bar:
            if st.last_bar_ts_ms and bar.ts_ms - st.last_bar_ts_ms > TIMEFRAME_MS["15m"]:
                self.reset_phase(st)
            st.last_bar_ts_ms = bar.ts_ms
            st.last_close = bar.close
            if st.phase in {"IGNITION", "EXPANSION", "SHAKEOUT", "CLIMAX"}:
                volume = bar.volume
                st.cum_pv += _bar_notional(bar)
                st.cum_v += volume
                if st.cum_v > 0:
                    st.imp_vwap = st.cum_pv / st.cum_v
                st.poc_bars.append((bar.low, bar.high, volume))
                if len(st.poc_bars) > 120:
                    del st.poc_bars[:-120]
                st.imp_poc = _impulse_poc(st.poc_bars)
                if (feat.piv_low is not None and feat.piv_low > (st.last_protected_hl or 0)
                        and feat.piv_low < bar.close):
                    st.last_protected_hl = feat.piv_low
                if st.impulse_high is None or bar.high > st.impulse_high:
                    st.impulse_high = bar.high
                if st.phase == "IGNITION":
                    st.ignition_bars += 1
            elif st.phase == "DUMP":
                st.dump_bars += 1

        if not is_new_bar:
            return None

        cfg = self.config
        prev_state = st.phase
        base = st.base_price or feat.range_mid or bar.close
        pump_pct = ((st.impulse_high or bar.close) - base) / base * 100.0 if base > 0 else 0.0

        if st.phase == "COMPRESSION" and (
            feat.comp_count < cfg.min_comp_bars or bar.close < (st.range_low or 0)
        ):
            broke_up = st.range_high is not None and bar.close > st.range_high
            if not broke_up:
                self.reset_phase(st)

        # 1. NEUTRAL -> COMPRESSION
        if st.phase == "NEUTRAL" and prev_state == "NEUTRAL" and feat.comp_count >= cfg.min_comp_bars and feat.range_high and feat.range_low:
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
                st.base_price = st.base_price or bar.open
                st.impulse_high = bar.high
                st.last_protected_hl = st.range_low or feat.piv_low or bar.low
                volume = bar.volume
                st.cum_pv = _bar_notional(bar)
                st.cum_v = volume
                st.imp_vwap = st.cum_pv / volume if volume > 0 else None
                st.poc_bars = [(bar.low, bar.high, volume)]
                st.imp_poc = _impulse_poc(st.poc_bars)
                st.ignition_bars = 0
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
            elif st.imp_vwap and bar.close > st.imp_vwap and (st.ignition_bars >= 2 or bar.high >= (st.impulse_high or 0.0)):
                st.phase = "EXPANSION"

        # 5. EXPANSION <-> SHAKEOUT
        if st.phase == "EXPANSION" and st.impulse_high and st.imp_vwap and st.last_protected_hl:
            pullback_pct = (st.impulse_high - bar.low) / st.impulse_high * 100.0
            if (cfg.shakeout_min_pct <= pullback_pct <= cfg.shakeout_max_pct
                    and bar.close >= st.imp_vwap * 0.99
                    and bar.close > st.last_protected_hl
                    and (feat.funding_8h_norm or 0.0) <= cfg.funding_8h_shakeout
                    and (feat.perp_norm_delta_15m or 0.0) > cfg.perp_norm_delta_min):
                st.phase = "SHAKEOUT"
                if self._cooldown_ok(st, "SHAKEOUT_CONTINUATION", feat.as_of_ms, cfg.cooldown_shakeout_ms):
                    return self._emit(st, feat, "SHAKEOUT_CONTINUATION", "LONG", prev_state, 3, ("HOLD_VWAP", "HOLD_HL", "NEG_FUNDING"))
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
                    return self._emit(st, feat, "CLIMAX_WARNING", "SHORT", prev_state, 1 + len(confirm_rules), ("CLIMAX_VOLUME_REVERSAL", *confirm_rules))

        oi_exhausted = feat.oi_chg_15m is not None and feat.oi_chg_15m <= cfg.oi_chg_15m_exhaust_pct
        net_long_liquidations = feat.liq_long_5m_usd - feat.liq_short_5m_usd
        liquidation_confirmed = bool(
            feat.quote_volume_5m and net_long_liquidations >=
            feat.quote_volume_5m * cfg.min_liquidation_turnover_fraction
        )
        # 7. CLIMAX / EXPANSION -> DUMP
        if st.phase in {"CLIMAX", "EXPANSION", "SHAKEOUT"} and pump_pct >= cfg.min_pump_pct and st.last_protected_hl and st.imp_vwap:
            mss_bear = bar.close < st.last_protected_hl and bar.close < st.imp_vwap
            delta_bear = (feat.perp_norm_delta_15m or 0.0) < -0.12
            oi_or_liq_bear = oi_exhausted or liquidation_confirmed
            post_fund_defer = feat.funding_window_tag == "POST_15M" and (feat.funding_8h_norm or 0.0) <= -0.0025
            if mss_bear and delta_bear and oi_or_liq_bear and not post_fund_defer:
                st.phase = "DUMP"
                st.dump_bars = 0
                if self._cooldown_ok(st, "DUMP_CONFIRMATION", feat.as_of_ms, cfg.cooldown_dump_ms):
                    rules = ["MSS_BEAR", "NEG_DELTA", "OI_EXHAUSTION" if oi_exhausted else "OBSERVED_LIQ_TURNOVER"]
                    if feat.lvi_bid is not None and feat.lvi_bid < cfg.lvi_bid_warn:
                        rules.append("SLIPPAGE_WARN")
                    sig = self._emit(st, feat, "DUMP_CONFIRMATION", "SHORT", prev_state, len(rules), tuple(rules))
                    st.last_dump_signal_id = sig.signal_id
                    return sig

        # Standalone selloff from an established range or a neutral market.
        drop_pct = (bar.open - bar.close) / bar.open * 100 if bar.open > 0 else 0
        if (prev_state in {"NEUTRAL", "COMPRESSION"} and st.phase in {"NEUTRAL", "COMPRESSION"}
                and drop_pct >= cfg.standalone_dump_pct
                and (feat.rvol_15m >= cfg.rvol_ignition or feat.vol_z_15m >= cfg.vol_z_ignition)
                and (feat.perp_norm_delta_15m or 0) < -0.12
                and (oi_exhausted or liquidation_confirmed)
                and not (feat.funding_window_tag == "POST_15M" and (feat.funding_8h_norm or 0) <= -0.0025)):
            self.reset_phase(st)
            st.phase = "DUMP"
            st.base_price = bar.open
            if self._cooldown_ok(st, "DUMP_CONFIRMATION", feat.as_of_ms, cfg.cooldown_dump_ms):
                rules = ("STANDALONE_SELLOFF", "VOLUME_SPIKE", "NEG_TAKER_DELTA",
                         "OI_EXHAUSTION" if oi_exhausted else "OBSERVED_LIQ_TURNOVER")
                sig = self._emit(st, feat, "DUMP_CONFIRMATION", "SHORT", prev_state, len(rules), rules)
                st.last_dump_signal_id = sig.signal_id
                return sig

        if (st.phase in {"EXPANSION", "SHAKEOUT", "CLIMAX"} and
                ((st.base_price and bar.close <= st.base_price) or
                 (st.last_protected_hl and bar.close < st.last_protected_hl
                  and pump_pct < cfg.min_pump_pct))):
            self.reset_phase(st)

        if prev_state == "IGNITION" and st.phase == "EXPANSION":
            return self._emit(st, feat, "PUMP_EXPANSION", "LONG", prev_state, 2, ("HOLD_VWAP", "EXPANSION_CONFIRMED"))

        # 8. DUMP -> NEUTRAL
        if st.phase == "DUMP":
            retrace = ((st.impulse_high - bar.close) / (st.impulse_high - base)
                       if st.impulse_high and st.impulse_high > base > 0 else 0)
            if retrace >= 0.75 or st.dump_bars > 100 or (not st.impulse_high and bar.close >= base):
                self.reset_phase(st)

        return None

    @staticmethod
    def reset_phase(st: SymbolPumpDumpState) -> None:
        fresh = SymbolPumpDumpState(st.symbol)
        for name in ("phase", "base_price", "range_high", "range_low", "impulse_high",
                     "last_protected_hl", "cum_pv", "cum_v", "imp_vwap", "imp_poc",
                     "poc_bars", "ignition_bars", "dump_bars", "last_dump_signal_id", "last_climax_high"):
            setattr(st, name, getattr(fresh, name))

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
        pump_pct = st.move_pct or 0.0
        vwap_dist = ((feat.price_last - st.imp_vwap) / st.imp_vwap * 100.0) if st.imp_vwap else None
        poc_dist = ((feat.price_last - st.imp_poc) / st.imp_poc * 100.0) if st.imp_poc else None
        entry_px = feat.price_last
        sl_px = tp1_px = tp2_px = rr_net = None
        if not self.observation_only and direction in {"LONG", "SHORT"}:
            quote = feat.ask1 if direction == "LONG" else feat.bid1
            entry = quote if quote and feat.spread_bps is not None else feat.price_last
            entry_px, sl_px, tp1_px, tp2_px, rr_net = _trade_geometry(
                direction=direction, entry=entry, st=st, feat=feat,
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
        tp2 = st.imp_poc if st.imp_poc and st.imp_poc < tp1 - 0.5 * risk else (entry - 3.0 * risk if entry - 3.0 * risk < tp1 else tp1 * 0.99)
    spread = feat.spread_bps
    est_cost = (spread / 20_000 if spread is not None else 0.0005) + 0.001
    risk_pct = abs(entry - sl) / entry + est_cost
    reward_pct = abs(tp1 - entry) / entry - est_cost
    rr_net = reward_pct / risk_pct if risk_pct > 0 else 0.0
    return entry, sl, tp1, tp2, rr_net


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
    hi = max(entry_price, max(c.high for c in window))
    lo = min(entry_price, min(c.low for c in window))
    close = window[-1].close
    long = direction == "LONG"
    mfe = ((hi - entry_price) if long else (entry_price - lo)) / entry_price * 100
    mae = ((lo - entry_price) if long else (entry_price - hi)) / entry_price * 100
    ret = (close - entry_price) / entry_price * (100 if long else -100)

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


# Flow and volatility diagnostics.

@dataclass(frozen=True, slots=True)
class AnomalyFrame:
    snapshot: MarketSnapshot
    price_change: Optional[float] = None
    price_history: Optional[tuple[float, ...]] = None
    oi_delta_pct: Optional[float] = None
    oi_history: Optional[tuple[float, ...]] = None
    rush_usd: Optional[float] = None
    rush_history_usd: Optional[tuple[float, ...]] = None
    whale_usd: Optional[float] = None
    whale_history_usd: Optional[tuple[float, ...]] = None
    liq_cascade_usd: Optional[float] = None
    liq_history_usd: Optional[tuple[float, ...]] = None


@dataclass(frozen=True, slots=True)
class DetectedAnomaly:
    event_id: str
    symbol: str
    ts_ms: int
    kind: str
    z_score: float
    value_usd: Optional[float]
    threshold: float
    in_zone: bool
    nearest_zone_id: Optional[str]
    zone_distance_atr: Optional[float]
    zone_map_available: bool
    nearest_zone_label: Optional[str]
    context: Optional[dict] = None


def detect_market_anomalies(snapshot, zones, oi_samples):
    bars = snapshot.candles_1m or ()
    price_end = bars[-1].ts_ms + 60_000 if bars else 0
    returns = tuple((b.close - a.close) / a.close for a, b in zip(bars, bars[1:])
                    if a.close > 0 and b.ts_ms - a.ts_ms == 60_000)
    price_change = (returns[-1] if returns and len(bars) >= 2
                    and bars[-1].ts_ms - bars[-2].ts_ms == 60_000
                    and 0 <= snapshot.as_of_ms - price_end < 120_000 else None)
    step = 300_000
    oi_end = snapshot.as_of_ms // step * step
    points = sampled_oi(oi_samples, oi_end, step, 48)
    changes = tuple(b / a - 1 for (_, a), (_, b) in zip(points, points[1:]))
    oi_change = changes[-1] if len(changes) >= 21 and abs(changes[-1]) >= 0.001 else None
    frame = AnomalyFrame(snapshot, price_change=price_change, price_history=returns[:-1],
                         oi_delta_pct=oi_change, oi_history=changes[:-1])
    detected = AnomalyDetector().detect(frame, zones)
    result = []
    for item in detected:
        stamp = oi_end if item.kind == "oi_z" else price_end
        kind = "oi_qty_5m_z" if item.kind == "oi_z" else item.kind
        context = {
            **(item.context or {}),
            "evaluated_ms": snapshot.as_of_ms,
            "price_close": bars[-1].close if price_change is not None else None,
            "price_change_1m": price_change,
            "oi_change_5m": oi_change,
        }
        result.append(replace(item, event_id=f"{item.symbol}:{stamp}:{kind}", ts_ms=stamp, kind=kind,
                              context=context))
    return tuple(result)


class AnomalyDetector:
    """Detect only robust outliers; dollar flows are standardized to ADV when available."""

    def __init__(self, *, min_history: int = 20, zone_atr_multiple: float = 0.25) -> None:
        if min_history < 2 or zone_atr_multiple < 0:
            raise ValueError("min_history >= 2 и zone_atr_multiple >= 0 обязательны")
        self.min_history = min_history
        self.zone_atr_multiple = zone_atr_multiple

    def threshold(self, snapshot: MarketSnapshot) -> float:
        """Raise the z threshold in high volatility/deep-liquidity regimes, lower it otherwise."""
        threshold = 3.5
        if snapshot.price is not None and snapshot.price > 0 and snapshot.atr_15m is not None:
            volatility = snapshot.atr_15m / snapshot.price
            threshold += min(0.75, max(-0.75, 20.0 * (volatility - 0.02)))
        if snapshot.adv_24h is not None and snapshot.adv_24h > 0:
            liquidity_adjustment = 0.15 * (math.log10(snapshot.adv_24h) - 9.0)
            threshold += min(0.5, max(-0.5, liquidity_adjustment))
        return min(5.0, max(2.0, threshold))

    def detect(
        self,
        frame: AnomalyFrame,
        zones: Optional[Sequence[Zone]] = None,
    ) -> tuple[DetectedAnomaly, ...]:
        snapshot = frame.snapshot
        active_zones = tuple(
            zone for zone in (zones if zones is not None else (snapshot.zones or ()))
            if zone.is_active
            and zone.extreme_ts is not None
            and zone.confirmed_at is not None
            and zone.extreme_ts <= zone.confirmed_at <= snapshot.as_of_ms
        )
        zone_map_available = zones is not None or snapshot.zones is not None
        threshold = self.threshold(snapshot)
        metrics = (
            ("price_z", frame.price_change, frame.price_history, None, False),
            ("oi_z", frame.oi_delta_pct, frame.oi_history, None, False),
            ("rush_z", frame.rush_usd, frame.rush_history_usd, frame.rush_usd, True),
            ("whales", frame.whale_usd, frame.whale_history_usd, frame.whale_usd, True),
            ("liq_cascade", frame.liq_cascade_usd, frame.liq_history_usd, frame.liq_cascade_usd, True),
        )
        results = []
        for kind, current, history, value_usd, normalize_dollars in metrics:
            if current is None or history is None:
                continue
            current_value, history_values = current, history
            adv = snapshot.adv_24h
            if normalize_dollars and adv is not None and math.isfinite(adv) and adv > 0:
                current_value = current / adv
                history_values = tuple(value / adv for value in history)
            z_score = modified_zscore(current_value, history_values, self.min_history)
            if z_score is None or abs(z_score) < threshold:
                continue
            nearest, distance, in_zone = self._nearest_zone(snapshot.price, snapshot.atr_15m, active_zones)
            results.append(DetectedAnomaly(
                event_id=f"{snapshot.symbol}:{snapshot.as_of_ms}:{kind}",
                symbol=snapshot.symbol,
                ts_ms=snapshot.as_of_ms,
                kind=kind,
                z_score=z_score,
                value_usd=value_usd,
                threshold=threshold,
                in_zone=in_zone,
                nearest_zone_id=nearest.zone_id if nearest else None,
                zone_distance_atr=distance,
                zone_map_available=zone_map_available,
                nearest_zone_label=" · ".join(nearest.sources) if nearest else None,
                context={"zone_side": nearest.side, "zone_low": nearest.low, "zone_high": nearest.high}
                if nearest else None,
            ))
        return tuple(results)

    def _nearest_zone(
        self,
        price: Optional[float],
        atr: Optional[float],
        zones: Sequence[Zone],
    ) -> tuple[Optional[Zone], Optional[float], bool]:
        if price is None or not math.isfinite(price) or not zones:
            return None, None, False
        def dist(zone: Zone) -> float:
            return max(zone.low - price, 0.0, price - zone.high)
        nearest = min(zones, key=lambda zone: (dist(zone), zone.zone_id))
        raw_distance = dist(nearest)
        distance_atr = raw_distance / atr if atr is not None and math.isfinite(atr) and atr > 0 else None
        tolerance = max((atr or 0.0) * self.zone_atr_multiple, (nearest.high - nearest.low) / 2)
        return nearest, distance_atr, raw_distance <= tolerance
