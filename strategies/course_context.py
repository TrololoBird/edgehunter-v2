"""Passive indicators computed on the admit-time closed structure timeframe."""

from datetime import datetime, timezone
from math import isfinite
from statistics import pstdev
from zoneinfo import ZoneInfo

from core.types import MarketSnapshot, SignalPlan, StructureLevel
from engine.course_structure import PIVOT_RIGHT, atr14, closed_series, confirmed_pivots
from snapshot.store import TIMEFRAME_MS

MA_CONFLUENCE_ATR = .5
CME_TZ = ZoneInfo("America/Chicago")
CME_CRYPTO_24_7_START = datetime(2026, 5, 29, 16, tzinfo=CME_TZ)


def cme_weekend(as_of_ms):
    """Return the five-day weekend cohort and the actual crypto closure flag."""
    local = datetime.fromtimestamp(as_of_ms / 1000, CME_TZ)
    weekend = local.weekday() == 5 or (local.weekday() == 6 and local.hour < 17)
    closed = weekend and (local < CME_CRYPTO_24_7_START or (local.weekday() == 5 and 2 <= local.hour < 4))
    return weekend, closed


def session_tag_utc(as_of_ms: int) -> str:
    """Classify a UTC timestamp into deterministic trading session buckets."""
    dt = datetime.fromtimestamp(as_of_ms / 1000, timezone.utc)
    if dt.weekday() >= 5:
        return "WEEKEND"
    hour = dt.hour
    if hour < 7:
        return "ASIA"
    if hour < 13:
        return "LONDON_OPEN"
    if hour < 20:
        return "NY_OPEN"
    return "OFF_HOURS"


def daily_keltner(snapshot):
    bars = closed_series(snapshot, "1d")
    live = snapshot.live_candle_1d
    daily_ms = TIMEFRAME_MS["1d"]
    if len(bars) < 21 or live is None or live.ts_ms != bars[-1].ts_ms + daily_ms:
        return {"lower": None, "touched": None}
    if not live.ts_ms <= snapshot.as_of_ms < live.ts_ms + daily_ms:
        return {"lower": None, "touched": None}
    closes = [bar.close for bar in bars]
    ranges = [max(bar.high - bar.low, abs(bar.high - prior.close), abs(bar.low - prior.close))
              for prior, bar in zip(bars, bars[1:])]
    atr = sum(ranges[:20]) / 20
    for value in ranges[20:]:
        atr += (value - atr) / 20
    lower = _ema(closes, 20)[-1] - 2 * atr
    return {"lower": lower, "touched": live.low <= lower <= live.high}



def _btc_changes(snapshot, store):
    if store is None:
        return None, None
    minute = TIMEFRAME_MS["1m"]
    as_of_ms = snapshot.as_of_ms
    if snapshot.symbol == "BTCUSDT":
        stamp, price = snapshot.price_ts_ms, snapshot.price
    else:
        stamp, price, *_ = store.latest_market("BTCUSDT") or (None, None)
    if (stamp is None or price is None or not isfinite(price) or price <= 0
            or not 0 <= as_of_ms - stamp <= minute):
        return None, None
    boundary = stamp // minute * minute
    bars = store.candles("BTCUSDT", "1m", as_of_ms=boundary, max_items=30, require_taker_buy_quote=False)

    def move(window):
        selected = bars[-window:]
        if (len(selected) != window or not isfinite(selected[0].open) or selected[0].open <= 0
                or any(bar.ts_ms != boundary - (window - i) * minute for i, bar in enumerate(selected))):
            return None
        return 100 * (price / selected[0].open - 1)

    return move(15), move(30)


async def course_admission_context(snapshot, store, state, repo):
    btc_dp15, btc_dp30 = _btc_changes(snapshot, store)
    anomalies, breakouts = await repo.recent_course_events(snapshot.symbol, snapshot.as_of_ms) if repo else ((), ())
    return {"recent_anomalies": anomalies, "recent_breakouts": breakouts,
            "spot_cvd_15m": state.spot_cvd_15m, "futures_cvd_15m": state.futures_cvd_15m,
            "oi_chg_15m": state.oi_chg_15m, "btc_dp15": btc_dp15, "btc_dp30": btc_dp30,
            "orderbook_walls": state.orderbook_walls}


def _rsi14(closes: list[float]) -> list[float | None]:
    result: list[float | None] = [None] * len(closes)
    if len(closes) < 15:
        return result
    moves = [b - a for a, b in zip(closes, closes[1:])]
    gain = sum(max(0., d) for d in moves[:14]) / 14
    loss = sum(max(0., -d) for d in moves[:14]) / 14
    for i in range(14, len(closes)):
        if i > 14:
            delta = moves[i - 1]
            gain += (max(0., delta) - gain) / 14
            loss += (max(0., -delta) - loss) / 14
        result[i] = 100 * gain / (gain + loss) if gain + loss else 50.
    return result


def _ema(values, length):
    result = [None] * len(values)
    if len(values) < length:
        return result
    ema = sum(values[:length]) / length
    result[length - 1] = ema
    for i in range(length, len(values)):
        ema += (values[i] - ema) * 2 / (length + 1)
        result[i] = ema
    return result


def _macd(prices):
    fast, slow = _ema(prices, 12), _ema(prices, 26)
    line = [a - b for a, b in zip(fast[25:], slow[25:])]
    signal = _ema(line, 9)
    return [None] * min(25, len(prices)) + line, (
        [None] * min(25, len(prices)) + [None if value is None else a - value for a, value in zip(line, signal)]
    )


def _divergence(pivots, values, side):
    if len(pivots) < 2:
        return None
    a, b = pivots[-2:]
    if values[a.index] is None or values[b.index] is None:
        return None
    price_move = side * (b.price - a.price)
    indicator_move = side * (values[b.index] - values[a.index])
    label = "bullish" if side < 0 else "bearish"
    if price_move > 0 and indicator_move < 0:
        return label
    if price_move < 0 and indicator_move > 0:
        return "hidden_" + label
    return None


def indicator_context(snapshot: MarketSnapshot, plan: SignalPlan, structure: StructureLevel) -> dict:
    return _indicator_context(snapshot, structure.timeframe, plan.direction, plan.entry, plan.tp1, plan.tp2, structure)


def market_indicator_context(snapshot: MarketSnapshot, timeframe: str, direction: str | None) -> dict:
    return _indicator_context(snapshot, timeframe, direction, snapshot.price)


def _indicator_context(snapshot, tf, direction, entry, tp1=None, tp2=None, structure=None):
    bars = closed_series(snapshot, tf, lookback=512)
    prices = [bar.close for bar in bars]
    rsi = _rsi14(prices)
    macd, histogram = _macd(prices)
    side = 0 if direction is None else -1 if direction == "LONG" else 1
    width = TIMEFRAME_MS[tf]
    pivots = [p for p in confirmed_pivots(bars) if p.side == side and
              (structure is None or (p.bar.ts_ms < structure.started_at_ms
               and p.bar.ts_ms + (PIVOT_RIGHT + 1) * width <= structure.breakout_at_ms))]
    if structure is not None and tf == "15m" and len(pivots) >= 2:
        first, last = pivots[-2:]
        if all(structure.base_low <= p.price <= structure.base_high for p in (first, last)):
            pivots = []
    squeezes = percentile = None
    if len(prices) >= 119:
        widths = [4 * pstdev(prices[i-19:i+1]) / (sum(prices[i-19:i+1]) / 20)
                  for i in range(len(prices) - 100, len(prices))]
        ranked = sorted(widths)
        threshold = ranked[24] + .75 * (ranked[25] - ranked[24])
        squeezes = widths[-1] <= threshold
        percentile = sum(value <= widths[-1] for value in widths)
    anchors = (("entry", entry), ("tp1", tp1), ("tp2", tp2))
    distances = {f"{name}200_{anchor}_atr": None for name in ("ema", "sma") for anchor, _ in anchors}
    atr = atr14(closed_series(snapshot, tf))
    if len(prices) >= 200 and atr:
        for name, average in (("ema", _ema(prices, 200)[-1]), ("sma", sum(prices[-200:]) / 200)):
            for anchor, price in anchors:
                if price is not None:
                    distances[f"{name}200_{anchor}_atr"] = abs(price - average) / atr
    return {
        "rsi14": rsi[-1] if rsi else None, "rsi_divergence": _divergence(pivots, rsi, side),
        "macd_line_divergence": _divergence(pivots, macd, side),
        "macd_hist_divergence": _divergence(pivots, histogram, side),
        "bb_squeeze": squeezes, "bb_width_percentile": percentile,
        **distances,
        "ma200_confluence": [key for key, value in distances.items()
                               if value is not None and value <= MA_CONFLUENCE_ATR],
        "ema200_dist_atr": distances["ema200_entry_atr"], "sma200_dist_atr": distances["sma200_entry_atr"],
    }



def telegram_course_eligible(setup, *, direction, strategy_id, include_scalp=True):
    context = setup.get("context_snapshot") or {}
    timeframe = setup.get("structure_tf")
    if context.get("data_complete") != 1 or (timeframe == "5m" and not include_scalp):
        return False
    if timeframe != "15m":
        return True
    expected = "bullish" if direction == "LONG" else "bearish"
    for field in ("rsi_divergence", "macd_line_divergence", "macd_hist_divergence"):
        divergence = context.get(field)
        if not isinstance(divergence, str):
            continue
        eligible = {f"hidden_{expected}"} if strategy_id == "TREND_BREAKOUT" else {expected, f"hidden_{expected}"}
        if divergence.lower().removeprefix("regular_") in eligible:
            return True
    return strategy_id != "TREND_BREAKOUT" and context.get("bb_squeeze") == 1
