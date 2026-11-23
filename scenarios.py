"""Two-sided level scenarios and a geometric baseline; these are descriptive, not calibrated probabilities."""
import math
from typing import Dict, List, Optional, Sequence

from config import CONFIG
from levels import atr_of
from zones import RawLevel, Zone, merge
HOUR_MS = 3_600_000
# ---------------------------------------------------------------------------------------------------- levels

def htf_context(candles_1d: Sequence[Sequence[float]], price: float) -> Dict[str, float]:
    """Weekly trend (EMA20 of weekly closes vs 4 weeks before) and the price's place in the 30-day range."""
    # audit N25: the close of each COMPLETE calendar week (Monday 00:00 UTC weeks) - closes[6::7] took every 7th day
    # from the buffer's start, its phase moving with the buffer
    week_ms = 7 * 86_400_000
    monday0 = 4 * 86_400_000                                  # 1970-01-05 was a Monday
    last_close: Dict[int, float] = {}
    for c in candles_1d:
        last_close[int((c[0] - monday0) // week_ms)] = c[4]
    if candles_1d:
        last_close.pop(int((candles_1d[-1][0] - monday0) // week_ms), None) \
            if (candles_1d[-1][0] - monday0) % week_ms < 6 * 86_400_000 else None   # the running week: not closed
    weekly = [last_close[k] for k in sorted(last_close)]
    trend_w = 0.0
    if len(weekly) >= 24:
        e = _ema(weekly, 20)
        trend_w = (e[-1] / e[-5] - 1) * 100
    last30 = candles_1d[-30:]
    hi, lo = (max(c[2] for c in last30), min(c[3] for c in last30)) if last30 else (price, price)
    return {'trend_w': trend_w, 'range_pos_30d': (price - lo) / (hi - lo) if hi > lo else 0.5}


def _ema(xs: Sequence[float], span: int) -> List[float]:
    a, out = 2 / (span + 1), []
    for x in xs:
        out.append(x if not out else out[-1] + a * (x - out[-1]))
    return out


def _trend(closes: Sequence[float], span: int = 20) -> Optional[float]:
    """EMA slope over the last 5 bars, in % of price."""
    if len(closes) < span + 5:
        return None
    e = _ema(closes, span)
    return (e[-1] / e[-6] - 1) * 100


def _ret(closes: Sequence[float], bars: int) -> float:
    return (closes[-1] / closes[-1 - bars] - 1) * 100 if len(closes) > bars and closes[-1 - bars] else 0.0


# ---------------------------------------------------------------------------------------------------- ladder

def ladder(zones: List[Zone], price: float, atr: float) -> Optional[Dict]:
    """The reaction zone (holding or nearest to the price), up to 3 zones above and 2 below, >= 1 ATR apart."""
    cfg = CONFIG.zones
    if not zones or not atr:
        return None
    pad = 0.15 * atr

    def band(z: Zone) -> Dict:
        lo, hi = min(z.lo, z.price - pad), max(z.hi, z.price + pad)
        return {'lo': lo, 'hi': hi, 'price': z.price, 'strength': round(z.strength, 2), 'label': z.label}

    inside = [z for z in zones if z.lo - pad <= price <= z.hi + pad]
    near = min(zones, key=lambda z: abs(z.price - price))
    if inside:
        react = band(max(inside, key=lambda z: z.strength))
    elif abs(near.price - price) <= 0.5 * atr:
        react = band(near)
    else:
        nearest_above = min((z for z in zones if z.lo > price), key=lambda z: z.lo, default=None)
        nearest_below = max((z for z in zones if z.hi < price), key=lambda z: z.hi, default=None)
        return {'price_state': 'in_air', 'reaction': None, 'above': [], 'below': [],
                'nearest_above': band(nearest_above) if nearest_above else None,
                'nearest_below': band(nearest_below) if nearest_below else None,
                'distance_above_atr': (nearest_above.lo - price) / atr if nearest_above else None,
                'distance_below_atr': (price - nearest_below.hi) / atr if nearest_below else None}
    strong = [z for z in zones if z.strength >= cfg.min_strength]

    def pick(cands: List[Zone], edge: float, direction: int, n: int) -> List[Dict]:
        out, last = [], edge
        for z in sorted(cands, key=lambda z: direction * z.price):
            near_edge = z.lo if direction > 0 else z.hi
            if direction * (near_edge - last) >= atr:
                b = band(z)
                out.append(b)
                last = b['hi'] if direction > 0 else b['lo']
                if len(out) == n:
                    break
        return out

    above = pick([z for z in strong if z.lo > react['hi']], react['hi'], +1, 3)
    below = pick([z for z in strong if z.hi < react['lo']], react['lo'], -1, 2)
    if not above or not below:
        return None
    return {'price_state': 'in_level', 'reaction': react, 'above': above, 'below': below}


def features(lad: Dict, price: float, atr: float, closes_1h: Sequence[float],
             btc_closes_1h: Optional[Sequence[float]],
             candles_1h: Optional[Sequence[Sequence[float]]] = None,
             btc_candles_1h: Optional[Sequence[Sequence[float]]] = None) -> Dict[str, Optional[float]]:
    up, down = lad['above'][0], lad['below'][0]
    d_up = (up['lo'] - price) / atr
    d_down = (price - down['hi']) / atr
    # The 4h feature must use complete UTC-aligned candles. Sampling every
    # fourth value from a rolling close array makes its phase depend on the
    # buffer's starting index and does not describe exchange 4h bars.
    from levels import resample_htf
    c4 = [c[4] for c in resample_htf(candles_1h if candles_1h is not None else (), 4)]
    btc_c4 = [c[4] for c in resample_htf(btc_candles_1h if btc_candles_1h is not None else (), 4)]
    hi, lo = max(closes_1h[-192:]), min(closes_1h[-192:])
    tr = [abs(closes_1h[i] - closes_1h[i - 1]) for i in range(1, len(closes_1h))]
    recent = sum(tr[-6:]) / 6 if len(tr) >= 6 else 0.0
    base = sum(tr[-96:]) / len(tr[-96:]) if tr else 0.0
    b = btc_closes_1h or []
    return {
        'd_up': d_up, 'd_down': d_down, 's_up': up['strength'], 's_down': down['strength'],
        'p_geo': d_down / (d_up + d_down) if d_up + d_down > 0 else 0.5,
        'trend_1h': _trend(closes_1h), 'trend_4h': _trend(c4[-25:]), 'ret_24h': _ret(closes_1h, 24),
        'ret_7d': _ret(closes_1h, 168), 'range_pos': (price - lo) / (hi - lo) if hi > lo else 0.5,
        'vol_ratio': recent / base if base else 1.0,
        'btc_ret_24h': _ret(b, 24) if b else 0.0, 'btc_ret_7d': _ret(b, 168) if b else 0.0,
        'btc_trend_4h': _trend(btc_c4[-25:]),
        'n_up': float(len(lad['above'])), 'n_down': float(len(lad['below'])),
    }


# ---------------------------------------------------------------------------------------------------- model





# ---------------------------------------------------------------------------------------------------- scenario

def build(candles_1h: Sequence[Sequence[float]], price: Optional[float], now_ms: float,
          btc_closes_1h: Optional[Sequence[float]] = None, extra_levels: Sequence[RawLevel] = (),
          macro_feats: Optional[Dict[str, float]] = None,
          candles_1d: Optional[Sequence[Sequence[float]]] = None,
          candles_1h_30d: Optional[Sequence[Sequence[float]]] = None,
          symbol: Optional[str] = None, volume_24h: Optional[float] = None,
          btc_candles_1h: Optional[Sequence[Sequence[float]]] = None,
          raw_levels: Optional[Sequence[RawLevel]] = None,
          level_atr: Optional[float] = None, depth_slip_bps: Optional[float] = None,
          tick_size: Optional[float] = None) -> Optional[Dict]:
    """
    The scenario card of one coin from its 1h candles (>= 50) and the live price.
    ``p_up_first`` is a driftless geometric baseline, not a calibrated probability.
    """
    candles_1h = [c for c in candles_1h if c[0] + 3_600_000 <= now_ms]
    candles_1d = [c for c in (candles_1d or []) if c[0] + 86_400_000 <= now_ms]
    candles_1h_30d = [c for c in (candles_1h_30d or []) if c[0] + 3_600_000 <= now_ms]
    btc_candles_1h = [c for c in (btc_candles_1h or []) if c[0] + 3_600_000 <= now_ms]
    if not candles_1h or len(candles_1h) < 50:
        return None
    price = candles_1h[-1][4] if price is None else price
    atr = atr_of(candles_1h, 14)
    if not atr or not price:
        return None
    # The scanner supplies the canonical level catalog. Keep only price
    # structure and candle-volume references for this projection.
    raw = [l for l in (raw_levels or ()) if l.layer in ('structure', 'volume')
           and getattr(l, 'confirmed_at', 0) <= now_ms]
    raw += [l for l in extra_levels if l.layer in ('structure', 'volume')
            and getattr(l, 'confirmed_at', 0) <= now_ms]
    htf = {}
    if candles_1d and len(candles_1d) >= 20:
        htf = htf_context(candles_1d, price)
    zones = merge(raw, level_atr or atr, symbol=symbol)
    lad = ladder(zones, price, atr)
    if lad is None:
        return None
    if lad['price_state'] == 'in_air':
        return {'price': price, 'atr_1h': atr, 'status': 'in_air', 'price_state': 'in_air',
                'reaction': None, 'above': [], 'below': [],
                'nearest_above': lad['nearest_above'], 'nearest_below': lad['nearest_below'],
                'distance_above_atr': lad['distance_above_atr'],
                'distance_below_atr': lad['distance_below_atr'], 'htf': htf}
    closes = [c[4] for c in candles_1h]
    feats = features(lad, price, atr, closes, btc_closes_1h, candles_1h, btc_candles_1h)
    feats.update(macro_feats or {})
    feats.update(htf)
    prob = {'p_up': feats['p_geo'], 'source': 'геометрическая базовая оценка (без модели)'}
    react, above, below = lad['reaction'], lad['above'], lad['below']
    buf = 0.25 * atr
    # audit (2nd part): the coin's own slippage (liquidity model + measured book), as the entries' geometry.cost_of -
    # the flat base priced a thin coin's round trip like BTC's
    from strategies.geometry import round_trip_cost
    cost = round_trip_cost(price, symbol, volume_24h, depth_slip_bps)

    def rr(entry, stop, target):
        risk = abs(entry - stop)
        return round((abs(target - entry) - cost) / (risk + cost), 2) if risk else None

    long_entry = react['hi']
    long_stop = below[0]['lo'] - buf
    long_targets = [z['lo'] for z in above]
    short_entry = above[0]['lo']
    short_stop = (above[1]['hi'] if len(above) > 1 else above[0]['hi'] + atr) + buf
    short_targets = [react['hi'], below[0]['hi']] + ([below[1]['hi']] if len(below) > 1 else [])
    status = 'inside' if react['lo'] <= price <= react['hi'] else 'above' if price > react['hi'] else 'below'
    result = {
        'price': price, 'atr_1h': atr, 'status': status, 'price_state': 'in_level',
        'reaction': react, 'above': above, 'below': below,
        'long': {'trigger': f"закрытие 1h выше {react['hi']:.6g} и ретест", 'entry': long_entry, 'stop': long_stop,
                 'targets': long_targets, 'rr': [rr(long_entry, long_stop, t) for t in long_targets]},
        'short': {'trigger': f"отказ от {above[0]['lo']:.6g}-{above[0]['hi']:.6g} (разворот на 15m)",
                  'entry': short_entry, 'stop': short_stop, 'targets': short_targets,
                  'rr': [rr(short_entry, short_stop, t) for t in short_targets]},
        'p_up_first': round(prob['p_up'], 3), 'p_source': prob['source'], 'features': feats, 'htf': htf,
    }
    if tick_size and tick_size > 0:
        from symbols import snap_price
        for side in ('long', 'short'):
            plan = result.get(side)
            if plan:
                plan['entry'], plan['stop'] = snap_price(plan['entry'], tick_size), snap_price(plan['stop'], tick_size)
                plan['targets'] = [snap_price(value, tick_size) for value in plan['targets']]
    return result


def label_first_touch(highs: Sequence[float], lows: Sequence[float], up: float, down: float) -> Optional[int]:
    """1 if `up` is touched before `down` in the candles, 0 if `down` first, None if neither (or both in one bar)."""
    for hi, lo in zip(highs, lows):
        hit_up, hit_dn = hi >= up, lo <= down
        if hit_up and hit_dn:
            return None
        if hit_up:
            return 1
        if hit_dn:
            return 0
    return None


def brier(p: Sequence[float], y: Sequence[int]) -> float:
    return sum((a - b) ** 2 for a, b in zip(p, y)) / max(1, len(y))


def logloss(p: Sequence[float], y: Sequence[int]) -> float:
    eps = 1e-6
    return -sum(b * math.log(max(eps, a)) + (1 - b) * math.log(max(eps, 1 - a)) for a, b in zip(p, y)) / max(1, len(y))
