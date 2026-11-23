"""Closed 15m zone hold with a transparent four-item confluence checklist."""
from __future__ import annotations

import statistics
from typing import Dict, Optional

from strategies.base import PlanInput, Strategy


class ScalpConfluence(Strategy):
    name = 'scalp_confluence'
    anchor_type = 'level'
    time_exit = 'bars'
    setups = {'SCALP LONG': 1, 'SCALP SHORT': -1}

    def plan(self, x: PlanInput) -> Optional[Dict]:
        sig = x.sig or {}
        spec = sig.get('strategy_levels')
        if not isinstance(spec, dict) or not spec.get('targets'):
            return None
        return {'strategy': self.name, 'setup': x.setup, 'symbol': x.symbol, 'tf': '15m', 'target_tf': '1h', 'trigger_minutes': 15,
                'entry': 'confirm', 'confirm_only': True,
                'confirmation_entry_price': float(spec['entry']), 'confirmation_ts': int(spec['ts']),
                'anchor_close': float(spec['entry']), 'anchor': {'ts': int(spec['ts']), 'level': float(spec['level'])},
                'zone_lo': float(spec['zone_lo']), 'zone_hi': float(spec['zone_hi']),
                'stop': float(spec['stop']), 'targets': [float(v) for v in spec['targets']],
                'volume_24h': sig.get('volume_24h'), 'zone_src': str(spec['source']),
                'target_src': [str(v) for v in spec.get('target_sources', [])],
                'reason': list(spec.get('reasons', [])),
                'key': (x.symbol, x.setup, int(spec['ts']), float(spec['level']))}

    def entry_levels(self, plan: Dict, entry: float, extreme, direction: int):
        stop = float(plan['stop'])
        targets = [float(v) for v in plan['targets']]
        while len(targets) < 3:
            targets.append(targets[-1])
        if direction * (entry - stop) <= 0 or any(direction * (v - entry) <= 0 for v in targets[:3]):
            return None
        return {'entry': entry, 'sl': stop, 'tp1': targets[0], 'tp2': targets[1], 'tp3': targets[2],
                'sl_src': 'beyond held zone boundary', 'tp1_src': 'nearest POC / level',
                'tp2_src': 'next structural zone', 'tp3_src': 'repeated next structural zone'}


def h1_extreme_details(bars, direction: int) -> Dict:
    if len(bars) < 21:
        return {'rsi': None, 'band': False, 'pin': False, 'extreme': False, 'strong': False}
    closes = [float(b[4]) for b in bars]
    changes = [b - a for a, b in zip(closes, closes[1:])]
    gains = sum(max(0.0, v) for v in changes[:14]) / 14
    losses = sum(max(0.0, -v) for v in changes[:14]) / 14
    for change in changes[14:]:
        gains = (13 * gains + max(0.0, change)) / 14
        losses = (13 * losses + max(0.0, -change)) / 14
    rsi = 100.0 if losses == 0 and gains > 0 else 0.0 if gains == 0 else 100 - 100 / (1 + gains / losses)
    window = closes[-20:]
    mean = statistics.mean(window)
    sigma = statistics.pstdev(window)
    last = bars[-1]
    o, h, low, c = map(float, last[1:5])
    band = low <= mean - 2 * sigma if direction > 0 else h >= mean + 2 * sigma
    rng = h - low
    wick = (min(o, c) - low) / rng if direction > 0 and rng > 0 else (h - max(o, c)) / rng if rng > 0 else 0
    vols = [float(b[5]) for b in bars[-21:-1] if len(b) > 5]
    base = statistics.mean(vols) if vols else 0.0
    rvol = float(last[5]) / base if len(last) > 5 and base > 0 else 0.0
    pin = wick >= 0.5 and rvol >= 2 and ((c >= o) if direction > 0 else (c <= o))
    rsi_extreme = rsi <= 30 if direction > 0 else rsi >= 70
    strong_rsi = rsi <= 25 if direction > 0 else rsi >= 75
    return {'rsi': rsi, 'band': band, 'pin': pin, 'extreme': rsi_extreme or band or pin,
            'strong': strong_rsi or (band and pin)}


def h1_extreme(bars, direction: int) -> bool:
    return bool(h1_extreme_details(bars, direction)['extreme'])
