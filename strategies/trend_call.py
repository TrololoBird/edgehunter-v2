"""Deterministic H1 structural break in the direction of the closed H4 trend."""
from __future__ import annotations

from typing import Dict, Optional

from strategies.base import PlanInput, Strategy


class TrendCall(Strategy):
    name = 'trend_call'
    anchor_type = 'level'
    time_exit = 'bars'
    setups = {'TREND CALL LONG': 1, 'TREND CALL SHORT': -1}

    def plan(self, x: PlanInput) -> Optional[Dict]:
        sig = x.sig or {}
        spec = sig.get('strategy_levels')
        if not isinstance(spec, dict) or not spec.get('targets'):
            return None
        return {'strategy': self.name, 'setup': x.setup, 'symbol': x.symbol, 'tf': '1h', 'target_tf': '1h', 'trigger_minutes': 60,
                'entry': 'confirm', 'confirm_only': True,
                'confirmation_entry_price': float(spec['entry']), 'confirmation_ts': int(spec['ts']),
                'anchor_close': float(spec['entry']), 'anchor': {'ts': int(spec['ts']), 'level': float(spec['level'])},
                'zone_lo': float(spec['zone_lo']), 'zone_hi': float(spec['zone_hi']),
                'stop': float(spec['stop']), 'targets': [float(v) for v in spec['targets']],
                'volume_24h': sig.get('volume_24h'), 'zone_src': str(spec['source']),
                'target_src': [str(v) for v in spec.get('target_sources', [])],
                'key': (x.symbol, x.setup, int(spec['ts']), float(spec['level']))}

    def entry_levels(self, plan: Dict, entry: float, extreme, direction: int):
        spec = plan
        stop = float(spec['stop'])
        targets = [float(v) for v in spec['targets']]
        while len(targets) < 3:
            targets.append(targets[-1])
        if direction * (entry - stop) <= 0 or any(direction * (v - entry) <= 0 for v in targets[:3]):
            return None
        return {'entry': entry, 'sl': stop, 'tp1': targets[0], 'tp2': targets[1], 'tp3': targets[2],
                'sl_src': 'opposite edge of broken structural level',
                'tp1_src': 'nearest structural obstacle', 'tp2_src': 'next structural obstacle',
                'tp3_src': 'third structural obstacle / repeated last real obstacle'}
