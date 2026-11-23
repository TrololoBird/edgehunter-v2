"""Source-gated strategy registry for the initial v2 playbooks."""
from __future__ import annotations

from typing import Dict, Optional, Tuple

from core.source_manifest import SOURCE_MANIFEST_VERSION, VERIFIED_SOURCE_RECORDS, source_manifest_hash
from strategies.base import PlanInput, Strategy, finalize_card_levels
from strategies.trend_call import TrendCall
from strategies.scalp_confluence import ScalpConfluence


_TREND_CALL = TrendCall()
_SCALP_CONFLUENCE = ScalpConfluence()
STRATEGIES: Dict[str, Strategy] = {
    'trend_call': _TREND_CALL,
    'scalp_confluence': _SCALP_CONFLUENCE,
}
SETUPS: Dict[str, Tuple[str, int]] = {
    **{name: ('trend_call', direction) for name, direction in _TREND_CALL.setups.items()},
    **{name: ('scalp_confluence', direction) for name, direction in _SCALP_CONFLUENCE.setups.items()},
}
_OBJ: Dict[str, Strategy] = {
    **{name: _TREND_CALL for name in _TREND_CALL.setups},
    **{name: _SCALP_CONFLUENCE for name in _SCALP_CONFLUENCE.setups},
}


def strategy_of(group_key: str) -> Optional[Strategy]:
    return _OBJ.get(group_key)


def entry_levels_for(plan: dict, entry: float, extreme, direction: int):
    """Dispatch only a source-verified strategy contract."""
    strategy = strategy_of(str(plan.get('setup') or plan.get('group_key') or ''))
    if strategy is None:
        strategy = STRATEGIES.get(str(plan.get('strategy') or ''))
    if strategy is None:
        raise ValueError(f"unregistered or unverified playbook: {plan.get('setup') or plan.get('strategy')}")
    levels = strategy.entry_levels(plan, entry, extreme, direction)
    return finalize_card_levels(plan, levels, direction)


__all__ = [
    "PlanInput", "Strategy", "STRATEGIES", "SETUPS", "strategy_of", "entry_levels_for",
    "SOURCE_MANIFEST_VERSION", "VERIFIED_SOURCE_RECORDS", "source_manifest_hash",
]
