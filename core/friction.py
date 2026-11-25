"""Transparent cost estimates and minimum-target viability checks."""

import math
from dataclasses import dataclass
from typing import Optional, Sequence, Tuple


@dataclass(frozen=True, slots=True)
class FrictionCost:
    fee_pct: float
    spread_pct: float
    impact_pct: float
    funding_pct: float
    total_pct: float
    is_estimated: bool = False


def _impact_from_depth(
    price: float, depth_levels: Sequence[Sequence[float]], notional_usd: float
) -> Optional[float]:
    remaining = notional_usd
    filled_notional = 0.0
    filled_quantity = 0.0
    for level in depth_levels:
        if len(level) < 2:
            continue
        level_price, quantity = float(level[0]), float(level[1])
        if not math.isfinite(level_price) or not math.isfinite(quantity) or level_price <= 0 or quantity <= 0:
            continue
        available = level_price * quantity
        take = min(remaining, available)
        filled_notional += take
        filled_quantity += take / level_price
        remaining -= take
        if remaining <= 1e-9:
            break
    if remaining > 1e-9 or filled_quantity <= 0:
        return None
    average_price = filled_notional / filled_quantity
    return abs(average_price - price) / price


def estimate_friction(
    price: float,
    bid: Optional[float],
    ask: Optional[float],
    depth_levels: Optional[Sequence[Sequence[float]]],
    notional_usd: float,
    fee_side_pct: float = 0.0005,
    hold_hours: float = 4.0,
    funding_8h: Optional[float] = None,
    slippage_bps: float = 5.0,
) -> FrictionCost:
    """Estimate round-trip cost as fractions (0.001 means 0.1 percent).

    `depth_levels` contains ordered ``(price, base_quantity)`` levels. When book
    components are missing, the fallback slippage is split between spread and impact.
    """
    numeric = (price, notional_usd, fee_side_pct, hold_hours, slippage_bps)
    if any(value is None for value in numeric):
        raise ValueError("Обязательные параметры издержек не могут быть None")
    if not all(math.isfinite(value) for value in numeric) or price <= 0 or notional_usd < 0:
        raise ValueError("price/notional должны быть допустимыми; комиссии и время — конечными")
    if fee_side_pct < 0 or hold_hours < 0 or slippage_bps < 0:
        raise ValueError("fee_side_pct, hold_hours и slippage_bps не могут быть отрицательными")

    estimated = False
    if bid is not None and ask is not None and bid > 0 and ask >= bid:
        spread_pct = (ask - bid) / ((ask + bid) / 2)
    else:
        spread_pct = slippage_bps / 20_000
        estimated = True
    impact_pct = _impact_from_depth(price, depth_levels, notional_usd) if depth_levels else None
    if impact_pct is None:
        impact_pct = slippage_bps / 20_000
        estimated = True
    if funding_8h is not None and not math.isfinite(funding_8h):
        raise ValueError("funding_8h должен быть конечным или None")
    funding_pct = abs(funding_8h) * hold_hours / 8 if funding_8h is not None else 0.0
    fee_pct = 2 * fee_side_pct
    return FrictionCost(
        fee_pct=fee_pct,
        spread_pct=spread_pct,
        impact_pct=impact_pct,
        funding_pct=funding_pct,
        total_pct=fee_pct + spread_pct + impact_pct + funding_pct,
        is_estimated=estimated,
    )


def is_viable_target(
    entry: float,
    tp1: float,
    sl: float,
    cost_pct: float,
    min_cost_mult: float = 2.5,
) -> Tuple[bool, Optional[str]]:
    """Reject invalid risk/reward or gross targets too small for estimated costs."""
    values = (entry, tp1, sl, cost_pct, min_cost_mult)
    if any(value is None for value in values):
        return False, "Нет данных цены, стопа, цели или издержек"
    if not all(math.isfinite(value) for value in values) or entry <= 0 or cost_pct < 0 or min_cost_mult <= 0:
        return False, "Некорректные цена входа, издержки или множитель цели"
    if sl == entry or tp1 == entry or (tp1 - entry) * (entry - sl) <= 0:
        return False, "R:R <= 0: цель или стоп находятся не по направлению сделки"
    target_pct = abs(tp1 - entry) / entry
    if target_pct < min_cost_mult * cost_pct:
        return False, f"Микро-цель: ход до TP1 меньше {min_cost_mult:g}× суммарных издержек"
    risk_pct = abs(entry - sl) / entry
    reward_net = target_pct - cost_pct
    risk_net = risk_pct + cost_pct
    if reward_net <= 0 or risk_net <= 0:
        return False, "R:R <= 0 после учёта издержек"
    return True, None
