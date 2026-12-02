"""Deterministic grid and DCA sizing presets with BingX tick alignment."""

from __future__ import annotations

import math
from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP
from typing import Optional


@dataclass(frozen=True, slots=True)
class GridPreset:
    grid_lower: Decimal
    grid_upper: Decimal
    grid_sl_lower: Decimal
    grid_sl_upper: Decimal
    step_pct: float
    levels: int
    recommended_max_leverage: int
    grid_min_deposit_usdt: Decimal
    side: str = "NEUTRAL"


@dataclass(frozen=True, slots=True)
class DcaPreset:
    step_pct: float
    tp_pct: float
    multiplier: float
    max_additions: int
    base_order_usdt: Decimal
    recommended_max_leverage: int
    dca_min_deposit_usdt: Decimal
    side: str = "LONG"
    tp_roi_pct: float = 0.0
    sl_price: Optional[Decimal] = None


def round_price_to_tick(price: float | Decimal, tick_size: float | Decimal, *, mode: str) -> Decimal:
    """Round a price to an exact tick using decimal arithmetic."""
    price_decimal = _decimal(price, "price")
    tick_decimal = _decimal(tick_size, "tick_size")
    if tick_decimal <= 0:
        raise ValueError("tick_size должен быть положительным")
    rounding = {"floor": ROUND_FLOOR, "ceil": ROUND_CEILING, "nearest": ROUND_HALF_UP}.get(mode)
    if rounding is None:
        raise ValueError("mode должен быть floor, ceil или nearest")
    units = (price_decimal / tick_decimal).to_integral_value(rounding=rounding)
    return units * tick_decimal


def build_grid_preset(
    *,
    close: float,
    atr: float,
    natr: float,
    range_low: float,
    range_high: float,
    tick_size: Optional[Decimal],
    min_notional_usdt: Optional[Decimal],
    bingx_max_leverage: Optional[Decimal],
    max_leverage_cap: int = 5,
    min_qty: Optional[Decimal] = None,
    contract_size: Optional[Decimal] = None,
    direction: str = "NEUTRAL",
) -> Optional[GridPreset]:
    if tick_size is None or not _finite_positive(close) or not _finite_positive(atr):
        return None
    if not _finite_positive(range_low) or not _finite_positive(range_high) or range_high <= range_low:
        return None
    if not math.isfinite(natr) or natr < 0 or max_leverage_cap < 1:
        return None

    close_decimal = Decimal(str(close))
    atr_decimal = Decimal(str(atr))
    range_low_decimal = Decimal(str(range_low))
    range_high_decimal = Decimal(str(range_high))
    lower = round_price_to_tick(range_low_decimal, tick_size, mode="floor")
    upper = round_price_to_tick(range_high_decimal, tick_size, mode="ceil")
    sl_lower = round_price_to_tick(range_low_decimal - atr_decimal, tick_size, mode="floor")
    sl_upper = round_price_to_tick(range_high_decimal + atr_decimal, tick_size, mode="ceil")
    if sl_lower <= 0 or range_low <= 1.5 * atr or lower <= 0 or upper <= lower:
        return None

    raw_step_pct = _clip(natr * 0.20, 0.5, 2.0)
    levels = math.floor(math.log(float(upper / lower)) / math.log(1.0 + raw_step_pct / 100.0))
    levels = max(10, min(100, levels))
    step_pct = (float(upper / lower) ** (1.0 / levels) - 1.0) * 100.0
    if not math.isfinite(step_pct) or step_pct <= 0.12:
        return None

    max_distance = float(max(abs(close_decimal - sl_lower), abs(sl_upper - close_decimal)) / close_decimal)
    leverage_ceiling = _leverage_ceiling(max_leverage_cap, bingx_max_leverage)
    if max_distance <= 0:
        leverage = leverage_ceiling
    else:
        leverage = max(1, min(leverage_ceiling, math.floor(1.0 / (max_distance * 1.5))))

    min_order = _effective_min_order(
        min_notional_usdt, min_qty=min_qty, contract_size=contract_size, close=close_decimal,
    )
    deposit = (Decimal(levels) * min_order / Decimal(leverage) * Decimal("1.25"))
    side = direction if direction in {"LONG", "SHORT"} else "NEUTRAL"
    return GridPreset(lower, upper, sl_lower, sl_upper, step_pct, levels,
                      leverage, deposit.quantize(Decimal("0.01")), side)


def build_dca_preset(
    *,
    natr: float,
    min_notional_usdt: Optional[Decimal],
    bingx_max_leverage: Optional[Decimal],
    dca_base_order_usdt: Decimal = Decimal("10.0"),
    max_leverage_cap: int = 5,
    direction: str = "NEUTRAL",
    close: Optional[float] = None,
    tick_size: Optional[Decimal] = None,
    min_qty: Optional[Decimal] = None,
    contract_size: Optional[Decimal] = None,
) -> Optional[DcaPreset]:
    if not math.isfinite(natr) or natr <= 0 or max_leverage_cap < 1:
        return None
    close_decimal = Decimal(str(close)) if close is not None and _finite_positive(close) else None
    base_floor = _effective_min_order(
        min_notional_usdt, min_qty=min_qty, contract_size=contract_size, close=close_decimal,
    )
    base_order = max(base_floor, _decimal(dca_base_order_usdt, "dca_base_order_usdt"))
    if base_order <= 0:
        return None
    step_pct = _clip(natr * 0.60, 1.5, 5.0)
    tp_pct = _clip(natr * 0.30, 0.8, 3.0)
    multiplier = 1.2 if natr > 5.0 else 1.5
    max_additions = max(4, min(8, math.ceil(13.0 / step_pct)))
    leverage = _leverage_ceiling(max_leverage_cap, bingx_max_leverage)
    side = "SHORT" if direction == "SHORT" else "LONG"
    total_notional = sum(
        (base_order * (Decimal(str(multiplier)) ** index)
         for index in range(max_additions + 1)),
        start=Decimal(0),
    )
    if side == "SHORT":
        adverse_move = (1.0 + step_pct / 100.0) ** max_additions - 1.0
        buffer_mult = max(Decimal("1.50"), Decimal(str(round(1.50 + adverse_move, 2))))
    else:
        buffer_mult = Decimal("1.35")
    deposit = total_notional / Decimal(leverage) * buffer_mult
    tp_roi_pct = tp_pct * leverage
    sl_price: Optional[Decimal] = None
    if close_decimal is not None:
        buf = max(0.01, step_pct / 200.0)
        if side == "SHORT":
            last_order = float(close_decimal) * ((1.0 + step_pct / 100.0) ** max_additions)
            raw_sl = last_order * (1.0 + buf)
            sl_price = (round_price_to_tick(raw_sl, tick_size, mode="ceil")
                        if tick_size is not None and tick_size > 0 else Decimal(str(round(raw_sl, 6))))
        else:
            last_order = float(close_decimal) * ((1.0 - step_pct / 100.0) ** max_additions)
            raw_sl = max(1e-9, last_order * (1.0 - buf))
            sl_price = (round_price_to_tick(raw_sl, tick_size, mode="floor")
                        if tick_size is not None and tick_size > 0 else Decimal(str(round(raw_sl, 6))))
    return DcaPreset(step_pct, tp_pct, multiplier, max_additions, base_order,
                     leverage, deposit.quantize(Decimal("0.01")), side, tp_roi_pct, sl_price)


def _leverage_ceiling(cap: int, bingx_max: Optional[Decimal]) -> int:
    maximum = min(5, max(1, cap))
    if bingx_max is not None:
        if not bingx_max.is_finite() or bingx_max <= 0:
            return 1
        maximum = min(maximum, int(bingx_max))
    return max(1, maximum)


def _min_notional(value: Optional[Decimal]) -> Decimal:
    if value is None or not value.is_finite() or value <= 0:
        return Decimal("5.0")
    return value


def _effective_min_order(
    min_notional_usdt: Optional[Decimal],
    *,
    min_qty: Optional[Decimal],
    contract_size: Optional[Decimal],
    close: Optional[Decimal],
) -> Decimal:
    floor_usdt = _min_notional(min_notional_usdt)
    if (min_qty is not None and min_qty.is_finite() and min_qty > 0
            and close is not None and close.is_finite() and close > 0):
        c_size = contract_size if contract_size is not None and contract_size.is_finite() and contract_size > 0 else Decimal("1")
        qty_usdt = min_qty * c_size * close
        if qty_usdt > floor_usdt:
            return qty_usdt
    return floor_usdt


def _decimal(value: float | Decimal, name: str) -> Decimal:
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except Exception as exc:
        raise ValueError(f"{name} должен быть числом") from exc
    if not result.is_finite():
        raise ValueError(f"{name} должен быть конечным")
    return result


def _finite_positive(value: float) -> bool:
    return math.isfinite(value) and value > 0


def _clip(value: float, lower: float, upper: float) -> float:
    return max(lower, min(upper, value))
