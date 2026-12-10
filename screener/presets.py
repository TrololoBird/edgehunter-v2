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
    leverage_source: str = "preset_cap_unverified"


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
    leverage_source: str = "preset_cap_unverified"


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


def evaluate_grid_preset(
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
    spread_pct: float = 0.0,
    maker_fee_pct: float = 0.02,
    range_pad_ratio: float = 0.03,
) -> tuple[Optional[GridPreset], tuple[str, ...]]:
    """Build a GridPreset with padded bounds, structural SL, and fee-aware step floor."""
    if tick_size is None or not _finite_positive(close) or not _finite_positive(atr):
        return None, ("GRID_INVALID_GEOMETRY",)
    if not _finite_positive(range_low) or not _finite_positive(range_high) or range_high <= range_low:
        return None, ("GRID_INVALID_GEOMETRY",)
    if not math.isfinite(natr) or natr < 0 or max_leverage_cap < 1:
        return None, ("GRID_INVALID_GEOMETRY",)
    if not math.isfinite(spread_pct) or spread_pct < 0 or not math.isfinite(maker_fee_pct) or maker_fee_pct < 0:
        return None, ("GRID_INVALID_GEOMETRY",)

    range_width = range_high - range_low
    sl_buffer = max(atr, 0.12 * range_width)
    sl_lower = round_price_to_tick(Decimal(str(range_low - sl_buffer)), tick_size, mode="floor")
    sl_upper = round_price_to_tick(Decimal(str(range_high + sl_buffer)), tick_size, mode="ceil")
    if sl_lower <= 0 or range_low <= 1.5 * atr:
        return None, ("GRID_SL_INVALID",)

    pad_ratio = _clip(range_pad_ratio, 0.02, 0.05)
    padded_low = range_low + pad_ratio * range_width
    padded_high = range_high - pad_ratio * range_width
    if padded_low <= 0 or padded_high <= padded_low:
        return None, ("GRID_INVALID_GEOMETRY",)

    close_decimal = Decimal(str(close))
    lower = round_price_to_tick(padded_low, tick_size, mode="floor")
    upper = round_price_to_tick(padded_high, tick_size, mode="ceil")
    if lower <= 0 or upper <= lower:
        return None, ("GRID_INVALID_GEOMETRY",)

    min_step_pct = max(0.40, 3.0 * (2.0 * maker_fee_pct + spread_pct))
    max_levels = math.floor(math.log(float(upper / lower)) / math.log(1.0 + min_step_pct / 100.0))
    if max_levels < 15:
        return None, ("GRID_RANGE_TOO_NARROW_FOR_STEP",)
    levels = min(40, max_levels)
    step_pct = (float(upper / lower) ** (1.0 / levels) - 1.0) * 100.0
    if not math.isfinite(step_pct) or step_pct < min_step_pct - 1e-9:
        return None, ("GRID_RANGE_TOO_NARROW_FOR_STEP",)

    max_distance = float(max(abs(close_decimal - sl_lower), abs(sl_upper - close_decimal)) / close_decimal)
    if not _valid_contract_spec(min_notional_usdt, contract_size, bingx_max_leverage):
        return None, ("GRID_MISSING_CONTRACT_SPEC",)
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
                      leverage, deposit.quantize(Decimal("0.01")), side,
                      "bingx_and_preset_cap" if bingx_max_leverage is not None else "preset_cap_unverified"), ()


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
    spread_pct: float = 0.0,
    maker_fee_pct: float = 0.02,
    range_pad_ratio: float = 0.03,
) -> Optional[GridPreset]:
    preset, _ = evaluate_grid_preset(
        close=close, atr=atr, natr=natr, range_low=range_low, range_high=range_high,
        tick_size=tick_size, min_notional_usdt=min_notional_usdt,
        bingx_max_leverage=bingx_max_leverage, max_leverage_cap=max_leverage_cap,
        min_qty=min_qty, contract_size=contract_size, direction=direction,
        spread_pct=spread_pct, maker_fee_pct=maker_fee_pct, range_pad_ratio=range_pad_ratio,
    )
    return preset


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
    if not _valid_contract_spec(min_notional_usdt, contract_size, bingx_max_leverage):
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
            if sl_price <= 0:
                sl_price = tick_size if (tick_size is not None and tick_size > 0) else Decimal("0.000001")
    return DcaPreset(step_pct, tp_pct, multiplier, max_additions, base_order,
                     leverage, deposit.quantize(Decimal("0.01")), side, tp_roi_pct, sl_price,
                     "bingx_and_preset_cap" if bingx_max_leverage is not None else "preset_cap_unverified")


def _valid_contract_spec(min_notional, contract_size, max_leverage):
    return (all(value is not None and value.is_finite() and value > 0
                for value in (min_notional, contract_size))
            and (max_leverage is None or (max_leverage.is_finite() and max_leverage >= 1)))


def _leverage_ceiling(cap: int, bingx_max: Optional[Decimal]) -> int:
    ceiling = min(5, cap)
    return min(ceiling, int(bingx_max)) if bingx_max is not None else ceiling


def _effective_min_order(
    min_notional_usdt: Decimal,
    *,
    min_qty: Optional[Decimal],
    contract_size: Decimal,
    close: Optional[Decimal],
) -> Decimal:
    if (min_qty is not None and min_qty.is_finite() and min_qty > 0
            and close is not None and close.is_finite() and close > 0):
        return max(min_notional_usdt, min_qty * contract_size * close)
    return min_notional_usdt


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
