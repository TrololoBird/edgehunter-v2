"""Market feed constants and value types."""

from __future__ import annotations
import math
import time
from dataclasses import dataclass
from core.types import Candle
from snapshot.store import TIMEFRAME_MS


BINANCE = "binanceusdm"

MINUTE_MS = TIMEFRAME_MS["1m"]

CORE_ROTATION_SECONDS = 4 * 3600

HOT_CAPACITY = 30
PINNED_CAPACITY = 12
RADAR_CAPACITY = 18

MIN_RADAR_TURNOVER = 5_000_000

MIN_CORE_TURNOVER = 12_000_000

MAX_CORE_SPREAD_FRACTION = 0.001

NON_STRUCTURAL_BASES = {
    "USDT", "USDC", "FDUSD", "USDE", "USD1", "USDP", "TUSD", "BUSD", "DAI",
    "USDS", "USDG", "RLUSD", "USDD", "USDX", "SUSD", "PYUSD", "GUSD",
    "BTCDOM", "DEFI", "ALL",
}

@dataclass(frozen=True, slots=True)
class SignalCandleWindow:
    candles: tuple[Candle, ...] = ()
    recovered: tuple[Candle, ...] = ()

def number(value):
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None

_clock_offset_ms: int = 0


def set_clock_offset_ms(offset_ms: int | None) -> None:
    global _clock_offset_ms
    if offset_ms is not None and abs(int(offset_ms)) <= 86_400_000:
        _clock_offset_ms = int(offset_ms)


def get_clock_offset_ms() -> int:
    return _clock_offset_ms


def now_ms() -> int:
    return time.time_ns() // 1_000_000 + _clock_offset_ms
