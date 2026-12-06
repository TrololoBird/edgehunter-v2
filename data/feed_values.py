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
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None

def now_ms():
    return time.time_ns() // 1_000_000
