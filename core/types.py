"""Immutable domain types shared by the isolated EdgeHunter v2 core."""

from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True, slots=True)
class Candle:
    """A closed OHLCV candle; timestamps are Unix milliseconds."""

    ts_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    quote_volume: Optional[float] = None
    taker_buy_quote: Optional[float] = None


@dataclass(frozen=True, slots=True)
class Zone:
    zone_id: str
    symbol: str
    low: float
    high: float
    side: str
    score: float
    sources: tuple[str, ...]
    tags: tuple[str, ...]
    touches: int
    extreme_ts: Optional[int]
    confirmed_at: Optional[int]
    is_active: bool
    structure_confirmed_at: Optional[int] = None


@dataclass(frozen=True, slots=True)
class AnomalyEvent:
    event_id: str
    symbol: str
    ts_ms: int
    kind: str
    z_score: Optional[float]
    value_usd: Optional[float]
    near_zone_id: Optional[str]
    near_zone_label: Optional[str]
    in_zone: Optional[bool] = None
    zone_distance_atr: Optional[float] = None


@dataclass(frozen=True, slots=True)
class SignalPlan:
    signal_id: str
    symbol: str
    strategy_id: str
    direction: str
    state: str
    formed_at_ms: int
    triggered_at_ms: Optional[int]
    entry: Optional[float]
    sl: Optional[float]
    tp1: Optional[float]
    tp2: Optional[float]
    cost_pct: Optional[float]
    rr_net: Optional[float]
    zone_id: Optional[str]
    reject_reason: Optional[str]


@dataclass(frozen=True, slots=True)
class MarketSnapshot:
    symbol: str
    as_of_ms: int
    price: Optional[float] = None
    tick_size: Optional[float] = None
    adv_24h: Optional[float] = None
    atr_15m: Optional[float] = None
    atr_1h: Optional[float] = None
    atr_4h: Optional[float] = None
    candles_1m: Optional[tuple[Candle, ...]] = None
    candles_5m: Optional[tuple[Candle, ...]] = None
    candles_15m: Optional[tuple[Candle, ...]] = None
    candles_1h: Optional[tuple[Candle, ...]] = None
    candles_4h: Optional[tuple[Candle, ...]] = None
    candles_1d: Optional[tuple[Candle, ...]] = None
    candles_1w: Optional[tuple[Candle, ...]] = None
    zones: Optional[tuple[Zone, ...]] = None
    anomalies: Optional[tuple[AnomalyEvent, ...]] = None
    liq_levels: Optional[tuple[tuple[float, float, str], ...]] = None
    funding_rate: Optional[float] = None
    ls_global: Optional[float] = None
    top_ratio: Optional[float] = None
    spot_cvd: Optional[float] = None
    futures_cvd: Optional[float] = None
    oi_usd: Optional[float] = None
    bids: Optional[tuple[tuple[float, float], ...]] = None
    asks: Optional[tuple[tuple[float, float], ...]] = None
    orderbook_ts_ms: Optional[int] = None
    has_spot_market: Optional[bool] = None
