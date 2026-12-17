"""Immutable domain types shared by the isolated EdgeHunter v2 core."""

from dataclasses import dataclass
from typing import Literal, Optional, TypedDict

OUTCOME_POLICY_ID = "signal_book_w4"
FLAT_R_EPS = 0.005
BE_EXIT_REASONS = ("BE", "AMBIGUOUS_BE")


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
class StructureLevel:
    timeframe: str
    kind: str
    direction: str
    started_at_ms: int
    breakout_at_ms: int
    base_low: float
    base_high: float
    poc: float
    value_low: float
    value_high: float
    contacts: int
    volume_share: float
    profile_method: str
    reacted: bool = False
    invalidated: bool = False
    retest_at_ms: Optional[int] = None
    wick_low: Optional[float] = None
    wick_high: Optional[float] = None
    invalidated_at_ms: Optional[int] = None
    flipped_from: Optional[str] = None
    entry_revision_ms: Optional[int] = None
    parent_zone_id: Optional[str] = None
    setup_origin: Optional[str] = None
    freshness: Optional[str] = None
    freshness_at_ms: Optional[int] = None
    minute_coverage_pct: Optional[float] = None
    volume_poc: Optional[float] = None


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
    structure: Optional[StructureLevel] = None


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
    context: Optional[dict] = None


class ExitPolicy(TypedDict):
    mode: Literal["tp1_full", "tp2_full"]
    tp1_weight: float
    tp2_weight: float


def course_exit_policy(tp1_full: bool) -> ExitPolicy:
    if tp1_full:
        return {"mode": "tp1_full", "tp1_weight": 1.0, "tp2_weight": 0.0}
    return {"mode": "tp2_full", "tp1_weight": 0.0, "tp2_weight": 1.0}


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
    setup_kind: Optional[str] = None
    structure_tf: Optional[str] = None
    trigger_tf: Optional[str] = None
    entry_mode: str = "limit"
    invalidation_low: Optional[float] = None
    invalidation_high: Optional[float] = None
    structure_atr: Optional[float] = None
    counter_trend: bool = False
    exit_policy: Optional[ExitPolicy] = None

    @property
    def tp1_full(self) -> bool:
        return self.exit_policy["mode"] == "tp1_full" if self.exit_policy else self.counter_trend

    @property
    def target_price(self) -> Optional[float]:
        if self.tp1_full:
            return self.tp1
        return self.tp2 if self.tp2 is not None else self.tp1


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
    source_venue: str = "binanceusdm"
    price_ts_ms: Optional[int] = None
    live_candle_1d: Optional[Candle] = None
    spot_cvd_15m: Optional[float] = None
    futures_cvd_15m: Optional[float] = None
    spot_cvd_1h: Optional[float] = None
    futures_cvd_1h: Optional[float] = None
