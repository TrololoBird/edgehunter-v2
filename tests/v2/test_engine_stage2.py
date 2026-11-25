"""Deterministic engine checks using explicit observations and closed candle data."""

from core.types import Candle, MarketSnapshot, Zone
from engine.anomalies import AnomalyDetector, AnomalyFrame
from engine.levels import LevelCandidate, LevelEngine, TagObservation
from engine.liq_map import (
    cex_input_from_oi_history,
    CexEstimateInput,
    HyperliquidPosition,
    LiquidationMapEngine,
)
from snapshot.store import FlowPoint


def _snapshot(*, price: float = 100.0, as_of_ms: int = 10_000) -> MarketSnapshot:
    return MarketSnapshot("BTC/USDT:USDT", as_of_ms, price=price, tick_size=0.01, atr_15m=1.0, atr_1h=2.0)


def test_swing_is_invisible_before_confirmation_time() -> None:
    snapshot = _snapshot(as_of_ms=1_000_000)
    levels = [
        LevelCandidate("confirmed", snapshot.symbol, 99, 99, "swing_1h", 100, 900_000, 0, "support"),
        LevelCandidate("future", snapshot.symbol, 101, 101, "swing_4h", 200, 1_000_001, 0, "resistance"),
    ]
    result = LevelEngine(min_zones=1, max_zones=3).build(snapshot, levels)
    assert {source for zone in result.zones for source in zone.sources} == {"swing_1h"}
    assert result.future_or_unconfirmed_count == 1

    base = 1_000_000
    candles = []
    for index in range(15):
        high = 110.0 if index == 5 else 100.0
        candles.append(Candle(base + index * 3_600_000, 95.0, high, 90.0, 95.0, 1.0))
    before = MarketSnapshot(snapshot.symbol, base + 8 * 3_600_000 - 1, price=105.0, atr_1h=10.0,
                            candles_1h=tuple(candles))
    after = MarketSnapshot(snapshot.symbol, base + 8 * 3_600_000, price=105.0, atr_1h=10.0,
                           candles_1h=tuple(candles))
    engine = LevelEngine(min_zones=1, max_zones=5, max_distance_atr=None)
    before_zones = engine.build(before).zones
    after_zones = engine.build(after).zones
    assert not any("swing_1h" in zone.sources for zone in before_zones)
    assert any("swing_1h" in zone.sources for zone in after_zones)

def test_many_raw_levels_cluster_to_three_to_five_distinct_zones() -> None:
    snapshot = _snapshot()
    levels = []
    for index in range(40):
        center = 94.0 + (index // 8) * 3.0 + (index % 4) * 0.04
        side = "support" if center < snapshot.price else "resistance"
        levels.append(LevelCandidate(
            f"raw-{index}", snapshot.symbol, center, center, "swing_4h", index, 9_000, index % 4, side,
        ))
    tags = [TagObservation("EQL", 94.08, 9_000), TagObservation("VWAP", 100.5, 9_000)]
    result = LevelEngine(cluster_atr_multiple=0.25).build(snapshot, levels, tags)
    assert 3 <= len(result.zones) <= 5
    assert len({zone.zone_id for zone in result.zones}) == len(result.zones)
    assert all(0.0 <= zone.score <= 10.0 for zone in result.zones)
    assert all(zone.confirmed_at <= snapshot.as_of_ms for zone in result.zones)
    assert any(zone.tags for zone in result.zones)
    assert all(tag not in zone.sources for zone in result.zones for tag in zone.tags)
    ordered = sorted(result.zones, key=lambda zone: zone.low)
    assert all(right.low - left.high > 0.5 for left, right in zip(ordered, ordered[1:]))


def test_anomaly_is_associated_with_near_and_far_zones() -> None:
    base = (0.0, 0.002, -0.001, 0.001) * 8
    near_zone = Zone("near", "BTC/USDT:USDT", 99.0, 100.5, "support", 6.0,
                     ("swing_1h",), (), 0, 100, 200, True)
    far_zone = Zone("far", "BTC/USDT:USDT", 120.0, 121.0, "resistance", 5.0,
                    ("swing_4h",), (), 0, 100, 200, True)
    detector = AnomalyDetector(min_history=20)
    frame_near = AnomalyFrame(_snapshot(price=100.0), price_change=0.05, price_history=base)
    frame_far = AnomalyFrame(_snapshot(price=100.0), price_change=0.05, price_history=base)
    near = detector.detect(frame_near, (near_zone, far_zone))
    far = detector.detect(frame_far, (far_zone,))
    assert near and near[0].in_zone is True and near[0].nearest_zone_id == "near"
    assert far and far[0].in_zone is False and far[0].nearest_zone_id == "far"
    assert far[0].zone_distance_atr is not None and far[0].zone_distance_atr > 0
    future_zone = Zone("future", "BTC/USDT:USDT", 99.0, 100.0, "support", 9.0,
                       ("swing_1h",), (), 0, 300, 10_001, True)
    filtered = detector.detect(frame_near, (future_zone,))
    assert filtered and filtered[0].in_zone is False and filtered[0].nearest_zone_id is None


def test_liquidation_map_aggregates_facts_and_estimates_and_preserves_none() -> None:
    engine = LiquidationMapEngine()
    bars = (
        Candle(800, 100.0, 102.0, 99.0, 101.0, 1.0),
        Candle(900, 101.0, 103.0, 100.0, 102.0, 1.0),
    )
    positions = (
        HyperliquidPosition("fact-long", "long", 95.0, 25_000.0, 800, 850),
        HyperliquidPosition("fact-short", "short", 106.0, 30_000.0, 800, 850),
        HyperliquidPosition("future", "short", 108.0, 50_000.0, 900, 1_001),
    )
    cex = CexEstimateInput(oi_delta_usd=100_000.0, reference_price=102.0, as_of_ms=1_000,
                           oi_delta_started_at_ms=700, price_history=bars)
    result = engine.build(as_of_ms=1_000, reference_price=102.0,
                          hyperliquid_positions=positions, cex=cex, tick_size=0.01, atr_1h=5.0)
    assert result.hyperliquid_fact is not None
    assert result.hyperliquid_fact.excluded_unconfirmed == 1
    assert result.cex_est is not None and result.cex_est.available
    assert result.top_magnet is not None and result.bottom_magnet is not None
    assert result.bins and result.cascade_threshold is not None
    from core.math_utils import round_to_tick
    for price in (result.top_magnet.price, result.bottom_magnet.price, result.cascade_threshold):
        assert price == round_to_tick(price, 0.25)
    assert all("cex_est" in bin_.layers or "hyperliquid_fact" in bin_.layers for bin_ in result.bins)

    missing = engine.build(as_of_ms=1_000, reference_price=102.0,
                           hyperliquid_positions=None, cex=None, atr_1h=5.0)
    assert missing.hyperliquid_fact is None and missing.cex_est is None
    assert missing.top_magnet is None and missing.bottom_magnet is None
    assert missing.cascade_threshold is None and missing.bins == ()


def test_hyperliquid_outlier_outside_price_atr_window_cannot_become_magnet() -> None:
    result = LiquidationMapEngine().build(
        as_of_ms=1_000,
        reference_price=100.0,
        atr_1h=10.0,
        hyperliquid_positions=(
            HyperliquidPosition("far-short", "short", 1_000.0, 50_000.0, 900, 950),
        ),
        cex=None,
    )
    assert result.hyperliquid_fact is not None
    assert result.hyperliquid_fact.bins == ()
    assert result.hyperliquid_fact.excluded_out_of_range == 1
    assert result.top_magnet is None and result.bottom_magnet is None
    assert result.cascade_threshold is None


def test_hyperliquid_fact_only_uses_the_requested_coin() -> None:
    result = LiquidationMapEngine().build(
        as_of_ms=1_000, reference_price=100.0, atr_1h=10.0, symbol="BTC/USDT:USDT",
        hyperliquid_positions=(
            HyperliquidPosition("btc", "long", 95.0, 1_000.0, 900, 950, coin="BTC"),
            HyperliquidPosition("eth", "short", 105.0, 9_000.0, 900, 950, coin="ETH"),
        ),
        cex=None,
    )
    assert result.hyperliquid_fact is not None
    assert len(result.hyperliquid_fact.bins) == 1
    assert result.hyperliquid_fact.bins[0].price == 95.0


def test_missing_atr_does_not_create_unbounded_liquidation_magnets() -> None:
    result = LiquidationMapEngine().build(
        as_of_ms=1_000,
        reference_price=100.0,
        atr_1h=None,
        hyperliquid_positions=(
            HyperliquidPosition("near-short", "short", 105.0, 50_000.0, 900, 950),
        ),
        cex=None,
    )
    assert result.hyperliquid_fact is not None and result.hyperliquid_fact.bins == ()
    assert result.hyperliquid_fact.excluded_out_of_range == 1
    assert result.top_magnet is None and result.bottom_magnet is None


def test_cex_input_uses_dollar_oi_delta_and_only_closed_causal_bars() -> None:
    bars = (
        Candle(10_000, 100.0, 101.0, 99.0, 100.0, 1.0),
        Candle(70_000, 100.0, 102.0, 99.5, 101.0, 1.0),
        Candle(130_000, 101.0, 103.0, 100.5, 102.0, 1.0),
    )
    points = (
        FlowPoint(60_000, None, None, 1_000.0),
        FlowPoint(120_000, None, None, 1_075.0),
        FlowPoint(240_000, None, None, 9_000.0),
    )
    source = cex_input_from_oi_history(
        points, reference_price=102.0, as_of_ms=200_000, price_history=bars,
    )
    assert source is not None
    assert source.oi_delta_usd == 75.0
    assert source.oi_delta_started_at_ms == 60_000
    assert [bar.ts_ms for bar in source.price_history or ()] == [10_000, 70_000, 130_000]
