from dataclasses import replace

from core.types import Candle, MarketSnapshot, StructureLevel, Zone
from engine.course_structure import Pivot, is_level_sawed, range_levels, reversal_levels


def bar(index, close, *, high=None, low=None, opening=None, volume=1):
    return Candle(index * 900_000, close if opening is None else opening,
                  close + .2 if high is None else high, close - .2 if low is None else low,
                  close, volume, volume * close)


def test_sawed_needs_alternating_closes_not_touches():
    meta = StructureLevel("15m", "POC", "LONG", 0, 0, 95, 105, 100, 99, 101, 4, 1, "test")
    zone = Zone("z", "TESTUSDT", 99, 101, "support", 0, (), (), 20, 0, 0, True, structure=meta)
    assert is_level_sawed(zone, tuple(bar(i, 101) for i in range(16))) == (False, 0)
    assert is_level_sawed(zone, tuple(bar(i, p) for i, p in enumerate((101, 99, 101, 99)))) == (True, 3)


def test_neutral_envelope_produces_range_and_stop_volume():
    history = tuple(bar(i, 100 + .2 * (i % 2), volume=3 if i in {35, 39} else 1) for i in range(45))
    bars = (*history, bar(45, 101.3, opening=100.2), bar(46, 101.4))
    snapshot = MarketSnapshot("TESTUSDT", 47 * 900_000)
    result = range_levels(snapshot, "15m", bars, (), lambda _: 0)
    assert {z.structure.kind for z in result if z.structure} >= {"RANGE", "STOP_VOLUME"}


def test_reversal_uses_wider_context_for_continuation():
    bars = [bar(i, 105) for i in range(24)]
    pivots = []
    for i, (side, price) in enumerate(((1, 120), (-1, 110), (1, 115), (-1, 100),
                                        (1, 110), (-1, 103), (1, 115))):
        idx = 2 * i
        bars[idx] = replace(bars[idx], **({"high": price} if side > 0 else {"low": price}))
        pivots.append(Pivot(idx, side, bars[idx]))
    support = pivots[-2]
    bars[15:17] = [bar(15, 101), bar(16, 100)]
    result = reversal_levels("TESTUSDT", "15m", tuple(bars), tuple(pivots), lambda _: -1)
    selected = next(z.structure for z in result if z.structure and z.structure.started_at_ms == support.bar.ts_ms)
    assert selected.kind == "POC"


def test_course_levels_and_bias_do_not_read_future_closed_market_bars():
    import json
    from pathlib import Path

    from engine.course_structure import TIMEFRAME_MS, course_levels

    fixture = json.loads((Path(__file__).parent / "fixtures/chart_public_bars.json").read_text(encoding="utf-8"))
    evidence = {}
    for tf in ("1h", "4h"):
        recorded = fixture["cases"][f"SOLUSDT.{tf}"]["bars"]
        evidence[tf] = tuple(Candle(*row[:-1]) for row in recorded if row[-1] == "final")
    zones_seen = 0
    for reference, idx in (("1h", 125), ("1h", 160), ("4h", 125), ("4h", 160)):
        as_of = evidence[reference][idx].ts_ms + TIMEFRAME_MS[reference]
        prefix = {tf: tuple(bar for bar in series if bar.ts_ms + TIMEFRAME_MS[tf] <= as_of)
                  for tf, series in evidence.items()}
        assert len(prefix[reference]) < len(evidence[reference])
        causal = MarketSnapshot("SOLUSDT", as_of, candles_1h=prefix["1h"], candles_4h=prefix["4h"])
        with_future = replace(causal, candles_1h=evidence["1h"], candles_4h=evidence["4h"])
        straight = course_levels(causal)
        assert course_levels(with_future) == straight, f"future bars changed Course at {reference} {as_of}"
        zones_seen += len(straight[0])
    assert zones_seen > 0, "recording must exercise real zone calculations, not only empty output"
