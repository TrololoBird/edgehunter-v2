from dataclasses import replace

import pytest

from core.types import Candle, MarketSnapshot, StructureLevel, Zone
from engine.course_structure import base_profile, confirmed_pivots, is_level_sawed, range_levels, reversal_levels
from snapshot.store import TIMEFRAME_MS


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


@pytest.mark.parametrize("sign", [1, -1])
def test_continuation_swing_is_not_a_volume_poc(sign):
    timeframe = "15m"
    width = TIMEFRAME_MS[timeframe]
    # A local higher-high/higher-low reversal nested in an older falling trend.
    # Reflection around 110 makes the corresponding LONG case.
    anchors = ((0, 116.), (6, 120.), (11, 110.), (16, 115.), (21, 100.), (26, 110.),
               (31, 103.), (36, 115.), (37, 111.), (38, 107.), (39, 102.), (40, 101.), (41, 100.))
    bars = []
    for (start, first), (stop, last) in zip(anchors, anchors[1:]):
        for index in range(start, stop):
            price = 110 + sign * (first + (last - first) * (index - start) / (stop - start) - 110)
            bars.append(bar(index, price + sign * .01, high=price + .05, low=price - .05,
                            opening=price - sign * .01, volume=100))
    series = tuple(bars)
    pivots = confirmed_pivots(series)
    assert [p.index for p in pivots[-4:]] == [21, 26, 31, 36]
    assert all(b.low <= min(b.open, b.close) <= max(b.open, b.close) <= b.high for b in series)
    # After only one closed confirming body, nothing may appear at the reference swing.
    assert all(z.structure.started_at_ms != 31 * width
               for z in reversal_levels("TESTUSDT", timeframe, series[:-1], pivots))
    levels = reversal_levels("TESTUSDT", timeframe, series, pivots)
    selected, = (z.structure for z in levels if z.structure.started_at_ms == 31 * width)
    assert selected.direction == ("SHORT" if sign > 0 else "LONG")
    assert selected.breakout_at_ms == 41 * width
    assert selected.kind == "PP_TRUE"
    assert selected.profile_method == "pivot_wick"
    assert selected.volume_poc is None
    interval = series[31:39]
    profile = base_profile(interval, min(row.low for row in interval), max(row.high for row in interval), width, {})
    assert profile is not None
    assert selected.poc != pytest.approx(profile[0][0])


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
