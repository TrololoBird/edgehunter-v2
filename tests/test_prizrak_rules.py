from dataclasses import replace
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from core.types import Candle, StructureLevel
from engine.course_structure import _zone
from strategies.course import _stop_buffer, _nested_geometry
from strategies.course_context import cme_weekend


def level(tf="1h", poc=100, low=97, high=104):
    return StructureLevel(tf, "POC", "LONG", 0, 3_600_000, low, high, poc, poc - 1, poc + 1, 4, .7, "fixture")


def bars(*prices):
    return tuple(Candle((i + 1) * 3_600_000, o, h, l, c, 100) for i, (o, h, l, c) in enumerate(prices))


def test_zone_freshness_requires_swing_taken_and_preserves_double_trap():
    meta = level()
    assert _zone("BTCUSDT", meta, (), 1).structure.freshness == "FRESH"
    approach = (105, 108, 104, 105)
    touch = (105, 106, 100, 104)
    trap_out = (105, 106, 96, 96)
    trap_back = (96, 107, 95, 104)
    assert _zone("BTCUSDT", meta, bars(approach, touch), 1).structure.freshness == "WEAKENED"
    assert _zone("BTCUSDT", meta, bars(approach, touch, (104, 109, 103, 108)), 1).structure.freshness == "USED"
    assert _zone("BTCUSDT", meta, bars(approach, trap_out, trap_back), 1).structure.freshness == "DOUBLE_TRAP"
    assert _zone("BTCUSDT", meta, bars(approach, trap_out, (96, 103, 95, 100)), 1).structure.freshness == "WEAKENED"
    assert not _zone("BTCUSDT", meta, bars(approach, trap_out, (96, 97, 93, 95)), 1).is_active


def test_base_stop_and_refined_entry_respect_structure_and_net_rr():
    primary = _zone("BTCUSDT", replace(level(), value_low=97), (), 1)
    lower = _zone("BTCUSDT", level("4h", poc=96, low=95, high=97), (), 1)
    sniper = _zone("BTCUSDT", level("15m", poc=100, low=99, high=101), (), 1)
    deeper = _zone("BTCUSDT", level("15m", poc=98, low=97, high=99), (), 1)
    geometry = _nested_geometry(primary, [primary, lower, sniper, deeper], 1, 2, .01, .15, 100, 96, 116, .001)
    assert geometry["base_on_base"]["sl"] < 95
    assert geometry["sniper_confluence"]["zone_id"] == sniper.zone_id
    assert geometry["mtf_refined_entry"]["entry"] == 98
    assert geometry["mtf_refined_entry"]["sl"] < primary.structure.base_low
    assert _stop_buffer(primary.structure, .15, (), 100) == pytest.approx(1.05)


def test_range_stop_buffer_uses_base_height_without_atr():
    rng = StructureLevel("1h", "RANGE", "LONG", 0, 3_600_000, 95, 105, 95, 95, 95, 4, 0.0,
                         "range_boundary", wick_low=95, wick_high=105)
    intact_bar = (Candle(3_600_000, 98, 101, 96, 100, 100),)
    swept_bar = (Candle(3_600_000, 98, 101, 94, 100, 100),)
    assert _stop_buffer(rng, .15, intact_bar, 100) == pytest.approx(1.2)
    assert _stop_buffer(rng, .15, swept_bar, 100) == pytest.approx(2.0)
    wide = replace(rng, base_low=50, base_high=150, wick_low=50, wick_high=150)
    assert _stop_buffer(wide, .15, swept_bar, 100) == pytest.approx(5.0)


def test_weekend_cme_warning_flags_intraday_and_weekend_bases_only():
    from core.types import MarketSnapshot
    from strategies.course import course_decisions

    chicago = ZoneInfo("America/Chicago")

    def at(day, hour):
        return int(datetime(2026, 12, day, hour, tzinfo=chicago).timestamp() * 1000)

    weekend_ms = at(5, 12)  # Saturday 12:00 Chicago
    weekday_start = at(3, 10)  # Thursday
    weekday_end = at(3, 14)

    def make_bars(tf, count):
        step = 3_600_000 if tf == "1h" else 14_400_000
        start = weekend_ms - count * step
        return tuple(Candle(start + i * step, 100, 102, 99, 101, 100) for i in range(count))

    snap = MarketSnapshot("BTCUSDT", weekend_ms, price=105.0, price_ts_ms=weekend_ms, tick_size=0.1,
                          bids=((104.9, 10.0),), asks=((105.0, 10.0),),
                          candles_15m=make_bars("1h", 30), candles_1h=make_bars("1h", 30),
                          candles_4h=make_bars("4h", 30))

    def zone_for(tf, started, breakout):
        meta = StructureLevel(tf, "POC", "LONG", started, breakout, 97, 102, 100, 99, 101, 4, .7, "fixture")
        return _zone("BTCUSDT", meta, (), 1)

    z_1h_weekday = zone_for("1h", weekday_start, weekday_end)
    z_4h_weekday = zone_for("4h", weekday_start, weekday_end)
    z_4h_weekend = zone_for("4h", at(5, 4), at(5, 8))
    tp_target = _zone("BTCUSDT", StructureLevel("4h", "POC", "SHORT", weekday_start, weekday_end,
                                                118, 122, 120, 119, 121, 4, .7, "fixture"), (), -1)
    diagnostics = {}
    course_decisions(snap, [z_1h_weekday, z_4h_weekday, z_4h_weekend, tp_target],
                     {"1h": 1, "4h": 1, "1d": 1}, diagnostics=diagnostics)
    assert diagnostics[z_1h_weekday.zone_id]["geometry"]["weekend_cme_warning"] is True
    assert diagnostics[z_4h_weekday.zone_id]["geometry"]["weekend_cme_warning"] is False
    assert diagnostics[z_4h_weekend.zone_id]["geometry"]["weekend_cme_warning"] is True
    assert diagnostics[z_4h_weekend.zone_id]["geometry"]["weekend_formed"] is True


def test_cme_weekend_distinguishes_calendar_from_current_maintenance():
    chicago = ZoneInfo("America/Chicago")

    def at(month, day, hour):
        return int(datetime(2026, month, day, hour, tzinfo=chicago).timestamp() * 1000)

    assert cme_weekend(at(5, 23, 14)) == (True, True)
    assert cme_weekend(at(12, 5, 3)) == (True, True)
    assert cme_weekend(at(12, 5, 4)) == (True, False)
    assert cme_weekend(at(12, 6, 16)) == (True, False)
    assert cme_weekend(at(12, 6, 17)) == (False, False)


def test_senior_geometry_is_reused_after_a_junior_close(candle):
    from core.types import MarketSnapshot
    from engine.course_structure import course_levels

    senior = tuple(replace(candle, ts_ms=i * 3_600_000) for i in range(14))
    junior = tuple(replace(candle, ts_ms=i * 300_000) for i in range(168))
    snapshot = MarketSnapshot("BTCUSDT", 14 * 3_600_000, candles_1h=senior, candles_5m=junior)
    cache = {}
    course_levels(snapshot, geometry_cache=cache)
    hour = cache["1h", "structure"]
    five_minutes = cache["5m", "structure"]
    updated = replace(snapshot, as_of_ms=snapshot.as_of_ms + 300_000,
                      candles_5m=(*junior, replace(candle, ts_ms=snapshot.as_of_ms)))
    expected = course_levels(updated)
    assert course_levels(updated, geometry_cache=cache) == expected
    assert cache["1h", "structure"] is hour
    assert cache["5m", "structure"] is not five_minutes
