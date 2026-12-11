from dataclasses import replace

import pytest

from core.types import Candle, MarketSnapshot, StructureLevel, Zone
from engine.volume_profile import hybrid_profile_nodes
from snapshot.store import TIMEFRAME_MS
from strategies.course import _select_tp1, course_decisions, pre_base_swing_extreme
from strategies.course_context import telegram_course_eligible


def sample(tf, kind, direction, freshness="FRESH", retest=False):
    width = TIMEFRAME_MS[tf]
    sign = 1 if direction == "LONG" else -1
    bars = tuple(Candle(i * width, 100, 101, 99, 100, 10, 1000) for i in range(20))
    end = 20 * width
    meta = StructureLevel(tf, kind, direction, 0, end - 2 * width, 96, 104, 100, 100, 100, 1, 1,
                          "test", freshness=freshness, retest_at_ms=end if retest else None)
    zone = Zone("z", "TESTUSDT", 100, 100, "support" if sign > 0 else "resistance", 0, (), (),
                0, 0, end, True, structure=meta)
    snapshot = MarketSnapshot("TESTUSDT", end, price=100 + sign, tick_size=.01, price_ts_ms=end,
                              bids=((99, 1),), asks=((101, 1),))
    return replace(snapshot, **{f"candles_{tf}": bars}), zone


@pytest.mark.parametrize(("direction", "z", "btc"), [("LONG", -4, -1), ("SHORT", 4, 1)])
def test_symmetric_adverse_flush_limit_and_market(direction, z, btc):
    snapshot, zone = sample("1h", "PP_TRUE", direction)
    anomalies = [{"kind": "price_z", "ts_ms": snapshot.as_of_ms, "z_score": z}]
    assert course_decisions(snapshot, [zone], {}, recent_anomalies=anomalies)[0][2] != "COURSE_ADVERSE_FLUSH"
    assert course_decisions(snapshot, [zone], {}, btc_dp15=btc)[0][2] == "COURSE_ADVERSE_FLUSH"
    market, retested = sample("1h", "PP_TRUE", direction, retest=True)
    assert course_decisions(market, [retested], {}, recent_anomalies=anomalies)[0][2] == "COURSE_ADVERSE_FLUSH"


def test_neutral_15m_and_4h_early_reach_confirmation():
    snapshot, zone = sample("15m", "PP_TRUE", "LONG")
    assert course_decisions(snapshot, [zone], {"1h": 0, "4h": 0})[0][2] == "COURSE_WATCH_CONFIRMATION"
    assert course_decisions(snapshot, [zone], {"1h": 0, "4h": -1})[0][2] == "COURSE_HTF_CONFLICT"
    snapshot, zone = sample("4h", "PP_EARLY", "LONG")
    assert course_decisions(snapshot, [zone], {})[0][2] == "COURSE_PP_EARLY_REQUIRES_CONFIRMATION"


def test_pre_base_swing_respects_both_distances():
    bars = tuple(Candle(i, 100, h, 99, 100, 1) for i, h in enumerate((101, 102, 101, 106, 101)))
    assert pre_base_swing_extreme(bars, 5, 100, 101, 1, -1) == 102
    assert pre_base_swing_extreme(bars, 5, 100, 101, .5, -1) is None


def test_hybrid_hvn_supplies_tp1_after_structural_candidates():
    _, zone = sample("1h", "POC", "LONG")
    bars = tuple(Candle(i, 102, 102.1, 101.9, 102, 1, 500) for i in range(100))
    bars += (Candle(101, 104, 105, 103, 104, 1, 1),)
    hvns = [(level, "1h", "hvn_profile") for level in hybrid_profile_nodes(bars)]
    args = (100, 98.5, 105, 1.5, 5, 1, .001, .01, "floor")
    result = _select_tp1(zone.structure, hvns, *args, counter_trend=False)
    assert 101.9 <= result[0] <= 102.1 and result[1:] == ("1h", "hvn_profile")
    assert _select_tp1(zone.structure, [*hvns, (101.7, "15m", "zone")],
                       *args, counter_trend=False) == (101.7, "15m", "zone")


def test_15m_trend_breakout_accepts_bb_squeeze():
    setup = {"structure_tf": "15m", "context_snapshot": {"data_complete": 1, "bb_squeeze": 1}}
    assert telegram_course_eligible(setup, direction="LONG", strategy_id="TREND_BREAKOUT")
    setup["context_snapshot"]["bb_squeeze"] = 0
    assert not telegram_course_eligible(setup, direction="LONG", strategy_id="TREND_BREAKOUT")
