from dataclasses import replace

import pytest

from core.types import Candle, MarketSnapshot, StructureLevel, Zone
from engine.volume_profile import hybrid_profile_nodes
from snapshot.store import TIMEFRAME_MS
from strategies.course import TP1QuoteModel, select_course_tp1, course_decisions, pre_base_swing_extreme
from engine.course_structure import can_merge_ranges, compact_zone
from strategies.course_context import course_score_route, score_course


def sample(tf, kind, direction, freshness="FRESH", retest=False):
    width = TIMEFRAME_MS[tf]
    sign = 1 if direction == "LONG" else -1
    bars = tuple(Candle(i * width, 100, 101, 99, 100, 10, 1000) for i in range(20))
    end = 20 * width
    meta = StructureLevel(tf, kind, direction, 0, end - 2 * width, 98, 102, 100, 100, 100, 1, 1,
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
    assert course_decisions(snapshot, [zone], {}, recent_anomalies=anomalies)[0].final_reason != "COURSE_ADVERSE_FLUSH"
    assert course_decisions(snapshot, [zone], {}, btc_dp15=btc)[0].final_reason != "COURSE_ADVERSE_FLUSH"
    market, retested = sample("1h", "PP_TRUE", direction, retest=True)
    assert course_decisions(market, [retested], {}, recent_anomalies=anomalies)[0].final_reason == "COURSE_ADVERSE_FLUSH"


def test_neutral_15m_and_4h_early_reach_confirmation():
    snapshot, zone = sample("15m", "PP_TRUE", "LONG")
    assert course_decisions(snapshot, [zone], {"1h": 0, "4h": 0})[0].final_reason != "COURSE_WATCH_CONFIRMATION"
    assert course_decisions(snapshot, [zone], {"1h": 0, "4h": -1})[0].final_reason != "COURSE_HTF_CONFLICT"
    snapshot, zone = sample("4h", "PP_EARLY", "LONG")
    assert course_decisions(snapshot, [zone], {})[0].final_reason != "COURSE_PP_EARLY_REQUIRES_CONFIRMATION"


def test_pre_base_swing_respects_both_distances():
    bars = tuple(Candle(i, 100, h, 99, 100, 1) for i, h in enumerate((101, 102, 101, 106, 101)))
    assert pre_base_swing_extreme(bars, 5, 100, 101, 1, -1) == 102
    assert pre_base_swing_extreme(bars, 5, 100, 101, .5, -1) is None


def test_hybrid_hvn_supplies_tp1_after_structural_candidates():
    _, zone = sample("1h", "POC", "LONG")
    bars = tuple(Candle(i, 102, 102.1, 101.9, 102, 1, 500) for i in range(100))
    bars += (Candle(101, 104, 105, 103, 104, 1, 1),)
    hvns = [(level, "1h", "hvn_profile") for level in hybrid_profile_nodes(bars)]
    args = (100, 98.5, 105, 1.5, 5, TP1QuoteModel(1, .001, .01, "floor"))
    result = select_course_tp1(zone.structure, hvns, *args, counter_trend=False)
    assert 101.9 <= result[0] <= 102.1
    assert result[1:] == ("1h", "hvn_profile")
    assert select_course_tp1(zone.structure, [*hvns, (101.7, "15m", "zone")],
                       *args, counter_trend=False) == (101.7, "15m", "zone")


@pytest.mark.parametrize(("tf", "score", "reason"), [
    ("15m", 74, "COURSE_SCORE_WATCH"), ("15m", 75, None), ("1h", 70, None),
    ("4h", 69, "COURSE_SCORE_WATCH"), ("4h", 50, "COURSE_SCORE_WATCH"),
    ("1h", 49, "COURSE_SCORE_BELOW_THRESHOLD"),
])
def test_score_routing(tf, score, reason):
    assert course_score_route(tf, score) == reason


def test_neutral_spot_flow_contributes_zero_without_penalty():
    score, factors = score_course(htf_trends=(0, 0), sign=1, counter_trend=False,
                                 confirmed_counter=False, freshness="FRESH", kind="RANGE",
                                 confirmed=False, flow=0,
                                 indicator_confirmed=False, structural_tp1=True)
    assert score == 65
    assert factors["flow"] == 0


@pytest.mark.parametrize(("tf", "fraction"), [("15m", .06), ("1h", .10), ("4h", .14), ("1d", .18)])
def test_compact_zone_uses_stricter_of_percentage_and_atr(tf, fraction):
    half = 50 * fraction
    assert compact_zone(tf, 100 - half, 100 + half, 20)
    assert not compact_zone(tf, 99.9 - half, 100.1 + half, 20)
    assert not compact_zone(tf, 98, 102, 1)


def test_merge_rejects_chain_and_intervening_excursion():
    assert can_merge_ranges("15m", 98, 101, 1, ())
    assert not can_merge_ranges("15m", 98, 102, 1, ())
    assert not can_merge_ranges("15m", 98, 101, 1, (Candle(0, 100, 102.6, 99, 100, 1),))


@pytest.mark.parametrize("funding", (-.004, .004))
def test_course_rejects_cumulative_funding_at_v24_1_boundary(funding):
    snapshot, zone = sample("1h", "PP_TRUE", "LONG")
    assert course_decisions(snapshot, [zone], {}, phase_context={
        "funding_8h": -.000765173, "funding_24h": funding,
    })[0].final_reason == "COURSE_PUMP_DUMP_REGIME"


def test_partial_senior_alignment_and_context_penalties_are_accounted():
    score, factors = score_course(htf_trends=(0, 1), sign=1, counter_trend=False,
                                 confirmed_counter=False, freshness="FRESH", kind="RANGE",
                                 confirmed=False, flow=-10,
                                 indicator_confirmed=True, structural_tp1=True, context_penalties=-20)
    assert factors["htf"] == 15
    assert factors["flow"] == -10
    assert factors["context_penalties"] == -20
    assert score == sum(factors.values()) == 45


def test_missing_quarter_anchor_is_reported_without_an_admission_candidate():
    from strategies.course import CourseBarDecisions

    snapshot, zone = sample("1h", "PP_TRUE", "LONG")
    decision, = course_decisions(snapshot, [zone], {}, bar_decisions=CourseBarDecisions())
    assert decision.evaluation_status == "not_evaluated"
    assert decision.final_reason == "COURSE_NO_15M_ANCHOR"
    assert decision.plan is None


def _weakened_pp_example(side):
    sign = 1 if side == "LONG" else -1
    snapshot, zone = sample("1h", "PP_TRUE", side, freshness="WEAKENED", retest=True)
    width = TIMEFRAME_MS["1h"]
    bars = tuple(Candle(i * width, 100 + sign * .18, 101.22, 98.82, 100 + sign * .18, 1_000, 250_000)
                 for i in range(19))
    bars += (Candle(19 * width, 100 + sign * .18, 101.25, 98.8, 100 + sign * .05, 1_000, 250_000),)
    price = bars[-1].close
    active = replace(
        zone, touches=2,
        structure=replace(zone.structure, base_low=97.8, base_high=102.2,
                          freshness_at_ms=snapshot.as_of_ms - width,
                          wick_low=97.8 if sign > 0 else None, wick_high=102.2 if sign < 0 else None),
    )
    opposing = "SHORT" if sign > 0 else "LONG"
    target_price = 100 + sign * 7
    target = replace(
        zone, zone_id="target", low=target_price, high=target_price, side="resistance" if sign > 0 else "support",
        structure=replace(zone.structure, kind="POC", direction=opposing, base_low=target_price - .2,
                          base_high=target_price + .2, poc=target_price, value_low=target_price,
                          value_high=target_price, retest_at_ms=None, freshness="FRESH"),
    )
    snapshot = replace(snapshot, candles_1h=bars, price=price, bids=((price - .005, 1),), asks=((price + .005, 1),))
    return snapshot, active, target, sign


@pytest.mark.parametrize("side", ["LONG", "SHORT"])
@pytest.mark.parametrize(("evidence", "admit"), [
    ("absent", False),
    ("trend_only", False),
    ("poc_only", False),
    ("stop_volume_only", False),
    ("at_first_touch", False),
    ("future_break", False),
    ("future_confirmation", False),
    ("opposite_break", False),
    ("true_break", True),
    ("early_break_at_close", True),
])
def test_weakened_pp_requires_new_confirmed_mtf_break(side, evidence, admit):
    snapshot, active, target, sign = _weakened_pp_example(side)
    close = snapshot.as_of_ms
    trends = {"4h": sign, "1d": sign}
    zones = [active, target]
    if evidence == "trend_only":
        trends["15m"] = sign
    elif evidence != "absent":
        kind = {"poc_only": "POC", "stop_volume_only": "STOP_VOLUME",
                "early_break_at_close": "PP_EARLY"}.get(evidence, "PP_TRUE")
        stamp = {"at_first_touch": active.structure.freshness_at_ms, "future_break": close + 1,
                 "early_break_at_close": close}.get(evidence, close - 15 * 60_000)
        confirmation = close + 1 if evidence == "future_confirmation" else stamp
        direction = target.structure.direction if evidence == "opposite_break" else side
        zones.append(replace(
            active, zone_id="mtf", confirmed_at=confirmation, structure_confirmed_at=confirmation,
            structure=replace(active.structure, timeframe="15m", kind=kind,
                              direction=direction, breakout_at_ms=stamp, retest_at_ms=None, freshness="FRESH"),
        ))
    diagnostics = {}
    decision = next(d for d in course_decisions(
        snapshot, zones, trends, diagnostics=diagnostics, futures_cvd_15m=sign * 100_000,
    ) if d.zone.zone_id == active.zone_id)
    watch = diagnostics[active.zone_id]["watch_confirmation"]["state"]
    if admit:
        assert decision.evaluation_status == "passed"
        assert decision.plan.entry_mode == "next_open"
        assert watch == "confirmed"
    else:
        assert decision.evaluation_status == "rejected"
        assert decision.final_reason == "COURSE_WATCH_CONFIRMATION"
        assert decision.plan is None
        assert watch == "awaiting_mtf_break"


@pytest.mark.parametrize(("sign", "early"), [(1, False), (-1, False), (1, True), (-1, True)])
def test_course_reversal_kind_preserves_confirmed_pivot_progression(sign, early):
    from engine.course_structure import course_levels

    width = TIMEFRAME_MS["1h"]
    # The last high is higher for a true bearish reversal and lower for an early one.
    # Mirroring the prices exercises the bullish case with the same candle timings.
    anchors = [(0, 100.), (10, 97.8), (15, 100.075), (20, 99.175)]
    anchors.extend([(25, 99.775), (26, 99.65), (27, 99.42)] if early
                   else [(25, 102.575), (26, 101.9), (27, 100.53)])
    anchors.extend([(28, 98.87), (29, 98.57), (30, 98.19)])
    bars = []
    for (start, first), (stop, last) in zip(anchors, anchors[1:]):
        for index in range(start, stop):
            price = 100 + sign * (first + (last - first) * (index - start) / (stop - start) - 100)
            bars.append(Candle(
                index * width, price - sign * .02, price + .2, price - .2, price + sign * .02, 100., 10_000.,
            ))
    direction = "SHORT" if sign > 0 else "LONG"
    for cutoff in (27, 28, 29, 30):
        # Even if supplied the full history, Course must not see the second body before it closes.
        snapshot = MarketSnapshot("TESTUSDT", cutoff * width, price=bars[cutoff - 1].close, candles_1h=tuple(bars))
        zones, _ = course_levels(snapshot)
        found = [z.structure for z in zones if z.structure.started_at_ms == 20 * width
                 and z.structure.direction == direction]
        if cutoff < 30:
            assert not found
        else:
            assert [(level.kind, level.breakout_at_ms) for level in found] == [
                ("PP_EARLY" if early else "PP_TRUE", 30 * width),
            ]
