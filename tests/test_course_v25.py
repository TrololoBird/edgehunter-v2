from strategies.course_context import normalized_flow_score, trapped_open_interest


def test_flow_is_continuous_at_old_threshold_and_scales_with_turnover():
    assert normalized_flow_score(14_999, 100_000)[0] == normalized_flow_score(15_001, 100_000)[0]
    assert normalized_flow_score(15_000, 100_000)[0] == 11
    assert normalized_flow_score(15_000, 1_000_000)[0] == 0
    assert normalized_flow_score(-20_000, 100_000, 20_000, 50_000)[0] == -6
    assert normalized_flow_score(20_000, 100_000, adverse=True)[0] == -5


def test_base_oi_distinguishes_build_unwind_and_missing_history():
    assert trapped_open_interest(((0, 100), (900_000, 105), (1_800_000, 104)), 0, 900_000, 1_800_000) == (8, .05, .8)
    assert trapped_open_interest(((0, 100), (900_000, 105), (1_800_000, 100)), 0, 900_000, 1_800_000)[0] == -5
    assert trapped_open_interest(((0, 100), (900_000, 100), (1_800_000, 100)), 0, 900_000, 1_800_000)[0] == 0
    assert trapped_open_interest(((900_000, 105),), 0, 900_000, 1_800_000) == (0, None, None)


def test_limit_decision_is_reused_until_the_next_closed_bar():
    from dataclasses import replace

    from core.types import Candle
    from strategies.course import CourseBarDecisions, course_decisions
    from test_course_v24 import sample

    snapshot, zone = sample("1h", "PP_TRUE", "LONG")
    end = snapshot.as_of_ms
    first_bar = Candle(end - 900_000, 100, 101, 99, 100, 10, 100_000)
    snapshot = replace(snapshot, candles_15m=(first_bar,))
    cache = CourseBarDecisions()
    first, second, third = {}, {}, {}
    course_decisions(snapshot, [zone], {}, diagnostics=first, bar_decisions=cache, futures_cvd_15m=15_000)
    course_decisions(replace(snapshot, as_of_ms=end + 60_000), [zone], {}, diagnostics=second,
                     bar_decisions=cache, futures_cvd_15m=20_000)
    assert second["z"]["cached_bar_decision"]
    assert second["z"]["flow_perp_ratio"] == first["z"]["flow_perp_ratio"]
    new_bar = replace(first_bar, ts_ms=end)
    course_decisions(replace(snapshot, as_of_ms=end + 900_000, candles_15m=(first_bar, new_bar)),
                     [zone], {}, diagnostics=third, bar_decisions=cache, futures_cvd_15m=20_000)
    assert third["z"]["flow_perp_ratio"] == .2


def test_tp1_uses_buffered_liquidation_magnet_before_hvn():
    from engine.liq_map import LiquidationMagnet
    from strategies.course import select_course_tp1
    from test_course_v24 import sample

    _, zone = sample("1h", "PP_TRUE", "SHORT")
    magnet = LiquidationMagnet(98.2, 25_000, "long", ())
    common = (zone.structure, [(98.25, "1h", "hvn_profile")], 100, 101, 97, 1, 3, -1, .001, .01, "ceil")
    assert select_course_tp1(*common, atr=2, magnet=magnet, turnover=250_000) == (98.3, "1h", "liq_magnet")
    assert select_course_tp1(*common, atr=2, magnet=magnet, turnover=1_000_000) == (98.25, "1h", "hvn_profile")


def test_entry_refinement_is_inside_first_40_percent_and_respects_min_risk():
    from strategies.course import internal_entry_nodes

    nodes = (("hvn_profile", 102.8), ("hvn_profile", 101.8), ("ppoc_1d", 101.4))
    assert internal_entry_nodes(nodes, 100, 105, 100, 99, 102, .01, -1, .7, .002) == [(101.4, "ppoc_1d")]


def test_score_card_preserves_all_nonzero_factors_and_clamp():
    import re

    from delivery.course_card import render_course_score

    factors = {"base": 35, "htf": 25, "structure": 15, "flow": 15, "oi_context": 8,
               "indicators": 5, "tp1": 5, "context_penalties": 0}
    line = render_course_score(100, factors)
    assert "OI базы +8" in line and "лимит -8" in line
    assert sum(map(int, re.findall(r"[+-]\d+", line))) == 100
