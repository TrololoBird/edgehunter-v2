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


def test_limit_decision_refreshes_flow_without_requiring_a_new_closed_bar():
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
    assert second["z"]["limit_bar_close_ms"] == first["z"]["limit_bar_close_ms"]
    assert first["z"]["flow_perp_ratio"] == .15
    assert second["z"]["flow_perp_ratio"] == .2
    new_bar = replace(first_bar, ts_ms=end)
    course_decisions(replace(snapshot, as_of_ms=end + 900_000, candles_15m=(first_bar, new_bar)),
                     [zone], {}, diagnostics=third, bar_decisions=cache, futures_cvd_15m=20_000)
    assert third["z"]["flow_perp_ratio"] == .2


def test_tp1_uses_buffered_liquidation_magnet_before_hvn():
    from engine.liq_map import LiquidationMagnet
    from strategies.course import TP1QuoteModel, select_course_tp1
    from test_course_v24 import sample

    _, zone = sample("1h", "PP_TRUE", "SHORT")
    magnet = LiquidationMagnet(98.2, 25_000, "long", ())
    common = (zone.structure, [(98.25, "1h", "hvn_profile")], 100, 101, 97, 1, 3, TP1QuoteModel(-1, .001, .01, "ceil"))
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
    assert "OI базы +8" in line
    assert "лимит -8" in line
    assert sum(map(int, re.findall(r"[+-]\d+", line))) == 100


def test_countertrend_rejects_rr_on_unexecutable_tp2():
    from dataclasses import replace

    from core.types import SignalPlan, course_exit_policy
    from strategies.course import price_admission
    from test_course_v24 import sample

    snapshot, _ = sample("1h", "PP_TRUE", "LONG")
    plan = SignalPlan(
        "rr", snapshot.symbol, "SFP_REVERSAL", "LONG", "PENDING", snapshot.as_of_ms, None,
        100., 99., 101., 102.1, .001, 1.82, "z", None,
        setup_kind="PP_TRUE", counter_trend=True, exit_policy=course_exit_policy(True),
    )
    assert price_admission(replace(snapshot, price=100.), plan) == "COURSE_RR_BELOW_MINIMUM"
    full_target = replace(plan, tp1=102.1)
    assert price_admission(replace(snapshot, price=100.), full_target) is None


def test_closed_bar_plan_stays_stable_and_active_signal_veto_is_rechecked(tmp_path):
    import asyncio
    import json
    from dataclasses import replace

    import pytest

    from core.types import Candle
    from engine.analyzer import admit_course_candidate
    from storage.sqlite_repo import SQLiteRepo
    from strategies.course import CourseBarDecisions, course_decisions
    from test_course_v24 import sample

    snapshot, zone = sample("1h", "PP_TRUE", "LONG")
    stamp = snapshot.as_of_ms
    snapshot = replace(
        snapshot, price=100.2, has_spot_market=True, bids=((99.97, 1),), asks=((100.03, 1),),
        candles_15m=(Candle(stamp - 900_000, 100.2, 101, 100, 100.2, 1000, 100_000),),
    )
    zone = replace(zone, structure=replace(zone.structure, started_at_ms=stamp - 10 * 900_000,
                                           base_low=99.5, base_high=100.35))
    target = replace(
        zone, zone_id="target", side="resistance", low=103.15, high=103.15,
        structure=replace(zone.structure, direction="SHORT", poc=103.15, base_low=103, base_high=103.4),
    )
    quantities = tuple((stamp - n * 900_000, 1000 if n == 10 else 1050) for n in range(10, -1, -1))
    cache = CourseBarDecisions()

    def evaluate(market, **live_context):
        details = {}
        results = course_decisions(
            market, [zone, target], {"1d": -1, "4h": 1}, bar_decisions=cache, diagnostics=details,
            bar_flow=(20_000, 30_000, 100_000), oi_quantities=quantities, **live_context,
        )
        result = next(item for item in results if item.zone.zone_id == zone.zone_id)
        return result.plan, result.final_reason, details["z"]

    async def check():
        repo = SQLiteRepo(tmp_path / "course.db")
        await repo.initialize()
        try:
            first, route, metrics = evaluate(snapshot)
            assert route is None
            assert first is not None
            assert (first.entry, first.sl, first.tp1) == (100, 98.5, 103.15)
            assert first.rr_net == pytest.approx(1.90625)
            assert metrics["geometry"]["executable_rr_net"] == first.rr_net
            assert first.exit_policy == {"mode": "tp1_full", "tp1_weight": 1., "tp2_weight": 0.}

            previous = replace(first, signal_id="previous", zone_id=target.zone_id, direction="SHORT",
                               entry=103.15, sl=104.65, tp1=99.99, tp2=99.99)

            def build_context():
                return {"data_complete": True}

            assert await repo.admit_signal(target, previous, stamp, build_context) is None
            assert await admit_course_candidate(repo, zone, first, route, stamp, build_context) == "COURSE_ACTIVE_SYMBOL"
            next_quote = replace(snapshot, as_of_ms=stamp + 61_000, price=100.3)
            assert evaluate(next_quote)[1] == "COURSE_STALE_PRICE"
            next_quote = replace(next_quote, price_ts_ms=next_quote.as_of_ms)
            assert evaluate(next_quote, macro_window=True)[1] == "COURSE_MACRO_WINDOW"
            assert evaluate(next_quote, phase_context={"funding_interval_h": 1})[1] == "COURSE_PUMP_DUMP_REGIME"
            for phase in ("PUMP_QUALIFIED", "DUMP_QUALIFIED"):
                assert evaluate(next_quote, phase_context={"phase": phase})[1] == "COURSE_PUMP_DUMP_REGIME"
            magnet = {"price": first.sl - 0.01, "side": "long", "hyperliquid_usd": 50_000, "cex_est_usd": 0}
            with_magnet, magnet_route, magnet_metrics = evaluate(next_quote, liquidation_bins=[magnet])
            assert magnet_route is None
            assert with_magnet is not None
            assert with_magnet.sl == first.sl
            assert magnet_metrics["sl_before_liq_magnet"]["price"] == magnet["price"]
            await repo.update_signal_state(previous.signal_id, "INVALIDATED", closed_at_ms=stamp + 1)
            again, route, fresh_metrics = evaluate(next_quote, futures_cvd_15m=-50_000)
            assert fresh_metrics["limit_bar_close_ms"] == stamp
            assert again == first
            assert fresh_metrics["geometry"] == metrics["geometry"]
            assert await admit_course_candidate(repo, zone, again, route, stamp + 61_000, build_context) is None
            assert await admit_course_candidate(repo, zone, again, route, stamp + 61_000, build_context) == "SIGNAL_ALREADY_EXISTS"
            row = await repo.get_signal(first.signal_id)
            assert row is not None
            assert json.loads(row["setup_json"])["geometry"]["exit_policy"] == first.exit_policy
        finally:
            await repo.close()

    asyncio.run(check())
