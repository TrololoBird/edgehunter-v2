import asyncio

import meteorjson
from dataclasses import replace

from core.types import Candle, MarketSnapshot
from engine.levels import LevelEngine
from storage.course_decision_archive import CourseDecisionArchive, decision_data, encode, iter_packets, restore_inputs
from strategies.course import CourseBarDecisions, course_decisions
from tools.replay_course_decisions import evaluate_packet


def test_course_replay_preserves_observed_inputs_after_corrected_bar(tmp_path):
    async def exercise():
        width = 900_000
        candles = tuple(Candle(i * width, 100, 100.45, 99.8, 100 + .2 * (i % 2), 1, 100)
                        for i in range(45))
        candles += (Candle(45 * width, 100.2, 101.5, 100, 101.3, 2, 200),
                    Candle(46 * width, 101.3, 101.6, 101, 101.4, 2, 200))
        snapshot = MarketSnapshot("BTCUSDT", 47 * width, price=101.45, price_ts_ms=47 * width,
                                  tick_size=.01, candles_15m=candles, bids=((101.44, 1),), asks=((101.46, 1),))
        selection = LevelEngine().build(snapshot)
        assert selection.structure_levels
        ctx = {"bar_decisions": CourseBarDecisions()}
        phase = {"move_24h_pct": 35.0, "funding_8h": .001}
        decisions = course_decisions(snapshot, list(selection.structure_levels), selection.structure_trends or {},
                                     phase_context=phase, **ctx)
        assert any(d.final_reason == "COURSE_PUMP_DUMP_REGIME" and d.geometry_result
                   and {"COURSE_REGIME_MOVE_24H", "COURSE_REGIME_FUNDING_8H"} <= set(d.live_veto_codes)
                   for d in decisions)
        archive = CourseDecisionArchive(tmp_path, enabled=True, capacity=1)
        archive.submit(snapshot, selection, phase, ctx, decisions, (), {}, ())
        archive.submit(snapshot, selection, phase, ctx, decisions, (), {}, ())
        assert archive.status()["dropped_packets"] == 1
        archive.start()
        await archive.close()
        packet, = iter_packets(tmp_path)
        corrected = replace(snapshot, candles_15m=(replace(candles[0], close=99.9), *candles[1:]))
        stored, _ = restore_inputs(tmp_path, packet)
        assert stored.candles_15m == candles
        assert stored.candles_15m != corrected.candles_15m
        _, levels, trends, replay = evaluate_packet(tmp_path, packet)
        assert meteorjson.loads(encode(levels)) == packet["structures"]
        assert trends == packet["trends"]
        assert meteorjson.loads(encode([decision_data(d) for d in replay])) == packet["decisions"]

    asyncio.run(exercise())


def test_research_does_not_claim_improvement_with_insufficient_control_coverage():
    from types import SimpleNamespace

    from tools.replay_course_decisions import CONTROL_FROM, CONTROL_TO, compare

    args = SimpleNamespace(from_ms=CONTROL_FROM, to_ms=CONTROL_TO)
    result = compare({}, {
        "extra": {"evaluation_ms": CONTROL_FROM, "admitted": {
            "state": "OUTCOME", "outcomes": {"a": {"exit_reason": "TP2", "pnl_r_net": 2}},
        }},
    }, args, {"packets": 1, "reproduced": 1})
    assert result["extra_plans"] == 1
    assert result["conclusion"] == "insufficient_coverage"
    assert result["ci95_delta_net_r"] is None


def test_touch_order_and_control_range_are_explicit():
    from tools.audit_course_levels import control_range, reaction

    control = control_range(99, 99.1, 1, 100, 1, [(99, 99.1)])
    assert control is not None
    assert control[1] - control[0] == 99.1 - 99
    bars = (Candle(60_000, 100, 101, 99, 99.1, 1),)
    assert reaction(bars, 60_000, 99, 99.1, 1, 1) == "ambiguous"
    assert reaction(bars, 0, 99, 99.1, 1, 1) == "data_gap"
