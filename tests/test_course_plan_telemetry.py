import asyncio
import json
from dataclasses import replace
from decimal import Decimal

import pytest

from core.types import Candle, MarketSnapshot, StructureLevel, Zone
from delivery.course_card import render_course_card
from delivery.tg_bot import caption_units
from engine.course_structure import _zone, base_profile
from execution.bingx_vst_adapter import _entry_rejection
from strategies.course import course_decisions, price_admission


@pytest.mark.parametrize(("direction", "target", "course_ok", "course_over", "vst_ok", "vst_over", "sign"), [
    ("LONG", "100.2", "100.07", "100.071", "100.13", "100.131", 1),
    ("SHORT", "99.8", "99.93", "99.929", "99.87", "99.869", -1),
])
def test_course_and_vst_allow_exactly_45_percent(plan, direction, target, course_ok, course_over, vst_ok, vst_over, sign):
    stop, tp2 = 100 - sign, 100 + 6 * sign
    plan = replace(plan, direction=direction, entry=100, sl=stop, tp1=float(target), tp2=tp2, entry_mode="limit")

    def course(price):
        return price_admission(MarketSnapshot(plan.symbol, 0, price=float(price)), plan)

    def vst(price):
        return _entry_rejection(
            Decimal(price), Decimal(100), Decimal(stop), Decimal(target), Decimal(tp2),
            Decimal(".0001"), sign=sign, mode="limit",
        )

    assert course(course_ok) == vst(course_ok) is None
    assert course(course_over) == "COURSE_TOO_CLOSE_TO_TP1"
    assert vst(course_over) is None
    assert vst(vst_ok) is None
    assert vst(vst_over) == "VST_TOO_CLOSE_TO_TP1"
    assert course(target) == "TP1_ALREADY_REACHED"


def test_course_threshold_rejection_keeps_decision_price():
    hour = 3_600_000
    now = 1796306400000
    candle = Candle(0, 100, 100.5, 99.5, 100.1, 100, 10_000)
    bars = tuple(replace(candle, ts_ms=now - i * hour) for i in range(30, 0, -1))
    snap = MarketSnapshot("BTCUSDT", now, price=102, price_ts_ms=now, tick_size=.1,
                          bids=((101.95, 10.0),), asks=((102.05, 10.0),), candles_1h=bars)
    candidate = StructureLevel("1h", "POC", "LONG", now - 2 * hour, now - hour,
                               98, 102, 100, 99, 101, 4, .7, "fixture")
    target = StructureLevel("4h", "POC", "SHORT", now - 8 * hour, now - 4 * hour,
                            113, 117, 115, 114, 116, 4, .7, "fixture")
    long_zone = _zone(snap.symbol, candidate, (), 1)
    short_zone = _zone(snap.symbol, target, (), -1)
    diagnostics = {}
    decisions = {zone.zone_id: (plan, reason) for zone, plan, reason in course_decisions(
        snap, [long_zone, short_zone], {"1h": 1, "4h": 1, "1d": 1}, diagnostics=diagnostics,
    )}
    assert decisions[long_zone.zone_id] == (None, "COURSE_TOO_CLOSE_TO_TP1")
    assert diagnostics[long_zone.zone_id]["decision_price"] == snap.price


def test_profile_reports_actual_minute_coverage():
    candle = Candle(0, 100, 104, 99, 101, 10, 1010)
    complete = {stamp: replace(candle, ts_ms=stamp) for stamp in (0, 60_000, 120_000)}
    _, method, coverage = base_profile((candle,), 99, 104, 180_000, complete)
    assert (method, coverage) == ("typical_price_1m_quote_volume", 100)
    del complete[60_000]
    _, method, coverage = base_profile((candle,), 99, 104, 180_000, complete)
    assert method == "body70_wicks30"
    assert coverage == pytest.approx(100 * 2 / 3)


def test_admission_freezes_profile_in_signal(repo, plan):
    plan = replace(plan, zone_id="profile-zone", setup_kind="POC", structure_tf="15m",
                   trigger_tf="15m", entry_mode="limit")
    profile = StructureLevel("15m", "POC", "LONG", 0, 60_000, 97, 103, 100, 99, 101, 4, .7,
                             "body70_wicks30", minute_coverage_pct=50)
    zone = Zone(plan.zone_id, plan.symbol, 99, 101, "support", 1, (), (), 0, None, None, True, structure=profile)

    async def exercise():
        assert await repo.admit_signal(zone, plan, 60_000, lambda: {"data_complete": True}) is None
        updated = replace(profile, profile_method="typical_price_1m_quote_volume", minute_coverage_pct=100)
        await repo.upsert_zone(replace(zone, structure=updated))
        stored_zone = await repo.get_zone(zone.zone_id)
        assert json.loads(stored_zone["structure_json"])["minute_coverage_pct"] == 100
        signal = await repo.get_signal(plan.signal_id)
        setup = json.loads(signal["setup_json"])
        assert setup["profile_method"] == "body70_wicks30"
        assert setup["minute_coverage_pct"] == 50

    asyncio.run(exercise())


def test_in_trade_card_marks_observation_and_names_market_mode():
    row = {
        "signal_id": "case", "symbol": "BTCUSDT", "direction": "LONG", "state": "IN_TRADE",
        "formed_at_ms": 60_000, "triggered_at_ms": 60_000, "entry_price": 100, "sl_price": 98,
        "tp1_price": 102, "tp2_price": 108, "rr_net": 4,
        "setup": {"setup_kind": "RANGE", "structure_tf": "15m", "entry_mode": "next_open",
                  "context_snapshot": {"geometry": {"session_tag": "a" * 750}}},
    }
    text = render_course_card(row)
    assert "⚠️ УЖЕ В РАБОТЕ / НАБЛЮДЕНИЕ" in text
    assert "Вход по рынку / на открытии (next_open)" in text
    assert "Структурный отбой от границы диапазона" in text
    assert caption_units(text) <= 750
