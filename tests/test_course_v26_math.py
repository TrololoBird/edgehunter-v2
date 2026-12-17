"""Pure unit tests for Course v26 scoring, counter-trend reachability, and live TP1 progress."""

from __future__ import annotations

from strategies.course import (
    DECISION_POLICY_ID,
    SIGNAL_LOGIC_VERSION,
    beyond_tp1_progress_limit,
)
from strategies.course_context import score_course


def test_course_v26_version_and_policy() -> None:
    assert SIGNAL_LOGIC_VERSION == 26
    assert DECISION_POLICY_ID == "course_v26"


def test_counter_trend_score_is_reachable_when_strong() -> None:
    score, breakdown = score_course(
        htf_trends=(-1, -1),
        sign=1,
        counter_trend=True,
        confirmed_counter=False,
        freshness="FRESH",
        kind="PP_TRUE",
        confirmed=True,
        flow=15,
        oi_context=8,
        indicator_confirmed=True,
        structural_tp1=True,
    )
    assert breakdown["htf"] == -8
    assert score >= 70, f"Strong counter-trend must be able to reach >=70, got {score}"


def test_counter_trend_score_still_rejects_weak_setups() -> None:
    score, _ = score_course(
        htf_trends=(-1, -1),
        sign=1,
        counter_trend=True,
        confirmed_counter=False,
        freshness="FRESH",
        kind="PP_TRUE",
        confirmed=False,
        flow=2,
        oi_context=0,
        indicator_confirmed=False,
        structural_tp1=False,
    )
    assert score < 70


def test_weakened_zone_can_pass_with_strong_confluence() -> None:
    score, breakdown = score_course(
        htf_trends=(1, 1),
        sign=1,
        counter_trend=False,
        confirmed_counter=False,
        freshness="WEAKENED",
        kind="POC",
        confirmed=False,
        flow=10,
        oi_context=4,
        indicator_confirmed=True,
        structural_tp1=True,
    )
    assert breakdown["structure"] == 0
    assert score >= 70


def test_tp1_progress_limit_uses_50pct_threshold() -> None:
    # LONG: entry=100, tp1=110 -> 45% progress (104.5) allowed, 55% progress (105.5) rejected
    assert not beyond_tp1_progress_limit(104.5, 100.0, 110.0, 1)
    assert beyond_tp1_progress_limit(105.5, 100.0, 110.0, 1)
    # SHORT: entry=100, tp1=90 -> 45% progress (95.5) allowed, 55% progress (94.5) rejected
    assert not beyond_tp1_progress_limit(95.5, 100.0, 90.0, -1)
    assert beyond_tp1_progress_limit(94.5, 100.0, 90.0, -1)
