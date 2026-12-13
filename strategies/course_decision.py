"""Decision evidence emitted by Course without modifying the admission policy."""

from dataclasses import dataclass
from typing import Literal

from core.types import SignalPlan, Zone

Stage = Literal["passed", "rejected", "not_evaluated"]


@dataclass(frozen=True, slots=True)
class CourseDecision:
    zone: Zone
    plan: SignalPlan | None
    geometry_result: str | None
    live_veto_codes: tuple[str, ...]
    final_reason: str | None
    evaluation_status: Stage
