"""Bounded one-hour counters for deterministic strategy evaluations."""

from __future__ import annotations

from collections import Counter, OrderedDict, deque
from typing import Iterable, Mapping

from strategies.fsm import REJECT_REASONS_RU

NO_MATCH_RU = "Условия стратегии не сложились"
MATCHED_RU = "Сценарий прошёл проверки"


class StrategyRejectDiagnostics:
    def __init__(self, *, window_ms: int = 60 * 60_000) -> None:
        if window_ms <= 0:
            raise ValueError("window_ms должен быть положительным")
        self.window_ms = window_ms
        self._buckets: deque[tuple[int, dict[str, Counter[str]], dict[str, Counter[str]], Counter[str]]] = deque()
        self._latest_zone_decisions: OrderedDict[str, tuple[int, str | None]] = OrderedDict()
        self.last_run_ms: int | None = None

    def _bucket_for(self, ts_ms):
        if self._buckets and ts_ms == self._buckets[-1][0]:
            _, bucket, fields, stages = self._buckets[-1]
            return bucket, fields, stages
        bucket, fields, stages = {}, {}, Counter()
        self._buckets.append((ts_ms, bucket, fields, stages))
        return bucket, fields, stages

    @staticmethod
    def _merge_positive_counts(destination, source):
        for strategy, counts in source.items():
            counter = destination.setdefault(strategy, Counter())
            for name, count in counts.items():
                if count > 0:
                    counter[name] += int(count)

    def _record_zone_decisions(self, ts_ms, decisions, stages):
        for decision in decisions:
            if tf := decision.get("tf"):
                stages[f"{tf}.evaluation.{decision.get('evaluation_status', 'unknown')}"] += 1
                stages[f"{tf}.admission.{decision.get('admission_status', 'unknown')}"] += 1
            zone_id = str(decision["zone_id"])
            reason = decision.get("reject_reason")
            self._latest_zone_decisions[zone_id] = (ts_ms, str(reason) if reason else None)
            self._latest_zone_decisions.move_to_end(zone_id)

    def record(
        self,
        ts_ms: int,
        counts: Mapping[str, Mapping[str, int]],
        degraded_fields: Mapping[str, Mapping[str, int]] | None = None,
        zone_decisions: Iterable[Mapping[str, object]] = (),
        structure_counts: Mapping[str, Mapping[str, int]] | None = None,
    ) -> None:
        if self._buckets and ts_ms < self._buckets[-1][0]:
            return
        bucket, fields, stages = self._bucket_for(ts_ms)
        self._merge_positive_counts(bucket, counts)
        self._merge_positive_counts(fields, degraded_fields or {})
        for tf, by_stage in (structure_counts or {}).items():
            for stage, n in by_stage.items():
                stages[f"{tf}.{stage}"] += n
        self._record_zone_decisions(ts_ms, zone_decisions, stages)
        self.last_run_ms = ts_ms
        self._prune(ts_ms - self.window_ms)

    def _prune(self, cutoff):
        while self._buckets and self._buckets[0][0] < cutoff:
            self._buckets.popleft()
        self._prune_zone_decisions(cutoff)

    def _prune_zone_decisions(self, cutoff: int) -> None:
        while self._latest_zone_decisions and next(iter(self._latest_zone_decisions.values()))[0] < cutoff:
            self._latest_zone_decisions.popitem(last=False)

    def snapshot(self, *, as_of_ms: int) -> dict[str, object]:
        cutoff = as_of_ms - self.window_ms
        self._prune(cutoff)
        unique = Counter(reason for _, reason in self._latest_zone_decisions.values() if reason is not None)
        totals: dict[str, Counter[str]] = {}
        degraded_by_strategy: dict[str, Counter[str]] = {}
        stage_totals: Counter[str] = Counter()
        for _, strategies, fields_by_strategy, stages in self._buckets:
            stage_totals.update(stages)
            for strategy, reasons in strategies.items():
                totals.setdefault(strategy, Counter()).update(reasons)
            for strategy, fields in fields_by_strategy.items():
                degraded_by_strategy.setdefault(strategy, Counter()).update(fields)

        by_strategy: dict[str, object] = {}
        all_rejections: Counter[str] = Counter()
        total_evaluations = 0
        total_matched = 0
        for strategy, reasons in sorted(totals.items()):
            count = sum(reasons.values())
            matched = reasons.get("MATCHED", 0)
            rejected = {code: value for code, value in reasons.items() if code != "MATCHED"}
            all_rejections.update(rejected)
            total_evaluations += count
            total_matched += matched
            by_strategy[strategy] = {
                "evaluations": count,
                "matched": matched,
                "rejected": sum(rejected.values()),
                "rejects": {
                    code: {"count": value, "reason_ru": _reason_ru(code)}
                    for code, value in sorted(rejected.items(), key=lambda item: (-item[1], item[0]))
                },
            }
        top = sorted(all_rejections.items(), key=lambda item: (-item[1], item[0]))[:3]
        degraded_by_field: Counter[str] = Counter()
        for fields in degraded_by_strategy.values():
            degraded_by_field.update(fields)
        return {
            "window_ms": self.window_ms,
            "decision_stages": dict(stage_totals),
            "last_run_ms": self.last_run_ms,
            "evaluations": total_evaluations,
            "matched": total_matched,
            "rejected": total_evaluations - total_matched,
            "by_strategy": by_strategy,
            "unique_zones": {
                "evaluated": len(self._latest_zone_decisions),
                "matched": len(self._latest_zone_decisions) - sum(unique.values()),
                "top_rejections": [
                    {"code": code, "count": count, "reason_ru": _reason_ru(code)}
                    for code, count in sorted(unique.items(), key=lambda item: (-item[1], item[0]))[:3]
                ],
            },
            "degraded_fields": {
                "total": sum(degraded_by_field.values()),
                "by_field": dict(sorted(degraded_by_field.items(),
                                         key=lambda item: (-item[1], item[0]))),
                "by_strategy": {
                    strategy: dict(sorted(fields.items(), key=lambda item: (-item[1], item[0])))
                    for strategy, fields in sorted(degraded_by_strategy.items())
                },
            },
            "top_rejections": [
                {"code": code, "count": count, "reason_ru": _reason_ru(code)}
                for code, count in top
            ],
        }


def _reason_ru(code: str) -> str:
    if code == "NO_ZONES":
        return "Нет ключевых зон для оценки"
    if code == "NO_MATCH":
        return NO_MATCH_RU
    if code == "MATCHED":
        return MATCHED_RU
    return REJECT_REASONS_RU.get(code, code)


_REJECTION_LOG_TTL_MS = 30 * 60_000
_rejection_log_state: OrderedDict[tuple[str, str], int] = OrderedDict()

def record_course_rejection(snapshot, zone, strategy, reason, metrics, *, decision_fields=None):
    """Write a bounded per-candidate trail without adding load to the signal database."""
    import json
    import logging
    from logging.handlers import RotatingFileHandler
    from strategies.course import SIGNAL_LOGIC_VERSION
    from pathlib import Path

    logger = logging.getLogger("edgehunter.course_rejections")
    if not logger.handlers:
        try:
            path = Path("data/course_rejections.jsonl")
            path.parent.mkdir(parents=True, exist_ok=True)
            logger.addHandler(RotatingFileHandler(path, maxBytes=8 * 1024 * 1024, backupCount=3))
            logger.propagate = False
            logger.setLevel(logging.INFO)
        except OSError:
            return
    stamp = snapshot.as_of_ms
    cutoff = stamp - _REJECTION_LOG_TTL_MS
    while _rejection_log_state and next(iter(_rejection_log_state.values())) <= cutoff:
        _rejection_log_state.popitem(last=False)
    key = (zone.zone_id, reason)
    previous = _rejection_log_state.get(key)
    if previous is not None and previous > cutoff:
        return
    _rejection_log_state[key] = stamp
    if len(_rejection_log_state) > 50_000:
        _rejection_log_state.popitem(last=False)
    logger.info(json.dumps({
        "ts_ms": snapshot.as_of_ms, "logic_version": SIGNAL_LOGIC_VERSION, "symbol": snapshot.symbol, "tf": zone.structure.timeframe,
        "side": zone.structure.direction, "strategy_id": strategy, "zone_id": zone.zone_id,
        "entry_dist_atr": metrics.get("entry_dist_atr"), "rr_gross": metrics.get("rr_gross"),
        "reject_reason": reason,
        **({name: decision_fields.get(name) for name in (
            "geometry_result", "live_veto_codes", "evaluation_status", "admission_status", "admission_reason",
        )} if decision_fields is not None else {}),
        **{name: metrics.get(name) for name in (
            "z_30m", "price_z_age_s", "adverse_price_z", "adverse_oi_cvd", "adverse_btc",
            "btc_dp15", "btc_dp30", "session_tag", "decision_price",
            "oi_delta_15m", "perp_cvd_15m", "spot_cvd_15m", "rr_net", "wall_age_s",
            "course_score", "score_breakdown", "risk_pct", "risk_atr",
            "flow_perp_ratio", "quote_vol_15m", "base_oi_build_pct", "trapped_oi_ratio", "oi_context", "limit_bar_close_ms",
            "pre_base_swing_extreme", "risk_pct_before_pre_base", "tp1_hvn_candidates", "tp1_hvn_reject_reason",
        )},
    }))


def pump_rejection_logger(path):
    import json
    import logging
    import threading
    from logging.handlers import RotatingFileHandler

    logger = logging.getLogger("edgehunter.pump_dump_rejections")
    logger.propagate = False
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        logger.addHandler(RotatingFileHandler(path, maxBytes=8 * 1024 * 1024, backupCount=3, delay=True))
    seen: OrderedDict[tuple[str, str, str], int] = OrderedDict()
    lock = threading.Lock()

    def record(symbol: str, regime: str, reason: str, ts_ms: int) -> None:
        key = (symbol, regime, reason)
        with lock:
            if ts_ms - seen.get(key, 0) < 1_800_000:
                return
            seen[key] = ts_ms
            seen.move_to_end(key)
            if len(seen) > 20_000:
                seen.popitem(last=False)
            logger.info(json.dumps({"symbol": symbol, "regime": regime, "reason": reason, "ts_ms": ts_ms}))

    return record
