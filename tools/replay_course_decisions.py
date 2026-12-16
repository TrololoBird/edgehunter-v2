"""Replay recorded Course inputs and simulate outcomes without a live writer."""

import argparse
import asyncio
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from random import Random
from statistics import mean
from typing import override

import meteorjson

from core.types import OUTCOME_POLICY_ID
from engine.course_structure import course_levels
from execution.signal_book import SignalBook, SignalJournal, signal_replay_window
from snapshot.history_provider import CandleHistoryProvider
from storage.course_decision_archive import decision_data, encode, iter_packets, restore_inputs
from strategies.course import (MAX_STOP_ATR_BY_TF, TARGET_NET_R, TP2_MAX_ATR,
                               TRADE_TFS, course_decisions)

DAY_MS = 86_400_000
CONTROL_FROM = int(datetime(2027, 1, 11, tzinfo=UTC).timestamp() * 1000)
CONTROL_TO = int(datetime(2027, 2, 8, tzinfo=UTC).timestamp() * 1000)
VARIANTS = ("baseline", "range_half", "no_score")


class ReplayJournal(SignalJournal):
    """In-memory implementation of the journal operations used by SignalBook."""

    def __init__(self, row):
        self.row = row
        self.outcomes = {}
        self.events = []

    def _require_signal(self, signal_id):
        if signal_id != self.row["signal_id"]:
            raise ValueError(f"Replay write for a different signal: {signal_id}")

    @override
    async def update_signal_state(self, signal_id, new_state, **changes):
        self._require_signal(signal_id)
        details = changes.pop("event_details", None)
        self.row.update(state=new_state, **changes)
        if details:
            self.row.update(details)

    @override
    async def record_first_touch(self, signal_id, stamp, **kwargs):
        self._require_signal(signal_id)
        self.row["first_touch_ms"] = stamp

    @override
    async def record_trade_events(self, signal_id, events):
        self._require_signal(signal_id)
        self.events.extend(events)

    @override
    async def record_ab_outcomes(self, *, signal_id, track_a=None, track_b=None, track_c=None,
                                 close_signal=False, events=(), **kwargs):
        self._require_signal(signal_id)
        self.events.extend(events)
        for track, outcome in zip(("a", "b", "c"), (track_a, track_b, track_c), strict=True):
            if outcome is not None:
                self.outcomes[track] = outcome
        if close_signal:
            self.row["state"] = "OUTCOME"


def evaluate_packet(root, packet, **options):
    snapshot, context = restore_inputs(root, packet)
    levels, trends = course_levels(snapshot)
    results = (course_decisions(snapshot, levels, trends, phase_context=packet["phase_context"], **context, **options)
               if packet["context"] is not None else [])
    return snapshot, levels, trends, results


async def simulate(history, current, plan, anchor, cutoff, tick_size):
    if anchor is None:
        return {"state": "UNAVAILABLE_ANCHOR"}
    row = {
        "signal_id": plan.signal_id, "symbol": plan.symbol, "strategy_id": plan.strategy_id,
        "direction": plan.direction, "state": "PENDING", "formed_at_ms": plan.formed_at_ms,
        "triggered_at_ms": plan.triggered_at_ms, "entry_price": plan.entry, "sl_price": plan.sl,
        "tp1_price": plan.tp1, "tp2_price": plan.tp2, "cost_pct": plan.cost_pct, "rr_net": plan.rr_net,
        "zone_id": plan.zone_id, "reject_reason": None, "admitted_at_ms": anchor, "entered_at_ms": None,
        "model_outcome_policy_id": OUTCOME_POLICY_ID, "logic_version": current,
        "setup_json": encode({**asdict(plan), "geometry": {"exit_policy": plan.exit_policy}}).decode(),
    }
    start, end = signal_replay_window(row, cutoff)
    if end <= start:
        return {"state": "UNAVAILABLE_HORIZON"}
    bars = history.window(plan.symbol, "1m", start_ms=start, end_ms=end)
    journal = ReplayJournal(row)
    await SignalBook(journal).replay_active(row, bars, as_of_ms=cutoff, tick_size=tick_size)
    return {
        "state": row["state"], "entry_ms": row["entered_at_ms"], "fill_evidence": row.get("fill_evidence"),
        "outcomes": journal.outcomes, "reason": row.get("reject_reason"), "minutes_available": len(bars), "minutes_requested": (end-start)//60_000,
    }


def read_signal_anchors(path):
    if path is None:
        return {}
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        return {key: (admitted, published) for key, admitted, published in db.execute(
            "SELECT signal_id,admitted_at_ms,tg_ack_ms FROM signals"
        )}


def summarize(rows, anchor):
    states = Counter(row[anchor]["state"] for row in rows)
    comparable = [row[anchor] for row in rows if not row[anchor]["state"].startswith("UNAVAILABLE")]
    filled = sum(row.get("entry_ms") is not None for row in comparable)
    outcomes = [row["outcomes"]["a"] for row in comparable if "a" in row["outcomes"]]
    return {
        "states": states, "comparable": len(comparable), "model_filled": filled,
        "fill_rate": filled / len(comparable) if comparable else None, "outcomes": len(outcomes),
        "ambiguous": sum(o["exit_reason"].startswith("AMBIGUOUS") for o in outcomes),
        **{key: mean(o[key] for o in outcomes) if outcomes else None for key in ("mfe_r", "mae_r", "pnl_r_net")},
    }


def resolved_return(result):
    if result is None:
        return 0.0
    if result["state"] in {"EXPIRED", "MISSED"} and result.get("reason") != "UNVERIFIABLE_DATA_GAP":
        return 0.0
    track = result.get("outcomes", {}).get("a")
    if track is None or track["exit_reason"].startswith("AMBIGUOUS"):
        return None
    return track["pnl_r_net"]


def _sufficient_coverage(pairs, eligible, active_days, coverage):
    return (
        pairs >= 100
        and active_days >= 20
        and 5 * pairs >= 4 * eligible
        and bool(coverage["packets"])
        and 5 * coverage["reproduced"] >= 4 * coverage["packets"]
    )


def compare(base, alternative, args, coverage):
    # Bootstrap UTC days rather than treating overlapping minute paths as independent.
    deltas = defaultdict(list)
    eligible = len(base.keys() | alternative.keys())
    for key in base.keys() | alternative.keys():
        first, second = base.get(key), alternative.get(key)
        before = resolved_return(first["admitted"] if first else None)
        after = resolved_return(second["admitted"] if second else None)
        if before is not None and after is not None:
            day = (first or second)["evaluation_ms"] // DAY_MS
            deltas[day].append(after - before)
    pairs = sum(map(len, deltas.values()))
    result = {
        "pairs": pairs, "eligible": eligible, "days": len(deltas), "ci95_delta_net_r": None,
        "extra_plans": len(alternative.keys() - base.keys()), "removed_plans": len(base.keys() - alternative.keys()),
        "conclusion": "insufficient_coverage",
    }
    if not _sufficient_coverage(pairs, eligible, len(deltas), coverage):
        return result
    days = [(sum(deltas[day]), len(deltas[day])) for day in sorted(deltas)]
    rng = Random(2504)  # nosec B311 # Seeded research bootstrap, not used for security.
    estimates = []
    for _ in range(2000):
        sample = rng.choices(days, k=len(days))
        estimates.append(sum(v for v, _ in sample) / sum(n for _, n in sample))
    estimates.sort()
    result["ci95_delta_net_r"] = [estimates[50], estimates[1949]]
    if (args.from_ms, args.to_ms) == (CONTROL_FROM, CONTROL_TO):
        result["conclusion"] = "improved" if estimates[50] > 0 else "improvement_not_established"
    else:
        result["conclusion"] = "exploratory_window"
    return result


def _collect_packets(args):
    coverage = Counter()
    discrepancies = []
    plans = {}
    research_base = {}
    research_variant = {}
    score_counts = Counter()
    revisions = set()
    for packet in iter_packets(args.archive):
        stamp = packet["snapshot"]["as_of_ms"]
        if not args.from_ms <= stamp < args.to_ms:
            continue
        coverage["packets"] += 1
        revisions.add(packet["code_version"])
        try:
            snapshot, levels, trends, results = evaluate_packet(args.archive, packet)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            coverage["unreadable"] += 1
            discrepancies.append({"symbol": packet["snapshot"]["symbol"], "as_of_ms": stamp, "reason": str(exc)})
            continue
        if (meteorjson.loads(encode(levels)) != packet["structures"] or trends != packet["trends"]
                or meteorjson.loads(encode([decision_data(d) for d in results])) != packet["decisions"]):
            coverage["mismatched"] += 1
            discrepancies.append({"symbol": snapshot.symbol, "as_of_ms": stamp, "reason": "BASELINE_DIFFERS"})
            continue
        coverage["reproduced"] += 1
        coverage["blocked_by_data"] += bool(packet["data_gaps"])
        _store_admitted_plans(packet, snapshot, results, plans)
        if args.variant != "baseline" and packet["context"]:
            _store_research_plans(args, packet, snapshot, results, research_base, research_variant, score_counts)
    return coverage, discrepancies, plans, research_base, research_variant, score_counts, revisions


def _store_admitted_plans(packet, snapshot, results, plans):
    admitted = {item["signal_id"] for item in packet["admissions"] if item["admission_status"] == "passed"}
    for decision in results:
        plan = decision.plan
        if plan is not None and plan.signal_id in admitted:
            plans.setdefault(plan.signal_id, (plan, snapshot, packet["logic_version"], None))


def _store_research_plans(args, packet, snapshot, results, research_base, research_variant, score_counts):
    metrics = {}
    _, _, _, candidates = evaluate_packet(args.archive, packet, research_variant=args.variant, diagnostics=metrics)
    _store_first_for_zone(research_base, results, snapshot, packet, {})
    _store_first_for_zone(research_variant, candidates, snapshot, packet, metrics)
    if args.variant == "no_score":
        for metric in metrics.values():
            if (score := metric.get("course_score")) is not None:
                score_counts[score] += 1


def _store_first_for_zone(destination, decisions, snapshot, packet, metrics):
    stamp = packet["snapshot"]["as_of_ms"]
    logic_version = packet["logic_version"]
    for decision in decisions:
        if decision.plan is None or decision.final_reason is not None:
            continue
        zone_id = decision.zone.zone_id
        if zone_id not in destination or stamp < destination[zone_id][1].as_of_ms:
            score = metrics.get(zone_id, {}).get("course_score")
            destination[zone_id] = decision.plan, snapshot, logic_version, score


async def run(args):
    anchors = read_signal_anchors(args.db)
    history = CandleHistoryProvider(args.parquet)
    coverage, discrepancies, plans, research_base, research_variant, score_counts, revisions = _collect_packets(args)

    async def outcomes(selected, *, research=False):
        trades = {}
        for key, (plan, snapshot, version, score) in selected.items():
            admitted, published = anchors.get(plan.signal_id, (None, None))
            if research:
                # A hypothetical candidate cannot acquire a real Telegram timestamp.
                admitted, published = snapshot.as_of_ms, None
            trades[key] = {
                "signal_id": plan.signal_id, "strategy": plan.strategy_id, "tf": plan.structure_tf,
                "evaluation_ms": snapshot.as_of_ms, "score": score,
                "admitted": await simulate(history, version, plan, admitted, args.cutoff_ms, snapshot.tick_size),
                "published": await simulate(history, version, plan, published, args.cutoff_ms, snapshot.tick_size),
            }
        return trades

    trades = list((await outcomes(plans)).values())
    report = {
        "variant": args.variant, "code_versions": sorted(revisions), "coverage": coverage,
        "from_ms": args.from_ms, "to_ms": args.to_ms, "cutoff_ms": args.cutoff_ms,
        "baseline_discrepancies": discrepancies,
        "admitted": summarize(trades, "admitted"), "published": summarize(trades, "published"), "trades": trades,
        "geometry_bounds": [{
            "tf": tf, "max_stop_atr": MAX_STOP_ATR_BY_TF[tf], "max_tp2_atr": TP2_MAX_ATR[tf],
            "required_net_r": TARGET_NET_R,
            "maximum_stop_satisfies_floor_with_positive_cost": TP2_MAX_ATR[tf] > TARGET_NET_R * MAX_STOP_ATR_BY_TF[tf],
        } for tf in TRADE_TFS],
    }
    if args.variant != "baseline" and not discrepancies:
        base = await outcomes(research_base, research=True)
        alternative = await outcomes(research_variant, research=True)
        curve = defaultdict(list)
        for row in alternative.values():
            curve[row["score"]].append(row)
        report["research"] = {
            "anchor": "evaluation_timestamp", "baseline": summarize(list(base.values()), "admitted"),
            "alternative": summarize(list(alternative.values()), "admitted"),
            "score_evaluations": sorted(score_counts.items()),
            "score_curve": [{"score": score, **summarize(samples, "admitted")} for score, samples in curve.items()],
            "comparison": compare(base, alternative, args, coverage),
            "baseline_plans": base, "alternative_plans": alternative,
        }
    with args.output.open("xb") as dest:
        dest.write(meteorjson.dumps(report, option=meteorjson.OPT_INDENT_2 | meteorjson.OPT_SORT_KEYS) + b"\n")
    return not discrepancies and bool(coverage["reproduced"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--db", type=Path)
    parser.add_argument("--parquet", type=Path, default=Path("data/parquet"))
    parser.add_argument("--from-ms", type=int, required=True)
    parser.add_argument("--to-ms", type=int, required=True)
    parser.add_argument("--cutoff-ms", type=int)
    parser.add_argument("--variant", choices=VARIANTS, default="baseline")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.cutoff_ms = args.to_ms if args.cutoff_ms is None else args.cutoff_ms
    if not 0 <= args.from_ms < args.to_ms <= args.cutoff_ms:
        parser.error("Require 0 <= --from-ms < --to-ms <= --cutoff-ms")
    raise SystemExit(0 if asyncio.run(run(args)) else 1)


if __name__ == "__main__":
    main()
