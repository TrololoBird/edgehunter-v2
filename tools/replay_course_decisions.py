"""Replay recorded Course inputs and simulate outcomes without a live writer."""

import argparse
import asyncio
import sqlite3
from collections import Counter
from contextlib import closing
from dataclasses import asdict
from pathlib import Path
from statistics import mean

import orjson

from core.types import OUTCOME_POLICY_ID
from engine.course_structure import course_levels
from execution.signal_book import SignalBook, signal_replay_window
from snapshot.history_provider import CandleHistoryProvider
from storage.course_decision_archive import decision_data, encode, iter_packets, restore_inputs
from strategies.course import course_decisions


class ReplayJournal:
    """In-memory implementation of the journal operations used by SignalBook."""

    def __init__(self, row):
        self.row = row
        self.outcomes = {}
        self.events = []

    async def update_signal_state(self, signal_id, state, **changes):
        details = changes.pop("event_details", None)
        self.row.update(state=state, **changes)
        if details:
            self.row.update(details)

    async def record_first_touch(self, signal_id, stamp, **kwargs):
        self.row["first_touch_ms"] = stamp

    async def record_trade_events(self, signal_id, events):
        self.events.extend(events)

    async def record_ab_outcomes(self, *, track_a=None, track_b=None, track_c=None,
                                 close_signal=False, events=(), **kwargs):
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
        "outcomes": journal.outcomes, "minutes_available": len(bars), "minutes_requested": (end-start)//60_000,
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


async def run(args):
    anchors = read_signal_anchors(args.db)
    history = CandleHistoryProvider(args.parquet)
    coverage = Counter()
    discrepancies = []
    plans = {}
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
        if (orjson.loads(encode(levels)) != packet["structures"] or trends != packet["trends"]
                or orjson.loads(encode([decision_data(d) for d in results])) != packet["decisions"]):
            coverage["mismatched"] += 1
            discrepancies.append({"symbol": snapshot.symbol, "as_of_ms": stamp, "reason": "BASELINE_DIFFERS"})
            continue
        coverage["reproduced"] += 1
        coverage["blocked_by_data"] += bool(packet["data_gaps"])
        admitted = {item["signal_id"] for item in packet["admissions"] if item["admission_status"] == "passed"}
        for decision in results:
            plan = decision.plan
            if plan is not None and plan.signal_id in admitted:
                plans.setdefault(plan.signal_id, (plan, snapshot, packet["logic_version"]))
    trades = []
    for signal_id, (plan, snapshot, version) in plans.items():
        admitted, published = anchors.get(signal_id, (None, None))
        trades.append({
            "signal_id": signal_id, "strategy": plan.strategy_id, "tf": plan.structure_tf,
            "admitted": await simulate(history, version, plan, admitted, args.cutoff_ms, snapshot.tick_size),
            "published": await simulate(history, version, plan, published, args.cutoff_ms, snapshot.tick_size),
        })
    report = {
        "variant": args.variant, "code_versions": sorted(revisions), "coverage": coverage,
        "from_ms": args.from_ms, "to_ms": args.to_ms, "cutoff_ms": args.cutoff_ms,
        "baseline_discrepancies": discrepancies,
        "admitted": summarize(trades, "admitted"), "published": summarize(trades, "published"), "trades": trades,
    }
    with args.output.open("xb") as dest:
        dest.write(orjson.dumps(report, option=orjson.OPT_INDENT_2 | orjson.OPT_SORT_KEYS) + b"\n")
    return not discrepancies and bool(coverage["reproduced"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--db", type=Path)
    parser.add_argument("--parquet", type=Path, default=Path("data/parquet"))
    parser.add_argument("--from-ms", type=int, required=True)
    parser.add_argument("--to-ms", type=int, required=True)
    parser.add_argument("--cutoff-ms", type=int)
    parser.add_argument("--variant", choices=("baseline",), default="baseline")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.cutoff_ms = args.to_ms if args.cutoff_ms is None else args.cutoff_ms
    if not 0 <= args.from_ms < args.to_ms <= args.cutoff_ms:
        parser.error("Require 0 <= --from-ms < --to-ms <= --cutoff-ms")
    raise SystemExit(0 if asyncio.run(run(args)) else 1)


if __name__ == "__main__":
    main()
