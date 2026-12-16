"""Best-effort, bounded capture of the exact inputs to Course evaluation."""

import asyncio
import hashlib
import logging
import os
import time
from dataclasses import fields
from pathlib import Path
from uuid import uuid4

import meteorjson

from core.types import Candle, MarketSnapshot
from engine.liq_map import LiqBin, LiquidationMagnet
from strategies.course import DECISION_POLICY_ID, SIGNAL_LOGIC_VERSION, CourseBarDecisions

VERSION = 1
CANDLE_FIELDS = tuple(f.name for f in fields(MarketSnapshot) if f.name.startswith("candles_"))
logger = logging.getLogger(__name__)


def encode(value):
    return meteorjson.dumps(value, option=meteorjson.OPT_SORT_KEYS)


def decision_data(decision):
    return {
        "zone_id": decision.zone.zone_id, "plan": decision.plan, "geometry_result": decision.geometry_result,
        "live_veto_codes": decision.live_veto_codes, "final_reason": decision.final_reason,
        "evaluation_status": decision.evaluation_status,
    }


def restore_inputs(root: Path, packet):
    if packet["format_version"] != VERSION:
        raise ValueError(f"Unknown Course archive format {packet['format_version']}")
    snapshot = dict(packet["snapshot"])
    for field, digest in packet["candle_blocks"].items():
        block = (root / "blocks" / digest[:2] / f"{digest}.json").read_bytes()
        if hashlib.sha256(block).hexdigest() != digest:
            raise ValueError(f"Invalid Course candle block {digest}")
        snapshot[field] = tuple(Candle(**row) for row in meteorjson.loads(block))
    if snapshot.get("live_candle_1d"):
        snapshot["live_candle_1d"] = Candle(**snapshot["live_candle_1d"])
    context = dict(packet["context"] or {})
    if context.pop("has_bar_anchor_cache", False):
        context["bar_decisions"] = CourseBarDecisions()
    context["liquidation_bins"] = tuple(LiqBin(**{**b, "layers": tuple(b["layers"])})
                                        for b in context.get("liquidation_bins", ()))
    for field in ("top_magnet", "bottom_magnet"):
        if magnet := context.get(field):
            context[field] = LiquidationMagnet(**{**magnet, "layers": tuple(magnet["layers"])})
    return MarketSnapshot(**snapshot), context


def iter_packets(root: Path):
    for path in sorted((root / "decisions").glob("*/*.jsonl")):
        with path.open("rb") as source:
            for line in source:
                yield meteorjson.loads(line)


def _publish(path: Path, content: bytes):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(f".{uuid4().hex}.tmp")
    try:
        temp.write_bytes(content)
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


class CourseDecisionArchive:
    def __init__(self, root: Path, *, enabled: bool, capacity: int = 32) -> None:
        self.root = root
        self.enabled = enabled
        self.queue: asyncio.Queue[tuple | None] = asyncio.Queue(capacity)
        self.dropped = 0
        self.last_write_ms: int | None = None
        self.task: asyncio.Task | None = None
        project = Path(__file__).resolve().parents[1]
        paths = ("strategies/course.py", "engine/course_structure.py", "strategies/course_context.py",
                 "strategies/course_decision.py", "engine/analyzer.py")
        self.code_version = hashlib.sha256(b"".join((project / p).read_bytes() for p in paths)).hexdigest()

    def status(self):
        return {"enabled": self.enabled, "queue_depth": self.queue.qsize(),
                "dropped_packets": self.dropped, "last_write_ms": self.last_write_ms}

    def start(self):
        if self.enabled and self.task is None:
            self.task = asyncio.create_task(self._run(), name="course-audit-archive")

    def submit(self, snapshot, selection, phase, context, decisions, admissions, universe, gaps):
        if not self.enabled:
            return
        context = dict(context) if context is not None else None
        if context is not None:
            context["has_bar_anchor_cache"] = context.pop("bar_decisions", None) is not None
        try:
            self.queue.put_nowait((snapshot, selection, phase, context, tuple(decisions), tuple(admissions),
                                   universe, gaps))
        except asyncio.QueueFull:
            self.dropped += 1

    async def close(self):
        if self.task is not None:
            async with asyncio.timeout(8):
                await self.queue.put(None)
                await self.task
            self.task = None

    async def _run(self):
        while True:
            first = await self.queue.get()
            if first is None:
                return
            items = [first]
            closing = False
            while len(items) < 16 and not self.queue.empty():
                item = self.queue.get_nowait()
                if item is None:
                    closing = True
                    break
                items.append(item)
            written = await asyncio.to_thread(self._write_batch, items)
            self.dropped += len(items) - written
            if written:
                self.last_write_ms = time.time_ns() // 1_000_000
            if closing:
                return

    def _write_batch(self, items):
        grouped: dict[str, list[bytes]] = {}
        for item in items:
            stamp = item[0].as_of_ms
            try:
                payload = self._serialize(item)
                hour = time.strftime("%Y%m%dT%H", time.gmtime(stamp / 1000))
            except (OSError, ValueError, TypeError) as exc:
                logger.warning("Course audit dropped %s at %s: %s", item[0].symbol, stamp, type(exc).__name__)
            else:
                grouped.setdefault(hour, []).append(payload)
        written = 0
        for hour, payloads in grouped.items():
            try:
                path = self.root / "decisions" / hour / f"{time.time_ns()}-{uuid4().hex}.jsonl"
                _publish(path, b"\n".join(payloads) + b"\n")
            except OSError as exc:
                logger.warning("Course audit publication failed for %s: %s", hour, type(exc).__name__)
            else:
                written += len(payloads)
        return written

    def _serialize(self, item):
        snapshot, selection, phase, context, decisions, admissions, universe, gaps = item
        blocks = {}
        for name in CANDLE_FIELDS:
            values = getattr(snapshot, name)
            if values is None:
                continue
            content = encode(values)
            digest = hashlib.sha256(content).hexdigest()
            file = self.root / "blocks" / digest[:2] / f"{digest}.json"
            if not file.is_file():
                _publish(file, content)
            blocks[name] = digest
        values = {f.name: getattr(snapshot, f.name) for f in fields(snapshot)
                  if f.name not in (*CANDLE_FIELDS, "zones", "anomalies")}
        packet = {
            "format_version": VERSION, "code_version": self.code_version,
            "logic_version": SIGNAL_LOGIC_VERSION, "decision_policy_id": DECISION_POLICY_ID,
            "snapshot": values, "candle_blocks": blocks, "phase_context": phase, "context": context,
            "universe": universe, "data_gaps": gaps, "structures": selection.structure_levels,
            "trends": selection.structure_trends, "structure_counts": selection.structure_counts,
            "decisions": [decision_data(d) for d in decisions], "admissions": admissions,
        }
        return encode(packet)
