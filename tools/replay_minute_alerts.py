"""Read-only reconstruction of minute alert decisions from the SQLite journal."""

import argparse
import json
import sqlite3
import time
from collections import Counter
from pathlib import Path

from engine.microstructure import MinuteAlertConfig, liquidity_rejection

MICRO = {"FOLKSUSDT", "TRUTHUSDT", "KERNELUSDT", "SOLVUSDT", "ZAMAUSDT", "BICOUSDT", "0GUSDT"}
LIQUID = {"EVAAUSDT", "WLFIUSDT", "PARTIUSDT"}


def _candidate_counts(db, start, end, config):
    current = Counter()
    if not db.execute("SELECT 1 FROM sqlite_master WHERE name='minute_alert_candidates'").fetchone():
        return end, current
    first = db.execute("SELECT MIN(received_ms) FROM minute_alert_candidates").fetchone()[0]
    for row in db.execute(
        """SELECT payload,reject_reason,delivered_ms,delivery_channel FROM minute_alert_candidates
           WHERE received_ms>=? AND received_ms<?""", (start, end),
    ):
        reason = liquidity_rejection(json.loads(row["payload"]), config)
        if row["delivered_ms"]:
            state = "delivered"
        else:
            state = "internal_trigger" if row["delivery_channel"] == "internal_trigger" else "pending"
        current[reason or row["reject_reason"] or state] += 1
    return min(end, first) if first is not None else end, current


def _count_overlaps(row, last_delivery, overlaps):
    key = row["symbol"], row["direction"]
    opposite = row["symbol"], "SHORT" if row["direction"] == "LONG" else "LONG"
    previous = last_delivery.get(key)
    reversal = last_delivery.get(opposite)
    if previous and row["delivered_ms"] - previous["delivered_ms"] < 900_000:
        overlaps["same_side_within_15m"] += 1
    if previous and row["delivered_ms"] - previous["delivered_ms"] <= 120_000:
        overlaps["same_side_within_2m"] += 1
    if reversal and row["delivered_ms"] - reversal["delivered_ms"] < 900_000:
        overlaps["opposite_side_within_15m"] += 1
    last_delivery[key] = row


def _legacy_counts(db, start, cutoff, config):
    legacy = Counter()
    cases = {}
    overlaps = Counter()
    last_delivery = {}
    watch_count = 0
    below_threshold = 0
    for row in db.execute(
        """SELECT * FROM minute_impulses WHERE delivered_ms>=? AND delivered_ms<?
           ORDER BY delivered_ms,ts_ms,symbol,direction,kind""", (start, cutoff),
    ):
        is_minute = not row["kind"].startswith("CREEPING_")
        q = row["turnover"] if is_minute else None
        watch = row["kind"] == "WATCH"
        minimum = config.min_quote_vol_1m_spike_usdt if watch else config.min_quote_vol_1m_usdt
        result = "low_vol_1m" if q is not None and q < minimum else "unverifiable"
        legacy[result] += 1
        watch_count += watch
        below_threshold += not watch and result == "low_vol_1m"
        _count_overlaps(row, last_delivery, overlaps)
        if row["symbol"] in LIQUID or (row["symbol"] in MICRO and q is not None and 10_000 <= q <= 35_000):
            cases.setdefault(row["symbol"], Counter())[result] += 1
    return legacy, watch_count, below_threshold, cases, overlaps


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("data/edgehunter_v2_clean.db"))
    parser.add_argument("--end-ms", type=int, default=None)
    args = parser.parse_args()
    end = args.end_ms if args.end_ms is not None else time.time_ns() // 1_000_000
    start = end - 86_400_000
    config = MinuteAlertConfig()
    with sqlite3.connect(args.db.resolve().as_uri() + "?mode=ro", uri=True) as db:
        db.execute("PRAGMA query_only=ON")
        db.row_factory = sqlite3.Row
        cutoff, current = _candidate_counts(db, start, end, config)
        legacy, legacy_watch, legacy_confirmed_below_minute_threshold, cases, overlaps = _legacy_counts(
            db, start, cutoff, config,
        )
    print(f"24h UTC bounds (ms): {start} .. {end}")
    print("Legacy delivered | Below 1m threshold | Other filters unverifiable")
    print(f"{legacy.total()} | {legacy['low_vol_1m']} | {legacy['unverifiable']}")
    print(f"Raw WATCH moved out of Telegram: {legacy_watch}")
    print("Upper bound after removing raw WATCH and known low-volume confirmed events:",
          legacy.total() - legacy_watch - legacy_confirmed_below_minute_threshold)
    for symbol, counts in sorted(cases.items()):
        print(symbol, dict(counts))
    print("Legacy temporal overlaps before liquidity filters:", dict(sorted(overlaps.items())))
    print("New candidates by outcome:", dict(sorted(current.items())))


if __name__ == "__main__":
    main()
