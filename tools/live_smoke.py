#!/usr/bin/env python3
"""Read-only operational smoke check for the local Edgehunter v2 service."""

from __future__ import annotations

import json
import re
import sqlite3
import subprocess
import sys
import urllib.request
import urllib.error
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DB = ROOT / "data" / "signals_v2.db"
SERVICE = "edgehunter-bot.service"
HEALTH_URL = "http://127.0.0.1:8765/api/health"
HORIZONS = ("ret_15m", "ret_1h", "ret_3h", "ret_4h", "ret_6h", "ret_8h", "ret_12h", "ret_24h")


def run(args: list[str], timeout: int = 20) -> str:
    result = subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False)
    if result.returncode:
        return f"ERROR rc={result.returncode}: {result.stderr.strip()}"
    return result.stdout.strip()


def percent(n: int, total: int) -> str:
    return f"{100.0 * n / total:.2f}% ({n}/{total})" if total else "n/a (0 rows)"


def get_json(url: str) -> dict:
    request = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        response = urllib.request.urlopen(request, timeout=10)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        return {"http_status": response.status, "body": json.load(response)}


def service_report() -> dict:
    values = {}
    for key in ("MainPID", "NRestarts", "ActiveEnterTimestamp", "ActiveState", "SubState"):
        raw = run(["systemctl", "show", SERVICE, f"--property={key}", "--value"])
        values[key] = raw
    pid = values.get("MainPID", "0")
    if pid.isdigit() and int(pid) > 0:
        proc = Path("/proc") / pid
        status = (proc / "status").read_text(errors="replace") if (proc / "status").exists() else ""
        match = re.search(r"^VmRSS:\s+(\d+)\s+kB", status, re.M)
        values["VmRSS_kB"] = int(match.group(1)) if match else None
        values["CPU_percent"] = run(["ps", "-p", pid, "-o", "%cpu=", "--no-headers"]).strip()
        values["process_elapsed"] = run(["ps", "-p", pid, "-o", "etime=", "--no-headers"]).strip()
    else:
        values.update({"VmRSS_kB": None, "CPU_percent": None, "process_elapsed": None})
    return values


def health_report() -> dict:
    result = get_json(HEALTH_URL)
    h = result["body"]
    candles = h.get("candle_history") or {}
    rest = h.get("rest_book_status") or {}
    flow = h.get("flow_coverage") or {}
    recorder = h.get("recorder_status") or {}
    states = candles.get("states") or {}
    by_venue = flow.get("by_venue") or {}
    reasons: dict[str, int] = {}
    for counts in by_venue.values():
        for reason, count in counts.items():
            reasons[reason] = reasons.get(reason, 0) + int(count)
    return {
        "http_status": result["http_status"],
        "ok": h.get("ok"),
        "data_quality_ok": h.get("data_quality_ok"),
        "down": h.get("down"),
        "errors": h.get("errors"),
        "candle_history": {
            "state": candles.get("state"), "states": states,
            "valid_complete": states.get("VALID_COMPLETE", 0),
            "valid_partial": states.get("VALID_PARTIAL", 0),
            "partial_symbols": candles.get("partial_symbols", []),
            "stale_status_entries": candles.get("stale_status_entries"),
        },
        "rest_book_status": {
            "total": len(rest),
            "fresh_false": sum(1 for x in rest.values() if x.get("fresh") is False),
            "in_universe_false": sum(1 for x in rest.values() if x.get("in_universe") is False),
        },
        "flow_coverage": {
            "aggregate_failure_symbols": flow.get("aggregate_failure_symbols"),
            "by_venue": by_venue, "by_reason": reasons,
        },
        "recorder": {k: recorder.get(k) for k in ("write_failures", "missed_minutes", "minutes_written", "rows_written")},
    }


def database_report() -> dict:
    files = {}
    for path in (DB, Path(str(DB) + "-wal"), Path(str(DB) + "-shm")):
        files[path.name] = path.stat().st_size if path.exists() else 0
    result: dict = {"path": str(DB), "file_sizes_bytes": files}
    if not DB.exists():
        result["status"] = "database not created yet"
        return result
    uri = DB.resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5)
    try:
        conn.execute("PRAGMA query_only=ON")
        result["mode"] = conn.execute("PRAGMA query_only").fetchone()[0]
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        result["tables"] = sorted(tables)
        if "signals" not in tables:
            result["signals"] = "table not created yet"
            return result
        columns = {row[1] for row in conn.execute("PRAGMA table_info(signals)")}
        result["signal_count"] = conn.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
        result["kind_counts"] = dict(conn.execute("SELECT kind, COUNT(*) FROM signals GROUP BY kind ORDER BY kind"))
        null_rates = {}
        for kind in ("anomaly", "rush"):
            total = conn.execute("SELECT COUNT(*) FROM signals WHERE kind=?", (kind,)).fetchone()[0]
            metrics = {}
            for col in ("agg_cvd_5m", "top_ratio", "oi_venues"):
                if col in columns:
                    nulls = conn.execute(f"SELECT COUNT(*) FROM signals WHERE kind=? AND {col} IS NULL", (kind,)).fetchone()[0]
                    metrics[col] = {"null": nulls, "total": total, "null_percent": percent(nulls, total)}
            null_rates[kind] = metrics
        result["null_rates_by_kind"] = null_rates
        provenance_cols = [c for c in ("source_commit", "implementation_hash", "source_dirty") if c in columns]
        result["provenance_distinct"] = {
            col: [list(row) for row in conn.execute(f"SELECT {col}, COUNT(*) FROM signals GROUP BY {col} ORDER BY COUNT(*) DESC LIMIT 8")]
            for col in provenance_cols
        }
        eval_expr = ", ".join(f"COALESCE(SUM({c}),0)" for c in ("eval_failed", "eval_incomplete") if c in columns)
        result["evaluation_totals"] = list(conn.execute(f"SELECT {eval_expr} FROM signals").fetchone()) if eval_expr else []
        result["horizon_filled"] = {}
        for col in HORIZONS:
            if col in columns:
                filled = conn.execute(f"SELECT COUNT(*) FROM signals WHERE {col} IS NOT NULL").fetchone()[0]
                total = conn.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
                result["horizon_filled"][col] = {"filled": filled, "total": total, "percent": percent(filled, total)}
    finally:
        conn.close()
    return result


def journal_report(active_enter: str) -> dict:
    try:
        since = datetime.strptime(active_enter, "%a %Y-%m-%d %H:%M:%S %Z").replace(tzinfo=timezone.utc)
        since_arg = "@" + str(int(since.timestamp()))
    except (ValueError, TypeError):
        since_arg = "1 hour ago"
    text = run(["journalctl", "-u", SERVICE, "--since", since_arg, "--no-pager", "-o", "cat"], timeout=30)
    lines = text.splitlines()
    patterns = {
        "WARNING": re.compile(r"\bWARNING\b"), "ERROR": re.compile(r"\bERROR\b"),
        "429": re.compile(r"429"), "us_calendar": re.compile(r"us_calendar", re.I),
        "FRED": re.compile(r"FRED", re.I), "reconnect": re.compile(r"reconnect", re.I),
    }
    return {"since": since_arg, "counts": {name: sum(bool(rx.search(line)) for line in lines)
                                              for name, rx in patterns.items()},
            "journalctl_status_or_error": text if text.startswith("ERROR rc=") else None}


def main() -> int:
    service = service_report()
    try:
        health = health_report()
    except Exception as exc:
        health = {"error": f"{type(exc).__name__}: {exc}"}
    db = database_report()
    logs = journal_report(service.get("ActiveEnterTimestamp", ""))
    print(json.dumps({"service": service, "health": health, "database": db, "journal": logs},
                     ensure_ascii=False, indent=2, default=str))
    return 0 if health.get("http_status") == 200 else 1


if __name__ == "__main__":
    sys.exit(main())
