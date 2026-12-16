#!/usr/bin/env python3
"""Read-only operational smoke check for the split EdgeHunter v2 services."""

from __future__ import annotations

import argparse
import json
import sqlite3
import subprocess  # nosec B404 # Used only for the two reviewed absolute-path utility invocations.
from contextlib import closing
from http.client import HTTPConnection
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
DB = ROOT / "data" / "edgehunter_v2_clean.db"
PARQUET = ROOT / "data" / "parquet"
SERVICES = ("edgehunter-engine.service", "edgehunter-delivery.service")
HEALTH_HOST = "127.0.0.1"
HEALTH_PORT = 8765


def systemctl(*args: str) -> str:
    result = subprocess.run(  # nosec B603 # Absolute system binary, internal arguments, no shell.
        ["/usr/bin/systemctl", *args], capture_output=True, text=True, timeout=10, check=False,
    )
    return result.stdout.strip() if result.returncode == 0 else result.stderr.strip()


def get_json(path: str) -> dict[str, Any]:
    if not path.startswith("/api/"):
        raise ValueError("Smoke check requires a local API path")
    # A readiness probe must check this Delivery process, not follow redirects.
    with closing(HTTPConnection(HEALTH_HOST, HEALTH_PORT, timeout=20)) as connection:
        connection.request("GET", path, headers={"Accept": "application/json"})
        with connection.getresponse() as response:
            payload = json.load(response)
            return {"http_status": response.status, "body": payload}


def service_report(service_name: str) -> dict[str, Any]:
    properties = ("MainPID", "NRestarts", "ActiveEnterTimestamp", "ActiveState", "SubState")
    result = {key: systemctl("show", service_name, f"--property={key}", "--value") for key in properties}
    pid = result["MainPID"]
    if pid.isdigit() and int(pid) > 0:
        status_path = Path("/proc") / pid / "status"
        status = status_path.read_text(errors="replace") if status_path.exists() else ""
        for line in status.splitlines():
            if line.startswith("VmRSS:"):
                result["VmRSS_kB"] = int(line.split()[1])
                break
        else:
            result["VmRSS_kB"] = None
        cpu = subprocess.run(["/usr/bin/ps", "-p", pid, "-o", "%cpu="], capture_output=True, text=True, check=False)  # nosec B603 # Absolute system binary, internal arguments, no shell.
        result["CPU_percent"] = cpu.stdout.strip() if cpu.returncode == 0 else None
    else:
        result.update({"VmRSS_kB": None, "CPU_percent": None})
    return result


def database_report() -> dict[str, Any]:
    if not DB.is_file():
        return {"path": str(DB), "exists": False}
    uri = DB.resolve().as_uri() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=5)
    try:
        connection.execute("PRAGMA query_only=ON")
        tables = {row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )}
        views = {row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='view'"
        )}
        counts: dict[str, int] = {}
        relations = tables | views
        for table in ("assets_meta", "zones", "microstructure_events", "anomalies", "signals",
                      "trades_outcomes", "macro_events"):
            if table in relations:
                counts[table] = int(connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0])  # nosec B608 # Fixed relation allowlist intersected with the local schema.
        anomaly_groups = None
        if "anomalies" in relations:
            columns = {row[1] for row in connection.execute("PRAGMA table_info(anomalies)")}
            if "in_zone" in columns:
                anomaly_groups = dict(connection.execute(
                    "SELECT in_zone, count(*) FROM anomalies GROUP BY in_zone"
                ).fetchall())
        signal_states = None
        if "signals" in tables:
            signal_states = dict(connection.execute(
                "SELECT state, count(*) FROM signals GROUP BY state"
            ).fetchall())
        return {"path": str(DB), "mode": "ro", "tables": sorted(tables), "counts": counts,
                "anomalies_by_in_zone": anomaly_groups, "signals_by_state": signal_states}
    finally:
        connection.close()


def parquet_report() -> dict[str, Any]:
    files = [path for path in PARQUET.rglob("*.parquet") if path.is_file()] if PARQUET.exists() else []
    total_bytes = 0
    existing = 0
    for path in files:
        try:
            total_bytes += path.stat().st_size
            existing += 1
        except FileNotFoundError:
            continue
    return {"path": str(PARQUET), "files": existing, "bytes": total_bytes}


def endpoint_ok(name: str, result: dict[str, Any]) -> bool:
    if result.get("http_status") != 200:
        return False
    body = result.get("body")
    if not isinstance(body, dict):
        return False
    if name != "health":
        return True
    ready, core = body.get("ready_core_count"), body.get("core_symbols")
    return (body.get("ok") is True and body.get("lifecycle_state") == "READY"
            and type(ready) is int and isinstance(core, list) and 0 < ready == len(core)
            and not body.get("runtime_errors"))


def _check_endpoint(name, path, services, *, health_only):
    try:
        result = get_json(path)
        passed = endpoint_ok(name, result)
        body = result.get("body")
        if name == "health" and isinstance(body, dict):
            passed = passed and all(
                str(body.get(key)) == services[unit]["MainPID"]
                for key, unit in zip(("engine_pid", "delivery_pid"), SERVICES)
            )
        if health_only:
            result = _compact_health_report(result, body, passed)
        return result, passed
    except Exception as error:  # Report failure and return nonzero without changing service state.
        return {"error_class": type(error).__name__}, False


def _compact_health_report(result, body, passed):
    fields = ("status", "lifecycle_state", "ready_core_count", "engine_pid", "delivery_pid",
              "queue_drops_total", "engine_rss_bytes", "delivery_rss_bytes",
              "rest_circuit_breaker_openings", "rest_poll_errors")
    return {"http_status": result.get("http_status"), "passed": passed,
            **({key: body.get(key) for key in fields} if isinstance(body, dict) else {})}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--health-only", action="store_true", help="check both units and live readiness only")
    args = parser.parse_args()
    services = {name: service_report(name) for name in SERVICES}
    checks: dict[str, Any] = {"services": services}
    ok = all(info.get("ActiveState") == "active" and info.get("SubState") == "running"
             and str(info.get("MainPID", "")).isdigit() and int(info["MainPID"]) > 0
             for info in services.values())
    if not args.health_only:
        checks.update(database=database_report(), parquet=parquet_report())
    endpoints = (
        ("health", "/api/health"), ("macro", "/api/macro"),
        ("liquidations_btc", "/api/liquidations?symbol=BTCUSDT"),
        ("liquidations_elsa", "/api/liquidations?symbol=ELSAUSDT"),
        ("anomalies", "/api/anomalies"), ("funnel", "/api/funnel"),
    )
    for name, path in (endpoints[:1] if args.health_only else endpoints):
        result, passed = _check_endpoint(name, path, services, health_only=args.health_only)
        checks[name] = result
        ok = passed and ok
    print(json.dumps(checks, ensure_ascii=False, indent=None if args.health_only else 2, default=str))
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
