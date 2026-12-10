#!/usr/bin/env python3
"""Read-only operational smoke check for the split EdgeHunter v2 services."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
DB = ROOT / "data" / "edgehunter_v2_clean.db"
PARQUET = ROOT / "data" / "parquet"
SERVICES = ("edgehunter-engine.service", "edgehunter-delivery.service")
BASE_URL = "http://127.0.0.1:8765"


def systemctl(*args: str) -> str:
    result = subprocess.run(
        ["systemctl", *args], capture_output=True, text=True, timeout=10, check=False,
    )
    return result.stdout.strip() if result.returncode == 0 else result.stderr.strip()


def get_json(path: str) -> dict[str, Any]:
    request = urllib.request.Request(BASE_URL + path, headers={"Accept": "application/json"})
    try:
        response = urllib.request.urlopen(request, timeout=20)
    except urllib.error.HTTPError as error:
        response = error
    with response:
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
        cpu = subprocess.run(["ps", "-p", pid, "-o", "%cpu="], capture_output=True, text=True, check=False)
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
                counts[table] = int(connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0])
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


def main() -> None:
    checks: dict[str, Any] = {
        "services": {name: service_report(name) for name in SERVICES},
        "database": database_report(),
        "parquet": parquet_report(),
    }
    ok = all(info.get("ActiveState") == "active" for info in checks["services"].values())
    for name, path in (
        ("health", "/api/health"), ("macro", "/api/macro"),
        ("liquidations_btc", "/api/liquidations?symbol=BTCUSDT"),
        ("liquidations_elsa", "/api/liquidations?symbol=ELSAUSDT"),
        ("anomalies", "/api/anomalies"), ("funnel", "/api/funnel"),
    ):
        try:
            res = get_json(path)
            checks[name] = res
            status = res.get("http_status")
            if name == "health" and status != 200:
                ok = False
            elif isinstance(status, int) and status >= 500:
                ok = False
        except Exception as error:  # noqa: BLE001 - report endpoint failures without changing service state.
            checks[name] = {"error": f"{type(error).__name__}: {error}"}
            ok = False
    print(json.dumps(checks, ensure_ascii=False, indent=2, default=str))
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
