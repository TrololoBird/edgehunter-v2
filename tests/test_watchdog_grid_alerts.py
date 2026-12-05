import asyncio
import re
from threading import Event

from engine.watchdog import WatchdogAlertMonitor
from screener.grid_dca import detect_grid_kill_switches, format_grid_kill_switch_alert
from storage.sqlite_repo import SQLiteRepo


def test_watchdog_grace_and_recovery_keep_real_failures():
    monitor = WatchdogAlertMonitor()
    gaps = {"BTCUSDT": ("1m",), "ETHUSDT": ("1m",)}
    within = monitor.record_readiness(60_499, gaps, other_ready=True, just_closed_1m_pending=True)
    assert within["ok"] and within["minute_boundary_grace"]
    stale = monitor.record_readiness(63_000, gaps, other_ready=True, just_closed_1m_pending=True)
    assert not stale["ok"] and stale["missing_by_type"]["1m"] == ["BTCUSDT", "ETHUSDT"]
    recovered = monitor.record_readiness(64_000, {}, other_ready=True, just_closed_1m_pending=False)
    assert recovered["recovery_ms"] == 1000
    assert not monitor.record_readiness(120_001, {"BTCUSDT": ("futures_flow",)}, other_ready=True,
                                        just_closed_1m_pending=True)["ok"]


def test_watchdog_lag_ignores_overlapping_windows():
    monitor = WatchdogAlertMonitor()
    high = {"ok": True, "loop_lag_p95_ms": 250}
    assert monitor.check(high, 60_000) == []
    assert monitor.check(high, 119_999) == []
    assert monitor.check(high, 120_000)[0][0] == "loop_lag"


def test_grid_alerts_distinguish_lost_scan_data_and_risk():
    previous = [
        {"symbol": s, "classification": "BOTH_READY", "direction": "SHORT",
         "metrics_json": '{"range_pos_pct":70}'}
        for s in ("LOST", "STALE", "DCA", "REV", "RANGE")
    ]
    rows = [
        {"symbol": "STALE", "classification": "DATA_INSUFFICIENT"},
        {"symbol": "DCA", "classification": "DCA_READY"},
        {"symbol": "REV", "classification": "SKIP", "reject_reasons": ["PUMP_DUMP_REGIME"]},
        {"symbol": "RANGE", "classification": "SKIP", "direction": "SHORT",
         "reject_reasons": ["RANGE_POS_OUT_OF_BOUNDS"], "metrics_json": '{"range_pos_pct":12}'},
    ]
    found = {e["symbol"]: e for e in detect_grid_kill_switches(previous, rows)}
    assert {symbol: event["level"] for symbol, event in found.items()} == {
        "LOST": "GRID_WARN", "STALE": "GRID_WARN", "DCA": "GRID_WARN", "REV": "KILL_SWITCH", "RANGE": "GRID_WARN",
    }
    range_alert = format_grid_kill_switch_alert(found["RANGE"])
    assert "12.0%" in range_alert
    assert "55–85%" in range_alert
    assert "RANGE_POS_OUT_OF_BOUNDS" not in range_alert
    assert "BOTH_READY" not in range_alert
    lost = format_grid_kill_switch_alert(found["LOST"])
    assert "выпала" in lost and "70.0% (посл. скан)" in lost


def test_real_sqlite_writer_reports_queue_and_execution_separately(tmp_path, caplog):
    async def exercise():
        repo = SQLiteRepo(tmp_path / "timing.db")
        await repo.initialize()
        entered, release = Event(), Event()

        def first():
            with repo._connection() as db:
                db.execute("CREATE TABLE timing_test (n INTEGER)")
                entered.set()
                release.wait(5)

        task = asyncio.create_task(repo._run_write(first))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            second = asyncio.create_task(repo.enqueue_delivery({"text": "fixture"}))
            await asyncio.sleep(.3)
            release.set()
            await asyncio.gather(task, second)
        finally:
            release.set()
            await repo.close()

    asyncio.run(exercise())
    samples = [tuple(map(float, match)) for line in caplog.messages
               if (match := re.findall(r"(?:queue_wait_ms|exec_ms)=(\d+\.\d+)", line))]
    assert any(exec_ms > 250 and queue_ms < exec_ms for queue_ms, exec_ms in samples)
    assert any(queue_ms > 250 and exec_ms < queue_ms for queue_ms, exec_ms in samples)


def test_empty_completed_grid_cycle_removes_pairs_and_persists_scan_time(repo):
    async def exercise():
        await repo.save_screener_cycle(
            [{"symbol": "TEST", "as_of_ms": 60_000, "classification": "GRID_READY"}],
            now_ms=60_000, history_hours=72,
        )
        await repo.save_screener_cycle([], now_ms=120_000, history_hours=72)
        assert await repo.latest_screener_update_ms() == 120_000
        with repo._connection() as db:
            assert db.execute("SELECT COUNT(*) FROM screener_grid_dca_latest").fetchone()[0] == 0
            assert db.execute("SELECT COUNT(*) FROM screener_grid_dca_history").fetchone()[0] == 1

    asyncio.run(exercise())


def test_watchdog_lifecycle_fsm_suppresses_warmup_spam_and_correlates_root_cause():
    monitor = WatchdogAlertMonitor(warmup_sla_ms=360_000, started_at_ms=0)

    # 1. BOOTING (before symbols load) -> zero runtime alerts
    r_boot = monitor.record_readiness(
        5_000, {"BTCUSDT": ("history_warmup",)},
        other_ready=False, just_closed_1m_pending=False, booting=True, warming=True,
    )
    assert r_boot["lifecycle_state"] == "BOOTING"
    assert not r_boot["ok"]
    assert monitor.check({
        "ok": False, "lifecycle_state": r_boot["lifecycle_state"],
        "warmup_elapsed_s": r_boot["warmup_elapsed_s"],
        "ready_core_count": 0, "course_core_count": 70, "spot_stale_count": 70,
        "loop_lag_p95_ms": 250.0,
    }, 5_000) == []

    # 2. WARMING_UP (spot_stale=70, ready_core=0/70) -> suppressed below SLA
    r_warm = monitor.record_readiness(
        60_000, {"BTCUSDT": ("history_warmup", "binance_oi")},
        other_ready=False, just_closed_1m_pending=False, booting=False, warming=True,
    )
    assert r_warm["lifecycle_state"] == "WARMING_UP"
    assert r_warm["warmup_elapsed_s"] == 60.0
    assert monitor.check({
        "ok": False, "lifecycle_state": r_warm["lifecycle_state"],
        "warmup_elapsed_s": r_warm["warmup_elapsed_s"],
        "ready_core_count": 0, "course_core_count": 70, "spot_stale_count": 70,
        "spot_stale_anchors": ["BTCUSDT", "ETHUSDT"],
    }, 60_000) == []

    # 3. Exceeding warmup_sla_ms triggers single WARMUP_TIMEOUT with missing_by_type causes
    due_timeout = monitor.check({
        "ok": False, "lifecycle_state": "WARMING_UP",
        "warmup_elapsed_s": 365.0, "ready_core_count": 0, "course_core_count": 70,
        "missing_by_type": {"orderbook": ["BTCUSDT"] * 70},
    }, 365_000)
    assert len(due_timeout) == 1 and due_timeout[0][0] == "warmup_timeout"
    assert "orderbook=70" in due_timeout[0][1]

    # 4. Warmup completes -> READY
    r_ready = monitor.record_readiness(
        180_000, {}, other_ready=True, just_closed_1m_pending=False, booting=False, warming=False,
    )
    assert r_ready["lifecycle_state"] == "READY"
    assert r_ready["ok"] is True

    # 5. Outage after READY -> DEGRADED emits ONE correlated root-cause alert (no duplicate spot_stale)
    r_deg = monitor.record_readiness(
        240_000, {"BTCUSDT": ("spot_flow",)}, other_ready=False, just_closed_1m_pending=False,
    )
    assert r_deg["lifecycle_state"] == "DEGRADED"
    incident = monitor.check({
        "ok": False, "lifecycle_state": "DEGRADED",
        "ready_core_count": 0, "course_core_count": 70, "spot_stale_count": 70,
        "spot_stale_anchors": ["BTCUSDT", "ETHUSDT"],
        "watchdog": {"readiness": r_deg},
    }, 240_000)
    assert len(incident) == 1
    assert incident[0][0] == "incident"
    assert "spot_stale=70/70" in incident[0][1]
    assert "0/70" in incident[0][1]

    # 6. Recovery back to READY emits single recovered notification
    r_rec = monitor.record_readiness(
        270_000, {}, other_ready=True, just_closed_1m_pending=False,
    )
    assert r_rec["lifecycle_state"] == "READY"
    rec_alerts = monitor.check({
        "ok": True, "lifecycle_state": "READY",
        "ready_core_count": 70, "course_core_count": 70, "spot_stale_count": 0,
    }, 270_000)
    assert len(rec_alerts) == 1 and rec_alerts[0][0] == "recovered"
    assert "recovery_ms=30000" in rec_alerts[0][1]
