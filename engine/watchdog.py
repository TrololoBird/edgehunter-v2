"""Periodic measurements of engine and journal consistency."""

import asyncio
from pathlib import Path


def _wal_bytes(db_path) -> int:
    wal = Path(str(db_path) + "-wal")
    try:
        return wal.stat().st_size
    except FileNotFoundError:
        return 0


async def audit_runtime(fetch_all, feed, recorder, db_path, now_ms):
    minute = 60_000
    gap_counts = {}
    for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
        bars = feed.store.candles(symbol, "1m", as_of_ms=now_ms, max_items=65, require_taker_buy_quote=False)
        closed = set(bar.ts_ms for bar in bars)
        end = now_ms // minute * minute
        gap_counts[symbol] = sum(stamp not in closed for stamp in range(end - 60 * minute, end, minute))
    counts, = await fetch_all("""
        SELECT
            (SELECT count(*) FROM signals WHERE state='PENDING' AND formed_at_ms < ?) AS stuck_pending,
            (SELECT count(*) FROM vst_reconcile_snapshots) AS vst_snapshots,
            (SELECT count(*) FROM delivery_outbox WHERE state IN ('SENDING','AMBIGUOUS')) AS outbox_unconfirmed,
            (SELECT count(*) FROM working_trades model JOIN working_trades vst USING(signal_id)
             WHERE model.source='candle_simulation' AND vst.source='bingx_vst'
               AND model.entry_fill_px>0 AND vst.vst_fill_px>0
               AND abs(vst.vst_fill_px/model.entry_fill_px-1)>0.0015) AS vst_divergences
    """, (now_ms - 12 * 3_600_000,))
    wal_bytes = await asyncio.to_thread(_wal_bytes, db_path)
    last_write = recorder.last_write_ms
    return {
        **counts, "as_of_ms": now_ms, "anchor_missing_1m": gap_counts, "wal_bytes": wal_bytes,
        "queue_drops_total": feed.queue_drops_total,
        "parquet_flush_age_ms": now_ms - last_write if last_write is not None else None,
    }


class WatchdogAlertMonitor:
    """Track sustained runtime anomalies and emit deduplicated Telegram alerts."""

    def __init__(self, *, cooldown_ms: int = 20 * 60_000) -> None:
        self.cooldown_ms = cooldown_ms
        self._last_sent_ms: dict[str, int] = {}
        self._lag_streak = 0
        self._last_breaker_openings: dict[str, int] = {}

    def check(self, health: dict, now_ms: int) -> list[tuple[str, str]]:
        alerts: list[tuple[str, str]] = []
        ok = health.get("ok")
        if ok is False:
            alerts.append(("degraded", (
                f"⚠️ <b>Watchdog · Система degraded</b>\n"
                f"ready_core={health.get('ready_core_count')}/{health.get('course_core_count')} · "
                f"spot_stale={health.get('spot_stale_count')}"
            )))
        spot_stale = health.get("spot_stale_count") or 0
        if spot_stale > 0:
            anchors = ", ".join(health.get("spot_stale_anchors") or ())
            suffix = f" ({anchors})" if anchors else ""
            alerts.append(("spot_stale", (
                f"⚠️ <b>Watchdog · Просрочка спота</b>\n"
                f"spot_stale_count={spot_stale}{suffix}"
            )))
        lag_p95 = health.get("loop_lag_p95_ms")
        if lag_p95 is not None and lag_p95 > 200.0:
            self._lag_streak += 1
        else:
            self._lag_streak = 0
        if self._lag_streak >= 2:
            alerts.append(("loop_lag", (
                f"⚠️ <b>Watchdog · Лаг event loop</b>\n"
                f"loop_lag_p95_ms={lag_p95:.1f} ms ({self._lag_streak} замера подряд)"
            )))
        openings = health.get("rest_circuit_breaker_openings") or {}
        tripped = []
        for venue, count in openings.items():
            prev = self._last_breaker_openings.get(venue, count)
            if count > prev:
                tripped.append(f"{venue} (+{count - prev})")
            self._last_breaker_openings[venue] = count
        if tripped:
            alerts.append(("rest_breaker", (
                f"⚠️ <b>Watchdog · REST Circuit Breaker</b>\n"
                f"Срабатывания: {', '.join(tripped)}"
            )))

        due: list[tuple[str, str]] = []
        for key, message in alerts:
            prev_sent = self._last_sent_ms.get(key)
            if prev_sent is None or now_ms - prev_sent >= self.cooldown_ms:
                self._last_sent_ms[key] = now_ms
                due.append((key, message))
        return due
