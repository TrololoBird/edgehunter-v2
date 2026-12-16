"""Periodic measurements of engine and journal consistency."""

import asyncio
import logging
from collections import defaultdict
from pathlib import Path

from engine.loop_lag import WINDOW_SECONDS

logger = logging.getLogger(__name__)
MINUTE_BOUNDARY_GRACE_MS = 3_000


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
        closed = {bar.ts_ms for bar in bars}
        end = now_ms // minute * minute
        gap_counts[symbol] = sum(stamp not in closed for stamp in range(end - 60 * minute, end, minute))
    counts, = await fetch_all("""
        SELECT
            (SELECT count(*) FROM signals WHERE state='PENDING' AND formed_at_ms < ?) AS stuck_pending,
            (SELECT count(*) FROM vst_reconcile_snapshots) AS vst_snapshots,
            (SELECT count(*) FROM delivery_outbox WHERE state IN ('SENDING','AMBIGUOUS')) AS outbox_unconfirmed,
            (SELECT count(*) FROM delivery_outbox WHERE state='AMBIGUOUS') AS outbox_ambiguous,
            (SELECT count(*) FROM delivery_outbox WHERE state='ROUTE_UNAVAILABLE') AS outbox_route_unavailable,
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
    """Track engine lifecycle state, root causes, and emit deduplicated Telegram alerts."""

    def __init__(
        self,
        *,
        cooldown_ms: int = 20 * 60_000,
        warmup_sla_ms: int = 360_000,
        started_at_ms: int | None = None,
    ) -> None:
        self.cooldown_ms = cooldown_ms
        self.warmup_sla_ms = warmup_sla_ms
        self.started_at_ms = started_at_ms
        self.lifecycle_state = "BOOTING"
        self._ready_reached = False
        self._warmup_duration_s: float | None = None
        self._last_sent_ms: dict[str, int] = {}
        self._lag_streak = 0
        self._lag_window_end_ms: int | None = None
        self._degraded_since_ms: int | None = None
        self._recovery_ms: int | None = None
        self._incident_active = False
        self._incident_sent = False
        self._pending_recovery_ms: int | None = None
        self._last_breaker_openings: dict[str, int] = {}

    def record_readiness(
        self,
        now_ms,
        gaps,
        *,
        other_ready,
        pending_btc_closes: tuple[str, ...],
        booting: bool = False,
        warming: bool = False,
    ):
        if self.started_at_ms is None:
            self.started_at_ms = now_ms
        btc_gaps = gaps.get("BTCUSDT", ())
        grace = (
            now_ms % 60_000 < MINUTE_BOUNDARY_GRACE_MS
            and bool(btc_gaps)
            and btc_gaps == pending_btc_closes
            and self._degraded_since_ms is None
        )
        ok = other_ready and (not btc_gaps or grace)
        by_type = defaultdict(list)
        for symbol, missing in gaps.items():
            for kind in missing:
                by_type[kind].append(symbol)

        if not self._ready_reached:
            ok = self._record_initial_readiness(now_ms, ok, booting=booting, warming=warming)
        elif not ok:
            self._record_degraded(now_ms, btc_gaps, other_ready, by_type)
        else:
            self._record_recovery(now_ms)

        warmup_elapsed_s = (
            self._warmup_duration_s
            if self._ready_reached and self._warmup_duration_s is not None
            else round(max(0, now_ms - self.started_at_ms) / 1000.0, 1)
        )
        return {
            "ok": ok,
            "lifecycle_state": self.lifecycle_state,
            "warmup_elapsed_s": warmup_elapsed_s,
            "minute_boundary_grace": grace and other_ready and self._ready_reached,
            "btc_ready": not btc_gaps,
            "btc_gaps": btc_gaps,
            "missing_by_type": dict(by_type),
            "dependencies_ready": other_ready,
            "degraded_since_ms": self._degraded_since_ms,
            "recovery_ms": self._recovery_ms,
        }

    def _record_initial_readiness(self, now_ms, ok, *, booting, warming):
        if booting:
            self.lifecycle_state = "BOOTING"
            return False
        if warming or not ok:
            self.lifecycle_state = "WARMING_UP"
            return False
        self._ready_reached = True
        self._warmup_duration_s = round(max(0, now_ms - self.started_at_ms) / 1000.0, 1)
        self.lifecycle_state = "READY"
        logger.info("Watchdog engine lifecycle READY after %.1fs", self._warmup_duration_s)
        return ok

    def _record_degraded(self, now_ms, btc_gaps, other_ready, by_type):
        self.lifecycle_state = "DEGRADED"
        if self._degraded_since_ms is None:
            self._degraded_since_ms = now_ms
            self._recovery_ms = None
            logger.warning("Watchdog data degraded: btc_gaps=%s dependencies_ready=%s missing_by_type=%s",
                           btc_gaps, other_ready, dict(by_type))

    def _record_recovery(self, now_ms):
        self.lifecycle_state = "READY"
        if self._degraded_since_ms is None:
            return
        self._recovery_ms = max(0, now_ms - self._degraded_since_ms)
        self._degraded_since_ms = None
        if self._incident_active:
            self._pending_recovery_ms = self._recovery_ms
        logger.info("Watchdog data recovered: recovery_ms=%d", self._recovery_ms)

    @staticmethod
    def _format_causes(health: dict, *, include_spot_stale: bool = True) -> str:
        missing_by_type = (
            (health.get("watchdog") or {}).get("readiness", {}).get("missing_by_type")
            or health.get("missing_by_type")
            or {}
        )
        parts: list[str] = []
        spot_stale = health.get("spot_stale_count") or 0
        if include_spot_stale and spot_stale > 0:
            parts.append(f"spot_stale={spot_stale}")
        for kind, syms in sorted(missing_by_type.items(), key=lambda x: -len(x[1]))[:3]:
            parts.append(f"{kind}={len(syms)}")
        return ", ".join(parts)

    def _warmup_alert(self, health, lifecycle, now_ms):
        elapsed_s = health.get("warmup_elapsed_s")
        if elapsed_s is None and self.started_at_ms is not None:
            elapsed_ms = max(0, now_ms - self.started_at_ms)
        else:
            elapsed_ms = int((elapsed_s or 0.0) * 1000)
        if elapsed_ms < self.warmup_sla_ms or not self._cooldown_elapsed("warmup_timeout", now_ms):
            return None
        self._last_sent_ms["warmup_timeout"] = now_ms
        causes = self._format_causes(health)
        cause_line = f" · причины: {causes}" if causes else ""
        return (
            "warmup_timeout",
            f"⚠️ <b>Watchdog · WARMUP_TIMEOUT</b>\n"
            f"state={lifecycle} · elapsed={elapsed_ms / 1000:.0f}s >= {self.warmup_sla_ms // 1000}s · "
            f"ready_core={health.get('ready_core_count')}/{health.get('course_core_count')}{cause_line}",
        )

    def _recovery_alert(self, now_ms, ok, spot_stale, ready, core):
        if self._pending_recovery_ms is None or ok is not True or spot_stale != 0:
            return None
        rec_ms = self._pending_recovery_ms
        self._pending_recovery_ms = None
        was_sent = self._incident_sent
        self._incident_active = False
        self._incident_sent = False
        if not was_sent or not self._cooldown_elapsed("recovered", now_ms):
            return None
        self._last_sent_ms["recovered"] = now_ms
        return (
            "recovered",
            f"✅ <b>Watchdog · Восстановлено</b>\n"
            f"Состояние: READY (recovery_ms={rec_ms}) · ready_core={ready}/{core}",
        )

    def _stale_spot_message(self, health, ok, spot_stale, ready, core, spot_anchors):
        tickers = ", ".join(health.get("spot_stale_symbols") or spot_anchors or ())
        ticker_txt = f" ({tickers})" if tickers else ""
        title = "Система degraded" if ok is False else "Просрочка спота"
        coverage = f" · готовность CORE {ready}/{core}" if ready is not None and core is not None else ""
        causes = self._format_causes(health, include_spot_stale=False)
        cause_line = f"\nНедоступные данные: {causes}" if causes else ""
        return (
            f"⚠️ <b>Watchdog · {title}</b>\n"
            f"spot_stale={spot_stale}/{core or spot_stale}{ticker_txt}{coverage}{cause_line}"
        )

    def _spot_incident_alert(self, health, ok, spot_stale, ready, core):
        spot_anchors = health.get("spot_stale_anchors") or ()
        spot_outage = ok is False or (spot_stale > 0 and (bool(spot_anchors) or spot_stale > 10))
        if not spot_outage:
            return None
        if spot_stale > 0:
            message = self._stale_spot_message(health, ok, spot_stale, ready, core, spot_anchors)
        else:
            causes = self._format_causes(health)
            cause_line = f" · причины: {causes}" if causes else ""
            message = (
                f"⚠️ <b>Watchdog · Система degraded</b>\n"
                f"ready_core={ready}/{core}{cause_line}"
            )
        self._incident_active = True
        return "incident", message

    def _loop_lag_alert(self, health, now_ms):
        lag_p95 = health.get("loop_lag_p95_ms")
        window_end_ms = health.get("loop_lag_window_end_ms", now_ms)
        if lag_p95 is None:
            return None
        if not self._accept_lag_window(window_end_ms):
            return None
        self._lag_window_end_ms = window_end_ms
        self._lag_streak = self._lag_streak + 1 if lag_p95 > 200.0 else 0
        if self._lag_streak < 2:
            return None
        return (
            "loop_lag",
            f"⚠️ <b>Watchdog · Лаг event loop</b>\n"
            f"loop_lag_p95_ms={lag_p95:.1f} ms ({self._lag_streak} неперекрывающихся окна)",
        )

    def _accept_lag_window(self, window_end_ms):
        previous_end = self._lag_window_end_ms
        return previous_end is None or window_end_ms - previous_end >= WINDOW_SECONDS * 1000

    def _breaker_alert(self, health):
        openings = health.get("rest_circuit_breaker_openings") or {}
        tripped = []
        for venue, count in openings.items():
            prev = self._last_breaker_openings.get(venue, count)
            if count > prev:
                tripped.append(f"{venue} (+{count - prev})")
            self._last_breaker_openings[venue] = count
        if not tripped:
            return None
        return (
            "rest_breaker",
            "⚠️ <b>Watchdog · REST Circuit Breaker</b>\n"
            f"Срабатывания: {', '.join(tripped)}",
        )

    def _cooldown_elapsed(self, key, now_ms):
        prev_sent = self._last_sent_ms.get(key)
        return prev_sent is None or now_ms - prev_sent >= self.cooldown_ms

    def _due_alerts(self, candidates, now_ms):
        due = []
        for candidate in candidates:
            if candidate is None:
                continue
            key, message = candidate
            if self._cooldown_elapsed(key, now_ms):
                self._last_sent_ms[key] = now_ms
                if key == "incident":
                    self._incident_sent = True
                due.append((key, message))
        return due

    def check(self, health: dict, now_ms: int) -> list[tuple[str, str]]:
        lifecycle = health.get("lifecycle_state")
        if lifecycle is None:
            lifecycle = "READY" if health.get("ok", True) else "DEGRADED"

        if lifecycle in {"BOOTING", "WARMING_UP"}:
            alert = self._warmup_alert(health, lifecycle, now_ms)
            return [alert] if alert is not None else []

        ok = health.get("ok")
        spot_stale = health.get("spot_stale_count") or 0
        ready = health.get("ready_core_count")
        core = health.get("course_core_count")
        return self._due_alerts((
            self._recovery_alert(now_ms, ok, spot_stale, ready, core),
            self._spot_incident_alert(health, ok, spot_stale, ready, core),
            self._loop_lag_alert(health, now_ms),
            self._breaker_alert(health),
        ), now_ms)
