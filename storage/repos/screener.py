"""SQLite screener repository operations."""

import asyncio
import sqlite3
from typing import Any, Optional
from storage.repos.json_values import _json_value



class ScreenerRepository:
    async def latest_screener_update_ms(self) -> int | None:
        rows = await asyncio.to_thread(self._read_rows, """
            SELECT COALESCE((SELECT CAST(value AS INTEGER) FROM service_state WHERE key='grid_scan_completed_ms'),
                            MAX(updated_at_ms)) FROM screener_grid_dca_latest
        """)
        return rows[0][0]

    async def save_screener_cycle(
        self, rows: list[dict[str, Any]], *, now_ms: int, history_hours: int, interval_minutes: int = 20
    ) -> None:
        """Atomically append history and replace latest snapshots in one short txn."""
        await self._run_write(self._save_screener_cycle_sync, rows, now_ms, history_hours, interval_minutes)

    def _save_screener_cycle_sync(
        self, rows: list[dict[str, Any]], now_ms: int, history_hours: int, interval_minutes: int = 20
    ) -> None:
        history_limit = now_ms - history_hours * 60 * 60 * 1000
        with self._connection() as connection:
            prev_row = connection.execute(
                "SELECT CAST(value AS INTEGER) FROM service_state WHERE key='grid_scan_completed_ms'",
            ).fetchone()
            if prev_row is not None and prev_row[0] is not None and int(prev_row[0]) > now_ms:
                return
            connection.execute("""
                INSERT INTO service_state(key,value) VALUES ('grid_scan_completed_ms',?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value
            """, (str(now_ms),))
            connection.execute("DELETE FROM screener_grid_dca_latest")
            for row in rows:
                values = self._latest_values(row)
                history_values = (
                    row["symbol"], int(row["as_of_ms"]), row["classification"],
                    values[3], values[4], values[5], values[6], values[7], values[8],
                )
                connection.execute(
                    """INSERT INTO screener_grid_dca_history (
                        symbol,as_of_ms,classification,direction,warning_flags_json,reject_reasons_json,
                        metrics_json,grid_preset_json,dca_preset_json
                    ) VALUES (?,?,?,?,?,?,?,?,?)""", history_values,
                )
                hours = self._hours_in_regime_sync(
                    connection, str(row["symbol"]), str(row["classification"]),
                    now_ms, history_limit, interval_minutes,
                )
                latest_values = (*values[:9], hours, values[10])
                connection.execute(
                    """INSERT INTO screener_grid_dca_latest (
                        symbol,as_of_ms,classification,direction,warning_flags_json,reject_reasons_json,
                        metrics_json,grid_preset_json,dca_preset_json,hours_in_regime,updated_at_ms
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(symbol) DO UPDATE SET
                        as_of_ms=excluded.as_of_ms,classification=excluded.classification,
                        direction=excluded.direction,
                        warning_flags_json=excluded.warning_flags_json,
                        reject_reasons_json=excluded.reject_reasons_json,metrics_json=excluded.metrics_json,
                        grid_preset_json=excluded.grid_preset_json,dca_preset_json=excluded.dca_preset_json,
                        hours_in_regime=excluded.hours_in_regime,updated_at_ms=excluded.updated_at_ms""",
                    latest_values,
                )

    @staticmethod
    def _latest_values(row: dict[str, Any]) -> tuple[Any, ...]:
        return (
            row["symbol"], int(row["as_of_ms"]), row["classification"],
            row.get("direction"),
            _json_value(row.get("warning_flags", row.get("warning_flags_json", [])), "[]"),
            _json_value(row.get("reject_reasons", row.get("reject_reasons_json", [])), "[]"),
            _json_value(row.get("metrics", row.get("metrics_json", {})), "{}"),
            _json_value(row.get("grid_preset", row.get("grid_preset_json")), None),
            _json_value(row.get("dca_preset", row.get("dca_preset_json")), None),
            row.get("hours_in_regime"), int(row.get("updated_at_ms", row["as_of_ms"])),
        )

    async def prune_screener_history(
        self, *, now_ms: int, history_hours: int = 72, batch_size: int = 1000
    ) -> int:
        if history_hours < 1 or batch_size < 1:
            raise ValueError("history_hours и batch_size должны быть положительными")
        return await self._run_write(
            self._prune_screener_history_sync, now_ms, history_hours, batch_size,
        )

    def _prune_screener_history_sync(self, now_ms: int, history_hours: int, batch_size: int) -> int:
        cutoff = now_ms - history_hours * 60 * 60 * 1000
        deleted = 0
        while True:
            with self._connection() as connection:
                cursor = connection.execute(
                    """DELETE FROM screener_grid_dca_history WHERE id IN (
                        SELECT id FROM screener_grid_dca_history WHERE as_of_ms < ?
                        ORDER BY as_of_ms LIMIT ?
                    )""", (cutoff, batch_size),
                )
                count = cursor.rowcount
            deleted += count
            if count < batch_size:
                return deleted

    async def hours_in_regime(
        self, symbol: str, classification: str, *, now_ms: int, history_hours: int = 72
    ) -> Optional[float]:
        cutoff = now_ms - history_hours * 60 * 60 * 1000
        return await asyncio.to_thread(
            self._hours_in_regime_read_sync, symbol, classification, now_ms, cutoff,
        )

    def _hours_in_regime_read_sync(
        self, symbol: str, classification: str, now_ms: int, cutoff_ms: int
    ) -> Optional[float]:
        with self._read_connection() as connection:
            return self._hours_in_regime_sync(connection, symbol, classification, now_ms, cutoff_ms)

    @staticmethod
    def _hours_in_regime_sync(
        connection: sqlite3.Connection, symbol: str, classification: str,
        now_ms: int, cutoff_ms: int, interval_minutes: int = 20,
    ) -> Optional[float]:
        rows = connection.execute(
            """SELECT as_of_ms,classification FROM screener_grid_dca_history
               WHERE symbol=? AND as_of_ms>=? ORDER BY as_of_ms DESC""",
            (symbol, cutoff_ms),
        ).fetchall()
        if not rows:
            return None
        if rows[0]["classification"] != classification:
            return 0.0
        earliest = int(rows[0]["as_of_ms"])
        max_gap = 2 * interval_minutes * 60_000
        if now_ms - earliest > max_gap:
            return 0.0
        for row in rows[1:]:
            previous = int(row["as_of_ms"])
            if row["classification"] != classification or earliest - previous > max_gap:
                break
            earliest = previous
        return max(0.0, (now_ms - earliest) / 3_600_000)
