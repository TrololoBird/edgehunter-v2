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
            connection.execute("BEGIN IMMEDIATE")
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
                connection.execute("BEGIN IMMEDIATE")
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
        with self._connection() as connection:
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

    async def add_manual_bot(
        self, *, symbol: str, bot_type: str, side: str, now_ms: int,
        exchange: str = "BingX", grid_lower: Optional[float] = None,
        grid_upper: Optional[float] = None, dca_entry: Optional[float] = None,
    ) -> int:
        bot_type = bot_type.upper()
        side = side.upper()
        if bot_type not in {"GRID", "DCA"} or side not in {"LONG", "SHORT", "NEUTRAL"}:
            raise ValueError("Недопустимый bot_type или side")
        if bot_type == "GRID" and (grid_lower is None or grid_upper is None or grid_lower >= grid_upper):
            raise ValueError("Для GRID требуются grid_lower < grid_upper")
        if bot_type == "DCA" and dca_entry is None:
            raise ValueError("Для DCA требуется dca_entry")
        return await self._run_write(
            self._add_manual_bot_sync, symbol, bot_type, side, now_ms, exchange,
            grid_lower, grid_upper, dca_entry,
        )

    def _add_manual_bot_sync(
        self, symbol: str, bot_type: str, side: str, now_ms: int, exchange: str,
        grid_lower: Optional[float], grid_upper: Optional[float], dca_entry: Optional[float],
    ) -> int:
        with self._connection() as connection:
            cursor = connection.execute(
                """INSERT INTO active_manual_bots (
                    symbol,exchange,bot_type,side,grid_lower,grid_upper,dca_entry,active,
                    created_at_ms,updated_at_ms
                ) VALUES (?,?,?,?,?,?,?,1,?,?)""",
                (symbol, exchange, bot_type, side, grid_lower, grid_upper, dca_entry, now_ms, now_ms),
            )
            return int(cursor.lastrowid)

    async def update_manual_bot(self, bot_id: int, **changes: Any) -> None:
        allowed = {"symbol", "exchange", "bot_type", "side", "grid_lower", "grid_upper",
                   "dca_entry", "active", "updated_at_ms"}
        if not changes or set(changes) - allowed:
            raise ValueError("Недопустимые поля обновления manual bot")
        if "bot_type" in changes and changes["bot_type"] not in {"GRID", "DCA"}:
            raise ValueError("Недопустимый bot_type")
        if "side" in changes and changes["side"] not in {"LONG", "SHORT", "NEUTRAL"}:
            raise ValueError("Недопустимый side")
        await self._run_write(self._update_manual_bot_sync, bot_id, changes)

    def _update_manual_bot_sync(self, bot_id: int, changes: dict[str, Any]) -> None:
        assignments = ",".join(f"{name}=?" for name in changes)
        with self._connection() as connection:
            cursor = connection.execute(
                f"UPDATE active_manual_bots SET {assignments} WHERE bot_id=?",
                (*changes.values(), bot_id),
            )
            if cursor.rowcount != 1:
                raise KeyError(f"manual bot {bot_id} не найден")

    async def delete_manual_bot(self, bot_id: int) -> None:
        await self._run_write(self._delete_manual_bot_sync, bot_id)

    def _delete_manual_bot_sync(self, bot_id: int) -> None:
        with self._connection() as connection:
            connection.execute("DELETE FROM active_manual_bots WHERE bot_id=?", (bot_id,))

    async def list_active_manual_bots(self) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._list_active_manual_bots_sync)

    def _list_active_manual_bots_sync(self) -> list[dict[str, Any]]:
        with self._connection() as connection:
            return [dict(row) for row in connection.execute(
                "SELECT * FROM active_manual_bots WHERE active=1 ORDER BY bot_id"
            )]

    async def list_manual_bots(self) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._list_manual_bots_sync)

    def _list_manual_bots_sync(self) -> list[dict[str, Any]]:
        with self._connection() as connection:
            return [dict(row) for row in connection.execute(
                "SELECT * FROM active_manual_bots ORDER BY bot_id"
            )]

    async def get_manual_bot(self, bot_id: int) -> Optional[dict[str, Any]]:
        return await asyncio.to_thread(self._get_manual_bot_sync, bot_id)

    def _get_manual_bot_sync(self, bot_id: int) -> Optional[dict[str, Any]]:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM active_manual_bots WHERE bot_id=?", (bot_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    async def register_manual_bot_alert(
        self, bot_id: int, alert_code: str, *, now_ms: int, cooldown_ms: int
    ) -> bool:
        return await self._run_write(
            self._register_manual_bot_alert_sync, bot_id, alert_code, now_ms, cooldown_ms,
        )

    def _register_manual_bot_alert_sync(
        self, bot_id: int, alert_code: str, now_ms: int, cooldown_ms: int
    ) -> bool:
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            bot = connection.execute(
                "SELECT 1 FROM active_manual_bots WHERE bot_id=? AND active=1", (bot_id,),
            ).fetchone()
            if bot is None:
                return False
            previous = connection.execute(
                "SELECT last_alert_at_ms FROM active_manual_bot_alerts WHERE bot_id=? AND alert_code=?",
                (bot_id, alert_code),
            ).fetchone()
            if previous is not None and now_ms - int(previous[0]) < cooldown_ms:
                return False
            connection.execute(
                """INSERT INTO active_manual_bot_alerts(bot_id,alert_code,last_alert_at_ms)
                   VALUES(?,?,?) ON CONFLICT(bot_id,alert_code) DO UPDATE
                   SET last_alert_at_ms=excluded.last_alert_at_ms""",
                (bot_id, alert_code, now_ms),
            )
            connection.execute(
                "UPDATE active_manual_bots SET last_alert_code=?,last_alert_at_ms=? WHERE bot_id=?",
                (alert_code, now_ms, bot_id),
            )
            return True

    async def release_manual_bot_alert(self, bot_id: int, alert_code: str, *, now_ms: int) -> None:
        await self._run_write(self._release_manual_bot_alert_sync, bot_id, alert_code, now_ms)

    def _release_manual_bot_alert_sync(self, bot_id: int, alert_code: str, now_ms: int) -> None:
        with self._connection() as connection:
            connection.execute(
                "DELETE FROM active_manual_bot_alerts WHERE bot_id=? AND alert_code=? AND last_alert_at_ms=?",
                (bot_id, alert_code, now_ms),
            )
            previous = connection.execute(
                "SELECT alert_code,last_alert_at_ms FROM active_manual_bot_alerts "
                "WHERE bot_id=? ORDER BY last_alert_at_ms DESC LIMIT 1", (bot_id,),
            ).fetchone()
            connection.execute(
                "UPDATE active_manual_bots SET last_alert_code=?,last_alert_at_ms=? "
                "WHERE bot_id=? AND last_alert_code=? AND last_alert_at_ms=?",
                (previous["alert_code"] if previous else None,
                 previous["last_alert_at_ms"] if previous else None,
                 bot_id, alert_code, now_ms),
            )
