import asyncio

from storage.sqlite_repo import SQLiteRepo


def test_pump_observation_schema_is_idempotent(tmp_path):
    async def exercise():
        repo = SQLiteRepo(tmp_path / "observations.db")
        try:
            await repo.initialize()
            await repo.initialize()
            with repo._connection() as db:
                columns = {row["name"] for row in db.execute("PRAGMA table_info(pump_dump_signals)")}
            assert {"oi_adv_available", "observation_kind", "is_trade_entry"} <= columns
        finally:
            await repo.close()

    asyncio.run(exercise())
