"""Drainable, cancellation-safe queue for SQLite mutations."""

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from time import perf_counter

logger = logging.getLogger(__name__)


class SQLiteWriter:
    def __init__(self) -> None:
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sqlite-writer")
        self._shutdown: asyncio.Task | None = None

    async def run(self, operation, *args, report_timing=None):
        if self._shutdown is not None:
            raise RuntimeError("SQLite writer is closing")
        queued_at = perf_counter()

        def execute():
            started_at = perf_counter()
            try:
                return operation(*args)
            finally:
                if report_timing is not None:
                    report_timing((started_at - queued_at) * 1000, (perf_counter() - started_at) * 1000)

        future = asyncio.get_running_loop().run_in_executor(self._pool, execute)
        try:
            return await asyncio.shield(future)
        except asyncio.CancelledError:
            future.add_done_callback(self._report_detached_failure)
            raise

    @staticmethod
    def _report_detached_failure(future: asyncio.Future) -> None:
        if not future.cancelled() and (error := future.exception()) is not None:
            logger.error("SQLite write failed after caller cancellation", exc_info=error)

    async def close(self) -> None:
        if self._shutdown is None:
            self._shutdown = asyncio.create_task(asyncio.to_thread(self._pool.shutdown))
        await asyncio.shield(self._shutdown)
