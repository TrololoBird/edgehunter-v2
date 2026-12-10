"""Drainable, cancellation-safe queue for SQLite mutations."""

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from time import perf_counter

logger = logging.getLogger(__name__)


class SQLiteWriter:
    def __init__(self, *, on_close=None) -> None:
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sqlite-writer")
        self._shutdown: asyncio.Task | None = None
        self._on_close = on_close
        self.pending_writes: int = 0

    async def run(self, operation, *args, report_timing=None):
        if self._shutdown is not None:
            raise RuntimeError("SQLite writer is closing")
        queued_at = perf_counter()
        self.pending_writes += 1

        def execute():
            started_at = perf_counter()
            try:
                return operation(*args)
            finally:
                self.pending_writes = max(0, self.pending_writes - 1)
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
            def _shutdown_sync() -> None:
                if self._on_close is not None:
                    try:
                        self._pool.submit(self._on_close).result()
                    except Exception:
                        logger.warning("SQLite writer cleanup callback failed", exc_info=True)
                self._pool.shutdown(wait=True)

            self._shutdown = asyncio.create_task(asyncio.to_thread(_shutdown_sync))
        await asyncio.shield(self._shutdown)
