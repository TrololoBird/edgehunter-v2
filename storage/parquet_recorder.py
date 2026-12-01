"""Bounded asynchronous Parquet writer for candles and timestamped flow slices."""

from __future__ import annotations

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
import re
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Optional, Sequence

import polars as pl

from core.types import Candle
from snapshot.store import FlowPoint, TIMEFRAME_MS
from storage.parquet_compact import ROW_KEY, SEGMENT, partition_lock, partition_segments, publish_parquet


def read_closed_candles(root: Path, symbol: str, timeframe: str, start_ms: int, end_ms: int) -> tuple[Candle, ...]:
    width = TIMEFRAME_MS[timeframe]
    first_month = time.strftime("%Y-%m", time.gmtime(start_ms / 1000))
    last_month = time.strftime("%Y-%m", time.gmtime(end_ms / 1000))
    folder = root / symbol / timeframe
    for attempt in range(2):
        files = []
        for path in sorted(folder.glob("*.parquet"), key=lambda path: (path.name[:7], len(path.stem) != 7, path.name)):
            if not first_month <= path.name[:7] <= last_month:
                continue
            segment = SEGMENT.fullmatch(path.name)
            if segment and (int(segment[3]) < start_ms or int(segment[2]) > end_ms - width):
                continue
            files.append(path)
        if not files:
            return ()
        try:
            frame = (
                pl.scan_parquet(files, missing_columns="insert")
                .filter(pl.col("ts_ms").is_between(start_ms, end_ms - width))
                .select("ts_ms", "open", "high", "low", "close", "volume", "quote_volume", "taker_buy_quote")
                .unique(subset=["ts_ms"], keep="last").sort("ts_ms").collect()
            )
        except FileNotFoundError:
            if attempt == 0:
                continue
            raise
        candles = []
        for row in frame.iter_rows():
            try:
                candles.append(Candle(*row))
            except (TypeError, ValueError):
                continue
        return tuple(candles)
    return ()


@dataclass(frozen=True, slots=True)
class ParquetRecord:
    symbol: str
    timeframe: str
    ts_ms: int
    open: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    close: Optional[float] = None
    volume: Optional[float] = None
    quote_volume: Optional[float] = None
    taker_buy_quote: Optional[float] = None
    spot_cvd: Optional[float] = None
    futures_cvd: Optional[float] = None
    oi_usd: Optional[float] = None


class ParquetRecorder:
    """Batch records off-loop into monthly zstd Parquet partitions."""

    def __init__(self, root: str | Path = "data/parquet", *, batch_size: int = 1000, queue_size: int = 20_000,
                 flush_interval: float = 30.0) -> None:
        if batch_size < 1 or queue_size < batch_size or flush_interval <= 0:
            raise ValueError("Некорректные лимиты Parquet очереди")
        self.root = Path(root)
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.queue: asyncio.Queue[ParquetRecord | asyncio.Future[None] | None] = asyncio.Queue(queue_size)
        self._worker: Optional[asyncio.Task[None]] = None
        self._write_lock = asyncio.Lock()
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="v2-parquet")
        self.last_write_ms: int | None = None
        self.write_failures = 0
        self.retrying = False

    def status(self) -> dict:
        return {"worker_running": self._worker is not None and not self._worker.done(),
                "queue_depth": self.queue.qsize(), "last_write_ms": self.last_write_ms,
                "write_failures": self.write_failures, "retrying": self.retrying}

    async def start(self) -> None:
        if self._worker is None:
            self._worker = asyncio.create_task(self._run())

    async def record_candle(self, symbol: str, timeframe: str, candle: Candle) -> None:
        await self.record(ParquetRecord(symbol, timeframe, candle.ts_ms, candle.open, candle.high,
                                        candle.low, candle.close, candle.volume,
                                        candle.quote_volume, candle.taker_buy_quote))

    async def record_flow(self, symbol: str, point: FlowPoint) -> None:
        await self.record(ParquetRecord(symbol, "flow", point.ts_ms,
                                        spot_cvd=point.spot_cvd,
                                        futures_cvd=point.futures_cvd,
                                        oi_usd=point.oi_usd))

    async def record_candles(self, symbol: str, timeframe: str, candles: Sequence[Candle]) -> None:
        records = [
            ParquetRecord(symbol, timeframe, candle.ts_ms, candle.open, candle.high, candle.low,
                          candle.close, candle.volume, candle.quote_volume, candle.taker_buy_quote)
            for candle in candles
        ]
        await self.record_batch(records)

    async def record_flow_points(self, symbol: str, points: Sequence[FlowPoint]) -> None:
        await self.record_batch([
            ParquetRecord(symbol, "flow", point.ts_ms, spot_cvd=point.spot_cvd,
                          futures_cvd=point.futures_cvd, oi_usd=point.oi_usd)
            for point in points
        ])

    async def record_batch(self, records: Sequence[ParquetRecord]) -> None:
        if records:
            await self._write(list(records))

    async def record(self, record: ParquetRecord) -> None:
        if self._worker is None:
            await self.start()
        await self._enqueue(record)

    async def _enqueue(self, item: ParquetRecord | asyncio.Future[None] | None) -> None:
        worker = self._worker
        assert worker is not None
        if worker.done():
            await worker
            raise RuntimeError("Parquet writer stopped")
        try:
            self.queue.put_nowait(item)
        except asyncio.QueueFull:
            put = asyncio.create_task(self.queue.put(item))
            try:
                await asyncio.wait((worker, put), return_when=asyncio.FIRST_COMPLETED)
                if worker.done():
                    await worker
                    raise RuntimeError("Parquet writer stopped")
                await put
            finally:
                if not put.done():
                    put.cancel()
                    await asyncio.gather(put, return_exceptions=True)

    async def flush(self) -> None:
        if self._worker is not None:
            marker = asyncio.get_running_loop().create_future()
            await self._enqueue(marker)
            done, _ = await asyncio.wait((marker, self._worker), return_when=asyncio.FIRST_COMPLETED)
            if self._worker in done:
                await self._worker
            await marker

    async def close(self) -> None:
        try:
            if self._worker is not None:
                await self.flush()
                await self.queue.put(None)
                await self._worker
        finally:
            if self._worker is not None and not self._worker.done():
                self._worker.cancel()
            self._worker = None
            self._pool.shutdown(wait=False, cancel_futures=True)

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        batch: list[ParquetRecord] = []
        deadline = 0.0
        while True:
            timed_out = False
            try:
                if batch:
                    remaining = deadline - loop.time()
                    if remaining <= 0:
                        raise asyncio.TimeoutError
                    item = await asyncio.wait_for(self.queue.get(), remaining)
                else:
                    item = await self.queue.get()
            except asyncio.TimeoutError:
                item = None
                timed_out = True
            if isinstance(item, ParquetRecord):
                if not batch:
                    deadline = loop.time() + self.flush_interval
                batch.append(item)
                if len(batch) < self.batch_size:
                    continue
            if batch:
                delay = 1
                while True:
                    try:
                        await self._write(batch)
                    except Exception as exc:
                        self.write_failures += 1
                        self.retrying = True
                        logging.getLogger(__name__).error("Parquet write failed, retry in %ss: %s", delay, exc)
                        await asyncio.sleep(delay)
                        delay = min(60, delay * 2)
                    else:
                        self.retrying = False
                        break
                for _ in batch:
                    self.queue.task_done()
                batch = []
            if timed_out or isinstance(item, ParquetRecord):
                continue
            self.queue.task_done()
            if item is None:
                return
            if not item.done():
                item.set_result(None)

    async def _write(self, batch: list[ParquetRecord]) -> None:
        async with self._write_lock:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(self._pool, self._write_sync, batch)
            self.last_write_ms = time.time_ns() // 1_000_000

    def _write_sync(self, batch: list[ParquetRecord]) -> None:
        groups: dict[Path, list[dict[str, Any]]] = {}
        for record in batch:
            month = time.strftime("%Y-%m", time.gmtime(record.ts_ms / 1000))
            symbol = re.sub(r"[^A-Za-z0-9_.-]", "_", record.symbol)
            timeframe = re.sub(r"[^A-Za-z0-9_.-]", "_", record.timeframe)
            folder = self.root / symbol / timeframe
            path = folder / f"{month}.parquet"
            groups.setdefault(path, []).append(asdict(record))
        for base, rows in groups.items():
            base.parent.mkdir(parents=True, exist_ok=True)
            incoming = pl.DataFrame(
                rows, schema_overrides={key: pl.Float64 for key in rows[0] if key not in ROW_KEY},
            ).unique(subset=ROW_KEY, keep="last").sort(ROW_KEY)
            first, last = int(incoming["ts_ms"].min()), int(incoming["ts_ms"].max())
            with partition_lock(base):
                segments = partition_segments(base)
                overlapping = [path for path, lo, hi in segments if lo <= last and first <= hi]
                if base.exists():
                    overlapping.insert(0, base)
                if overlapping:
                    existing = (
                        pl.scan_parquet(overlapping).filter(pl.col("ts_ms").is_between(first, last))
                        .select(ROW_KEY).collect().unique()
                    )
                    incoming = incoming.join(existing, on=ROW_KEY, how="anti")
                if incoming.is_empty():
                    continue
                lo, hi = int(incoming["ts_ms"].min()), int(incoming["ts_ms"].max())
                path = base.with_name(f"{base.stem}-{lo}-{hi}-{time.time_ns()}.parquet")
                publish_parquet(incoming, path)

    @staticmethod
    def read(path: str | Path) -> pl.DataFrame:
        return pl.read_parquet(path)
