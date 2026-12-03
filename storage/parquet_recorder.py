"""Bounded asynchronous Parquet writer for candles and timestamped flow slices."""

from __future__ import annotations

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Sequence

import polars as pl

from core.types import Candle
from snapshot.store import FlowPoint, TIMEFRAME_MS
from storage.parquet_compact import SEGMENT, legacy_ingested_ns, partition_lock, publish_parquet
from storage.parquet_schema import CANDLE_FIELDS, CANDLES, FLOW, FLOW_FIELDS, merge_rows, normalized


def _market_rows(root: Path, symbol: str, timeframe: str, start_ms: int, end_ms: int):
    if end_ms < start_ms:
        return None
    candles = timeframe != "flow"
    schema = CANDLES if candles else FLOW
    first_day = time.strftime("%Y-%m-%d", time.gmtime(start_ms / 1000))
    last_day = time.strftime("%Y-%m-%d", time.gmtime(end_ms / 1000))
    root_v2 = root / "candles" / timeframe if candles else root / "flow"

    def read_files(files):
        frames = []
        for path in sorted(files):
            frame = pl.scan_parquet(path).filter(
                (pl.col("symbol") == symbol) & pl.col("ts_ms").is_between(start_ms, end_ms)
            ).collect()
            if frame.is_empty():
                continue
            if not candles and "perp_cvd" not in frame.columns and "futures_cvd" in frame.columns:
                frame = frame.rename({"futures_cvd": "perp_cvd"})
            ingested_ns = legacy_ingested_ns(path) if "ingested_ns" not in frame.columns else 0
            frames.append(normalized(frame, schema, ingested_ns=ingested_ns))
        return frames

    def legacy_files():
        for path in (root / symbol / timeframe).glob("*.parquet"):
            if not first_day[:7] <= path.name[:7] <= last_day[:7]:
                continue
            segment = SEGMENT.fullmatch(path.name)
            if segment and (int(segment[3]) < start_ms or int(segment[2]) > end_ms):
                continue
            yield path

    try:
        frames = read_files(legacy_files())
    except FileNotFoundError:
        # A legacy compactor publishes the merged file before removing inputs.
        frames = read_files(legacy_files())
    for folder in sorted(root_v2.glob("*")):
        if not first_day <= folder.name <= last_day:
            continue
        with partition_lock(folder / "day.parquet", shared=True):
            try:
                frames.extend(read_files(folder.glob("*.parquet")))
            except FileNotFoundError:
                # An old day without a lock may have been compacted for the
                # first time between the lock lookup and the directory scan.
                with partition_lock(folder / "day.parquet", shared=True):
                    frames.extend(read_files(folder.glob("*.parquet")))
    return merge_rows(frames, candles=candles) if frames else None


def read_closed_candles(root: Path, symbol: str, timeframe: str, start_ms: int, end_ms: int) -> tuple[Candle, ...]:
    width = TIMEFRAME_MS[timeframe]
    rows = _market_rows(root, symbol, timeframe, start_ms, end_ms - width)
    if rows is None:
        return ()
    return tuple(Candle(*row) for row in rows.select("ts_ms", *CANDLE_FIELDS).iter_rows())


def read_flow(root: Path, symbol: str, start_ms: int, end_ms: int) -> tuple[FlowPoint, ...]:
    rows = _market_rows(root, symbol, "flow", start_ms, end_ms)
    return () if rows is None else tuple(FlowPoint(*row) for row in rows.select("ts_ms", *FLOW_FIELDS).iter_rows())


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
    """Batch records off-loop into UTC day partitions with hourly files."""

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
        self.watermarks: dict[tuple[str, str], int] = {}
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
            for record in batch:
                key = (record.symbol, record.timeframe)
                self.watermarks[key] = max(record.ts_ms, self.watermarks.get(key, -1))
            self.last_write_ms = time.time_ns() // 1_000_000

    def _write_sync(self, batch: list[ParquetRecord]) -> None:
        groups: dict[Path, list[ParquetRecord]] = {}
        ingested_ns = time.time_ns()
        for record in batch:
            if record.timeframe not in TIMEFRAME_MS and record.timeframe != "flow":
                raise ValueError(f"Unknown archive timeframe: {record.timeframe}")
            stamp = time.gmtime(record.ts_ms / 1000)
            date = time.strftime("%Y-%m-%d", stamp)
            folder = (self.root / "flow" if record.timeframe == "flow"
                      else self.root / "candles" / record.timeframe) / date
            path = folder / f"{stamp.tm_hour:02d}.parquet"
            groups.setdefault(path, []).append(record)
        for path, recs in groups.items():
            path.parent.mkdir(parents=True, exist_ok=True)
            candles = recs[0].timeframe != "flow"
            schema = CANDLES if candles else FLOW
            if candles:
                cols = {
                    "symbol": [r.symbol for r in recs],
                    "timeframe": [r.timeframe for r in recs],
                    "ts_ms": [r.ts_ms for r in recs],
                    "open": [r.open for r in recs],
                    "high": [r.high for r in recs],
                    "low": [r.low for r in recs],
                    "close": [r.close for r in recs],
                    "volume": [r.volume for r in recs],
                    "quote_volume": [r.quote_volume for r in recs],
                    "taker_buy_quote": [r.taker_buy_quote for r in recs],
                    "ingested_ns": [ingested_ns] * len(recs),
                }
            else:
                cols = {
                    "symbol": [r.symbol for r in recs],
                    "ts_ms": [r.ts_ms for r in recs],
                    "spot_cvd": [r.spot_cvd for r in recs],
                    "perp_cvd": [r.futures_cvd for r in recs],
                    "oi_usd": [r.oi_usd for r in recs],
                    "ingested_ns": [ingested_ns] * len(recs),
                }
            incoming = pl.DataFrame(cols, schema=schema)
            base = path.with_name("day.parquet")
            with partition_lock(base):
                destination = base if base.exists() else path
                prior = [pl.read_parquet(destination)] if destination.exists() else []
                publish_parquet(merge_rows([*prior, incoming], candles=candles), destination)

    @staticmethod
    def read(path: str | Path) -> pl.DataFrame:
        return pl.read_parquet(path)
