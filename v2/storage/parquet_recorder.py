"""Bounded asynchronous Parquet writer for candles and timestamped flow slices."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import os
import re
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Optional, Sequence

import polars as pl

from v2.core.types import Candle
from v2.snapshot.store import FlowPoint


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

    def __init__(self, root: str | Path = "data/parquet", *, batch_size: int = 1000, queue_size: int = 20_000) -> None:
        if batch_size < 1 or queue_size < batch_size:
            raise ValueError("Некорректные лимиты Parquet очереди")
        self.root = Path(root)
        self.batch_size = batch_size
        self.queue: asyncio.Queue[Optional[ParquetRecord]] = asyncio.Queue(queue_size)
        self._worker: Optional[asyncio.Task[None]] = None
        self._write_lock = asyncio.Lock()
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="v2-parquet")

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
        await self.queue.put(record)

    async def flush(self) -> None:
        await self.queue.join()

    async def close(self) -> None:
        if self._worker is None:
            self._pool.shutdown(wait=False, cancel_futures=True)
            return
        try:
            await self.queue.join()
            await self.queue.put(None)
            await asyncio.wait_for(self._worker, timeout=2.0)
        finally:
            if self._worker is not None and not self._worker.done():
                self._worker.cancel()
            self._worker = None
            self._pool.shutdown(wait=False, cancel_futures=True)

    async def _run(self) -> None:
        while True:
            first = await self.queue.get()
            if first is None:
                self.queue.task_done()
                return
            batch = [first]
            while len(batch) < self.batch_size:
                try:
                    item = self.queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                if item is None:
                    self.queue.task_done()
                    await self._write(batch)
                    for _ in batch:
                        self.queue.task_done()
                    return
                batch.append(item)
            try:
                await self._write(batch)
            finally:
                for _ in batch:
                    self.queue.task_done()

    async def _write(self, batch: list[ParquetRecord]) -> None:
        async with self._write_lock:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(self._pool, self._write_sync, batch)

    def _write_sync(self, batch: list[ParquetRecord]) -> None:
        groups: dict[Path, list[dict[str, Any]]] = {}
        for record in batch:
            month = time.strftime("%Y-%m", time.gmtime(record.ts_ms / 1000))
            symbol = re.sub(r"[^A-Za-z0-9_.-]", "_", record.symbol)
            timeframe = re.sub(r"[^A-Za-z0-9_.-]", "_", record.timeframe)
            folder = self.root / symbol / timeframe
            path = folder / f"{month}.parquet"
            groups.setdefault(path, []).append(asdict(record))
        for legacy_path, rows in groups.items():
            folder = legacy_path.parent
            folder.mkdir(parents=True, exist_ok=True)
            incoming = pl.DataFrame(rows)
            incoming = incoming.unique(subset=["symbol", "timeframe", "ts_ms"], keep="last").sort("ts_ms")
            # Preserve legacy monthly data and append immutable timestamped segments.
            # Read only the timestamp column from the legacy partition to avoid
            # rewriting the full history on every service restart.
            max_ts = -1
            if legacy_path.exists():
                old_ts = pl.read_parquet(legacy_path, columns=["ts_ms"])
                if old_ts.height:
                    max_ts = int(old_ts.select(pl.col("ts_ms").max()).item())
            segment_paths = list(folder.glob(f"{legacy_path.stem}-*.parquet"))
            for segment in segment_paths:
                match = re.search(r"-(\d+)-(\d+)\.parquet$", segment.name)
                if match:
                    max_ts = max(max_ts, int(match.group(2)))
            incoming = incoming.filter(pl.col("ts_ms") > max_ts)
            if incoming.is_empty():
                continue
            first_ts = int(incoming["ts_ms"].min())
            last_ts = int(incoming["ts_ms"].max())
            path = folder / f"{legacy_path.stem}-{first_ts}-{last_ts}.parquet"
            if path.exists():
                continue
            temp = path.with_name(f".{path.stem}.{os.getpid()}.{time.time_ns()}.tmp.parquet")
            incoming.write_parquet(temp, compression="zstd")
            temp.replace(path)

    @staticmethod
    def read(path: str | Path) -> pl.DataFrame:
        return pl.read_parquet(path)
