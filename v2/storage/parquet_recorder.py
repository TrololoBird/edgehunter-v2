"""Bounded asynchronous Parquet writer for candles and timestamped flow slices."""

from __future__ import annotations

import asyncio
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
            return
        await self.queue.join()
        await self.queue.put(None)
        await self._worker
        self._worker = None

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
            await asyncio.to_thread(self._write_sync, batch)

    def _write_sync(self, batch: list[ParquetRecord]) -> None:
        groups: dict[Path, list[dict[str, Any]]] = {}
        for record in batch:
            month = time.strftime("%Y-%m", time.gmtime(record.ts_ms / 1000))
            symbol = re.sub(r"[^A-Za-z0-9_.-]", "_", record.symbol)
            timeframe = re.sub(r"[^A-Za-z0-9_.-]", "_", record.timeframe)
            path = self.root / symbol / timeframe / f"{month}.parquet"
            groups.setdefault(path, []).append(asdict(record))
        for path, rows in groups.items():
            path.parent.mkdir(parents=True, exist_ok=True)
            incoming = pl.DataFrame(rows)
            if path.exists():
                old = pl.read_parquet(path)
                incoming = pl.concat((old, incoming), how="diagonal_relaxed")
            incoming = incoming.unique(subset=["symbol", "timeframe", "ts_ms"], keep="last").sort("ts_ms")
            temp = path.with_name(f".{path.stem}.{os.getpid()}.{time.time_ns()}.tmp.parquet")
            incoming.write_parquet(temp, compression="zstd")
            temp.replace(path)

    @staticmethod
    def read(path: str | Path) -> pl.DataFrame:
        return pl.read_parquet(path)
