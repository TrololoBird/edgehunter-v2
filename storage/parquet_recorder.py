"""Bounded asynchronous Parquet writer for candles and timestamped flow slices."""

from __future__ import annotations

import asyncio
import logging
import math
import threading
from concurrent.futures import ThreadPoolExecutor
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Sequence

import polars as pl

from core.types import Candle
from snapshot.store import FlowPoint, TIMEFRAME_MS
from storage.parquet_compact import SEGMENT, CompactionResult, compact, legacy_ingested_ns, partition_lock, publish_parquet
from storage.parquet_schema import CANDLE_FIELDS, CANDLES, FLOW, FLOW_FIELDS, FLOW_INGESTION_FIELDS, merge_rows, normalized, valid_flow

logger = logging.getLogger(__name__)
_scan_fallbacks = 0
_DAY_FILE = "day.parquet"
_PARQUET_FILES = "*.parquet"


def _try_batch_market_files(paths, predicate, schema):
    global _scan_fallbacks
    reason = "different physical schemas or missing ingested_ns"
    try:
        # Validate physical schemas in one batch scan, without opening every footer twice.
        scan = pl.scan_parquet(paths, missing_columns="raise", extra_columns="raise")
        if "ingested_ns" in scan.collect_schema():
            frame = scan.filter(predicate).collect()
            return [] if frame.is_empty() else [normalized(frame, schema)]
    except pl.exceptions.PolarsError as exc:
        reason = type(exc).__name__
    _scan_fallbacks += 1
    logger.debug("Parquet per-segment scan fallback #%d (%s): %d files", _scan_fallbacks, reason, len(paths))
    return None


def _read_market_files(files, predicate, schema):
    paths = sorted(files)
    if len(paths) > 1 and all(p.name == _DAY_FILE or p.name.startswith("stage-") for p in paths):
        frames = _try_batch_market_files(paths, predicate, schema)
        if frames is not None:
            return frames
    frames = []
    for path in paths:
        frame = (
            pl.scan_parquet(path)
            .filter(predicate)
            .collect()
        )
        if frame.is_empty():
            continue
        ingested_ns = legacy_ingested_ns(path) if "ingested_ns" not in frame.columns else 0
        frames.append(normalized(frame, schema, ingested_ns=ingested_ns))
    return frames


def _legacy_market_files(root, symbols, timeframe, first_day, last_day, start_ms, end_ms):
    for name in symbols:
        for path in (root / name / timeframe).glob(_PARQUET_FILES):
            if not first_day[:7] <= path.name[:7] <= last_day[:7]:
                continue
            segment = SEGMENT.fullmatch(path.name)
            if segment and (int(segment[3]) < start_ms or int(segment[2]) > end_ms):
                continue
            yield path


def _read_partitioned_market_files(root_v2, first_day, last_day, predicate, schema):
    today_utc = time.strftime("%Y-%m-%d", time.gmtime())
    frames = []
    closed_days: list[Path] = []
    for folder in sorted(root_v2.glob("*")):
        if not first_day <= folder.name <= last_day:
            continue
        day_file = folder / _DAY_FILE
        if folder.name < today_utc and day_file.exists() and not any(p.name != _DAY_FILE for p in folder.glob(_PARQUET_FILES)):
            closed_days.append(day_file)
            continue
        with partition_lock(day_file, shared=True):
            try:
                frames.extend(_read_market_files(folder.glob(_PARQUET_FILES), predicate, schema))
            except FileNotFoundError:
                with partition_lock(day_file, shared=True):
                    frames.extend(_read_market_files(folder.glob(_PARQUET_FILES), predicate, schema))
    if closed_days:
        try:
            frames.extend(_read_market_files(closed_days, predicate, schema))
        except FileNotFoundError:
            frames.extend(_read_market_files([p for p in closed_days if p.exists()], predicate, schema))
    return frames


def _market_rows(root: Path, symbol: str | Sequence[str], timeframe: str, start_ms: int, end_ms: int, *,
                 raw_flow: bool = False):
    if end_ms < start_ms:
        return None
    symbols = (symbol,) if isinstance(symbol, str) else tuple(dict.fromkeys(symbol))
    if not symbols:
        return None
    symbol_filter = pl.col("symbol") == symbols[0] if len(symbols) == 1 else pl.col("symbol").is_in(symbols)
    predicate = symbol_filter & pl.col("ts_ms").is_between(start_ms, end_ms)
    candles = timeframe != "flow"
    schema = CANDLES if candles else FLOW
    first_day = time.strftime("%Y-%m-%d", time.gmtime(start_ms / 1000))
    last_day = time.strftime("%Y-%m-%d", time.gmtime(end_ms / 1000))
    root_v2 = root / "candles" / timeframe if candles else root / "flow"

    def read_legacy():
        paths = _legacy_market_files(root, symbols, timeframe, first_day, last_day, start_ms, end_ms)
        return _read_market_files(paths, predicate, schema)

    try:
        frames = read_legacy()
    except FileNotFoundError:
        # A legacy compactor publishes the merged file before removing inputs.
        frames = read_legacy()
    frames.extend(_read_partitioned_market_files(root_v2, first_day, last_day, predicate, schema))
    if not frames:
        return None
    if raw_flow and not candles:
        return pl.concat(frames)
    return merge_rows(frames, candles=candles)


def read_closed_candles(root: Path, symbol: str, timeframe: str, start_ms: int, end_ms: int) -> tuple[Candle, ...]:
    width = TIMEFRAME_MS[timeframe]
    rows = _market_rows(root, symbol, timeframe, start_ms, end_ms - width)
    if rows is None:
        return ()
    return tuple(Candle(*row) for row in rows.select("ts_ms", *CANDLE_FIELDS).iter_rows())


def read_flow(root: Path, symbol: str, start_ms: int, end_ms: int) -> tuple[FlowPoint, ...]:
    rows = _market_rows(root, symbol, "flow", start_ms, end_ms)
    return () if rows is None else tuple(FlowPoint(*row) for row in rows.select("ts_ms", *FLOW_FIELDS).iter_rows())


def read_closed_candles_many(
    root: Path, symbols: Sequence[str], timeframe: str, start_ms: int, end_ms: int,
) -> dict[str, list[Candle]]:
    rows = _market_rows(root, symbols, timeframe, start_ms, end_ms - TIMEFRAME_MS[timeframe])
    grouped: dict[str, list[Candle]] = {}
    if rows is not None:
        for symbol, *row in rows.select("symbol", "ts_ms", *CANDLE_FIELDS).iter_rows():
            grouped.setdefault(symbol, []).append(Candle(*row))
    return grouped


def read_flow_many(
    root: Path, symbols: Sequence[str], start_ms: int, end_ms: int,
) -> dict[str, list[FlowPoint]]:
    rows = _market_rows(root, symbols, "flow", start_ms, end_ms)
    grouped: dict[str, list[FlowPoint]] = {}
    if rows is not None:
        for symbol, *row in rows.select("symbol", "ts_ms", *FLOW_FIELDS).iter_rows():
            grouped.setdefault(symbol, []).append(FlowPoint(*row))
    return grouped


def read_flow_bucketed(
    root: Path,
    symbol: str,
    bucket_ms: int,
    start_ms: int,
    end_ms: int,
) -> tuple[FlowPoint, ...]:
    rows = _market_rows(root, symbol, "flow", start_ms, end_ms, raw_flow=bucket_ms > 0)
    if rows is None or rows.is_empty():
        return ()
    if bucket_ms <= 0:
        return tuple(FlowPoint(*row) for row in rows.select("ts_ms", *FLOW_FIELDS).iter_rows())
    origin = 4 * 86_400_000 if bucket_ms == 7 * 86_400_000 else 0
    clock_fields = {"oi_ts_ms": "oi_usd", "oi_agg_ts_ms": "oi_agg_usd",
                    "spot_cvd_ts_ms": "spot_cvd", "futures_cvd_ts_ms": "perp_cvd"}
    # Last valid timestamp, then the same field-specific tie breakers as merge_rows.
    # Reducing directly per chart interval avoids sorting every individual tick group.
    winners = (
        rows.with_columns((((pl.col("ts_ms") - origin) // bucket_ms) * bucket_ms + origin).alias("_bucket"))
        .group_by("_bucket")
        .agg(
            pl.col("ts_ms").max(),
            *(pl.struct("ts_ms", stamp, field, *(("oi_venues_mask",) if field == "oi_agg_usd" else ()))
              .filter(valid_flow(field)).sort().last().alias(field)
              for field, stamp in FLOW_INGESTION_FIELDS.items()),
        )
        .sort("ts_ms")
    )
    agg = winners.select(
        "ts_ms",
        *(pl.col(field).struct.field(field) for field in FLOW_INGESTION_FIELDS),
        pl.col("oi_agg_usd").struct.field("oi_venues_mask"),
        *(pl.col(field).struct.field("ts_ms").alias(clock) for clock, field in clock_fields.items()),
    )
    return tuple(FlowPoint(*row) for row in agg.select("ts_ms", *FLOW_FIELDS, *clock_fields).iter_rows())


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
    oi_agg_usd: Optional[float] = None
    oi_venues_mask: Optional[int] = None
    funding_rate: Optional[float] = None
    funding_interval_h: Optional[int] = None
    basis_pct: Optional[float] = None
    spot_quote_volume: Optional[float] = None
    obi_top5: Optional[float] = None
    mark_price: Optional[float] = None


class ParquetRecorder:
    """Batch records off-loop into UTC day partitions with hourly files."""

    def __init__(self, root: str | Path = "data/parquet", *, batch_size: int = 1000, queue_size: int = 20_000,
                 flush_interval: float = 30.0, compact_interval_s: float = 0.0,
                 compact_on_close: bool = False) -> None:
        if compact_on_close:
            raise ValueError("Parquet shutdown only drains pending records")
        if batch_size < 1 or queue_size < batch_size or flush_interval <= 0:
            raise ValueError("Некорректные лимиты Parquet очереди")
        self.root = Path(root)
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.compact_interval_s = max(0.0, float(compact_interval_s))
        self.queue: asyncio.Queue[ParquetRecord | asyncio.Future[bool] | None] = asyncio.Queue(queue_size)
        self._worker: Optional[asyncio.Task[None]] = None
        self._write_lock = asyncio.Lock()
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="v2-parquet")
        self._active_write: asyncio.Future[tuple[int, int, list[ParquetRecord]]] | None = None
        self._active_write_records = 0
        self._active_write_queued = False
        self.pending_records = 0
        self._closing = asyncio.Event()
        self._stop_compaction = threading.Event()
        self.last_write_ms: int | None = None
        self.write_failures = 0
        self.failed_records = 0
        self.compaction_errors = 0
        self.retrying = False
        self._retry_records: list[ParquetRecord] = []
        self._stage_seq = 0
        self._last_compact_monotonic = time.monotonic()
        self._last_utc_day = time.strftime("%Y-%m-%d", time.gmtime())

    def status(self) -> dict:
        return {"worker_running": self._worker is not None and not self._worker.done(),
                "queue_depth": self.queue.qsize(), "last_write_ms": self.last_write_ms,
                "write_failures": self.write_failures, "failed_records": self.failed_records,
                "scan_fallbacks": _scan_fallbacks, "retrying": self.retrying,
                "in_app_compaction_enabled": self.compact_interval_s > 0,
                "in_app_compaction_errors": self.compaction_errors}

    def start(self) -> None:
        if self._worker is None:
            self._worker = asyncio.create_task(self._run())

    async def record_candle(self, symbol: str, timeframe: str, candle: Candle) -> None:
        await self.record(ParquetRecord(symbol, timeframe, candle.ts_ms, candle.open, candle.high,
                                        candle.low, candle.close, candle.volume,
                                        candle.quote_volume, candle.taker_buy_quote))

    async def record_flow(self, symbol: str, point: FlowPoint) -> None:
        await self.record(ParquetRecord(
            symbol, "flow", point.ts_ms,
            spot_cvd=point.spot_cvd,
            futures_cvd=point.futures_cvd,
            oi_usd=point.oi_usd, oi_agg_usd=point.oi_agg_usd,
            oi_venues_mask=point.oi_venues_mask or None,
            funding_rate=point.funding_rate,
            funding_interval_h=point.funding_interval_h,
            basis_pct=point.basis_pct,
            spot_quote_volume=point.spot_quote_volume,
            obi_top5=point.obi_top5,
            mark_price=point.mark_price,
        ))

    async def record_candles(self, symbol: str, timeframe: str, candles: Sequence[Candle]) -> bool:
        records = [
            ParquetRecord(symbol, timeframe, candle.ts_ms, candle.open, candle.high, candle.low,
                          candle.close, candle.volume, candle.quote_volume, candle.taker_buy_quote)
            for candle in candles
        ]
        return await self.record_batch(records)

    async def record_flow_points(self, symbol: str, points: Sequence[FlowPoint]) -> None:
        await self.record_batch([
            ParquetRecord(
                symbol, "flow", point.ts_ms, spot_cvd=point.spot_cvd,
                futures_cvd=point.futures_cvd, oi_usd=point.oi_usd,
                oi_agg_usd=point.oi_agg_usd, oi_venues_mask=point.oi_venues_mask or None,
                funding_rate=point.funding_rate,
                funding_interval_h=point.funding_interval_h,
                basis_pct=point.basis_pct,
                spot_quote_volume=point.spot_quote_volume,
                obi_top5=point.obi_top5,
                mark_price=point.mark_price,
            )
            for point in points
        ])

    async def record_batch(self, records: Sequence[ParquetRecord]) -> bool:
        return await self._write(list(records))

    async def record(self, record: ParquetRecord) -> None:
        if self._worker is None:
            self.start()
        if self._closing.is_set():
            raise RuntimeError("Parquet writer is closing")
        await self._enqueue(record)

    async def _enqueue(self, item: ParquetRecord | asyncio.Future[bool] | None) -> None:
        worker = self._worker
        if worker is None:
            raise RuntimeError('Parquet writer is not initialized')
        if worker.done():
            await worker
            raise RuntimeError("Parquet writer stopped")
        try:
            self.queue.put_nowait(item)
            self.pending_records += isinstance(item, ParquetRecord)
        except asyncio.QueueFull:
            async def enqueue_when_ready():
                await self.queue.put(item)
                self.pending_records += isinstance(item, ParquetRecord)

            put = asyncio.create_task(enqueue_when_ready())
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

    async def flush(self) -> bool:
        if self._worker is not None:
            marker = asyncio.get_running_loop().create_future()
            await self._enqueue(marker)
            done, _ = await asyncio.wait((marker, self._worker), return_when=asyncio.FIRST_COMPLETED)
            if self._worker in done:
                await self._worker
            return await marker
        return await self._write([])

    async def close(self, *, timeout_s: float = 20) -> None:
        self._closing.set()
        self._stop_compaction.set()
        try:
            async with asyncio.timeout(timeout_s):
                if self._worker is not None:
                    await self._enqueue(None)
                    await asyncio.shield(self._worker)
                if self._active_write is not None:
                    await asyncio.shield(self._active_write)
                if self._retry_records and not await self._write([], queued=True):
                    raise OSError(f"Parquet shutdown has {len(self._retry_records)} unpublished records")
        except TimeoutError:
            inflight = self._active_write_records if self._active_write and not self._active_write.done() else 0
            unconfirmed = self.pending_records + (0 if self._active_write_queued else inflight)
            logger.error("Parquet shutdown deadline %.1fs exceeded: unconfirmed_records=%d active_write_records=%d",
                         timeout_s, unconfirmed, inflight)
            raise
        finally:
            if self._worker is not None and not self._worker.done():
                self._worker.cancel()
                await asyncio.gather(self._worker, return_exceptions=True)
            self._worker = None
            self._pool.shutdown(wait=False, cancel_futures=True)

    async def _next_batch_item(self, has_batch, deadline, loop):
        try:
            if has_batch:
                remaining = deadline - loop.time()
                if remaining <= 0:
                    return None, True
                return await asyncio.wait_for(self.queue.get(), remaining), False
            if self.retrying:
                return await asyncio.wait_for(self.queue.get(), self.flush_interval), False
            return await self.queue.get(), False
        except asyncio.TimeoutError:
            return None, True

    async def _maybe_compact(self):
        interval = self.compact_interval_s
        if interval <= 0 or math.isnan(interval) or self._closing.is_set():
            return
        utc_day = time.strftime("%Y-%m-%d", time.gmtime())
        now_mono = time.monotonic()
        if not (utc_day != self._last_utc_day
                or now_mono - self._last_compact_monotonic >= interval):
            return
        try:
            await self.compact_partitions(include_open_days=True)
        except Exception as exc:
            self.compaction_errors += 1
            logger.warning("Scheduled Parquet compaction failed: %s", exc)
        else:
            self._last_utc_day = utc_day
            self._last_compact_monotonic = now_mono

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        batch: list[ParquetRecord] = []
        deadline = 0.0
        while True:
            item, timed_out = await self._next_batch_item(bool(batch), deadline, loop)
            if isinstance(item, ParquetRecord):
                if not batch:
                    deadline = loop.time() + self.flush_interval
                batch.append(item)
                if len(batch) < self.batch_size:
                    continue
            if batch or self.retrying:
                await self._write(batch, queued=True)
                self.pending_records -= len(batch)
                for _ in batch:
                    self.queue.task_done()
                batch = []
                await self._maybe_compact()
            if timed_out or isinstance(item, ParquetRecord):
                continue
            self.queue.task_done()
            if item is None:
                return
            if not item.done():
                item.set_result(not self.retrying)

    async def _write(self, batch: list[ParquetRecord], *, queued: bool = False) -> bool:
        async with self._write_lock:
            if self._closing.is_set() and not queued:
                raise RuntimeError("Parquet writer is closing")
            batch = list(dict.fromkeys((*self._retry_records, *batch))) if self._retry_records else batch
            if not batch:
                return True
            loop = asyncio.get_running_loop()
            future = loop.run_in_executor(self._pool, self._write_sync, batch)
            self._active_write = future
            self._active_write_records = len(batch)
            self._active_write_queued = queued
            try:
                written, failed, retry = await asyncio.shield(future)
            finally:
                if future.done():
                    self._active_write = None
                    self._active_write_records = 0
            self.failed_records += failed
            self._retry_records = retry
            self.retrying = bool(retry)
            if retry:
                self.write_failures += 1
            if written:
                self.last_write_ms = time.time_ns() // 1_000_000
            return not retry

    async def compact_partitions(self, *, before_ms: int | None = None, include_open_days: bool = True) -> CompactionResult:
        """Merge staged segments into day.parquet under partition locks."""
        if not self.root.is_dir():
            return CompactionResult()
        cutoff = before_ms
        if cutoff is None:
            now_ms = time.time_ns() // 1_000_000
            cutoff = now_ms + 86_400_000 if include_open_days else (now_ms // 86_400_000) * 86_400_000
        async with self._write_lock:
            loop = asyncio.get_running_loop()
            result = await loop.run_in_executor(
                self._pool, lambda: compact(self.root, before_ms=cutoff, stopping=self._stop_compaction),
            )
        self.compaction_errors += len(result.errors)
        log = logging.getLogger(__name__)
        if result.errors:
            log.warning("Parquet compaction completed with partition errors: %s", result)
        elif result.partitions:
            log.info("Parquet compaction completed: %s", result)
        return result

    def _write_sync(self, batch: list[ParquetRecord]) -> tuple[int, int, list[ParquetRecord]]:
        groups: dict[Path, list[ParquetRecord]] = {}
        ingested_ns = time.time_ns()
        failed = 0
        for record in batch:
            try:
                if record.timeframe not in TIMEFRAME_MS and record.timeframe != "flow":
                    raise ValueError(f"Unknown archive timeframe: {record.timeframe}")
                stamp = time.gmtime(record.ts_ms / 1000)
            except (TypeError, ValueError, OverflowError, OSError):
                logger.exception("Skipping invalid Parquet record for %s", record.symbol)
                failed += 1
                continue
            date = time.strftime("%Y-%m-%d", stamp)
            folder = (self.root / "flow" if record.timeframe == "flow"
                      else self.root / "candles" / record.timeframe) / date
            groups.setdefault(folder, []).append(record)
        retry: list[ParquetRecord] = []
        for folder, recs in groups.items():
            failed += self._write_partition(folder, recs, ingested_ns, retry)
        return len(batch) - failed - len(retry), failed, retry

    def _write_partition(self, folder: Path, recs: list[ParquetRecord], ingested_ns: int,
                         retry: list[ParquetRecord]) -> int:
        try:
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
                    "oi_agg_usd": [r.oi_agg_usd for r in recs],
                    "oi_venues_mask": [r.oi_venues_mask for r in recs],
                    "funding_rate": [r.funding_rate for r in recs],
                    "funding_interval_h": [r.funding_interval_h for r in recs],
                    "basis_pct": [r.basis_pct for r in recs],
                    "spot_quote_volume": [r.spot_quote_volume for r in recs],
                    "obi_top5": [r.obi_top5 for r in recs],
                    "mark_price": [r.mark_price for r in recs],
                    "ingested_ns": [ingested_ns] * len(recs),
                }
            incoming = pl.DataFrame(cols, schema=schema)
        except (ValueError, TypeError, OverflowError, pl.exceptions.PolarsError):
            if len(recs) == 1:
                logger.exception("Skipping invalid Parquet record for %s", recs[0].symbol)
                return 1
            mid = len(recs) // 2
            return (self._write_partition(folder, recs[:mid], ingested_ns, retry)
                    + self._write_partition(folder, recs[mid:], ingested_ns, retry))
        try:
            folder.mkdir(parents=True, exist_ok=True)
            base = folder / _DAY_FILE
            self._stage_seq += 1
            stage_path = folder / f"stage-{ingested_ns}-{self._stage_seq:04d}.parquet"
            with partition_lock(base):
                publish_parquet(incoming, stage_path)
        except (OSError, pl.exceptions.PolarsError):
            logger.exception("Parquet partition write failed for %s (%d records)", folder, len(recs))
            retry.extend(recs)
        return 0

    @staticmethod
    def read(path: str | Path) -> pl.DataFrame:
        return pl.read_parquet(path)
