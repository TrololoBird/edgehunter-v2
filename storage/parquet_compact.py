"""Compact sealed UTC Parquet segments using the writer's partition lock."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import fcntl
import logging
import os
from pathlib import Path
import re
import tempfile
from collections.abc import Iterator

import polars as pl

from storage.parquet_schema import CANDLES, FLOW, merge_rows, normalized

logger = logging.getLogger(__name__)

SEGMENT = re.compile(r"(\d{4}-\d{2})-(\d+)-(\d+)(?:-[a-z0-9]+)?\.parquet")


def legacy_ingested_ns(path: Path) -> int:
    segment = SEGMENT.fullmatch(path.name)
    suffix = path.stem.rsplit("-", 1)[-1]
    if segment and suffix.isdecimal() and len(suffix) >= 19:
        return int(suffix)
    return path.stat().st_mtime_ns


@contextmanager
def partition_lock(base: Path, *, shared: bool = False) -> Iterator[None]:
    try:
        handle = base.with_suffix(".lock").open("rb" if shared else "a")
    except FileNotFoundError:
        if not shared:
            raise
        # Legacy archives may not have a lock file. Readers must not create one.
        yield
        return
    with handle:
        fcntl.flock(handle, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
        yield


def partition_segments(base: Path) -> list[tuple[Path, int, int]]:
    segments = []
    for path in base.parent.glob(f"{base.stem}-*.parquet"):
        match = SEGMENT.fullmatch(path.name)
        if match:
            segments.append((path, int(match[2]), int(match[3])))
    return sorted(segments, key=lambda entry: (entry[1], entry[2], entry[0].name))


def _sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish_parquet(frame: pl.DataFrame, destination: Path, *, verify: bool = False) -> None:
    with tempfile.NamedTemporaryFile(dir=destination.parent, prefix=".parquet-", suffix=".tmp",
                                     delete=False) as stream:
        temp = Path(stream.name)
    try:
        frame.write_parquet(temp, compression="zstd", row_group_size=16_384)
        if verify and not pl.read_parquet(temp).equals(frame):
            raise RuntimeError(f"Проверка строк Parquet не прошла: {destination}")
        with temp.open("rb") as stream:
            os.fsync(stream.fileno())
        temp.replace(destination)
        _sync_directory(destination.parent)
    finally:
        temp.unlink(missing_ok=True)


@dataclass(frozen=True, slots=True)
class PartitionFailure:
    partition: str
    error_type: str


@dataclass(frozen=True, slots=True)
class CompactionResult:
    partitions: int = 0
    files_removed: int = 0
    rows_before: int = 0
    rows_after: int = 0
    errors: tuple[PartitionFailure, ...] = ()


def merge_flow_day(sources: list[Path], base: Path) -> tuple[int, int]:
    """Keep all conflicts for a timestamp together, bounded by one hour of flow."""
    before = after = 0
    with tempfile.TemporaryDirectory(dir=base.parent, prefix=".merge-") as folder:
        stage = Path(folder)
        hours: dict[int, list[Path]] = {}
        for path in sources:
            for batch in pl.scan_parquet(path).collect_batches(chunk_size=32_768):
                before += batch.height
                data = normalized(batch, FLOW, ingested_ns=(
                    legacy_ingested_ns(path) if "ingested_ns" not in batch.columns else 0
                ))
                groups = data.with_columns((pl.col("ts_ms") // 3_600_000).alias("_hour"))
                for (hour,), frame in groups.partition_by("_hour", as_dict=True, include_key=False).items():
                    parts = hours.setdefault(hour, [])
                    part = stage / f"{hour}-{len(parts)}.tmp"
                    frame.write_parquet(part)
                    parts.append(part)
        if not hours:
            raise ValueError("No flow records to compact")
        chunks = []
        for hour, parts in sorted(hours.items()):
            merged = merge_rows([pl.read_parquet(part) for part in parts], candles=False)
            chunk = stage / f"merged-{hour}.tmp"
            publish_parquet(merged, chunk, verify=True)
            chunks.append(chunk)
            after += merged.height
            del merged
        output = stage / "day.tmp"
        pl.scan_parquet(chunks).sink_parquet(output, row_group_size=16_384, maintain_order=True, sync_on_close="all")
        scan = pl.scan_parquet(output)
        if scan.select(pl.len()).collect().item() != after:
            raise RuntimeError("Compacted flow row count mismatch")
        offset = 0
        for chunk in chunks:
            expected = pl.read_parquet(chunk)
            if not scan.slice(offset, expected.height).collect().equals(expected):
                raise RuntimeError(f"Compacted flow verification failed at row {offset}")
            offset += expected.height
        with output.open("rb") as stream:
            os.fchmod(stream.fileno(), 0o600)
            os.fsync(stream.fileno())
        output.replace(base)
        _sync_directory(base.parent)
    return before, after


def _merge_candle_day(sources: list[Path], base: Path) -> tuple[int, int]:
    frames = []
    for path in sources:
        frame = pl.read_parquet(path)
        stamp = legacy_ingested_ns(path) if "ingested_ns" not in frame.columns else 0
        frames.append(normalized(frame, CANDLES, ingested_ns=stamp))
    unique = merge_rows(frames, candles=True)
    publish_parquet(unique, base, verify=True)
    return sum(frame.height for frame in frames), unique.height


def _merge_partition(base: Path, parts: list[Path], *, candles: bool) -> tuple[int, int, int, int]:
    if not parts:
        return 0, 0, 0, 0
    exists = base.exists()
    sources = ([base] if exists else []) + parts
    merge = _merge_candle_day if candles else merge_flow_day
    before, after = merge(sources, base)
    for path in parts:
        path.unlink()
    _sync_directory(base.parent)
    return 1, len(parts) - int(not exists), before, after


def _partition_day_is_sealed(folder: Path, before_ms: int) -> bool:
    try:
        day = datetime.strptime(folder.name, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except ValueError:
        return False
    return (day.timestamp() + 86_400) * 1000 <= before_ms


def _compaction_candidates(root: Path, before_ms: int):
    bases = {path.with_name(f"{match[1]}.parquet") for path in root.rglob("*.parquet")
             if (match := SEGMENT.fullmatch(path.name)) and int(match[3]) < before_ms}
    for base in sorted(bases):
        yield base, base, base.parent.name != "flow", True
    for dataset in (root / "candles", root / "flow"):
        candles = dataset.name == "candles"
        for folder in sorted(dataset.glob("*/*" if candles else "*")):
            if _partition_day_is_sealed(folder, before_ms):
                yield folder / "day.parquet", folder, candles, False


def _eligible_segments(base: Path, before_ms: int, *, legacy: bool) -> list[Path]:
    if legacy:
        return [path for path, _, last in partition_segments(base) if last < before_ms]
    folder = base.parent
    return sorted(folder.glob("[0-2][0-9].parquet")) + sorted(folder.glob("stage-*.parquet"))


def compact(root: Path, *, before_ms: int, stopping=None) -> CompactionResult:
    if not root.is_dir():
        raise FileNotFoundError(root)
    partitions = removed = rows_before = rows_after = 0
    errors: list[PartitionFailure] = []
    for base, context, candles, legacy in _compaction_candidates(root, before_ms):
        if stopping is not None and stopping.is_set():
            break
        try:
            with partition_lock(base):
                parts = _eligible_segments(base, before_ms, legacy=legacy)
                count, deleted, before, after = _merge_partition(base, parts, candles=candles)
                partitions += count
                removed += deleted
                rows_before += before
                rows_after += after
        except Exception as exc:
            logger.exception("Parquet compaction failed for %s", context)
            errors.append(PartitionFailure(str(context), type(exc).__name__))
    return CompactionResult(partitions, removed, rows_before, rows_after, tuple(errors))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(os.getenv("EDGEHUNTER_PARQUET_DIR", "data/parquet")))
    parser.add_argument("--include-open-day", action="store_true",
                        help="Merge already sealed segments of the current UTC day too")
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    midnight_ms = int(now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000)
    before_ms = midnight_ms + 86_400_000 if args.include_open_day else midnight_ms
    result = compact(args.root, before_ms=before_ms)
    print(f"partitions={result.partitions} files_removed={result.files_removed} "
          f"rows_before={result.rows_before} rows_after={result.rows_after} "
          f"duplicate_rows={result.rows_before-result.rows_after} errors={len(result.errors)}")
    if result.errors:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
