"""Compact sealed UTC Parquet segments using the writer's partition lock."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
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
            os.fchmod(stream.fileno(), 0o644)
            os.fsync(stream.fileno())
        temp.replace(destination)
        _sync_directory(destination.parent)
    finally:
        temp.unlink(missing_ok=True)


def compact(root: Path, *, before_ms: int, stopping=None, errors: list[str] | None = None) -> tuple[int, int, int, int]:
    if not root.is_dir():
        raise FileNotFoundError(root)
    bases = {path.with_name(f"{match[1]}.parquet") for path in root.rglob("*.parquet")
             if (match := SEGMENT.fullmatch(path.name)) and int(match[3]) < before_ms}
    partitions = removed = rows_before = rows_after = 0

    def merge_partition(base, parts, *, candles):
        nonlocal partitions, removed, rows_before, rows_after
        if not parts:
            return
        exists = base.exists()
        sources = ([base] if exists else []) + parts
        schema = CANDLES if candles else FLOW
        frames = []
        for path in sources:
            frame = pl.read_parquet(path)
            frames.append(normalized(frame, schema, ingested_ns=(
                legacy_ingested_ns(path) if "ingested_ns" not in frame.columns else 0
            )))
        unique = merge_rows(frames, candles=candles)
        publish_parquet(unique, base, verify=True)
        for path in parts:
            path.unlink()
        _sync_directory(base.parent)
        partitions += 1
        removed += len(parts) - int(not exists)
        rows_before += sum(frame.height for frame in frames)
        rows_after += unique.height

    for base in sorted(bases):
        if stopping is not None and stopping.is_set():
            return partitions, removed, rows_before, rows_after
        try:
            with partition_lock(base):
                parts = [path for path, _, last in partition_segments(base) if last < before_ms]
                merge_partition(base, parts, candles=base.parent.name != "flow")
        except Exception as exc:
            logger.exception("Parquet compaction failed for %s", base)
            if errors is not None:
                errors.append(f"{base}: {type(exc).__name__}: {exc}")
    for dataset in (root / "candles", root / "flow"):
        candles = dataset.name == "candles"
        for folder in sorted(dataset.glob("*/*" if candles else "*")):
            if stopping is not None and stopping.is_set():
                return partitions, removed, rows_before, rows_after
            try:
                day = datetime.strptime(folder.name, "%Y-%m-%d").replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            if (day.timestamp() + 86_400) * 1000 > before_ms:
                continue
            base = folder / "day.parquet"
            try:
                with partition_lock(base):
                    parts = sorted(folder.glob("[0-2][0-9].parquet")) + sorted(folder.glob("stage-*.parquet"))
                    merge_partition(base, parts, candles=candles)
            except Exception as exc:
                logger.exception("Parquet compaction failed for %s", folder)
                if errors is not None:
                    errors.append(f"{folder}: {type(exc).__name__}: {exc}")
    return partitions, removed, rows_before, rows_after


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(os.getenv("EDGEHUNTER_PARQUET_DIR", "data/parquet")))
    parser.add_argument("--include-open-day", action="store_true",
                        help="Merge already sealed segments of the current UTC day too")
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    midnight_ms = int(now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000)
    before_ms = midnight_ms + 86_400_000 if args.include_open_day else midnight_ms
    errors: list[str] = []
    n, removed, before, after = compact(args.root, before_ms=before_ms, errors=errors)
    print(f"partitions={n} files_removed={removed} rows_before={before} rows_after={after} duplicate_rows={before-after} errors={len(errors)}")
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
