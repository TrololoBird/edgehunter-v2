"""Compact sealed UTC Parquet segments using the writer's partition lock."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import os
from pathlib import Path
import re
import tempfile
from collections.abc import Iterator

import polars as pl

ROW_KEY = ["symbol", "timeframe", "ts_ms"]
SEGMENT = re.compile(r"(\d{4}-\d{2})-(\d+)-(\d+)(?:-[a-z0-9]+)?\.parquet")


@contextmanager
def partition_lock(base: Path) -> Iterator[None]:
    with base.with_suffix(".lock").open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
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


def compact(root: Path, *, before_ms: int) -> tuple[int, int, int, int]:
    if not root.is_dir():
        raise FileNotFoundError(root)
    bases = {path.with_name(f"{match[1]}.parquet") for path in root.rglob("*.parquet")
             if (match := SEGMENT.fullmatch(path.name)) and int(match[3]) < before_ms}
    partitions = removed = rows_before = rows_after = 0
    for base in sorted(bases):
        with partition_lock(base):
            segments = [path for path, _, last in partition_segments(base) if last < before_ms]
            if not segments:
                continue
            sources = ([base] if base.exists() else []) + segments
            frames = [pl.read_parquet(path) for path in sources]
            merged = pl.concat(frames, how="diagonal_relaxed")
            unique = merged.unique(subset=ROW_KEY, keep="first").sort(ROW_KEY)
            publish_parquet(unique, base, verify=True)
            for path in segments:
                path.unlink()
            _sync_directory(base.parent)
            partitions += 1
            removed += len(segments) - int(base not in sources)
            rows_before += merged.height
            rows_after += unique.height
    return partitions, removed, rows_before, rows_after


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(os.getenv("EDGEHUNTER_PARQUET_DIR", "data/parquet")))
    parser.add_argument("--include-open-day", action="store_true",
                        help="Merge already sealed segments of the current UTC day too")
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    cutoff = now if args.include_open_day else now.replace(hour=0, minute=0, second=0, microsecond=0)
    n, removed, before, after = compact(args.root, before_ms=int(cutoff.timestamp() * 1000))
    print(f"partitions={n} files_removed={removed} rows_before={before} rows_after={after} duplicate_rows={before-after}")


if __name__ == "__main__":
    main()
