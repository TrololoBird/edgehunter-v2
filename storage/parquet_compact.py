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

from storage.parquet_schema import merge_rows

ROW_KEY = ["symbol", "timeframe", "ts_ms"]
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
            ranked = [
                frame if "ingested_ns" in frame.columns else frame.with_columns(
                    pl.lit(legacy_ingested_ns(path)).alias("ingested_ns"),
                )
                for frame, path in zip(frames, sources, strict=True)
            ]
            merged = pl.concat(ranked, how="diagonal_relaxed")
            quality = pl.sum_horizontal(
                pl.col(name).is_finite().fill_null(False).cast(pl.UInt8)
                for name in ("quote_volume", "taker_buy_quote") if name in merged.columns
            ) if "quote_volume" in merged.columns or "taker_buy_quote" in merged.columns else pl.lit(0)
            unique = (
                merged.with_columns(quality.alias("_quality"))
                .sort(["_quality", "ingested_ns"], maintain_order=True)
                .unique(subset=ROW_KEY, keep="last").sort(ROW_KEY).drop("_quality")
            )
            publish_parquet(unique, base, verify=True)
            for path in segments:
                path.unlink()
            _sync_directory(base.parent)
            partitions += 1
            removed += len(segments) - int(base not in sources)
            rows_before += merged.height
            rows_after += unique.height
    for dataset in (root / "candles", root / "flow"):
        candle_dataset = dataset.name == "candles"
        patterns = "*/*" if candle_dataset else "*"
        for folder in sorted(dataset.glob(patterns)):
            try:
                day = datetime.strptime(folder.name, "%Y-%m-%d").replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            if (day.timestamp() + 86_400) * 1000 > before_ms:
                continue
            base = folder / "day.parquet"
            with partition_lock(base):
                hours = sorted(folder.glob("[0-2][0-9].parquet")) + sorted(folder.glob("stage-*.parquet"))
                if not hours:
                    continue
                exists = base.exists()
                frames = [pl.read_parquet(path) for path in ([base] if exists else []) + hours]
                unique = merge_rows(frames, candles=candle_dataset)
                publish_parquet(unique, base, verify=True)
                for path in hours:
                    path.unlink()
                _sync_directory(folder)
                partitions += 1
                removed += len(hours) - int(not exists)
                rows_before += sum(frame.height for frame in frames)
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
