"""Periodic measurements of engine and journal consistency."""

import asyncio
from pathlib import Path


def _wal_bytes(db_path) -> int:
    wal = Path(str(db_path) + "-wal")
    try:
        return wal.stat().st_size
    except FileNotFoundError:
        return 0


async def audit_runtime(fetch_all, feed, recorder, db_path, now_ms):
    minute = 60_000
    gap_counts = {}
    for symbol in ("BTCUSDT", "ETHUSDT", "SOLUSDT"):
        bars = feed.store.candles(symbol, "1m", as_of_ms=now_ms, max_items=65, require_taker_buy_quote=False)
        closed = set(bar.ts_ms for bar in bars)
        end = now_ms // minute * minute
        gap_counts[symbol] = sum(stamp not in closed for stamp in range(end - 60 * minute, end, minute))
    counts, = await fetch_all("""
        SELECT
            (SELECT count(*) FROM signals WHERE state='PENDING' AND formed_at_ms < ?) AS stuck_pending,
            (SELECT count(*) FROM vst_reconcile_snapshots) AS vst_snapshots,
            (SELECT count(*) FROM delivery_outbox WHERE state IN ('SENDING','AMBIGUOUS')) AS outbox_unconfirmed,
            (SELECT count(*) FROM working_trades model JOIN working_trades vst USING(signal_id)
             WHERE model.source='candle_simulation' AND vst.source='bingx_vst'
               AND model.entry_fill_px>0 AND vst.vst_fill_px>0
               AND abs(vst.vst_fill_px/model.entry_fill_px-1)>0.0015) AS vst_divergences
    """, (now_ms - 12 * 3_600_000,))
    wal_bytes = await asyncio.to_thread(_wal_bytes, db_path)
    last_write = recorder.last_write_ms
    return {
        **counts, "as_of_ms": now_ms, "anchor_missing_1m": gap_counts, "wal_bytes": wal_bytes,
        "queue_drops_total": feed.queue_drops_total,
        "parquet_flush_age_ms": now_ms - last_write if last_write is not None else None,
    }
