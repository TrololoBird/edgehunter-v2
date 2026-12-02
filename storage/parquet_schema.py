"""Physical schemas and conflict resolution for the market archive."""

import polars as pl

CANDLE_FIELDS = ("open", "high", "low", "close", "volume", "quote_volume", "taker_buy_quote")
FLOW_FIELDS = ("spot_cvd", "perp_cvd", "oi_usd")
CANDLES = {
    "symbol": pl.String, "timeframe": pl.String, "ts_ms": pl.Int64,
    **dict.fromkeys(CANDLE_FIELDS, pl.Float64), "ingested_ns": pl.Int64,
}
FLOW = {
    "symbol": pl.String, "ts_ms": pl.Int64,
    **dict.fromkeys(FLOW_FIELDS, pl.Float64), "ingested_ns": pl.Int64,
}


def normalized(frame, schema, *, ingested_ns=0):
    return frame.select(
        pl.col(name).cast(dtype) if name in frame.columns else
        (pl.lit(ingested_ns if name == "ingested_ns" else None).cast(dtype).alias(name))
        for name, dtype in schema.items()
    )


def merge_rows(frames, *, candles):
    key = ["symbol", "ts_ms"]
    frame = pl.concat(frames)
    if candles:
        key = ["symbol", "timeframe", "ts_ms"]
        frame = frame.with_columns(
            pl.sum_horizontal(pl.col(name).is_finite().fill_null(False).cast(pl.UInt8)
                              for name in ("quote_volume", "taker_buy_quote")).alias("_quality")
        )
        ranking = ["_quality", "ingested_ns"]
    else:
        ranking = ["ingested_ns"]
    result = frame.sort(ranking, maintain_order=True).unique(subset=key, keep="last").sort(key)
    return result.drop("_quality") if candles else result
