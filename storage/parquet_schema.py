"""Physical schemas and conflict resolution for the market archive."""

import polars as pl

CANDLE_FIELDS = ("open", "high", "low", "close", "volume", "quote_volume", "taker_buy_quote")
FLOW_FIELDS = (
    "spot_cvd",
    "perp_cvd",
    "oi_usd",
    "oi_agg_usd",
    "oi_venues_mask",
    "funding_rate",
    "funding_interval_h",
    "basis_pct",
    "spot_quote_volume",
    "obi_top5",
    "mark_price",
)
CANDLES = {
    "symbol": pl.String, "timeframe": pl.String, "ts_ms": pl.Int64,
    **dict.fromkeys(CANDLE_FIELDS, pl.Float64), "ingested_ns": pl.Int64,
}
FLOW = {
    "symbol": pl.String, "ts_ms": pl.Int64,
    "spot_cvd": pl.Float64, "perp_cvd": pl.Float64,
    "oi_usd": pl.Float64, "oi_agg_usd": pl.Float64,
    "oi_venues_mask": pl.UInt16,
    "funding_rate": pl.Float64,
    "funding_interval_h": pl.Int16,
    "basis_pct": pl.Float64,
    "spot_quote_volume": pl.Float64,
    "obi_top5": pl.Float64,
    "mark_price": pl.Float64,
    "ingested_ns": pl.Int64,
}


def normalized(frame, schema, *, ingested_ns=0):
    if schema is FLOW and "perp_cvd" not in frame.columns and "futures_cvd" in frame.columns:
        frame = frame.rename({"futures_cvd": "perp_cvd"})
    if schema is FLOW and "oi_usd" not in frame.columns and "oi_binance_usd" in frame.columns:
        frame = frame.rename({"oi_binance_usd": "oi_usd"})
    return frame.select(
        pl.col(name).cast(dtype) if name in frame.columns else
        (pl.lit(ingested_ns if name == "ingested_ns" else None).cast(dtype).alias(name))
        for name, dtype in schema.items()
    )


def merge_rows(frames, *, candles):
    frame = pl.concat(frames)
    if not candles:
        key = ["symbol", "ts_ms"]
        return frame.sort("ingested_ns", maintain_order=True).group_by(key).agg(
            *(pl.col(field).filter(pl.col(field).is_finite()).last() for field in FLOW_FIELDS[:3]),
            *(pl.col(field).filter(pl.col("oi_agg_usd").is_finite()).last()
              for field in FLOW_FIELDS[3:5]),
            *(pl.col(field).filter(pl.col(field).is_finite()).last()
              if FLOW[field] == pl.Float64 else pl.col(field).drop_nulls().last()
              for field in FLOW_FIELDS[5:]),
            pl.col("ingested_ns").last(),
        ).sort(key)
    key = ["symbol", "timeframe", "ts_ms"]
    return (
        frame.with_columns(
            pl.sum_horizontal(pl.col(name).is_finite().fill_null(False).cast(pl.UInt8)
                              for name in ("quote_volume", "taker_buy_quote")).alias("_quality")
        ).sort(["_quality", "ingested_ns"], maintain_order=True)
        .unique(subset=key, keep="last").sort(key).drop("_quality")
    )
