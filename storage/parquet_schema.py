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
FLOW_VALUE_FIELDS = tuple(field for field in FLOW_FIELDS if field != "oi_venues_mask")
FLOW_INGESTION_FIELDS = {field: f"{field}_ingested_ns" for field in FLOW_VALUE_FIELDS}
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


def _upgrade_flow_fields(frame):
    for field, legacy in (("perp_cvd", "futures_cvd"), ("oi_usd", "oi_binance_usd")):
        if legacy in frame.columns:
            names = [field, legacy] if field in frame.columns else [legacy]
            frame = frame.with_columns(pl.coalesce(names).alias(field))
    return frame


def _column_or_default(columns, name, dtype, ingested_ns):
    if name in columns:
        return pl.col(name).cast(dtype)
    default = ingested_ns if name == "ingested_ns" else None
    return pl.lit(default).cast(dtype).alias(name)


def normalized(frame, schema, *, ingested_ns=0):
    if schema is FLOW:
        frame = _upgrade_flow_fields(frame)
    columns = set(frame.columns)
    result = frame.select(_column_or_default(columns, name, dtype, ingested_ns)
                          for name, dtype in schema.items())
    if schema is FLOW:
        result = result.with_columns(
            frame[stamp].cast(pl.Int64) if stamp in columns else pl.col("ingested_ns").alias(stamp)
            for stamp in FLOW_INGESTION_FIELDS.values()
        )
    return result


def valid_flow(field):
    return pl.col(field).is_finite() if FLOW[field] == pl.Float64 else pl.col(field).is_not_null()


def merge_rows(frames, *, candles):
    frame = pl.concat(frames)
    if not candles:
        key = ["symbol", "ts_ms"]
        # Keep the winning timestamp with each sparse field across compactions.
        # OI and its nullable mask are selected as one struct.
        return frame.group_by(key).agg(
            *(
                pl.struct(stamp, field, *(("oi_venues_mask",) if field == "oi_agg_usd" else ()))
                .filter(valid_flow(field)).sort().last().alias(f"_{field}")
                for field, stamp in FLOW_INGESTION_FIELDS.items()
            ),
            pl.col("ingested_ns").max(),
        ).unnest([f"_{field}" for field in FLOW_VALUE_FIELDS]).sort(key)
    key = ["symbol", "timeframe", "ts_ms"]
    return (
        frame.with_columns(
            pl.sum_horizontal(pl.col(name).is_finite().fill_null(False).cast(pl.UInt8)
                              for name in ("quote_volume", "taker_buy_quote")).alias("_quality")
        ).sort(["_quality", "ingested_ns"], maintain_order=True)
        .unique(subset=key, keep="last").sort(key).drop("_quality")
    )
