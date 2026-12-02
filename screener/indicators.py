"""Vectorized indicators for closed Binance 4-hour candles."""

from __future__ import annotations

import polars as pl

FOUR_HOURS_MS = 4 * 60 * 60 * 1000
FEATURE_COLUMNS = (
    "symbol", "as_of_ms", "candle_ts_ms", "candle_count", "close", "atr", "natr",
    "er", "adx", "range_low", "range_high", "range_pos_pct", "max_wick_pct",
)


def calculate_indicators(
    candles: pl.DataFrame,
    *,
    as_of_ms: int,
    period: int = 14,
    er_period: int = 20,
    range_period: int = 20,
    wick_period: int = 10,
    candle_limit: int = 60,
) -> pl.DataFrame:
    """Return latest per-symbol features using only fully closed candles.

    Input columns: ``symbol, ts_ms, open, high, low, close``. ``ts_ms`` is
    the candle open timestamp. The function keeps at most the latest 60 bars
    per symbol, requires closed timestamps no later than ``as_of_ms``, and
    computes Wilder RMA with an SMA seed.
    """
    if min(period, er_period, range_period, wick_period, candle_limit) < 1:
        raise ValueError("periods and candle_limit must be positive")
    required = {"symbol", "ts_ms", "open", "high", "low", "close"}
    if not required.issubset(candles.columns):
        missing = sorted(required - set(candles.columns))
        raise ValueError(f"Отсутствуют колонки свечей: {', '.join(missing)}")
    if candles.is_empty():
        return _empty_features()

    if "partial" in candles.columns:
        candles = candles.filter(pl.col("partial").eq(False))
    if "close_time" in candles.columns:
        candles = candles.filter(pl.col("close_time") < as_of_ms)

    frame = (
        candles.select(
            pl.col("symbol").cast(pl.String),
            pl.col("ts_ms").cast(pl.Int64),
            pl.col("open").cast(pl.Float64),
            pl.col("high").cast(pl.Float64),
            pl.col("low").cast(pl.Float64),
            pl.col("close").cast(pl.Float64),
        )
        .filter((pl.col("ts_ms") + FOUR_HOURS_MS <= as_of_ms)
                & (pl.col("ts_ms") % FOUR_HOURS_MS == 0)
                & pl.col("open").is_finite() & pl.col("high").is_finite()
                & pl.col("low").is_finite() & pl.col("close").is_finite()
                & (pl.col("close") > 0) & (pl.col("high") >= pl.col("low")))
        .unique(subset=["symbol", "ts_ms"], keep="last")
        .sort(["symbol", "ts_ms"])
        .group_by("symbol", maintain_order=True)
        .tail(candle_limit)
        .sort(["symbol", "ts_ms"])
        .with_columns(pl.col("ts_ms").diff().over("symbol").alias("_step"))
        .filter((pl.col("_step").is_null() | (pl.col("_step") == FOUR_HOURS_MS)).all().over("symbol"))
        .drop("_step")
        .with_columns((pl.col("ts_ms") + FOUR_HOURS_MS).alias("candle_close_ms"))
        .with_columns((pl.col("close").cum_count().over("symbol") - 1).alias("_idx"))
    )
    if frame.is_empty():
        return _empty_features()

    frame = frame.with_columns(
        pl.col("close").shift(1).over("symbol").alias("_prev_close"),
        pl.col("high").shift(1).over("symbol").alias("_prev_high"),
        pl.col("low").shift(1).over("symbol").alias("_prev_low"),
    ).with_columns(
        pl.max_horizontal(
            pl.col("high") - pl.col("low"),
            (pl.col("high") - pl.col("_prev_close")).abs(),
            (pl.col("low") - pl.col("_prev_close")).abs(),
        ).alias("_tr"),
        (pl.col("high") - pl.col("_prev_high")).alias("_up_move"),
        (pl.col("_prev_low") - pl.col("low")).alias("_down_move"),
        (pl.col("close") - pl.col("close").shift(er_period).over("symbol")).abs().alias("_er_net"),
        pl.col("close").diff().abs().alias("_er_step"),
        pl.max_horizontal(
            pl.col("high") - pl.max_horizontal(pl.col("open"), pl.col("close")),
            pl.min_horizontal(pl.col("open"), pl.col("close")) - pl.col("low"),
        ).clip(lower_bound=0.0).alias("_wick_pct_raw"),
    )
    frame = frame.with_columns(
        pl.when((pl.col("_up_move") > pl.col("_down_move")) & (pl.col("_up_move") > 0))
        .then(pl.col("_up_move")).otherwise(0.0).alias("_plus_dm"),
        pl.when((pl.col("_down_move") > pl.col("_up_move")) & (pl.col("_down_move") > 0))
        .then(pl.col("_down_move")).otherwise(0.0).alias("_minus_dm"),
        (pl.col("_wick_pct_raw") / pl.col("close") * 100).alias("_wick_pct"),
    )
    frame = frame.with_columns(
        _wilder_rma("_tr", period, period - 1).alias("atr"),
        _wilder_rma("_plus_dm", period, period - 1).alias("_plus_dm_rma"),
        _wilder_rma("_minus_dm", period, period - 1).alias("_minus_dm_rma"),
        pl.col("low").rolling_quantile(
            0.05, interpolation="nearest", window_size=range_period,
            min_samples=range_period,
        ).over("symbol").alias("range_low"),
        pl.col("high").rolling_quantile(
            0.95, interpolation="nearest", window_size=range_period,
            min_samples=range_period,
        ).over("symbol").alias("range_high"),
        pl.col("_er_step").rolling_sum(
            window_size=er_period, min_samples=er_period,
        ).over("symbol").alias("_er_denominator"),
        pl.col("_wick_pct").rolling_max(
            window_size=wick_period, min_samples=wick_period,
        ).over("symbol").alias("max_wick_pct"),
    )
    frame = frame.with_columns(
        pl.when(pl.col("_er_denominator") > 0)
        .then(pl.col("_er_net") / pl.col("_er_denominator"))
        .otherwise(None).alias("er"),
        pl.when(pl.col("range_high") > pl.col("range_low"))
        .then((pl.col("close") - pl.col("range_low"))
              / (pl.col("range_high") - pl.col("range_low")) * 100)
        .otherwise(None).alias("range_pos_pct"),
        pl.when(pl.col("atr") > 0)
        .then(pl.col("atr") / pl.col("close") * 100)
        .otherwise(None).alias("natr"),
        pl.when((pl.col("atr") > 0) & (pl.col("_plus_dm_rma") + pl.col("_minus_dm_rma") > 0))
        .then((pl.col("_plus_dm_rma") / pl.col("atr") * 100))
        .otherwise(None).alias("_plus_di"),
        pl.when((pl.col("atr") > 0) & (pl.col("_plus_dm_rma") + pl.col("_minus_dm_rma") > 0))
        .then((pl.col("_minus_dm_rma") / pl.col("atr") * 100))
        .otherwise(None).alias("_minus_di"),
    )
    frame = frame.with_columns(
        pl.when((pl.col("_plus_di") + pl.col("_minus_di")) > 0)
        .then((pl.col("_plus_di") - pl.col("_minus_di")).abs()
              / (pl.col("_plus_di") + pl.col("_minus_di")) * 100)
        .otherwise(None).alias("_dx"),
    )
    adx_seed_index = 2 * period - 2
    adx_expr = _wilder_rma("_dx", period, adx_seed_index)
    ema21_expr = pl.col("close").ewm_mean(span=21, adjust=False, min_samples=21).over("symbol")
    frame = frame.with_columns(adx_expr.alias("adx"), ema21_expr.alias("ema21"))
    latest = frame.filter(pl.col("_idx") == pl.col("_idx").max().over("symbol"))
    return latest.select(
        pl.col("symbol"), pl.lit(as_of_ms, dtype=pl.Int64).alias("as_of_ms"),
        pl.col("ts_ms").cast(pl.Int64).alias("candle_ts_ms"),
        pl.col("_idx").add(1).cast(pl.Int64).alias("candle_count"),
        pl.col("close"), "atr", "natr", "er", "adx", "ema21", "range_low", "range_high",
        "range_pos_pct", "max_wick_pct",
    )


def _wilder_rma(column: str, period: int, seed_index: int) -> pl.Expr:
    seed = pl.col(column).rolling_mean(
        window_size=period, min_samples=period,
    ).over("symbol")
    seeded = (
        pl.when(pl.col("_idx") == seed_index).then(seed)
        .when(pl.col("_idx") > seed_index).then(pl.col(column))
        .otherwise(None)
    )
    return seeded.ewm_mean(
        alpha=1.0 / period, adjust=False, min_samples=1, ignore_nulls=True,
    ).over("symbol")


def _empty_features() -> pl.DataFrame:
    return pl.DataFrame(schema={
        "symbol": pl.String, "as_of_ms": pl.Int64, "candle_ts_ms": pl.Int64,
        "candle_count": pl.Int64, "close": pl.Float64, "atr": pl.Float64,
        "natr": pl.Float64, "er": pl.Float64, "adx": pl.Float64, "ema21": pl.Float64,
        "range_low": pl.Float64, "range_high": pl.Float64,
        "range_pos_pct": pl.Float64, "max_wick_pct": pl.Float64,
    })
