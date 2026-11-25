"""Headless real-feed Stage 4 soak and deterministic analytics pipeline."""

from __future__ import annotations

import argparse
import asyncio
import json
import resource
import time
from collections import Counter
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any, Mapping, Optional

from core.friction import estimate_friction
from core.types import AnomalyEvent
from data.binance_feed import BinanceFeed
from data.external_feeds import ExternalFeeds
from engine.anomalies import AnomalyDetector, AnomalyFrame
from engine.levels import LevelEngine
from engine.liq_map import LiquidationMapEngine, cex_input_from_oi_history
from execution.signal_book import DryRunDemoExecutor, SignalBook
from storage.sqlite_repo import SQLiteRepo
from strategies.rules import StrategyContext, evaluate_strategy
from strategies.patterns import detect_pattern_expansion


async def _run(duration_s: float, db_path: Path, report_path: Optional[Path]) -> dict[str, Any]:
    repo = SQLiteRepo(db_path)
    await repo.initialize()
    signal_book = SignalBook(repo)
    executor = DryRunDemoExecutor()
    external = await ExternalFeeds().fetch()
    output: dict[str, Any] = {"started_at_ms": _now_ms(), "hyperliquid_positions":
                              None if external.hyperliquid_positions is None else len(external.hyperliquid_positions),
                              "hyperliquid_public_info_reachable": external.hyperliquid_public_info,
                              "macro_available": [key for key, value in external.macro.items() if value is not None]}
    async with BinanceFeed(top_n=70) as feed:
        # Record the actual top-70 symbols before opening all combined stream shards.
        output["symbols_loaded"] = len(feed.symbols)
        output["symbol_sample"] = list(feed.symbols[:5])
        run_task = asyncio.create_task(feed.run(duration_s=duration_s))
        await run_task
        output["feed_stats"] = asdict(feed.stats)
        output["rss_peak_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
        output["analytics"] = {}
        zone_count = anomaly_count = 0
        strategy_results: Counter[str] = Counter()
        for symbol in feed.symbols:
            snap = feed.store.build_snapshot(symbol, as_of_ms=_now_ms())
            detail = symbol in {"BTCUSDT", "ELSAUSDT"}
            result = await _analyze(snap, feed, external, signal_book,
                                    executor, repo, summary_only=not detail)
            zone_count += result["zone_count"]
            anomaly_count += result["anomaly_count"]
            strategy_results.update(result["strategy_results"])
            if detail:
                output["analytics"][symbol] = result
        if "ELSAUSDT" not in output["analytics"]:
            try:
                snap = await feed.on_demand_rest("ELSAUSDT")
                output["analytics"]["ELSAUSDT"] = await _analyze(
                    snap, feed, external, signal_book, executor, repo
                )
            except Exception as exc:
                output["analytics"]["ELSAUSDT"] = {"unavailable": f"{type(exc).__name__}: {exc}"}
        output["pipeline_summary"] = {
            "snapshots_processed": len(feed.symbols), "zones_total": zone_count,
            "anomalies_total": anomaly_count, "strategy_results": dict(strategy_results),
        }
        all_info = await feed._get_json(feed.rest_base, "/fapi/v1/exchangeInfo")
        outside = next((row["symbol"] for row in all_info.get("symbols", [])
                        if row.get("status") == "TRADING" and row.get("contractType") == "PERPETUAL"
                        and row.get("quoteAsset") == "USDT" and row["symbol"] not in feed.symbols), None)
        if outside:
            try:
                on_demand = await feed.on_demand_rest(outside)
                output["on_demand"] = {"symbol": on_demand.symbol,
                                       "closed_1m_bars": len(on_demand.candles_1m or ())}
            except Exception as exc:
                output["on_demand"] = {"symbol": outside, "error": f"{type(exc).__name__}: {exc}"}
        output["signal_book_open_trades"] = len(signal_book._trades)
    output["ended_at_ms"] = _now_ms()
    if report_path is not None:
        report_path.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
    return output


async def _analyze(snapshot: Any, feed: BinanceFeed, external: Any,
                   signal_book: SignalBook, executor: DryRunDemoExecutor, repo: SQLiteRepo,
                   *, summary_only: bool = False) -> dict[str, Any]:
    positions = getattr(external, "hyperliquid_positions", external)
    selection = LevelEngine().build(snapshot)
    snapshot = replace(snapshot, zones=selection.zones)
    if repo is not None:
        await repo.replace_active_zones(snapshot.symbol, selection.zones)
    candles = snapshot.candles_1m or ()
    returns = tuple((b.close - a.close) / a.close for a, b in zip(candles, candles[1:]) if a.close > 0)
    flows = feed.store.flow_points(snapshot.symbol, as_of_ms=snapshot.as_of_ms)
    oi_points = [(point.ts_ms, point.oi_usd) for point in flows if point.oi_usd is not None]
    oi_changes = tuple(
        (current - previous) / previous
        for (_, previous), (_, current) in zip(oi_points, oi_points[1:])
        if previous is not None and current is not None and previous > 0
    )
    anomaly_frame = AnomalyFrame(snapshot, price_change=returns[-1] if returns else None,
                                 price_history=returns[:-1] if len(returns) > 1 else None,
                                 oi_delta_pct=oi_changes[-1] if oi_changes else None,
                                 oi_history=oi_changes[:-1] if len(oi_changes) > 1 else None)
    anomalies = AnomalyDetector().detect(anomaly_frame, selection.zones)
    if repo is not None:
        for anomaly in anomalies:
            if anomaly.nearest_zone_id is not None:
                nearest_zone = next((zone for zone in selection.zones
                                     if zone.zone_id == anomaly.nearest_zone_id), None)
                if nearest_zone is not None:
                    await repo.upsert_zone(nearest_zone)
            await repo.write_anomaly(AnomalyEvent(
                anomaly.event_id, anomaly.symbol, anomaly.ts_ms, anomaly.kind,
                anomaly.z_score, anomaly.value_usd, anomaly.nearest_zone_id,
                anomaly.nearest_zone_label, anomaly.in_zone, anomaly.zone_distance_atr,
            ))
    books = feed.store.latest_book(snapshot.symbol, as_of_ms=snapshot.as_of_ms)
    bid = books.bids[0][0] if books and books.bids else None
    ask = books.asks[0][0] if books and books.asks else None
    depth = books.asks if books else None
    friction = estimate_friction(snapshot.price, bid, ask, depth, 1000.0) if snapshot.price else None
    cex = cex_input_from_oi_history(
        flows, reference_price=snapshot.price, as_of_ms=snapshot.as_of_ms,
        price_history=candles, price_bar_ms=60_000,
    )
    liq = LiquidationMapEngine().build(as_of_ms=snapshot.as_of_ms, reference_price=snapshot.price,
                                      hyperliquid_positions=positions, cex=cex, tick_size=snapshot.tick_size,
                                      atr_1h=snapshot.atr_1h, symbol=snapshot.symbol)
    decisions = []
    strategy_results: Counter[str] = Counter()
    strategy_results_by_strategy: dict[str, Counter[str]] = {}
    degraded_fields_by_strategy: dict[str, Counter[str]] = {}
    spot_rows = [point.spot_cvd for point in flows if point.spot_cvd is not None]
    futures_rows = [point.futures_cvd for point in flows if point.futures_cvd is not None]
    oi_rows = [point.oi_usd for point in flows if point.oi_usd is not None]
    spot_direction = _sign(spot_rows[-1] - spot_rows[-2]) if len(spot_rows) >= 2 else None
    futures_direction = _sign(futures_rows[-1] - futures_rows[-2]) if len(futures_rows) >= 2 else None
    oi_change_pct = ((oi_rows[-1] - oi_rows[-2]) / oi_rows[-2]
                     if len(oi_rows) >= 2 and oi_rows[-2] > 0 else None)
    bars_15m = snapshot.candles_15m or ()
    volumes = [candle.quote_volume for candle in bars_15m if candle.quote_volume is not None]
    rvol = (volumes[-1] / (sum(volumes[-21:-1]) / len(volumes[-21:-1]))
            if len(volumes) >= 21 and sum(volumes[-21:-1]) > 0 else None)
    price_up_oi_down = None
    if oi_change_pct is not None and len(bars_15m) >= 2:
        price_up_oi_down = bars_15m[-1].close > bars_15m[-2].close and oi_change_pct < 0
    bars_4h = tuple(bar for bar in (snapshot.candles_4h or ())
                    if bar.ts_ms + 14_400_000 <= snapshot.as_of_ms)
    fresh_counter_sfp_4h = None
    if bars_4h:
        fresh_counter_sfp_4h = any(
            (bar.low < zone.low and bar.close > zone.low)
            or (bar.high > zone.high and bar.close < zone.high)
            for bar in bars_4h[-3:] for zone in selection.zones if zone.score >= 5
        )
    pattern = detect_pattern_expansion(snapshot)
    macro = getattr(external, "macro", {}) or {}
    macro_as_of_ms = getattr(external, "as_of_ms", None)
    macro_distance = _next_macro_event_distance_min(macro, macro_as_of_ms, snapshot.as_of_ms)
    dryrun_count = 0
    for zone in selection.zones:
        context = StrategyContext(snapshot, zone, {
            "5m": snapshot.candles_5m or (), "15m": snapshot.candles_15m or (),
            "1h": snapshot.candles_1h or (), "4h": snapshot.candles_4h or (),
        }, selection.zones, friction, rvol=rvol, oi_change_pct=oi_change_pct,
            price_up_oi_down=price_up_oi_down, spot_cvd_direction=spot_direction,
            futures_cvd_direction=futures_direction,
            fresh_counter_sfp_4h=fresh_counter_sfp_4h,
            macro_event_distance_min=macro_distance,
            pattern_type=pattern.pattern_type,
            pattern_confirmed_at=pattern.confirmed_at_ms,
            pattern_compression=pattern.compression,
            pattern_boundary=pattern.boundary,
            pattern_stop=pattern.stop,
            pattern_detection_complete=pattern.complete,
            has_spot_market=snapshot.has_spot_market)
        for strategy in ("SFP_REVERSAL", "TREND_BREAKOUT", "ABSORPTION_BOUNCE", "PATTERN_EXPANSION"):
            decision = evaluate_strategy(strategy, context)
            result_code = decision.reject_reason or ("MATCHED" if decision.matched else "NO_MATCH")
            strategy_results[result_code] += 1
            strategy_results_by_strategy.setdefault(strategy, Counter())[result_code] += 1
            if decision.reject_reason == "DATA_DEGRADED":
                fields = decision.missing_fields or ("unspecified",)
                degraded_fields_by_strategy.setdefault(strategy, Counter()).update(fields)
            decisions.append({"strategy": strategy, "zone_id": zone.zone_id,
                              "matched": decision.matched, "reason": decision.reject_reason_ru or decision.reject_reason,
                              "missing_fields": list(decision.missing_fields)})
            if decision.plan is not None:
                existing = await repo.get_signal(decision.plan.signal_id)
                if existing is None:
                    await repo.upsert_zone(zone)
                    await repo.create_signal(decision.plan, snapshot_ref=f"as_of_ms:{snapshot.as_of_ms}")
                if decision.plan.state == "PENDING" and existing is None:
                    await executor.execute(decision.plan)
                    dryrun_count += 1
    result = {
        "zone_count": len(selection.zones), "anomaly_count": len(anomalies),
        "strategy_results": dict(strategy_results),
        "strategy_results_by_strategy": {
            strategy: dict(counts) for strategy, counts in strategy_results_by_strategy.items()
        },
        "degraded_fields_by_strategy": {
            strategy: dict(counts) for strategy, counts in degraded_fields_by_strategy.items()
        },
    }
    if summary_only:
        return result
    result.update({
        "price": snapshot.price,
        "spot_cvd": snapshot.spot_cvd,
        "futures_cvd": snapshot.futures_cvd,
        "oi_usd": snapshot.oi_usd,
        "orderbook_available": snapshot.bids is not None and snapshot.asks is not None,
        "orderbook_ts_ms": snapshot.orderbook_ts_ms,
        "zones": [{"zone_id": zone.zone_id, "low": zone.low, "high": zone.high,
                   "score": zone.score, "tags": list(zone.tags), "sources": list(zone.sources)}
                  for zone in selection.zones],
        "corridor": {"is_narrow": selection.is_narrow_corridor,
                     "reason": selection.corridor.reason},
        "anomalies": [{"kind": anomaly.kind, "z_score": anomaly.z_score,
                        "in_zone": anomaly.in_zone, "nearest_zone_id": anomaly.nearest_zone_id}
                       for anomaly in anomalies],
        "liquidation": {"top_magnet": asdict(liq.top_magnet) if liq.top_magnet else None,
                        "bottom_magnet": asdict(liq.bottom_magnet) if liq.bottom_magnet else None,
                        "cascade_threshold": liq.cascade_threshold,
                        "hyperliquid_available": liq.hyperliquid_fact is not None,
                        "cex_available": liq.cex_est is not None},
        "strategies": decisions,
        "dryrun_receipts": dryrun_count,
    })
    return result


def _next_macro_event_distance_min(
    macro: Mapping[str, Any], external_as_of_ms: Optional[int], as_of_ms: int,
) -> Optional[float]:
    if external_as_of_ms is None or external_as_of_ms > as_of_ms:
        return None
    events = macro.get("macro_calendar")
    if not isinstance(events, list):
        return None
    distances = [abs(int(event["ts_ms"]) - as_of_ms) / 60_000
                 for event in events if isinstance(event, dict)
                 and isinstance(event.get("ts_ms"), (int, float)) and event["ts_ms"] > 0]
    return min(distances) if distances else None


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


def _sign(value: float) -> int:
    return 1 if value > 0 else -1 if value < 0 else 0


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=float, default=150.0)
    parser.add_argument("--db", type=Path, default=Path("/tmp/test_v2_soak.db"))
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    try:
        import uvloop
        uvloop.install()
    except ImportError:
        pass
    result = asyncio.run(_run(args.duration, args.db, args.report))
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
