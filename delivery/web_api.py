"""FastAPI read API for EdgeHunter v2 RAM snapshots and isolated WAL storage."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import sqlite3
import time
from contextlib import asynccontextmanager
from contextlib import suppress
from dataclasses import asdict, is_dataclass, replace
from pathlib import Path
from typing import Any, Callable, Mapping, Optional

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles

from core.friction import estimate_friction
from core.types import MarketSnapshot
from data.external_feeds import MACRO_SOURCES
from engine.anomalies import AnomalyDetector, AnomalyFrame
from engine.levels import LevelEngine
from engine.liq_map import LiquidationMapEngine, cex_input_from_oi_history
from execution.signal_book import evaluate_ab
from snapshot.store import TIMEFRAME_MS
from strategies.fsm import REJECT_REASONS_RU
from strategies.post_impulse import analyze_post_impulse
from strategies.market_context import flow_confirmation, htf_regime
from strategies.patterns import detect_pattern_expansion
from strategies.rules import StrategyContext, evaluate_strategy

logger = logging.getLogger(__name__)

ROOT = Path(__file__).resolve().parents[1]
STATIC = Path(__file__).resolve().parent / "static"
STAGES = ("FORMING", "PENDING", "IN_TRADE", "OUTCOME", "MISSED", "EXPIRED", "INVALIDATED")
STRATEGIES = ("SFP_REVERSAL", "TREND_BREAKOUT", "ABSORPTION_BOUNCE", "PATTERN_EXPANSION")
TIMEFRAME_NAMES = {"1m": "candles_1m", "5m": "candles_5m", "15m": "candles_15m",
                   "1h": "candles_1h", "4h": "candles_4h", "1d": "candles_1d", "1w": "candles_1w"}


class ReadOnlySQLitePool:
    """Two persistent read-only SQLite connections, independent of repository writes."""

    def __init__(self, path: str | Path, *, size: int = 2) -> None:
        self.path = Path(path)
        self.size = size
        self._available: asyncio.LifoQueue[sqlite3.Connection] = asyncio.LifoQueue(size)
        self._connections: list[sqlite3.Connection] = []
        self._queries: set[asyncio.Task[list[dict[str, Any]]]] = set()
        self._closing = False

    async def open(self) -> None:
        self._closing = False
        await asyncio.to_thread(self.path.parent.mkdir, parents=True, exist_ok=True)
        for _ in range(self.size):
            connection = await asyncio.to_thread(self._open_sync)
            self._connections.append(connection)
            self._available.put_nowait(connection)

    def _open_sync(self) -> sqlite3.Connection:
        connection = sqlite3.connect(f"file:{self.path.resolve()}?mode=ro", uri=True,
                                     timeout=5, check_same_thread=False)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only=ON")
        connection.execute("PRAGMA busy_timeout=5000")
        return connection

    async def fetch_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        if self._closing:
            raise RuntimeError("Read-only SQLite pool is closing")
        query = asyncio.create_task(self._query(sql, params))
        self._queries.add(query)
        query.add_done_callback(self._query_finished)
        # Cancelling an HTTP or refresh task does not stop sqlite3 in the worker thread.
        return await asyncio.shield(query)

    def _query_finished(self, query: asyncio.Task[list[dict[str, Any]]]) -> None:
        self._queries.discard(query)
        if not query.cancelled():
            query.exception()

    async def _query(self, sql: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        connection = await self._available.get()
        try:
            return await asyncio.to_thread(self._fetch_sync, connection, sql, params)
        finally:
            self._available.put_nowait(connection)

    @staticmethod
    def _fetch_sync(connection: sqlite3.Connection, sql: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        return [dict(row) for row in connection.execute(sql, params).fetchall()]

    async def close(self) -> None:
        self._closing = True
        await asyncio.gather(*(asyncio.shield(query) for query in self._queries), return_exceptions=True)
        connections, self._connections = self._connections, []
        for _ in connections:
            self._available.get_nowait()
        await asyncio.gather(*(asyncio.to_thread(connection.close) for connection in connections))

    async def pragma(self, sql: str) -> Any:
        rows = await self.fetch_all(sql)
        return next(iter(rows[0].values()), None) if rows else None


def create_app(
    *,
    db_path: str | Path = "data/edgehunter_v2_clean.db",
    feed: Any = None,
    external_snapshot: Any = None,
    snapshot_provider: Optional[Callable[[str], Any]] = None,
    reject_diagnostics: Any = None,
    runtime_errors: Optional[dict[str, int]] = None,
    integrations: Optional[dict[str, Any]] = None,
    screener_write_token: str = "",
    screener_snapshot_max_age_ms: int | None = None,
    pump_dump_engine: Any = None,
    initialize_db: bool = True,
) -> FastAPI:
    from storage.sqlite_repo import SQLiteRepo

    repository = SQLiteRepo(db_path)
    pool = ReadOnlySQLitePool(db_path, size=2)
    started = time.monotonic()
    parquet_root = Path(os.getenv("EDGEHUNTER_PARQUET_DIR", "data/parquet"))
    wal_path = pool.path.with_name(pool.path.name + "-wal")

    async def refresh_health_cache() -> None:
        while True:
            app.state.health_resources = await asyncio.to_thread(
                lambda: {"rss_bytes": _rss_bytes(), "wal_bytes": _size(wal_path)}
            )
            await asyncio.sleep(10)

    async def refresh_parquet_cache() -> None:
        while True:
            counts = await asyncio.to_thread(_parquet_stats, parquet_root)
            app.state.health_parquet = {**counts, "counted_at_ms": _now_ms()}
            await asyncio.sleep(300)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if initialize_db:
            await repository.initialize()
        await pool.open()
        app.state.repository = repository
        app.state.read_pool = pool
        app.state.feed = feed
        app.state.external_snapshot = external_snapshot
        app.state.started_monotonic = started
        app.state.snapshot_provider = snapshot_provider
        app.state.reject_diagnostics = reject_diagnostics
        app.state.runtime_errors = runtime_errors if runtime_errors is not None else {}
        app.state.integrations = integrations if integrations is not None else {}
        app.state.screener_write_token = screener_write_token
        app.state.pump_dump_engine = pump_dump_engine
        app.state.ws_clients = set()
        app.state.scalp_cache = None
        try:
            app.state.health_journal = await pool.pragma("PRAGMA journal_mode")
        except sqlite3.Error:
            app.state.health_journal = None
        tasks = [
            asyncio.create_task(refresh_health_cache(), name="health-resources"),
            asyncio.create_task(refresh_parquet_cache(), name="health-parquet"),
        ]
        if feed is not None:
            tasks.append(asyncio.create_task(refresh_scalp_cache(), name="scalp-map-refresh"))
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with suppress(asyncio.CancelledError):
                    await task
            await pool.close()

    app = FastAPI(title="EdgeHunter v2", version="2.0", lifespan=lifespan)
    app.state.repository = repository
    app.state.read_pool = pool
    app.state.screener_snapshot_max_age_ms = screener_snapshot_max_age_ms
    app.state.feed = feed
    app.state.external_snapshot = external_snapshot
    app.state.started_monotonic = started
    app.state.snapshot_provider = snapshot_provider
    app.state.reject_diagnostics = reject_diagnostics
    app.state.runtime_errors = runtime_errors if runtime_errors is not None else {}
    app.state.integrations = integrations if integrations is not None else {}
    app.state.screener_write_token = screener_write_token
    app.state.pump_dump_engine = pump_dump_engine
    app.state.ws_clients = set()
    app.state.scalp_cache = None
    app.state.health_journal = None
    app.state.health_resources = {"rss_bytes": None, "wal_bytes": None}
    app.state.health_parquet = {"available": None, "files": None, "counted_at_ms": None}
    app.mount("/static", StaticFiles(directory=STATIC, check_dir=False), name="static")
    from delivery.screener_api import router as screener_router
    app.include_router(screener_router)

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(STATIC / "index.html")

    @app.get("/favicon.ico", include_in_schema=False)
    async def favicon() -> Response:
        return Response(status_code=204)

    @app.get("/api/health")
    async def health() -> dict[str, Any]:
        stats = _feed_stats(app.state.feed)
        journal = app.state.health_journal
        wal_status = str(journal).lower() == "wal"
        resources = app.state.health_resources
        feed_running = app.state.feed is not None
        external = app.state.external_snapshot
        quality = None if not feed_running else bool(
            stats.get("symbols_loaded", 0) > 0 and stats.get("decode_errors", 0) == 0
        )
        return _safe({
            "status": "ok" if wal_status else "degraded",
            "ok": wal_status,
            "data_quality_ok": quality,
            "rss_bytes": resources["rss_bytes"],
            "uptime_sec": round(time.monotonic() - app.state.started_monotonic, 3),
            "picows_uptime_seconds": stats.get("ws_uptime_s"),
            "ws_reconnects": stats.get("ws_reconnects"),
            "external_feed_errors": getattr(external, "external_feed_errors", None),
            "ws_lag_ms": stats.get("latest_ws_delay_ms"),
            "ws_connections": stats.get("ws_connections"),
            "ws_decode_errors": stats.get("decode_errors"),
            "ws_stream_errors": stats.get("ws_stream_errors", 0),
            "rest_poll_errors": stats.get("rest_poll_errors", 0),
            "runtime_errors": dict(app.state.runtime_errors),
            "symbols_loaded": stats.get("symbols_loaded"),
            "spot_symbols_loaded": stats.get("spot_symbols_loaded"),
            "spot_symbols_missing": stats.get("spot_symbols_missing"),
            "integrations": dict(app.state.integrations),
            "sqlite_wal": {"mode": journal, "ok": wal_status,
                           "wal_bytes": resources["wal_bytes"]},
            "parquet": app.state.health_parquet,
        })

    @app.get("/api/market-venues")
    async def market_venues() -> dict[str, Any]:
        venue_stats = getattr(app.state.feed, "venue_stats", None)
        return {"venues": venue_stats() if venue_stats else {}}

    @app.get("/api/market-derivatives")
    async def market_derivatives(symbol: str = "BTCUSDT") -> dict[str, Any]:
        symbol = _normalize_symbol(symbol)
        store = getattr(app.state.feed, "store", None)
        data = store.derivatives(symbol, as_of_ms=_now_ms()) if store is not None else None
        return _safe({"symbol": symbol, "aggregate": data})

    @app.get("/api/macro")
    async def macro() -> dict[str, Any]:
        snap = app.state.external_snapshot
        data = dict(getattr(snap, "macro", {}) or {})
        for key in ("US10Y", "DXY", "USDJPY", "Gold", "Oil", "Nasdaq", "SPY", "VIX", "ETF_flows"):
            data.setdefault(key, None)
        now_ms = int(time.time() * 1000)
        events = await app.state.read_pool.fetch_all(
            "SELECT event_id,ts_ms,currency,event_name,impact,forecast,previous,actual FROM macro_events WHERE ts_ms >= ? ORDER BY ts_ms LIMIT 50",
            (now_ms,),
        )
        macro_payload = data.get("macro_calendar")
        if isinstance(macro_payload, list):
            events.extend(row for row in macro_payload if isinstance(row, dict)
                          and isinstance(row.get("ts_ms"), (int, float))
                          and row["ts_ms"] >= now_ms)
            events.sort(key=lambda row: row["ts_ms"])
        upcoming = events[0] if events else None
        in_window = bool(upcoming and upcoming["ts_ms"] - 30 * 60_000 <= now_ms <= upcoming["ts_ms"] + 15 * 60_000)
        return _safe({"metrics": data, "sources": MACRO_SOURCES, "calendar": upcoming, "macro_window": in_window,
                      "as_of_ms": getattr(snap, "as_of_ms", None)})

    async def make_coin(symbol: str, timeframe: str, direction: str) -> dict[str, Any]:
        symbol = _normalize_symbol(symbol)
        if timeframe not in TIMEFRAME_MS:
            raise HTTPException(422, detail="Неизвестный таймфрейм")
        feed_obj = app.state.feed
        provider = app.state.snapshot_provider
        if provider is not None:
            snapshot = provider(symbol)
            if asyncio.iscoroutine(snapshot):
                snapshot = await snapshot
        elif feed_obj is not None and symbol in feed_obj.store.symbols:
            snapshot = feed_obj.store.build_snapshot(symbol, as_of_ms=_now_ms())
        elif feed_obj is not None:
            try:
                snapshot = await feed_obj.on_demand_rest(symbol)
            except ValueError as exc:
                raise HTTPException(404, detail=str(exc)) from exc
            except Exception as exc:
                raise HTTPException(503, detail="Binance Futures feed недоступен") from exc
        else:
            raise HTTPException(503, detail="Рыночный feed пока не запущен")
        if not isinstance(snapshot, MarketSnapshot):
            raise HTTPException(503, detail="Нет валидного MarketSnapshot")
        selection = await asyncio.to_thread(LevelEngine().build, snapshot)
        zones = selection.zones
        snapshot = replace(snapshot, zones=zones)
        flows = ()
        if feed_obj is not None:
            flows = feed_obj.store.flow_points(symbol, as_of_ms=snapshot.as_of_ms)
        oi = [(row.ts_ms, row.oi_usd) for row in flows if row.oi_usd is not None]
        changes = tuple((right - left) / left for (_, left), (_, right) in zip(oi, oi[1:]) if left > 0)
        bars = snapshot.candles_1m or ()
        returns = tuple((right.close - left.close) / left.close for left, right in zip(bars, bars[1:]) if left.close > 0)
        anomaly_rows = AnomalyDetector().detect(AnomalyFrame(
            snapshot, returns[-1] if returns else None, returns[:-1] if len(returns) > 1 else None,
            changes[-1] if changes else None, changes[:-1] if len(changes) > 1 else None,
        ), zones)
        bid = snapshot.bids[0][0] if snapshot.bids else None
        ask = snapshot.asks[0][0] if snapshot.asks else None
        friction = estimate_friction(snapshot.price, bid, ask, snapshot.asks, 1000.0,
                                     funding_8h=snapshot.funding_rate) if snapshot.price else None
        cex = cex_input_from_oi_history(
            flows, reference_price=snapshot.price, as_of_ms=snapshot.as_of_ms,
            price_history=bars, price_bar_ms=60_000,
        )
        external = app.state.external_snapshot
        positions = getattr(external, "hyperliquid_positions", None)
        liq = LiquidationMapEngine().build(as_of_ms=snapshot.as_of_ms, reference_price=snapshot.price,
                                            hyperliquid_positions=positions, cex=cex,
                                            tick_size=snapshot.tick_size, atr_1h=snapshot.atr_1h,
                                            symbol=snapshot.symbol)
        decisions = []
        store = getattr(feed_obj, "store", None)
        oi_history = store.oi_points(symbol, as_of_ms=snapshot.as_of_ms) if store else ()
        flow = flow_confirmation(snapshot, flows, oi_history=oi_history)
        pattern = detect_pattern_expansion(snapshot)
        regime = htf_regime(snapshot)
        macro_distance = _macro_event_distance(external, snapshot.as_of_ms)
        for zone in zones:
            ctx = StrategyContext(snapshot, zone, {tf: getattr(snapshot, key) or ()
                for tf, key in (("5m", "candles_5m"), ("15m", "candles_15m"),
                                ("1h", "candles_1h"), ("4h", "candles_4h"))}, zones, friction,
                oi_change_pct=flow.oi_change_pct, price_up_oi_down=flow.price_up_oi_down,
                rvol=flow.rvol, spot_cvd_direction=flow.spot_cvd_direction,
                futures_cvd_direction=flow.futures_cvd_direction, delta_flip_direction=flow.delta_flip_direction,
                has_spot_market=snapshot.has_spot_market,
                macro_event_distance_min=macro_distance,
                pattern_type=pattern.pattern_type,
                pattern_confirmed_at=pattern.confirmed_at_ms,
                pattern_compression=pattern.compression,
                pattern_boundary=pattern.boundary,
                pattern_stop=pattern.stop,
                pattern_detection_complete=pattern.complete, regime=regime)
            for strategy in STRATEGIES:
                decision = evaluate_strategy(strategy, ctx)
                if decision.direction in (None, direction):
                    blocker = await repository.signal_blocker(zone, decision.plan) if decision.plan else None
                    decisions.append({"strategy_id": strategy, "direction": decision.direction,
                                      "matched": decision.matched,
                                      "plan": asdict(decision.plan) if decision.plan and not blocker else None,
                                      "reject_reason": blocker or decision.reject_reason,
                                      "reject_reason_ru": REJECT_REASONS_RU.get(blocker) if blocker else decision.reject_reason_ru,
                                      "missing_fields": list(decision.missing_fields)})
        scenario = next((row for row in decisions if row["plan"] is not None), None)
        if scenario is None:
            scenario = next((row for row in decisions if row["matched"] and row["reject_reason_ru"]), None)
        series = getattr(snapshot, TIMEFRAME_NAMES[timeframe]) or ()
        post_impulse = _post_impulse(snapshot)
        derivatives = store.derivatives(symbol, as_of_ms=snapshot.as_of_ms) if store else None
        events = store.liquidation_points(symbol, as_of_ms=snapshot.as_of_ms) if store else ()
        return _safe({
            "symbol": symbol, "timeframe": timeframe, "as_of_ms": snapshot.as_of_ms,
            "price": snapshot.price, "tick_size": snapshot.tick_size,
            "has_spot_market": snapshot.has_spot_market,
            "candles": [asdict(candle) for candle in series],
            "zones": [asdict(zone) for zone in zones], "zone_diagnostics": asdict(selection),
            "scenario": scenario, "scenario_direction": direction, "htf_regime": asdict(regime),
            "friction": asdict(friction) if friction else None,
            "checklist": {"price": snapshot.price is not None, "atr": snapshot.atr_15m is not None,
                          "orderbook": snapshot.bids is not None and snapshot.asks is not None,
                          "oi": flow.oi_change_pct is not None, "friction": friction is not None},
            "derivatives": derivatives, "flow_anchor_issues": flow.anchor_issues,
            "secondary_market": getattr(feed_obj, "secondary_market", lambda _: {})(symbol),
            "liquidation": {**asdict(liq), "observed_events": [
                {"ts_ms": event.ts_ms, "venue": event.venue, "side": event.side,
                 "price": event.price, "notional_usd": event.notional_usd}
                for event in events if event.venue
            ]},
            "flows": [{"ts_ms": row.ts_ms, "oi_usd": row.oi_usd, "spot_cvd": row.spot_cvd,
                       "futures_cvd": row.futures_cvd} for row in flows[-500:]],
            "oi_history": [{"ts_ms": row.ts_ms, "oi_usd": row.oi_usd}
                           for row in oi_history],
            "anomalies": [asdict(event) for event in anomaly_rows],
            "post_impulse": asdict(post_impulse) if post_impulse is not None else None,
        })

    @app.get("/api/coin")
    async def coin(symbol: str = Query("BTCUSDT", min_length=2, max_length=40),
                   tf: str = "15m", direction: str = "LONG") -> dict[str, Any]:
        direction = direction.upper()
        if direction not in {"LONG", "SHORT"}:
            raise HTTPException(422, detail="direction должен быть LONG или SHORT")
        return await make_coin(symbol, tf, direction)

    @app.get("/api/funnel")
    async def funnel() -> dict[str, Any]:
        rows = await app.state.read_pool.fetch_all(
            "SELECT signal_id,symbol,strategy_id,direction,state,formed_at_ms,triggered_at_ms,entered_at_ms,closed_at_ms,entry_price,sl_price,tp1_price,tp2_price,cost_pct,rr_net,zone_id,reject_reason FROM signals ORDER BY formed_at_ms DESC LIMIT 1000"
        )
        for row in rows:
            row["reject_reason_ru"] = REJECT_REASONS_RU.get(row.get("reject_reason"), row.get("reject_reason"))
        grouped = {state: [row for row in rows if row["state"] == state] for state in STAGES}
        diagnostics = (app.state.reject_diagnostics.snapshot(as_of_ms=_now_ms())
                       if app.state.reject_diagnostics is not None else None)
        return _safe({"items": rows, "stages": grouped,
                      "diagnostics": diagnostics, "reject_summary": diagnostics})

    @app.get("/api/anomalies")
    async def anomalies(filter: str = "AT_ZONE", limit: int = Query(200, ge=1, le=1000)) -> dict[str, Any]:
        if filter not in {"AT_ZONE", "VACUUM", "ALL"}:
            raise HTTPException(422, detail="filter должен быть AT_ZONE, VACUUM или ALL")
        rows = await app.state.read_pool.fetch_all(
            "SELECT event_id,symbol,ts_ms,kind,z_score,value_usd,near_zone_id,near_zone_label,in_zone,zone_distance_atr FROM anomalies ORDER BY ts_ms DESC LIMIT ?",
            (limit,),
        )
        if filter == "AT_ZONE":
            rows = [row for row in rows if row["in_zone"] == 1]
        elif filter == "VACUUM":
            rows = [row for row in rows if row["in_zone"] == 0]
        return _safe({"filter": filter, "items": rows})

    async def refresh_scalp_cache() -> None:
        while True:
            try:
                signals = await pool.fetch_all(
                    "SELECT symbol,state FROM signals WHERE state IN ('FORMING','PENDING','IN_TRADE') "
                    "ORDER BY formed_at_ms DESC"
                )
                stages = {}
                for row in signals:
                    stages.setdefault(row["symbol"], row["state"])
                positions = getattr(app.state.external_snapshot, "hyperliquid_positions", None)
                items = []
                for symbol in feed.symbols:
                    store = feed.store.copy_symbol(symbol)
                    item = await asyncio.to_thread(_scalp_item, store, symbol, stages, positions, _now_ms())
                    items.append(item)
                app.state.scalp_cache = _safe({"items": items})
            except Exception:
                logger.exception("Scalp map refresh failed")
            await asyncio.sleep(30)

    @app.get("/api/scalp-map")
    async def scalp_map() -> dict[str, Any]:
        return app.state.scalp_cache or {"items": []}

    @app.get("/api/pump-dump")
    async def pump_dump() -> dict[str, Any]:
        engine = app.state.pump_dump_engine
        phases = []
        if engine is not None:
            for sym, st in sorted(engine.states.items()):
                if st.phase != "NEUTRAL":
                    pump_pct = (
                        ((st.impulse_high - st.base_price) / st.base_price * 100.0)
                        if st.impulse_high and st.base_price and st.base_price > 0 else 0.0
                    )
                    phases.append({
                        "symbol": sym, "phase": st.phase, "base_price": st.base_price,
                        "range_low": st.range_low, "range_high": st.range_high,
                        "impulse_high": st.impulse_high, "imp_vwap": st.imp_vwap,
                        "imp_poc": st.imp_poc, "mss_level": st.last_protected_hl,
                        "pump_pct": pump_pct,
                    })
        signals = await app.state.read_pool.fetch_all(
            "SELECT * FROM pump_dump_signals ORDER BY ts_ms DESC LIMIT 100"
        )
        outcomes = await app.state.read_pool.fetch_all(
            "SELECT * FROM pump_dump_outcomes ORDER BY evaluated_at_ms DESC LIMIT 200"
        )
        by_sig: dict[str, dict[str, Any]] = {}
        for row in outcomes:
            by_sig.setdefault(row["signal_id"], {})[row["horizon"]] = {
                "mfe_pct": row["mfe_pct"], "mae_pct": row["mae_pct"],
                "ret_close_pct": row["ret_close_pct"], "failure_tag": row["failure_tag"],
            }
        for sig in signals:
            sig["outcomes"] = by_sig.get(sig["signal_id"], {})
        return _safe({"phases": phases, "signals": signals, "config_hash": engine.config.config_hash if engine else None})

    @app.get("/api/liquidations")
    async def liquidations(symbol: str = "BTCUSDT") -> dict[str, Any]:
        coin_data = await make_coin(symbol, "15m", "LONG")
        return {"symbol": coin_data["symbol"], "as_of_ms": coin_data["as_of_ms"],
                **coin_data["liquidation"]}

    @app.get("/api/stats")
    async def stats() -> dict[str, Any]:
        outcomes = await app.state.read_pool.fetch_all(
            "SELECT o.signal_id,s.strategy_id,o.track_a_r,o.track_b_r,o.be_whipsaw_flag,o.mfe_r,o.mae_r,o.vst_order_id,o.vst_fill_px,o.vst_slippage_bps,o.vst_pnl_usdt,o.track_a_exit_ts_ms,o.track_b_exit_ts_ms FROM outcomes_ab o JOIN signals s ON s.signal_id=o.signal_id ORDER BY COALESCE(o.track_b_exit_ts_ms,o.track_a_exit_ts_ms)"
        )
        by_strategy: dict[str, list[dict[str, Any]]] = {strategy: [] for strategy in STRATEGIES}
        equity = []
        running = 0.0
        for row in outcomes:
            by_strategy.setdefault(row["strategy_id"], []).append(row)
            b_pnl = row.get("track_b_r")
            if b_pnl is not None:
                running += float(b_pnl)
                equity.append({"ts_ms": row.get("track_b_exit_ts_ms"), "r_cumulative": running})
        strategy_stats = {}
        for strategy, rows in by_strategy.items():
            deltas = [row["track_b_r"] - row["track_a_r"] for row in rows
                      if row.get("track_a_r") is not None and row.get("track_b_r") is not None]
            verdict = evaluate_ab(deltas, resamples=2000) if deltas else evaluate_ab((), resamples=1)
            whipsaws = sum(int(row.get("be_whipsaw_flag") or 0) for row in rows)
            strategy_stats[strategy] = {"n": len(rows), "track_a_mean_r": _mean(row.get("track_a_r") for row in rows),
                "track_b_mean_r": _mean(row.get("track_b_r") for row in rows),
                "delta_mean": verdict.delta_mean, "bca_95_ci": [verdict.ci_low, verdict.ci_high],
                "p_value": verdict.p_value, "status": verdict.status,
                "be_whipsaw_rate": whipsaws / len(rows) if rows else None,
                "mfe_r_mean": _mean(row.get("mfe_r") for row in rows),
                "mae_r_mean": _mean(row.get("mae_r") for row in rows)}
        journal = await app.state.read_pool.fetch_all(
            "SELECT signal_id,order_id,state,fill_price,submission_json,completion_json FROM vst_demo_orders"
        )
        vst = _vst_summary(outcomes, journal)
        diagnostics = (app.state.reject_diagnostics.snapshot(as_of_ms=_now_ms())
                       if app.state.reject_diagnostics is not None else None)
        return _safe({"strategies": strategy_stats, "equity_curve": equity,
                      "paired_tracks": {"count": len(outcomes), "bca": "95%", "methods": "paired BCa bootstrap + sign-flip permutation",
                                        "be_whipsaw_rate": sum(int(row.get("be_whipsaw_flag") or 0) for row in outcomes) / len(outcomes) if outcomes else None},
                      "bingx_vst": vst,
                      "reject_summary": diagnostics})

    @app.websocket("/ws/live")
    async def ws_live(websocket: WebSocket) -> None:
        await websocket.accept()
        app.state.ws_clients.add(websocket)
        previous_messages = -1
        try:
            while True:
                feed_obj = app.state.feed
                stats = _feed_stats(feed_obj)
                count = stats.get("ws_messages", 0)
                payload: dict[str, Any] = {"type": "heartbeat", "as_of_ms": _now_ms(),
                                           "ws_messages": count, "ws_lag_ms": stats.get("latest_ws_delay_ms")}
                if feed_obj is not None and count != previous_messages:
                    payload["type"] = "market_update"
                    payload["candles"] = []
                    for symbol in feed_obj.symbols[:70]:
                        update_as_of = _now_ms()
                        market = feed_obj.store.latest_market(symbol)
                        for timeframe, field in TIMEFRAME_NAMES.items():
                            candle = feed_obj.store.latest_candle(symbol, timeframe, as_of_ms=update_as_of)
                            if candle is not None:
                                payload["candles"].append({"symbol": symbol, "timeframe": timeframe,
                                                           **asdict(candle)})
                        payload.setdefault("prices", []).append({"symbol": symbol,
                            "price": market[1] if market is not None else None,
                            "price_ts_ms": market[0] if market is not None else None})
                    payload["funnel_counts"] = await app.state.read_pool.fetch_all(
                        "SELECT state,COUNT(*) AS count FROM signals GROUP BY state"
                    )
                    payload["anomalies"] = await app.state.read_pool.fetch_all(
                        "SELECT event_id,symbol,ts_ms,kind,z_score,near_zone_id FROM anomalies ORDER BY ts_ms DESC LIMIT 20"
                    )
                    previous_messages = count
                await websocket.send_json(_safe(payload))
                await asyncio.sleep(1)
        except WebSocketDisconnect:
            pass
        finally:
            app.state.ws_clients.discard(websocket)

    return app


def _normalize_symbol(symbol: str) -> str:
    value = symbol.upper().replace("/", "").replace(":USDT", "")
    if not value.endswith("USDT") or len(value) <= 4 or not value.isalnum():
        raise HTTPException(422, detail="Ожидается Binance Futures USDT-пара")
    return value


def _macro_event_distance(external: Any, as_of_ms: int) -> Optional[float]:
    if external is None or getattr(external, "as_of_ms", None) is None:
        return None
    if external.as_of_ms > as_of_ms:
        return None
    macro = getattr(external, "macro", {}) or {}
    events = macro.get("macro_calendar") if isinstance(macro, Mapping) else None
    if not isinstance(events, list):
        return None
    distances = [abs(int(event["ts_ms"]) - as_of_ms) / 60_000
                 for event in events if isinstance(event, dict)
                 and isinstance(event.get("ts_ms"), (int, float)) and event["ts_ms"] > 0]
    return min(distances) if distances else None


def _feed_stats(feed: Any) -> dict[str, Any]:
    if feed is None:
        return {}
    stats = getattr(feed, "stats", None)
    return asdict(stats) if is_dataclass(stats) else dict(stats or {})


def _rss_bytes() -> Optional[int]:
    try:
        return int(Path("/proc/self/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, IndexError):
        return None


def _vst_summary(outcomes: list[dict[str, Any]], journal: list[dict[str, Any]]) -> dict[str, Any]:
    orders = {
        row["signal_id"]: (row.get("vst_fill_px") is not None, row.get("vst_pnl_usdt") is not None)
        for row in outcomes if row.get("vst_order_id")
    }
    states: dict[str, int] = {}
    for row in journal:
        states[row["state"]] = states.get(row["state"], 0) + 1
        if not (row["order_id"] or row["submission_json"]):
            continue
        fill, pnl = orders.get(row["signal_id"], (False, False))
        fill |= row["fill_price"] is not None
        for field in ("submission_json", "completion_json"):
            try:
                payload = json.loads(row[field] or "{}")
                order = payload.get("order", payload)
                average = float(order.get("avgPrice") or order.get("fillPrice") or 0)
                fill |= math.isfinite(average) and average > 0
            except (AttributeError, TypeError, ValueError):
                continue
        orders[row["signal_id"]] = fill, pnl
    return {"orders": len(orders), "fill_prices_known": sum(fill for fill, _ in orders.values()),
            "pnl_known": sum(pnl for _, pnl in orders.values()), "journal_states": states}


def _parquet_stats(root: Path) -> dict[str, bool | int | None]:
    def raise_walk_error(error: OSError) -> None:
        raise error

    try:
        count = sum(
            name.endswith(".parquet")
            for _, _, names in os.walk(root, onerror=raise_walk_error)
            for name in names
        )
    except (FileNotFoundError, NotADirectoryError):
        return {"available": False, "files": 0}
    except OSError:
        return {"available": None, "files": None}
    return {"available": True, "files": count}


def _size(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return 0


def _now_ms() -> int:
    return time.time_ns() // 1_000_000




def _post_impulse(snapshot: MarketSnapshot) -> Any:
    bars = snapshot.candles_15m
    if not bars or snapshot.adv_24h is None:
        return None
    volumes = [bar.quote_volume for bar in bars]
    rvol: list[Optional[float]] = []
    for index, volume in enumerate(volumes):
        history = [value for value in volumes[max(0, index - 20):index] if value is not None]
        base = sum(history) / len(history) if history else None
        rvol.append(volume / base if volume is not None and base is not None and base > 0 else None)
    daily = sorted((bar for bar in (snapshot.candles_1d or ())
                    if bar.ts_ms + TIMEFRAME_MS["1d"] <= snapshot.as_of_ms), key=lambda bar: bar.ts_ms)
    trends: list[Optional[str]] = []
    for bar in bars:
        closed_daily = [row for row in daily if row.ts_ms + TIMEFRAME_MS["1d"] <= bar.ts_ms + 900_000]
        if len(closed_daily) < 3:
            trends.append(None)
            continue
        closes = [row.close for row in closed_daily[-5:]]
        mean_close = sum(closes) / len(closes)
        relative = closes[-1] / mean_close - 1 if mean_close > 0 else 0.0
        trends.append("UP" if relative > 0.005 else "DOWN" if relative < -0.005 else "SIDE")
    tier = 1 if snapshot.adv_24h >= 1_000_000_000 else 2 if snapshot.adv_24h >= 100_000_000 else 3
    return analyze_post_impulse(bars, as_of_ms=snapshot.as_of_ms, bar_interval_ms=900_000,
                                impulse_bars=4, tier=tier, rvol=rvol, trend_1d=trends)


def _mean(values: Any) -> Optional[float]:
    finite = [float(value) for value in values if value is not None and math.isfinite(float(value))]
    return sum(finite) / len(finite) if finite else None


def _safe(value: Any) -> Any:
    if is_dataclass(value):
        return _safe(asdict(value))
    if isinstance(value, Mapping):
        return {str(key): _safe(item) for key, item in value.items()}
    if isinstance(value, (tuple, list, set)):
        return [_safe(item) for item in value]
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _scalp_item(store, symbol, stages, positions, as_of_ms):
    snap = store.build_snapshot(symbol, as_of_ms=as_of_ms)
    select = LevelEngine().build(snap)
    distance = min((max(zone.low - snap.price, 0.0, snap.price - zone.high)
                    for zone in select.zones), default=None) if snap.price is not None else None
    flows = store.flow_points(symbol, as_of_ms=snap.as_of_ms)
    oi = [point.oi_usd for point in store.oi_points(symbol, as_of_ms=snap.as_of_ms)
          if point.oi_usd is not None]
    cex = cex_input_from_oi_history(
        flows, reference_price=snap.price, as_of_ms=snap.as_of_ms,
        price_history=snap.candles_1m or (), price_bar_ms=60_000,
    )
    liq = LiquidationMapEngine().build(as_of_ms=snap.as_of_ms, reference_price=snap.price,
        hyperliquid_positions=positions,
        cex=cex, tick_size=snap.tick_size, atr_1h=snap.atr_1h, symbol=snap.symbol)
    volumes = [bar.quote_volume for bar in (snap.candles_15m or ()) if bar.quote_volume is not None]
    rvol = (volumes[-1] / (sum(volumes[-21:-1]) / 20)
            if len(volumes) >= 21 and sum(volumes[-21:-1]) > 0 else None)
    return {"symbol": symbol, "price": snap.price, "zone_distance_atr":
                  distance / snap.atr_15m if distance is not None and snap.atr_15m else None,
                  "rvol": rvol, "spot_cvd": snap.spot_cvd, "futures_cvd": snap.futures_cvd,
                  "has_spot_market": snap.has_spot_market,
                  "oi_delta": oi[-1] - oi[-2] if len(oi) >= 2 else None,
                  "stage": stages.get(symbol),
                  "top_magnet": liq.top_magnet.price if liq.top_magnet else None}
