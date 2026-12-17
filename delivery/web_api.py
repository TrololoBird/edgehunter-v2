"""FastAPI read API for EdgeHunter v2 RAM snapshots and isolated WAL storage."""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import math
import os
import secrets
import sqlite3
import time
from contextlib import asynccontextmanager, suppress
from dataclasses import asdict, is_dataclass, replace
from pathlib import Path
from typing import Any, Callable, Mapping, Optional
from urllib.parse import urlencode

import aiohttp
import meteorjson
from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, Response
from fastapi.staticfiles import StaticFiles

from core.math_utils import round_to_tick
from core.instruments import binance_usdm_symbol
from core.types import BE_EXIT_REASONS, Candle, MarketSnapshot
from delivery.runtime_view import (
    candle_metadata, coin_view, contiguous_candle_tail, distance_to_zone,
    load_daily_reference, read_snapshot, recent_snapshot_cutoff,
)
from snapshot.history_provider import CandleHistoryProvider
from delivery.working_trades import (
    LIFECYCLE_FIELDS, SIGNALS, cohort_filter, lifecycle_summary, model_summary, outcome_cohort, read_working_trades,
    vst_summary,
)
from data.external_feeds import MACRO_SOURCES
from data.feed_values import now_ms as _shared_now_ms, set_clock_offset_ms
from engine.coin_state import CoinStates, build_coin_state, liquidity_pools
from engine.course_structure import STRUCTURE_TFS
from engine.levels import LevelEngine, coalesce_chart_flips
from engine.detectors.pump_dump import daily_volume_reference
from engine.liq_map import (
    LiquidationMapEngine, cex_input_from_binance_quantity, last_binance_oi_delta_usd, stop_liquidation_magnet,
)
from engine.market_diagnostics import primary_book_checklist, trajectory_metrics
from engine.detectors.macro_rebound import MACRO_REBOUND_HORIZONS
from engine.detectors.pump_dump import pump_round_trip_cost_pct
from engine.microstructure import (
    OUTCOME_HORIZONS,
    detect_market_anomalies,
    outcome_window,
)
from execution.episode_stats import episode_statistics
from execution.signal_book import OUTCOME_POLICY_ID
from execution.signal_book import _replay_limits
from snapshot.store import TIMEFRAME_MS
from storage.repos import liquidation_history
from storage.microstructure_events import RECENT as RECENT_MICROSTRUCTURE
from strategies.course import DECISION_POLICY_ID, SIGNAL_LOGIC_VERSION, course_decisions, net_reward_risk
from strategies.course_context import session_tag_utc
from strategies.course_context import cme_weekend
from strategies.course import STRATEGIES as COURSE_STRATEGIES
from strategies.course_context import course_admission_context, indicator_context, market_indicator_context
from strategies.fsm import REJECT_REASONS_RU
from strategies.market_context import flow_confirmation
from strategies.post_impulse import snapshot_post_impulse

logger = logging.getLogger(__name__)
PUMP_DUMP_STATE_SQL = "SELECT state_json FROM pump_dump_state WHERE symbol=?"
DOMAIN_VALIDATION_RESPONSE = {
    "description": "Invalid request parameter or unsupported market input",
    "content": {"application/json": {"schema": {"anyOf": [
        {"$ref": "#/components/schemas/HTTPValidationError"},
        {"type": "object", "required": ["detail"], "properties": {"detail": {"type": "string"}}},
    ]}}},
}

ROOT = Path(__file__).resolve().parents[1]
STATIC = Path(__file__).resolve().parent / "static"
STAGES = ("FORMING", "PENDING", "IN_TRADE", "OUTCOME", "MISSED", "EXPIRED", "INVALIDATED")
SCALP_SIGNAL_SELECT = """
    SELECT s.signal_id,s.symbol,s.strategy_id,s.direction,s.state,s.formed_at_ms,s.triggered_at_ms,s.snapshot_ref,s.logic_version,
           s.entry_price AS entry,s.sl_price AS sl,s.tp1_price AS tp1,s.tp2_price AS tp2,
           s.zone_id,s.setup_json,s.entry_fill_px,s.cost_pct,s.rr_net,z.low_price,z.high_price,z.side,z.score,
           z.sources_json,z.is_active,z.structure_json
    FROM signals s JOIN zones z ON z.zone_id=s.zone_id AND z.symbol=s.symbol
"""
STRATEGIES = ("SFP_REVERSAL", "TREND_BREAKOUT", "ABSORPTION_BOUNCE", "PATTERN_EXPANSION")
TIMEFRAME_NAMES = {"1m": "candles_1m", "5m": "candles_5m", "15m": "candles_15m",
                   "1h": "candles_1h", "4h": "candles_4h", "1d": "candles_1d", "1w": "candles_1w"}


def _v18_flags(setup):
    geometry = ((setup or {}).get("context_snapshot") or {}).get("geometry") or {}
    refined = geometry.get("mtf_refined_entry")
    bob = geometry.get("base_on_base")
    return {
        "counter_trend": bool(geometry.get("counter_trend")),
        "mtf_refined": bool(isinstance(refined, dict) and (refined.get("applied") or refined.get("entry") is not None)),
        "base_on_base": bool(isinstance(bob, dict) and (bob.get("applied") or bob.get("sl") is not None or bob.get("short_stop_warning"))),
    }


def _vst_execution(raw_exec):
    if isinstance(raw_exec, str) and raw_exec:
        return json.loads(raw_exec)
    return raw_exec if isinstance(raw_exec, dict) else {}


def _vst_risk_usdt(execution, row, fill_px, filled_qty):
    declared_risk = execution.get("risk_usdt")
    if isinstance(declared_risk, (int, float)) and declared_risk > 0:
        return float(declared_risk)
    try:
        req = execution.get("request") or {}
        targets = execution.get("targets") or {}
        qty = float(filled_qty if filled_qty is not None else req.get("quantity") or 0)
        entry_px = float(fill_px if fill_px is not None else req.get("price") or row.get("entry_fill_px") or row.get("entry_price") or 0)
        sl_px = float(targets.get("SL") or row.get("sl_price") or 0)
    except (TypeError, ValueError):
        return None
    if qty > 0 and entry_px > 0 and sl_px > 0:
        return abs(entry_px - sl_px) * qty
    return None


def _vst_legs(execution):
    legs = execution.get("legs") or {}
    return [
        name for name in ("SL", "TP1", "TP2", "MARKET_EXIT")
        if isinstance(legs.get(name), dict) and (legs[name].get("order_id") or legs[name].get("client_id"))
    ]


def _vst_publication(execution, state, position_status, entry_order_status, reason, pnl):
    if state is None and position_status is None and entry_order_status is None:
        return None
    legs = _vst_legs(execution)
    return {
        "state": state,
        "position_status": position_status,
        "entry_order_status": entry_order_status,
        "reason": reason,
        "realized_pnl_usdt": pnl,
        "owned_stop_live": execution.get("owned_stop_live"),
        "trap_be_armed": bool(execution.get("trap_be_armed")),
        "legs": legs,
    }


def _extract_v18_and_vst(
    setup: dict[str, Any] | None,
    row: dict[str, Any],
) -> tuple[dict[str, bool], float | None, dict[str, Any] | None]:
    flags = _v18_flags(setup)
    raw_exec = row.pop("vst_execution_json", None)
    state = row.pop("vst_state", None)
    position_status = row.pop("vst_position_status", None)
    entry_order_status = row.pop("vst_entry_order_status", None)
    reason = row.pop("vst_reason", None)
    pnl = row.pop("vst_pnl_usdt", None)
    fill_px = row.pop("vst_fill_px", None)
    filled_qty = row.pop("vst_filled_qty", None)
    execution = _vst_execution(raw_exec)
    risk = _vst_risk_usdt(execution, row, fill_px, filled_qty)
    return flags, risk, _vst_publication(execution, state, position_status, entry_order_status, reason, pnl)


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
        connection = sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True,
                                     timeout=5, check_same_thread=False)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only=ON")
        connection.execute("PRAGMA busy_timeout=5000")
        connection.execute("PRAGMA cache_size=-16000")
        connection.execute("PRAGMA temp_store=MEMORY")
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


def _scenario_rejection_priority(decision: dict[str, Any]) -> int:
    if decision["reject_reason"].endswith("_DISABLED"):
        return 2
    return 0 if decision.get("zone_tier") == "WATCH_BY_FACT" else 1


def _watch_priority(decision: dict, zone: dict, price: float | None) -> tuple:
    structure = zone.get("structure") or {}
    level = structure.get("poc")
    distance = abs(level / price - 1) if level is not None and price and price > 0 else math.inf
    freshness = structure.get("freshness")
    current = freshness not in {"USED", "INVALIDATED", "EXPIRED"}
    if distance < 0.12 and current:
        cohort = 0
    else:
        cohort = 2 if distance > 0.15 else 1
    return (cohort, _scenario_rejection_priority(decision), not current, distance,
            -(structure.get("freshness_at_ms") or structure.get("breakout_at_ms") or 0))


def create_app(
    *,
    db_path: str | Path = "data/edgehunter_v2_clean.db",
    parquet_dir: str | Path | None = None,
    feed: Any = None,
    external_snapshot: Any = None,
    snapshot_provider: Optional[Callable[[str], Any]] = None,
    reject_diagnostics: Any = None,
    runtime_errors: Optional[dict[str, int]] = None,
    integrations: Optional[dict[str, Any]] = None,
    pump_dump_engine: Any = None,
    initialize_db: bool = True,
    projections_only: bool = False,
    archive_status: Optional[Callable[[], dict]] = None,
    coin_states: CoinStates | None = None,
) -> FastAPI:
    from storage.sqlite_repo import SQLiteRepo

    repository = SQLiteRepo(db_path)
    coin_states = coin_states if coin_states is not None else CoinStates()
    pool = ReadOnlySQLitePool(db_path, size=4)
    parquet_sem = asyncio.Semaphore(2)
    started = time.monotonic()
    parquet_root = Path(parquet_dir if parquet_dir is not None else os.getenv("EDGEHUNTER_PARQUET_DIR", "data/parquet"))
    history = CandleHistoryProvider(parquet_root)
    wal_path = pool.path.with_name(pool.path.name + "-wal")

    async def refresh_health_cache() -> None:
        while True:
            app.state.health_resources = await asyncio.to_thread(
                lambda: {"rss_bytes": _rss_bytes(), "pss_bytes": _pss_bytes(), "wal_bytes": _size(wal_path)}
            )
            await asyncio.sleep(10)

    async def refresh_parquet_cache() -> None:
        while True:
            counts = await asyncio.to_thread(_parquet_stats, parquet_root)
            app.state.health_parquet = {**counts, "counted_at_ms": _now_ms()}
            await asyncio.sleep(300)

    async def _resilient_background(factory, name: str) -> None:
        """Restart cache loops after transient failures instead of losing them silently."""
        while True:
            try:
                await factory()
                logger.error("%s exited unexpectedly; restarting", name)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("%s failed; retrying", name)
            await asyncio.sleep(5)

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
        app.state.pump_dump_engine = pump_dump_engine
        app.state.ws_clients = set()
        app.state.scalp_cache = None
        app.state.http_session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5.0))
        app.state.on_demand_sem = asyncio.Semaphore(2)
        app.state.parquet_sem = parquet_sem
        app.state.on_demand_inflight = {}
        try:
            app.state.health_journal = await pool.pragma("PRAGMA journal_mode")
        except sqlite3.Error:
            app.state.health_journal = None
        tasks = [
            asyncio.create_task(_resilient_background(refresh_health_cache, "health-resources"),
                                name="health-resources"),
            asyncio.create_task(_resilient_background(refresh_parquet_cache, "health-parquet"),
                                name="health-parquet"),
        ]
        if feed is not None:
            tasks.append(asyncio.create_task(_resilient_background(refresh_scalp_cache, "scalp-map-refresh"),
                                             name="scalp-map-refresh"))
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with suppress(asyncio.CancelledError):
                    await task
            await pool.close()
            await repository.close()
            session = getattr(app.state, "http_session", None)
            if session is not None and not session.closed:
                await session.close()

    enable_docs = os.getenv("EDGEHUNTER_ENABLE_API_DOCS", "").casefold() == "true"
    minimal_health = os.getenv("EDGEHUNTER_HEALTH_MINIMAL", "").casefold() == "true"
    basic_user = os.getenv("EDGEHUNTER_WEB_BASIC_USER")
    basic_pass = os.getenv("EDGEHUNTER_WEB_BASIC_PASS")
    expected_basic = f"{basic_user}:{basic_pass}".encode() if basic_user and basic_pass else None
    app = FastAPI(title="EdgeHunter v2", version="2.0", lifespan=lifespan,
                  docs_url="/docs" if enable_docs else None, redoc_url="/redoc" if enable_docs else None,
                  openapi_url="/openapi.json" if enable_docs else None)

    def web_authorized(header: str) -> bool:
        if expected_basic is None:
            return True
        scheme, _, encoded = header.partition(" ")
        if scheme.casefold() != "basic":
            return False
        try:
            return secrets.compare_digest(base64.b64decode(encoded, validate=True), expected_basic)
        except ValueError:
            return False

    @app.middleware("http")
    async def protect_web(request: Request, call_next):
        if web_authorized(request.headers.get("authorization", "")):
            response = await call_next(request)
        else:
            response = Response(status_code=401, headers={"WWW-Authenticate": 'Basic realm="EdgeHunter"'})
        docs_assets = " 'unsafe-inline' https://cdn.jsdelivr.net" if enable_docs and request.url.path in {
            "/docs", "/redoc", "/docs/oauth2-redirect",
        } else ""
        response.headers.update({
            "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer",
            "Permissions-Policy": "geolocation=(), microphone=(), camera=()",
            "Content-Security-Policy": (
                "default-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'self'; form-action 'self'; "
                f"script-src 'self'{docs_assets}; style-src 'self' 'unsafe-inline'"
                f"{' https://cdn.jsdelivr.net' if docs_assets else ''}; img-src 'self' data:; connect-src 'self'"
            ),
        })
        return response

    def health_fields(payload):
        if not minimal_health:
            return payload
        public = (
            "status", "ok", "data_quality_ok", "lifecycle_state", "as_of_ms", "uptime_sec", "warmup_elapsed_s",
            "signal_logic_version", "vst_mode", "course_core_count", "ready_core_count", "fresh_tickers",
            "ws_lag_ms", "loop_lag_p95_ms", "loop_lag_max_ms", "tg_poll_errors", "delivery_degraded",
            "engine_rss_bytes", "engine_pss_bytes", "engine_threads", "engine_cpu_pct", "engine_main_thread_cpu_pct",
            "delivery_rss_bytes", "delivery_pss_bytes", "liquidation_history",
        )
        return {name: payload[name] for name in public if name in payload}
    app.state.started_at_ms = _now_ms()
    app.state.repository = repository
    app.state.read_pool = pool
    app.state.feed = feed
    app.state.external_snapshot = external_snapshot
    app.state.started_monotonic = started
    app.state.snapshot_provider = snapshot_provider
    app.state.reject_diagnostics = reject_diagnostics
    app.state.runtime_errors = runtime_errors if runtime_errors is not None else {}
    app.state.integrations = integrations if integrations is not None else {}
    app.state.pump_dump_engine = pump_dump_engine
    app.state.ws_clients = set()
    app.state.scalp_cache = None
    app.state.http_session = None
    app.state.on_demand_sem = asyncio.Semaphore(2)
    app.state.on_demand_inflight = {}
    app.state.health_journal = None
    app.state.health_resources = {"rss_bytes": None, "pss_bytes": None, "wal_bytes": None}
    app.state.telegram_poll_errors = None
    app.state.delivery_workers = {}
    app.state.ws_health_cache = None
    app.state.health_parquet = {"available": None, "files": None, "counted_at_ms": None}
    app.mount("/static", StaticFiles(directory=STATIC, check_dir=False), name="static")

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(STATIC / "index.html")

    @app.get("/favicon.ico", include_in_schema=False)
    async def favicon() -> Response:
        return Response(status_code=204)

    async def statistics_since() -> int:
        rows = await pool.fetch_all("""
            SELECT json_extract(value,'$.since_ms') AS since_ms FROM service_state WHERE key='active_rules'
        """)
        return int(rows[0]["since_ms"]) if rows else 0

    def fill_rr(row, setup):
        price = row["entry_fill_px"]
        target = row["tp1_price"] if (setup or {}).get("counter_trend") else row["tp2_price"]
        if not price or price <= 0 or not target or not row["sl_price"] or row["cost_pct"] is None:
            return None
        sign = 1 if row["direction"] == "LONG" else -1
        if sign * (price - row["sl_price"]) <= 0:
            return None
        return net_reward_risk(price, row["sl_price"], target, sign, row["cost_pct"])

    @app.get("/api/health")
    async def health() -> dict[str, Any]:
        poll_counter = app.state.telegram_poll_errors
        poll_errors = poll_counter() if poll_counter is not None else None
        worker_status = {name: dict(state) for name, state in app.state.delivery_workers.items()}
        workers_degraded = any(state.get("state") == "degraded" for state in worker_status.values())
        if projections_only:
            payload = await read_snapshot(pool, "system", "health") or {}
            set_clock_offset_ms(
                payload.get("clock_offset_ms")
                if payload.get("clock_offset_ms") is not None
                else (payload.get("market_coverage") or {}).get("clock_offset_ms")
            )
            healthy = _projection_is_fresh(payload.get("as_of_ms"), _now_ms()) and payload.get("ok") is True
            fresh_tickers = payload.get("fresh_tickers")
            if fresh_tickers is None:
                fresh_tickers = payload.get("ready_core_count", 0)
            ws_lag_ms = payload.get("ws_lag_ms")
            if ws_lag_ms is None:
                ws_lag_ms = payload.get("latest_ws_delay_ms")
            ws_decode_errors = payload.get("ws_decode_errors")
            if ws_decode_errors is None:
                ws_decode_errors = payload.get("decode_errors")
            delivery_rss = app.state.health_resources["rss_bytes"] or _rss_bytes()
            engine_rss = payload.get("engine_rss_bytes")
            integration_status = dict(payload.get("integrations") or {})
            integration_status["telegram"] = {**(integration_status.get("telegram") or {}), "poll_errors": poll_errors}
            return health_fields({
                **payload, "status": "ok" if healthy else "degraded", "ok": healthy,
                "liquidation_history": True,
                "lifecycle_state": payload.get("lifecycle_state") or ("READY" if healthy else "BOOTING"),
                "warmup_elapsed_s": payload.get("warmup_elapsed_s"),
                "data_quality_ok": healthy,
                "rss_bytes": engine_rss if engine_rss is not None else delivery_rss,
                "engine_rss_bytes": engine_rss,
                "engine_pss_bytes": payload.get("engine_pss_bytes"),
                "engine_threads": payload.get("engine_threads"),
                "engine_cpu_pct": payload.get("engine_cpu_pct"),
                "engine_main_thread_cpu_pct": payload.get("engine_main_thread_cpu_pct"),
                "delivery_rss_bytes": delivery_rss,
                "delivery_pss_bytes": app.state.health_resources["pss_bytes"],
                "tg_poll_errors": poll_errors,
                "delivery_workers": worker_status, "delivery_degraded": workers_degraded,
                "integrations": integration_status,
                "delivery_pid": os.getpid(),
                "uptime_sec": round(time.monotonic() - started, 3),
                "fresh_tickers": fresh_tickers,
                "ws_lag_ms": ws_lag_ms,
                "ws_decode_errors": ws_decode_errors,
                "sqlite_wal": {"mode": app.state.health_journal, "wal_bytes": app.state.health_resources["wal_bytes"]},
                "parquet": {**app.state.health_parquet, "writer": payload.get("parquet_writer")},
            })
        stats = _feed_stats(app.state.feed)
        journal = app.state.health_journal
        wal_status = str(journal).lower() == "wal"
        resources = app.state.health_resources
        feed_running = app.state.feed is not None
        external = app.state.external_snapshot
        now_ms = _now_ms()
        quality, fresh_tickers, trade_age = _market_health(app.state.feed, stats, now_ms)
        coverage = app.state.feed.flow_coverage(now_ms) if hasattr(app.state.feed, "flow_coverage") else None
        minute_integrity_ok = None
        if coverage is not None:
            expected = stats.get("symbols_loaded") or 0
            incomplete = coverage.get("minute_history_incomplete")
            if incomplete is not None:
                minute_integrity_ok = not incomplete
                quality = bool(quality and len(incomplete) * 10 <= expected)
            spot_expected = coverage["spot_expected"]
            quality = bool(quality and len(coverage["futures_missing"]) * 10 <= expected
                           and len(coverage["minute_candles_missing"]) * 10 <= expected
                           and len(coverage["spot_missing"]) * 10 <= spot_expected
                           and len(coverage.get("futures_trade_stale", ())) * 10 <= expected
                           and len(coverage.get("spot_feed_stale", ())) * 10 <= spot_expected
                           and len(coverage.get("binance_oi_stale", ())) * 10 <= expected)
        writer = archive_status() if archive_status is not None else None
        writer_ok = writer is None or (writer["worker_running"] and not writer["retrying"])
        status = "ok" if wal_status and writer_ok and (not feed_running or quality) else "degraded"
        store = getattr(app.state.feed, "store", None)
        reference = store.build_snapshot("BTCUSDT", as_of_ms=now_ms) if store is not None else None
        coin = coin_states.get("BTCUSDT", now_ms, max_age_ms=180_000)
        universe = getattr(app.state.feed, "universe_status", lambda: {})()
        return _safe(health_fields({
            "queue_drops_total": getattr(app.state.feed, "queue_drops_total", None),
            "queue_drops": dict(getattr(app.state.feed, "queue_drops", {}) or {}),
            "queue_drops_by_queue": getattr(app.state.feed, "queue_drops_by_queue", None),
            "bingx_books": getattr(app.state.feed, "bingx_book_health", lambda _: None)(now_ms),
            "reference_symbol": "BTCUSDT" if reference is not None else None,
            "spot_cvd_15m": reference.spot_cvd_15m if reference is not None else None,
            "futures_cvd_15m": reference.futures_cvd_15m if reference is not None else None,
            "live_candle_1d": reference.live_candle_1d if reference is not None else None,
            "structure_trends": coin.structure_trends if coin is not None else {},
            "status": status,
            "ok": status == "ok",
            "lifecycle_state": "READY" if status == "ok" else "WARMING_UP",
            "warmup_elapsed_s": round(time.monotonic() - app.state.started_monotonic, 1),
            "fresh_tickers": fresh_tickers,
            "binance_trade_age_ms": trade_age,
            "data_quality_ok": quality,
            "minute_integrity_ok": minute_integrity_ok,
            "market_coverage": coverage,
            "universe": universe,
            "course_core_count": universe.get("course_core_count"),
            "started_at_ms": app.state.started_at_ms,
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
            "parquet": {**app.state.health_parquet, "writer": writer},
        }))

    @app.get("/api/market-venues")
    async def market_venues() -> dict[str, Any]:
        if projections_only:
            snapshot = await read_snapshot(pool, "system", "health") or {}
            return {"venues": snapshot.get("venues", {})}
        venue_stats = getattr(app.state.feed, "venue_stats", None)
        return {"venues": venue_stats() if venue_stats else {}}

    @app.get("/api/market-derivatives", responses={422: DOMAIN_VALIDATION_RESPONSE})
    async def market_derivatives(symbol: str = "BTCUSDT") -> dict[str, Any]:
        symbol = _normalize_symbol(symbol)
        if projections_only:
            rows = await pool.fetch_all(
                "SELECT json_extract(payload_json,'$.derivatives') AS data FROM runtime_snapshots "
                "WHERE kind='coin' AND snapshot_key=?", (symbol,),
            )
            data = json.loads(rows[0]["data"]) if rows and rows[0]["data"] else None
        else:
            store = getattr(app.state.feed, "store", None)
            data = store.derivatives(symbol, as_of_ms=_now_ms()) if store is not None else None
        return _safe({"symbol": symbol, "aggregate": data})

    @app.get("/api/macro")
    async def macro() -> dict[str, Any]:
        snap = app.state.external_snapshot
        projection = await read_snapshot(pool, "system", "macro") if projections_only else None
        data = dict(projection["metrics"] if projection else getattr(snap, "macro", {}) or {})
        for key in ("US10Y", "DXY", "USDJPY", "Gold", "Oil", "Nasdaq", "SPY", "VIX", "ETF_flows"):
            data.setdefault(key, None)
        now_ms = _now_ms()
        events = []
        macro_payload = data.get("macro_calendar")
        if isinstance(macro_payload, list):
            events.extend(row for row in macro_payload if isinstance(row, dict)
                          and isinstance(row.get("ts_ms"), (int, float))
                          and row["ts_ms"] >= now_ms - 15 * 60_000)
            events.sort(key=lambda row: row["ts_ms"])
        upcoming = events[0] if events else None
        in_window = bool(upcoming and upcoming["ts_ms"] - 30 * 60_000 <= now_ms <= upcoming["ts_ms"] + 15 * 60_000)
        return _safe({"metrics": data, "sources": MACRO_SOURCES, "calendar": upcoming, "macro_window": in_window,
                      "as_of_ms": projection["as_of_ms"] if projection else getattr(snap, "as_of_ms", None),
                      "freshness": projection["freshness"] if projection else getattr(snap, "macro_freshness", {})})

    level_cache: dict[tuple[Any, ...], Any] = {}
    coin_cache: dict[tuple[str, str, str, str | None], tuple[float, dict[str, Any]]] = {}
    on_demand_cache: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}

    def _live_contour_status(health_snap: Mapping[str, Any], symbol: str) -> tuple[bool, str, str]:
        uni = health_snap.get("universe") or {}
        core_set = set(health_snap.get("core_symbols") or ()) | set(uni.get("course_core") or ())
        pinned_set = set(uni.get("pinned") or ())
        radar_set = set(uni.get("radar") or ())
        hot_set = set(uni.get("hot_tracked") or ())
        tracked_set = core_set | pinned_set | radar_set | hot_set
        in_core_now = symbol in core_set if core_set else True
        tracking_status = "TRACKED" if (not core_set or symbol in tracked_set) else "EVICTED"
        contour = next(
            (label for group, label in ((core_set, "COURSE_CORE"), (pinned_set, "PINNED"),
                                        (radar_set, "RADAR"), (hot_set, "HOT")) if symbol in group),
            "OUTSIDE_CORE",
        )
        return in_core_now, tracking_status, contour

    async def _singleflight_fallback(symbol: str, timeframe: str, direction: str) -> dict[str, Any] | None:
        key = (symbol, timeframe)
        inflight: dict[tuple[str, str], asyncio.Task[dict[str, Any] | None]] = app.state.on_demand_inflight
        task = inflight.get(key)
        if task is None:
            async def run_fetch() -> dict[str, Any] | None:
                if app.state.http_session is None or app.state.http_session.closed:
                    app.state.http_session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5.0))
                return await _on_demand_coin_fallback(
                    pool, symbol, timeframe, direction,
                    session=app.state.http_session, sem=app.state.on_demand_sem,
                )

            task = asyncio.create_task(run_fetch())
            inflight[key] = task
        try:
            res = await asyncio.shield(task)
            if res is None:
                return None
            health_snap = await read_snapshot(pool, "system", "health") or {}
            in_core_now, tracking_status, contour = _live_contour_status(health_snap, symbol)
            now_fb = _now_ms()
            bars_fb = res.get("candles") or []
            candles_as_of = min(now_fb, bars_fb[-1]["ts_ms"] + TIMEFRAME_MS[timeframe]) if bars_fb else res.get("as_of_ms")
            return {
                **res,
                "scenario_direction": direction,
                "in_core": in_core_now,
                "tracking_status": tracking_status,
                "freshness_status": "STALE" if res["stale"] else "FRESH",
                "age_ms": max(0, now_fb - int(res.get("as_of_ms") or now_fb)),
                "candles_as_of_ms": candles_as_of,
                "universe": {"symbol_contour": contour},
            }
        finally:
            if inflight.get(key) is task and task.done():
                inflight.pop(key, None)

    async def _fetch_pump_state(symbol: str) -> dict[str, Any]:
        rows = await pool.fetch_all(PUMP_DUMP_STATE_SQL, (symbol,))
        return json.loads(rows[0]["state_json"]) if rows else {}

    async def make_coin(symbol: str, timeframe: str, direction: str, signal_id: str | None = None, *,
                        pump_state: dict[str, Any] | None = None) -> dict[str, Any]:
        symbol = _normalize_symbol(symbol)
        if timeframe not in TIMEFRAME_MS:
            raise HTTPException(422, detail="Неизвестный таймфрейм")
        if projections_only:
            ttl_s = 30.0 if timeframe in {"1h", "4h", "1d", "1w"} else 10.0
            now_cur = _now_ms()
            width = TIMEFRAME_MS[timeframe]
            origin = 4 * TIMEFRAME_MS["1d"] if timeframe == "1w" else 0
            seconds_to_close = (width - (now_cur - origin) % width) / 1000
            started = time.monotonic()
            close_deadline = started + seconds_to_close
            projection_key = (symbol, timeframe, direction, signal_id)
            cached = coin_cache.get(projection_key)
            if cached is not None and started < cached[0] and cached[1].get("bar_completeness") == "complete":
                cached_payload = dict(cached[1])
                now_c = _now_ms()
                age_c = max(0, now_c - cached_payload["as_of_ms"])
                fresh_c = "FRESH" if cached_payload["as_of_ms"] >= recent_snapshot_cutoff(now_c) else "STALE"
                cached_payload.update(age_ms=age_c, freshness_status=fresh_c, stale=(fresh_c == "STALE"))
                return cached_payload
            linked_rows = []
            if signal_id is not None:
                linked_rows = await pool.fetch_all(
                    SCALP_SIGNAL_SELECT + " WHERE s.signal_id=? AND s.symbol=? AND s.logic_version=?",
                    (signal_id, symbol, SIGNAL_LOGIC_VERSION),
                )
                if not linked_rows:
                    raise HTTPException(404, detail="Связанный сетап не найден для этой пары")
            payload = await coin_view(pool, history, symbol, timeframe, now_ms=now_cur, parquet_sem=parquet_sem)
            if payload is None:
                linked = _scalp_setup(linked_rows[0]) if linked_rows else None
                selected = {"scenario": linked, "scenario_direction": linked["direction"] if linked else direction}
                cached = on_demand_cache.get((symbol, timeframe))
                if cached is not None and started < cached[0] and cached[1].get("bar_completeness") == "complete":
                    return {**cached[1], **selected}
                fallback = await _singleflight_fallback(symbol, timeframe, direction)
                if fallback is None:
                    raise HTTPException(404, detail="Снимок инструмента ещё недоступен")
                if len(on_demand_cache) >= 128:
                    on_demand_cache.clear()
                if fallback.get("bar_completeness") == "complete":
                    on_demand_cache[(symbol, timeframe)] = (min(started + 45.0, close_deadline), fallback)
                return {**fallback, **selected}
            history_zones = await pool.fetch_all("""
                SELECT zone_id,low_price AS low,high_price AS high,side,score,sources_json,
                       confirmed_at,structure_json FROM zones
                WHERE symbol=? AND json_valid(structure_json)
                  AND json_extract(structure_json,'$.kind') IN ('TRIANGLE','FLAG','WEDGE')
                ORDER BY confirmed_at DESC,zone_id LIMIT 24
            """, (symbol,))
            existing = {zone["zone_id"] for zone in payload["zones"]}
            for zone in history_zones:
                if zone["zone_id"] not in existing:
                    zone["structure"] = json.loads(zone.pop("structure_json"))
                    zone["sources"] = json.loads(zone.pop("sources_json"))
                    zone["legacy"] = True
                    payload["zones"].append(zone)
            if linked_rows:
                rows = linked_rows
            else:
                rows = await pool.fetch_all(SCALP_SIGNAL_SELECT + """
                    WHERE s.symbol=? AND s.direction=? AND s.logic_version=?
                      AND s.state IN ('PENDING','IN_TRADE')
                    ORDER BY s.logic_version DESC,s.formed_at_ms DESC LIMIT 1
                """, (symbol, direction, SIGNAL_LOGIC_VERSION))
            trends_map = payload.get("structure_trends") or {}

            def _reject_ru(item: dict[str, Any]) -> str:
                code = item.get("reject_reason")
                if not code:
                    return ""
                if code == "COURSE_HTF_CONFLICT" and item.get("tf") == "15m":
                    htf_list = (item.get("geometry") or {}).get("htf_contexts") or ()
                    htf_1h = next((h for h in htf_list if h.get("tf") == "1h"), None)
                    if htf_1h is not None:
                        if htf_1h.get("direction") is None:
                            return "Нет подтверждения тренда 1h"
                    elif not trends_map.get("1h"):
                        return "Нет подтверждения тренда 1h"
                return REJECT_REASONS_RU.get(code, code)

            scenario = _scalp_setup(rows[0]) if rows else None
            if scenario is None:
                rejected = (item for item in payload["structure_decisions"]
                            if item["direction"] == direction and item["reject_reason"])
                zones_by_id = {zone["zone_id"]: zone for zone in payload.get("zones", ())}
                decision = min(rejected, key=lambda item: _watch_priority(
                    item, zones_by_id.get(item.get("zone_id"), {}), payload.get("price"),
                ), default=None)
                if decision:
                    linked_zone = next((z for z in payload.get("zones", ()) if z.get("zone_id") == decision.get("zone_id")), None)
                    scenario = {**decision, "zone": linked_zone, "reject_reason_ru": _reject_ru(decision)}
            for item in payload.get("structure_decisions") or ():
                if item.get("reject_reason"):
                    item["reject_reason_ru"] = _reject_ru(item)
            plan = (scenario or {}).get("plan") or {}
            if scenario and scenario.get("state") in {"PENDING", "IN_TRADE"}:
                magnet = (payload.get("stop_liquidation_magnets") or {}).get(scenario["signal_id"])
                if magnet is None:
                    magnet = stop_liquidation_magnet(
                        scenario["direction"], plan.get("sl"), plan.get("structure_atr"),
                        (payload.get("liquidation") or {}).get("bins", ()),
                    )
                if magnet is not None:
                    payload["sl_before_liq_magnet"] = magnet
                    payload["risk_tags"] = [*payload.get("risk_tags", ()), magnet["tag"]]
            saved = plan.get("context_snapshot") or {}
            if "rsi14" in saved:
                payload["indicator_context"] = {
                    key: value for key, value in saved.items()
                    if key.startswith(("rsi", "macd", "bb_", "ema", "sma", "ma200"))
                } | {"timeframe": plan.get("structure_tf"), "anchor": "entry"}
            working = (await read_working_trades(pool, signal_id=scenario["signal_id"], limit=1)
                       if scenario and scenario.get("signal_id") else [])
            vst_events = working[0]["sources"].get("bingx_vst", {}).get("events", []) if working else []
            model_events = working[0]["sources"].get("candle_simulation", {}).get("events", []) if working else []
            now_cur = _now_ms()
            age_ms = max(0, now_cur - payload["as_of_ms"])
            freshness_status = "FRESH" if payload["as_of_ms"] >= recent_snapshot_cutoff(now_cur) else "STALE"
            health_snap = await read_snapshot(pool, "system", "health") or {}
            offset = health_snap.get("clock_offset_ms")
            if offset is None:
                offset = (health_snap.get("market_coverage") or {}).get("clock_offset_ms")
            if offset is not None:
                set_clock_offset_ms(offset)
                now_cur = _now_ms()
                age_ms = max(0, now_cur - payload["as_of_ms"])
                freshness_status = "FRESH" if payload["as_of_ms"] >= recent_snapshot_cutoff(now_cur) else "STALE"
            in_core_now, tracking_status, current_contour = _live_contour_status(health_snap, symbol)
            if not in_core_now:
                width = TIMEFRAME_MS[timeframe]
                bars = payload.get("candles") or []
                tail = contiguous_candle_tail(bars, timeframe)
                flows = payload.get("flows") or []
                earliest_flow = min((flow["ts_ms"] for flow in flows), default=now_cur)
                if len(tail) < 200 or tail[0]["ts_ms"] > earliest_flow or now_cur - tail[-1]["ts_ms"] >= 2 * width:
                    fallback = await _singleflight_fallback(symbol, timeframe, direction)
                    if fallback:
                        by_ts = {bar["ts_ms"]: bar for bar in fallback["candles"]}
                        for bar in bars:
                            prior = by_ts.get(bar["ts_ms"])
                            if prior is None or (bar["bar_status"] == "final" and prior["bar_status"] != "final"):
                                by_ts[bar["ts_ms"]] = bar
                        bars = [by_ts[ts] for ts in sorted(by_ts)[-500:]]
                payload["candles"] = bars
                if payload["candles"]:
                    first, last = payload["candles"][0]["ts_ms"], payload["candles"][-1]["ts_ms"]
                    payload["flows"] = [flow for flow in flows if first <= flow["ts_ms"] < last + width]
            bars_now = payload.get("candles") or []
            bars_now = [bar for bar in bars_now if bar["bar_status"] == "final"
                        or bar["ts_ms"] <= now_cur < bar["ts_ms"] + width]
            payload.update(candles=bars_now, **candle_metadata(bars_now, timeframe, now_cur))
            payload["price_source"] = "binance_ticker" if payload.get("price_ts_ms") is not None else None
            if bars_now:
                candles_as_of = min(now_cur, bars_now[-1]["ts_ms"] + TIMEFRAME_MS[timeframe])
                payload["candles_as_of_ms"] = candles_as_of
                if payload.get("price") is None or payload.get("price_ts_ms") is None or freshness_status == "STALE":
                    payload["price"] = bars_now[-1]["close"]
                    live_bar = bars_now[-1]["bar_status"] == "provisional"
                    payload["price_ts_ms"] = payload["as_of_ms"] if live_bar else candles_as_of
                    payload["price_source"] = "provisional_candle" if live_bar else "final_candle"
            payload["universe"] = {**(payload.get("universe") or {}), "symbol_contour": current_contour}
            payload["in_core"] = in_core_now
            pd_st = pump_state if pump_state is not None else await _fetch_pump_state(symbol)
            if pd_st:
                payload["backside_short_plan"] = pd_st.get("backside_short_plan")
                payload["continuation_long_plan"] = pd_st.get("continuation_long_plan")
                payload["pump_trade_plan"] = pd_st.get("pump_trade_plan") or pd_st.get("backside_short_plan") or pd_st.get("continuation_long_plan")
                if isinstance(payload.get("coin_state"), dict):
                    payload["coin_state"]["macro_invalidation"] = pd_st.get("macro_invalidation") or pd_st.get("last_protected_hl")
                    payload["coin_state"]["local_invalidation"] = pd_st.get("local_invalidation")
                    payload["coin_state"]["local_hl_5m"] = pd_st.get("local_hl_5m")
                    payload["coin_state"]["local_invalidation_ts_ms"] = pd_st.get("local_invalidation_ts_ms")
                    payload["coin_state"]["backside_short_plan"] = pd_st.get("backside_short_plan")
                    payload["coin_state"]["continuation_long_plan"] = pd_st.get("continuation_long_plan")
                    payload["coin_state"]["pump_trade_plan"] = payload["pump_trade_plan"]
                    _round_invalidations(payload["coin_state"], payload.get("tick_size"))
            payload.update(
                scenario=scenario, scenario_direction=scenario.get("direction", direction) if scenario else direction,
                vst_events=vst_events, model_events=model_events,
                age_ms=age_ms, tracking_status=tracking_status, freshness_status=freshness_status,
                stale=(freshness_status == "STALE"),
            )
            if len(coin_cache) >= 128:
                coin_cache.clear()
            if payload.get("bar_completeness") == "complete":
                coin_cache[projection_key] = (min(started + ttl_s, close_deadline), payload)
            return payload
        feed_obj = app.state.feed
        provider = app.state.snapshot_provider
        if provider is not None:
            snapshot = provider(symbol)
            if asyncio.iscoroutine(snapshot):
                snapshot = await snapshot
        elif feed_obj is not None:
            try:
                symbol = feed_obj.resolve_symbol(symbol)
                cached = coin_cache.get((symbol, timeframe, direction, signal_id))
                if cached is not None and time.monotonic() - cached[0] < 2.0:
                    return dict(cached[1])
                if feed_obj.needs_on_demand_refresh(symbol, as_of_ms=_now_ms()):
                    snapshot = await feed_obj.on_demand_rest(symbol)
                else:
                    snapshot = feed_obj.store.build_snapshot(symbol, as_of_ms=_now_ms())
            except ValueError as exc:
                raise HTTPException(404, detail=str(exc)) from exc
            except Exception as exc:
                logger.warning("On-demand market data unavailable for %s: %s: %s", symbol, type(exc).__name__, exc)
                raise HTTPException(503, detail="Рыночные данные временно недоступны. Повторите запрос позже.") from exc
        else:
            raise HTTPException(503, detail="Рыночный feed пока не запущен")
        if not isinstance(snapshot, MarketSnapshot):
            raise HTTPException(503, detail="Нет валидного MarketSnapshot")
        # Check mutable feed cursors before offloading work on this snapshot.
        check = getattr(feed_obj, "incomplete_signal_data", None)
        data_gaps = check(symbol, snapshot.as_of_ms, allow_hot=True) if check else ("feed_unavailable",)
        is_fallback = snapshot.source_venue != "binanceusdm"
        series_key = tuple((len(bars), bars[0].ts_ms, bars[-1].ts_ms) if bars else (0, 0, 0)
                           for bars in (getattr(snapshot, TIMEFRAME_NAMES[tf]) for tf in ("1m", *STRUCTURE_TFS)))
        cache_key = (symbol, snapshot.source_venue, series_key)
        selection = level_cache.get(cache_key)
        if selection is None:
            selection = await asyncio.to_thread(LevelEngine().build, snapshot)
            if len(level_cache) >= 256:
                level_cache.clear()
            level_cache[cache_key] = selection
        zones = selection.zones
        chart_zones = await asyncio.to_thread(
            LevelEngine.course_chart_zones, snapshot, selection.structure_levels, timeframe,
        )
        snapshot = replace(snapshot, zones=zones)
        flows = ()
        if feed_obj is not None and not is_fallback:
            flows = feed_obj.store.flow_points(symbol, as_of_ms=snapshot.as_of_ms)
        samples = feed_obj.pump_dump_oi(symbol) if not is_fallback and hasattr(feed_obj, "pump_dump_oi") else ()
        derivatives = feed_obj.store.derivatives(symbol, as_of_ms=snapshot.as_of_ms) if feed_obj and not is_fallback else None
        anomaly_rows = detect_market_anomalies(snapshot, zones, samples)
        bid = snapshot.bids[0][0] if snapshot.bids else None
        ask = snapshot.asks[0][0] if snapshot.asks else None
        spread_bps = 20_000 * (ask - bid) / (ask + bid) if bid is not None and ask is not None and 0 < bid <= ask else None
        external = app.state.external_snapshot
        positions = getattr(external, "hyperliquid_positions", None)
        phase_state = pump_dump_engine.states.get(symbol) if pump_dump_engine else None
        phase = {
            "phase": phase_state.phase,
            "pump_pct": phase_state.move_pct,
            "macro_invalidation": phase_state.macro_invalidation or phase_state.last_protected_hl,
            "local_invalidation": phase_state.local_invalidation,
            "local_hl_5m": phase_state.local_hl_5m,
            "backside_short_plan": phase_state.backside_short_plan,
            "continuation_long_plan": phase_state.continuation_long_plan,
            "pump_trade_plan": phase_state.pump_trade_plan,
        } if phase_state else None
        market = build_coin_state(snapshot, feed=feed_obj, samples=samples, positions=positions,
                                  phase=phase, trends=selection.structure_trends, zones=zones,
                                  coin_states=coin_states if not is_fallback and provider is None else None,
                                  data_gaps=data_gaps,
                                  hl_wallet_coverage=getattr(external, "hl_wallet_coverage", None))
        recent_events = await pool.fetch_all(RECENT_MICROSTRUCTURE, (
            symbol, snapshot.as_of_ms - 3_600_000, snapshot.as_of_ms, snapshot.as_of_ms,
        ))
        if not is_fallback and provider is None:
            coin_states.publish(market)
        liq = market.liquidation
        decisions = []
        store = getattr(feed_obj, "store", None) if not is_fallback else None
        oi_history = store.oi_points(symbol, as_of_ms=snapshot.as_of_ms) if store else ()
        flow = flow_confirmation(snapshot, flows, oi_qty_samples=samples, tolerance_ms=180_000)
        factors = None
        factor_tf, factor_anchor = timeframe, "market"
        if signal_id is not None:
            rows = await pool.fetch_all(
                SCALP_SIGNAL_SELECT + " WHERE s.signal_id=? AND s.symbol=? AND s.logic_version=?",
                    (signal_id, symbol, SIGNAL_LOGIC_VERSION),
            )
            if not rows:
                raise HTTPException(404, detail="Связанный сетап не найден для этой пары")
            scenario = _scalp_setup(rows[0])
            direction = scenario["direction"]
        elif is_fallback:
            scenario = {"reject_reason_ru": "Сценарий Binance недоступен. Показан резервный график."}
        else:
            diagnostics = {}
            plans = {}
            phase_context = {**(phase or {}), **getattr(feed_obj, "pump_regime", lambda _: {})(symbol)}
            in_core = feed_obj is None or (symbol in feed_obj.symbols and snapshot.has_spot_market is True)
            can_calculate = in_core and (feed_obj is None or not market.data_gaps)
            evaluation = []
            if can_calculate:
                admission_context = await course_admission_context(snapshot, store, market, repository)
                evaluation = await asyncio.to_thread(
                    course_decisions, snapshot, list(selection.structure_levels),
                    selection.structure_trends or {}, diagnostics=diagnostics, phase_context=phase_context,
                    **admission_context,
                )
            for zone, plan, reason in evaluation:
                meta = zone.structure
                if meta.direction != direction:
                    continue
                if plan and not reason:
                    reason = await repository.signal_blocker(zone, plan)
                    if not reason:
                        plans[zone.zone_id] = (plan, meta)
                decisions.append({"strategy_id": COURSE_STRATEGIES[meta.kind], "direction": meta.direction,
                                  "zone_id": zone.zone_id, "structure": asdict(meta),
                                  "matched": not reason, "plan": ({**asdict(plan),
                                      "price_rr": diagnostics[zone.zone_id]["rr_gross"],
                                      "geometry": diagnostics[zone.zone_id]["geometry"]}
                                      if plan and not reason else None),
                                  "reject_reason": reason, "reject_reason_ru": REJECT_REASONS_RU.get(reason),
                                  "zone_tier": diagnostics.get(zone.zone_id, {}).get("zone_tier"),
                                  "geometry": diagnostics.get(zone.zone_id, {}).get("geometry"),
                                  "missing_fields": []})
            active = await pool.fetch_all(
                SCALP_SIGNAL_SELECT + """
                    WHERE s.symbol=? AND s.direction=? AND s.logic_version=?
                      AND s.state IN ('PENDING','IN_TRADE')
                    ORDER BY s.logic_version DESC,s.formed_at_ms DESC LIMIT 1
                """, (symbol, direction, SIGNAL_LOGIC_VERSION),
            )
            if active:
                scenario = _scalp_setup(active[0])
            else:
                scenario = next((row for row in decisions if row["plan"] is not None), None)
                if scenario is not None:
                    plan, meta = plans[scenario["zone_id"]]
                    factors = await asyncio.to_thread(indicator_context, snapshot, plan, meta)
                    factor_tf, factor_anchor = meta.timeframe, "entry"
                else:
                    scenario = next((row for row in decisions if row["reject_reason_ru"]), None)
                    if scenario is None and in_core and market.data_gaps:
                        scenario = {"reject_reason": "DATA_DEGRADED", "reject_reason_ru": REJECT_REASONS_RU["DATA_DEGRADED"],
                                    "missing_fields": market.data_gaps}
        if scenario and scenario.get("signal_id"):
            plan = scenario["plan"]
            saved = plan.get("context_snapshot") or {}
            if "rsi14" in saved:
                factors = {key: saved.get(key) for key in (
                    "rsi14", "rsi_divergence", "macd_line_divergence", "macd_hist_divergence",
                    "bb_squeeze", "bb_width_percentile", "ma200_confluence",
                    "ema200_entry_atr", "sma200_entry_atr", "ema200_tp1_atr", "sma200_tp1_atr",
                    "ema200_tp2_atr", "sma200_tp2_atr",
                    "ema200_dist_atr", "sma200_dist_atr",
                )}
                factor_tf, factor_anchor = plan.get("structure_tf") or timeframe, "entry"
        if factors is None:
            factors = await asyncio.to_thread(market_indicator_context, snapshot, timeframe, direction)
        series = getattr(snapshot, TIMEFRAME_NAMES[timeframe]) or ()
        candles_out = [asdict(candle) for candle in series]
        live = feed_obj.live_candle(symbol, timeframe) if feed_obj is not None and hasattr(feed_obj, "live_candle") else None
        if live is not None and (not series or live.ts_ms > series[-1].ts_ms):
            candles_out.append(asdict(live))
        post_impulse = snapshot_post_impulse(snapshot)
        events = store.liquidation_points(symbol, as_of_ms=snapshot.as_of_ms) if store else ()
        working = (await read_working_trades(pool, signal_id=scenario["signal_id"], limit=1)
                   if scenario and scenario.get("signal_id") else [])
        universe = getattr(feed_obj, "universe_status", lambda _: {})(symbol)
        universe = {key: value for key, value in universe.items()
                    if key.endswith("_count") or key == "symbol_contour"}
        now_cur = _now_ms()
        age_ms = max(0, now_cur - snapshot.as_of_ms)
        freshness_status = "FRESH" if snapshot.as_of_ms >= recent_snapshot_cutoff(now_cur) else "STALE"
        tracking_status = "TRACKED" if universe.get("symbol_contour") in {"COURSE_CORE", "PINNED", "RADAR", "HOT_RADAR"} else "EVICTED"
        vst_events = (working[0]["sources"].get("bingx_vst", {}).get("events", []) if working else [])
        atr_val = getattr(snapshot, f"atr_{timeframe}", snapshot.atr_15m) if timeframe in ("15m", "1h", "4h") else snapshot.atr_15m
        atr_ok = atr_val is not None
        if atr_ok and store is not None and timeframe in ("1m", "5m", "15m", "1h", "4h"):
            atr_ok = store.has_continuous_candles(symbol, timeframe, as_of_ms=snapshot.as_of_ms, min_bars=14)
        book_ok = snapshot.bids is not None and snapshot.asks is not None
        orderbook_status: bool | str = "wide_spread" if (book_ok and spread_bps is not None and spread_bps > 8) else book_ok
        payload_out = _safe({
            "universe": universe, "spot_cvd_15m": snapshot.spot_cvd_15m,
            "futures_cvd_15m": snapshot.futures_cvd_15m, "live_candle_1d": snapshot.live_candle_1d,
            "vst_events": vst_events,
            "model_events": working[0]["sources"].get("candle_simulation", {}).get("events", []) if working else [],
            "symbol": symbol, "timeframe": timeframe, "as_of_ms": snapshot.as_of_ms,
            "age_ms": age_ms, "tracking_status": tracking_status, "freshness_status": freshness_status,
            "stale": freshness_status == "STALE",
            "source_venue": snapshot.source_venue,
            "price": snapshot.price, "tick_size": snapshot.tick_size,
            "has_spot_market": snapshot.has_spot_market,
            "is_hot": symbol in (getattr(feed, "hot_symbols", None) or {}),
            "candles": candles_out,
            "zones": [asdict(zone) for zone in chart_zones], "zone_diagnostics": asdict(selection),
            "scenario": scenario, "scenario_direction": direction, "course_htf": selection.structure_trends,
            "indicator_context": {**factors, "timeframe": factor_tf, "anchor": factor_anchor},
            "signal_logic_version": SIGNAL_LOGIC_VERSION, "structure_decisions": decisions,
            "structure_price_source": snapshot.source_venue,
            "structure_trends": selection.structure_trends,
            "coin_state": {**market.market_context(), "structure_trends": market.structure_trends,
                           "active_zone_ids": [z.zone_id for z in market.active_zones],
                           "orderbook_walls": market.orderbook_walls,
                           "liquidity_pools": liquidity_pools(snapshot, timeframe),
                           "minute_impulses": [item for item in recent_events if item["family"] == "minute"],
                           "microstructure_events": recent_events,
                           "macro_invalidation": phase.get("macro_invalidation") if phase else None,
                           "local_invalidation": phase.get("local_invalidation") if phase else None,
                           "local_hl_5m": phase.get("local_hl_5m") if phase else None,
                           "backside_short_plan": phase.get("backside_short_plan") if phase else None,
                           "continuation_long_plan": phase.get("continuation_long_plan") if phase else None,
                           "pump_trade_plan": phase.get("pump_trade_plan") if phase else None},
            "backside_short_plan": phase.get("backside_short_plan") if phase else None,
            "continuation_long_plan": phase.get("continuation_long_plan") if phase else None,
            "pump_trade_plan": phase.get("pump_trade_plan") if phase else None,
            "spread_bps": spread_bps,
            "checklist": {"price": snapshot.price is not None, "atr": atr_ok,
                          "orderbook": orderbook_status,
                          "oi": ((derivatives or {}).get("oi_usd") is not None
                   or bool(samples)
                   or any(r.oi_usd is not None or r.oi_agg_usd is not None for r in flows[-10:]))},
            "orderbook_wide_spread": primary_book_checklist(snapshot.bids, snapshot.asks)[1],
            "derivatives": derivatives, "flow_anchor_issues": flow.anchor_issues,
            "secondary_market": getattr(feed_obj, "secondary_market", lambda _: {})(symbol),
            "liquidation": {**asdict(liq), "observed_events": [
                {"ts_ms": event.ts_ms, "venue": event.venue, "side": event.side,
                 "price": event.price, "notional_usd": event.notional_usd}
                for event in events if event.venue
            ]},
            "flows": [{"ts_ms": row.ts_ms, "oi_usd": row.oi_usd, "oi_binance_usd": row.oi_usd,
                       "oi_agg_usd": row.oi_agg_usd, "oi_venues_mask": row.oi_venues_mask,
                       "spot_cvd": row.spot_cvd, "futures_cvd": row.futures_cvd} for row in flows[-500:]],
            "oi_history": [{"ts_ms": row.ts_ms, "oi_usd": row.oi_usd}
                           for row in oi_history],
            "oi_quantity_history": [{"ts_ms": stamp, "quantity": quantity} for stamp, quantity in samples],
            "anomalies": [asdict(event) for event in anomaly_rows],
            "post_impulse": asdict(post_impulse) if post_impulse is not None else None,
        })
        _round_invalidations(payload_out["coin_state"], snapshot.tick_size)
        if provider is None:
            if len(coin_cache) >= 128:
                coin_cache.clear()
            coin_cache[(symbol, timeframe, direction, signal_id)] = (time.monotonic(), payload_out)
        return payload_out

    @app.get("/api/chart", responses={
        404: {"description": "Instrument snapshot or selected setup not found"},
        422: DOMAIN_VALIDATION_RESPONSE,
        503: {"description": "No valid market snapshot available"},
    })
    async def chart(symbol: str = Query("BTCUSDT", min_length=2, max_length=40),
                    tf: str = "15m", direction: str = "LONG",
                    signal_id: str | None = Query(None, min_length=1, max_length=256)) -> dict[str, Any]:
        return await coin(symbol, tf, direction, signal_id)

    references_cache: dict[tuple[str, int], tuple[float, dict[str, float]]] = {}

    async def chart_references(payload: dict[str, Any], symbol: str, *,
                               pump_state: dict[str, Any] | None = None) -> dict[str, Any]:
        state = pump_state if pump_state is not None else await _fetch_pump_state(symbol)
        now = _now_ms()
        result = {**payload, "zones": coalesce_chart_flips(payload.get("zones") or (), payload.get("tick_size"))}
        if (state.get("phase") not in {"NEUTRAL", "COMPRESSION", None}
                and max(state.get("last_bar_ts_ms", 0), state.get("last_5m_bar_ts_ms", 0)) >= now - 30 * 60_000):
            result.update(imp_vwap=state.get("imp_vwap"), imp_poc=state.get("imp_poc"), impulse_phase=state["phase"])
        elif state.get("observation_start_ms") and state.get("last_bar_ts_ms", 0) >= now - 30 * 60_000:
            result.update(imp_vwap=state.get("observation_vwap"), imp_poc=state.get("observation_poc"))

        if not projections_only:
            return result
        market = result.get("coin_state") or {}
        tags = dict(market.get("context_tags") or {})
        if tags.get("btc_change_15m") is None:
            btc = await read_snapshot(pool, "coin", "BTCUSDT") or {}
            btc_tags = (btc.get("coin_state") or {}).get("context_tags") or {}
            btc_move = btc_tags.get("btc_change_15m")
            if btc_move is None and symbol != "BTCUSDT":
                async with parquet_sem:
                    minute = await asyncio.to_thread(history.candles, "BTCUSDT", "1m", as_of_ms=now, max_items=16)
                if len(minute) == 16 and minute[-1].ts_ms - minute[0].ts_ms == 900_000 and minute[0].close > 0:
                    btc_move = (minute[-1].close / minute[0].close - 1) * 100
            tags["btc_change_15m"] = btc_move
        result["coin_state"] = {**market, "context_tags": tags}
        same_session = int(result.get("as_of_ms") or now) // TIMEFRAME_MS["1d"] == now // TIMEFRAME_MS["1d"]
        if not same_session:
            result.pop("ppoc_1d", None)
            result.pop("dpoc_1d", None)
        reference = result.get("ppoc_1d")
        cache_key = (symbol, now // TIMEFRAME_MS["1d"])
        if reference is None:
            cached_ref = references_cache.get(cache_key)
            if cached_ref and time.monotonic() - cached_ref[0] < 90:
                daily = cached_ref[1]
            else:
                async with parquet_sem:
                    daily = await asyncio.to_thread(
                        load_daily_reference, history, symbol, now, result["timeframe"], result.get("candles") or (),
                    )
                if not daily.get("ppoc_1d") and not result.get("in_core") and result["timeframe"] != "15m":
                    fetched = await _fetch_binance_klines(
                        symbol, "15m", session=app.state.http_session, sem=app.state.on_demand_sem,
                    )
                    if fetched:
                        daily = daily_volume_reference(MarketSnapshot(
                            symbol, now, candles_15m=tuple(Candle(**bar) for bar in fetched),
                        )) or daily
                if daily:
                    if len(references_cache) >= 128:
                        references_cache.clear()
                    references_cache[cache_key] = (time.monotonic(), daily)
            if daily:
                result.pop("dpoc_1d", None)
                result.update(daily)
        return result

    @app.get("/api/coin", responses={
        404: {"description": "Instrument snapshot or selected setup not found"},
        422: DOMAIN_VALIDATION_RESPONSE,
        503: {"description": "No valid market snapshot available"},
    })
    async def coin(symbol: str = Query("BTCUSDT", min_length=2, max_length=40),
                   tf: str = "15m", direction: str = "LONG",
                   signal_id: str | None = Query(None, min_length=1, max_length=256)) -> dict[str, Any]:
        direction = direction.upper()
        if direction not in {"LONG", "SHORT"}:
            raise HTTPException(422, detail="direction должен быть LONG или SHORT")
        norm_symbol = _normalize_symbol(symbol)
        if signal_id:
            rows = await app.state.read_pool.fetch_all(
                """SELECT signal_id, ts_ms, signal_type, observation_kind, entry_price, sl_price,
                          tp1_price, tp2_price, rr_net, context_json
                   FROM microstructure_events WHERE family='phase' AND signal_id=? AND symbol=?""",
                (signal_id, norm_symbol),
            )
            if rows:
                event = dict(rows[0])
                context = json.loads(event.pop("context_json") or "{}") or {}
                event["plan"] = context.get("plan")
                event["local_hl_5m"] = context.get("local_hl_5m")
                pump_state = await _fetch_pump_state(norm_symbol)
                payload = await make_coin(norm_symbol, tf, direction, None, pump_state=pump_state)
                return {**await chart_references(payload, norm_symbol, pump_state=pump_state), "selected_pump_event": event}
        pump_state = await _fetch_pump_state(norm_symbol)
        return await chart_references(
            await make_coin(norm_symbol, tf, direction, signal_id, pump_state=pump_state),
            norm_symbol,
            pump_state=pump_state,
        )

    @app.get("/api/funnel")
    async def funnel(
        strategy_id: str | None = None,
        tf: str | None = None, profile_method: str | None = None,
        entry_mode: str | None = Query(None, pattern="^(limit|next_open)$"),
    ) -> dict[str, Any]:
        where, params = cohort_filter(since_ms=await statistics_since(), strategy_id=strategy_id, tf=tf,
                                      profile_method=profile_method, entry_mode=entry_mode)
        rows = await app.state.read_pool.fetch_all(f"""
            SELECT s.signal_id,s.symbol,s.strategy_id,s.direction,s.state,s.formed_at_ms,s.triggered_at_ms,
                   s.entered_at_ms,s.closed_at_ms,s.entry_price,s.sl_price,s.tp1_price,s.tp2_price,s.cost_pct,
                   s.rr_net,s.zone_id,s.reject_reason,s.logic_version,s.setup_json,s.entry_fill_px,{LIFECYCLE_FIELDS},
                   w.state AS vst_state,w.position_status AS vst_position_status,w.entry_order_status AS vst_entry_order_status,
                   w.reason AS vst_reason,w.realized_pnl_usdt AS vst_pnl_usdt,w.vst_fill_px AS vst_fill_px,
                   w.filled_qty AS vst_filled_qty,w.execution_json AS vst_execution_json
            FROM signals s
            LEFT JOIN working_trades w ON w.signal_id=s.signal_id AND w.source='bingx_vst'
            WHERE {where} ORDER BY s.formed_at_ms DESC LIMIT 1000
        """, params)  # nosec B608 # Fixed cohort SQL fragments; request values are bound.
        for row in rows:
            row["setup"] = json.loads(row.pop("setup_json") or "null")
            row["fill_rr_net"] = fill_rr(row, row["setup"])
            if row["logic_version"] == SIGNAL_LOGIC_VERSION:
                geometry = ((row["setup"] or {}).get("context_snapshot") or {}).get("geometry") or {}
                row["price_rr"] = geometry.get("rr_gross")
            row["reject_reason_ru"] = REJECT_REASONS_RU.get(row.get("reject_reason"), row.get("reject_reason"))
            v18_flags, risk_usdt, vst = _extract_v18_and_vst(row["setup"], row)
            row["v18_flags"] = v18_flags
            row["risk_usdt"] = risk_usdt
            row["vst"] = vst
        grouped = {state: [row for row in rows if row["state"] == state] for state in STAGES}
        counts = await pool.fetch_all(f"SELECT state, COUNT(DISTINCT signal_id) AS n FROM signals s WHERE {where} GROUP BY state", params)  # nosec B608 # Fixed cohort SQL fragments; request values are bound.
        stage_counts = {row["state"]: row["n"] for row in counts}
        diagnostics = (app.state.reject_diagnostics.snapshot(as_of_ms=_now_ms())
                       if app.state.reject_diagnostics is not None else await read_snapshot(pool, "system", "rejects"))
        return _safe({"items": rows, "stages": grouped, "stage_counts": stage_counts,
                      "diagnostics": diagnostics, "reject_summary": diagnostics, "current_logic_version": SIGNAL_LOGIC_VERSION,
                      **await lifecycle_summary(pool, where, params)})

    @app.get("/api/anomalies", responses={422: DOMAIN_VALIDATION_RESPONSE})
    async def anomalies(filter: str = "AT_ZONE", limit: int = Query(200, ge=1, le=1000)) -> dict[str, Any]:
        if filter not in {"AT_ZONE", "VACUUM", "ALL"}:
            raise HTTPException(422, detail="filter должен быть AT_ZONE, VACUUM или ALL")
        zone = {"AT_ZONE": 1, "VACUUM": 0}.get(filter)
        rows = await app.state.read_pool.fetch_all(
            """SELECT event_id,symbol,ts_ms,kind,z_score,value_usd,near_zone_id,near_zone_label,
                      in_zone,zone_distance_atr,context_json FROM anomalies
               WHERE ts_ms>=? AND (? IS NULL OR in_zone = ?) ORDER BY ts_ms DESC, event_id DESC LIMIT ?""",
            (await statistics_since(), zone, zone, limit),
        )
        for row in rows:
            row["legacy"] = row["kind"] == "oi_z"
            context = row.pop("context_json")
            row["context"] = json.loads(context) if context else None
        return _safe({"filter": filter, "items": rows})

    async def refresh_scalp_cache() -> None:
        while True:
            try:
                signals = await pool.fetch_all(SCALP_SIGNAL_SELECT + """
                    WHERE s.state IN ('FORMING','PENDING','IN_TRADE') AND s.logic_version=?
                    ORDER BY CASE s.state WHEN 'IN_TRADE' THEN 0 WHEN 'PENDING' THEN 1 ELSE 2 END,
                             s.formed_at_ms DESC, s.signal_id
                """, (SIGNAL_LOGIC_VERSION,))
                setups = {}
                for row in signals:
                    setups.setdefault(row["symbol"], _scalp_setup(row))
                items = []
                for symbol in feed.symbols:
                    stamp = _now_ms()
                    market = coin_states.get(symbol, stamp, max_age_ms=90_000)
                    item = await asyncio.to_thread(
                        _scalp_item, feed.store.copy_symbol(symbol), symbol, setups.get(symbol), None, stamp,
                        feed.pump_dump_oi(symbol) if hasattr(feed, "pump_dump_oi") else (),
                        market,
                    )
                    items.append(item)
                items.sort(key=lambda item: (
                    item["setup"] is None,
                    item["zone_distance_atr"] if item["zone_distance_atr"] is not None else math.inf,
                ))
                app.state.scalp_cache = _safe({"items": items, "as_of_ms": _now_ms()})
            except Exception:
                logger.exception("Scalp map refresh failed")
            await asyncio.sleep(30)

    @app.get("/api/scalp-map")
    async def scalp_map() -> dict[str, Any]:
        if projections_only:
            cached = await read_snapshot(pool, "system", "scalp")
            if cached is not None:
                return cached
        return app.state.scalp_cache or {"items": []}

    @app.get("/api/pump-dump")
    async def pump_dump() -> dict[str, Any]:
        engine = app.state.pump_dump_engine
        phases = []
        config_hash = engine.config.config_hash if engine else None
        now_ms = _now_ms()
        if engine is not None:
            for sym, st in sorted(engine.states.items()):
                if st.phase != "NEUTRAL" and (
                    not st.last_bar_ts_ms or now_ms - st.last_bar_ts_ms < 2 * TIMEFRAME_MS["15m"]
                ):
                    phases.append({
                        "symbol": sym, "phase": st.phase, "base_price": st.base_price,
                        "range_low": st.range_low, "range_high": st.range_high,
                        "impulse_high": st.impulse_high, "imp_vwap": st.imp_vwap,
                        "imp_poc": st.imp_poc,
                        "mss_level": st.macro_invalidation or st.last_protected_hl,
                        "macro_invalidation": st.macro_invalidation or st.last_protected_hl,
                        "local_invalidation": st.local_invalidation,
                        "local_invalidation_ts_ms": st.local_invalidation_ts_ms,
                        "pump_pct": st.move_pct, "last_bar_ts_ms": st.last_bar_ts_ms,
                        "tags": list(st.tags), "fuel_state": st.fuel_state,
                        "pump_character": st.pump_character,
                    })
        if projections_only:
            rows = await pool.fetch_all("""
                SELECT symbol,config_hash,state_json FROM pump_dump_state
                WHERE json_extract(state_json,'$.last_bar_ts_ms') >= ?
                ORDER BY symbol
            """, (now_ms - 2 * TIMEFRAME_MS["15m"],))
            for row in rows:
                state = json.loads(row["state_json"])
                if state["phase"] != "NEUTRAL":
                    phases.append({
                        "symbol": row["symbol"], **{key: state.get(key) for key in (
                            "phase", "base_price", "range_low", "range_high", "impulse_high",
                            "imp_vwap", "imp_poc", "last_bar_ts_ms", "fuel_state", "pump_character",
                            "last_bse_reject_reason", "last_bse_reject_ts_ms",
                        )}, "tags": state.get("tags") or [],
                        "pump_pct": _pump_move_pct(state),
                        "mss_level": state.get("macro_invalidation") or state.get("last_protected_hl"),
                        "macro_invalidation": state.get("macro_invalidation") or state.get("last_protected_hl"),
                        "local_invalidation": state.get("local_invalidation"),
                        "local_invalidation_ts_ms": state.get("local_invalidation_ts_ms"),
                    })
            if rows and len({row["config_hash"] for row in rows}) == 1:
                config_hash = rows[0]["config_hash"]
        epoch = await statistics_since()
        signals = await app.state.read_pool.fetch_all(
            "SELECT s.*, m.context_json AS saved_context FROM pump_dump_signals s                JOIN microstructure_events m ON m.family='phase' AND m.signal_id=s.signal_id WHERE s.ts_ms>=? ORDER BY s.ts_ms DESC, s.signal_id DESC LIMIT 100", (epoch,)
        )
        totals = await app.state.read_pool.fetch_all("SELECT COUNT(*) AS total FROM pump_dump_signals WHERE ts_ms>=?", (epoch,))
        signal_ids = [sig["signal_id"] for sig in signals]
        outcomes = await app.state.read_pool.fetch_all(
            """SELECT signal_id, horizon, mfe_pct, mae_pct, ret_close_pct, failure_tag, net_ret_close_pct, intrabar_exit_ambiguous, window_close_pct
               FROM pump_dump_outcomes WHERE signal_id IN (SELECT value FROM json_each(?))""",
            (json.dumps(signal_ids),),
        )
        by_sig: dict[str, dict[str, Any]] = {}
        for row in outcomes:
            by_sig.setdefault(row["signal_id"], {})[row["horizon"]] = {
                "mfe_pct": row["mfe_pct"], "mae_pct": row["mae_pct"],
                "ret_close_pct": row["ret_close_pct"], "failure_tag": row["failure_tag"],
                "net_ret_close_pct": row["net_ret_close_pct"], "window_close_pct": row["window_close_pct"],
                "intrabar_exit_ambiguous": (bool(row["intrabar_exit_ambiguous"])
                                            if row["intrabar_exit_ambiguous"] is not None else None),
            }
        for sig in signals:
            context = json.loads(sig.pop("saved_context") or "{}") or {}
            sig["saved_plan"] = context.get("plan")
            sig["outcome_method"] = context.get("outcome_method", "publication_v1")
            sig["outcomes"] = by_sig.get(sig["signal_id"], {})
            for outcome in sig["outcomes"].values():
                if outcome["failure_tag"] in {
                    "NO_ENTRY_IN_WINDOW", "MISSED_TP1_BEFORE_ENTRY", "MISSED_SL_BEFORE_ENTRY", "AMBIGUOUS_ENTRY_EXIT",
                }:
                    outcome.update(mfe_pct=None, mae_pct=None, ret_close_pct=None)
            sig["legacy"] = config_hash is not None and sig["config_hash"] != config_hash
            sig["observation_only"] = (not sig["is_trade_entry"] if sig["is_trade_entry"] is not None
                                       else sig["sl_price"] is None)
            raw_rules = sig.get("rules_json")
            try:
                sig["rules_matched"] = json.loads(raw_rules) if isinstance(raw_rules, str) and raw_rules else []
            except ValueError:
                sig["rules_matched"] = []
            sig["outcome_end_ms"] = {
                label: outcome_window(sig["ts_ms"], duration, legacy=sig["legacy"] and sig["outcome_method"] == "publication_v1")[1]
                for label, duration in OUTCOME_HORIZONS.items()
            }
        event_stats = await pool.fetch_all("""
            WITH horizons(horizon, h_ms) AS (
                SELECT key, value FROM json_each(?)
            )
            SELECT s.signal_type, h.horizon,
                   COALESCE(json_extract(m.context_json, '$.outcome_method'), 'publication_v1') AS outcome_method,
                   COUNT(o.ret_close_pct) AS samples,
                   COUNT(CASE WHEN o.failure_tag='CENSORED_DATA_GAP' THEN 1 END) AS censored_data_gap,
                   COUNT(o.net_ret_close_pct) AS paired_samples,
                   AVG(CASE WHEN o.net_ret_close_pct IS NOT NULL THEN o.ret_close_pct END) AS paired_gross_pct,
                   AVG(o.net_ret_close_pct) AS net_ret_close_pct,
                   AVG(o.window_close_pct) AS window_close_pct,
                   COUNT(o.window_close_pct) AS window_samples,
                   COUNT(CASE WHEN o.intrabar_exit_ambiguous=1 THEN 1 END) AS uncertain_path,
                   COUNT(CASE WHEN o.failure_tag IN ('NO_ENTRY_IN_WINDOW', 'MISSED_TP1_BEFORE_ENTRY',
                       'MISSED_SL_BEFORE_ENTRY') THEN 1 END) AS without_entry,
                   COUNT(CASE WHEN o.failure_tag IN ('AMBIGUOUS_ENTRY_EXIT', 'AMBIGUOUS_SL_TP1')
                       THEN 1 END) AS ambiguous,
                   COUNT(DISTINCT s.signal_id) AS total_signals,
                   COUNT(o.signal_id) AS evaluated,
                   SUM(CASE WHEN o.signal_id IS NULL AND s.direction IN ('LONG','SHORT')
                                 AND s.ts_ms + h.h_ms <= ? THEN 1 ELSE 0 END) AS missing_history,
                   AVG(CASE WHEN o.failure_tag NOT IN ('NO_ENTRY_IN_WINDOW', 'MISSED_TP1_BEFORE_ENTRY',
                       'MISSED_SL_BEFORE_ENTRY', 'AMBIGUOUS_ENTRY_EXIT') THEN o.mfe_pct END) AS mfe_pct,
                   AVG(CASE WHEN o.failure_tag NOT IN ('NO_ENTRY_IN_WINDOW', 'MISSED_TP1_BEFORE_ENTRY',
                       'MISSED_SL_BEFORE_ENTRY', 'AMBIGUOUS_ENTRY_EXIT') THEN o.mae_pct END) AS mae_pct,
                   AVG(CASE WHEN o.failure_tag NOT IN ('NO_ENTRY_IN_WINDOW', 'MISSED_TP1_BEFORE_ENTRY',
                       'MISSED_SL_BEFORE_ENTRY', 'AMBIGUOUS_ENTRY_EXIT') THEN o.ret_close_pct END) AS ret_close_pct
            FROM pump_dump_signals s
            JOIN microstructure_events m ON m.family='phase' AND m.signal_id=s.signal_id
            CROSS JOIN horizons h
            LEFT JOIN pump_dump_outcomes o ON o.signal_id = s.signal_id AND o.horizon = h.horizon
            WHERE s.ts_ms>=?
            GROUP BY s.signal_type, h.horizon, outcome_method
            ORDER BY s.signal_type, h.h_ms
        """, (json.dumps(OUTCOME_HORIZONS), now_ms, epoch))
        variants = await pool.fetch_all("""
            SELECT s.signal_type, o.horizon,
                   json_extract(m.context_json, '$.outcome_method') AS outcome_method,
                   COUNT(*) AS evaluated, COUNT(o.ret_close_pct) AS samples,
                   COUNT(o.net_ret_close_pct) AS paired_samples,
                   AVG(CASE WHEN o.net_ret_close_pct IS NOT NULL THEN o.ret_close_pct END) AS paired_gross_pct,
                   AVG(o.net_ret_close_pct) AS net_ret_close_pct,
                   AVG(o.ret_close_pct) AS ret_close_pct, AVG(o.window_close_pct) AS window_close_pct,
                   COUNT(o.window_close_pct) AS window_samples, AVG(o.mfe_pct) AS mfe_pct, AVG(o.mae_pct) AS mae_pct,
                   SUM(o.failure_tag IN ('NO_ENTRY_IN_WINDOW','MISSED_TP1_BEFORE_ENTRY','MISSED_SL_BEFORE_ENTRY')) AS without_entry,
                   SUM(o.failure_tag IN ('AMBIGUOUS_ENTRY_EXIT','AMBIGUOUS_SL_TP1')) AS ambiguous,
                   COUNT(CASE WHEN o.intrabar_exit_ambiguous=1 THEN 1 END) AS uncertain_path
            FROM pump_dump_outcomes o JOIN pump_dump_signals s USING(signal_id)
            JOIN microstructure_events m ON m.family='phase' AND m.signal_id=s.signal_id
            WHERE s.ts_ms>=? AND instr(o.horizon, ':')>0
            GROUP BY s.signal_type, o.horizon, outcome_method ORDER BY s.signal_type, o.horizon
        """, (epoch,))
        event_stats.extend(variants)
        cov_rows = await pool.fetch_all("""
            SELECT COUNT(*) AS total_signals,
                   SUM(CASE WHEN oi_adv_available = 1 THEN 1 ELSE 0 END) AS oi_adv_true,
                   SUM(CASE WHEN oi_adv_available = 0 THEN 1 ELSE 0 END) AS oi_adv_false,
                   SUM(CASE WHEN oi_adv_available IS NULL THEN 1 ELSE 0 END) AS oi_adv_null
            FROM pump_dump_signals WHERE ts_ms>=?
        """, (epoch,))
        out_cov = await pool.fetch_all("""
            SELECT COALESCE(SUM(evaluated), 0) AS evaluated,
                   COALESCE(SUM(missing_history), 0) AS missing_history
            FROM (
                WITH horizons(horizon, h_ms) AS (
                    SELECT key, value FROM json_each(?)
                )
                SELECT CASE WHEN o.signal_id IS NOT NULL THEN 1 ELSE 0 END AS evaluated,
                       CASE WHEN o.signal_id IS NULL AND s.direction IN ('LONG','SHORT')
                                 AND s.ts_ms + h.h_ms <= ? THEN 1 ELSE 0 END AS missing_history
                FROM pump_dump_signals s
                CROSS JOIN horizons h
                LEFT JOIN pump_dump_outcomes o ON o.signal_id = s.signal_id AND o.horizon = h.horizon
                WHERE s.ts_ms>=?
            )
        """, (json.dumps(OUTCOME_HORIZONS), now_ms, epoch))
        coverage = {**(cov_rows[0] if cov_rows else {}), **(out_cov[0] if out_cov else {})}
        minute_events = await app.state.read_pool.fetch_all(
            """SELECT e.symbol,e.direction,e.ts_ms,e.kind,e.episode_ms,e.price,e.turnover,e.rvol,
                      e.imbalance,e.oi15,e.received_ms,e.evaluated_ms,e.delivered_ms,
                      e.outbox_id,e.tg_delivery_status,e.tg_ack_ms,o.created_at_ms AS queued_ms
               FROM microstructure_events e LEFT JOIN delivery_outbox o ON o.id=e.outbox_id
               WHERE e.family='minute' AND e.ts_ms>=? ORDER BY e.ts_ms DESC LIMIT 100""", (epoch,))
        breakout_updates = await app.state.read_pool.fetch_all(
            """SELECT symbol,zone_id,status,event_ms AS ts_ms,delivered_ms,delivery_reason,
                      json_extract(event_json, '$.kind') AS kind,event_json AS evidence_json
               FROM breakout_zone_watch WHERE event_ms>=?
               ORDER BY event_ms DESC,symbol,zone_id LIMIT 100""", (epoch,)
        )
        for row in breakout_updates:
            row["evidence"] = json.loads(row.pop("evidence_json"))
        health_snap = (await read_snapshot(pool, "system", "health") or {}) if projections_only else {}
        minute_status = (health_snap.get("minute_status", {})
                         if projections_only else getattr(app.state.feed, "minute_status", lambda: {})())
        universe = (health_snap.get("universe", {})
                    if projections_only else getattr(app.state.feed, "universe_status", lambda: {})())
        health_as_of = health_snap.get("as_of_ms") if projections_only else now_ms
        age_ms = max(0, now_ms - health_as_of) if health_as_of else 0
        freshness_status = "FRESH" if (health_as_of and health_as_of >= recent_snapshot_cutoff(now_ms)) else "STALE"
        active_waves = await app.state.read_pool.fetch_all(
            "SELECT symbol, state_json FROM minute_impulse_waves ORDER BY symbol LIMIT 100"
        )
        episodes = [{"symbol": r["symbol"], **json.loads(r["state_json"])} for r in active_waves]
        delivery = await app.state.read_pool.fetch_all(
            """SELECT COALESCE(SUM(c.delivery_channel='telegram' AND c.reject_reason IS NULL
                                   AND c.delivered_ms IS NULL
                                   AND (o.id IS NULL OR o.state IN ('PENDING','SENDING'))), 0) AS pending,
                      COALESCE(SUM(c.delivery_channel='telegram'
                                   AND (c.reject_reason='expired' OR o.state IN ('EXPIRED','TRANSPORT_EXPIRED','DISPATCH_SLA_BREACH'))), 0) AS expired,
                      COALESCE(SUM(o.state IN ('AMBIGUOUS','AMBIGUOUS_VERIFY')),0) AS ambiguous,
                      COALESCE(SUM(o.state='SENT' AND c.delivered_ms-c.received_ms>=180000),0) AS delivered_late,
                      COALESCE(SUM(c.delivery_channel='internal_trigger' AND c.reject_reason IS NULL),0) AS internal,
                      MAX(CASE WHEN o.state='SENT' THEN c.delivered_ms-c.received_ms END) AS max_since_received_ms
               FROM minute_alert_candidates c LEFT JOIN delivery_outbox o ON o.id=c.outbox_id
               WHERE c.received_ms >= ?""",
            (max(epoch, now_ms - 3600000),),
        )
        if phases:
            symbols_json = json.dumps([phase["symbol"] for phase in phases])
            ticks = await pool.fetch_all("""
                SELECT a.value AS symbol, COALESCE(
                    json_extract(r.payload_json, '$.tick_size'), m.tick_size
                ) AS tick_size
                FROM json_each(?) a
                LEFT JOIN runtime_snapshots r ON r.kind='coin' AND r.snapshot_key=a.value
                LEFT JOIN assets_meta m ON m.symbol=a.value
            """, (symbols_json,))
            tick_by_symbol = {row["symbol"]: row["tick_size"] for row in ticks}
            store = getattr(app.state.feed, "store", None)
            for phase in phases:
                symbol = phase["symbol"]
                metadata = store.asset_metadata(symbol) if store is not None else None
                phase["tick_size"] = (metadata.tick_size if metadata is not None and metadata.tick_size is not None
                                      else tick_by_symbol.get(symbol))
                _round_invalidations(phase, phase["tick_size"])
                phase["mss_level"] = phase["macro_invalidation"]
        return _safe({"minute_events": minute_events, "breakout_updates": breakout_updates,
                      "minute_status": minute_status, "universe": universe, "episodes": episodes,
                      "minute_delivery_1h": delivery[0], "phases": phases, "event_stats": event_stats,
                      "coverage": coverage, "signals": signals, "total_signals": totals[0]["total"],
                      "config_hash": config_hash, "as_of_ms": health_as_of or now_ms,
                      "age_ms": age_ms, "freshness_status": freshness_status})

    @app.get("/api/macro-rebound")
    async def macro_rebound() -> dict[str, Any]:
        now_ms = _now_ms()
        epoch = await statistics_since()
        events = await app.state.read_pool.fetch_all(
            "SELECT * FROM macro_rebound_events WHERE COALESCE(available_at_ms,ts_ms)>=? ORDER BY ts_ms DESC, signal_id DESC LIMIT 100", (epoch,),
        )
        totals = await app.state.read_pool.fetch_all("SELECT COUNT(*) AS total FROM macro_rebound_events WHERE COALESCE(available_at_ms,ts_ms)>=?", (epoch,))
        signal_ids = [ev["signal_id"] for ev in events]
        outcomes = await app.state.read_pool.fetch_all(
            """SELECT signal_id, horizon, evaluated_at_ms, mfe_pct, mae_pct, ret_close_pct, failure_tag
               FROM macro_rebound_outcomes WHERE signal_id IN (SELECT value FROM json_each(?))""",
            (json.dumps(signal_ids),),
        )
        by_sig: dict[str, dict[str, Any]] = {}
        for row in outcomes:
            measured = not row["failure_tag"].startswith("CENSORED_")
            by_sig.setdefault(row["signal_id"], {})[row["horizon"]] = {
                "evaluated_at_ms": row["evaluated_at_ms"],
                "mfe_pct": row["mfe_pct"] if measured else None,
                "mae_pct": row["mae_pct"] if measured else None,
                "ret_close_pct": row["ret_close_pct"] if measured else None,
                "failure_tag": row["failure_tag"],
            }
        for ev in events:
            ev["outcomes"] = by_sig.get(ev["signal_id"], {})
            spread = ev.get("spread_bps")
            for observation in ev["outcomes"].values():
                gross = observation["ret_close_pct"]
                observation["estimated_net_pct"] = (
                    gross - 100 * pump_round_trip_cost_pct(spread)
                    if gross is not None and spread is not None and spread >= 0 else None
                )
            ev["observation_only"] = not ev.get("is_trade_entry")
            for json_field, dest, default in (
                ("tags_json", "tags", []),
                ("pair_status_json", "pair_status", None),
                ("long_liquidations_json", "long_liquidations_usd_by_venue", None),
            ):
                raw = ev.get(json_field)
                try:
                    ev[dest] = json.loads(raw) if isinstance(raw, str) and raw else default
                except ValueError:
                    ev[dest] = default
        event_stats = await app.state.read_pool.fetch_all("""
            SELECT e.subtype, o.horizon, COUNT(CASE WHEN o.failure_tag NOT GLOB 'CENSORED_*' THEN 1 END) AS samples,
                   COUNT(CASE WHEN o.failure_tag='CENSORED_DATA_GAP' THEN 1 END) AS censored_data_gap,
                   COUNT(CASE WHEN o.failure_tag='CENSORED_ENTRY_UNAVAILABLE' THEN 1 END) AS censored_entry_unavailable,
                   AVG(CASE WHEN o.failure_tag NOT GLOB 'CENSORED_*' THEN o.mfe_pct END) AS mfe_pct,
                   AVG(CASE WHEN o.failure_tag NOT GLOB 'CENSORED_*' THEN o.mae_pct END) AS mae_pct,
                   AVG(CASE WHEN o.failure_tag NOT GLOB 'CENSORED_*' THEN o.ret_close_pct END) AS ret_close_pct,
                   COUNT(CASE WHEN e.spread_bps>=0 AND o.failure_tag NOT GLOB 'CENSORED_*' THEN o.ret_close_pct END) AS paired_samples,
                   AVG(CASE WHEN e.spread_bps>=0 AND o.failure_tag NOT GLOB 'CENSORED_*' THEN o.ret_close_pct END) AS paired_gross_pct,
                   AVG(CASE WHEN e.spread_bps>=0 AND o.failure_tag NOT GLOB 'CENSORED_*'
                       THEN o.ret_close_pct - ? - e.spread_bps/100.0 END) AS estimated_net_pct,
                   AVG(CASE WHEN o.failure_tag NOT GLOB 'CENSORED_*' AND o.ret_close_pct IS NOT NULL
                            THEN CASE WHEN o.ret_close_pct > 0 THEN 100.0 ELSE 0.0 END END) AS win_rate_pct
            FROM macro_rebound_events e LEFT JOIN macro_rebound_outcomes o USING(signal_id)
            WHERE COALESCE(e.available_at_ms,e.ts_ms)>=? GROUP BY e.subtype, o.horizon ORDER BY e.subtype, o.horizon
        """, (100 * pump_round_trip_cost_pct(0), epoch))
        return _safe({
            "events": events,
            "event_stats": event_stats,
            "total": totals[0]["total"] if totals else 0,
            "horizons": list(MACRO_REBOUND_HORIZONS),
            "as_of_ms": now_ms,
        })

    @app.get("/api/liquidations/history", responses={
        404: {"description": "No history for this instrument"},
        422: DOMAIN_VALIDATION_RESPONSE,
    })
    async def liquidation_history_view(symbol: str = "BTCUSDT") -> dict[str, Any]:
        symbol = _normalize_symbol(symbol)
        if symbol not in liquidation_history.SYMBOLS:
            raise HTTPException(404, detail="История доступна для BTCUSDT и ETHUSDT")
        end = _now_ms()
        start = end - liquidation_history.WINDOW_MS
        params = (symbol, start, end)
        # Delivery can be started before Engine creates the additive tables.
        schema = await pool.fetch_all("""
            SELECT name FROM sqlite_master
            WHERE type='table' AND name IN ('liquidation_frames','liquidation_executions')
        """)
        frames, executions = [], []
        if len(schema) == 2:
            frames, executions = await asyncio.gather(
                pool.fetch_all("""
                    SELECT as_of_ms, bins_json FROM liquidation_frames
                    WHERE symbol=? AND bucket_ms>=? AND as_of_ms<=? ORDER BY bucket_ms
                """, (symbol, start // liquidation_history.FRAME_MS * liquidation_history.FRAME_MS, end)),
                pool.fetch_all(liquidation_history.EXECUTIONS_QUERY, params),
            )
        return {
            "symbol": symbol, "start_ms": start, "end_ms": end, "frame_ms": liquidation_history.FRAME_MS,
            "frames": [{"ts_ms": row["as_of_ms"], "bins": json.loads(row["bins_json"])}
                       for row in frames if row["as_of_ms"] >= start],
            "executions": executions,
        }

    @app.get("/api/liquidations", responses={
        404: {"description": "Tracked instrument snapshot not ready"},
        422: DOMAIN_VALIDATION_RESPONSE,
    })
    async def liquidations(symbol: str = "BTCUSDT") -> dict[str, Any]:
        symbol = _normalize_symbol(symbol)
        if not projections_only:
            market = coin_states.get(symbol, _now_ms(), max_age_ms=180_000)
            if market is not None:
                return _safe({"symbol": symbol, "as_of_ms": market.as_of_ms, **asdict(market.liquidation)})
        rows = await pool.fetch_all("""
            SELECT as_of_ms,json_extract(payload_json,'$.liquidation') AS data
            FROM runtime_snapshots WHERE kind='coin' AND snapshot_key=?
        """, (symbol,))
        if not rows or not rows[0]["data"]:
            health = await read_snapshot(pool, "system", "health") if projections_only else None
            core = (health or {}).get("core_symbols", ()) if projections_only else getattr(app.state.feed, "symbols", ())
            if symbol in core:
                raise HTTPException(404, detail="Снимок инструмента ещё недоступен")
            return {"symbol": symbol, "available": False, "clusters": [],
                    "top_magnet": None, "bottom_magnet": None}
        return {"symbol": symbol, "available": True, "as_of_ms": rows[0]["as_of_ms"], **json.loads(rows[0]["data"])}

    @app.get("/api/working-trades")
    async def working_trades(
        source: str | None = Query(None, pattern="^(candle_simulation|bingx_vst)$"),
        limit: int = Query(100, ge=1, le=250), offset: int = Query(0, ge=0),
    ) -> dict[str, Any]:
        items = await read_working_trades(pool, source=source, limit=limit, offset=offset,
                                          since_ms=await statistics_since())
        return _safe({"items": items, "limit": limit, "offset": offset})

    @app.get("/api/working-trades/{signal_id}", responses={404: {"description": "Trade not found"}})
    async def working_trade(signal_id: str) -> dict[str, Any]:
        items = await read_working_trades(pool, signal_id=signal_id, limit=1)
        if not items:
            raise HTTPException(404, detail="Сделка не найдена")
        return _safe(items[0])

    @app.get("/api/stats", responses={422: DOMAIN_VALIDATION_RESPONSE})
    async def stats(
        since_start: bool = False, since_ms: int | None = Query(None, ge=0),
        source: str | None = Query(None, pattern="^(candle_simulation|bingx_vst)$"),
        strategy_id: str | None = None, tf: str | None = None, symbol: str | None = None,
        profile_method: str | None = None, entry_mode: str | None = Query(None, pattern="^(limit|next_open)$"),
        direction: str | None = Query(None, pattern="^(LONG|SHORT)$"),
    ) -> dict[str, Any]:
        if tf and tf not in TIMEFRAME_MS:
            raise HTTPException(422, detail="Неизвестный таймфрейм")
        epoch = await statistics_since()
        cutoff = max(epoch, since_ms or 0, app.state.started_at_ms if since_start else 0) or None
        version = SIGNAL_LOGIC_VERSION
        decision_policy_id, outcome_policy_id = DECISION_POLICY_ID, OUTCOME_POLICY_ID
        where, params = cohort_filter(since_ms=cutoff, strategy_id=strategy_id,
                                      tf=tf, symbol=_normalize_symbol(symbol) if symbol else None, direction=direction,
                                      profile_method=profile_method, entry_mode=entry_mode)
        policy_cohorts = await pool.fetch_all(f"""
            SELECT s.logic_version,s.decision_policy_id,t.outcome_policy_id,
                   COUNT(DISTINCT s.signal_id) AS n,
                   COUNT(t.signal_id) AS outcome_count,AVG(t.pnl_r_net) AS track_b_mean_r
            FROM signals s LEFT JOIN trades_outcomes t ON t.signal_id=s.signal_id AND t.track_type='TRACK_B_HOLD'
            WHERE {where}
            GROUP BY s.logic_version,s.decision_policy_id,t.outcome_policy_id
            ORDER BY s.logic_version DESC,s.decision_policy_id,t.outcome_policy_id
        """, params)  # nosec B608 # Fixed cohort SQL fragments; request values are bound.
        selected, selected_params = outcome_cohort(where, params, outcome_policy_id)
        lifecycle = await lifecycle_summary(pool, where, params)
        vst_rows = await pool.fetch_all(f"""
            SELECT w.state,w.entered_at_ms,w.position_status,w.realized_pnl_usdt,w.entry_order_status
            FROM working_trades w JOIN signals s USING(signal_id)
            WHERE w.source='bingx_vst' AND {where}
        """, params) if source != "candle_simulation" else []  # nosec B608 # Fixed cohort SQL fragments; request values are bound.
        vst = vst_summary(vst_rows)
        if source == "bingx_vst":
            return _safe({"source": source, "logic_version": version, "since_ms": cutoff,
                          "cohort_summary": vst, "bingx_vst": vst, "current_logic_version": SIGNAL_LOGIC_VERSION, **lifecycle})
        plans, all_outcomes, track_c_rows, hit_rows, missed_gaps, failures = await asyncio.gather(
            pool.fetch_all(SIGNALS + f" WHERE {where}", params),
            pool.fetch_all(f"""{selected}
                SELECT o.*,s.strategy_id,s.direction,s.logic_version,s.entered_at_ms,s.closed_at_ms,s.rr_net,s.formed_at_ms,
                       s.entry_price,s.entry_fill_px,s.sl_price,s.tp1_price,s.tp2_price,s.cost_pct,s.decision_policy_id,
                       b.outcome_policy_id,COALESCE(b.risk_scale,CASE WHEN (
                           json_extract(s.setup_json,'$.structure_tf')='15m' OR
                           json_extract(s.setup_json,'$.counter_trend')=1) THEN 0.5 ELSE 1.0 END) AS risk_scale,
                       (json_extract(s.setup_json,'$.geometry.exit_policy.mode')='tp1_full' OR
                        s.tp1_price=s.tp2_price) AS tp1_full
                FROM outcomes_ab o JOIN selected_signals s USING(signal_id)
                JOIN selected_outcomes a ON a.signal_id=s.signal_id AND a.track_type='TRACK_A_BE'
                JOIN selected_outcomes b ON b.signal_id=s.signal_id AND b.track_type='TRACK_B_HOLD'
                     AND b.outcome_policy_id IS a.outcome_policy_id
                ORDER BY COALESCE(o.track_b_exit_ts_ms,o.track_a_exit_ts_ms),s.signal_id
            """, selected_params),  # nosec B608 # Fixed cohort SQL fragments; request values are bound.
            pool.fetch_all(f"""{selected}
                SELECT COUNT(DISTINCT o.signal_id) AS n,
                       AVG(o.pnl_r_net) AS mean_r,
                       SUM(CASE WHEN o.exit_reason IN (SELECT value FROM json_each(?)) THEN 1 ELSE 0 END) AS be_exits,
                       SUM(CASE WHEN o.exit_reason='TP2' THEN 1 ELSE 0 END) AS tp2_exits,
                       SUM(CASE WHEN o.exit_reason IN ('SL','AMBIGUOUS_SL') THEN 1 ELSE 0 END) AS sl_exits,
                       SUM(CASE WHEN o.exit_reason LIKE 'AMBIGUOUS%' THEN 1 ELSE 0 END) AS ambiguous_intrabar_count
                FROM selected_outcomes o
                WHERE o.track_type='TRACK_C_BE_1R'
            """, (*selected_params, json.dumps(BE_EXIT_REASONS))),  # nosec B608 # Fixed cohort SQL fragments; request values are bound.
            pool.fetch_all(f"""
                SELECT e.signal_id,
                       MIN(CASE WHEN e.kind='TP1_PARTIAL' THEN e.event_ts_ms END) AS tp1_partial,
                       MIN(CASE WHEN e.kind='TP_TOUCHED' AND e.track='TP1' THEN e.event_ts_ms END) AS tp1_touch
                FROM trade_events e JOIN signals s USING(signal_id)
                WHERE e.source='candle_simulation' AND e.kind IN ('TP1_PARTIAL','TP_TOUCHED') AND {where}
                GROUP BY e.signal_id
            """, params),  # nosec B608 # Fixed cohort SQL fragments; request values are bound.
            pool.fetch_all(f"""
                SELECT COUNT(json_extract(e.payload_json,'$.min_gap_to_entry_pct')) AS missed_gap_count,
                       AVG(json_extract(e.payload_json,'$.min_gap_to_entry_pct')) AS min_gap_to_entry_pct,
                       AVG(json_extract(e.payload_json,'$.min_gap_to_entry_atr')) AS min_gap_to_entry_atr
                FROM trade_events e JOIN signals s USING(signal_id)
                WHERE e.source='candle_simulation' AND e.kind='MISSED' AND s.state='MISSED' AND {where}
            """, params),  # nosec B608 # Fixed cohort SQL fragments; request values are bound.
            pool.fetch_all(f"""{selected}, unique_plans AS (
                    SELECT DISTINCT s.strategy_id,tag.value AS reason,s.signal_id,s.symbol,s.direction,
                           json_extract(s.setup_json,'$.structure_tf') AS tf,
                           COALESCE(s.closed_at_ms,s.formed_at_ms) AS event_ms
                    FROM selected_outcomes o JOIN selected_signals s USING(signal_id),json_each(o.diagnostic_tags_json) tag
                ), ranked AS (
                    SELECT *, COUNT(*) OVER (PARTITION BY strategy_id,reason) AS n,
                           ROW_NUMBER() OVER (PARTITION BY strategy_id,reason
                               ORDER BY event_ms DESC,signal_id) AS rank FROM unique_plans
                )
                SELECT * FROM ranked WHERE rank <= 5 ORDER BY strategy_id,reason,rank
            """, selected_params),  # nosec B608 # Fixed cohort SQL fragments; request values are bound.
        )
        outcomes = all_outcomes
        calendar_groups = {"WEEKDAY": [], "WEEKEND": []}
        session_groups = {"ASIA": [], "LONDON_OPEN": [], "NY_OPEN": [], "OFF_HOURS": [], "WEEKEND": []}
        for row in outcomes:
            stamp = row["entered_at_ms"] or row["formed_at_ms"]
            weekend, _ = cme_weekend(stamp)
            calendar_groups["WEEKEND" if weekend else "WEEKDAY"].append(row)
            session_groups.setdefault(session_tag_utc(stamp), []).append(row)
        calendar_cohorts = {key: episode_statistics(rows) for key, rows in calendar_groups.items()}
        session_cohorts = {key: episode_statistics(rows) for key, rows in session_groups.items()}
        episode_stats = episode_statistics(outcomes)
        summary = {**model_summary(plans, outcomes, {row["signal_id"]: row for row in hit_rows}),
                   **missed_gaps[0], **episode_stats}
        publication = {"PUBLISHED": 0, "UNPUBLISHED_15M": 0}
        for plan in plans:
            if plan["published"]:
                publication["PUBLISHED"] += 1
            elif plan.get("structure_tf") == "15m":
                publication["UNPUBLISHED_15M"] += 1
        by_strategy: dict[str, list[dict[str, Any]]] = {strategy: [] for strategy in STRATEGIES}
        equity = []
        running = 0.0
        for row in outcomes:
            by_strategy.setdefault(row["strategy_id"], []).append(row)
            b_pnl = row.get("track_b_r")
            if b_pnl is not None:
                running += float(b_pnl)
                equity.append({"ts_ms": row.get("track_b_exit_ts_ms"), "r_cumulative": running})
        entries_by_strategy = {}
        for plan in plans:
            if plan["entered_at_ms"] is not None:
                entries_by_strategy.setdefault(plan["strategy_id"], []).append(plan["touch_only_fill"])
        strategy_stats = {}
        for strategy, rows in by_strategy.items():
            deltas = [row["track_b_r"] - row["track_a_r"] for row in rows
                      if row.get("track_a_r") is not None and row.get("track_b_r") is not None]
            whipsaws = sum(int(row.get("be_whipsaw_flag") or 0) for row in rows)
            episodes = episode_statistics(rows)
            strategy_stats[strategy] = {**episodes,
                **trajectory_metrics(rows, entries_by_strategy.get(strategy, ()), n_eff=episodes["n_eff"]),
                "track_a_mean_r": _mean(row.get("track_a_r") for row in rows),
                "track_b_mean_r": _mean(row.get("track_b_r") for row in rows),
                "delta_mean": _mean(deltas),
                "be_whipsaw_rate": whipsaws / len(rows) if rows else None,
                "mfe_r_mean": _mean(row.get("mfe_r") for row in rows),
                "mae_r_mean": _mean(row.get("mae_r") for row in rows)}
        diagnostics = (app.state.reject_diagnostics.snapshot(as_of_ms=_now_ms())
                       if app.state.reject_diagnostics is not None else await read_snapshot(pool, "system", "rejects"))
        by_version = {}
        for row in outcomes:
            key = (row["logic_version"], row["strategy_id"], row["direction"],
                   row["decision_policy_id"], row["outcome_policy_id"])
            by_version.setdefault(key, []).append(row)
        cohorts = [
            {"logic_version": version, "strategy_id": strategy, "direction": side, "n": len(rows),
             "decision_policy_id": decision, "outcome_policy_id": outcome,
             "track_a_mean_r": _mean(row["track_a_r"] for row in rows),
             "track_b_mean_r": _mean(row["track_b_r"] for row in rows)}
            for (version, strategy, side, decision, outcome), rows in by_version.items()
        ]
        failure_matrix = {}
        for row in failures:
            item = failure_matrix.setdefault((row["strategy_id"], row["reason"]), {
                "strategy_id": row["strategy_id"], "reason": row["reason"], "n": row["n"], "trades": [],
            })
            item["trades"].append({key: row[key] for key in ("signal_id", "symbol", "direction", "tf")})
        recent_rows = await pool.fetch_all(f"""{selected}
            SELECT s.signal_id,s.symbol,s.strategy_id,s.direction,s.state,s.logic_version,s.formed_at_ms,
                   s.entered_at_ms,s.closed_at_ms,s.entry_price,s.entry_fill_px,s.sl_price,s.tp1_price,s.tp2_price,
                   s.rr_net,s.cost_pct,s.setup_json,s.terminal_reason,s.decision_policy_id,s.fill_evidence,s.markouts_json,
                   b.outcome_policy_id,b.funding_carry_pct,b.funding_carry_r,b.pnl_r_net_with_carry,
                   b.pnl_r_net AS model_pnl_r,{LIFECYCLE_FIELDS},
                   w.state AS vst_state,w.position_status AS vst_position_status,w.entry_order_status AS vst_entry_order_status,
                   w.reason AS vst_reason,w.realized_pnl_usdt AS vst_pnl_usdt,w.vst_fill_px AS vst_fill_px,
                   w.filled_qty AS vst_filled_qty,w.execution_json AS vst_execution_json
            FROM selected_signals s
            LEFT JOIN working_trades w ON w.signal_id=s.signal_id AND w.source='bingx_vst'
            LEFT JOIN selected_outcomes b ON b.signal_id=s.signal_id AND b.track_type='TRACK_B_HOLD'
            ORDER BY s.formed_at_ms DESC
            LIMIT 40
        """, selected_params)  # nosec B608 # Fixed cohort SQL fragments; request values are bound.
        recent_trades: list[dict[str, Any]] = []
        for row in recent_rows:
            setup = json.loads(row.pop("setup_json") or "null") or {}
            v18_flags, risk_usdt, vst_item = _extract_v18_and_vst(setup, row)
            recent_trades.append({
                "signal_id": row["signal_id"],
                "symbol": row["symbol"],
                "strategy_id": row["strategy_id"],
                "direction": row["direction"],
                "state": "CENSORED_AFTER_ENTRY" if row["terminal_reason"] == "CENSORED_AFTER_ENTRY" else row["state"],
                "logic_version": row["logic_version"],
                **{key: row[key] for key in ("decision_policy_id", "outcome_policy_id", "fill_evidence",
                                             "funding_carry_pct", "funding_carry_r", "pnl_r_net_with_carry",
                                             "model_pnl_r", "tg_ack_ms", "first_touch_ms", "first_touch_source",
                                             "structural_candle_close_ms", "evaluation_started_at_ms", "admitted_at_ms",
                                             "root_outbox_created_at_ms")},
                **(json.loads(row["markouts_json"]) if row["markouts_json"] else {}),
                "tf": setup.get("structure_tf"), "entry_mode": setup.get("entry_mode"),
                "setup_kind": setup.get("setup_kind"),
                "formed_at_ms": row["formed_at_ms"],
                "entered_at_ms": row["entered_at_ms"],
                "closed_at_ms": row["closed_at_ms"],
                "entry_price": row["entry_fill_px"] if row["entry_fill_px"] is not None else row["entry_price"],
                "sl_price": row["sl_price"],
                "tp1_price": row["tp1_price"],
                "tp2_price": row["tp2_price"],
                "rr_net": row["rr_net"], "fill_rr_net": fill_rr(row, setup),
                "terminal_reason": row["terminal_reason"],
                "v18_flags": v18_flags,
                "risk_usdt": risk_usdt,
                "vst": vst_item,
            })
        return _safe({"strategies": strategy_stats, "strategy_cohorts": cohorts, "equity_curve": equity,
                      "logic_version": version, "signal_logic_version": SIGNAL_LOGIC_VERSION,
                      "decision_policy_id": decision_policy_id, "outcome_policy_id": outcome_policy_id,
                      "policy_cohorts": policy_cohorts, "statistics_since_ms": epoch,
                      "excluded_ambiguous": 0, "publication_cohorts": publication,
                      "calendar_cohorts": calendar_cohorts, "session_cohorts": session_cohorts,
                      "cohort_summary": summary, "since_ms": cutoff, "source": "candle_simulation",
                      "outcomes_source": "candle_simulation",
                      "paired_tracks": {"count": len(outcomes), "methods": "overlap episodes and deterministic bounds",
                                        "be_whipsaw_rate": sum(int(row.get("be_whipsaw_flag") or 0) for row in outcomes) / len(outcomes) if outcomes else None},
                      "track_c_be_1r": track_c_rows[0] if track_c_rows else {"n": 0, "mean_r": None, "be_exits": 0, "tp2_exits": 0, "sl_exits": 0},
                      "bingx_vst": vst, "recent_trades": recent_trades, "failure_matrix": list(failure_matrix.values()),
                      "reject_summary": diagnostics, "rejects_scope": "global_unfiltered",
                      "current_logic_version": SIGNAL_LOGIC_VERSION, **lifecycle})

    MAX_WS_CLIENTS = 64

    @app.websocket("/ws/live")
    async def ws_live(websocket: WebSocket) -> None:
        if not web_authorized(websocket.headers.get("authorization", "")):
            await websocket.close(code=1008)
            return
        raw_symbol = websocket.query_params.get("symbol", "BTCUSDT")
        timeframe = websocket.query_params.get("tf", "5m")
        if timeframe not in TIMEFRAME_NAMES or len(raw_symbol) > 40:
            await websocket.close(code=1008)
            return
        try:
            symbol = _normalize_symbol(raw_symbol)
        except HTTPException:
            await websocket.close(code=1008)
            return
        if len(app.state.ws_clients) >= MAX_WS_CLIENTS:
            await websocket.close(code=1013)
            return
        app.state.ws_clients.add(websocket)
        try:
            await websocket.accept()
        except Exception:
            app.state.ws_clients.discard(websocket)
            raise
        previous_messages = -1
        previous_candle = None
        previous_context_ms = 0
        try:
            while True:
                feed_obj = app.state.feed
                stats = _feed_stats(feed_obj)
                count = stats.get("ws_messages", 0)
                now_ms = _now_ms()
                market_ok, _, _ = _market_health(feed_obj, stats, now_ms)
                payload: dict[str, Any] = {"type": "heartbeat", "as_of_ms": now_ms,
                                           "market_data_ok": market_ok,
                                           "ws_messages": count, "ws_lag_ms": stats.get("latest_ws_delay_ms")}
                if projections_only:
                    mono = time.monotonic()
                    cached_health = app.state.ws_health_cache
                    if cached_health is None or mono - cached_health[0] >= 0.9:
                        projection = await read_snapshot(pool, "system", "health") or {}
                        app.state.ws_health_cache = (mono, projection)
                    else:
                        projection = cached_health[1]
                    market_stamp = projection.get("as_of_ms")
                    market_fresh = _projection_is_fresh(market_stamp, now_ms)
                    payload.update(market_as_of_ms=market_stamp, market_data_fresh=market_fresh,
                                   market_data_ok=market_fresh and projection.get("ok") is True,
                                   ws_messages=projection.get("ws_messages"),
                                   ws_lag_ms=projection.get("ws_lag_ms", projection.get("latest_ws_delay_ms")))
                    cache = getattr(app.state, "ws_proj_cache", None)
                    if cache is None:
                        cache = {}
                        app.state.ws_proj_cache = cache
                    cache_key = (symbol, timeframe)
                    cached = cache.get(cache_key)
                    if cached is not None and now_ms - cached[0] < 900:
                        coin = cached[1]
                    else:
                        rows = await pool.fetch_all("""
                            SELECT as_of_ms,json_extract(payload_json,'$.price') AS price,
                                   json_extract(payload_json,'$.price_ts_ms') AS price_ts_ms,
                                   json_extract(payload_json,'$.live_candles.' || ?) AS candle
                            FROM runtime_snapshots WHERE kind='coin' AND snapshot_key=?
                        """, (timeframe, symbol))
                        coin = rows[0] if rows else None
                        cache[cache_key] = (now_ms, coin)
                        if len(cache) > 512:
                            cache.clear()
                    symbol_fresh = coin is not None and _projection_is_fresh(coin["as_of_ms"], now_ms)
                    payload["symbol_data_fresh"] = symbol_fresh
                    if coin is not None and symbol_fresh and coin["as_of_ms"] > previous_context_ms:
                        previous_context_ms = coin["as_of_ms"]
                        payload.update(type="market_update", prices=[{
                            "symbol": symbol, "price": coin["price"], "price_ts_ms": coin["price_ts_ms"],
                        }], candles=[])
                        if coin["candle"]:
                            live_row = json.loads(coin["candle"])
                            if live_row["ts_ms"] <= now_ms < live_row["ts_ms"] + TIMEFRAME_MS[timeframe]:
                                payload["candles"].append({
                                    "symbol": symbol, "timeframe": timeframe, **live_row, "bar_status": "provisional",
                                })
                elif feed_obj is not None and count != previous_messages:
                    payload["type"] = "market_update"
                    payload["candles"] = []
                    if symbol in feed_obj.symbols or symbol in getattr(feed_obj, "hot_symbols", ()):
                        market = feed_obj.store.latest_market(symbol)
                        live = feed_obj.live_candle(symbol, timeframe) if hasattr(feed_obj, "live_candle") else None
                        candle = live or feed_obj.store.latest_candle(symbol, timeframe, as_of_ms=now_ms)
                        if candle is not None and candle != previous_candle:
                            previous_candle = candle
                            payload["candles"].append({
                                "symbol": symbol, "timeframe": timeframe, **asdict(candle),
                                "bar_status": "provisional" if live is not None else "final",
                            })
                        if now_ms - previous_context_ms >= 5000:
                            snapshot = feed_obj.store.build_snapshot(symbol, as_of_ms=now_ms)
                            state = coin_states.get(symbol, now_ms, max_age_ms=180_000)
                            payload["timeframe_context"] = {
                                "live_candle_1d": snapshot.live_candle_1d,
                                "spot_cvd_15m": snapshot.spot_cvd_15m, "futures_cvd_15m": snapshot.futures_cvd_15m,
                                "structure_trends": state.structure_trends if state else {},
                                "universe": {"symbol_contour": feed_obj.universe_status(symbol)["symbol_contour"]},
                            }
                            previous_context_ms = now_ms
                        payload["prices"] = [{"symbol": symbol, "price": market[1] if market else None,
                            "price_ts_ms": feed_obj.ticker_updated_at(symbol)
                            if hasattr(feed_obj, "ticker_updated_at") else None}]
                    previous_messages = count
                await asyncio.wait_for(websocket.send_json(_safe(payload)), timeout=5.0)
                await asyncio.sleep(1)
        except (WebSocketDisconnect, asyncio.TimeoutError):
            pass
        finally:
            app.state.ws_clients.discard(websocket)

    return app


def _normalize_symbol(symbol: str) -> str:
    try:
        return binance_usdm_symbol(symbol)
    except ValueError as exc:
        raise HTTPException(422, detail="Ожидается Binance Futures USDT-пара") from exc


async def _fetch_binance_klines(
    symbol: str, timeframe: str, limit: int = 300, *,
    session: aiohttp.ClientSession | None = None,
    sem: asyncio.Semaphore | None = None,
) -> list[dict[str, Any]]:
    query = urlencode({"symbol": symbol, "interval": timeframe, "limit": limit})
    url = f"https://fapi.binance.com/fapi/v1/klines?{query}"
    headers = {"User-Agent": "EdgeHunter/2.0"}

    async def do_get(active_session: aiohttp.ClientSession) -> Any:
        try:
            async with active_session.get(url, headers=headers) as resp:
                if resp.status != 200:
                    return []
                return await resp.json(loads=json.loads)
        except (aiohttp.ClientError, TimeoutError, ValueError):
            return []

    async def run_with_sem() -> Any:
        if session is not None:
            return await do_get(session)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5.0)) as owned:
            return await do_get(owned)

    if sem is not None:
        async with sem:
            raw = await run_with_sem()
    else:
        raw = await run_with_sem()
    return _parse_binance_klines(raw)


def _parse_binance_klines(raw: Any) -> list[dict[str, Any]]:
    if not isinstance(raw, list):
        return []
    candles = []
    for item in raw:
        if not isinstance(item, list) or len(item) < 8:
            continue
        try:
            stamp = int(item[0])
            opened, high, low, close, volume = (float(value) for value in item[1:6])
            quote_volume = float(item[7])
            if (stamp < 0 or not all(math.isfinite(value) for value in (opened, high, low, close, volume, quote_volume))
                    or not 0 < low <= min(opened, close) <= max(opened, close) <= high
                    or min(volume, quote_volume) < 0):
                continue
            candles.append({"ts_ms": stamp, "open": opened, "high": high, "low": low, "close": close,
                            "volume": volume, "quote_volume": quote_volume})
        except (OverflowError, TypeError, ValueError):
            continue
    candles.sort(key=lambda bar: bar["ts_ms"])
    return candles


def _round_invalidations(row: dict, tick_size: float | None) -> None:
    if tick_size is None or not math.isfinite(tick_size) or tick_size <= 0:
        return
    for key in ("local_invalidation", "macro_invalidation"):
        price = row.get(key)
        if isinstance(price, (float, int)) and math.isfinite(price):
            row[key] = round_to_tick(price, tick_size)


def _pump_move_pct(state: Mapping[str, Any]) -> float | None:
    stored = state.get("move_pct")
    if isinstance(stored, (int, float)) and math.isfinite(stored):
        return stored
    base = state.get("base_price")
    reference = state.get("impulse_high") or state.get("impulse_low") or state.get("last_close")
    if not (isinstance(base, (int, float)) and math.isfinite(base) and base > 0
            and isinstance(reference, (int, float)) and math.isfinite(reference) and reference > 0):
        return None
    return (reference / base - 1) * 100


def _classify_rest_chart_candles(candles, width, as_of_ms) -> list[dict]:
    visible = [bar for bar in candles if bar["ts_ms"] <= as_of_ms]
    # Unbounded REST klines have no final bit. A stale response can still
    # contain a forming tail even after its scheduled close on our clock.
    return [
        {**bar, "bar_status": (
            "final" if index + 1 < len(visible) and bar["ts_ms"] + width <= as_of_ms
            else "provisional"
        )}
        for index, bar in enumerate(visible)
    ]


async def _on_demand_coin_fallback(
    pool, symbol: str, timeframe: str, direction: str, *,
    session: aiohttp.ClientSession | None = None,
    sem: asyncio.Semaphore | None = None,
) -> dict[str, Any] | None:
    pd_rows = await pool.fetch_all(
        PUMP_DUMP_STATE_SQL, (symbol,),
    )
    pd_state = json.loads(pd_rows[0]["state_json"]) if pd_rows else None
    candles = await _fetch_binance_klines(symbol, timeframe, limit=500, session=session, sem=sem)
    if not candles and pd_state is None:
        return None
    as_of_ms = _now_ms()
    width = TIMEFRAME_MS[timeframe]
    candles = _classify_rest_chart_candles(candles, width, as_of_ms)
    price = candles[-1]["close"] if candles else (pd_state or {}).get("last_close")
    if price is None and pd_state is None:
        return None
    phase = (pd_state or {}).get("phase") or "NEUTRAL"
    pump_pct = _pump_move_pct(pd_state or {})
    tags = list((pd_state or {}).get("tags") or [])
    return _safe({
        "symbol": symbol,
        "timeframe": timeframe,
        "price": price,
        "price_ts_ms": (min(as_of_ms, int(candles[-1]["ts_ms"]) + width) if candles
                        else (pd_state or {}).get("last_bar_ts_ms")),
        "as_of_ms": as_of_ms,
        "source_venue": "binanceusdm",
        "candles": candles,
        "flows": [],
        "zones": [],
        "tick_size": None,
        "has_spot_market": None,
        "coin_state": {
            "symbol": symbol,
            "as_of_ms": as_of_ms,
            "universe": "ON_DEMAND",
            "data_complete": False,
            "data_gaps": ["non_core_on_demand"],
            "phase": phase,
            "pump_pct": pump_pct,
            "context_tags": {"pump_dump_tags": tags},
            "liquidation_empty_reason": "Вне CORE-списка (on-demand свечи Binance)",
        },
        "liquidation": {"bins": [], "empty_reason": "Вне CORE-списка (on-demand свечи Binance)"},
        "structure_decisions": [],
        "scenario": None,
        "scenario_direction": direction,
        "vst_events": [],
        "model_events": [],
        "stale": not candles,
        "price_source": "binance_rest" if candles else "archive_state",
        **candle_metadata(candles, timeframe, as_of_ms),
        "on_demand_fallback": True,
    })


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


def _projection_is_fresh(stamp, now_ms: int) -> bool:
    return isinstance(stamp, int) and recent_snapshot_cutoff(now_ms) <= stamp <= now_ms


def _market_health(feed, stats, now_ms):
    if feed is None:
        return None, 0, None
    fresh = feed.fresh_ticker_count(now_ms) if hasattr(feed, "fresh_ticker_count") else 0
    last_trade = getattr(feed, "last_binance_trade_ms", None)
    age = max(0, now_ms - last_trade) if last_trade is not None else None
    expected = stats.get("symbols_loaded") or 0
    ok = bool(expected and fresh * 10 >= expected * 9
              and age is not None and age <= 30_000 and not stats.get("decode_errors"))
    return ok, fresh, age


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


def _pss_bytes() -> int | None:
    try:
        for line in Path("/proc/self/smaps_rollup").read_text().splitlines():
            if line.startswith("Pss:"):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return None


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
    return _shared_now_ms()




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


def _scalp_setup(row):
    setup = json.loads(row["setup_json"] or "{}")
    expires = _replay_limits(row)[0] if setup.get("entry_mode") and setup.get("structure_tf") else None
    return {
        "signal_id": row["signal_id"], "strategy_id": row["strategy_id"],
        "logic_version": row["logic_version"],
        "direction": row["direction"], "state": row["state"], "expires_at_ms": expires,
        "zone": {"zone_id": row["zone_id"], "low": row["low_price"], "high": row["high_price"],
                 "side": row["side"], "score": row["score"], "sources": json.loads(row["sources_json"]),
                 "is_active": bool(row["is_active"]),
                 "structure": json.loads(row["structure_json"] or "null")},
        "plan": {**{field: row[field] for field in ("strategy_id", "entry", "sl", "tp1", "tp2",
                                                   "entry_fill_px", "cost_pct", "rr_net")},
                 **setup,
                 "geometry": (setup.get("context_snapshot") or {}).get("geometry"),
                 "price_rr": abs(row["tp2"] - row["entry"]) / abs(row["entry"] - row["sl"])
                 if all(row.get(key) is not None for key in ("entry", "sl", "tp2")) and row["entry"] != row["sl"] else None},
    }


def _scalp_watch(coin):
    zone_by_id = {zone["zone_id"]: zone for zone in coin.get("zones", ())}
    for decision in coin.get("structure_decisions", ()):
        if (decision.get("zone_tier") != "WATCH_BY_FACT"
                and decision.get("reject_reason") != "COURSE_WATCH_CONFIRMATION"):
            continue
        zone = zone_by_id.get(decision["zone_id"])
        if zone:
            reason = decision.get("reject_reason")
            return {
                "direction": decision["direction"], "zone": zone,
                "reject_reason": reason, "reject_reason_ru": REJECT_REASONS_RU.get(reason, reason),
                "watch_confirmation": decision.get("watch_confirmation"),
                "course_score": decision.get("course_score"),
                "score_breakdown": decision.get("score_breakdown"),
            }
    return None


def _scalp_oi_delta(coin, market):
    oi_delta = market.get("oi_delta_15m_usd")
    if oi_delta is not None:
        return oi_delta
    oi_chg = market.get("oi_chg_15m")
    venues = (coin.get("derivatives") or {}).get("venues") or {}
    binance_oi_usd = venues.get("binanceusdm", {}).get("oi_usd")
    if oi_chg is None or binance_oi_usd is None:
        return None
    percent = float(oi_chg)
    denominator = 100.0 + percent
    if not denominator:
        return None
    return float(binance_oi_usd) * percent / denominator


def _scalp_projection_item(coin, setup):
    market = coin["coin_state"]
    watch = _scalp_watch(coin) if setup is None else None
    zone = setup["zone"] if setup else (watch or {}).get("zone")
    oi_delta = _scalp_oi_delta(coin, market)
    stage = "WATCH" if watch else None
    if setup:
        stage = setup["state"]
    return {
        "symbol": coin["symbol"], "price": coin["price"], "coin_state": market, "rvol": coin.get("rvol"),
        "setup": setup, "watch": watch, "stage": stage,
        "latest_anomaly": coin.get("latest_anomaly"),
        "zone_distance_atr": distance_to_zone(coin["price"], coin.get("atr_15m"), zone) if zone else None,
        "spot_cvd": market["spot_cvd_15m"], "futures_cvd": market["futures_cvd_15m"],
        "oi_delta": oi_delta,
        "top_magnet": (market["top_magnet"] or {}).get("price"),
    }


def _build_scalp_projection(rows, snapshots, now_ms):
    setups = {}
    for row in rows:
        setups.setdefault(row["symbol"], _scalp_setup(row))
    items = []
    for row in snapshots:
        coin = meteorjson.loads(row["payload_json"])
        items.append(_scalp_projection_item(coin, setups.get(coin["symbol"])))
    return {"items": items, "as_of_ms": now_ms}


async def scalp_projection(fetch_all, now_ms):
    rows = await fetch_all(SCALP_SIGNAL_SELECT + """
        WHERE s.state IN ('FORMING','PENDING','IN_TRADE') AND s.logic_version=?
        ORDER BY CASE s.state WHEN 'IN_TRADE' THEN 0 WHEN 'PENDING' THEN 1 ELSE 2 END,
                 s.formed_at_ms DESC,s.signal_id
    """, (SIGNAL_LOGIC_VERSION,))
    snapshots = await fetch_all("""
        SELECT payload_json FROM runtime_snapshots
        WHERE kind='coin' AND as_of_ms>=? ORDER BY snapshot_key
    """, (recent_snapshot_cutoff(now_ms),))
    return await asyncio.to_thread(_build_scalp_projection, rows, snapshots, now_ms)


def _scalp_item(store, symbol, setup, positions, as_of_ms, oi_samples=(), market=None):
    snap = store.build_snapshot(symbol, as_of_ms=as_of_ms)
    zone = setup["zone"] if setup else None
    distance = (max(zone["low"] - snap.price, 0.0, snap.price - zone["high"])
                if zone and snap.price is not None else None)
    flows = store.flow_points(symbol, as_of_ms=snap.as_of_ms)
    cex = cex_input_from_binance_quantity(snap, oi_samples)
    flow = flow_confirmation(snap, flows, oi_history=())
    liq = market.liquidation if market else LiquidationMapEngine().build(
        as_of_ms=snap.as_of_ms, reference_price=snap.price, hyperliquid_positions=positions,
        cex=cex, tick_size=snap.tick_size, atr_1h=snap.atr_1h, symbol=snap.symbol)
    return {"symbol": symbol, "price": snap.price, "zone_distance_atr":
                  distance / snap.atr_15m if distance is not None and snap.atr_15m else None,
                  "rvol": flow.rvol, "spot_cvd": flow.spot_cvd_change, "futures_cvd": flow.futures_cvd_change,
                  "has_spot_market": snap.has_spot_market,
                  "oi_delta": last_binance_oi_delta_usd(cex),
                  "window_ms": 900_000,
                  "stage": setup["state"] if setup else None, "setup": setup,
            "top_magnet": liq.top_magnet.price if liq.top_magnet else None,
            "coin_state": market.market_context() if market else None}
