"""Shared read model for closed structure and live liquidity observations."""

from dataclasses import asdict, dataclass, field, replace
from math import isfinite
from statistics import median

from engine.course_structure import atr14, closed_series, confirmed_pivots
from engine.liq_map import (
    LiquidationMap,
    LiquidationMapEngine,
    cex_input_from_binance_quantity,
    last_binance_oi_delta_usd,
)
from engine.market_diagnostics import basis_history_metrics, funding_history_metrics
from engine.microstructure import quantity_oi_deltas
from strategies.market_context import classify_cvd_oi_tags

WALL_MIN_AGE_MS = 20_000
BOOK_MAX_AGE_MS = 30_000


@dataclass(frozen=True, slots=True)
class CoinState:
    symbol: str
    as_of_ms: int
    universe: str
    data_gaps: tuple[str, ...]
    phase: str
    pump_pct: float | None
    spot_activity: str | None
    spot_cvd_15m: float | None
    futures_cvd_15m: float | None
    oi_chg_15m: float | None
    liquidation: LiquidationMap
    liquidation_empty_reason: str | None
    orderbook_walls: tuple[dict, ...]
    structure_trends: dict
    active_zones: tuple
    minute_impulses: tuple[dict, ...] = ()
    context_tags: dict = field(default_factory=dict)
    price: float | None = None
    oi_delta_15m_usd: float | None = None

    def market_context(self) -> dict:
        magnets = self.liquidation
        return {
            "symbol": self.symbol, "as_of_ms": self.as_of_ms, "universe": self.universe,
            "data_complete": not self.data_gaps, "data_gaps": self.data_gaps,
            "phase": self.phase, "pump_pct": self.pump_pct, "spot_activity": self.spot_activity,
            "spot_cvd_15m": self.spot_cvd_15m, "futures_cvd_15m": self.futures_cvd_15m,
            "oi_chg_15m": self.oi_chg_15m,
            "oi_delta_15m_usd": self.oi_delta_15m_usd,
            "top_magnet": asdict(magnets.top_magnet) if magnets.top_magnet else None,
            "bottom_magnet": asdict(magnets.bottom_magnet) if magnets.bottom_magnet else None,
            "liquidation_empty_reason": self.liquidation_empty_reason,
            "minute_impulses": self.minute_impulses, "context_tags": self.context_tags,
        }


class CoinStates:
    """Keep the newest read model per symbol in the service process."""

    def __init__(self):
        self._states = {}
        self._impulses = {}
        self._book_levels = {}

    def book_walls(self, snapshot, feed):
        store = getattr(feed, "store", None)
        if store is None:
            return ()
        previous, first_seen = self._book_levels.get(snapshot.symbol, (None, {}))
        latest_fn = getattr(store, "latest_book", None)
        if callable(latest_fn) and previous is not None:
            fast_latest = latest_fn(snapshot.symbol, as_of_ms=snapshot.as_of_ms, max_age_ms=BOOK_MAX_AGE_MS)
            if fast_latest is previous:
                return _walls(snapshot, fast_latest, first_seen)
        books = store.book_points(snapshot.symbol, as_of_ms=snapshot.as_of_ms)
        latest = books[-1] if books else None
        if latest is None or snapshot.as_of_ms - latest.ts_ms > BOOK_MAX_AGE_MS:
            if previous is not None and snapshot.as_of_ms - previous.ts_ms > BOOK_MAX_AGE_MS:
                self._book_levels.pop(snapshot.symbol, None)
            return ()

        # Resume only if the ring still contains the last consumed update.
        # With a gap, rebuild the timing from the snapshots that are available.
        cursor = next((i for i, book in enumerate(books) if book is previous), None)
        if cursor is None:
            previous_book, first_seen = None, {}
        else:
            previous_book = previous
            books = books[cursor + 1:]
        for book in books:
            if previous_book is not None and book.ts_ms - previous_book.ts_ms > BOOK_MAX_AGE_MS:
                first_seen = {}
            first_seen = {
                (side, price): first_seen.get((side, price), book.ts_ms)
                for side, levels in (("bid", book.bids), ("ask", book.asks))
                for price, amount in levels[:20] if price > 0 and amount > 0
            }
            previous_book = book
        if previous is None or latest.ts_ms >= previous.ts_ms:
            self._book_levels[snapshot.symbol] = latest, first_seen
        return _walls(snapshot, latest, first_seen)

    def note_minute_impulse(self, symbol, event, evaluated_ms):
        if event.kind == "WATCH":
            return
        item = {"kind": event.kind, "ts_ms": event.ts_ms, "direction": event.direction}
        self._impulses[symbol] = ((evaluated_ms, item), *self._impulses.get(symbol, ()))[:12]

    def _with_impulses(self, state, as_of_ms):
        recent = tuple(item for seen, item in self._impulses.get(state.symbol, ())
                       if as_of_ms - 3_600_000 <= item["ts_ms"] <= seen <= as_of_ms)
        return replace(state, minute_impulses=recent) if recent != state.minute_impulses else state

    def publish(self, state):
        state = self._with_impulses(state, state.as_of_ms)
        current = self._states.get(state.symbol)
        if current is None or state.as_of_ms >= current.as_of_ms:
            self._states[state.symbol] = state
        return state

    def core_breadth(self, symbols, as_of_ms, *, exclude=()):
        core = set(symbols) - set(exclude) - {"BTCUSDT", "ETHUSDT"}
        covered = support = resistance = 0
        for symbol in core:
            state = self.get(symbol, as_of_ms, max_age_ms=180_000)
            if state is None or state.data_gaps or state.price is None:
                continue
            covered += 1
            sides = {zone.side for zone in state.active_zones if zone.low <= state.price <= zone.high}
            support += "support" in sides
            resistance += "resistance" in sides
        return {
            "support_pct": 100 * support / covered if covered else None,
            "resistance_pct": 100 * resistance / covered if covered else None,
            "covered": covered, "core_alts": len(core),
        }

    def get(self, symbol, as_of_ms, *, max_age_ms=30_000):
        current = self._states.get(symbol)
        if current is not None and 0 <= as_of_ms - current.as_of_ms <= max_age_ms:
            return self._with_impulses(current, as_of_ms)
        return None


def build_coin_state(snapshot, *, feed, samples, positions, phase=None, trends=None, zones=(), coin_states=None, data_gaps=None, hl_wallet_coverage=None):
    tier_fn = getattr(feed, "leverage_tier", None)
    if callable(tier_fn):
        leverage, mmr = tier_fn(snapshot.symbol)
    else:
        leverage = getattr(feed, "maximum_leverage", lambda _: None)(snapshot.symbol)
        mmr = 0.005
    ls_ratios = getattr(feed, "long_short_ratios", lambda _: None)(snapshot.symbol)
    cex = cex_input_from_binance_quantity(
        snapshot, samples, max_leverage=leverage, maintenance_margin_pct=mmr, long_short_ratios=ls_ratios,
    )
    liq = LiquidationMapEngine().build(
        as_of_ms=snapshot.as_of_ms, reference_price=snapshot.price, hyperliquid_positions=positions,
        cex=cex, hl_wallet_coverage=hl_wallet_coverage, tick_size=snapshot.tick_size, atr_1h=snapshot.atr_1h, symbol=snapshot.symbol,
    )
    empty = None
    if not liq.bins:
        if cex is None:
            empty = "Нет пары точек OI на закрытых границах 15m или минутной истории"
        elif liq.cex_est is not None and not liq.cex_est.available:
            empty = liq.cex_est.note
        elif liq.cex_est is not None and liq.cex_est.excluded_out_of_range > 0:
            empty = "Нет актуальных расчётных корзин в рабочем диапазоне"
        else:
            empty = "Нет активных расчётных корзин CEX (24ч)"
        if positions is None:
            empty += " · данные Hyperliquid недоступны"
    check = getattr(feed, "incomplete_signal_data", None)
    activity = getattr(feed, "spot_activity", None)
    status = getattr(feed, "universe_status", lambda _symbol: {})(snapshot.symbol)
    contour = status.get("symbol_contour")
    gaps = data_gaps
    if gaps is None:
        gaps = (check(snapshot.symbol, snapshot.as_of_ms, allow_hot=contour in {"PINNED", "RADAR", "HOT_RADAR"})
                if check else ("feed_unavailable",))
    walls = (coin_states if coin_states is not None else CoinStates()).book_walls(snapshot, feed)
    oi_15 = quantity_oi_deltas(samples, snapshot.as_of_ms)[1]
    cvd_oi = classify_cvd_oi_tags(snapshot, samples, zones, oi_chg_15m=oi_15)
    return CoinState(
        snapshot.symbol, snapshot.as_of_ms,
        contour or "ON_DEMAND", gaps,
        (phase or {}).get("phase", "NEUTRAL"), (phase or {}).get("pump_pct"),
        activity(snapshot.symbol, snapshot.as_of_ms) if activity else None,
        snapshot.spot_cvd_15m, snapshot.futures_cvd_15m, oi_15,
        liq, empty, walls, dict(trends or {}), tuple(z for z in zones if z.is_active),
        context_tags={**_context_tags(snapshot, feed, zones, walls), **cvd_oi}, price=snapshot.price,
        oi_delta_15m_usd=last_binance_oi_delta_usd(cex),
    )


def _context_tags(snapshot, feed, zones, walls):
    symbol, stamp = snapshot.symbol, snapshot.as_of_ms
    basis_hist = getattr(feed, "basis_history", lambda _: ())(symbol)
    mark = getattr(feed, "breakout_mark_index", lambda *_: None)(symbol, stamp)
    basis = (mark["mark"] - mark["index"]) / mark["index"] if mark and mark["index"] > 0 else None
    if basis is None and basis_hist and 0 <= stamp - basis_hist[-1][0] <= 1_200_000:
        basis = basis_hist[-1][1]
    basis_stats = basis_history_metrics(basis_hist, current_basis=basis, as_of_ms=stamp)
    store = getattr(feed, "store", None)
    derivatives = store.derivatives(symbol, as_of_ms=stamp) if store is not None else None
    binance = ((derivatives or {}).get("venues") or {}).get("binanceusdm", {})
    funding = (derivatives or {}).get("funding_8h")
    next_funding, interval = binance.get("next_funding_ms"), binance.get("funding_hours")
    funding_hist = getattr(feed, "funding_history", lambda _: ())(symbol)
    funding_stats = funding_history_metrics(funding_hist, as_of_ms=stamp, funding_hours=interval)
    funding_window = None
    if funding is not None and abs(funding) >= 0.0003 and next_funding and interval:
        previous = next_funding - interval * 3_600_000
        if 0 <= next_funding - stamp <= 30 * 60_000:
            funding_window = "PRE_30M"
        elif 0 <= stamp - previous <= 15 * 60_000:
            funding_window = "POST_15M"
    spot, perp = snapshot.spot_cvd_15m, snapshot.futures_cvd_15m
    cvd_lead = "NO_SPOT" if snapshot.has_spot_market is False else None
    if cvd_lead is None and spot not in (None, 0) and perp not in (None, 0):
        cvd_lead = "SPOT_PERP_ALIGNED" if (spot > 0) == (perp > 0) else "SPOT_PERP_DIVERGENT"
    absorption = None
    bars = closed_series(snapshot, "1m", lookback=21)
    if len(bars) == 21:
        bar = bars[-1]
        volume = bar.quote_volume
        baseline = [item.quote_volume for item in bars[:-1] if item.quote_volume is not None and 0 < item.quote_volume < float("inf")]
        if (volume is not None and isfinite(volume) and volume > 0 and len(baseline) >= 5 and bar.high > bar.low
                and any(zone.is_active and bar.low <= zone.high and bar.high >= zone.low for zone in zones)):
            absorption = volume / median(baseline) * (1 - min(1.0, abs(bar.close - bar.open) / (bar.high - bar.low)))
    pf = getattr(feed, "predicted_fundings", lambda _: {})(symbol) or {}
    hlp_pos = getattr(feed, "hlp_position_usd", lambda _: None)(symbol)
    return {
        "basis": basis,
        "basis_warning": (
            abs(basis) >= 0.0015 or basis_stats["basis_regime_tag"] is not None
        ) if basis is not None else None,
        **funding_stats,
        **basis_stats,
        "predicted_funding_binance": pf.get("BinPerp"),
        "predicted_funding_bybit": pf.get("BybitPerp"),
        "predicted_funding_hl": pf.get("HlPerp"),
        "hlp_position_usd": hlp_pos,
        "spot_perp_lead": cvd_lead, "funding_window": funding_window, "funding_8h": funding,
        "absorption_ratio": absorption, "wall_age_s": max((wall.get("age_s") or 0 for wall in walls), default=None),
    }


def _walls(snapshot, book, first_seen):
    volumes = [bar.quote_volume for bar in closed_series(snapshot, "1m", lookback=20)
               if bar.quote_volume is not None and bar.quote_volume > 0]
    if len(volumes) < 10:
        return ()
    floor = 2 * median(volumes)
    result = []
    for side, levels in (("bid", book.bids), ("ask", book.asks)):
        rows = [(price, price * amount) for price, amount in (levels or ())[:20] if price > 0 and amount > 0]
        if len(rows) < 5:
            continue
        baseline = median(size for _, size in rows)
        result.extend({"side": side, "price": price, "notional_usd": size, "multiple": size / baseline,
                       "age_s": (book.ts_ms - first_seen[side, price]) / 1000}
                      for price, size in rows if size >= max(floor, 5 * baseline)
                      and book.ts_ms - first_seen[side, price] >= WALL_MIN_AGE_MS)
    return tuple(sorted(result, key=lambda wall: wall["notional_usd"], reverse=True))


def liquidity_pools(snapshot, tf):
    bars = closed_series(snapshot, tf)
    atr = atr14(bars)
    if not atr:
        return ()
    distance = .15 * atr
    pivots = confirmed_pivots(bars)
    result = {}
    for side, kind in ((1, "BSL"), (-1, "SSL")):
        swings = [p for p in pivots if p.side == side]
        for i, current in enumerate(swings):
            matches = [p.price for p in swings[:i] if abs(p.price - current.price) <= distance
                       and all(side * ((bar.high if side > 0 else bar.low) - max(
                           (p.price, current.price), key=lambda value: side * value)) <= 0
                               for bar in bars[p.index + 1:])]
            if matches:
                level = max((*matches, current.price), key=lambda value: side * value)
                key = kind, level
                touches = max(len(matches) + 1, result.get(key, {}).get("touches", 0))
                result[key] = {"kind": kind, "price": level, "touches": touches}
    return merge_liquidity_pools(result.values(), .25 * atr)


def merge_liquidity_pools(pools, distance):
    selected = []
    for pool in sorted(pools, key=lambda item: (-item["touches"], item["price"], item["kind"])):
        if not any(other["kind"] == pool["kind"] and (
            other["price"] == pool["price"] or abs(other["price"] - pool["price"]) < distance
        ) for other in selected):
            selected.append(pool)
    return tuple(selected)


def pool_role(pool, entry, stop, sign, atr):
    price = pool["price"]
    if pool["kind"] == ("SSL" if sign > 0 else "BSL"):
        if sign * (price - entry) > 0.15 * atr:
            return None
        if sign * (price - entry) < 0 < sign * (price - stop):
            return "squeeze_to_stop"
        if 0 <= sign * (stop - price) <= .15 * atr:
            return "stop_sweep"
    return "near_entry" if abs(price - entry) <= atr else None


def plan_liquidity(snapshot, plan, state):
    atr = atr14(closed_series(snapshot, plan.structure_tf))
    if not atr:
        return {"walls": (), "pools": (), "tick_size": snapshot.tick_size}
    sign = 1 if plan.direction == "LONG" else -1
    walls = []
    for wall in state.orderbook_walls:
        price = wall["price"]
        protective_side = "bid" if sign > 0 else "ask"
        distance = sign * (price - plan.entry)
        if (wall["side"] == protective_side and distance < 0
                and (abs(price - plan.entry) <= atr or abs(price - plan.sl) <= atr)):
            walls.append({**wall, "role": "protection"})
        elif wall["side"] != protective_side and 0 < distance <= sign * (plan.tp2 - plan.entry):
            walls.append({**wall, "role": "target_obstacle"})
    pools = []
    for pool in liquidity_pools(snapshot, plan.structure_tf):
        role = pool_role(pool, plan.entry, plan.sl, sign, atr)
        if role:
            pools.append({**pool, "role": role})
    return {"walls": tuple(walls), "pools": tuple(pools), "tick_size": snapshot.tick_size}
