"""Shared read model for closed structure and live liquidity observations."""

from dataclasses import asdict, dataclass, replace
from statistics import median

from engine.course_structure import atr14, closed_series, confirmed_pivots
from engine.liq_map import (
    LiquidationMap,
    LiquidationMapEngine,
    cex_input_from_binance_quantity,
)
from engine.microstructure import quantity_oi_deltas


@dataclass(frozen=True, slots=True)
class CoinState:
    symbol: str
    as_of_ms: int
    universe: str
    data_gaps: tuple[str, ...]
    phase: str
    pump_pct: float | None
    spot_activity: str | None
    spot_cvd: float | None
    futures_cvd: float | None
    oi_chg_15m: float | None
    liquidation: LiquidationMap
    liquidation_empty_reason: str | None
    orderbook_walls: tuple[dict, ...]
    structure_trends: dict
    active_zones: tuple
    minute_impulses: tuple[dict, ...] = ()

    def market_context(self) -> dict:
        magnets = self.liquidation
        return {
            "symbol": self.symbol, "as_of_ms": self.as_of_ms, "universe": self.universe,
            "data_complete": not self.data_gaps, "data_gaps": self.data_gaps,
            "phase": self.phase, "pump_pct": self.pump_pct, "spot_activity": self.spot_activity,
            "spot_cvd": self.spot_cvd, "futures_cvd": self.futures_cvd, "oi_chg_15m": self.oi_chg_15m,
            "top_magnet": asdict(magnets.top_magnet) if magnets.top_magnet else None,
            "bottom_magnet": asdict(magnets.bottom_magnet) if magnets.bottom_magnet else None,
            "liquidation_empty_reason": self.liquidation_empty_reason,
            "minute_impulses": self.minute_impulses,
        }


class CoinStates:
    """Keep the newest read model per symbol in the service process."""

    def __init__(self):
        self._states = {}
        self._impulses = {}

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

    def get(self, symbol, as_of_ms, *, max_age_ms=30_000):
        current = self._states.get(symbol)
        if current is not None and 0 <= as_of_ms - current.as_of_ms <= max_age_ms:
            return self._with_impulses(current, as_of_ms)
        return None


def build_coin_state(snapshot, *, feed, samples, positions, phase=None, trends=None, zones=()):
    cex = cex_input_from_binance_quantity(snapshot, samples)
    liq = LiquidationMapEngine().build(
        as_of_ms=snapshot.as_of_ms, reference_price=snapshot.price, hyperliquid_positions=positions,
        cex=cex, tick_size=snapshot.tick_size, atr_1h=snapshot.atr_1h, symbol=snapshot.symbol,
    )
    empty = None
    if not liq.bins:
        if cex is None:
            empty = "Нет пары точек OI на закрытых границах 15m или минутной истории"
        elif cex.oi_delta_usd <= 0:
            empty = "Нет положительной ΔOI для оценки новых позиций"
        else:
            empty = "Нет актуальных расчётных корзин в рабочем диапазоне"
        if positions is None:
            empty += " · данные Hyperliquid недоступны"
    check = getattr(feed, "incomplete_signal_data", None)
    activity = getattr(feed, "spot_activity", None)
    gaps = check(snapshot.symbol, snapshot.as_of_ms) if check else ("feed_unavailable",)
    return CoinState(
        snapshot.symbol, snapshot.as_of_ms,
        "core_70" if snapshot.symbol in getattr(feed, "symbols", ()) else "hot_degraded", gaps,
        (phase or {}).get("phase", "NEUTRAL"), (phase or {}).get("pump_pct"),
        activity(snapshot.symbol, snapshot.as_of_ms) if activity else None,
        snapshot.spot_cvd, snapshot.futures_cvd, quantity_oi_deltas(samples, snapshot.as_of_ms)[1],
        liq, empty, _walls(snapshot, feed), dict(trends or {}), tuple(z for z in zones if z.is_active),
    )


def _walls(snapshot, feed):
    store = getattr(feed, "store", None)
    book = store.latest_book(snapshot.symbol, as_of_ms=snapshot.as_of_ms, max_age_ms=30_000) if store else None
    if book is None and not 0 <= snapshot.as_of_ms - (snapshot.orderbook_ts_ms or 0) <= 30_000:
        return ()
    volumes = [bar.quote_volume for bar in closed_series(snapshot, "1m", lookback=20)
               if bar.quote_volume is not None and bar.quote_volume > 0]
    if len(volumes) < 10:
        return ()
    floor = 2 * median(volumes)
    result = []
    for side, levels in (("bid", book.bids if book else snapshot.bids),
                         ("ask", book.asks if book else snapshot.asks)):
        rows = [(price, price * amount) for price, amount in (levels or ())[:20] if price > 0 and amount > 0]
        if len(rows) < 5:
            continue
        baseline = median(size for _, size in rows)
        result.extend({"side": side, "price": price, "notional_usd": size, "multiple": size / baseline}
                      for price, size in rows if size >= max(floor, 5 * baseline))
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
