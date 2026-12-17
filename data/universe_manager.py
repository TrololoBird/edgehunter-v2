"""Market feed universe manager operations."""

from __future__ import annotations
from typing import Any, TYPE_CHECKING
import asyncio
import logging
import time
from collections.abc import Iterable
from snapshot.store import AssetMetadata
from data.feed_values import (
    BINANCE,
    CORE_ROTATION_SECONDS,
    MAX_CORE_SPREAD_FRACTION,
    MIN_CORE_TURNOVER,
    MIN_RADAR_TURNOVER,
    NON_STRUCTURAL_BASES,
    PINNED_CAPACITY,
    RADAR_CAPACITY,
    now_ms,
    number,
)


logger = logging.getLogger(__name__)
_HOT_DEMOTION_LOG = "HOT_TRANSITION symbol=%s action=demote reason=%s"


class UniverseManager:

    if TYPE_CHECKING:
        def __getattr__(self, name: str) -> Any: ...
    @staticmethod
    def _tradable_core_contract(name, market, stamp):
        info = market["info"]
        return not (
            not name.endswith("USDT") or market.get("active") is not True
            or info.get("status") != "TRADING" or info.get("contractType") != "PERPETUAL"
            or name.removesuffix("USDT") in NON_STRUCTURAL_BASES
            or number(info.get("deliveryDate")) is not None
            and float(info["deliveryDate"]) <= stamp + 4 * 3600_000
        )

    @staticmethod
    def _eligible_core_quote(volume, move, bid, ask):
        return (volume >= MIN_RADAR_TURNOVER and move is not None and abs(move) < 40
                and bid is not None and ask is not None and 0 < bid < ask
                and (ask - bid) / ((ask + bid) / 2) <= MAX_CORE_SPREAD_FRACTION)

    def _collect_universe(self, rows, books, spot, stamp, protected, incumbent):
        instruments = self.transport.instruments[BINANCE]
        client = self.transport.clients[BINANCE]
        book_by_symbol = {row["symbol"]: row for row in books}
        catalog = {}
        turnover_rank = []
        eligible = set()
        soft_failures = set()
        volumes = {}
        spot_markets = {}
        for name, inst in instruments.items():
            market = client.market(inst.symbol)
            if not self._tradable_core_contract(name, market, stamp):
                continue
            ticker = rows.get(inst.symbol, {})
            volume = number(ticker.get("quoteVolume")) or 0.0
            move = number(ticker.get("percentage"))
            code = f"{spot.safe_currency_code(inst.asset.base)}/USDT"
            spot_market = spot.markets.get(code)
            if spot_market and spot_market.get("spot") and spot_market.get("active") is True:
                spot_markets[name] = code
            if volume >= MIN_RADAR_TURNOVER or name in protected or name in incumbent:
                catalog[name] = inst.symbol
                self._minute_ticker_24h[name] = (stamp, volume, move)
                volumes[name] = volume
            book = book_by_symbol.get(name, {})
            bid, ask = number(book.get("bidPrice")), number(book.get("askPrice"))
            if name not in catalog:
                continue
            turnover_rank.append(name)
            if self._eligible_core_quote(volume, move, bid, ask):
                eligible.add(name)
            elif name in incumbent:
                soft_failures.add(name)
        return catalog, turnover_rank, eligible, soft_failures, volumes, spot_markets

    async def discover_symbols(self, *, protected_symbols: Iterable[str] = ()) -> None:
        rows, books, spot = await asyncio.gather(
            self.transport.rest(BINANCE, "fetch_tickers", weight=40, interactive=True),
            self.transport.rest(BINANCE, "fapiPublicGetTickerBookTicker", weight=5, interactive=True),
            self.transport.binance_spot(),
        )
        stamp = now_ms()
        protected = set(protected_symbols) | self.trade_touches.active_symbols
        incumbent = set(self.symbols)
        catalog, turnover_rank, eligible, soft_failures, volumes, spot_markets = (
            self._collect_universe(rows, books, spot, stamp, protected, incumbent)
        )
        core, radar_reserve = self._select_core(
            turnover_rank, eligible, soft_failures, volumes, spot_markets, protected.intersection(catalog), incumbent,
        )
        self._apply_core_universe(core, catalog, spot_markets, volumes, protected, incumbent, radar_reserve)

    def _select_core(self, turnover_rank, eligible, soft_failures, volumes, spot_markets, protected_core, incumbent):
        turnover_rank.sort(key=lambda name: (-volumes[name], name))
        # Give incumbents ten extra rank places and one transient failed eligibility check.
        retained = {
            name for name in turnover_rank[:self.top_n + 10]
            if name in incumbent and (name in eligible or name not in self._core_soft_failures)
        }
        self._core_soft_failures = soft_failures
        ranked = sorted(protected_core, key=lambda name: (name not in incumbent, -volumes[name], name))
        ranked.extend(name for name in turnover_rank if name in retained and name not in protected_core)
        ranked.extend(name for name in turnover_rank if name in eligible and name not in retained
                      and name not in protected_core)
        # A spot market can seed only one core contract's trade flow.
        core_list = []
        used_spot = set()
        radar_reserve = 0
        for name in ranked:
            if len(core_list) >= self.top_n:
                break
            code = spot_markets.get(name)
            if code is not None and code in used_spot:
                continue
            if code is not None:
                used_spot.add(code)
            core_list.append(name)
            radar_reserve += volumes[name] < MIN_CORE_TURNOVER
        return tuple(core_list), radar_reserve

    def _apply_core_universe(self, core, catalog, spot_markets, volumes, protected, incumbent, radar_reserve):
        if not core:
            raise RuntimeError("Binance COURSE_CORE is empty")
        new_spot = {name: spot_markets[name] for name in core if name in spot_markets}
        self._core_warming.intersection_update(core)
        warming = {name for name in core if name not in incumbent
                   or self.spot_market_symbols.get(name) != new_spot.get(name)}
        self._core_warming.update(warming)
        self._core_rotation_deadline = {name: deadline for name, deadline in self._core_rotation_deadline.items()
                                        if name in core and name not in warming}
        if incumbent:
            self._core_rotation_deadline.update(dict.fromkeys(warming, time.monotonic() + 45))
        self.symbols = core
        self.minute_symbols = {
            name: unified for name, unified in catalog.items()
            if volumes[name] >= MIN_RADAR_TURNOVER or name in core or name in protected
        }
        catalog = self.minute_symbols
        self._prune_radar_candidates(catalog, core)
        self._all_spot_markets = spot_markets
        self.spot_market_symbols = new_spot
        self.spot_symbols = tuple(new_spot)
        for name in core:
            self._metadata(name, self._minute_ticker_24h[name][1])
        self._retire_old_hot_symbols(catalog, core)
        logger.info("Universe COURSE_CORE=%d PUMP_DUMP_RADAR=%d HOT_TRACKED=%d CORE_RADAR_RESERVE=%d",
                    len(core), len(catalog), len(self.hot_symbols), radar_reserve)

    def _prune_radar_candidates(self, catalog, core):
        for candidates in (self._radar_scheduled, self._radar_promotions):
            for name in tuple(candidates):
                if name not in catalog or name in core:
                    del candidates[name]

    def _retire_old_hot_symbols(self, catalog, core):
        for name in tuple(self.hot_symbols):
            if name not in catalog or name in core:
                self.pinned_symbols.pop(name, None)
                self.radar_symbols.pop(name, None)
                self.hot_symbols.pop(name, None)
                logger.info(_HOT_DEMOTION_LOG, name,
                            "core_promotion" if name in core else "outside_radar")

    def _metadata(self, symbol: str, volume: float | None = None, *, has_spot: bool | None = None) -> None:
        instrument = self.transport.instruments[BINANCE][symbol]
        market = self.transport.clients[BINANCE].market(instrument.symbol)
        spot_flag = (symbol in self.spot_symbols) if has_spot is None else has_spot
        self.store.set_metadata(AssetMetadata(
            symbol, number(market["precision"].get("price")),
            number(market["precision"].get("amount")),
            number(market["limits"]["cost"].get("min")), volume, now_ms(),
            spot_flag))

    def leverage_tier(self, symbol: str) -> tuple[float | None, float]:
        cached = getattr(self, "_leverage_tiers", {}).get(symbol)
        if cached is not None:
            return cached
        if self.transport is None:
            return None, 0.005
        instrument = self.transport.instruments.get(BINANCE, {}).get(symbol)
        if instrument is None:
            return None, 0.005
        market = self.transport.clients[BINANCE].market(instrument.symbol)
        return number(((market.get("limits") or {}).get("leverage") or {}).get("max")), 0.005

    def maximum_leverage(self, symbol):
        return self.leverage_tier(symbol)[0]

    def _symbol_caches(self):
        return (self._minute_history, self._minute_baselines, self._minute_gaps, self._on_demand_at,
                self._mark_index, self._outside_universe_since, self._minute_ws_closed, self._minute_ticker_24h,
                self._ls_ratio_history, self._funding_history, self._mark_index_basis_history,
                self._premium_index_history, self._public_context_at,
                self._binance_oi_qty, self._leverage_tiers, self._alert_live_oi, self._alert_history,
                self._alert_oi_locks, self._ticker_updates, self._radar_funding, self._bingx_book_history,
                self._pin_no_slot_symbols)

    def evict_idle_symbols(self):
        active = set(self.symbols) | self.hot_symbols.keys() | self.minute_symbols.keys() | self.trade_touches.active_symbols
        tracked = set(self.store.symbols)
        for cache in self._symbol_caches():
            tracked.update(cache)
        tracked.update(symbol for symbol, _ in self._live_bucket_aggs)
        tracked.update(symbol for _, symbol, _ in self._secondary_market)
        now = time.monotonic()
        for symbol in tracked:
            if symbol in active:
                self._outside_universe_since.pop(symbol, None)
                continue
            if now - self._outside_universe_since.setdefault(symbol, now) > 7200:
                self.evict_symbol(symbol)
        seen_cutoff_ms = now_ms() - 7_200_000
        for key in [key for key, ts in self._minute_seen.items() if ts < seen_cutoff_ms]:
            self._minute_seen.pop(key, None)

    def evict_symbol(self, symbol):
        lock = self._alert_oi_locks.get(symbol)
        if (symbol in self._on_demand_tasks or symbol in self._alert_oi_tasks or symbol == self._gap_inflight
                or (lock is not None and lock.locked())):
            return
        self._reset_cvd_seed(symbol)
        self.store.evict_symbol(symbol)
        for cache in self._symbol_caches():
            cache.pop(symbol, None)
        for cache in (self._live_candles, self._direct_live_candles, self._live_bucket_aggs, self._minute_seen):
            for key in [key for key in cache if key[0] == symbol]:
                cache.pop(key)
        for key in [key for key in self._secondary_market if key[1] == symbol]:
            self._secondary_market.pop(key)

    def _sync_hot_symbols(self) -> None:
        now_m = time.monotonic()
        now_w = now_ms()
        merged: dict[str, float] = {}
        for sym, info in self.pinned_symbols.items():
            rem_ms = max(0, info["deadline_ms"] - now_w)
            merged[sym] = now_m + rem_ms / 1000.0
        for sym, (_, exp_m) in self.radar_symbols.items():
            if sym not in merged and exp_m > now_m:
                merged[sym] = exp_m
        self.hot_symbols = merged

    def _prune_pins(self, stamp_w):
        demoted = []
        for symbol, info in tuple(self.pinned_symbols.items()):
            idle_limit = 60 * 60_000 if info["confirmed"] else 20 * 60_000
            abs_deadline = info["opened_ms"] + 120 * 60_000
            idle_deadline = info["last_progress_ms"] + idle_limit
            info["deadline_ms"] = min(abs_deadline, idle_deadline)
            if stamp_w >= info["deadline_ms"]:
                del self.pinned_symbols[symbol]
                demoted.append(symbol)
                reason = "pin_abs_timeout" if abs_deadline <= idle_deadline else "pin_idle_timeout"
                logger.info(_HOT_DEMOTION_LOG, symbol, reason)
        return demoted

    def prune_hot(self) -> list[str]:
        stamp_m = time.monotonic()
        stamp_w = now_ms()
        for symbol, stamp in tuple(self._pin_no_slot_symbols.items()):
            if stamp_w - stamp >= CORE_ROTATION_SECONDS * 1000:
                del self._pin_no_slot_symbols[symbol]
        demoted = self._prune_pins(stamp_w)
        for candidates in (self._radar_scheduled, self._radar_promotions):
            for symbol, (_, expiry) in tuple(candidates.items()):
                if expiry <= stamp_m:
                    del candidates[symbol]
        for symbol, (_, expiry) in tuple(self.radar_symbols.items()):
            if expiry <= stamp_m:
                del self.radar_symbols[symbol]
                demoted.append(symbol)
                logger.info("HOT_TRANSITION symbol=%s action=demote reason=expired", symbol)
        self._sync_hot_symbols()
        return demoted

    def demote_hot(self, symbol: str, *, reason: str = "manual") -> bool:
        if symbol in self.symbols:
            return False
        self._radar_scheduled.pop(symbol, None)
        self._radar_promotions.pop(symbol, None)
        removed = (self.pinned_symbols.pop(symbol, None) is not None) or (self.radar_symbols.pop(symbol, None) is not None)
        if removed:
            self._sync_hot_symbols()
            logger.info(_HOT_DEMOTION_LOG, symbol, reason)
        return removed

    def unpin_symbol(self, symbol: str, *, reason: str = "terminal") -> bool:
        if self.pinned_symbols.pop(symbol, None) is not None:
            self._sync_hot_symbols()
            logger.info("HOT_TRANSITION symbol=%s action=unpin reason=%s", symbol, reason)
            return True
        return False

    def touch_pin(self, symbol: str, *, confirmed: bool = False) -> bool:
        info = self.pinned_symbols.get(symbol)
        if info is None:
            return False
        now_w = now_ms()
        info["last_progress_ms"] = now_w
        if confirmed:
            info["confirmed"] = True
        idle_limit = 60 * 60_000 if info["confirmed"] else 20 * 60_000
        info["deadline_ms"] = min(info["opened_ms"] + 120 * 60_000, now_w + idle_limit)
        self._sync_hot_symbols()
        return True

    def pin_symbol(self, symbol: str, *, reason: str = "tier1", confirmed: bool = False) -> str:
        self.prune_hot()
        ticker_ms, turnover, _ = self._minute_ticker_24h.get(symbol, (0, None, None))
        if (symbol in self.symbols or symbol not in self.minute_symbols
                or now_ms() - ticker_ms > 120_000 or (turnover or 0) < MIN_RADAR_TURNOVER):
            return "INELIGIBLE"
        if symbol in self.pinned_symbols:
            self.touch_pin(symbol, confirmed=confirmed)
            return "UPDATED"
        if len(self.pinned_symbols) >= PINNED_CAPACITY:
            self.pin_no_slot_count += 1
            self._pin_no_slot_symbols[symbol] = now_ms()
            # Admit to Radar by score if space allows, without expanding Pinned ceiling.
            self.promote_radar_candidate(symbol, score=1.0)
            logger.info("PIN_NO_SLOT symbol=%s pinned=%d/%d reason=%s", symbol, len(self.pinned_symbols), PINNED_CAPACITY, reason)
            return "NO_SLOT"
        # Radar -> Pinned frees the Radar slot immediately.
        self.radar_symbols.pop(symbol, None)
        self._radar_scheduled.pop(symbol, None)
        self._radar_promotions.pop(symbol, None)
        now_w = now_ms()
        idle_limit = 60 * 60_000 if confirmed else 20 * 60_000
        self.pinned_symbols[symbol] = {
            "opened_ms": now_w,
            "last_progress_ms": now_w,
            "confirmed": confirmed,
            "reason": reason,
            "deadline_ms": min(now_w + 120 * 60_000, now_w + idle_limit),
            "warmup_state": "PENDING",
            "missing_fields": (),
        }
        self._sync_hot_symbols()
        return "PINNED"

    def promote_radar_candidate(self, symbol: str, *, score: float = 0.0, ttl_sec: float = CORE_ROTATION_SECONDS) -> bool:
        self.prune_hot()
        ticker_ms, turnover, _ = self._minute_ticker_24h.get(symbol, (0, None, None))
        if (symbol in self.symbols or symbol in self.pinned_symbols or symbol not in self.minute_symbols
                or now_ms() - ticker_ms > 120_000 or (turnover or 0) < MIN_RADAR_TURNOVER):
            return False
        expiry = time.monotonic() + ttl_sec
        previous = self._radar_promotions.get(symbol)
        self._radar_promotions[symbol] = (max(score, previous[0]) if previous else score, expiry)
        return symbol in self._apply_radar_ranking()

    def select_radar_top_k(self, scored: list[tuple[float, str]], *, ttl_sec: float = CORE_ROTATION_SECONDS) -> list[str]:
        self.prune_hot()
        expiry = time.monotonic() + ttl_sec
        self._radar_scheduled = {}
        for score, symbol in scored:
            previous = self._radar_scheduled.get(symbol)
            if previous is None or score > previous[0]:
                self._radar_scheduled[symbol] = (score, expiry)
        return self._apply_radar_ranking()

    def _apply_radar_ranking(self):
        candidates = dict(self._radar_scheduled)
        for symbol, (score, expiry) in self._radar_promotions.items():
            if symbol in candidates:
                planned_score, planned_expiry = candidates[symbol]
                score, expiry = max(score, planned_score), max(expiry, planned_expiry)
            candidates[symbol] = score, expiry
        ordered = sorted(
            (symbol for symbol in candidates if symbol in self.minute_symbols
             and symbol not in self.symbols and symbol not in self.pinned_symbols),
            key=lambda symbol: (-candidates[symbol][0], symbol),
        )
        chosen = {symbol: candidates[symbol] for symbol in ordered[:RADAR_CAPACITY]}
        for symbol in self.radar_symbols.keys() - chosen.keys():
            logger.info("HOT_TRANSITION symbol=%s action=demote reason=radar_top_k", symbol)
        newly_promoted = [symbol for symbol in chosen if symbol not in self.radar_symbols]
        self.radar_symbols = chosen
        self._sync_hot_symbols()
        return newly_promoted

    def promote_hot(self, symbol: str, *, ttl_sec: float = CORE_ROTATION_SECONDS, reason: str = "radar",
                    score: float = 0.0) -> bool:
        if reason.startswith(("minute:BREAKOUT", "minute:CREEPING_", "phase:EXPANSION", "plan:")):
            return self.pin_symbol(symbol, reason=reason, confirmed=reason.startswith("phase:EXPANSION")) in {"PINNED", "UPDATED"}
        return self.promote_radar_candidate(symbol, score=score, ttl_sec=ttl_sec)

    def _symbol_contour(self, symbol: str | None) -> str | None:
        if symbol in self.symbols:
            return "COURSE_CORE"
        if symbol in self.pinned_symbols:
            return "PINNED"
        if symbol in self.radar_symbols:
            return "RADAR"
        if symbol in self.minute_symbols:
            return "PUMP_DUMP_RADAR"
        return None

    def universe_status(self, symbol: str | None = None) -> dict:
        stamp = time.monotonic()
        hot = tuple(sorted(name for name, expiry in self.hot_symbols.items() if expiry > stamp))
        pinned = tuple(sorted(self.pinned_symbols))
        radar = tuple(sorted(self.radar_symbols))
        return {
            "course_core_count": len(self.symbols), "course_core": self.symbols,
            "pump_dump_radar_count": len(self.minute_symbols), "pump_dump_radar": tuple(sorted(self.minute_symbols)),
            "hot_tracked_count": len(hot), "hot_tracked": hot,
            "pinned_count": len(pinned), "pinned_capacity": PINNED_CAPACITY, "pinned": pinned,
            "radar_count": len(radar), "radar_capacity": RADAR_CAPACITY, "radar": radar,
            "pin_no_slot_count": self.pin_no_slot_count,
            "pin_no_slot_symbols": dict(self._pin_no_slot_symbols),
            "symbol_contour": self._symbol_contour(symbol),
        }

    async def _rotate_universe(self, rotate_at, current, interval_s):
        while True:
            await asyncio.sleep(max(0, rotate_at - time.monotonic()))
            try:
                await self.transport.reload_binance_catalog()
                await self.discover_symbols()
            except Exception:
                logger.exception("Universe rotation failed")
                rotate_at = time.monotonic() + 900
                continue
            updated = (self.symbols, frozenset(self.minute_symbols), self.spot_market_symbols)
            added = tuple(symbol for symbol in self.symbols
                          if symbol not in current[0] or current[2].get(symbol) != self.spot_market_symbols.get(symbol))
            removed = tuple(symbol for symbol in current[0] if symbol not in updated[0])
            if added or removed:
                logger.info("Universe WS rotation: core added=%s removed=%s radar=%d", added, removed, len(updated[1]))
                return added
            if current[1] != updated[1]:
                self._minute_catalog_changed.set()
                logger.info("Universe radar WS rotation: added=%d removed=%d",
                            len(updated[1] - current[1]), len(current[1] - updated[1]))
                current = updated
            logger.info("Universe rotation checked: unchanged subscriptions, core=%d radar=%d",
                        len(updated[0]), len(updated[1]))
            rotate_at = time.monotonic() + interval_s
