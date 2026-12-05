"""Market feed universe manager operations."""

from __future__ import annotations
import asyncio
import logging
import time
from snapshot.store import AssetMetadata
from data.feed_values import BINANCE, CORE_ROTATION_SECONDS, HOT_CAPACITY, MAX_CORE_SPREAD_FRACTION, MIN_CORE_TURNOVER, MIN_RADAR_TURNOVER, NON_STRUCTURAL_BASES, now_ms, number


logger = logging.getLogger(__name__)


class UniverseManager:
    async def discover_symbols(self) -> None:
        rows, books, spot = await asyncio.gather(
            self.transport.rest(BINANCE, "fetch_tickers", weight=40, interactive=True),
            self.transport.rest(BINANCE, "fapiPublicGetTickerBookTicker", weight=5, interactive=True),
            self.transport.binance_spot(),
        )
        instruments = self.transport.instruments[BINANCE]
        client = self.transport.clients[BINANCE]
        book_by_symbol = {row["symbol"]: row for row in books}
        stamp = now_ms()
        catalog = {}
        candidates = []
        spot_markets = {}
        for name, inst in instruments.items():
            market = client.market(inst.symbol)
            info = market["info"]
            if (not name.endswith("USDT") or market.get("active") is not True
                    or info.get("status") != "TRADING" or info.get("contractType") != "PERPETUAL"
                    or name.removesuffix("USDT") in NON_STRUCTURAL_BASES
                    or number(info.get("deliveryDate")) is not None
                    and float(info["deliveryDate"]) <= stamp + 4 * 3600_000):
                continue
            ticker = rows.get(inst.symbol, {})
            volume = number(ticker.get("quoteVolume")) or 0.0
            move = number(ticker.get("percentage"))
            if move is not None:
                self._move_24h[name] = move
            code = f"{spot.safe_currency_code(inst.asset.base)}/USDT"
            spot_market = spot.markets.get(code)
            if spot_market and spot_market.get("spot") and spot_market.get("active") is True:
                spot_markets[name] = code
            if volume >= MIN_RADAR_TURNOVER:
                catalog[name] = inst.symbol
                self._minute_quote_24h[name] = (stamp, volume)
            book = book_by_symbol.get(name, {})
            bid, ask = number(book.get("bidPrice")), number(book.get("askPrice"))
            if (name in spot_markets and name in catalog and move is not None and abs(move) < 40
                    and bid is not None and ask is not None and 0 < bid <= ask
                    and (ask - bid) / ((ask + bid) / 2) <= MAX_CORE_SPREAD_FRACTION):
                candidates.append((name, volume))
        candidates.sort(key=lambda item: (-item[1], item[0]))
        # Rank by turnover so the radar range supplies only places left by standard core candidates.
        # A spot market can seed only one core contract's trade flow.
        core_list = []
        used_spot = set()
        radar_reserve = 0
        for name, volume in candidates:
            if len(core_list) >= self.top_n:
                break
            code = spot_markets[name]
            if code in used_spot:
                continue
            used_spot.add(code)
            core_list.append(name)
            radar_reserve += volume < MIN_CORE_TURNOVER
        core = tuple(core_list)
        if not core:
            raise RuntimeError("Binance COURSE_CORE is empty")
        new_spot = {name: spot_markets[name] for name in core}
        self._core_warming.intersection_update(core)
        self._core_warming.update(name for name in core if self.spot_market_symbols.get(name) != new_spot[name])
        self.symbols = core
        self.minute_symbols = catalog
        self._all_spot_markets = spot_markets
        self.spot_market_symbols = new_spot
        self.spot_symbols = core
        for name in core:
            self._metadata(name, self._minute_quote_24h[name][1])
        for name in tuple(self.hot_symbols):
            if name not in catalog or name in core:
                self.hot_symbols.pop(name)
                logger.info("HOT_TRANSITION symbol=%s action=demote reason=%s", name,
                            "core_promotion" if name in core else "outside_radar")
        logger.info("Universe COURSE_CORE=%d PUMP_DUMP_RADAR=%d HOT_TRACKED=%d CORE_RADAR_RESERVE=%d",
                    len(core), len(catalog), len(self.hot_symbols), radar_reserve)

    def _metadata(self, symbol: str, volume: float | None = None, *, has_spot: bool | None = None) -> None:
        instrument = self.transport.instruments[BINANCE][symbol]
        market = self.transport.clients[BINANCE].market(instrument.symbol)
        spot_flag = (symbol in self.spot_symbols) if has_spot is None else has_spot
        self.store.set_metadata(AssetMetadata(
            symbol, number(market["precision"].get("price")),
            number(market["precision"].get("amount")),
            number(market["limits"]["cost"].get("min")), volume, now_ms(),
            spot_flag))

    def maximum_leverage(self, symbol):
        if self.transport is None:
            return None
        instrument = self.transport.instruments.get(BINANCE, {}).get(symbol)
        if instrument is None:
            return None
        market = self.transport.clients[BINANCE].market(instrument.symbol)
        return number(((market.get("limits") or {}).get("leverage") or {}).get("max"))

    def evict_idle_symbols(self):
        active = set(self.symbols) | self.hot_symbols.keys() | self.minute_symbols.keys()
        now = time.monotonic()
        for symbol in list(self.store.symbols):
            if symbol in active:
                self._outside_universe_since.pop(symbol, None)
                continue
            if now - self._outside_universe_since.setdefault(symbol, now) > 7200:
                self.evict_symbol(symbol)

    def evict_symbol(self, symbol):
        if symbol in self._on_demand_tasks or symbol in self._alert_oi_tasks or symbol == self._gap_inflight:
            return
        self._reset_cvd_seed(symbol)
        self.store.evict_symbol(symbol)
        for cache in (self._minute_history, self._minute_baselines, self._minute_gaps, self._on_demand_at,
                      self._mark_index, self._outside_universe_since):
            cache.pop(symbol, None)
        for key in [key for key in self._live_candles if key[0] == symbol]:
            self._live_candles.pop(key)

    def prune_hot(self) -> None:
        stamp = time.monotonic()
        for symbol, expiry in tuple(self.hot_symbols.items()):
            if expiry <= stamp:
                del self.hot_symbols[symbol]
                logger.info("HOT_TRANSITION symbol=%s action=demote reason=expired", symbol)

    def demote_hot(self, symbol: str) -> bool:
        if symbol in self.symbols or symbol not in self.hot_symbols:
            return False
        del self.hot_symbols[symbol]
        return True

    def promote_hot(self, symbol: str, *, ttl_sec: float = CORE_ROTATION_SECONDS, evict: bool = True) -> bool:
        self.prune_hot()
        ticker_ms, turnover = self._minute_quote_24h.get(symbol, (0, None))
        if (symbol in self.symbols or symbol not in self.minute_symbols
                or now_ms() - ticker_ms > 120_000 or (turnover or 0) < MIN_RADAR_TURNOVER):
            return False
        if symbol in self.hot_symbols:
            self.hot_symbols[symbol] = time.monotonic() + ttl_sec
            return False
        if len(self.hot_symbols) >= HOT_CAPACITY:
            if not evict:
                return False
            oldest = min(self.hot_symbols, key=self.hot_symbols.get)
            del self.hot_symbols[oldest]
            logger.info("HOT_TRANSITION symbol=%s action=demote reason=capacity", oldest)
        self.hot_symbols[symbol] = time.monotonic() + ttl_sec
        return True

    def universe_status(self, symbol: str | None = None) -> dict:
        stamp = time.monotonic()
        hot = tuple(sorted(name for name, expiry in self.hot_symbols.items() if expiry > stamp))
        return {
            "course_core_count": len(self.symbols), "course_core": self.symbols,
            "pump_dump_radar_count": len(self.minute_symbols), "pump_dump_radar": tuple(sorted(self.minute_symbols)),
            "hot_tracked_count": len(hot), "hot_tracked": hot,
            "symbol_contour": ("COURSE_CORE" if symbol in self.symbols else "HOT_RADAR" if symbol in hot
                               else "PUMP_DUMP_RADAR" if symbol in self.minute_symbols else None),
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
                          if current[2].get(symbol) != self.spot_market_symbols[symbol])
            removed = tuple(symbol for symbol in current[0] if symbol not in updated[0])
            if added or removed or current[1] != updated[1]:
                logger.info("Universe WS rotation: core added=%s removed=%s radar=%d", added, removed, len(updated[1]))
                return added
            logger.info("Universe rotation checked: unchanged subscriptions, core=%d radar=%d",
                        len(updated[0]), len(updated[1]))
            rotate_at = time.monotonic() + interval_s
