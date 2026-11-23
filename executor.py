"""BingX VST demo execution adapter with a strict test-account endpoint gate.

The adapter separates order intent, acknowledgement, exchange fills and
reconciliation. It must not be enabled for real or demo balances until a
source-backed strategy and the technical execution gate have passed.
Credentials are accepted only from environment variables; they are never
read from checkout files.
"""
import asyncio
import json
import logging
import errors
import math
import os
import sqlite3
from sqlsafe import identifier
import contextlib
import time
from urllib.parse import urlsplit
from typing import Dict, List, Optional

from config import CONFIG
from storage import atomic_write
from core.provenance import fields as provenance_fields
from strategies import STRATEGIES

logger = logging.getLogger(__name__)

BINGX_ALIAS = {'XAU': 'NCCOGOLD2USD/USDT:USDT', 'XAG': 'NCCOXAG2USD/USDT:USDT',
               'CL': 'NCCO1OILWTI2USD/USDT:USDT', 'BZ': 'NCCO1OILBRENT2USD/USDT:USDT'}

# eng-84: a limit-filled trade whose card ended keeps its exchange stop / targets this long, then is closed
ORPHAN_LIMIT_HOLD_MS = 24 * 3600_000
# eng-144: a position without a card rides its exchange stop / targets at most this long, then it is closed at market
ORPHAN_EXCHANGE_HOLD_MS = 3 * 24 * 3600_000
# eng-86: no market entry when BingX's price already ran this share of the planned risk past the plan's entry (laptop
# demo journal: a chase >= 0.25R cost -0.64R against the journal, n=15; < 0.25R -0.07R; live GRASS +3.6%: -2.32R)
CHASE_MAX_R = float('inf')       # eng-113: removed (the size follows the price)
# the day's risk rules at or above this are 'off' (config.local.toml set them to 1e6 to switch them off: risk_limit then
# read the whole table on every entry - LIMIT 1000000)
LIMIT_OFF_AT = 100_000
UNIT_SETUPS = frozenset({'BREAKOUT UP', 'BREAKOUT DOWN'})
_OPERATIONAL_KEYS = frozenset({'id', 'unit_qty', 'tp0', 'close_pending', 'add_unknown'})
_INFLIGHT_PHASES = frozenset({'RESERVED', 'ORDER_SENT', 'FILLED', 'STOP_PENDING', 'PROTECTED', 'REGISTERED', 'UNKNOWN'})

SCHEMA = """
CREATE TABLE IF NOT EXISTS demo_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT, card_id TEXT, symbol TEXT, setup TEXT, strategy TEXT, direction INTEGER,
    opened_ms INTEGER, entry_plan REAL, entry_fill REAL, qty REAL, sl REAL, tp1 REAL, tp2 REAL, tp3 REAL,
    risk_usd REAL, closed_ms INTEGER, close_reason TEXT, exit_avg REAL, fees_usd REAL, pnl_usd REAL, r REAL,
    journal_r REAL, error TEXT)
;
CREATE TABLE IF NOT EXISTS demo_skips (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    card_id TEXT, symbol TEXT, setup TEXT, strategy TEXT, direction INTEGER,
    opened_ms INTEGER NOT NULL, reason TEXT NOT NULL, logic_version TEXT
);
CREATE TABLE IF NOT EXISTS execution_intents (
    card_id TEXT NOT NULL,
    execution_phase TEXT NOT NULL,
    created_ms INTEGER NOT NULL,
    PRIMARY KEY (card_id, execution_phase)
)
"""


UNKNOWN_HOLD_SEC = 900.0     # a coin stays closed to new entries this long after an entry whose outcome is unknown
VST_API_ORIGIN = 'https://open-api-vst.bingx.com'


class EntryUnknown(Exception):
    """audit C02: a market entry whose outcome could not be read back (lost reply + unreadable exchange)."""


class EntryNotFilled(Exception):
    """The exchange gave a terminal, zero-fill result; no trade row may be created."""


def _finite(x) -> Optional[float]:
    """x as a finite float, else None (None, '', non-numeric, NaN, +-inf): an exchange field never raises here."""
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def _positive(x) -> Optional[float]:
    """x as a finite float > 0, else None."""
    v = _finite(x)
    return v if v is not None and v > 0 else None


def _coin(symbol: str) -> str:
    """The coin of a ccxt symbol, its unit multiplier dropped (audit N05: the shared parser, not '.replace(1000)')."""
    from symbols import split_base
    return split_base((symbol or '').split('/')[0])[0]


def basis_reject(basis: float) -> Optional[str]:
    """eng-169e: the skip reason when BingX's price is off Binance's by more than executor.max_entry_basis, else None."""
    cap = CONFIG.executor.max_entry_basis
    if cap and abs(basis) > cap:
        return f"basis {basis:+.2%} beyond {cap:.1%} (BingX off Binance)"
    return None


def credentials() -> tuple:
    """(key, secret) from the service environment only.

    A missing/cleared EnvironmentFile must disable exchange access. Falling
    back to credentials kept in the checkout could silently keep trading after
    an operator attempted an emergency stop.
    """
    key = os.environ.get('BINGX_API_KEY', '').strip()
    secret = os.environ.get('BINGX_API_SECRET', '').strip()
    return key, secret


class DemoExecutor:
    def __init__(self, db_path: Optional[str] = None):
        cfg = CONFIG.executor
        # Even an explicitly enabled adapter cannot trade while the v2 source
        # manifest has no admitted strategy.  Configuration is not a strategy
        # approval mechanism.
        self.enabled = bool(cfg.enabled and all(credentials()) and STRATEGIES and
                            os.environ.get('EDGEHUNTER_BINGX_DEMO_EXECUTION') == '1' and
                            os.environ.get('EDGEHUNTER_BINGX_KILL_SWITCH', '1') == '0')
        # The v2 executor is disabled by default and uses a separate database
        # even when a testnet adapter is explicitly enabled.  Never reopen the
        # legacy demo database as part of a new run.
        self.db_path = db_path or cfg.db_path
        if self.db_path != ':memory:':
            os.makedirs(os.path.dirname(os.path.abspath(self.db_path)), exist_ok=True)
        self._flat_seen: Dict[str, int] = {}      # card id -> consecutive reconcile passes that read the position as 0
        self._finalized: Dict[str, tuple] = {}    # symbol -> (trade, time) of the last finalize (close_untracked guard)
        self._unknown_coins: Dict[str, float] = {}  # coin -> when an entry's outcome stayed UNKNOWN: held until close_untracked has had its turn
        self._short_warned: set = set()            # FILL_PENDING rows already warned as short after 6h
        self._band_warned: set = set()      # coins whose market close BingX rejected (102202): warned once
        self._quotes_seen: Dict[str, tuple] = {}   # symbol -> (BingX last, since): a VST quote that stopped moving
        self.ex = None
        self.open: Dict[str, Dict] = {}          # card id -> trade
        self._tpsl_warned = 0.0
        self._tpsl_est = (0.0, 0)  # (read at, estimated TP / SL orders on BingX)
        self._lock = asyncio.Lock()
        self._coin_locks: Dict[str, asyncio.Lock] = {}
        # Entries reserve a coin before the first exchange await.  Reconcile and
        # close_untracked must treat these reservations as owned until the outcome
        # is known, including a lost create-order reply.
        self._inflight: Dict[str, Dict] = {}
        # audit N02: cards whose finish already came (an entry still waiting for the lock must not open them)
        self._finished_cards: set = set()
        # set by the scanner: is this card (symbol|setup|entered_at) still an open trade in the book? A card that
        # expired while the bot was down is never restored, so its finish never comes (3 demo positions stayed
        # open for 15h, 2026-10-01): the reconcile loop closes such orphans
        self.card_is_open = lambda card_id: True
        # set by the scanner: a Telegram line to the demo topic for the incidents (NO_STOP / UNTRACKED / LATE_FILL /
        # a stop re-placed by the guard) - they are failures of the order handling, not statistics
        self.alert = lambda text: None
        # resting limit entries of touch plans (Seiden's proximal line, the Silver Bullet's CE): waiting-card key ->
        # {order_id, symbol, levels in BingX prices, ...} (eng-46)
        self.pending: Dict[str, Dict] = {}
        self.pending_path = os.path.join(os.path.dirname(os.path.abspath(self.db_path)), 'demo_pending.json')
        self.unknown_path = os.path.join(os.path.dirname(os.path.abspath(self.db_path)), 'demo_unknown.json')
        try:
            # audit F01: an entry of unknown outcome holds its coin across a restart too
            with open(self.unknown_path, encoding='utf-8') as f:
                self._unknown_coins = {str(k): float(v) for k, v in json.load(f).items()}
        except (OSError, ValueError, AttributeError):
            pass
        try:
            with open(self.pending_path, encoding='utf-8') as f:
                self.pending = json.load(f)     # resting limits survive a restart (else they stay on BingX unseen)
        except (OSError, ValueError):
            pass
        self._markets_ready = False
        with self._db() as c:
            c.executescript(SCHEMA)
            c.execute("CREATE INDEX IF NOT EXISTS idx_demo_pending ON demo_trades(error, closed_ms)")
            # columns added after the first schema: migrated once here (was an ALTER TABLE on every trade)
            have = {r[1] for r in c.execute("PRAGMA table_info(demo_trades)")}
            # audit N01/N04: the entry order's id (its own fills are told from the next trade's by it) and whether the
            # entry price / size came from the exchange (1) or are a quote / the requested size (0); scale: BingX's
            # price scale (restored trades re-stop at it)
            for col, kind in (('basis', 'REAL'), ('exit_ref', 'REAL'), ('no_stop', 'INTEGER'), ('scale', 'REAL'),
                              ('entry_order', 'TEXT'), ('fill_confirmed', 'INTEGER'), ('funding_usd', 'REAL'),
                              ('close_pending_reason', 'TEXT'), ('close_pending_r', 'REAL'),
                              ('from_limit', 'INTEGER'), ('trail', 'INTEGER'), ('no_tp', 'INTEGER'),
                              ('slip_bps', 'REAL'), ('latency_ms', 'INTEGER'), ('leverage', 'INTEGER'),
                              ('logic_version', 'TEXT'), ('partial_done', 'INTEGER'), ('n_units', 'INTEGER'), ('r_unit', 'REAL'),
                              ('exit_via', 'TEXT'), ('virt', 'INTEGER'), ('tp_done', 'INTEGER'), ('units', 'INTEGER'),
                              ('source_commit', 'TEXT'), ('implementation_hash', 'TEXT'), ('config_logic_version', 'TEXT'),
                              ('source_dirty', 'INTEGER'), ('protection_state', 'TEXT'),
                              ('desired_stop', 'REAL'), ('exchange_stop', 'REAL'), ('stop_order_id', 'TEXT'),
                              ('protection_updated_ms', 'INTEGER'), ('protection_attempts', 'INTEGER'),
                              ('protection_error', 'TEXT'), ('protection_alerted_ms', 'INTEGER'),
                              ('quarantined', 'INTEGER'), ('quarantine_reason', 'TEXT'),
                              ('demo_eligible', 'INTEGER'), ('client_order_id', 'TEXT'),
                              ('geometry_error', 'TEXT'), ('risk_gate_reason', 'TEXT')):
                if col not in have:
                    safe_col = identifier(col, {
                        'basis', 'exit_ref', 'no_stop', 'scale', 'entry_order', 'fill_confirmed', 'funding_usd',
                        'close_pending_reason', 'close_pending_r', 'from_limit', 'trail', 'no_tp', 'slip_bps',
                        'latency_ms', 'leverage', 'logic_version', 'partial_done', 'n_units', 'r_unit', 'exit_via',
                        'virt', 'tp_done', 'units', 'source_commit', 'implementation_hash',
                        'config_logic_version', 'source_dirty', 'protection_state', 'desired_stop', 'exchange_stop',
                        'stop_order_id', 'protection_updated_ms', 'protection_attempts', 'protection_error',
                        'protection_alerted_ms', 'quarantined', 'quarantine_reason',
                        'demo_eligible', 'client_order_id', 'geometry_error', 'risk_gate_reason',
                    })
                    c.execute(f"ALTER TABLE demo_trades ADD COLUMN {safe_col} {kind}")
            placeholders = ', '.join('?' for _ in UNIT_SETUPS)
            c.execute(
                f"UPDATE demo_trades SET units = 1 WHERE units IS NULL "
                f"AND (n_units > 1 OR setup IN ({placeholders}))",
                tuple(UNIT_SETUPS),
            )
            self._schema_cols = {r[1] for r in c.execute("PRAGMA table_info(demo_trades)")}
            # A filled exchange price is the executable contract.  ``entry_plan`` is only the requested quote and can
            # legitimately be on the other side of a stop after a limit crosses the zone.  The old migration checked
            # both values with OR, quarantining valid fills (OPG/USDT id=2099) and making restart recovery create an
            # UNTRACKED child.  Prefer the fill whenever it exists; use the plan only for a legacy row without one.
            c.execute(
                "UPDATE demo_trades SET quarantined = 0, geometry_error = NULL, quarantine_reason = NULL "
                "WHERE closed_ms IS NULL AND COALESCE(quarantined, 0) = 1 "
                "AND COALESCE(quarantine_reason, '') = 'wrong stop side' "
                "AND entry_fill IS NOT NULL AND sl IS NOT NULL "
                "AND direction * (entry_fill - sl) > 0 "
                "AND (tp1 IS NULL OR direction * (tp1 - entry_fill) > 0)"
            )
            # Quarantine legacy malformed geometry before restoring open ownership.  The rows remain available for
            # incident review, while risk limits and demo reports exclude them via COALESCE(quarantined, 0) = 0.
            c.execute(
                "UPDATE demo_trades SET quarantined = 1, "
                "geometry_error = CASE "
                "WHEN COALESCE(entry_fill, entry_plan) IS NOT NULL AND sl IS NOT NULL "
                "     AND direction * (COALESCE(entry_fill, entry_plan) - sl) <= 0 THEN 'wrong_stop_side' "
                "WHEN tp1 IS NOT NULL AND ((direction = 1 AND tp1 <= COALESCE(entry_fill, entry_plan)) OR "
                "     (direction = -1 AND tp1 >= COALESCE(entry_fill, entry_plan))) THEN 'wrong_tp1_side' "
                "ELSE geometry_error END, quarantine_reason = CASE "
                "WHEN COALESCE(entry_fill, entry_plan) IS NOT NULL AND sl IS NOT NULL "
                "     AND direction * (COALESCE(entry_fill, entry_plan) - sl) <= 0 THEN 'wrong stop side' "
                "WHEN tp1 IS NOT NULL AND ((direction = 1 AND tp1 <= COALESCE(entry_fill, entry_plan)) OR "
                "     (direction = -1 AND tp1 >= COALESCE(entry_fill, entry_plan))) THEN 'wrong TP1 side' "
                "ELSE COALESCE(quarantine_reason, 'legacy malformed geometry') END "
                "WHERE ("
                "(COALESCE(entry_fill, entry_plan) IS NOT NULL AND sl IS NOT NULL "
                " AND direction * (COALESCE(entry_fill, entry_plan) - sl) <= 0) OR "
                "(tp1 IS NOT NULL AND ((direction = 1 AND tp1 <= COALESCE(entry_fill, entry_plan)) OR "
                "                         (direction = -1 AND tp1 >= COALESCE(entry_fill, entry_plan))))"
                ")")
            # The config keeps OI BUILD visible in the journal but disabled for demo execution.  Mark legacy rows too,
            # so reports cannot silently count rows written before the execution eligibility field existed.
            c.execute("UPDATE demo_trades SET demo_eligible = 0 WHERE demo_eligible IS NULL "
                      "AND setup IN ('OI BUILD LONG', 'OI BUILD SHORT')")
            # Binance -> BingX price ratio: 1000FLOKI -> FLOKI is 0.001; without it a restored trade's new stop went
            # out at scale 1. Rows from before the column use entry_plan.
            c.row_factory = sqlite3.Row
            for row in c.execute("SELECT * FROM demo_trades WHERE closed_ms IS NULL AND COALESCE(quarantined, 0) = 0").fetchall():
                trade = dict(row)
                protection = self._protection_state(trade)
                if trade.get('protection_state') != protection:
                    c.execute("UPDATE demo_trades SET protection_state = ? WHERE id = ?", (protection, trade['id']))
                    trade['protection_state'] = protection
                if protection == 'INVALID_GEOMETRY':
                    logger.error("Demo ledger row %s has invalid stop geometry: %s", trade['id'], trade.get('symbol'))
                    self.alert(f"⛔ Демо {trade.get('symbol')}: legacy-позиция {trade['id']} имеет invalid stop geometry; "
                               "автоматическая реконструкция запрещена")
                if trade.get('close_pending_reason') is not None:
                    trade['close_pending'] = [trade['close_pending_reason'], trade['close_pending_r']]
                self.open[trade['card_id']] = trade
                if trade.get('card_id'):
                    c.execute("INSERT OR IGNORE INTO execution_intents(card_id, execution_phase, created_ms) "
                              "VALUES (?, 'ENTRY', ?)", (trade['card_id'], int(trade.get('opened_ms') or time.time() * 1000)))
            c.execute("CREATE INDEX IF NOT EXISTS idx_demo_entry_order ON demo_trades(symbol, entry_order)")

    # ------------------------------------------------------------------ exchange

    async def _exchange(self):
        if self.ex is None:
            import ccxt.async_support as ccxt
            key, secret = credentials()
            self.ex = ccxt.bingx({'apiKey': key, 'secret': secret, 'enableRateLimit': True,
                                  'timeout': 30_000,   # the VST contract list (~1200 markets) took > 10s under load
                                  # no recvWindow option: ccxt's bingx.sign never sends it (checked in ccxt 4.5.85: only
                                  # the deposit / withdraw endpoints read it); BingX's window stays 5s; the cause of
                                  # 'timestamp is invalid' was a dead VST address, see the session below
                                  'options': {'defaultType': 'swap'}})
            self.ex.set_sandbox_mode(True)       # VST demo: forced, the only mode this module has
            # ccxt's own connector tries the resolved addresses with happy_eyeballs_delay=0, which here meant one at a
            # time: one of VST's four CloudFront addresses (3.173.161.114, 2026-10-05) never answers, every new
            # connection to it waited the 21s TCP timeout, and BingX rejected the request signed before it ('timestamp
            # is invalid', its window is 5s; ccxt never sends the recvWindow option; eng-57's
            # sign wrapper adding recvWindow 60s treated the symptom - BingX documents 5000 ms as the maximum). Staggered attempts 250ms apart:
            # the first call took 0.9-1.4s instead of 21.7s. ccxt closes this session in ex.close().
            import ssl
            import aiohttp
            import certifi
            self.ex.session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(
                ssl=ssl.create_default_context(cafile=certifi.where()), enable_cleanup_closed=True,
                happy_eyeballs_delay=0.25))
            # Never follow an HTTP redirect from VST. A redirect is a protocol
            # failure, not permission to replay an authenticated request on a
            # different host.
            original_request = self.ex.session._request

            async def no_redirect_request(method, url, **kwargs):
                kwargs['allow_redirects'] = False
                return await original_request(method, url, **kwargs)

            self.ex.session._request = no_redirect_request
        if not self._markets_ready:
            await self.ex.load_markets()
            self._markets_ready = True
        self._assert_vst_endpoint(self.ex)
        return self.ex

    @staticmethod
    def _assert_vst_endpoint(ex, *, require_gate: bool = False) -> None:
        """Fail closed unless every CCXT route is the official VST host."""
        if require_gate and (os.environ.get('EDGEHUNTER_BINGX_DEMO_EXECUTION') != '1' or
                             os.environ.get('EDGEHUNTER_BINGX_KILL_SWITCH', '1') != '0'):
            raise RuntimeError('BingX VST execution gate is closed')
        if not bool((getattr(ex, 'options', {}) or {}).get('sandboxMode')):
            raise RuntimeError('BingX sandbox mode is not active')
        urls = ((getattr(ex, 'urls', {}) or {}).get('api') or {})
        if not urls:
            raise RuntimeError('BingX API route map is unavailable')
        for route in urls.values():
            expanded = ex.implode_hostname(route) if '{hostname}' in route else route
            parsed = urlsplit(expanded)
            if parsed.scheme != 'https' or parsed.netloc.lower() != 'open-api-vst.bingx.com':
                raise RuntimeError('BingX route rejected: only open-api-vst.bingx.com is allowed')

    async def _demo_create_order(self, ex, *args, **kwargs):
        # Balance verification is read-only and bound to the already checked
        # VST endpoint. Re-check the route immediately after the awaited query.
        self._assert_vst_endpoint(ex, require_gate=True)
        balance = await ex.fetch_balance()
        totals = balance.get('total') or {}
        amount = _positive(totals.get('VST') or totals.get('USDT'))
        if amount is None:
            raise RuntimeError('BingX VST account balance is unavailable; order blocked')
        self._assert_vst_endpoint(ex, require_gate=True)
        return await ex.create_order(*args, **kwargs)

    async def _demo_cancel_order(self, ex, *args, **kwargs):
        self._assert_vst_endpoint(ex, require_gate=True)
        return await ex.cancel_order(*args, **kwargs)

    async def _demo_set_leverage(self, ex, *args, **kwargs):
        self._assert_vst_endpoint(ex)
        return await ex.set_leverage(*args, **kwargs)

    async def _market_of(self, symbol: str, price: float):
        """
        The same underlying and quote on BingX, price-checked (a ticker can be a different token there), and the
        per-contract price scale against Binance's contract unit (including 1000x, 10000x and 1M contracts).
        Returns (BingX symbol, scale) or (None, reason).
        """
        ex = await self._exchange()
        self._quote = None
        from symbols import split_base
        base, rest = symbol.split('/', 1)
        if base in BINGX_ALIAS:
            # eng-132: BingX rejects the NCCO* contracts in one-way mode (101414 'non-crypto symbol ... not support
            # openapi', XAG 15.10 and CL 15.10): NO_MARKET, not an ERROR after a round of ticker calls
            return None, 'TradFi contract: BingX openapi does not trade it (101414)'
        bare, canonical_multiplier = split_base(base)
        candidates = [(symbol, 1.0)]
        # Venue contracts may quote one coin, 1k, 10k or 1M units. Compare the
        # common underlying and quote, then derive the exact price conversion.
        for name in ex.markets:
            venue_base, sep, venue_rest = name.partition('/')
            if not sep or venue_rest != rest:
                continue
            venue_coin, venue_multiplier = split_base(venue_base)
            if venue_coin == bare and name != symbol:
                candidates.append((name, venue_multiplier / canonical_multiplier))
        # eng-93: Binance's TradFi perpetuals are BingX's NCCO* contracts (the session ORB trades gold, silver and oil;
        # the price check below still decides - VST silver sat 7.7% off Binance's XAG on 14.10)
        alias = BINGX_ALIAS.get(base)
        if alias:
            candidates.insert(0, (alias, 1.0))
        seen, last = set(), None
        for name, scale in candidates:
            if name in seen or name not in ex.markets:
                continue
            seen.add(name)
            ticker = await ex.fetch_ticker(name)
            last = ticker.get('last')
            if last and abs(last / (price * scale) - 1) <= 0.02:
                self._quote = ticker
                return name, scale
        reason = f"BingX price {last} vs {price:.6g}" if seen else 'not listed on BingX'
        if seen and last:
            # a VST contract whose price stopped (PONS 2026-10-07: 0.4192 for 7h while Binance moved 0.40 -> 0.39) is
            # a dead demo market, not a venue gap
            prev = self._quotes_seen.get(symbol)
            if prev and prev[0] == last and time.time() - prev[1] > 1800:
                reason = f"stale BingX quote {last} unchanged {(time.time() - prev[1]) / 3600:.1f}h vs {price:.6g}"
            elif not prev or prev[0] != last:
                self._quotes_seen[symbol] = (last, time.time())
        return None, reason

    async def _balance(self) -> float:
        ex = await self._exchange()
        bal = await ex.fetch_balance()
        return float((bal.get('total') or {}).get('VST') or (bal.get('total') or {}).get('USDT') or 0)

    # ------------------------------------------------------------------ card events

    def _coin_lock(self, symbol: str) -> asyncio.Lock:
        """Serialize exchange mutations for one netted exchange coin."""
        locks = getattr(self, '_coin_locks', None)
        if locks is None:
            locks = self._coin_locks = {}
        lock = locks.get(symbol)
        if lock is None:
            lock = self._coin_locks[symbol] = asyncio.Lock()
        return lock

    def _set_inflight(self, card_id: str, phase: str, **fields) -> None:
        if phase not in _INFLIGHT_PHASES:
            raise ValueError(f"unknown inflight phase: {phase}")
        entry = getattr(self, '_inflight', {}).get(card_id)
        if entry is None:
            return
        entry.update(fields)
        entry['phase'] = phase

    def _drop_inflight(self, card_id: str) -> None:
        getattr(self, '_inflight', {}).pop(card_id, None)

    @staticmethod
    def _protection_state(trade: Dict) -> str:
        if bool(trade.get('no_stop')):
            return 'NO_STOP_ALLOWED' if str(trade.get('strategy') or '').lower() == 'connors' else 'INVALID'
        try:
            from strategies.base import geometry_error
            level_view = dict(trade)
            # The exchange fill defines risk.  A plan can be outside the final filled zone and must never invalidate a
            # live position whose actual entry has a valid stop/target side.
            level_view['entry'] = trade.get('entry_fill') or trade.get('entry_plan')
            if geometry_error(level_view, int(trade.get('direction')), trade.get('entry_fill')) is not None:
                return 'INVALID_GEOMETRY'
        except (TypeError, ValueError):
            return 'INVALID_GEOMETRY'
        try:
            entry = float(trade.get('entry_fill') or trade.get('entry_plan'))
            stop = float(trade.get('sl'))
            direction = int(trade.get('direction'))
            if math.isfinite(entry) and math.isfinite(stop) and direction in (-1, 1) and direction * (entry - stop) > 0:
                return 'PROTECTED'
        except (TypeError, ValueError):
            pass
        return 'INVALID_GEOMETRY'

    def _claim_execution(self, card_id: str, phase: str) -> bool:
        """Persist an idempotency claim before the first exchange mutation."""
        if not card_id or not phase:
            return False
        try:
            with self._db() as c:
                c.execute("INSERT OR IGNORE INTO execution_intents(card_id, execution_phase, created_ms) "
                          "VALUES (?, ?, ?)", (card_id, phase, int(time.time() * 1000)))
                return c.execute("SELECT changes()").fetchone()[0] == 1
        except sqlite3.Error as e:
            errors.report('executor._claim_execution', e, f'{card_id}:{phase}')
            return False

    async def on_entry(self, s) -> None:
        if not self.enabled or s.levels is None:
            return
        # eng-85: every check below reads the shared state (open trades, resting limits, the day's rows): two entries
        # scheduled as background tasks both passed 'coin free' before either took the lock
        async with self._coin_lock(s.symbol):
            card_id = f"{s.symbol}|{s.group_key}|{int(s.entered_at or 0)}"
            if card_id in self.open or card_id in self._finished_cards or card_id in getattr(self, '_inflight', {}):
                return
            if not hasattr(self, '_inflight'):
                self._inflight = {}
            if self.is_limit_plan(s):
                key = self.wait_key(s)
                p = self.pending.get(key)
                if key in self.open:                     # BingX filled the limit before Binance's touch: one trade
                    trade = self.open.pop(key)
                    trade['card_id'] = card_id
                    self.open[card_id] = trade
                    with self._db() as c:
                        c.execute("UPDATE demo_trades SET card_id = ? WHERE id = ?", (card_id, trade['id']))
                    return
                if p is not None and not p.get('skip'):
                    p.update(entered=True, entered_ms=int(time.time() * 1000), card_id=card_id)
                    self._save_pending()
                    return                               # the limit stands; check_limits fills or cancels it
                if p is not None and p.get('skip'):
                    # eng-91: the plan enters with a resting limit and its limit was refused ('low R:R at the line',
                    # the coin held, no market...): the touch does not turn it into a market order
                    logger.info(f"Demo: {s.symbol} {s.group_key} skipped: its limit was not placed ({p.get('reason')})")
                    self._insert({'card_id': card_id, 'symbol': s.symbol, 'setup': s.group_key, 'strategy': s.mode,
                                  'direction': s.direction, 'opened_ms': int(time.time() * 1000),
                                  'error': f"limit not placed: {p.get('reason')}"[:300],
                                  'closed_ms': int(time.time() * 1000), 'close_reason': 'NO_LIMIT'})
                    return
            limit = self.risk_limit() or self.strategy_killed(s.mode)
            if limit is not None:
                # eng-58: the day's risk rules (prop practice): not traded, recorded with the rule
                logger.info(f"Demo: {s.symbol} {s.group_key} skipped: {limit}")
                self._insert({'card_id': card_id, 'symbol': s.symbol, 'setup': s.group_key, 'strategy': s.mode,
                              'direction': s.direction, 'opened_ms': int(time.time() * 1000), 'error': limit,
                              'closed_ms': int(time.time() * 1000),
                              'close_reason': 'PAUSE' if limit.startswith('pause') else
                              'STRATEGY_OFF' if limit.startswith('strategy') else 'DAILY_LIMIT'})
                return
            gate = self.entry_gate(s)
            if gate is not None:
                logger.info(f"Demo: {s.symbol} {s.group_key} skipped: {gate}")
                self._record_skip(s, gate)
                return
            coin = _coin(s.symbol)
            busy = next((t for t in self.open.values() if _coin(t['symbol']) == coin), None) or \
                next((p for p in self.pending.values() if not p.get('skip')
                      and _coin(p.get('symbol', '')) == coin), None)
            if busy is None:
                busy = next((item for item in self._inflight.values() if item.get('coin') == coin), None)
            if busy is None and coin in self._unknown_coins:
                busy = {'setup': 'an entry with an unknown outcome'}   # audit C02: its order may stand on BingX
            if busy is not None:
                # BingX's one-way mode nets every order of a coin into ONE position: a second card on the same coin would
                # merge with the first (one card's exit closes the other, their fills mix in both results) - recorded, not
                # traded
                logger.info(f"Demo: {s.symbol} {s.group_key} skipped: {busy.get('setup') or busy.get('card_id')} already holds the coin")
                self._insert({'card_id': card_id, 'symbol': s.symbol, 'setup': s.group_key, 'strategy': s.mode,
                              'direction': s.direction, 'opened_ms': int(time.time() * 1000),
                              'error': f"coin held by {busy.get('setup') or busy.get('card_id')}", 'closed_ms': int(time.time() * 1000),
                              'close_reason': 'OVERLAP'})
                return
            # The in-memory inflight map closes the race within one process;
            # this durable claim also survives a restart or a lost reply.
            if not self._claim_execution(card_id, 'ENTRY'):
                logger.info(f"Demo: {s.symbol} {s.group_key} duplicate entry intent skipped")
                return
            self._inflight[card_id] = {'card_id': card_id, 'symbol': s.symbol,
                                       'coin': coin, 'direction': s.direction,
                                       'setup': s.group_key, 'phase': 'RESERVED',
                                       'started_ms': int(time.time() * 1000)}
            try:
                await self._open(card_id, s)
            except asyncio.CancelledError:
                item = self._inflight.get(card_id)
                if item is not None and item.get('phase') != 'RESERVED':
                    self._set_inflight(card_id, 'UNKNOWN')
                    self._unknown_coins[coin] = time.time()
                    self._save_unknown()
                    self.alert(f"⚠️ Демо {s.symbol}: вход отменён после обращения к бирже, проверьте позицию")
                else:
                    self._drop_inflight(card_id)
                raise
            except Exception as e:
                unknown = isinstance(e, EntryUnknown)
                not_filled = isinstance(e, EntryNotFilled)
                logger.warning(f"Demo entry {'UNKNOWN' if unknown else 'failed'} for {s.symbol} {s.group_key}: {e!r}")
                if unknown:
                    self._set_inflight(card_id, 'UNKNOWN')
                    self._unknown_coins[coin] = time.time()
                    self._save_unknown()
                    # not 'not filled': a position that turns up is closed by close_untracked (no card owns it)
                    self.alert(f"⚠️ Демо {s.symbol}: исход входа неизвестен (биржа недоступна), проверьте позицию")
                existing = self.open.get(card_id)
                if existing and existing.get('id'):
                    with self._db() as c:
                        c.execute("UPDATE demo_trades SET error = ? WHERE id = ? AND closed_ms IS NULL",
                                  (repr(e)[:300], existing['id']))
                elif not unknown and not not_filled:
                    self._insert({'card_id': card_id, 'symbol': s.symbol, 'setup': s.group_key, 'strategy': s.mode,
                                  'direction': s.direction, 'opened_ms': int(time.time() * 1000), 'error': repr(e)[:300],
                                  'closed_ms': int(time.time() * 1000), 'close_reason': 'UNKNOWN' if unknown else 'ERROR'})
                else:
                    # An unreadable outcome and a terminal zero-fill are not trades.  Keep the former in the durable
                    # unknown hold and the latter in the skip ledger; neither may become a synthetic zero-fill row.
                    self._record_skip(s, ('entry outcome unknown: ' if unknown else 'entry not filled: ') + repr(e)[:240])
                if not unknown:
                    self._drop_inflight(card_id)
            else:
                self._set_inflight(card_id, 'REGISTERED')
                self._drop_inflight(card_id)

    @staticmethod
    def _is_stop(o: Dict) -> bool:
        t = str((o.get('info') or {}).get('type') or o.get('type') or '').upper()
        return 'STOP' in t and 'TAKE' not in t

    async def _place_stop(self, symbol: str, d: int, qty: float, price: float) -> Dict:
        """eng-169j: BingX caps an account at 200 TP / SL orders (110206; 26.10: 69 stops + 131 targets, 30 new trades
        closed at market without a stop). A stop outranks a far target: one TP3 order of a trade still holding all
        three is cancelled and the stop retried (up to twice) - that trade's card closes the last third at market on its TP3
        (on_finish), the same exit."""
        ex = await self._exchange()

        async def place():
            return await self._demo_create_order(ex, symbol, 'market', 'sell' if d > 0 else 'buy', qty, None,
                                         {'stopLossPrice': float(ex.price_to_precision(symbol, price)),
                                          'reduceOnly': True, 'workingType': 'MARK_PRICE'})
        for attempt in range(3):
            try:
                return await place()
            except Exception as e:
                if '110206' not in str(e) or attempt == 2 or not await self._free_tp_slot(symbol):
                    raise

    @staticmethod
    def _stop_fields(order: Optional[Dict], fallback: Optional[float] = None) -> tuple[Optional[str], Optional[float]]:
        """Extract the venue stop identity/price from both ccxt and BingX raw order shapes."""
        order = order or {}
        info = order.get('info') or {}
        oid = order.get('id') or info.get('orderId')
        raw = order.get('stopPrice') or order.get('triggerPrice') or info.get('stopPrice') or info.get('triggerPrice')
        try:
            stop = float(raw if raw not in (None, '') else fallback) if raw not in (None, '') or fallback is not None else None
        except (TypeError, ValueError):
            stop = float(fallback) if fallback is not None else None
        return (str(oid) if oid not in (None, '') else None), stop

    def _record_stop(self, trade: Dict, order: Optional[Dict], desired: Optional[float], *, attempt: bool = True) -> None:
        """Persist the actual exchange stop as soon as the create/edit call succeeds.

        A protected position without this ledger identity cannot be rebound safely after a restart.  The old limit-fill
        path placed the order but discarded its response, which left exactly that gap for AT/USDT:USDT.
        """
        order_id, exchange_stop = self._stop_fields(order, desired)
        if order_id is None and not trade.get('stop_order_id'):
            return
        order_id = order_id or trade.get('stop_order_id')
        exchange_stop = exchange_stop if exchange_stop is not None else trade.get('exchange_stop') or desired
        trade.update(stop_order_id=order_id, exchange_stop=exchange_stop, desired_stop=desired,
                     protection_updated_ms=int(time.time() * 1000), protection_error=None)
        if attempt:
            trade['protection_attempts'] = int(trade.get('protection_attempts') or 0) + 1
        if trade.get('id'):
            with self._db() as c:
                c.execute("UPDATE demo_trades SET stop_order_id = ?, exchange_stop = ?, desired_stop = ?, "
                          "protection_updated_ms = ?, protection_error = NULL, protection_attempts = ? WHERE id = ?",
                          (order_id, exchange_stop, desired, trade['protection_updated_ms'],
                           int(trade.get('protection_attempts') or 0), trade['id']))

    def _is_plain_tp3(self, exchange_symbol: str, price: float) -> bool:
        """eng-172: a coin with only TWO resting targets gives up the farther one only when it is the TRADE'S OWN TP3 of
        a thirds plan that this module does not close virtually (no virt: on_target never sees it, so no target is
        taken twice) - the card's TP3 closes that third at market (on_finish), as for the three-target coins. A
        trailing plan's TP1 half, a tp0 + TP1 pair or a virtual trade is never cancelled here."""
        for t in self.open.values():
            if t.get('symbol') != exchange_symbol:
                continue
            tp3 = float(t.get('tp3') or 0)
            return bool(tp3 and price and not t.get('virt') and not t.get('trail') and not t.get('no_tp')
                        and int(t.get('n_units') or 1) <= 1 and not t.get('orphan_seen')
                        and not t.get('close_pending') and abs(price - tp3) / tp3 < 0.002)
        return False

    async def _free_tp_slot(self, for_symbol: str) -> bool:
        """Cancel the farthest take-profit of one coin that has three (eng-172: or two, see _is_plain_tp3) resting - its
        TP3; True if one was cancelled."""
        ex = await self._exchange()
        by: Dict[str, List[Dict]] = {}
        for o in await ex.fetch_open_orders():
            t = str((o.get('info') or {}).get('type') or o.get('type') or '').upper()
            if 'TAKE_PROFIT' in t and o.get('symbol') != for_symbol:
                by.setdefault(o['symbol'], []).append(o)
        for sym, orders in sorted(by.items(), key=lambda kv: -len(kv[1])):
            if len(orders) < 2:
                break
            px = lambda o: float(o.get('triggerPrice') or o.get('stopPrice') or (o.get('info') or {}).get('stopPrice') or 0)  # noqa: E731
            sells = all(o.get('side') == 'sell' for o in orders)       # a long's targets
            far = max(orders, key=px) if sells else min(orders, key=px)
            if len(orders) == 2 and not self._is_plain_tp3(sym, px(far)):
                continue
            try:
                await self._demo_cancel_order(ex, far['id'], sym)
            except Exception as e:
                errors.report('executor._free_tp_slot', e, f"Demo cancel TP3 {sym}")
                continue
            logger.info(f"Demo {for_symbol}: TP/SL limit (110206) - TP3 of {sym} @ {px(far)} cancelled for the stop "
                        f"(its card closes that third at market on TP3)")
            return True
        return False

    async def _ensure_sl_slot(self, symbol: str) -> Optional[str]:
        """eng-170 (the owner): a stop always has its slot. Before an entry: with fewer than tpsl_reserve free TP / SL
        slots, far TP3s are cancelled one by one (_free_tp_slot); nothing left to cancel -> the reason the coin is not
        opened (was: the entry filled, the stop failed with 110206, the position was closed at market - NO_STOP).
        A WARNING (10 min apart) from tpsl_warn orders. An unreadable order list lets the entry through: _place_stop
        still frees a slot on 110206."""
        cfg = CONFIG.executor
        at, est = self._tpsl_est
        if time.time() - at < 8 and est < cfg.tpsl_cap - 30:
            # a burst of signals: the count read <8 s ago is trusted while far from the cap, +5 orders per entry
            # (stop + up to 4 targets) kept locally, so 15 entries do not make 15 fetch_open_orders under the lock
            self._tpsl_est = (at, est + 5)
            return None
        ex = await self._exchange()
        try:
            n = sum(1 for o in await ex.fetch_open_orders()
                    if 'STOP' in (t := str((o.get('info') or {}).get('type') or o.get('type') or '').upper())
                    or 'TAKE_PROFIT' in t)
        except Exception as e:
            # A failed open-order read cannot prove that a protective slot is
            # available.  Failing open here allowed a market entry followed by
            # BingX 110206 (no slot left for the stop), leaving an unprotected
            # position.  Treat the count as an operational gate failure; the
            # caller retries from reconcile/next signal.
            errors.report('executor._ensure_sl_slot', e, f"Demo TP/SL count unreadable for {symbol}")
            return f"TP/SL slot count unreadable for {symbol}: {type(e).__name__}"
        self._tpsl_est = (time.time(), n + 5)
        if n >= cfg.tpsl_warn and time.time() - self._tpsl_warned > 600:
            self._tpsl_warned = time.time()
            logger.warning(f"Demo: {n} of {cfg.tpsl_cap} TP / SL orders on BingX (warning from {cfg.tpsl_warn})")
        for _ in range(cfg.tpsl_reserve + 2):
            if n <= cfg.tpsl_cap - cfg.tpsl_reserve:
                return None
            if not await self._free_tp_slot(symbol):
                return f"{n} of {cfg.tpsl_cap} TP / SL orders on BingX: no slot left for the stop"
            n -= 1
            self._tpsl_est = (time.time(), n + 5)
        return None

    async def _cancel_orders(self, symbol: str, keep: str = None, stops_only: bool = False) -> None:
        """eng-85: cancel a coin's resting orders one by one (all but `keep`; only the stops with stops_only), never the
        blanket cancel-all before the replacement stands: the position is never left without a stop."""
        ex = await self._exchange()
        for o in await ex.fetch_open_orders(symbol):
            if o.get('id') == keep or (stops_only and not self._is_stop(o)):
                continue
            try:
                await self._demo_cancel_order(ex, o['id'], symbol)
            except Exception as e:
                errors.report('executor._cancel_orders', e, f"Demo cancel {symbol} {o.get('id')}")

    async def _place_tps(self, trade: Dict, parts, min_qty: float = 0.0, on_exchange: int = 1) -> None:
        """The take-profits; a failure leaves the trade tracked with its stop (eng-85: an exception here used to drop
        a stopped position out of self.open, and close_untracked then dumped it at market as UNTRACKED).
        eng-171 (virtual_tps): only the first `on_exchange` parts rest on BingX (tp0 - or TP1 when the trade has no
        tp0; none after the partial), so a position holds its stop + one target (200 TP / SL orders cap, 110206); the
        rest are market reduceOnly exits on the card's TP1 / TP2 events (on_target, `_left_fraction`)."""
        ex = await self._exchange()
        symbol, d = trade['symbol'], trade['direction']
        parts = list(parts)
        if CONFIG.executor.virtual_tps and (parts or on_exchange == 0):
            trade['virt'] = 2 if (parts and parts[0][0] == 0) or trade.get('partial_done') else 1
            trade['tp_done'] = int(trade.get('tp_done') or 0)       # a re-protect keeps the targets already taken
            if trade.get('id'):
                with self._db() as c:
                    c.execute("UPDATE demo_trades SET virt = ?, tp_done = ? WHERE id = ?",
                              (trade['virt'], trade['tp_done'], trade['id']))
            parts = parts[:on_exchange]
        for k, amount in parts:
            if amount <= 0 or amount < min_qty or not trade.get(f'tp{k}'):
                continue
            try:
                await self._demo_create_order(ex, symbol, 'market', 'sell' if d > 0 else 'buy', amount, None,
                                      {'takeProfitPrice': float(ex.price_to_precision(symbol, float(trade[f'tp{k}']))),
                                       'reduceOnly': True, 'workingType': 'MARK_PRICE'})
            except Exception as err:
                # eng-169b (ENA 2026-10-26: 14s entry latency, price passed TP1 before it was placed, BingX 110413
                # rejected it and that part stayed open without a target): a target the price already reached is
                # taken at market, the rest of the failures keep the stop
                fail: Exception = err
                try:
                    ticker = await ex.fetch_ticker(symbol) or {}
                    last = float(ticker.get('markPrice') or (ticker.get('info') or {}).get('markPrice') or
                                 ticker.get('last') or 0)
                except Exception:
                    last = 0.0
                if last and d * (last - float(trade[f'tp{k}'])) >= 0:
                    try:
                        await self._demo_create_order(ex, symbol, 'market', 'sell' if d > 0 else 'buy', amount, None,
                                              {'reduceOnly': True})
                        logger.info(f"Demo TP{k} {symbol}: price {last} already beyond the target, {amount} taken at market")
                        continue
                    except Exception as e2:
                        fail = e2
                errors.report('executor._place_tps', fail, f"Demo TP{k} {symbol}: the trade keeps its stop")

    @staticmethod
    def tp_parts(ex, symbol: str, qty: float, trail: bool, no_tp: bool):
        """(target index, amount) of the take-profit orders: thirds at TP1-3; eng-58 trailing plans (continuation,
        pump) half at TP1 and the rest on the card's trailing stop (RESTOP); target-less plans none."""
        if no_tp:
            return []
        if trail:
            return [(1, float(ex.amount_to_precision(symbol, qty / 2)))]
        third = float(ex.amount_to_precision(symbol, qty / 3))
        return [(1, third), (2, third), (3, float(ex.amount_to_precision(symbol, qty - 2 * third)))]

    def exit_parts(self, ex, trade: Dict, qty: float, trail: bool, no_tp: bool):
        """eng-105: partial_share of the position at +partial_r R (trade['tp0']), the rest by tp_parts; the plain
        tp_parts when the plan's TP1 is already nearer than that (TP1 is the partial then)."""
        cfg = CONFIG.executor
        d, fill, sl = trade['direction'], trade.get('entry_fill'), trade.get('sl')
        if not cfg.partial_share or not fill or not sl or self._is_unit_trade(trade):
            return self.tp_parts(ex, trade['symbol'], qty, trail, no_tp)
        p1r = fill + d * cfg.partial_r * abs(fill - sl)
        tp1 = trade.get('tp1')
        if not no_tp and tp1 and d * (tp1 - p1r) <= 0:
            return self.tp_parts(ex, trade['symbol'], qty, trail, no_tp)
        half = float(ex.amount_to_precision(trade['symbol'], qty * cfg.partial_share))
        if half <= 0:
            return self.tp_parts(ex, trade['symbol'], qty, trail, no_tp)
        trade['tp0'] = p1r
        rest = float(ex.amount_to_precision(trade['symbol'], qty - half))
        return [(0, half)] + list(self.tp_parts(ex, trade['symbol'], rest, trail, no_tp))

    def risk_limit(self) -> Optional[str]:
        """
        eng-58, the account's day (prop firms: a daily loss limit of 1-5%, 2-3 trades a day, a pause after a losing
        streak): no new demo trade once the UTC day's closed trades lost daily_loss_r R, after max_trades_day trades
        were opened today, or within pause_hours after pause_losses stops in a row. The numbers are ours, inside the
        prop firms' ranges. Cards and the journal are not limited (they measure the signals).
        """
        cfg = CONFIG.executor
        day0 = int(time.time() // 86400 * 86400 * 1000)
        loss_r, max_trades, pause_n = (x if 0 < x < LIMIT_OFF_AT else 0
                                       for x in (cfg.daily_loss_r, cfg.max_trades_day, cfg.pause_losses))
        if not (loss_r or max_trades or pause_n):
            return None                              # all off: no three queries per entry
        try:
            with self._db() as c:
                closed = c.execute("SELECT r FROM demo_trades WHERE COALESCE(quarantined, 0) = 0 "
                                   "AND COALESCE(close_reason, '') NOT IN ('ORPHAN', 'UNTRACKED') "
                                   "AND closed_ms >= ? AND r IS NOT NULL", (day0,)).fetchall()
                opened = c.execute("SELECT COUNT(*) FROM demo_trades WHERE COALESCE(quarantined, 0) = 0 AND opened_ms >= ? AND entry_fill IS NOT NULL",
                                   (day0,)).fetchone()[0]
                last = c.execute("SELECT r, closed_ms FROM demo_trades WHERE COALESCE(quarantined, 0) = 0 "
                                 "AND COALESCE(close_reason, '') NOT IN ('ORPHAN', 'UNTRACKED') "
                                 "AND r IS NOT NULL ORDER BY closed_ms DESC LIMIT ?",
                                 (pause_n,)).fetchall() if pause_n else []
        except sqlite3.Error as e:
            # audit T06: limits that are ON but cannot be read block new risk (was None - the entry went through
            # unchecked)
            return f"risk limits unreadable: {e!r}"
        # eng-85: a resting limit holds a slot of the day (it fills without asking again)
        opened += sum(1 for p in self.pending.values() if not p.get('skip'))
        day_r = sum(r for (r,) in closed)
        if loss_r and day_r <= -loss_r:
            return f"daily loss limit: {day_r:+.2f}R today"
        if max_trades and opened >= max_trades:
            return f"daily trade limit: {opened} trades today"
        if pause_n and len(last) == pause_n and all(r < 0 for r, _ in last) and \
                time.time() * 1000 - last[0][1] < cfg.pause_hours * 3_600_000:
            return f"pause after {cfg.pause_losses} losses in a row"
        return None

    def entry_gate(self, s) -> Optional[str]:
        """Apply the shared demo eligibility field, then the optional per-direction cluster limit."""
        cfg = CONFIG.executor
        d = s.direction
        demo_eligible = getattr(s, 'sig', None) or {}
        if demo_eligible.get('demo_eligible', int(s.group_key not in cfg.demo_off_setups)) != 1:
            return f"setup off on demo: {s.group_key}"
        hit = self.cluster_hit(d)
        if hit is not None:
            return f"cluster: {hit} entered {'long' if d > 0 else 'short'} within {cfg.cluster_entry_sec // 60} min"
        return None

    def _record_skip(self, s, reason: str) -> None:
        """Keep non-trades out of the execution ledger while preserving auditability."""
        card_id = f"{s.symbol}|{s.group_key}|{int(getattr(s, 'entered_at', 0) or 0)}"
        with self._db() as c:
            c.execute(
                "INSERT INTO demo_skips "
                "(card_id, symbol, setup, strategy, direction, opened_ms, reason, logic_version) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (card_id, s.symbol, s.group_key, getattr(s, 'mode', None), s.direction,
                 int(time.time() * 1000), str(reason)[:300], CONFIG.journal.logic_version),
            )

    def cluster_hit(self, d: int) -> Optional[str]:
        """The coin of a demo entry in direction d within cluster_entry_sec: a filled trade, or a resting limit placed /
        entered in the window (it fills without asking again), else None."""
        window = CONFIG.executor.cluster_entry_sec
        if window <= 0:
            return None
        since = int((time.time() - window) * 1000)
        try:
            with self._db() as c:
                row = c.execute("SELECT symbol FROM demo_trades WHERE direction = ? AND opened_ms >= ? "
                                "AND entry_fill IS NOT NULL ORDER BY opened_ms DESC LIMIT 1", (d, since)).fetchone()
        except sqlite3.Error:
            row = None
        if row is not None:
            return row[0]
        return next((p.get('symbol') for p in self.pending.values() if not p.get('skip') and p.get('direction') == d
                     and max(p.get('placed_ms') or 0, p.get('entered_ms') or 0) >= since), None)

    @staticmethod
    def _chase(s, lv: Dict, fill_est: float, d: int, ratio: float) -> Optional[str]:
        """eng-147: why the BingX price ran too far past the signal price for a plan without targets, else None."""
        plan = getattr(s, 'plan', None) or {}
        unit = plan.get('tf_atr') or plan.get('leg_atr') or plan.get('atr')
        if not unit or lv.get('entry') is None:
            return None
        k = CONFIG.executor.chase_limit_atr
        ran = d * (fill_est - lv['entry']) / (unit * ratio)
        return f"BingX {fill_est:.6g} {ran:.2f} ATR past the signal {lv['entry']:.6g} > {k:g}" \
            if ran > k else None

    @staticmethod
    def _actual_fill_geometry(plan: Dict, levels: Dict, fill: float, qty: float, direction: int,
                              volume_24h: Optional[float], symbol: str) -> tuple:
        """Validate the exchange fill against the card's *actual* entry geometry.

        The quote used to decide a card is not a fill.  This check is deliberately independent of the requested
        order price and is run after both market and resting-limit fills.  It returns ``(reason, risk, fee)``;
        ``reason`` is None only when the position can be managed by the recorded stop/targets.
        """
        from strategies.geometry import cost_of, stop_too_far
        from strategies.base import geometry_error

        try:
            fill = float(fill)
            qty = float(qty)
            stop = float(levels.get('sl'))
        except (TypeError, ValueError):
            return 'non-numeric exchange fill geometry', None, None
        if not all(math.isfinite(v) for v in (fill, qty, stop)) or fill <= 0 or qty <= 0:
            return 'non-finite or non-positive exchange fill', None, None
        code = geometry_error(levels, direction, fill)
        if code is not None:
            return code, None, None
        risk = direction * (fill - stop)
        if direction not in (-1, 1) or not math.isfinite(risk) or risk <= 0:
            return f'fill {fill:.12g} is on the wrong side of stop {stop:.12g}', None, None
        fee = cost_of(fill, volume_24h, symbol)
        if not math.isfinite(fee) or fee < 0:
            return 'invalid execution cost', None, None
        if risk < CONFIG.levels.cost_guard * fee:
            return f'low_rr: actual stop risk {risk:.12g} is below execution cost guard {fee:.12g}', risk, fee
        far = stop_too_far(plan, fill, stop)
        if far:
            return f'actual fill geometry: {far}', risk, fee
        exit_spec = plan.get('exit') if isinstance(plan.get('exit'), dict) else {}
        max_loss = exit_spec.get('max_loss_pct') or plan.get('max_loss_pct')
        try:
            if max_loss and risk > float(max_loss) * fill * (1 + 1e-9):
                return f'actual stop risk {risk / fill:.2%} exceeds max loss {float(max_loss):.2%}', risk, fee
        except (TypeError, ValueError):
            return 'invalid max loss limit', risk, fee

        targets = [levels.get(f'tp{k}') for k in (1, 2, 3)]
        targetful = any(t is not None for t in targets)
        if targetful:
            if not all(t is not None for t in targets):
                return 'partial target set after exchange fill', risk, fee
            try:
                targets = [float(t) for t in targets]
            except (TypeError, ValueError):
                return 'non-numeric target after exchange fill', risk, fee
            if any(not math.isfinite(t) or t <= 0 or direction * (t - fill) <= 0 for t in targets):
                return f'one or more targets are behind actual fill {fill:.12g}', risk, fee
            rrs = [(direction * (t - fill) - fee) / (risk + fee) for t in targets]
            if not all(math.isfinite(r) for r in rrs):
                return 'non-finite actual R:R', risk, fee
            # The executable TP1 must remain at least 1R after venue basis,
            # spread and fill slippage.  This gate is independent of a
            # playbook's own minimum and catches the historical low-RR rows
            # that reached card creation without a veto.
            if rrs[0] < 1.0 - 1e-12 or str(levels.get('rr_reason') or '').strip().lower() == 'costs exceed the risk':
                return f'low_rr: actual TP1 R:R {rrs[0]:.3g} < 1', risk, fee
            method_min = plan.get('min_rr')
            try:
                method_min = float(method_min) if method_min is not None else None
            except (TypeError, ValueError):
                return 'invalid strategy minimum R:R', risk, fee
            floor = float(CONFIG.levels.min_rr_tp1_floor or 0.0)
            if method_min is not None and rrs[0] < method_min:
                return f'actual R:R to TP1 {rrs[0]:.3g} < strategy minimum {method_min:g}', risk, fee
            if floor > 0 and rrs[0] < floor:
                return f'actual R:R to TP1 {rrs[0]:.3g} < floor {floor:g}', risk, fee
            need = method_min if method_min is not None else float(CONFIG.levels.min_rr_tp1 or 0.0)
            blend = sum(rrs) / 3
            if need > 0 and blend < need:
                return f'actual blended R:R {blend:.3g} < {need:g}', risk, fee
            if plan.get('min_rr_on_tp1') and rrs[0] < need:
                return f'actual TP1 R:R {rrs[0]:.3g} < {need:g}', risk, fee
        else:
            if not (plan.get('allow_no_targets') and plan.get('exit_manager')):
                return 'exchange fill has no executable targets or exit manager', risk, fee
        return None, risk, fee

    async def _close_invalid_fill(self, trade: Dict, reason: str) -> None:
        """Quarantine a confirmed but unusable fill and flatten it immediately.

        The position already exists at this point, so this is an emergency
        reduce-only close rather than an entry veto.  Keep geometry breaches
        separate from slippage-induced R:R breaches in the ledger and exit
        reason so strategy expectancy does not absorb execution damage.
        """
        trade['protection_state'] = 'INVALID_GEOMETRY'
        trade['error'] = f'post_fill_geometry: {reason}'[:300]
        geometry_code = reason.split(':', 1)[0].strip() if reason else 'invalid_geometry'
        slippage_abort = geometry_code.startswith('low_rr')
        if slippage_abort:
            trade['risk_gate_reason'] = 'low_rr'
        else:
            trade['geometry_error'] = geometry_code
        close_reason = 'SLIPPAGE_ABORT' if slippage_abort else 'INVALID_FILL_GEOMETRY'
        with self._db() as c:
            c.execute("UPDATE demo_trades SET protection_state = ?, error = ?, quarantined = 1, quarantine_reason = ?, "
                      "geometry_error = ?, risk_gate_reason = ? WHERE id = ?",
                      (trade['protection_state'], trade['error'], reason[:300], trade.get('geometry_error'),
                       trade.get('risk_gate_reason'), trade['id']))
        self.alert(f"⛔ Демо {trade['symbol']}: post-fill contract breach ({reason}), позиция закрывается")
        await self._close(trade, close_reason, None)

    async def _open(self, card_id: str, s) -> None:
        cfg = CONFIG.executor
        d = s.direction
        binance_now = float(s.last_price or s.levels['entry'])
        symbol, scale = await self._market_of(s.symbol, binance_now)
        if symbol is None:
            # recorded, so the demo / journal comparison knows which entries could not be traded (live GRAM)
            logger.info(f"Demo: {s.symbol} {s.group_key} skipped: {scale}")
            self._insert({'card_id': card_id, 'symbol': s.symbol, 'setup': s.group_key, 'strategy': s.mode,
                          'direction': d, 'opened_ms': int(time.time() * 1000), 'error': str(scale)[:300],
                          'closed_ms': int(time.time() * 1000), 'close_reason': 'NO_MARKET'})
            return
        # The trade is on BingX, the plan was drawn on Binance: every level is carried over by the CURRENT ratio of the
        # two prices (the contract scale x the basis between the venues) - a stop / take-profit at Binance's number
        # sits off by the basis on BingX, and a zone Binance touched may not be touched there (eng-45)
        quote = getattr(self, '_quote', None) or {}
        bx_last = float(quote.get('last') or binance_now * scale)
        ratio = bx_last / binance_now
        basis = ratio / scale - 1
        lv = {k: (v * ratio if isinstance(v, (int, float)) and k in ('entry', 'sl', 'tp1', 'tp2', 'tp3') else v)
              for k, v in s.levels.items()}
        # the fill is BingX's own ask (a long) / bid (a short): the trade is judged at that price, not at the plan's
        fill_est = float((quote.get('ask') if d > 0 else quote.get('bid')) or bx_last)
        reject = None
        geometry_code = None
        risk_gate_reason = None
        if basis_reject(basis):
            reject = basis_reject(basis)
        else:
            from strategies.base import geometry_error
            geometry_code = geometry_error(lv, d, fill_est)
            if geometry_code is not None:
                reject = f'geometry_error: {geometry_code}'
            else:
                pre_reason, _, _ = self._actual_fill_geometry(
                    getattr(s, 'plan', None) or {}, lv, fill_est, 1.0, d,
                    (s.sig or {}).get('volume_24h'), s.symbol)
                if pre_reason is not None:
                    risk_gate_reason = 'low_rr' if pre_reason.startswith('low_rr') else pre_reason
                    reject = f'pre_trade_gate: {pre_reason}'
        if reject is None and d * (fill_est - lv['sl']) <= 0:
            reject = f"BingX {fill_est:.6g} already beyond the stop {lv['sl']:.6g}"
        # eng-113 (the owner): no invented chase cap - the size is recomputed at BingX's price (stop_dist below), so the
        # risk stays 1 R; the trade is judged by the formula alone (TP1 ahead, positive expectancy at that price)
        elif reject is None and s.levels.get('rr_tp1') is None and self._chase(s, lv, fill_est, d, ratio):
            reject = f"chase_limit: {self._chase(s, lv, fill_est, d, ratio)}"
        elif reject is None and s.levels.get('rr_tp1') is not None and d * (lv['tp1'] - fill_est) <= 0:
            reject = f"BingX {fill_est:.6g} already beyond TP1 {lv['tp1']:.6g}"
        elif reject is None and s.levels.get('rr_tp1') is not None:
            from strategies.geometry import cost_of
            fee = cost_of(fill_est, (s.sig or {}).get('volume_24h'), s.symbol)
            risk = abs(fill_est - lv['sl'])
            rrs = [(d * (lv[f'tp{k}'] - fill_est) - fee) / (risk + fee) for k in (1, 2, 3)]
            blend = sum(rrs) / 3
            need = (s.plan or {}).get('min_rr')
            need = CONFIG.levels.min_rr_tp1 if need is None else need
            plan_blend = s.levels.get('rr_blend')
            plan = s.plan or {}
            floor = CONFIG.levels.min_rr_tp1_floor
            # the plan passed its R:R on Binance; on BingX it must still pass it (a worse price by the basis / the
            # spread / the move since the trigger). audit C05: the same TP1 gates as geometry.level_plan - a method's
            # own minimum (Seiden 3:1) and the floor are minimums to TP1, far targets lifting the blend do not meet them
            # geometry applies them only when TP1 is a real level (a synthetic 'ATR step' / 'N R' TP1 is not gated)
            from strategies.geometry import is_synthetic
            tp1_real = not is_synthetic(s.levels.get('tp1_src'))
            if tp1_real and (plan.get('min_rr') is not None or plan.get('min_rr_on_tp1')) and rrs[0] < need:
                reject = f"R:R to TP1 {rrs[0]:.2f} at BingX {fill_est:.6g} < {need:g} (the method's minimum)"
            elif tp1_real and floor > 0 and need > 0 and rrs[0] < floor:
                reject = f"R:R to TP1 {rrs[0]:.2f} at BingX {fill_est:.6g} < {floor:g}"
            elif plan_blend is not None and blend < need:
                reject = f"blended R:R {blend:.2f} at BingX {fill_est:.6g} < {need:g} (Binance plan {plan_blend:.2f})"
        if reject:
            logger.info(f"Demo: {s.symbol} {s.group_key} skipped: {reject} (basis {basis:+.3%})")
            self._insert({'card_id': card_id, 'symbol': s.symbol, 'setup': s.group_key, 'strategy': s.mode,
                          'direction': d, 'opened_ms': int(time.time() * 1000), 'error': f"{reject}; basis {basis:+.3%}",
                          'geometry_error': geometry_code,
                          'risk_gate_reason': risk_gate_reason,
                          'closed_ms': int(time.time() * 1000),
                          'close_reason': ('GEOMETRY_REJECT' if geometry_code else
                                           'LOW_RR' if risk_gate_reason == 'low_rr' else
                                           'CHASE_LIMIT' if reject.startswith('chase_limit') else 'PRICE_GAP')})
            return
        scale = ratio                      # every later conversion (pyramid / averaging stops) uses the same ratio
        ex = await self._exchange()
        no_slot = await self._ensure_sl_slot(symbol)
        if no_slot:
            logger.warning(f"Demo: {s.symbol} {s.group_key} skipped: {no_slot}")
            self._insert({'card_id': card_id, 'symbol': s.symbol, 'setup': s.group_key, 'strategy': s.mode,
                          'direction': d, 'opened_ms': int(time.time() * 1000), 'error': no_slot,
                          'closed_ms': int(time.time() * 1000), 'close_reason': 'NO_SLOT'})
            return
        balance = min(await self._balance(), cfg.account_usd)
        # Size from the exchange-side quote and the actual exchange stop distance; the Binance plan's entry can
        # understate the risk by the spread (WLD 2026-10-02: -1.45R).  Once filled, the persisted risk_usd below is
        # recomputed from the confirmed fill-to-stop distance so the stop is exactly -1R of the recorded trade risk.
        stop_dist = abs(fill_est - lv['sl'])
        if balance <= 0 or stop_dist <= 0:
            return
        risk_usd = balance * cfg.risk_pct / 100
        # Keep sizing aligned with the normalized risk unit recorded by geometry.
        risk_usd /= float(s.levels.get('risk_units') or 1.0)
        # eng-91: the round trip's costs (fees + slippage by the coin's liquidity) inside the sized distance - sized on the
        # bare stop distance a stop-out cost -1.2..-1.5R (live HBAR, ACE, TIA)
        from strategies.geometry import cost_of
        fee = cost_of(fill_est, (s.sig or {}).get('volume_24h'), s.symbol)
        no_stop = bool((getattr(s, 'plan', None) or {}).get('no_stop'))
        # Connors now carries a declared catastrophe stop like every other protected card.  Keep the no-stop branch
        # only for legacy/restored contracts that explicitly opt into it.
        leverage = 1 if no_stop else cfg.max_leverage
        if not no_stop and fill_est:
            # eng-167 (trade-geometry review, section 11): the stop must come before a liquidation. BingX's estimate of
            # an isolated position's liquidation is entry x (1 -+ 1 / leverage): the leverage is cut until that lies
            # beyond the stop with a 20% margin (a Turtle 2N stop of 10-46% at 5x would have been liquidated first)
            frac = abs(fill_est - lv['sl']) / fill_est
            while leverage > 1 and 1.0 / leverage <= 1.2 * frac:
                leverage -= 1
        qty = min(risk_usd / (stop_dist + fee), balance * leverage / lv['entry'], cfg.max_notional_usd / lv['entry'])
        qty = float(ex.amount_to_precision(symbol, qty))
        min_qty = ((ex.markets[symbol].get('limits') or {}).get('amount') or {}).get('min') or 0
        if qty <= 0 or qty < min_qty:
            logger.info(f"Demo: {symbol} size {qty} below the minimum {min_qty}")
            return
        try:
            await self._demo_set_leverage(ex, leverage, symbol, {'side': 'BOTH'})   # one-way mode: BingX needs the side
        except Exception as e:
            errors.report('executor._open', e, f"Demo leverage {symbol}")
        side, exit_side = ('buy', 'sell') if d > 0 else ('sell', 'buy')
        import ccxt
        import uuid
        # audit N03: a client order id, so a request whose reply was lost can be found; a timeout is an UNKNOWN outcome
        # (the exchange may have filled it), never 'not filled'
        cid = f"pb{uuid.uuid4().hex[:24]}"
        self._set_inflight(card_id, 'ORDER_SENT', client_order_id=cid, exchange_symbol=symbol)
        try:
            try:
                order = await self._demo_create_order(ex, symbol, 'market', side, qty, None, {'clientOrderId': cid})
            except (ccxt.NetworkError, ccxt.ExchangeNotAvailable, asyncio.TimeoutError):
                raise
            except Exception as e:
                # BingX caps the position per coin (1000 USDT on small caps, live HUMA 2026-10-01) and names the cap
                # in the error: retry once at 90% of it
                import re
                m = re.search(r'position limit of ([0-9.]+) USDT', str(e))
                if not m:
                    raise
                qty = float(ex.amount_to_precision(symbol, 0.9 * float(m.group(1)) / lv['entry']))
                if qty <= 0 or qty < min_qty:
                    raise
                cid = f"pb{uuid.uuid4().hex[:24]}"
                self._set_inflight(card_id, 'ORDER_SENT', client_order_id=cid, exchange_symbol=symbol)
                order = await self._demo_create_order(ex, symbol, 'market', side, qty, None, {'clientOrderId': cid})
        except (ccxt.NetworkError, ccxt.ExchangeNotAvailable) as e:
            order = await self._resolve_unknown_entry(symbol, d, cid, e)
            if order is None:
                raise
        fill = _positive(order.get('average'))
        filled = _positive(order.get('filled'))
        if (fill is None or filled is None) and order.get('id'):
            # the create reply may carry no average / filled: the order's own state, never the plan's price
            try:
                o = await self._call('fetch_order', order['id'], symbol)
                fill = fill or _positive(o.get('average'))
                filled = filled or _positive(o.get('filled'))
            except Exception as e:
                errors.report('executor._open', e, f"Demo fill price {symbol}")
        # audit N04: one position per coin (one-way mode, coin checked free above), so the exchange's position IS this
        # entry - its size and average price are confirmed data where the order reply was not
        pos_qty, pos_px = await self._position_of(symbol, d)
        if pos_qty:
            filled = pos_qty
            fill = fill or pos_px
        confirmed = _positive(fill) is not None and _positive(filled) is not None
        if not confirmed:
            # Never substitute the decision quote or requested size.  A missing read is either a terminal no-fill or
            # an unknown outcome; both paths must avoid a synthetic trade row.
            status = str(order.get('status') or '').lower()
            if status in {'canceled', 'cancelled', 'rejected', 'expired', 'closed'} and not _positive(filled):
                raise EntryNotFilled(f"entry order {order.get('id') or cid} ended {status} without a confirmed fill")
            raise EntryUnknown(f"entry order {order.get('id') or cid} on {symbol}: fill not confirmed")
        fill = float(fill)
        # the exits use what was FILLED: a stop for the ordered size failed on a partial fill (live INJ 2026-10-03:
        # 'order size must be less than the available amount of 529', the position sat without a stop)
        qty = float(filled)
        geometry_reason, actual_risk, actual_fee = self._actual_fill_geometry(
            getattr(s, 'plan', None) or {}, lv, fill, qty, d, (s.sig or {}).get('volume_24h'), s.symbol)
        if geometry_reason:
            logger.warning(f"Demo ENTRY {symbol}: confirmed fill violates card geometry: {geometry_reason}")
        self._set_inflight(card_id, 'FILLED', fill=fill, qty=qty)
        trade = {'card_id': card_id, 'symbol': symbol, 'setup': s.group_key, 'strategy': s.mode, 'direction': d,
                 'opened_ms': int(time.time() * 1000), 'entry_plan': lv['entry'], 'entry_fill': fill, 'qty': qty,
                 'sl': lv['sl'], **{k: (None if (getattr(s, 'plan', None) or {}).get('no_tp') else lv[k])
                                    for k in ('tp1', 'tp2', 'tp3')},     # no_tp: placeholders are no targets
                 # the risk the size was computed from (stop distance + the round trip's costs): R = -1 at the stop
                 'risk_usd': qty * ((actual_risk if actual_risk is not None else abs(fill - lv['sl'])) +
                                    (actual_fee if actual_fee is not None else fee)), 'no_stop': int(no_stop),
                 # eng-167 (section 17.2): entry slippage vs the decision quote (positive = adverse), the time from the
                 # card's entry to the order, the leverage used
                 'slip_bps': (d * (fill - fill_est) / fill_est * 1e4) if fill_est else None,
                 'latency_ms': int(time.time() * 1000 - float(getattr(s, 'entered_at', 0) or 0) * 1000)
                 if getattr(s, 'entered_at', None) else None,
                 'leverage': leverage, 'n_units': 1, 'units': int(self._is_unit_card(s)),
                 'entry_order': str(order.get('id') or '') or None, 'client_order_id': cid,
                 'fill_confirmed': int(confirmed),
                 'geometry_error': geometry_reason if geometry_reason and not geometry_reason.startswith('low_rr') else None,
                 'risk_gate_reason': 'low_rr' if geometry_reason and geometry_reason.startswith('low_rr') else None,
                 'demo_eligible': int((s.sig or {}).get('demo_eligible',
                                                       int(s.group_key not in CONFIG.executor.demo_off_setups))),
                 'trail': int(bool((getattr(s, 'plan', None) or {}).get('trail_after_tp1'))),
                 'no_tp': int(bool((getattr(s, 'plan', None) or {}).get('no_tp')))}
        # Persist and register the filled entry before placing protection.  A
        # cancellation or process failure during stop placement must leave a
        # recoverable trade row instead of an exchange position with no owner.
        trade['id'] = self._insert(trade)
        trade['unit_qty'], trade['scale'] = qty, scale
        self._set_scale(trade['id'], scale)
        self._set_basis(trade['id'], basis)
        self.open[card_id] = trade
        if geometry_reason:
            await self._close_invalid_fill(trade, geometry_reason)
            return
        try:
            self._set_inflight(card_id, 'STOP_PENDING')
            stop_order = None
            desired_stop = None
            if not no_stop:
                desired_stop = lv['sl']
                stop_order = await self._place_stop(symbol, d, qty, desired_stop)
            elif lv.get('sl'):
                # Legacy no-stop cards are still protected, but the stop distance is the explicit contract distance
                # carried in ``lv['sl']``.  Do not silently turn a one-unit R into a hard-coded 3R loss.  New Connors
                # cards set no_stop=False and place their declared 2 daily-ATR catastrophe stop through the normal path.
                distance = abs(float(fill) - float(lv['sl'])) if lv.get('sl') else None
                far = fill - d * distance if distance else None
                if far and far > 0:
                    desired_stop = far
                    stop_order = await self._place_stop(symbol, d, qty, desired_stop)
            if stop_order is not None:
                self._record_stop(trade, stop_order, desired_stop)
        except Exception as e:
            # never an unprotected position: recorded and closed at market
            logger.warning(f"Demo ENTRY {symbol}: stop not placed ({e!r}): closed at market")
            self.alert(f"⛔ Демо {symbol}: стоп не поставлен ({str(e)[:120]}), позиция закрыта рынком")
            await self._close(trade, 'NO_STOP', None)
            return
        plan = getattr(s, 'plan', None) or {}
        # The entry row and in-memory ownership already exist; only exchange
        # targets remain to be installed.
        trade['protection_state'] = 'PROTECTED' if not no_stop else 'NO_STOP_ALLOWED'
        with self._db() as c:
            c.execute("UPDATE demo_trades SET protection_state = ? WHERE id = ?",
                      (trade['protection_state'], trade['id']))
        self._set_inflight(card_id, 'PROTECTED', trade_id=trade['id'])
        await self._place_tps(trade, self.exit_parts(ex, trade, qty, bool(plan.get('trail_after_tp1')),
                                                     bool(plan.get('no_tp'))), min_qty)
        logger.info(f"Demo ENTRY {symbol} {s.group_key} {'long' if d > 0 else 'short'} {qty} @ {fill:.6g}, "
                    f"SL {lv['sl']:.6g}, risk ${trade['risk_usd']:.2f}")

    # ------------------------------------------------------------------ resting limit entries (eng-46)

    @staticmethod
    def wait_key(s) -> str:
        return f"{s.symbol}|{s.group_key}|c{int(s.created)}"

    @staticmethod
    def is_limit_plan(s) -> bool:
        """
        Plans whose source enters with a resting limit at a price known in advance (trigger 'touch'). eng-58: ICT's
        limits (sweep CE, continuation OTE) rest only inside the London / New York kill zones - outside them the card
        would veto the fill ('killzone'), so the limit is cancelled there (the setup lives within its session).
        """
        if CONFIG.executor.touch_confirm_close and not (bool(s.plan) and s.plan.get('prizrak_first_touch')):
            return False                 # eng-105: touch plans enter at a confirming close (market), no resting limit
        if not (bool(s.plan) and s.plan.get('trigger') == 'touch'):
            return False
        from signal_book import ict_gated
        if ict_gated(s.mode, s.group_key):
            from core.position_rules import in_session
            return in_session(int(time.time() * 1000), tuple(CONFIG.strategies.smt_session))
        return True

    async def sync_limits(self, cards) -> None:
        """
        Every waiting touch card gets a limit order on BingX at its entry line (carried over by the current price
        ratio); a card that ended without an entry gets it cancelled. A zone Binance touched but BingX did not is then
        simply not filled - the trade is the venue's, not Binance's.
        """
        if not self.enabled:
            return
        alive = set()
        async with self._lock:
            for s in cards:
                key = self.wait_key(s)
                alive.add(key)
                if key in self.pending:
                    continue
                try:
                    await self._place_limit(key, s)
                except Exception as e:
                    logger.warning(f"Demo limit {s.symbol} {s.group_key}: {e!r}")
                    self.pending[key] = {'skip': True, 'reason': repr(e)[:200]}
            for key in [k for k, p in self.pending.items() if k not in alive and not p.get('entered')]:
                await self._cancel_limit(key, 'the card ended without an entry')

    def _save_pending(self) -> None:
        try:
            atomic_write(self.pending_path, json.dumps(self.pending, allow_nan=False).encode('utf-8'))
        except (OSError, TypeError, ValueError) as e:
            errors.report('executor._save_pending', e, "Demo pending state")

    async def _place_limit(self, key: str, s) -> None:
        from core.strategy_engine import StrategyEngine
        d, plan = s.direction, s.plan
        if self.risk_limit() is not None:
            return                                   # eng-58: the day's risk rules - no new resting limit (retried later)
        if (s.sig or {}).get('demo_eligible', int(s.group_key not in CONFIG.executor.demo_off_setups)) != 1:
            self.pending[key] = {'skip': True, 'reason': f"setup off on demo: {s.group_key}"}
            return
        if self.cluster_hit(d) is not None:
            return                                   # owner 2026-10-18: one entry per direction per window (retried later)
        coin = _coin(s.symbol)
        if coin in self._unknown_coins:
            return                                   # audit C02: an entry on the coin of unknown outcome (retried later)
        if any(_coin(t['symbol']) == coin for t in self.open.values()) or \
                any(_coin(p.get('symbol', '')) == coin for p in self.pending.values() if not p.get('skip')) or \
                any(p.get('coin') == coin for p in getattr(self, '_inflight', {}).values()):
            # BingX nets a coin's orders into one position: one trade or resting limit per coin
            self.pending[key] = {'skip': True, 'reason': 'the coin is held / has a resting limit'}
            return
        same = sum(1 for p in self.pending.values() if not p.get('skip') and p.get('direction') == d) + \
            sum(1 for t in self.open.values() if t.get('direction') == d and t.get('strategy') != 'breakout')
        if 0 < CONFIG.strategies.crowd_max <= same:
            # eng-51: open trades + resting limits in one direction are one correlated bet - at most crowd_max (not
            # marked: the card gets its limit once a slot frees)
            return
        line = plan['zone_hi'] if d > 0 else plan['zone_lo']
        levels = StrategyEngine.evaluate_signal(plan, line, None, d)
        if not levels or levels.get('low_rr'):
            self.pending[key] = {'skip': True, 'reason': 'no plan / low R:R at the line'}
            return
        binance_now = float(s.last_price or line)
        symbol, scale = await self._market_of(s.symbol, binance_now)
        if symbol is None:
            self.pending[key] = {'skip': True, 'reason': str(scale)}
            return
        quote = getattr(self, '_quote', None) or {}
        ratio = float(quote.get('last') or binance_now * scale) / binance_now
        # Targetless contracts (Turtle / trailing / custom manager) still use the same limit path.  Preserve NULL
        # targets instead of multiplying them by the venue scale and turning a valid exit manager into a TypeError.
        lv = {k: (levels.get(k) * ratio if levels.get(k) is not None else None)
              for k in ('entry', 'sl', 'tp1', 'tp2', 'tp3')}
        # Preserve the diagnostic fields needed by the post-fill gate; prices
        # are translated to BingX while the contract metadata stays intact.
        lv['rr_tp1'], lv['rr_reason'] = levels.get('rr_tp1'), levels.get('rr_reason')
        cfg = CONFIG.executor
        if basis_reject(ratio / scale - 1):
            # eng-169e: the resting limit of a coin whose BingX price is off the market is not placed either
            self.pending[key] = {'skip': True, 'reason': basis_reject(ratio / scale - 1)}
            return
        from strategies.base import geometry_error
        geometry_code = geometry_error(lv, d, lv['entry'])
        if geometry_code is not None:
            self.pending[key] = {'skip': True, 'reason': f'geometry_error: {geometry_code}',
                                 'geometry_error': geometry_code, 'card_id': key}
            return
        pre_reason, _, _ = self._actual_fill_geometry(
            plan, lv, lv['entry'], 1.0, d, (s.sig or {}).get('volume_24h'), s.symbol)
        if pre_reason is not None:
            self.pending[key] = {'skip': True, 'reason': f'pre_trade_gate: {pre_reason}',
                                 'risk_gate_reason': 'low_rr' if pre_reason.startswith('low_rr') else pre_reason,
                                 'card_id': key}
            return
        ex = await self._exchange()
        balance = min(await self._balance(), cfg.account_usd)
        stop_dist = abs(lv['entry'] - lv['sl'])
        if balance <= 0 or stop_dist <= 0:
            self.pending[key] = {'skip': True, 'reason': 'no balance / stop'}
            return
        risk_usd = balance * cfg.risk_pct / 100 / float(levels.get('risk_units') or 1.0)
        from strategies.geometry import cost_of
        fee = cost_of(lv['entry'], (s.sig or {}).get('volume_24h'), s.symbol)         # eng-91: costs inside the sized distance
        qty = min(risk_usd / (stop_dist + fee), balance * cfg.max_leverage / lv['entry'], cfg.max_notional_usd / lv['entry'])
        qty = float(ex.amount_to_precision(symbol, qty))
        min_qty = ((ex.markets[symbol].get('limits') or {}).get('amount') or {}).get('min') or 0
        if qty <= 0 or qty < min_qty:
            self.pending[key] = {'skip': True, 'reason': f'size {qty} below the minimum'}
            return
        try:
            await self._demo_set_leverage(ex, cfg.max_leverage, symbol, {'side': 'BOTH'})   # one-way mode: BingX needs the side
        except Exception as e:
            errors.report('executor._place_limit', e, f"Demo leverage {symbol}")
        price = float(ex.price_to_precision(symbol, lv['entry']))
        order = await self._demo_create_order(ex, symbol, 'limit', 'buy' if d > 0 else 'sell', qty, price)
        self.pending[key] = {'order_id': order['id'], 'client_order_id': (order.get('clientOrderId') or
                                                                          (order.get('info') or {}).get('clientOrderId')),
                             'card_id': key, 'symbol': symbol, 'qty': qty, 'lv': lv, 'scale': ratio, 'fee': fee,
                             'basis': ratio / scale - 1, 'setup': s.group_key, 'strategy': s.mode, 'direction': d,
                             'placed_ms': int(time.time() * 1000), 'risk_usd': qty * stop_dist,
                             'trail': bool(plan.get('trail_after_tp1')), 'no_tp': bool(plan.get('no_tp')),
                             'volume_24h': (s.sig or {}).get('volume_24h'),
                             'demo_eligible': int((s.sig or {}).get('demo_eligible',
                                                                   int(s.group_key not in CONFIG.executor.demo_off_setups))),
                             'geometry_error': None, 'risk_gate_reason': None,
                             'geometry_plan': {k: plan.get(k) for k in
                                               ('symbol', 'strategy', 'tf', 'min_rr', 'min_rr_on_tp1',
                                                'allow_no_targets', 'exit_manager', 'max_loss_pct', 'exit')}}
        self._save_pending()
        logger.info(f"Demo LIMIT {symbol} {s.group_key} {'buy' if d > 0 else 'sell'} {qty} @ {price:.6g} "
                    f"(Binance line {line:.6g}, basis {ratio / scale - 1:+.3%}), SL {lv['sl']:.6g}")

    async def _cancel_limit(self, key: str, why: str, record: bool = False) -> None:
        p = self.pending.get(key)
        if not p or p.get('skip'):
            self.pending.pop(key, None)
            return
        ex = await self._exchange()
        try:
            await self._demo_cancel_order(ex, p['order_id'], p['symbol'])
        except Exception as e:
            errors.report('executor._cancel_limit', e, f"Demo cancel limit {p['symbol']}")
        # the cancel may fail or come after a fill (live ARB / CAP 2026-10-02: 'cancelled' limits filled and sat
        # without a stop): the order's final state decides
        try:
            o = await ex.fetch_order(p['order_id'], p['symbol'])
        except Exception as e:
            logger.warning(f"Demo limit {p['symbol']}: state unknown after the cancel ({e!r}), retried in 10s")
            return
        if o.get('status') not in ('canceled', 'cancelled', 'closed', 'expired', 'rejected'):
            logger.warning(f"Demo limit {p['symbol']}: still {o.get('status')} after the cancel, retried in 10s")
            return
        filled = _finite(o.get('filled'))
        if filled is None or filled < 0:
            logger.warning(f"Demo limit {p['symbol']}: unconfirmed fill after the cancel, state kept")
            return
        self.pending.pop(key, None)
        self._save_pending()
        if filled > 0:
            actual = await self._confirmed_order_fill(o, p)
            if actual is None:
                logger.warning(f"Demo limit {p['symbol']}: fill quantity/average unreadable after cancel, state kept")
                return
            fill, filled = actual
            trade = self._limit_trade(key, p, fill, filled)
            if trade is None:
                return
            logger.warning(f"Demo limit {p['symbol']} {p['setup']} was filled ({filled}) though its card ended "
                           f"({why}): closed at market")
            self.alert(f"⚠️ Демо {p['symbol']}: лимитка исполнилась после конца карточки ({why}), закрыта рынком")
            geometry_reason, actual_risk, actual_fee = self._actual_fill_geometry(
                p.get('geometry_plan') or {}, p['lv'], fill, filled, p['direction'], p.get('volume_24h'), p['symbol'])
            if actual_risk is not None:
                trade['risk_usd'] = filled * (actual_risk + (actual_fee or 0.0))
                with self._db() as c:
                    c.execute("UPDATE demo_trades SET risk_usd = ? WHERE id = ?", (trade['risk_usd'], trade['id']))
            if geometry_reason:
                await self._close_invalid_fill(trade, geometry_reason)
            else:
                await self._close(trade, 'LATE_FILL', None)
            return
        logger.info(f"Demo: limit {p['symbol']} {p['setup']} cancelled: {why}")
        if record:
            self._insert({'card_id': p.get('card_id') or key, 'symbol': p['symbol'], 'setup': p['setup'],
                          'strategy': p['strategy'], 'direction': p['direction'], 'opened_ms': p['placed_ms'],
                          'entry_plan': p['lv']['entry'], 'error': why, 'closed_ms': int(time.time() * 1000),
                          'close_reason': 'NOT_FILLED'})

    async def check_limits(self) -> None:
        """A filled limit becomes a trade (stop + take-profits placed); one the card entered on Binance but BingX did
        not fill within limit_wait_min is cancelled and recorded NOT_FILLED."""
        ex = await self._exchange()
        now = time.time() * 1000
        terminal = {'canceled', 'cancelled', 'closed', 'expired', 'rejected'}
        for key, p in list(self.pending.items()):
            if p.get('skip'):
                continue
            try:
                o = await ex.fetch_order(p['order_id'], p['symbol'])
            except Exception as e:
                errors.report('executor.check_limits', e, f"Demo limit status {p['symbol']}")
                continue
            filled = _finite(o.get('filled'))
            if filled is None or filled < 0:
                logger.warning(f"Demo limit {p['symbol']}: unconfirmed fill {o.get('filled')!r}, state kept")
                continue
            if filled > 0 and o.get('status') not in terminal:
                # eng-85: a partly filled limit sat without a stop until limit_wait_min: the rest is cancelled and the
                # filled part becomes the trade (its stop / targets for the filled size)
                try:
                    await self._demo_cancel_order(ex, p['order_id'], p['symbol'])
                except Exception as e:
                    errors.report('executor.check_limits', e, f"Demo cancel partial limit {p['symbol']}")
                try:
                    o = await ex.fetch_order(p['order_id'], p['symbol'])
                except Exception as e:
                    errors.report('executor.check_limits', e, f"Demo partial limit status {p['symbol']}")
                    continue
                if o.get('status') not in terminal:
                    continue
                filled = _finite(o.get('filled'))
                if filled is None or filled < 0:
                    logger.warning(f"Demo limit {p['symbol']}: unconfirmed final fill, state kept")
                    continue
            if o.get('status') in terminal:
                if filled > 0:
                    actual = await self._confirmed_order_fill(o, p)
                    if actual is None:
                        logger.warning(f"Demo limit {p['symbol']}: filled order has no confirmed average/size, state kept")
                        continue
                    await self._limit_filled(key, p, *actual)
                else:
                    # Keep the card marked skipped so sync_limits cannot place the same entry again.
                    self.pending[key] = {'skip': True, 'reason': f"limit {o['status']} without a fill"}
                    self._save_pending()
            elif p.get('entered') and now - p['entered_ms'] > CONFIG.executor.limit_wait_min * 60_000:
                await self._cancel_limit(key, f"Binance touched the line, BingX did not fill within "
                                              f"{CONFIG.executor.limit_wait_min} min", record=True)

    async def _confirmed_order_fill(self, order: Dict, p: Dict) -> Optional[tuple]:
        """Return an exchange-derived ``(average, amount)``; never use the requested limit as a fill price."""
        avg, filled = _positive(order.get('average')), _positive(order.get('filled'))
        if avg is not None and filled is not None:
            return avg, filled
        oid, symbol = str(order.get('id') or p.get('order_id') or ''), p['symbol']
        if oid:
            try:
                trades = await self._call('fetch_my_trades', symbol,
                                          since=int(p.get('placed_ms') or time.time() * 1000) - 5_000)
                rows = [t for t in (trades or []) if str(t.get('order') or (t.get('info') or {}).get('orderId') or '') == oid]
                amounts = [_positive(t.get('amount')) for t in rows]
                prices = [_positive(t.get('price')) for t in rows]
                if rows and all(v is not None for v in amounts + prices) and sum(amounts) > 0:
                    amount = sum(amounts)
                    return sum(a * px for a, px in zip(amounts, prices)) / amount, amount
            except Exception as e:
                errors.report('executor._confirmed_order_fill', e, f"Demo limit fills {symbol}")
        # A one-way account has one position per coin.  This is only a fallback after the order itself reports a
        # positive fill, so a requested price cannot be mistaken for a trade when both order and position are empty.
        if _positive(order.get('filled')):
            try:
                qty, px = await self._position_of(symbol, p['direction'], strict=True)
                if _positive(qty) and _positive(px):
                    return float(px), float(qty)
            except Exception as e:
                errors.report('executor._confirmed_order_fill', e, f"Demo limit position {symbol}")
        return None

    def _limit_trade(self, key: str, p: Dict, fill: float, qty: float) -> Optional[Dict]:
        """The demo row of a filled limit, written before its exits are placed (a failure there still leaves it)."""
        # A crash can leave both the committed trade and its old pending JSON entry.
        # Callers verify the exchange order is terminal before reaching this point.
        order_id = str(p.get('order_id') or '') or None
        if order_id is not None:
            with self._db() as c:
                c.row_factory = sqlite3.Row
                recorded = c.execute("SELECT * FROM demo_trades WHERE symbol = ? AND entry_order = ? ORDER BY id DESC LIMIT 1",
                                     (p['symbol'], order_id)).fetchone()
            if recorded is not None:
                logger.warning(f"Demo limit {p['symbol']}: entry order {order_id} already recorded")
                if recorded['closed_ms'] is not None:
                    return None
                trade = self.open.get(recorded['card_id'])
                if trade is None:
                    trade = dict(recorded)
                    if trade.get('close_pending_reason') is not None:
                        trade['close_pending'] = [trade['close_pending_reason'], trade['close_pending_r']]
                    self.open[trade['card_id']] = trade
                trade['_limit_recorded'] = True
                return trade
        lv = p['lv']
        trade = {'card_id': p.get('card_id') or key, 'symbol': p['symbol'], 'setup': p['setup'],
                 'strategy': p['strategy'], 'direction': p['direction'], 'opened_ms': int(time.time() * 1000),
                 'entry_plan': lv['entry'], 'entry_fill': fill, 'qty': qty, 'sl': lv['sl'], 'tp1': lv.get('tp1'),
                 'tp2': lv.get('tp2'), 'tp3': lv.get('tp3'),
                 'risk_usd': qty * (abs(fill - lv['sl']) + float(p.get('fee') or 0)),
                 'entry_order': str(p.get('order_id') or '') or None,
                 'client_order_id': p.get('client_order_id'), 'from_limit': 1,
                 'trail': int(bool(p.get('trail'))), 'no_tp': int(bool(p.get('no_tp'))), 'fill_confirmed': 1,
                 'demo_eligible': int(p.get('demo_eligible', 1)),
                 'geometry_error': None, 'risk_gate_reason': None}
        trade['id'] = self._insert(trade)
        trade['unit_qty'], trade['scale'] = qty, p['scale']
        self._set_scale(trade['id'], p['scale'])
        trade['from_limit'] = True
        self._set_basis(trade['id'], p['basis'])
        return trade

    async def _limit_filled(self, key: str, p: Dict, fill: float, qty: float) -> None:
        ex = await self._exchange()
        symbol, d, lv = p['symbol'], p['direction'], p['lv']
        trade = self._limit_trade(key, p, fill, qty)
        if trade is None or trade.get('_limit_recorded'):
            if trade is not None:
                if trade.get('close_pending'):
                    await self._close(trade, *trade['close_pending'])
                elif not any(self._is_stop(o) for o in await ex.fetch_open_orders(symbol)):
                    await self._restore_stop(trade)
            self.pending[key] = {'skip': True, 'reason': 'entry order already recorded in demo_trades'}
            self._save_pending()
            return
        self.pending.pop(key, None)
        self._save_pending()
        geometry_reason, actual_risk, actual_fee = self._actual_fill_geometry(
            p.get('geometry_plan') or {}, lv, fill, qty, d, p.get('volume_24h'), symbol)
        if actual_risk is not None:
            trade['risk_usd'] = qty * (actual_risk + (actual_fee or 0.0))
            with self._db() as c:
                c.execute("UPDATE demo_trades SET risk_usd = ? WHERE id = ?", (trade['risk_usd'], trade['id']))
        if geometry_reason:
            logger.warning(f"Demo LIMIT FILLED {symbol}: confirmed fill violates card geometry: {geometry_reason}")
            await self._close_invalid_fill(trade, geometry_reason)
            return
        try:
            stop_order = await self._place_stop(symbol, d, qty, lv['sl'])
            self._record_stop(trade, stop_order, lv['sl'])
        except Exception as e:
            # found filled only after price ran through the stop (live CAP 2026-10-02): out at market, never unprotected
            logger.warning(f"Demo LIMIT FILLED {symbol}: stop not placed ({e!r}): closed at market")
            self.alert(f"⛔ Демо {symbol}: стоп после исполнения лимитки не поставлен, закрыта рынком")
            await self._close(trade, 'SL', None)
            return
        self.open[trade['card_id']] = trade
        min_qty = ((ex.markets[symbol].get('limits') or {}).get('amount') or {}).get('min') or 0
        await self._place_tps(trade, self.exit_parts(ex, trade, qty, bool(p.get('trail')), bool(p.get('no_tp'))), min_qty)
        logger.info(f"Demo LIMIT FILLED {symbol} {p['setup']} {qty} @ {fill:.6g}, SL {lv['sl']:.6g}")

    def _save_unknown(self) -> None:
        try:
            atomic_write(self.unknown_path, json.dumps(self._unknown_coins, allow_nan=False).encode('utf-8'))
        except (OSError, TypeError, ValueError) as e:
            errors.report('executor._save_unknown', e, "Demo unknown-entry state")

    async def _release_unknown(self, ex, positions: List[Dict]) -> None:
        """audit T03: a coin held for an entry of unknown outcome is released only once the outcome is resolved - no
        position and no open order of that coin on BingX, read after the minimum hold (a late fill / a resting order can
        still land). The hold was a 900 s timer: a new entry went in without ever confirming the old one."""
        due = [c for c, ts in self._unknown_coins.items() if time.time() - ts >= UNKNOWN_HOLD_SEC]
        if not due:
            return
        try:
            orders = await ex.fetch_open_orders()
        except Exception as e:
            errors.report('executor._release_unknown', e, "Demo open orders (unknown-entry release)")
            return                                           # unreadable: the hold stays
        held = {_coin(p['symbol']) for p in positions if float(p.get('contracts') or 0)} | \
            {_coin(o.get('symbol') or '') for o in orders}
        released = [c for c in due if c not in held]
        for c in released:
            self._unknown_coins.pop(c, None)
            for card_id, item in list(getattr(self, '_inflight', {}).items()):
                if item.get('coin') == c and item.get('phase') == 'UNKNOWN':
                    self._inflight.pop(card_id, None)
            logger.info(f"Demo: {c} released - the unknown entry left no position and no order")
        if released:
            self._save_unknown()

    async def _restore_db_ownership(self, positions: List[Dict]) -> None:
        """Rebind exchange positions to an open ledger row after a runtime restart.

        The in-memory card book is intentionally ephemeral.  A single active
        row for the same venue symbol and direction is enough to recover the
        owner; ambiguous rows are left for the normal untracked guard instead
        of being guessed.  ``card_id`` and ``client_order_id`` remain on the
        restored row for later reconciliation.
        """
        slots = {(str(p.get('symbol') or ''), 1 if p.get('side') == 'long' else -1)
                 for p in positions if _positive(p.get('contracts'))}
        if not slots:
            return
        with self._db() as c:
            c.row_factory = sqlite3.Row
            rows = c.execute(
                "SELECT * FROM demo_trades WHERE closed_ms IS NULL AND COALESCE(quarantined, 0) = 0 "
                "AND entry_fill IS NOT NULL ORDER BY opened_ms"
            ).fetchall()
        candidates = {}
        for row in rows:
            trade = dict(row)
            key = (str(trade.get('symbol') or ''), int(trade.get('direction') or 0))
            if key in slots:
                candidates.setdefault(key, []).append(trade)
        async with self._lock:
            for key, trades in candidates.items():
                if len(trades) != 1:
                    continue
                trade = trades[0]
                card_id = trade.get('card_id') or f"{trade['symbol']}|{trade.get('setup') or 'RESTORED'}|c{trade['id']}"
                trade['card_id'] = card_id
                if trade.get('close_pending_reason') is not None:
                    trade['close_pending'] = [trade['close_pending_reason'], trade['close_pending_r']]
                if self._protection_state(trade) == 'INVALID_GEOMETRY':
                    continue
                if card_id not in self.open:
                    self.open[card_id] = trade
                    with self._db() as c:
                        c.execute("UPDATE demo_trades SET card_id = ?, protection_state = ? WHERE id = ?",
                                  (card_id, self._protection_state(trade), trade['id']))
                    logger.warning("Demo: restored exchange ownership for %s from ledger row %s", key[0], trade['id'])
                    self.alert(f"⚠️ Демо {key[0]}: позиция восстановлена из ledger, card_id={card_id}")

    async def close_untracked(self) -> None:
        """Close only positions with no recoverable ledger owner.

        A missing in-memory card after restart is not proof that the exchange
        position is чужая: active rows are rebound from SQLite first.
        """
        ex = await self._exchange()
        positions = await ex.fetch_positions()
        await self._restore_db_ownership(positions)
        async with self._lock:
            mine = {t['symbol'] for t in self.open.values()} | {p.get('symbol') for p in self.pending.values()
                                                                 if not p.get('skip')}
            mine_coins = {_coin(symbol) for symbol in mine if symbol} | {
                item.get('coin') for item in getattr(self, '_inflight', {}).values() if item.get('coin')
            }
        await self._release_unknown(ex, positions)
        for pos in positions:
            qty = float(pos.get('contracts') or 0)
            if not qty or pos['symbol'] in mine or _coin(pos.get('symbol', '')) in mine_coins:
                continue
            last = self._finalized.get(pos['symbol'])
            if (last and time.time() - last[1] < 900 and last[0].get('id')
                    and (1 if pos.get('side') == 'long' else -1) == last[0].get('direction')
                    and qty <= float(last[0].get('qty') or 0) * 1.001):
                # eng-132: finalized minutes ago yet the position is on BingX: the flat read was wrong. Back to tracking
                # (same side, not more than the trade held); dumping it at market wrote EXCHANGE + UNTRACKED for one
                # trade. The finalize cancelled its stop and take-profits: both are put back below
                trade = last[0]
                await asyncio.sleep(5)                   # a cached position snapshot lives a few seconds: read again
                if await self._position_qty(pos['symbol']) <= 0:
                    continue
                with self._db() as c:
                    c.execute("UPDATE demo_trades SET closed_ms = NULL, close_reason = NULL, exit_avg = NULL, "
                              "fees_usd = NULL, pnl_usd = NULL, r = NULL, journal_r = NULL, error = NULL WHERE id = ?",
                              (trade['id'],))
                self.open[trade['card_id']] = trade
                self._finalized.pop(pos['symbol'], None)
                logger.warning(f"Demo: {pos['symbol']} was finalized {time.time() - last[1]:.0f}s ago but BingX still "
                               f"holds {qty}: back in tracking")
                self.alert(f"⚠️ Демо {pos['symbol']}: позиция жива после закрытия в базе, возвращена в отслеживание")
                try:
                    await self._restore_stop(trade)
                    min_qty = ((ex.markets[trade['symbol']].get('limits') or {}).get('amount') or {}).get('min') or 0
                    await self._place_tps(trade, self.exit_parts(ex, trade, qty, bool(trade.get('trail')),
                                                                 bool(trade.get('no_tp'))), min_qty,
                                          on_exchange=0 if trade.get('virt') else 1)
                except Exception as e:
                    errors.report('executor.close_untracked', e, f"Demo re-protect {trade['symbol']}")
                continue
            d = 1 if pos.get('side') == 'long' else -1
            entry = float(pos.get('entryPrice') or 0)
            trade = {'card_id': f"{pos['symbol']}|UNTRACKED|{int(time.time())}", 'symbol': pos['symbol'],
                     'setup': 'UNTRACKED', 'strategy': None, 'direction': d,
                     'opened_ms': int(time.time() * 1000),        # only the closing fill counts (older fills of the coin are other trades)
                     'entry_plan': entry, 'entry_fill': entry, 'qty': qty,
                     'error': 'a BingX position had no recoverable ledger owner after restart reconciliation; closed at market'}
            trade['id'] = self._insert(trade)
            logger.warning(f"Demo: untracked BingX position {pos['symbol']} {pos.get('side')} {qty}: closed at market")
            self.alert(f"⚠️ Демо: чужая позиция {pos['symbol']} {pos.get('side')} {qty} без карточки, закрыта рынком")
            await self._close(trade, 'UNTRACKED', None)

    async def _restore_stop(self, trade: Dict) -> None:
        if trade.get('no_stop') or trade.get('strategy') == 'connors' or not trade.get('sl'):
            return                                   # eng-127: a system without a stop (Connors) - nothing to restore
        if self._protection_state(trade) != 'PROTECTED':
            logger.error("Demo %s: refusing to restore invalid stop geometry", trade.get('symbol'))
            self.alert(f"⛔ Демо {trade.get('symbol')}: invalid stop geometry, automatic re-protection refused")
            return
        symbol, d, sl = trade['symbol'], trade['direction'], float(trade['sl'])
        left = await self._position_qty(symbol)
        if left <= 0:
            return                                   # flat: the reconcile pass finalizes it
        ex = await self._exchange()
        t = await ex.fetch_ticker(symbol)
        last = float(t.get('last') or 0)
        if last and d * (last - sl) <= 0:
            logger.warning(f"Demo {symbol}: no stop on BingX and the price {last:.6g} is beyond it ({sl:.6g}): closed")
            self.alert(f"⛔ Демо {symbol}: стопа на бирже не было, цена уже за стопом, закрыта рынком")
            await self._close(trade, 'SL', None)
            return
        stop_order = await self._place_stop(symbol, d, left, sl)
        self._record_stop(trade, stop_order, sl)
        logger.warning(f"Demo {symbol}: the position {left} had no stop on BingX: re-placed at {sl:.6g}")
        self.alert(f"⚠️ Демо {symbol}: у позиции не было стопа на бирже, поставлен заново ({sl:.6g})")

    async def _dedupe_stops(self) -> None:
        """eng-98: one stop per open trade on BingX. Before eng-85 a failed / repeated restop could leave an older stop
        resting beside the live one (live HYPE 14.10: 12 @ 91.47 beside 24 @ 89.72) - it would later cut a new position
        of the coin. The stop nearest the trade's own stop stays, the others are cancelled.
        The guard the other way: an open position with NO stop (a cancel that went through while its replacement
        failed, a close that failed after the take-profits went) gets its stop back at the trade's level, or is closed
        at market when the price is already beyond it."""
        ex = await self._exchange()
        for trade in list(self.open.values()):
            stops = [o for o in await ex.fetch_open_orders(trade['symbol']) if self._is_stop(o)]
            if not stops:
                await self._restore_stop(trade)
                continue
            # A position can have a valid venue stop while the ledger lost its
            # identity (the historical limit-fill bug).  Rebind the canonical
            # stop even when there is only one order; dedupe must repair the
            # database, not only cancel duplicates.
            ref = float(trade.get('sl') or 0)
            px = lambda o: float((o.get('info') or {}).get('stopPrice') or o.get('stopPrice') or o.get('triggerPrice') or 0)  # noqa: E731
            keep = min(stops, key=lambda o: abs(px(o) - ref)) if ref else max(stops, key=lambda o: o.get('timestamp') or 0)
            self._record_stop(trade, keep, px(keep) or ref, attempt=False)
            # audit B02: a stop that exists is not a stop that covers the position (a grown position kept the old size)
            if not (trade.get('no_stop') or trade.get('strategy') == 'connors' or not trade.get('sl')):
                try:
                    left = await self._position_qty(trade['symbol'])
                except Exception as e:
                    errors.report('executor._dedupe_stops', e, f"Demo position {trade['symbol']}")
                    left = 0.0
                if left > 0 and trade.pop('add_unknown', False) and \
                        abs(left - float(trade.get('qty') or 0)) > 1e-9 * max(1.0, left):
                    # audit V01: the size an add of unknown outcome left, booked once the position reads again
                    logger.warning(f"Demo {trade['symbol']}: position {left} after an unknown add (booked "
                                   f"{trade.get('qty')}): booked as is")
                    trade['qty'] = left
                    with self._db() as c:
                        c.execute("UPDATE demo_trades SET qty = ? WHERE id = ?", (left, trade['id']))
                stays = keep
                # audit V02: the coverage of the stop that STAYS after the dedupe below (two stops of 1 'covered' a
                # position of 2, then one was cancelled)
                covered = float((stays.get('info') or {}).get('origQty') or stays.get('amount') or 0)
                if left > 0 and covered < left * 0.999:
                    logger.warning(f"Demo {trade['symbol']}: stops cover {covered} of the position {left}: re-placed")
                    self.alert(f"⚠️ Демо {trade['symbol']}: стоп покрывал {covered} из {left}, переставлен")
                    try:
                        new = await self._place_stop(trade['symbol'], trade['direction'], left, float(trade['sl']))
                        self._record_stop(trade, new, float(trade['sl']))
                        await self._cancel_orders(trade['symbol'], keep=new.get('id'), stops_only=True)
                    except Exception as e:
                        errors.report('executor._dedupe_stops', e, f"Demo stop re-place {trade['symbol']}")
                    continue
            if len(stops) < 2:
                continue
            for o in stops:
                if o is keep:
                    continue
                try:
                    await self._demo_cancel_order(ex, o['id'], trade['symbol'])
                    logger.warning(f"Demo {trade['symbol']}: extra stop {px(o):.6g} cancelled (kept {px(keep):.6g})")
                except Exception as e:
                    errors.report('executor._dedupe_stops', e, f"Demo extra stop {trade['symbol']}")

    def _left_fraction(self, trade: Dict, k: int) -> float:
        """eng-171: the share of the trade's size that stays open once target k is done (thirds of what is left after
        the partial; half at TP1 for the trailing plans). The quantity is derived from the position itself, so a
        repeated or late call (restart, lost event, an exchange tp0 that fired) never closes more than planned."""
        base = 1 - CONFIG.executor.partial_share if trade.get('virt') == 2 else 1.0
        if trade.get('trail'):
            return base / 2
        return base * (3 - k) / 3

    async def _cancel_targets(self, symbol: str) -> None:
        """Every resting order of the coin except its stops (a virtual exit subsumes the exchange tp0 / TP1)."""
        ex = await self._exchange()
        for o in await ex.fetch_open_orders(symbol):
            if not self._is_stop(o):
                try:
                    await self._demo_cancel_order(ex, o['id'], symbol)
                except Exception as e:
                    errors.report('executor._cancel_targets', e, f"Demo cancel {symbol} {o.get('id')}")

    async def on_target(self, s, k: int) -> None:
        """eng-171: the card reached TP1 / TP2 (Binance prices, signal_book): the virtual take-profits of a trade
        (virt) are market reduceOnly exits down to `_left_fraction`. Idempotent per target (tp_done, in the db)."""
        if not self.enabled or not s.entered_at or k not in (1, 2):
            return
        card_id = f"{s.symbol}|{s.group_key}|{int(s.entered_at)}"
        trade = self.open.get(card_id) or self.open.get(f"{s.symbol}|{s.group_key}|c{int(s.created)}")
        if trade is None or not trade.get('virt') or int(trade.get('tp_done') or 0) >= k or not trade.get('qty'):
            return
        async with self._coin_lock(trade['symbol']):
            if all(t is not trade for t in self.open.values()) or int(trade.get('tp_done') or 0) >= k:
                return
            try:
                ex = await self._exchange()
                symbol, d = trade['symbol'], trade['direction']
                # reviewer: the resting tp0 / TP1 goes FIRST and the position is read after it (a cached snapshot lives a
                # few seconds): otherwise a target that filled on BingX meanwhile is taken a second time
                await self._cancel_targets(symbol)
                await asyncio.sleep(2)
                left = await self._position_qty(symbol)
                if left <= 0:
                    return
                want = float(trade['qty']) * self._left_fraction(trade, k)
                min_qty = ((ex.markets[symbol].get('limits') or {}).get('amount') or {}).get('min') or 0
                # eng-173: a remainder below one lot (the exchange tp0 already filled; 0.03 left with a 0.1 step) is
                # "already at the target" - ccxt raises InvalidOrder on it, and the retry loop cancelled the targets
                # and slept 2 s under the lock on every sync for hours (CAP 47x, ZEC 24x on 28.10)
                import ccxt
                try:
                    excess = float(ex.amount_to_precision(symbol, left - want)) if left > want else 0.0
                except ccxt.InvalidOrder:
                    excess = 0.0
                if excess > 0 and excess >= min_qty:
                    await self._demo_create_order(ex, symbol, 'market', 'sell' if d > 0 else 'buy', excess, None,
                                          {'reduceOnly': True})
                else:
                    excess = 0.0
                trade['tp_done'] = k
                with self._db() as c:
                    c.execute("UPDATE demo_trades SET tp_done = ? WHERE id = ?", (k, trade['id']))
                logger.info(f"Demo TP{k} {symbol}: {excess} closed at market (virtual target), "
                            f"{'rest' if excess else 'already out'} {max(left - excess, 0):.6g}")
            except Exception as e:
                errors.report('executor.on_target', e, f"Demo TP{k} {s.symbol}: retried on the next sync")

    async def sync_targets(self, cards) -> None:
        """eng-171: cards that passed TP1 / TP2 while the bot was down (restart) or whose event was lost: the missed
        virtual exit is made now, not at the next target. No REST call unless a trade really lags."""
        for s in cards:
            if s.entered_at and not s.finished and s.best_target in (1, 2):
                await self.on_target(s, int(s.best_target))

    async def on_restop(self, s) -> None:
        """eng-58: the card trailed its stop (after TP1: the entry, then the EMA20): the remaining position's stop is
        moved on BingX (its TP1 half is already out, so no take-profit is left to re-place)."""
        if not self.enabled or not s.entered_at:
            return
        card_id = f"{s.symbol}|{s.group_key}|{int(s.entered_at)}"
        # eng-84: a trade entered by a resting limit is keyed by the waiting card (c<created>) - it was never restopped
        trade = self.open.get(card_id) or self.open.get(f"{s.symbol}|{s.group_key}|c{int(s.created)}")
        if trade is None or (getattr(s, 'plan', None) or {}).get('no_stop'):
            return
        async with self._coin_lock(trade['symbol']):
            # audit C01: the trade may have been closed while this task waited for the lock
            if all(t is not trade for t in self.open.values()):
                return
            try:
                symbol, d = trade['symbol'], trade['direction']
                left = await self._position_qty(symbol)
                if left <= 0:
                    return
                scale = float(trade.get('scale') or 0.0)
                if not scale and trade.get('entry_plan') and s.levels.get('entry'):
                    scale = float(trade['entry_plan']) / float(s.levels['entry'])
                    trade['scale'] = scale
                scale = scale or 1.0
                new_sl = float(s.levels['sl']) * scale
                # A Prizrak trap is an exchange-fill contract: the BE stop is derived from the actual filled entry,
                # never from the stale/requested plan quote.  This is what prevents a limit crossing the zone from
                # leaving the remainder below real BE on the venue.
                if (getattr(s, 'plan', None) or {}).get('trap_detected') and trade.get('entry_fill'):
                    new_sl = float(trade['entry_fill']) * (1 + d * CONFIG.strategies.be_cost)
                ex = await self._exchange()
                old_stop = trade.get('stop_order_id') or trade.get('stop_id')
                # Prefer an atomic exchange edit when available: placing a second
                # full-size reduce-only stop is rejected by some venues.
                if old_stop and hasattr(ex, 'edit_order'):
                    edited = await ex.edit_order(old_stop, symbol, 'STOP_MARKET',
                                                 'sell' if d > 0 else 'buy', left,
                                                 new_sl,
                                                 {'reduceOnly': True, 'closePosition': True,
                                                  'workingType': 'MARK_PRICE'})
                    trade['sl'] = new_sl
                    self._record_stop(trade, edited or {'id': old_stop, 'stopPrice': new_sl}, new_sl,
                                      attempt=False)
                    with self._db() as c:
                        c.execute("UPDATE demo_trades SET sl = ? WHERE id = ?", (trade['sl'], trade['id']))
                    logger.info(f"Demo RESTOP {symbol}: atomically edited stop {edited.get('id', old_stop)}")
                    return
                # eng-85: the new stop first, then the old stop(s) by id - the cancel-all first left the position naked
                # whenever the new stop failed, and took TP2 / TP3 of the thirds plans with it for good
                new = await self._place_stop(symbol, d, left, new_sl)
                self._record_stop(trade, new, new_sl)
                await self._cancel_orders(symbol, keep=new.get('id'), stops_only=True)
                trade['sl'] = new_sl
                with self._db() as c:     # the stop guard restores THIS stop after a restart
                    c.execute("UPDATE demo_trades SET sl = ? WHERE id = ?", (trade['sl'], trade['id']))
                logger.info(f"Demo RESTOP {symbol}: stop {new_sl:.6g} for {left}")
            except Exception as e:
                # eng-169c (audit: COMP 325, FET 302 - BingX 110412, the new stop already on the wrong side of the
                # price): the old stop stays (placed-first order), but a stop the price already passed is a stop hit -
                # the rest is closed at market as the stop order would have done; any other failure is reported
                # (was a WARNING only: card and exchange disagreed on the stop silently)
                await self._restop_failed(trade, s, e)

    async def _restop_failed(self, trade: Dict, s, e: Exception) -> None:
        symbol, d = trade['symbol'], trade['direction']
        try:
            scale = float(trade.get('scale') or 1.0)
            new_sl = float(s.levels['sl']) * scale
            if (getattr(s, 'plan', None) or {}).get('trap_detected') and trade.get('entry_fill'):
                new_sl = float(trade['entry_fill']) * (1 + d * CONFIG.strategies.be_cost)
            ex = await self._exchange()
            ticker = await ex.fetch_ticker(symbol) or {}
            mark = _positive(ticker.get('markPrice') or (ticker.get('info') or {}).get('markPrice') or (ticker.get('info') or {}).get('mark') or ticker.get('mark'))
            last = _positive(ticker.get('last'))
            price = mark if mark is not None else last
            left = await self._position_qty(symbol)
            if price and left > 0 and d * (price - new_sl) <= 0:
                await self._demo_create_order(ex, symbol, 'market', 'sell' if d > 0 else 'buy', left, None, {'reduceOnly': True})
                logger.info(f"Demo RESTOP {symbol}: price {price} already beyond the new stop {new_sl:.6g}, "
                            f"{left} closed at market")
                return
        except Exception as e2:
            errors.report('executor.on_restop', e2, f"Demo restop {symbol}: market close after a rejected stop")
        errors.report('executor.on_restop', e, f"Demo restop {symbol}: the old stop {trade.get('sl')} stays on BingX")

    async def on_partial(self, s) -> None:
        """eng-155: the card went +partial_r R - partial_share of the position out. A trade opened with its tp0 order
        (exit_parts) has usually given it already (the position is down to the rest: only marked); a trade opened
        before partials were on has none - its take-profits are cancelled, the half closed at market (it may be well
        past +1R by then) and the take-profits re-placed for the rest. The stop is never touched here."""
        cfg = CONFIG.executor
        if not self.enabled or not s.entered_at or not cfg.partial_share:
            return
        card_id = f"{s.symbol}|{s.group_key}|{int(s.entered_at)}"
        trade = self.open.get(card_id) or self.open.get(f"{s.symbol}|{s.group_key}|c{int(s.created)}")
        if trade is None or trade.get('partial_done') or trade.get('units') or not trade.get('qty'):
            return
        async with self._coin_lock(trade['symbol']):
            if all(t is not trade for t in self.open.values()):
                return
            try:
                ex = await self._exchange()
                symbol, d, qty = trade['symbol'], trade['direction'], float(trade['qty'])
                rest_share = 1 - cfg.partial_share
                left = await self._position_qty(symbol)
                if 0 < left <= qty * (rest_share + 0.05):
                    done = 'already out by its tp0'
                elif left > 0:
                    for o in await ex.fetch_open_orders(symbol):
                        if not self._is_stop(o):
                            try:
                                await self._demo_cancel_order(ex, o['id'], symbol)
                            except Exception as e:
                                # eng-175: 109400 'order not exist' = the target filled between the fetch and the
                                # cancel (live 1000BONK 28.10: 'out by its tp0 meanwhile' a second later) - the
                                # position re-read below handles it; not a component error
                                if '109400' in str(e):
                                    logger.info(f"Demo partial {symbol}: order {o.get('id')} already gone (filled)")
                                else:
                                    errors.report('executor.on_partial', e, f"Demo partial {symbol}: cancel {o.get('id')}")
                    left = await self._position_qty(symbol)
                    if left <= qty * (rest_share + 0.05):
                        done = 'out by its tp0 meanwhile'
                    else:
                        # down to rest_share of the ORIGINAL size: a trade whose TP1 third already went out keeps
                        # its half, not 1/6 (live APE 2026-10-24: half of the original closed from 2/3 left)
                        half = float(ex.amount_to_precision(symbol, left - qty * rest_share))
                        if half > 0:
                            await self._demo_create_order(ex, symbol, 'market', 'sell' if d > 0 else 'buy', half, None,
                                                  {'reduceOnly': True})
                        done = f"{half} closed at market"
                    rest = await self._position_qty(symbol)
                    if rest > 0:
                        trade['partial_done'] = 1
                        await self._place_tps(trade, self.tp_parts(ex, symbol, rest, bool(trade.get('trail')),
                                                                   bool(trade.get('no_tp'))), on_exchange=0)
                else:
                    return
                trade['partial_done'] = 1
                with self._db() as c:
                    c.execute("UPDATE demo_trades SET partial_done = 1 WHERE id = ?", (trade['id'],))
                logger.info(f"Demo PARTIAL {symbol}: {done}")
            except Exception as e:
                logger.warning(f"Demo partial {s.symbol}: {e!r}")

    async def on_finish(self, s) -> None:
        if not self.enabled:
            return
        if self.wait_key(s) in self.pending and not s.entered_at:
            async with self._lock:
                await self._cancel_limit(self.wait_key(s), f"the card ended {s.status} without an entry")
            return
        if not s.entered_at:
            return
        card_id = f"{s.symbol}|{s.group_key}|{int(s.entered_at)}"
        # audit N02: the open trade is read under the lock - an entry still opening (on_entry holds the lock through
        # _open) is waited for instead of the finish being dropped with the position left on BingX
        async with self._coin_lock(s.symbol):
            self._finished_cards.add(card_id)
            if len(self._finished_cards) > 5000:
                self._finished_cards = {card_id}
            trade = self.open.get(card_id)
            if trade is None:
                # the exchange closed it first (stop / last target, reconciled as EXCHANGE): the card's own result
                # still belongs next to it - the demo exists to compare the two
                if s.final_r is not None:
                    with self._db() as c:
                        c.execute("UPDATE demo_trades SET journal_r = ? WHERE card_id = ? AND journal_r IS NULL",
                                  (s.final_r, card_id))
                return
            try:
                self._set_exit_ref(trade['id'], s.finish_price)
                await self._close(trade, s.status, s.final_r, passive=True)
            except Exception as e:
                logger.warning(f"Demo close failed for {trade['symbol']}: {e!r}")

    def strategy_killed(self, strategy: Optional[str]) -> Optional[str]:
        """audit-80, opt-in: a strategy whose last strategy_kill_n closed demo trades sum to <= -strategy_kill_r R
        opens no new demo trade (its cards and the journal go on, so it can earn its way back on paper)."""
        cfg = CONFIG.executor
        if cfg.strategy_kill_r <= 0 or not strategy:
            return None
        try:
            with self._db() as c:
                rows = c.execute("SELECT r FROM demo_trades WHERE COALESCE(quarantined, 0) = 0 "
                                 "AND COALESCE(close_reason, '') NOT IN ('ORPHAN', 'UNTRACKED') "
                                 "AND strategy = ? AND r IS NOT NULL ORDER BY closed_ms DESC "
                                 "LIMIT ?", (strategy, cfg.strategy_kill_n)).fetchall()
        except sqlite3.Error:
            return None
        total = sum(r for (r,) in rows)
        if len(rows) >= cfg.strategy_kill_n and total <= -cfg.strategy_kill_r:
            return f"strategy {strategy} off: {total:+.1f}R over its last {len(rows)} trades"
        return None

    def day_summary(self, day0_ms: int) -> List[tuple]:
        """(strategy, trades, wins, sum R, avg slippage bps) of the trades closed in [day0, day0 + 1 day)."""
        with self._db() as c:
            return c.execute(
                "SELECT COALESCE(strategy, '?'), COUNT(*), SUM(r > 0), SUM(r), "
                "AVG(CASE WHEN entry_plan > 0 AND entry_fill > 0 THEN direction * (entry_fill - entry_plan) / entry_plan * 1e4 END) "
                "FROM demo_trades WHERE COALESCE(quarantined, 0) = 0 "
                "AND COALESCE(close_reason, '') NOT IN ('ORPHAN', 'UNTRACKED') "
                "AND r IS NOT NULL AND closed_ms >= ? AND closed_ms < ? GROUP BY 1 ORDER BY 4",
                (day0_ms, day0_ms + 86_400_000)).fetchall()

    def usd_without_r(self, day0_ms: int) -> tuple:
        """(trades, USD) closed in the day with a dollar result but no R (UNTRACKED: no planned stop) - they fell out
        of every R sum (11 rows, -12.54 USD by 15.10)."""
        with self._db() as c:
            return c.execute("SELECT COUNT(*), COALESCE(SUM(pnl_usd), 0) FROM demo_trades WHERE COALESCE(quarantined, 0) = 0 AND r IS NULL AND "
                             "pnl_usd IS NOT NULL AND closed_ms >= ? AND closed_ms < ? "
                             "AND COALESCE(error, '') NOT LIKE 'duplicate of%'",
                             (day0_ms, day0_ms + 86_400_000)).fetchone()

    async def _call(self, method: str, *args, tries: int = 3, **kw):
        """Read-only ccxt call with bounded total timeout and exponential retry.

        Mutating order calls stay outside this helper so a lost response is
        resolved by clientOrderId/position reconciliation instead of replaying
        an order blindly.
        """
        import ccxt
        ex = await self._exchange()
        for attempt in range(tries):
            try:
                return await asyncio.wait_for(getattr(ex, method)(*args, **kw),
                                              timeout=CONFIG.rest.total_timeout_sec)
            except (ccxt.NetworkError, ccxt.ExchangeNotAvailable):
                if attempt == tries - 1:
                    raise
                await asyncio.sleep(CONFIG.rest.retry_timeout_sec * 2 ** attempt)

    async def _position_of(self, symbol: str, d: int, strict: bool = False) -> tuple:
        """(size, average entry price) of the coin's position on the side d, (0, None) when there is none / unreadable.
        strict: an unreadable position raises instead (audit C02: an API error is no proof of a flat coin)."""
        try:
            for p in await self._call('fetch_positions', [symbol]):
                side = 1 if p.get('side') == 'long' else -1 if p.get('side') == 'short' else 0
                if p.get('symbol') == symbol and p.get('contracts') and side in (0, d):
                    return float(p['contracts']), float(p.get('entryPrice') or 0) or None
        except Exception as e:
            if strict:
                raise
            errors.report('executor._position_of', e, f"Demo position {symbol}")
        return 0.0, None

    async def _resolve_unknown_entry(self, symbol: str, d: int, cid: str, err: Exception) -> Optional[Dict]:
        """audit N03 / C02: a market entry whose reply was lost (timeout / network). The coin was free before the order
        (one position per coin, one-way mode), so the position read decides: a position found becomes the trade
        (protected by the caller); 'not filled' needs three SUCCESSFUL empty reads, the third >= 14s after the order (BingX's position snapshot lags a few seconds); the waits stay short since the lock is held. When the exchange stays unreadable the
        outcome is UNKNOWN: EntryUnknown is raised (the caller records it and alerts; close_untracked closes a position
        that turns up later). Never retried blindly (a second order would double the position)."""
        logger.warning(f"Demo ENTRY {symbol}: outcome unknown ({err!r}): resolving by client id {cid} / position")
        flat = 0
        for wait in (2, 4, 8, 15):
            await asyncio.sleep(wait)
            try:
                qty, px = await self._position_of(symbol, d, strict=True)
            except Exception as e:
                errors.report('executor._resolve_unknown_entry', e, f"Demo position {symbol}")
                continue
            if qty:
                return {'id': None, 'filled': qty, 'average': px}
            flat += 1
            if flat >= 3:
                logger.info(f"Demo ENTRY {symbol}: no position after the lost reply (3 reads): not filled")
                return None
        raise EntryUnknown(f"entry {cid} on {symbol}: the exchange stayed unreadable, outcome unknown")

    async def _position_qty(self, symbol: str) -> float:
        for p in await self._call('fetch_positions', [symbol]):
            if p.get('symbol') == symbol and p.get('contracts'):
                return float(p['contracts'])
        return 0.0

    def _set_exit_ref(self, trade_id: int, price: Optional[float]) -> None:
        """The card's own exit price (Binance) next to the demo's fill: the demo lost ~0.15R a trade to the journal,
        almost all on the card-driven market closes (eng-74) - measured, not guessed."""
        with self._db() as c:
            c.execute("UPDATE demo_trades SET exit_ref = ? WHERE id = ?", (price, trade_id))

    async def _close(self, trade: Dict, reason: str, journal_r: Optional[float], passive: bool = False) -> None:
        """
        Out of the trade. The stop rests until the position is flat: only the take-profits (and an older closing limit)
        go first, the stop is cancelled after the position is 0. The cancel-all first left the position without a stop
        whenever the close then failed (any error but 101290 / 102202 raised past it; 102202 left a bare limit).
        """
        # Retain late fills / failed stops even when the first exchange read raises.
        self.open.setdefault(trade['card_id'], trade)
        trade['close_pending'] = [reason, journal_r]
        try:
            with self._db() as c:
                c.execute("UPDATE demo_trades SET close_pending_reason = ?, close_pending_r = ? "
                          "WHERE id = ? AND closed_ms IS NULL", (reason, journal_r, trade['id']))
        except sqlite3.Error as e:
            # A storage failure must not prevent an emergency exchange close.
            errors.report('executor._close', e, "Demo close intent not persisted")
        ex = await self._exchange()
        symbol, d = trade['symbol'], trade['direction']
        side = 'sell' if d > 0 else 'buy'
        try:
            for o in await ex.fetch_open_orders(symbol):
                if not self._is_stop(o):
                    try:
                        await self._demo_cancel_order(ex, o['id'], symbol)
                    except Exception as e:
                        errors.report('executor._close', e, f"Demo cancel TP {symbol}")
        except Exception as e:
            errors.report('executor._close', e, f"Demo cancel {symbol}")
        left = await self._position_qty(symbol)
        if left > 0 and passive:
            # a card-driven exit (band / session / time / trail - no stop urgency): a reduce-only limit at the touch
            # first (the VST spread reached 0.4-3%: a market order paid all of it), the rest at market after 15s
            try:
                t = await ex.fetch_ticker(symbol)
                px = float((t.get('ask') if d > 0 else t.get('bid')) or t.get('last'))
                order = await self._demo_create_order(ex, symbol, 'limit', side, left, px, {'reduceOnly': True})
                for _ in range(5):
                    await asyncio.sleep(3)
                    if await self._position_qty(symbol) == 0:
                        break
                try:
                    await self._demo_cancel_order(ex, order['id'], symbol)
                except Exception as e:                  # filled / gone: the position check below decides
                    logger.debug(f"Demo cancel passive close {symbol}: {e!r}")
            except Exception as e:
                # eng-98: 109400 'order not exist' / 101290 'reduce only': BingX's own stop closed the position first
                # (the card saw the stop on Binance at the same time) - the position check below records it
                if '109400' in str(e) or '101290' in str(e):
                    logger.debug(f"Demo passive close {symbol}: {e!r}")
                else:
                    errors.report('executor._close', e, f"Demo passive close {symbol}")
            left = await self._position_qty(symbol)
        if left > 0:
            try:
                await self._demo_create_order(ex, symbol, 'market', side, left, None, {'reduceOnly': True})
            except Exception as e:
                if '101290' in str(e) and await self._position_qty(symbol) == 0:
                    # BingX's own stop / target filled between the position check and this order (BAT 2026-10-05
                    # 04:58: both stops at 0.1022, 'Reduce Only order can only decrease the position'): the exchange
                    # closed it, recorded as such
                    reason = 'EXCHANGE'
                elif '102202' in str(e):
                    # VST's thin book: the market order would fill beyond BingX's price band (102202). A reduce-only limit
                    # at the touch instead, the stop still resting; the trade stays open, the next pass re-places it
                    t = await ex.fetch_ticker(symbol)
                    px = float((t.get('bid') if d > 0 else t.get('ask')) or t.get('last'))
                    await self._demo_create_order(ex, symbol, 'limit', side, left, px, {'reduceOnly': True})
                    if symbol not in self._band_warned:
                        self._band_warned.add(symbol)
                        logger.warning(f"Demo: {symbol} market close rejected by BingX's price band: reduce-only limit "
                                       f"{left} @ {px} (re-placed each pass until filled)")
                    # kept open (an UNTRACKED row was not in self.open: each 5-min check would insert another row): the
                    # reconcile loop's orphan path re-places the limit and finalizes once the position is 0
                    self.open.setdefault(trade['card_id'], trade)
                    return
                else:
                    # the stop still rests: the trade stays tracked, the reconcile loop retries the close
                    self.open.setdefault(trade['card_id'], trade)
                    self.alert(f"⚠️ Демо {symbol}: закрытие ({reason}) не прошло ({str(e)[:120]}), стоп на месте, повтор")
                    raise
        # eng-132: the cancel-all only after a confirmed flat. BingX's position endpoint may serve a cached snapshot for
        # a few seconds: flat = two empty reads in a row (one empty read between two positions - 0, 1, 0 - is not);
        # anything else keeps the stops and the trade tracked, the reconcile loop judges it again
        seen: List[bool] = []
        for wait in (2, 2, 2, 2):
            await asyncio.sleep(wait)
            seen.append(await self._position_qty(symbol) != 0)
            if seen[-2:] == [False, False] or seen[-3:] == [True, True, True]:
                break
        if seen[-2:] != [False, False]:
            logger.warning(f"Demo {symbol}: position not confirmed flat after the close (reads {seen}): stops kept, "
                           f"trade stays tracked")
            # the reconcile loop closes it again with THIS reason / journal R (not as an ORPHAN held 24h for a limit)
            trade['close_pending'] = [reason, journal_r]
            self.open.setdefault(trade['card_id'], trade)
            return
        try:
            await ex.cancel_all_orders(symbol)           # flat: the stop and whatever else rests on the coin
        except Exception as e:
            errors.report('executor._close', e, f"Demo cancel {symbol}")
        await self._finalize(trade, reason, journal_r)

    async def _exit_kind(self, trade: Dict) -> Optional[str]:
        """eng-170: 'SL' / 'TP' by the type of the last reduce-only order BingX filled on the coin since the entry
        (STOP_MARKET / TAKE_PROFIT_MARKET); None for a plain market close or an unreadable list."""
        try:
            orders = await self._call('fetch_closed_orders', trade['symbol'], since=int(trade['opened_ms']) - 5_000)
        except Exception as e:
            logger.debug(f"Demo exit kind {trade['symbol']}: {e!r}")
            return None
        mine = [o for o in orders or [] if o.get('status') == 'closed'
                and str((o.get('info') or {}).get('reduceOnly')).lower() == 'true'
                and float(o.get('timestamp') or 0) >= float(trade['opened_ms']) - 1_000]
        if not mine:
            return None
        # the FILLED time, not the creation time (a stop is created before the targets, a partial after them)
        done = lambda o: float(o.get('lastTradeTimestamp') or (o.get('info') or {}).get('updateTime') or o.get('timestamp') or 0)  # noqa: E731
        t = str((max(mine, key=done).get('info') or {}).get('type') or '').upper()
        if 'TAKE_PROFIT' in t:
            return 'TP'
        return 'SL' if 'STOP' in t else None

    async def _finalize(self, trade: Dict, reason: str, journal_r: Optional[float]) -> None:
        """
        Realized result: OUR quantity x (the exit price - the entry fill), minus taker fees on both sides. The fills'
        prices are right but ccxt's BingX swap fills report the amount in another unit than the position (live REZ:
        33,333,333 for 333,333 coins), so the quantity each exit closed is its ORDER's filled amount (_exit_summary),
        and right after a close the exit fill may not be listed yet (retried).
        """
        d = trade['direction']
        exit_side = 'sell' if d > 0 else 'buy'
        exit_via = None
        if reason == 'EXCHANGE':
            # eng-170: BingX's own order closed the coin before the card saw it - its type says which (SL / TP);
            # EXCHANGE stays only when the order list cannot tell
            kind = await self._exit_kind(trade)
            if kind:
                reason, exit_via = kind, 'exchange'
        # one attempt: this runs under the executor's lock, and the old 4 x 5s retries held every entry / restop up
        # to 20s per close; a fill not listed yet is FILL_PENDING and _refinalize picks it up within 5 minutes
        try:
            fills = await self._call('fetch_my_trades', trade['symbol'], since=trade['opened_ms'] - 5_000)
        except Exception as e:
            # the API failing must not lose the close: the row is marked FILL_PENDING below, _refinalize retries
            logger.warning(f"Demo {reason} {trade['symbol']}: fills unavailable: {e!r}")
            fills = []
        exits = self._exit_fills(fills, exit_side, trade['opened_ms'], time.time() * 1000)
        qty, entry = float(trade.get('qty') or 0), float(trade.get('entry_fill') or 0)
        exit_avg = exit_fees = None
        if exits and qty:
            exit_avg, closed_qty, exit_fees = await self._exit_summary(trade['symbol'], exits, tries=1)   # under the lock
            if exit_avg is not None and not 0.98 * qty <= closed_qty <= 1.02 * qty:
                # TP1 listed, the final stop / close not yet (audit A06: TP1's price was taken for the whole quantity);
                # more than the position: an order of another trade got in - neither is this trade's result
                exit_avg = None
        if exit_avg is None or not qty or not entry:
            # the fills list can lag a close (or the API is unreachable): retried by reconcile_loop (_refinalize)
            logger.info(f"Demo {reason} {trade['symbol']}: no exit fill listed yet, recovered by the 5-min pass")
            pnl = fees = None
        else:
            fees = self._fees(entry, qty, exit_fees)
            pnl = d * (exit_avg - entry) * qty - fees
        # audit C12: the funding BingX actually settled on the coin while the trade was open (its ledger, signed:
        # paid < 0), in the result beside the fills; None when the ledger is unreadable (pnl then excludes it)
        funding = await self._funding_paid(trade['symbol'], trade['opened_ms'], time.time() * 1000)
        if pnl is not None and funding is not None:
            pnl += funding
        risk = trade.get('risk_usd') or 0
        if not risk and reason != 'UNTRACKED':
            logger.warning(f"Demo {reason} {trade['symbol']}: risk_usd is 0 - R left empty")
        with self._db() as c:
            c.execute("UPDATE demo_trades SET closed_ms = ?, close_reason = ?, exit_avg = ?, fees_usd = ?, pnl_usd = ?, "
                      "r = ?, journal_r = ?, funding_usd = ?, r_unit = ?, exit_via = ? WHERE id = ?",
                      (int(time.time() * 1000), reason, exit_avg, fees, pnl,
                       pnl / risk if risk and pnl is not None else None, journal_r, funding,
                       pnl / risk / max(1, int(trade.get('n_units') or 1)) if risk and pnl is not None else None,
                       exit_via, trade['id']))
            if pnl is None and qty and entry:
                c.execute("UPDATE demo_trades SET error = ? WHERE id = ?", (self.FILL_PENDING, trade['id']))
            elif pnl is not None and trade.get('fill_confirmed') == 0:
                # audit EXTRA_3: the exit is read from the fills, the entry price is the quote / requested size
                c.execute("UPDATE demo_trades SET error = ? WHERE id = ?", (self.ENTRY_ESTIMATE, trade['id']))
        self.open.pop(trade['card_id'], None)
        self._finalized[trade['symbol']] = (trade, time.time())
        if pnl is not None:
            r_txt = f"{pnl / risk:+.2f}R" if risk else "R n/a"
            logger.info(f"Demo {reason} {trade['symbol']}: {pnl:+.2f} USD ({r_txt})")

    FILL_PENDING = 'exit fill pending'
    ENTRY_ESTIMATE = 'entry fill unconfirmed: the result is an estimate'

    async def _funding_paid(self, symbol: str, since_ms: float, until_ms: float) -> Optional[float]:
        """Sum of BingX's FUNDING_FEE ledger entries of the coin in [since, until] (USDT, signed), None unreadable."""
        try:
            rows = await self._call('fetch_funding_history', symbol, int(since_ms) - 1_000)
        except Exception as e:
            logger.debug(f"Demo funding ledger {symbol}: {e!r}")
            return None
        return sum(float(r.get('amount') or 0) for r in rows or []
                   if since_ms - 1_000 <= float(r.get('timestamp') or 0) <= until_ms + 1_000)

    @staticmethod
    def _exit_fills(fills: List[Dict], side: str, opened_ms: float, closed_ms: float,
                    next_open_ms: Optional[float] = None) -> List[Dict]:
        """eng-91: only exit-side fills after this trade's entry (the 1s margin covers BingX's clock; the 5s fetch
        margin let the previous trade's exit on the same coin in) and not after its close (+2 min for a fill listed
        late): _refinalize retried for 3 days and took the NEXT trades' exits on the coin into this one's result; the +2 min
        ends before the next trade on the coin opened (_refinalize passes its opened_ms - 14s; with this 1s margin, 15s:
        its entry fill is on the same side when it is the opposite direction)."""
        return [f for f in fills if f.get('side') == side and f.get('price') and f.get('amount')
                and opened_ms - 1_000 < (f.get('timestamp') or 0) <= min(closed_ms + 120_000, (next_open_ms or 1e18) - 1_000)]

    async def _exit_summary(self, symbol: str, exits: List[Dict], tries: int = 3) -> tuple:
        """(exit price, quantity closed, exit fees in USDT) of the listed exit fills' ORDERS, all three from each order
        itself (fetch_order): filled = executedQty in the position's unit, average = avgPrice over ALL its fills,
        fee = commission over all its fills. The fills only name the orders: a fill list missing part of an order no
        longer prices the whole order at the listed part (review of 6b771ba). Not proven -> (None, 0, None): a fill
        without an order id, an order not readable, still working (open: more fills may come), without filled /
        average, or without a reported fee (audit A06: no estimated result)."""
        oids = []
        for f in exits:
            if not f.get('order'):
                return None, 0.0, None
            if str(f['order']) not in oids:
                oids.append(str(f['order']))
        value = closed = fees = 0.0
        for oid in oids:
            try:
                o = await self._call('fetch_order', oid, symbol, tries=tries)
            except Exception as e:
                logger.info(f"Demo exit order {symbol} {oid}: {e!r}")
                return None, 0.0, None
            filled, avg = _positive(o.get('filled')), _positive(o.get('average'))
            fee = o.get('fee') or {}
            cost = _finite(fee.get('cost'))
            status = str(o.get('status') or '').lower()     # ccxt passes BingX's EXPIRED raw (upper case)
            if status not in ('closed', 'canceled', 'expired'):
                return None, 0.0, None                      # still working: more fills may come
            if filled is None:
                return None, 0.0, None                      # unknown / zero / negative / NaN / inf / non-numeric
            if avg is None:
                return None, 0.0, None
            if cost is None or fee.get('currency') not in (None, 'USDT', 'VST'):
                # currency None: BingX swap orders omit feeAsset; their commission is in the USDT margin
                return None, 0.0, None
            value += filled * avg
            closed += filled
            fees += abs(cost)
        return value / closed, closed, fees

    @staticmethod
    def _next_entry_cutoff(fills: List[Dict], nxt) -> Optional[float]:
        """audit N01: where the next trade on the coin begins. Its entry order's own fill time when the row carries the
        order id (exact: this trade's exit is never cut); for older rows without it, the row's opened_ms - 14s (a
        limit's opened_ms is when check_limits SAW the fill, a market entry's after fetch_order's retries) - that
        margin can drop an exit made in the last 15s before the next entry, which is why the id is stored now."""
        if not nxt:
            return None
        opened, order = nxt
        if order:
            own = [f.get('timestamp') for f in fills if str(f.get('order') or '') == str(order) and f.get('timestamp')]
            # +1s: _exit_fills subtracts its 1s clock margin; the entry fill itself is excluded by its order id
            return min(own) + 1_000 if own else opened + 1_000
        return opened - 14_000

    @staticmethod
    def _fees(entry: float, qty: float, exit_fees: float) -> float:
        """The entry side at the configured taker rate (an estimate: the entry order's commission is not stored),
        the exit side as BingX charged it on the exit orders (_exit_summary)."""
        return CONFIG.journal.fee_round_trip / 2 * entry * qty + exit_fees

    async def _refinalize(self) -> None:
        """Closed trades whose exit fill was not listed at the close (1000PEPE 2026-10-06 11:07, the link failing):
        their result from BingX's fills, retried for 3 days."""
        with self._db() as c:
            rows = c.execute("SELECT id, symbol, direction, opened_ms, closed_ms, qty, entry_fill, risk_usd FROM demo_trades "
                             "WHERE error = ? AND pnl_usd IS NULL AND closed_ms > ?",
                             (self.FILL_PENDING, int(time.time() * 1000) - 3 * 86_400_000)).fetchall()
        if not rows:
            return
        cache: Dict[str, List[Dict]] = {}
        for tid, symbol, d, opened, closed, qty, entry, risk in rows:
            side = 'sell' if d > 0 else 'buy'
            if symbol not in cache:
                # one request per coin (the earliest open of its pending rows), one failing coin does not stop the rest
                since = min(r[3] for r in rows if r[1] == symbol) - 5_000
                try:
                    cache[symbol] = await self._call('fetch_my_trades', symbol, since=since)
                except Exception as e:
                    logger.warning(f"Demo result recovery {symbol}: {e!r}")
                    cache[symbol] = []
            with self._db() as c:
                nxt = c.execute("SELECT opened_ms, entry_order FROM demo_trades WHERE symbol = ? AND opened_ms > ? "
                                "AND entry_fill IS NOT NULL ORDER BY opened_ms LIMIT 1", (symbol, closed)).fetchone()
                others = {o for (o,) in c.execute("SELECT entry_order FROM demo_trades WHERE symbol = ? AND id != ? "
                                                  "AND entry_order IS NOT NULL", (symbol, tid))}
            cutoff = self._next_entry_cutoff(cache[symbol], nxt)
            exits = [f for f in self._exit_fills(cache[symbol], side, opened, closed, cutoff)
                     if str(f.get('order') or '') not in others]
            if not exits or not qty:
                continue
            exit_avg, closed_qty, exit_fees = await self._exit_summary(symbol, exits)
            if exit_avg is None or not 0.98 * qty <= closed_qty <= 1.02 * qty:
                # not proven complete: stays FILL_PENDING (no result rather than a partial one), retried for 3 days
                if time.time() * 1000 - closed > 6 * 3_600_000 and tid not in self._short_warned:
                    self._short_warned.add(tid)
                    logger.warning(f"Demo result recovery {symbol}: exit orders cover {closed_qty:g} of {qty:g} after "
                                   f"6h - result left empty")
                continue
            fees = self._fees(entry, qty, exit_fees)
            pnl = d * (exit_avg - entry) * qty - fees
            funding = await self._funding_paid(symbol, opened, closed)          # audit C12
            if funding is not None:
                pnl += funding
            with self._db() as c:
                c.execute("UPDATE demo_trades SET exit_avg = ?, fees_usd = ?, pnl_usd = ?, r = ?, funding_usd = ?, "
                          "r_unit = ? / COALESCE(n_units, 1), "
                          "error = CASE WHEN fill_confirmed = 0 THEN ? ELSE NULL END WHERE id = ?",
                          (exit_avg, fees, pnl, pnl / risk if risk else None, funding,
                           pnl / risk if risk else None, self.ENTRY_ESTIMATE, tid))
            logger.info(f"Demo result recovered {symbol}: {pnl:+.2f} USD ({pnl / risk if risk else 0:+.2f}R)")

    async def reconcile_loop(self, running) -> None:
        """Finalize demo trades the exchange closed on its own (stop / last target)."""
        while running():
            # resting limits every 10s: a filled limit has no stop until check_limits sees the fill (was up to 60s)
            for _ in range(6):
                await asyncio.sleep(10)
                if self.enabled and self.pending:
                    async with self._lock:
                        try:
                            await self.check_limits()
                        except Exception as e:
                            if time.time() - getattr(self, '_limits_warned', 0) > 60:   # once a minute, not every 10s
                                self._limits_warned = time.time()
                                logger.warning(f"Demo limits: {e!r}")
            if not self.enabled:
                continue
            if time.time() - getattr(self, '_untracked_at', 0) > 300:
                self._untracked_at = time.time()
                try:
                    await self.close_untracked()
                except Exception as e:
                    logger.warning(f"Demo untracked check: {e!r}")
                async with self._lock:
                    try:
                        await self._refinalize()
                    except Exception as e:
                        logger.warning(f"Demo result recovery: {e!r}")
                    try:
                        await self._dedupe_stops()
                    except Exception as e:
                        logger.warning(f"Demo stop check: {e!r}")
            if not self.open:
                continue
            async with self._lock:
                for trade in list(self.open.values()):
                    try:
                        age_ms = time.time() * 1000 - trade['opened_ms']
                        if trade.get('close_pending'):
                            # a close not confirmed flat (_close): again, its own reason, no limit hold
                            await self._close(trade, *trade['close_pending'])
                            continue
                        if age_ms > 120_000 and not self.card_is_open(trade['card_id']):
                            if (trade.get('from_limit') or str(trade.get('card_id', '')).rsplit('|', 1)[-1].startswith('c')) \
                                    and age_ms < ORPHAN_LIMIT_HOLD_MS:
                                # eng-84: BingX filled the resting limit, then the card's check of the touch vetoed it
                                # (against_btc ...) and expired it: the position was closed at market at a loss while its
                                # stop and targets already rested on BingX (live SOL / DOGE PO3: closed -0.5R, then went
                                # to TP3). A filled limit keeps its exchange stop / targets; only a stale one is closed
                                pass
                            elif not trade.get('no_stop') and self._protection_state(trade) == 'PROTECTED':
                                # P1: a valid stop-protected position stays
                                # under its exchange exits while the runtime
                                # card is absent.  Its ledger row is rebound by
                                # close_untracked after a restart; age alone is
                                # never a reason for a market ORPHAN close.
                                if not trade.get('orphan_seen'):
                                    trade['orphan_seen'] = True
                                    logger.warning(f"Demo: {trade['symbol']} has no open card: left to its exchange stop")
                                    self.alert(f"⚠️ Демо {trade['symbol']}: карточки нет, позиция оставлена под стопом на бирже")
                            else:
                                logger.info(f"Demo: {trade['symbol']} has no open card any more: closing the orphan")
                                await self._close(trade, 'ORPHAN', None)
                                continue
                        if await self._position_qty(trade['symbol']) != 0:
                            self._flat_seen.pop(trade['card_id'], None)
                        else:
                            # eng-132: ONE empty answer is not flat (a glitchy fetch_positions at 10:04 on 2026-10-15
                            # made cancel_all take the stops of HYPE / UNI / XPL): two in a row, a pass apart
                            self._flat_seen[trade['card_id']] = self._flat_seen.get(trade['card_id'], 0) + 1
                            if self._flat_seen[trade['card_id']] < 2:
                                continue
                            self._flat_seen.pop(trade['card_id'], None)
                            await self._exchange()
                            try:
                                await self.ex.cancel_all_orders(trade['symbol'])
                            except Exception as e:
                                errors.report('executor.cancel_after_flat', e, f"{trade['symbol']}: its stop / targets may still rest on BingX")
                            await self._finalize(trade, 'EXCHANGE', None)
                            self._untracked_at = 0          # eng-132: the untracked check on the next pass, not in 5 min
                    except Exception as e:
                        # network / signature hiccups of the VST API retry next minute: one line; anything else with
                        # its traceback
                        import ccxt
                        transient = isinstance(e, (ccxt.NetworkError, ccxt.ExchangeNotAvailable)) or '109400' in str(e)
                        logger.warning(f"Demo reconcile {trade['symbol']}: {e!r}", exc_info=not transient)

    @contextlib.contextmanager
    def _db(self):
        c = sqlite3.connect(self.db_path, timeout=30.0)
        try:
            c.execute("PRAGMA busy_timeout=30000")
            if self.db_path != ':memory:':
                c.execute("PRAGMA journal_mode=WAL")
                c.execute("PRAGMA synchronous=NORMAL")
            with c:
                yield c
        finally:
            c.close()

    @classmethod
    def _is_unit_card(cls, s) -> bool:
        plan = getattr(s, 'plan', None) or {}
        return bool(getattr(s, 'units', None) or plan.get('units') or plan.get('turtle_n') or
                    getattr(s, 'group_key', None) in UNIT_SETUPS)

    @classmethod
    def _is_unit_trade(cls, trade: Dict) -> bool:
        value = trade.get('units')
        if value is not None:
            return bool(value)
        if (trade.get('n_units') or 0) > 1:
            return True
        return trade.get('setup') in UNIT_SETUPS

    def _set_scale(self, trade_id: int, scale: Optional[float]) -> None:
        with self._db() as c:
            c.execute("UPDATE demo_trades SET scale = ? WHERE id = ?", (scale, trade_id))

    def _set_basis(self, trade_id: int, basis: float) -> None:
        """BingX vs Binance at the entry (journaled: the venue gap the demo trades through)."""
        with self._db() as c:
            c.execute("UPDATE demo_trades SET basis = ? WHERE id = ?", (basis, trade_id))

    def _insert(self, row: Dict) -> int:
        row.setdefault('logic_version', CONFIG.journal.logic_version)   # eng-144: demo statistics per logic version
        row.setdefault('config_logic_version', CONFIG.journal.logic_version)
        row.setdefault('protection_state', self._protection_state(row))
        for key, value in provenance_fields().items():
            row.setdefault(key, value)
        cols = [k for k in row if k != 'id']
        unexpected = set(cols) - self._schema_cols
        if unexpected:
            logger.error("Demo insert received non-schema fields %s", sorted(unexpected))
            raise ValueError(f"demo_trades insert has non-schema fields: {sorted(unexpected)}")
        with self._db() as c:
            cur = c.execute(f"INSERT INTO demo_trades ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                            [row[k] for k in cols])
            return cur.lastrowid

    async def close(self):
        if self.ex is not None:
            await self.ex.close()


async def _cli(args):
    if args.test:
        # The old diagnostic CLI could place a sandbox order directly and
        # bypass the source-gated executor.  v2 has no approved strategy or
        # testnet gate, so an order probe is deliberately unavailable.
        print("Order probes are disabled until the v2 testnet gate is approved")
        return
    ex = DemoExecutor(db_path=':memory:')
    if not all(credentials()):
        print("No BINGX_API_KEY / BINGX_API_SECRET in the environment; exchange access is disabled")
        return
    try:
        x = await ex._exchange()
        print(f"BingX demo: {len([m for m in x.markets.values() if m.get('swap')])} swap markets, "
              f"balance {await ex._balance():.2f} VST")
    finally:
        await ex.close()


if __name__ == '__main__':
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument('--check', action='store_true')
    p.add_argument('--test', default=None)
    asyncio.run(_cli(p.parse_args()))
