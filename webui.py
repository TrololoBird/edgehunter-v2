"""Read-only local dashboard for v2 observations and data quality.

The dashboard must not turn legacy strategy labels into active playbooks or
present an estimate/replay price as an exchange fill.  Until a source-backed
strategy is admitted, directional cards and phase classifications are empty;
raw observations remain explicitly labelled as observations.
"""
import asyncio
import collections
import io
import logging
import errors
import math
import os
import sqlite3
import statistics
import time

import webbrowser
from typing import Dict, List, Optional

import orjson
import aiohttp
from aiohttp import WSMsgType, web

from config import CONFIG
from journal import HORIZONS
from strategies import SETUPS, confirm

logger = logging.getLogger(__name__)

WEB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'web')


# ---------------------------------------------------------------------------------------------------- text helpers


def _registry() -> Dict:
    """audit N33: setup -> its strategy and mode (on / shadow / off) from the code's registry, for the page's labels."""
    from signal_book import shadow_of
    from strategies import SETUPS
    off = set(CONFIG.strategies.disabled_setups)
    return {setup: {'strategy': name, 'mode': 'off' if setup in off else 'shadow' if shadow_of(setup) else 'on'}
            for setup, (name, _) in SETUPS.items()}

def _usd(value: float) -> str:
    for divisor, suffix in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if abs(value) >= divisor:
            scaled = value / divisor
            return f"{scaled:.0f}{suffix}" if abs(scaled) >= 100 else f"{scaled:.1f}{suffix}"
    return f"{value:.0f}"


def _pct(value: float, digits: int = 1) -> str:
    return f"{value * 100:+.{digits}f}%"


def _buyers(delta_ratio: float) -> str:
    return f"{(1 + delta_ratio) / 2 * 100:.0f}%"


def explain(group_key: str, sig: Dict) -> List[str]:
    """Plain-language conditions behind a setup."""
    parts = group_key.split()
    phase = parts[1].upper() if len(parts) > 1 and group_key.startswith(('BULL ', 'BEAR ')) else ''
    reasons: List[str] = []
    if sig.get('setup_note'):
        # A detected setup (sweep / exhaustion / absorption / breakout) describes itself
        reasons = [sig['setup_note']]
    elif group_key.startswith('IMPULSE'):
        reasons = [f"{_pct(sig.get('price_change_5m', 0.0))}/5m", f"OI {_pct(sig.get('oi_change_5m', 0.0))}",
                   f"buyers {_buyers(sig.get('delta_ratio', 0.0))}", f"vol 1m {sig.get('rvol_1m', 0.0):.1f}x"]
    elif phase:
        reasons = ["legacy phase label unavailable in v2"]
    return reasons + context_parts(sig)


def context_parts(sig: Dict) -> List[str]:
    """Order-flow / positioning context shared by cards and tables."""
    parts: List[str] = []
    if sig.get('flow_aggregate_quality_ok') == 0:
        parts.append("неполное покрытие межбиржевого потока")
    w = sig.get('whales') or {}
    if w.get('buys') or w.get('sells'):
        net = w['buy_usd'] - w['sell_usd']
        levels = f" ate {w['max_levels']}lv" if w.get('max_levels', 0) > 2 else ''
        parts.append(f"whales {'+' if net >= 0 else '-'}{_usd(abs(net))} ({w['buys']}↑ {w['sells']}↓){levels}")
    if sig.get('cluster'):
        parts.append("algo " + ("buying" if sig['cluster'] > 0 else "selling"))
    spot, perp = sig.get('spot_delta_1h'), sig.get('perp_delta_1h')
    if spot is not None and perp:
        source = " (spot includes 1m OHLCV taker aggregates)" if sig.get('spot_cvd_source') else ''
        parts.append(f"spot {'+' if spot >= 0 else '-'}{_usd(abs(spot))} / perp {'+' if perp >= 0 else '-'}{_usd(abs(perp))} 1h{source}")
    liq_l, liq_s = sig.get('liq_long_5m'), sig.get('liq_short_5m')
    if liq_l is not None and liq_s is not None and liq_l + liq_s >= 10_000:
        parts.append(f"force-order observations long-side {_usd(liq_l)} / short-side {_usd(liq_s)} 5m")
    if sig.get('depth_imb') is not None:
        parts.append(f"book {sig['depth_imb']:+.0%}")
    if sig.get('book_eaten') is not None and sig['book_eaten'] >= 1:
        parts.append(f"sweep ate {sig['book_eaten']:.1f}x book")
    ratios = [(name, sig.get(key)) for name, key in (('Binance', 'ls_global'), ('top', 'ls_top'), ('Bybit', 'ls_bybit'),
                                                       ('OKX', 'ls_okx')) if sig.get(key)]
    if ratios:
        parts.append("L/S " + ', '.join(f"{name} {value:.2f}" for name, value in ratios))
    if sig.get('hl_longs') or sig.get('hl_shorts'):
        parts.append(f"HL large accounts L {_usd(sig.get('hl_long_usd') or 0)} ({sig.get('hl_longs', 0)}) / "
                     f"S {_usd(sig.get('hl_short_usd') or 0)} ({sig.get('hl_shorts', 0)})")
    if sig.get('cb_premium') is not None:
        parts.append(f"Coinbase {sig['cb_premium'] * 100:+.2f}%")
    if sig.get('coin_trend'):
        parts.append(f"coin 1h trend {'up' if sig['coin_trend'] > 0 else 'down'}")
    if sig.get('trend_w') is not None:
        parts.append(f"weekly EMA {sig['trend_w']:+.1f} sd" +
                     (f", market {sig['breadth_w'] * 100:.0f}% above weekly EMA" if sig.get('breadth_w') is not None else ''))
    if sig.get('mkt_1h') is not None:
        parts.append(f"market 1h {sig['mkt_1h'] * 100:+.2f}%" + (f", BTC {sig['btc_1h'] * 100:+.2f}%" if sig.get('btc_1h') is not None else ''))
    if (sig.get('market_crowd') or 0) >= CONFIG.market.cluster_min:
        parts.append(f"market move: {sig['market_crowd']} coins with the same-side setup in 5m")
    if (sig.get('venues_flow_active') or 0) >= 2 and (sig.get('top_gross_venue_share') or 0) >= 0.8:
        parts.append(f"gross flow concentration: {sig.get('top_gross_venue') or '?'} "
                     f"{sig['top_gross_venue_share']:.0%} of active venues")
    return parts


def _num(v):
    """JSON-safe number (NaN / inf -> None)."""
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _name(symbol: str) -> str:
    return symbol.replace(':USDT', '').replace('/USDT', '')


# ---------------------------------------------------------------------------------------------------- state

SIG_FIELDS = ('rvol_1m', 'rvol_15m', 'price_change_5m', 'oi_change_5m', 'oi_change_1h', 'delta_ratio', 'funding_rate',
              'whale_net_5m', 'liq_long_5m', 'liq_short_5m', 'top_venue', 'top_venue_share',
              'top_gross_venue', 'top_gross_venue_share', 'gross_flow_5m', 'net_flow_5m', 'venues_flow_active',
              'net_venues_active', 'net_top_venue_share', 'flow_aggregate_quality_ok',
              'spot_cvd_source', 'spot_delta_candle_5m',
              'spot_cvd_event_5m', 'long_score',
              'short_score', 'spot_delta_1h', 'perp_delta_1h', 'depth_imb', 'top_ratio', 'regime',
              'ls_global', 'ls_top', 'ls_bybit', 'ls_okx', 'hl_long_usd', 'hl_short_usd', 'hl_net_usd', 'cb_premium')


def _sig_view(sig: Dict) -> Dict:
    out = {}
    for k in SIG_FIELDS:
        v = sig.get(k)
        out[k] = v if isinstance(v, str) else _num(v)
    out['phases'] = list(sig.get('active_phases') or [])
    return out


def _anchor_view(anchor: Optional[Dict]) -> Optional[Dict]:
    if not anchor:
        return None
    return {k: (v if isinstance(v, str) else _num(v)) for k, v in anchor.items()}


def sizing_view(levels: Optional[Dict], direction: int, funding_8h: Optional[float],
                symbol: Optional[str] = None, volume_24h: Optional[float] = None) -> Optional[Dict]:
    """
    Sizing facts of an entry for a manual trader (CONFIG.risk): the stop distance, the highest isolated leverage whose
    liquidation stays liq_stop_margin x the stop distance away, the funding the position pays (+) or receives (-) per
    8h at the current rate, and, with an account size configured, the notional and margin for risk_pct of it.
    audit 2026-10-18 P2 #8: an ESTIMATE under stated assumptions (isolated margin, the contract's first Bybit maintenance
    tier, no account state): the costs are the geometry's own (cost_of with the coin's volume and symbol), and when no
    leverage keeps the liquidation beyond the stop under the model, max_leverage is None, not '1x is fine'.
    """
    if not levels or not levels.get('entry') or levels.get('sl') is None or not direction:
        return None
    from strategies.geometry import cost_of
    cfg = CONFIG.risk
    entry, sl = float(levels['entry']), float(levels['sl'])
    stop_frac = abs(entry - sl) / entry
    if stop_frac <= 0:
        return None
    # isolated margin: liquidation about (1/L - maintenance) from the entry
    from zones import maintenance_of
    mmr, contract_max = maintenance_of(symbol)       # the contract's own maintenance margin (Bybit risk tiers)
    max_lev = 1.0 / (cfg.liq_stop_margin * stop_frac + mmr)
    if contract_max:
        max_lev = min(max_lev, contract_max)
    lev = math.floor(max_lev) if max_lev >= 1 else None
    out = {'stop_pct': stop_frac, 'max_leverage': lev,
           'assumptions': f"оценка: изолированная маржа, поддерживающая маржа {mmr * 100:.2f}% (первый уровень Bybit), "
                          f"без состояния счёта",
           'funding_8h': (direction * funding_8h) if funding_8h is not None else None}
    if cfg.account_usd > 0:
        risk_usd = cfg.account_usd * cfg.risk_pct / 100
        notional = risk_usd / (stop_frac + cost_of(entry, volume_24h, symbol) / entry)
        out.update(risk_usd=risk_usd, notional_usd=notional, margin_usd=notional / lev if lev else None)
    return out


def fib_view(plan: Dict, levels: Optional[Dict], direction: int) -> Optional[Dict]:
    """
    The Fibonacci grid of a leg card for the chart: the impulse A -> B (with its times), the retracements 0.5 / 0.618
    / 0.705 / 0.786 (the OTE band 0.62-0.79), and after the entry the leg's extensions from A (1.0 / 1.2 / 1.272 /
    1.618), the same levels the plan targets; C (the pullback's extreme) is marked.
    """
    anchor = (plan or {}).get('anchor') or {}
    if anchor.get('type') != 'leg' or anchor.get('start') is None or anchor.get('end') is None:
        return None
    a, b = float(anchor['start']), float(anchor['end'])
    leg = b - a
    out = {'a': a, 'b': b, 'a_ts': anchor.get('start_ts'), 'b_ts': anchor.get('end_ts'),
           'retr': [[r, b - r * leg] for r in (0.5, 0.618, 0.705, 0.786)]}
    c = (levels or {}).get('extreme')
    if c is not None:
        out['c'] = float(c)
        # audit C14: the plan's own extensions (fixed by the impulse leg, A + k x (B - A)) - C + k x leg
        # drew other lines than the card's targets
        out['ext'] = [[k, a + k * leg] for k in CONFIG.levels.continuation_targets]
    return out


def _trail_exit(daily, days, direction):
    """The level the lifecycle exits a Turtle trade on (signal_book: the N-day low / high of closed days)."""
    if not daily or not days:
        return None
    from core.position_rules import turtle_trail_level
    return turtle_trail_level(list(daily), days, direction)


def card_view(s, now: float, daily=None) -> Dict:
    """`daily`: the coin's closed daily candles, for the Turtles' N-day exit channel on the chart (coin view only)."""
    plan = s.plan or {}
    lv = s.levels or {}
    price = s.last_price
    dist = None
    if plan and price and not s.entered_at and not s.finished:
        lo, hi = plan['zone_lo'], plan['zone_hi']
        if not lo <= price <= hi:
            edge = hi if price > hi else lo
            dist = edge / price - 1
    return {
        'id': f"{s.symbol}|{s.group_key}", 'symbol': s.symbol, 'name': _name(s.symbol), 'setup': s.group_key,
        'strategy': SETUPS.get(s.group_key, ('', 0))[0],
        'direction': s.direction, 'mode': s.mode, 'status': s.status, 'created': s.created,
        'price_at_signal': _num(s.price_at_signal), 'price': _num(price), 'finished': s.finished,
        'finished_at': s.finished_at, 'finish_reason': s.finish_reason, 'entered_at': s.entered_at,
        'zone': [_num(plan.get('zone_lo')), _num(plan.get('zone_hi'))] if plan else None,
        'zone_src': plan.get('zone_src'), 'dist_to_zone': _num(dist),
        'targets': [_num(t) for t in plan.get('targets', [])], 'target_src': plan.get('target_src', []),
        # The plan's anchor (a leg / a level / a range), its structure and entry timeframes
        'anchor': _anchor_view(plan.get('anchor')), 'tf': plan.get('tf'),
        'fib': fib_view(plan, lv, s.direction),
        'trigger_minutes': plan.get('trigger_minutes'),
        # the Turtles' pyramid (entry prices of units 1..4) and the N-day channel exit, drawn on the chart
        'units': [_num(u[0]) for u in (s.units or [])], 'trail_days': plan.get('trail_days'),
        'exit_level': _num(_trail_exit(daily, plan.get('trail_days'), s.direction)),
        # a method without profit targets (Turtles / Connors / ORB / Bollinger's live band, plan no_tp): its TP1-3 are
        # 100 / 200 / 300 R placeholders the lifecycle never reaches - shown as none (a short's came out negative)
        'levels': {k: (None if plan.get('no_tp') and k in ('tp1', 'tp2', 'tp3') else
                       v if isinstance(v, str) else _num(v)) for k, v in lv.items()} if lv else None,
        'sizing': sizing_view(lv, s.direction, s.sig.get('funding_rate'), s.symbol,
                              s.sig.get('volume_24h')) if lv else None,
        'r_now': _num(s.r_now), 'best_target': s.best_target, 'final_r': _num(s.final_r),
        'vetoed_triggers': s.vetoed_triggers, 'veto_log': list(s.veto_log), 'veto_notes': list(s.veto_notes), 'of_confirm': s.of_confirm,
        'confirms': s.confirms, 'required': list(confirm.required(s.mode)), 'crowd': s.sig.get('market_crowd'),
        'why': explain(s.group_key, s.sig), 'sig': _sig_view(s.sig),
        # eng-101: the shadowed rules that would have vetoed this card / entry (they no longer block)
        'shadow_veto': s.sig.get('shadow_veto'),
    }


_DEMO_CACHE: Dict = {'t': 0.0, 'by_card': {}}


# the close reasons stats.demo_table leaves out of the demo's results (rejected / duplicate / untracked rows)
DEMO_EXCLUDED = ('ERROR', 'NO_MARKET', 'EARLY_CLOSE', 'OVERLAP', 'INVALID_ENTRY', 'PRICE_GAP', 'LATE_FILL', 'UNTRACKED',
                 'NO_STOP', 'NOT_FILLED', 'ORPHAN')


def _demo_status(scanner, now: float) -> Dict[str, Dict]:
    """card key (symbol|setup|entered_at) -> its newest BingX demo row: the page shows why a card in a trade has no
    position on BingX (no market, the coin held by another card, an error, closed by the exchange). Re-read every 30s
    (a ~100-row table)."""
    path = getattr(getattr(scanner, 'demo', None), 'db_path', None)
    if not path or not os.path.exists(path):
        return {}
    if now - _DEMO_CACHE['t'] >= 30:
        try:
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
            try:
                rows = conn.execute("SELECT card_id, closed_ms, close_reason, error, r FROM demo_trades ORDER BY id").fetchall()
            finally:
                conn.close()
            _DEMO_CACHE['by_card'] = {r[0]: {'closed_ms': r[1], 'reason': r[2], 'error': (r[3] or '')[:120], 'r': _num(r[4])}
                                      for r in rows}
        except sqlite3.Error as e:
            logging.getLogger(__name__).info(f"Demo status read failed: {e}")
        _DEMO_CACHE['t'] = now
    return _DEMO_CACHE['by_card']


def build_state(scanner) -> Dict:
    now = time.time()
    book = scanner.book
    cards = [card_view(s, now) for s in book.signals_view(now)]
    demo = _demo_status(scanner, now)
    for c in cards:
        if c.get('entered_at'):
            c['demo'] = demo.get(f"{c['id']}|{int(c['entered_at'])}")
    forming = []
    for sym, sig in book.watchlist:
        bull = sig.get('alert_type') == 'LONG'
        forming.append({'symbol': sym, 'name': _name(sym), 'direction': 1 if bull else -1, 'phases': [],
                        'why': context_parts(sig), 'sig': _sig_view(sig)})
    vetoed = [{'symbol': sym, 'name': _name(sym), 'setup': gk, 'reason': reason, 'sig': _sig_view(sig)}
              for sym, gk, reason, sig in book.vetoed]
    for item in getattr(scanner, 'strategy_vetoed', ()):
        vetoed.append({'symbol': item['symbol'], 'name': _name(item['symbol']), 'setup': item['setup'],
                       'reason': item['reason'], 'sig': _sig_view({'long_score': int(item['direction'] > 0),
                                                                   'short_score': int(item['direction'] < 0)})})
    for item in getattr(scanner, 'strategy_forming', ()):
        forming.append({'symbol': item['symbol'], 'name': _name(item['symbol']), 'direction': item['direction'],
                        'phases': [{'name': item['setup'], 'score': item.get('score', 0), 'max': item.get('max', 0)}],
                        'why': item.get('reasons') or [item['reason']],
                        'sig': _sig_view({'long_score': int(item['direction'] > 0),
                                          'short_score': int(item['direction'] < 0)})})
    strategy_funnel = getattr(scanner, 'strategy_funnel', {})
    anomalies = [{'symbol': a.symbol, 'name': _name(a.symbol), 'label': a.group_key, 'first_seen': a.first_seen,
                  'last_seen': a.last_seen, 'hits': a.hits, 'sig': _sig_view(a.sig), 'why': context_parts(a.sig),
                  'peak': {k: _num(v) for k, v in a.peak.items()},
                  'rules': [k[3:] for k, v in a.sig.items() if k.startswith('t0_') and v]}
                 for a in book.anomalies_view()]
    venues = {}
    for venue, st in scanner.fetcher.venue_status().items():
        venues[venue] = {k: (v if isinstance(v, (str, bool, list, dict)) else _num(v)) for k, v in st.items()
                         if isinstance(v, (int, float, str, bool, list, dict))}
    results, r_list = book.session_results, book.session_r
    return {
        'ts': now,
        'status': scanner._warmup_status(),
        'market': scanner._market_context(),
        'regime': scanner.regime,
        'venues': venues,
        'data_quality': {
            'open_interest': scanner.fetcher.oi_diagnostics(),
            'kline_stream': scanner.fetcher.kline_diagnostics(),
            'candle_history': scanner.fetcher.history_diagnostics(),
            'rest_books': {f"{key[0]}|{key[1]}": value
                           for key, value in scanner.ext.rest_book_status().items()},
        },
        'timing': {'scan': scanner.last_scan_sec, 'heavy': scanner.last_heavy_sec, 'tier0': scanner.last_tier0_sec},
        'symbols': len(scanner.market_data), 'hot': len(scanner._hot),
        'cards': cards, 'forming': forming, 'vetoed': vetoed, 'anomalies': anomalies,
        'strategy_funnel': strategy_funnel,
        'archive_negative': list(CONFIG.strategies.archive_negative),
        'registry': _registry(),
        'session': {'results': dict(results), 'r': [_num(r) for r in r_list]},
        'logic_version': CONFIG.journal.logic_version,
        'news': scanner.event_risk.view() if getattr(scanner, 'event_risk', None) else [],
    }


# ---------------------------------------------------------------------------------------------------- journal queries

class JournalReader:
    """Read-only journal access for the page (own connection, worker thread) with the universe baseline cached."""

    BASELINE_TTL = 600

    def __init__(self, path: str = CONFIG.journal.db_path):
        self.path = path
        self._baseline = None
        self._baseline_at = 0.0

    def _conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        return conn

    def _universe(self, conn, since_ms: int):
        """The baseline from `since_ms` (minus a margin for the snapshot nearest a row's time) to now: only the
        window the page asks for, not the whole table (eng-74: the whole table was the bot's memory growth)."""
        from stats import UniverseBaseline
        since_ms -= 3_600_000
        if self._baseline is None or time.time() - self._baseline_at > self.BASELINE_TTL                 or (self._baseline.since_ms or 0) > since_ms:
            self._baseline = None                           # free the old one before loading the new
            self._baseline, self._baseline_at = UniverseBaseline(conn, since_ms), time.time()
        return self._baseline

    def _row(self, r: sqlite3.Row, base) -> Dict:
        keys = r.keys()
        out = {k: r[k] for k in ('id', 'ts_ms', 'symbol', 'kind', 'group_key', 'direction', 'price', 'vetoed',
                                 'rvol_1m', 'price_change_5m', 'oi_change_5m', 'whale_net_5m', 'mfe_4h', 'mae_4h')}
        for k in ('entry', 'sl', 'tp1', 'tp2', 'tp3', 'outcome', 'r_tp1', 'r_tp2', 'rr_tp1', 'reason', 'tp1_src',
                  'tp2_src', 'tp3_src', 'sl_src', 'zone_src', 'setup_ts_ms', 'of_confirm', 'confirms', 'liq_long_5m',
                  'liq_short_5m', 'top_venue', 'regime', 'entry_fill', 'filled', 'logic_version'):
            out[k] = r[k] if k in keys else None
        for k in ('data_quality_ok', 'eval_failed', 'eval_incomplete'):
            out[k] = r[k] if k in keys else None
        out['name'] = _name(r['symbol'])
        out['confirms'] = orjson.loads(out['confirms']) if out.get('confirms') else None
        d = r['direction'] or 0
        for label, minutes in HORIZONS.items():
            ret = r[f'ret_{label}']
            out[f'ret_{label}'] = ret
            m = base.ret(r['ts_ms'], minutes) if (base and ret is not None) else None
            out[f'edge_{label}'] = d * (ret - m) if (d and m is not None) else None
        return out

    def history(self, kind: str, hours: float, symbol: Optional[str] = None, limit: int = 600) -> List[Dict]:
        since = int((time.time() - hours * 3600) * 1000)
        # All logic versions: anomaly labels did not change with the trade geometry, and the page shows each row's
        # own levels (stats.py keeps comparing only rows of the current version)
        sql = "SELECT * FROM signals WHERE ts_ms >= ?"
        args: list = [since]
        if kind != 'all':
            sql += " AND kind = ?"
            args.append(kind)
        if symbol:
            sql += " AND symbol = ?"
            args.append(symbol)
        sql += " ORDER BY ts_ms DESC LIMIT ?"
        args.append(limit)
        conn = self._conn()
        try:
            rows = conn.execute(sql, args).fetchall()
            base = self._universe(conn, since)
            return [self._row(r, base) for r in rows]
        finally:
            conn.close()

    def anomaly_stats(self, hours: float, include_degraded: bool = False) -> List[Dict]:
        rows = self.history('anomaly', hours, limit=20000)
        rows = [r for r in rows if not r.get('eval_failed') and not r.get('eval_incomplete')
                and (include_degraded or r.get('data_quality_ok') == 1)]
        groups: Dict[str, List[Dict]] = {}
        for r in rows:
            groups.setdefault(r['group_key'], []).append(r)
        out = []
        for label, members in groups.items():
            d = members[0]['direction'] or 0
            item = {'label': label, 'n': len(members), 'directional': bool(d)}
            for h in HORIZONS:
                vals = [r[f'ret_{h}'] * (r['direction'] or 1) if r['direction'] else abs(r[f'ret_{h}'])
                        for r in members if r[f'ret_{h}'] is not None]
                edges = [r[f'edge_{h}'] for r in members if r[f'edge_{h}'] is not None]
                item[f'n_{h}'] = len(vals)
                item[f'avg_{h}'] = statistics.fmean(vals) if vals else None
                item[f'hit_{h}'] = (sum(v > 0 for v in vals) / len(vals)) if (vals and d) else None
                item[f'edge_{h}'] = statistics.fmean(edges) if edges else None
            out.append(item)
        out.sort(key=lambda i: -i['n'])
        return out

    def stats_html(self, days: Optional[float], include_degraded: bool = False) -> str:
        from rich.console import Console
        from stats import report
        console = Console(record=True, file=io.StringIO(), width=180, color_system='truecolor')
        report(console, self.path, days=days, last=0, include_degraded=include_degraded)
        return console.export_html(inline_styles=True, code_format='<pre class="rich">{code}</pre>')


# ---------------------------------------------------------------------------------------------------- server

class WebUI:
    def __init__(self, scanner):
        self.scanner = scanner
        self.reader = JournalReader()
        self.clients: set = set()
        self._runner: Optional[web.AppRunner] = None
        self._last_state: bytes = b'{}'
        self._sending: set = set()
        self._analysis_tasks: set = set()
        self._stats_tasks: Dict[tuple, asyncio.Task] = {}
        self._stats_html_cache: collections.OrderedDict[tuple, str] = collections.OrderedDict()

    @property
    def url(self) -> str:
        return f"http://{CONFIG.web.host}:{CONFIG.web.port}/"

    async def start(self):
        app = web.Application()
        app.router.add_get('/', self._index)
        app.router.add_get('/ws', self._ws)
        app.router.add_get('/api/coin', self._coin)
        app.router.add_get('/api/history', self._history)
        app.router.add_get('/api/anomaly_stats', self._anomaly_stats)
        app.router.add_get('/api/stats', self._stats)
        app.router.add_get('/api/debug', self._debug)
        app.router.add_get('/api/health', self._health)
        app.router.add_get('/api/demo', self._demo)
        app.router.add_get('/api/analysis', self._analysis)
        app.router.add_get('/api/pinned', self._pinned)
        app.router.add_get('/api/briefing', self._briefing)
        app.router.add_get('/api/briefing_card', self._briefing_card)
        app.router.add_get('/static/{filename:.*}', self._static)
        self._runner = web.AppRunner(app, access_log=None)
        await self._runner.setup()
        await web.TCPSite(self._runner, CONFIG.web.host, CONFIG.web.port).start()
        logger.info(f"Web dashboard: {self.url}")
        if CONFIG.web.open_browser:
            try:
                webbrowser.open(self.url)
            except Exception as e:
                errors.report('webui.start', e, "Could not open the browser")

    async def stop(self):
        tasks = list(self._sending) + list(self._analysis_tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=2)
        self._sending.clear()
        self._analysis_tasks.clear()
        for ws in list(self.clients):
            await ws.close()
        if self._runner is not None:
            await self._runner.cleanup()

    def publish(self):
        """Called after every scan: serialize once, push to every open page (a slow page skips updates)."""
        if not self.clients:
            return
        try:
            self._last_state = orjson.dumps(build_state(self.scanner), default=str)
        except Exception as e:
            logger.error(f"Web state build failed: {e}", exc_info=True)
            return
        text = self._last_state.decode()
        for ws in list(self.clients):
            if ws in self._sending or ws.closed:
                continue
            task = asyncio.create_task(self._send(ws, text), name='webui-ws-send')
            self._sending.add(ws)
            task.add_done_callback(lambda _t, w=ws: self._sending.discard(w))

    async def _send(self, ws, text: str):
        try:
            await asyncio.wait_for(ws.send_str(text), timeout=5)
        except Exception as e:
            errors.report('webui.send', e, 'dashboard client dropped')
            self.clients.discard(ws)

    # ---------------------------------------------------------------- handlers

    async def _index(self, request):
        # app.js / style.css carry their file time as a version: the browser cached the old script after an update
        # (charts empty until a hard reload)
        with open(os.path.join(WEB_DIR, 'index.html'), encoding='utf-8') as fh:
            html = fh.read()
        for name in ('app.js', 'style.css'):
            v = os.stat(os.path.join(WEB_DIR, name)).st_mtime_ns
            html = html.replace(f'/static/{name}"', f'/static/{name}?v={v}"')
        return web.Response(text=html, content_type='text/html', headers={'Cache-Control': 'no-cache'})

    async def _static(self, request):
        base = os.path.realpath(WEB_DIR)
        path = os.path.realpath(os.path.join(base, request.match_info['filename']))
        if os.path.commonpath((base, path)) != base:
            raise web.HTTPForbidden()
        if not os.path.isfile(path):
            raise web.HTTPNotFound()
        return web.FileResponse(path, headers={'Cache-Control': 'no-cache'})

    async def _ws(self, request):
        ws = web.WebSocketResponse(heartbeat=30)
        try:
            await ws.prepare(request)
        except ConnectionError:
            return ws                                 # the page closed while connecting (busy start-up)
        self.clients.add(ws)
        try:
            await ws.send_str(orjson.dumps(build_state(self.scanner), default=str).decode())
            async for msg in ws:
                if msg.type in (WSMsgType.ERROR, WSMsgType.CLOSE):
                    break
        except (ConnectionResetError, aiohttp.ClientConnectionResetError):
            pass                                  # the tab closed / reloaded while the state was sent: not an error
        finally:
            self.clients.discard(ws)
        return ws

    @staticmethod
    def _hours(request, key: str, default: Optional[float], cap: float) -> Optional[float]:
        """A query number within (0, cap] (eng-102: 'hours=abc' was a 500, 'days=1e9' a full-journal report on the
        public dashboard)."""
        try:
            v = float(request.query.get(key, default)) if request.query.get(key, default) is not None else None
        except (TypeError, ValueError):
            return default
        if v is None or not math.isfinite(v) or v <= 0:
            return default
        return min(v, cap)

    @staticmethod
    def _json(data) -> web.Response:
        resp = web.Response(body=orjson.dumps(data, default=str, option=orjson.OPT_SERIALIZE_NUMPY),
                            content_type='application/json')
        resp.enable_compression()      # /api/coin with the heatmap history is megabytes of JSON
        return resp

    async def _demo(self, request):
        """The BingX demo trades for the page: the equity curve (closed trades in order), per-strategy totals with each
        one's daily R, and with ?symbol= that coin's trades for the chart's markers."""
        demo = getattr(self.scanner, 'demo', None)
        path = getattr(demo, 'db_path', None)
        if not path or not os.path.exists(path):
            return self._json({'trades': [], 'strategies': []})
        symbol = request.query.get('symbol')

        def read():
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
            try:
                # audit A15: the rows stats.demo_table counts (not the duplicates / rejects it excludes, whatever their
                # r), the NEWEST 5000 (oldest-first with LIMIT froze the page at the first 5000), returned in order
                where = ("WHERE r IS NOT NULL AND COALESCE(close_reason, '') NOT IN "
                         "(?,?,?,?,?,?,?,?,?,?,?)")
                args = list(DEMO_EXCLUDED)
                if symbol:
                    where, args = "WHERE entry_fill IS NOT NULL AND symbol = ?", [symbol]
                # audit N24: the LAST 5000 (newest first, then back to time order) - ascending + LIMIT dropped every
                # trade after the 5000th
                rows = conn.execute("SELECT opened_ms, closed_ms, symbol, strategy, setup, direction, entry_fill, exit_avg, sl, "
                                    f"tp1, r, pnl_usd, close_reason FROM demo_trades {where} "
                                    "ORDER BY COALESCE(closed_ms, opened_ms) DESC, id DESC LIMIT 5000", args).fetchall()[::-1]
            finally:
                conn.close()
            keys = ('opened_ms', 'closed_ms', 'symbol', 'strategy', 'setup', 'direction', 'entry', 'exit', 'sl', 'tp1',
                    'r', 'pnl', 'reason')
            trades = [dict(zip(keys, r, strict=True)) for r in rows]
            per = {}
            for t in trades:
                if t['r'] is None:
                    continue
                st = per.setdefault(t['strategy'] or '?', {'strategy': t['strategy'] or '?', 'n': 0, 'wins': 0, 'r': 0.0,
                                                            'days': {}})
                st['n'] += 1
                st['wins'] += t['r'] > 0
                st['r'] += t['r']
                day = int(t['closed_ms'] // 86_400_000)
                st['days'][day] = st['days'].get(day, 0.0) + t['r']
            for st in per.values():
                st['days'] = sorted(st['days'].items())
            return {'trades': trades, 'strategies': sorted(per.values(), key=lambda x: x['r'])}

        return self._json(await asyncio.to_thread(read))

    async def _health(self, request):
        """Health is green only when recent telemetry and assessed candle windows are usable."""
        h = dict(getattr(self.scanner, 'health', None) or {})
        candle = h.get('candle_history') or {}
        h['data_quality_ok'] = bool(candle.get('ok'))
        h['ok'] = (bool(h) and time.time() - h.get('ts', 0) < 180 and not h.get('down')
                   and h['data_quality_ok'])
        response = self._json(h)
        response.set_status(200 if h['ok'] else 503)
        return response

    async def _coin(self, request):
        symbol = request.query.get('symbol', '')
        if symbol in self.scanner.market_data:
            detail = await self.scanner.coin_detail(symbol)
            if len(detail.get('candles_15m') or []) < 20 or len(detail.get('candles_1h') or []) < 20:
                # right after a start the histories are still loading (15m ~1 min, 1h a few minutes): the chart takes
                # the coin's REST candles meanwhile instead of showing one forming candle
                rest = await self.scanner.fetcher.chart_candles(symbol)
                if rest:
                    for k in ('candles_15m', 'candles_5m', 'candles_1h'):
                        if len(detail.get(k) or []) < len(rest.get(k) or []):
                            detail[k] = rest[k]
        else:
            # A coin from the journal that left the universe: candles from REST, no level map. eng-102: only a
            # well-formed perp symbol (the dashboard is public: any string went to Binance REST, on the bot's limits)
            import re
            if not re.fullmatch(r'[A-Z0-9]{1,20}/USDT:USDT', symbol):
                return self._json({'error': f'bad symbol {symbol[:40]}'})
            detail = await self.scanner.fetcher.chart_candles(symbol)
            if detail is None:
                return self._json({'error': f'no data for {symbol}'})
        detail['journal'] = await asyncio.to_thread(self.reader.history, 'all', 48, symbol, 300)
        risk = getattr(self.scanner, 'event_risk', None)
        detail['news'] = risk.news_of(symbol) if risk else None
        detail['event_risk'] = risk.of(symbol) if risk else None
        # the order-book heatmap older than the ~4h in memory, from the recorder's depth files (4 days, 10-min steps)
        try:
            import time as _time
            from config import CONFIG
            from recorder import heat_history
            live = detail.get('heatmap') or {'step': 0.0, 'snapshots': []}
            first = live['snapshots'][0][0] if live['snapshots'] else int(_time.time() * 1000)
            past = await asyncio.to_thread(heat_history, CONFIG.recorder.root, symbol, first - 4 * 86_400_000, first,
                                           live['step'] or None)
            if past['snapshots']:
                if live['step']:
                    # the recorded bands on the live grid's step (both are 0.1% of price)
                    past['snapshots'] = [[t, [[round(p / live['step']) * live['step'], v] for p, v in lv]]
                                         for t, lv in past['snapshots']]
                detail['heatmap'] = {'step': live['step'] or past['step'], 'cov': live.get('cov'),
                                     'snapshots': past['snapshots'] + live['snapshots']}
        except Exception as e:
            logging.getLogger(__name__).warning(f"Heatmap history of {symbol}: {type(e).__name__} {e}")
        # the chart's density lines are exactly the bot's liquidity bands (depth._bands: persistent, not mostly
        # pulled) - a second, looser definition here showed lines the bot never used (2026-10-05)
        bands = self.scanner.fetcher.depth.liquidity_bands(symbol)
        detail['densities'] = [{'price': p, 'side': side, 'usd': usd, 'since_ms': None} for p, side, usd in bands]
        return self._json(detail)

    async def _history(self, request):
        kind = request.query.get('kind', 'all')
        if kind not in ('card', 'anomaly', 'entry', 'structured', 'setup', 'range_breakout', 'rush', 'all'):
            kind = 'all'
        hours = self._hours(request, 'hours', 24.0, 24.0 * 31)
        symbol = request.query.get('symbol') or None
        return self._json(await asyncio.to_thread(self.reader.history, kind, hours, symbol))

    @staticmethod
    def _local(request) -> bool:
        """A request from this machine itself, not through the public proxy (deploy/web_access.sh: Caddy adds
        X-Forwarded-For). The dashboard may be public; posting to Telegram and the internals are not."""
        return request.remote in ('127.0.0.1', '::1') and 'X-Forwarded-For' not in request.headers

    def _cards_of(self, symbol: str):
        """The bot's live cards of a coin, as short rows for the analysis page."""
        out = []
        for s in self.scanner.book.signals.values():
            if s.symbol == symbol and not s.finished:
                out.append({'mode': s.mode, 'setup': s.group_key, 'direction': s.direction, 'status': s.status,
                            'entered': bool(s.entered_at)})
        return out

    async def _analysis_of(self, symbol: str) -> dict:
        """Levels + a mechanical checklist of one coin (briefing.Briefing.analyze), cached 60 s. A coin outside the
        universe is analysed from REST candles only (no flows / liquidations / level map): cached, and at most
        12 such REST loads a minute (the dashboard is public)."""
        b = getattr(self.scanner, 'briefing', None)
        if b is None:
            return {'symbol': symbol, 'error': 'briefing off'}
        health = getattr(self.scanner, 'health', None) or {}
        candle = health.get('candle_history') or {}
        if symbol in self.scanner.market_data and not candle.get('ok'):
            return {'symbol': symbol, 'error': 'история свечей ещё загружается'}
        cache = self.__dict__.setdefault('_analysis_cache', {})
        hit = cache.get(symbol)
        if hit and time.time() - hit[0] < 60:
            return hit[1]
        inflight = self.__dict__.setdefault('_analysis_inflight', {})
        if symbol in inflight:
            return await asyncio.shield(inflight[symbol])         # one computation per coin, however many clients
        task = asyncio.create_task(self._analysis_compute(b, symbol, cache), name=f'webui-analysis-{symbol}')
        self._analysis_tasks.add(task)
        task.add_done_callback(self._analysis_tasks.discard)
        inflight[symbol] = task
        try:
            return await asyncio.shield(task)
        finally:
            if task.done():
                inflight.pop(symbol, None)

    async def _analysis_compute(self, b, symbol: str, cache: dict) -> dict:
        import copy
        cards = copy.deepcopy(self._cards_of(symbol))
        sem = self.__dict__.setdefault('_analysis_sem', asyncio.Semaphore(1))      # one analysis thread at a time
        if symbol in self.scanner.market_data:
            live = self.scanner.market_data[symbol]
            md = copy.copy(live)
            for name in ('h1', 'h4', 'd1', 'w1', 'minute_klines', 'spot_minute_klines'):
                if hasattr(live, name):
                    setattr(md, name, list(getattr(live, name)))
            src = {'price': self.scanner._price_of(symbol),
                   'levels': copy.deepcopy(self.scanner._levels_of(symbol) or []),
                   'tf': dict(self.scanner._tf_atrs(symbol, md)), 'md': md}
            async with sem:
                res = await asyncio.to_thread(b.analyze, symbol, md, src, cards)
        else:
            # outside the universe: REST loads (cached 5 min, one at a time) - at most 12 NEW coins a minute; the slot
            # is taken before the await
            now = time.time()
            recent = [x for x in self.__dict__.get('_light_calls', []) if now - x < 60]
            fresh = (self.scanner.fetcher._light_cache.get(symbol) or (0,))[0]
            if now - fresh >= 300:
                if len(recent) >= 12:
                    return {'symbol': symbol, 'error': 'слишком много запросов, повторите через минуту'}
                recent.append(now)
            self._light_calls = recent
            c = await self.scanner.fetcher.light_candles(symbol)
            if c is None:
                return {'symbol': symbol, 'error': f'Контракт {symbol} не найден на Binance Futures'}
            if c.get('error'):
                return {'symbol': symbol, 'error': c['error'], 'history_counts': c.get('counts', {})}
            md, src = b.light_src(symbol, c['price'], c['h1'], c['h4'], c['d1'], c['w1'],
                                  c.get('fetched_at'), candles_15m=c.get('m15'))
            md, src = copy.deepcopy(md), copy.deepcopy(src)
            async with sem:
                res = await asyncio.to_thread(b.analyze, symbol, md, src, cards)
        if len(cache) > 200:
            cache.clear()
        if not res.get('error'):
            cache[symbol] = (time.time(), res)
        return res

    async def _analysis(self, request):
        import difflib
        import re

        raw = request.query.get('symbol', '').strip().upper().replace(' ', '')
        base = raw.split('/')[0] if '/' in raw else raw.removesuffix('USDT')
        if not re.fullmatch(r'[A-Z0-9]{1,20}', base):
            return self._json({'symbol': raw[:40], 'error': 'неверный тикер'})
        markets = getattr(self.scanner.fetcher.futures_exchange, 'markets', None) or {}

        def market_base(symbol, market):
            return str(market.get('base') or symbol.split('/')[0]).upper()

        def family(name):
            for prefix in ('1000000', '10000', '1000'):
                if name.startswith(prefix) and len(name) > len(prefix):
                    return name[len(prefix):]
            return name

        candidates = []
        for symbol, market in markets.items():
            if not symbol.endswith('/USDT:USDT'):
                continue
            listed_base = market_base(symbol, market)
            if listed_base == base or family(listed_base) == family(base):
                candidates.append(symbol)
        requested_symbol = raw if raw in markets else None
        if requested_symbol and requested_symbol.endswith('/USDT:USDT'):
            selected = requested_symbol
        elif candidates:
            # Prefer the literal requested contract; otherwise prefer the most liquid listed multiplier.
            def rank(symbol):
                listed_base = market_base(symbol, markets[symbol])
                try:
                    volume = float(markets[symbol].get('quoteVolume') or 0)
                except (TypeError, ValueError):
                    volume = 0.0
                return (listed_base == base, volume, listed_base)
            selected = max(candidates, key=rank)
        else:
            bases = sorted({family(market_base(symbol, market)) for symbol, market in markets.items()
                            if symbol.endswith('/USDT:USDT')})
            suggestions = difflib.get_close_matches(family(base), bases, n=5, cutoff=.45)
            contracts = [symbol for symbol, market in markets.items()
                         if symbol.endswith('/USDT:USDT') and family(market_base(symbol, market)) in suggestions]
            return self._json({'symbol': raw, 'error': f'Контракт {raw} не найден на Binance Futures',
                               'suggestions': contracts[:5]})
        result = dict(await self._analysis_of(selected))
        alternatives = [symbol for symbol in candidates if symbol != selected]
        result['requested_symbol'] = raw
        if alternatives:
            result['alternatives'] = alternatives
        return self._json(result)

    async def _pinned(self, request):
        """The pinned coins' analysis, always (CONFIG.exchange.pinned_bases that are in the universe)."""
        want = CONFIG.exchange.pinned_bases
        syms = [s for b_ in want for s in self.scanner.market_data if s.split('/')[0] == b_]
        res = await asyncio.gather(*[self._analysis_of(s) for s in syms])
        b = getattr(self.scanner, 'briefing', None)
        total = await asyncio.to_thread(b.outcomes_total, 14) if b is not None else {}
        return self._json({'coins': [r for r in res if not r.get('error')], 'ts': time.time(), 'outcomes': total})

    async def _briefing_card(self, request):
        """The briefing card of one coin as it would be sent now (PNG), for checking - nothing is posted (local only)."""
        if not self._local(request):
            return web.Response(text='local only', status=403)
        b = getattr(self.scanner, 'briefing', None)
        if b is None:
            return web.Response(text='briefing off', status=404)
        base = request.query.get('symbol', 'BTC').upper()
        cards = await asyncio.to_thread(b.cards, 'Проверка')
        for png, cap in cards:
            if f"<b>{base}</b>" in cap:
                return web.Response(body=png, content_type='image/png')
        return web.Response(text=f'no card for {base}', status=404)

    async def _briefing(self, request):
        """The briefing as it would be sent now (briefing.py), as text: ?send=1 also posts it to Telegram (local
        requests only: a public dashboard must not let anyone post to the owner's channel or render charts on demand)."""
        if not self._local(request):
            return web.Response(text='local only', status=403)
        b = getattr(self.scanner, 'briefing', None)
        if b is None:
            return web.Response(text='briefing off', status=404)
        kind = request.query.get('kind', 'brief')
        text = await asyncio.to_thread(b.recap) if kind == 'recap' else await asyncio.to_thread(b.briefing, 'Сводка')
        if request.query.get('send') == '1':
            if kind == 'recap':
                self.scanner.notifier.post(text, 'briefing')
            else:
                for png, cap in await asyncio.to_thread(b.cards, 'Сводка'):
                    self.scanner.notifier.post_photo(png, cap)
        return web.Response(text=text, content_type='text/plain', charset='utf-8')

    async def _debug(self, request):
        """Internal state of one coin (verification against the exchanges' own REST numbers); local requests only."""
        if not self._local(request):
            return web.Response(text='local only', status=403)
        from flow import BUY, LIQ_LONG, LIQ_SHORT, SELL
        symbol = request.query.get('symbol', '')
        f = self.scanner.fetcher
        if not symbol:
            # the local order books: synced, size, sequence re-syncs, buffered events (depth.py)
            return self._json({'books': {s: {'synced': b.synced, 'levels': len(b.bids) + len(b.asks),
                                             'resyncs': b.resyncs, 'buffer': len(b.buffer),
                                             'pending': b.pending is not None, 'heat': len(b.heat),
                                             'bands': len(b.bands)}
                                         for s, b in f.depth.books.items()}})
        md = self.scanner.market_data.get(symbol)
        if md is None:
            return self._json({'error': f'unknown symbol {symbol}'})
        now = time.time()
        row = f.flow.rows.get(symbol)
        flows = {}
        for venue, vf in f.flow.venues.items():
            if row is None:
                continue
            flows[venue] = {w: {name: float(vf.window(field, sec, int(now))[row])
                                for name, field in (('buy', BUY), ('sell', SELL), ('liq_long', LIQ_LONG),
                                                    ('liq_short', LIQ_SHORT))}
                            for w, sec in (('60s', 60), ('5m', 300))}
            # The last 5 CLOSED minutes, [start, start+60s) each: comparable 1:1 with the venues' 1m candles
            last_min = int(now) // 60 * 60
            flows[venue]['minutes'] = [
                [(last_min - 60 * k) * 1000,
                 float(vf.range_sum(BUY, last_min - 60 * k, last_min - 60 * (k - 1), int(now))[row]),
                 float(vf.range_sum(SELL, last_min - 60 * k, last_min - 60 * (k - 1), int(now))[row])]
                for k in range(5, 0, -1)]
        derivs = {v: {'oi_usd': s.oi_usd, 'funding_8h': s.funding_8h, 'mark': s.mark,
                      'age_sec': (now * 1000 - s.ts) / 1000 if s.ts else None, 'samples': len(s.samples),
                      # audit N18: each field's own age (the shared one is the newest of any field)
                      'oi_age_sec': (now * 1000 - s.oi_ts) / 1000 if s.oi_ts else None,
                      'funding_age_sec': (now * 1000 - s.funding_ts) / 1000 if s.funding_ts else None,
                      'oi_5m_ago': next((x[1] for x in reversed(s.samples) if x[0] <= now * 1000 - 300_000), None)}
                  for v, s in f.venue_derivs.get(symbol, {}).items()}
        whales, notable = f.whales.thresholds(symbol)
        hist = f.whales.hist.get(symbol)
        mapping = {v: {'native': m.native, 'multiplier': m.multiplier, 'contract_value': m.contract_value,
                       'verified': m.verified} for v, m in f.symbol_map.by_key.get(symbol, {}).items()}
        return self._json({
            'symbol': symbol, 'price': self.scanner._price_of(symbol), 'mapping': mapping,
            'flows': flows, 'derivs': derivs, 'deriv_snapshot': f.deriv_snapshot(symbol),
            'binance_oi_samples': [list(x) for x in list(md.oi_samples)[-6:]], 'tier0': md.tier0,
            # stream histories (seeded from REST at start-up): sizes and spans in minutes
            'history': {'oi_samples': len(md.oi_samples),
                        'oi_span_min': (md.oi_samples[-1][0] - md.oi_samples[0][0]) / 60_000 if len(md.oi_samples) > 1 else 0,
                        'minute_klines': len(md.minute_klines), 'spot_minute_klines': len(md.spot_minute_klines),
                        'ticker_samples': len(md.ticker_samples), 'h1': len(md.h1), 'h4': len(md.h4), 'd1': len(md.d1),
                        'w1': len(md.w1), 'htf_klines': len(md.htf_klines)},
            # the level map the plans read: its source and the count per level kind
            'map': {'full': symbol in self.scanner._level_raw, 'quick': symbol in self.scanner._quick_raw,
                    'kinds': dict(__import__('collections').Counter(
                        l.kind for l in (self.scanner._level_raw.get(symbol) or self.scanner._quick_raw.get(symbol) or [])))},
            'whale_size': whales, 'notable_size': notable, 'hist_total': float(hist.sum()) if hist is not None else 0,
            'whale_records': [list(r) for r in list(f.whales.whales.get(symbol, ()))[-200:]],
            'whale_flow_5m': f.whales.flow(symbol, 300), 'cluster': f.whales.cluster(symbol),
            'sweeps_seen_total': f.whales.sweeps_seen,
            'liq_events': [list(e) for e in list(md.liq_events)[-25:]],
            'depth': f.depth.metrics(symbol), 'walls_ended': f.depth.wall_history(symbol), 'book_levels': (len(f.depth.books[symbol].bids), len(f.depth.books[symbol].asks))
            if symbol in f.depth.books else None,
            'funding_rate': md.funding_rate, 'mark': md.mark_price, 'index': md.index_price,
        })

    async def _anomaly_stats(self, request):
        hours = self._hours(request, 'hours', 24.0, 24.0 * 31)
        include_degraded = request.query.get('include_degraded', '').lower() in ('1', 'true', 'yes')
        return self._json(await asyncio.to_thread(self.reader.anomaly_stats, hours, include_degraded))

    async def _stats(self, request):
        days = self._hours(request, 'days', None, 90.0)
        include_degraded = request.query.get('include_degraded', '').lower() in ('1', 'true', 'yes')
        key = (days, include_degraded)
        cached = self._stats_html_cache.get(key)
        if cached is not None:
            self._stats_html_cache.move_to_end(key)
            return web.Response(text=cached, content_type='text/html')
        task = self._stats_tasks.get(key)
        if task is None or task.done():
            task = asyncio.create_task(asyncio.to_thread(self.reader.stats_html, days, include_degraded),
                                       name='webui-stats-report')
            self._stats_tasks[key] = task
        try:
            html = await asyncio.wait_for(asyncio.shield(task), timeout=8.0)
        except asyncio.TimeoutError:
            return web.Response(text='<html><body><p>Статистика рассчитывается. Обновите страницу через несколько секунд.</p></body></html>',
                                content_type='text/html', status=202)
        if self._stats_tasks.get(key) is task:
            self._stats_tasks.pop(key, None)
        self._stats_html_cache[key] = html
        self._stats_html_cache.move_to_end(key)
        while len(self._stats_html_cache) > 16:
            self._stats_html_cache.popitem(last=False)
        return web.Response(text=html, content_type='text/html')
