import sqlite3
import subprocess
import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace
import pytest

from core.source_manifest import VERIFIED_SOURCE_RECORDS
from executor import DemoExecutor
from levels import simulate
from macro import Macro
from strategies import STRATEGIES, SETUPS
from fetcher import DataFetcher, VenueDeriv
from journal import SignalJournal


def test_deploy_precheck_accepts_empty_v2_registry_and_version():
    root = Path(__file__).resolve().parents[1]
    env = dict(__import__('os').environ, EDGEHUNTER_PYTHON=sys.executable)
    result = subprocess.run([str(root / 'deploy' / 'precheck.sh')], cwd=root, text=True,
                            capture_output=True, timeout=30, env=env)
    assert result.returncode == 0, result.stdout + result.stderr


def test_disabled_notifier_does_not_retry_queued_messages():
    from notifier import Notifier

    notifier = Notifier.__new__(Notifier)
    notifier.cfg = SimpleNamespace(enabled=False)
    notifier._outbox = [{'text': 'local fixture', 'chat': 'fixture'}]
    notifier._retry_task = None
    asyncio.run(asyncio.to_thread(notifier.resume))
    assert notifier._retry_task is None
    assert len(notifier._outbox) == 1


def test_v2_registry_has_no_unverified_strategy_fallback():
    assert STRATEGIES == {}
    assert SETUPS == {}
    assert VERIFIED_SOURCE_RECORDS == {}


def test_limit_touch_is_not_a_historical_fill():
    result = simulate(
        {'entry': 100.0, 'sl': 95.0, 'tp1': 105.0, 'tp2': 110.0, 'tp3': 115.0,
         'limit_entry': True},
        1,
        [[0, 100.0, 101.0, 99.0, 100.0, 0.0]],
        use_fill=True,
    )
    assert result['filled'] == 0
    assert result['outcome'] == 'UNSUPPORTED_LIMIT_MODEL'
    assert result['execution_status'] == 'UNSUPPORTED_LIMIT'


def test_macro_pit_uses_latest_release_for_each_observation():
    rows = [(0, 1.0, 100), (0, 2.0, 200), (86_400_000, 3.0, 300)]
    macro = Macro({'us10y': rows}, strict_pit=True)
    assert macro._asof('us10y', 150) == 1.0
    assert macro._asof('us10y', 250) == 2.0
    assert macro._asof('us10y', 350) == 3.0
    assert macro._asof('us10y', 350, back=1) == 2.0


def test_macro_current_two_field_rows_are_unavailable_in_strict_mode():
    macro = Macro({'us10y': [(0, 1.0)]}, strict_pit=True)
    assert macro._asof('us10y', 10_000) is None
    assert macro.features(10_000)['us10y_5d_bp'] is None


def test_executor_is_source_gated_even_if_config_is_changed(monkeypatch, tmp_path):
    monkeypatch.setattr('executor.credentials', lambda: ('key', 'secret'))
    monkeypatch.setattr('executor.STRATEGIES', {})
    demo = DemoExecutor(str(tmp_path / 'demo.sqlite'))
    assert demo.enabled is False


def test_funding_aggregate_keeps_settlement_provenance():
    fetcher = DataFetcher.__new__(DataFetcher)
    settled = VenueDeriv(oi_usd=100.0, funding_8h=0.001, funding_kind='settled', oi_ts=1_000, funding_ts=1_000)
    predicted = VenueDeriv(oi_usd=100.0, funding_8h=0.002, funding_kind='predicted', oi_ts=1_000, funding_ts=1_000)
    fetcher.venue_derivs = {'BTC': {'binance': settled, 'bybit': predicted}}
    result = fetcher._deriv_snapshot('BTC', 2_000)
    assert result['agg_funding_kind'] == 'mixed'
    assert result['agg_funding_observations'] == 2


def test_unmarked_legacy_journal_is_rejected(tmp_path):
    path = tmp_path / 'legacy.sqlite'
    conn = sqlite3.connect(path)
    conn.execute('CREATE TABLE signals (id INTEGER PRIMARY KEY, ts_ms INTEGER, symbol TEXT, group_key TEXT, kind TEXT)')
    conn.execute("INSERT INTO signals(id, ts_ms, symbol, group_key, kind) VALUES (1, 1, 'BTC', 'legacy', 'entry')")
    conn.commit()
    conn.close()
    with pytest.raises(RuntimeError, match='unmarked journal'):
        SignalJournal(str(path))
