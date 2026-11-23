"""Immutable process provenance captured once at import time.

The service must be able to distinguish rows written by the code loaded in a
running process from later edits made on disk.  Deployment may provide the
values explicitly; the git fallback is only for local runs and never blocks
startup when the checkout metadata is unavailable.
"""
from __future__ import annotations

import hashlib
import os
import subprocess
from pathlib import Path


def _git(*args: str) -> str | None:
    root = Path(__file__).resolve().parents[1]
    try:
        return subprocess.check_output(
            ['git', '-c', f'safe.directory={root}', *args], stderr=subprocess.DEVNULL, text=True,
            cwd=root, timeout=1,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return None


def _implementation_hash() -> str | None:
    root = Path(__file__).resolve().parents[1]
    try:
        digest = hashlib.sha256()
        for name in ('main.py', 'config.py', 'scanner.py', 'signal_book.py', 'executor.py', 'journal.py',
                     'flow.py', 'fetcher.py', 'indicators.py', 'zones.py', 'scenarios.py', 'scorer.py',
                     'extdata.py', 'macro.py', 'core/provenance.py'):
            path = root / name
            digest.update(name.encode())
            digest.update(path.read_bytes())
        return digest.hexdigest()[:16]
    except OSError:
        return None


def _dirty_value(override: str | None, status: str | None) -> int | None:
    if override is not None:
        value = override.strip().lower()
        if value in {'1', 'true', 'yes', 'on'}:
            return 1
        if value in {'0', 'false', 'no', 'off'}:
            return 0
        return None
    return None if status is None else int(bool(status))


SOURCE_COMMIT = os.environ.get('EDGEHUNTER_SOURCE_COMMIT') or _git('rev-parse', 'HEAD')
_dirty_override = os.environ.get('EDGEHUNTER_SOURCE_DIRTY')
_dirty_status = _git('status', '--porcelain') if _dirty_override is None else None
SOURCE_DIRTY = _dirty_value(_dirty_override, _dirty_status)
IMPLEMENTATION_HASH = os.environ.get('EDGEHUNTER_IMPLEMENTATION_HASH') or _implementation_hash()


def fields() -> dict[str, object]:
    return {
        'source_commit': SOURCE_COMMIT,
        'implementation_hash': IMPLEMENTATION_HASH,
        'source_dirty': SOURCE_DIRTY,
    }
