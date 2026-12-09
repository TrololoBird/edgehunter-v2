import asyncio

import pytest

from core.types import Candle
from storage.sqlite_repo import SQLiteRepo


@pytest.fixture
def repo(tmp_path):
    repository = SQLiteRepo(tmp_path / "journal.sqlite")
    asyncio.run(repository.initialize())
    yield repository
    asyncio.run(repository.close())


@pytest.fixture
def candle():
    return Candle(60_000, 101, 105, 99, 103, 12, 1200, 610)
