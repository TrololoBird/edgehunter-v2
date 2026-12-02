"""Public Grid/DCA analytics worker. Shares the archive and SQLite with the web service."""

import argparse
import asyncio
import logging
import signal
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from config import load_runtime_config
from data.ccxt_transport import MultiExchangeTransport
from screener.grid_dca import GridDcaScreener, ScreenerConfig
from storage.parquet_recorder import read_closed_candles
from storage.sqlite_repo import SQLiteRepo


class ArchiveCandles:
    def __init__(self, path):
        self.path = Path(path)

    def candles(self, symbol, tf, *, as_of_ms, max_items, require_taker_buy_quote=False):
        return read_closed_candles(self.path, symbol, tf, as_of_ms - 70 * 14_400_000, as_of_ms)[-max_items:]


async def run(args):
    settings = load_runtime_config()
    config = ScreenerConfig(
        min_volume_24h_usdt=Decimal(str(settings.grid_dca_min_volume_usdt)),
        max_spread_pct=Decimal(str(settings.grid_dca_max_spread_pct)),
        history_hours=settings.grid_dca_history_hours,
        max_symbols_per_cycle=settings.grid_dca_max_symbols_per_cycle,
        http_concurrency=settings.grid_dca_http_concurrency,
        requests_per_minute_binance=settings.grid_dca_requests_per_minute_binance,
        requests_per_minute_bingx=settings.grid_dca_requests_per_minute_bingx,
        dca_base_order_usdt=Decimal(str(settings.grid_dca_base_order_usdt)),
    )
    async with MultiExchangeTransport(("binanceusdm", "bingx")) as transport:
        feed = SimpleNamespace(transport=transport, store=ArchiveCandles(args.parquet), symbols=tuple(args.symbols))
        repo = SQLiteRepo(args.db)
        worker = GridDcaScreener(config=config, interval_minutes=settings.grid_dca_interval_minutes,
                                 feed=feed, repository=repo, watchlist_enabled=False)
        loop = asyncio.get_running_loop()
        loop.add_signal_handler(signal.SIGTERM, worker.stop)
        loop.add_signal_handler(signal.SIGINT, worker.stop)
        try:
            await worker.run()
        finally:
            await repo.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", required=True)
    parser.add_argument("--parquet", required=True)
    parser.add_argument("symbols", nargs="*")
    asyncio.run(run(parser.parse_args()))
