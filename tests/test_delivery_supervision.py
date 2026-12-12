import asyncio
import contextlib
import socket

import aiohttp
import uvicorn

from delivery.web_api import create_app
from storage.sqlite_repo import SQLiteRepo


def test_worker_failure_keeps_http_online_and_reports_degraded_health(tmp_path):
    from delivery.service import serve_with_workers

    async def check():
        repo = SQLiteRepo(tmp_path / "delivery.db")
        await repo.initialize()
        await repo.close()
        app = create_app(db_path=repo.db_path, parquet_dir=tmp_path, initialize_db=False, projections_only=True)
        stopping = asyncio.Event()
        async def broken():
            raise ConnectionError("test worker shutdown")

        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            address = f"http://127.0.0.1:{listener.getsockname()[1]}"
            server = uvicorn.Server(uvicorn.Config(app, log_level="critical"))
            server.capture_signals = contextlib.nullcontext  # type: ignore[method-assign]
            task = asyncio.create_task(serve_with_workers(
                lambda: server.serve(sockets=[listener]), {"telegram_polling": broken},
                stopping, app.state.delivery_workers,
            ))
            try:
                async with asyncio.timeout(5):
                    while not server.started:
                        if task.done():
                            task.result()
                        await asyncio.sleep(.01)
                    async with aiohttp.ClientSession() as session, session.get(address + "/api/health") as response:
                        assert response.status == 200
                        health = await response.json()
                    worker = health["delivery_workers"]["telegram_polling"]
                    assert health["delivery_degraded"] is True
                    assert worker["state"] == "degraded"
                    assert worker["last_error_type"] == "ConnectionError"
                    assert not task.done()
            finally:
                stopping.set()
                server.should_exit = True
                await asyncio.wait_for(task, timeout=5)

    asyncio.run(check())


def test_unexpected_http_return_is_a_service_failure():
    import pytest
    from delivery.service import serve_with_workers

    async def check():
        async def unexpected_return():
            pass

        with pytest.raises(RuntimeError, match="without a shutdown request"):
            await serve_with_workers(unexpected_return, {}, asyncio.Event(), {})

    asyncio.run(check())
