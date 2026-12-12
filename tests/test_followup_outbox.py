import asyncio
import json
import sqlite3
import time
from contextlib import suppress
from types import SimpleNamespace

import pytest

from delivery.outbox import dispatch_outbox
from delivery.tg_bot import FollowupResult


def seed(repo, *, ids, state="PENDING", malformed=False):
    with sqlite3.connect(repo.db_path) as db:
        db.executemany("""
            INSERT INTO trade_events(id,signal_id,source,kind,track,event_ts_ms,tg_state)
            VALUES (?, 'signal','bingx_vst','ORDER_CANCELLED',?,1,'SENDING')
        """, [(i, str(i)) for i in (1, 2, 3)])
        payload = {"_operation": "followup", "_followup_ids": ids, "text": [] if malformed else "ok"}
        db.execute("INSERT INTO delivery_outbox(id,created_at_ms,payload_json,state) VALUES (1,?,?,?)",
                   (time.time_ns() // 1_000_000, json.dumps(payload), state))


def journal(repo):
    with sqlite3.connect(repo.db_path) as db:
        return dict(db.execute("SELECT id,tg_state FROM trade_events"))


@pytest.mark.parametrize("ids,malformed", [(1, False), ([1, 2], False), ([1], True)])
def test_followup_dispatch_settles_envelope_and_events(repo, ids, malformed):
    seed(repo, ids=ids, malformed=malformed)

    class Bot:
        async def send_trade_followup(self, *, text):
            assert isinstance(text, str)
            return FollowupResult("SENT", message_id=45)

    async def run():
        task = asyncio.create_task(dispatch_outbox(Bot(), repo, SimpleNamespace(), recover_claims=False))
        try:
            async with asyncio.timeout(3):
                while True:
                    with sqlite3.connect(repo.db_path) as db:
                        state, = db.execute("SELECT state FROM delivery_outbox WHERE id=1").fetchone()
                    if state not in {"PENDING", "SENDING"}:
                        return state
                    await asyncio.sleep(.01)
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    expected = "FAILED_PRE_SEND" if malformed else "SENT"
    assert asyncio.run(run()) == expected
    assert journal(repo)[1] == expected
    if ids == [1, 2]:
        assert journal(repo)[2] == "SENT"


def test_startup_recovery_preserves_pending_and_settles_terminal_and_orphan(repo):
    seed(repo, ids=1)
    with sqlite3.connect(repo.db_path) as db:
        db.execute("INSERT INTO delivery_outbox(id,created_at_ms,payload_json,state) VALUES (2,1,?,'AMBIGUOUS')",
                   (json.dumps({"_operation": "followup", "_followup_ids": [2]}),))
    asyncio.run(repo.recover_delivery_claims())
    asyncio.run(repo.get_or_init_followup_watermark(1000))
    assert journal(repo) == {1: "SENDING", 2: "SKIPPED_AMBIGUOUS", 3: "AMBIGUOUS_VERIFY"}
