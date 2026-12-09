import asyncio

from delivery.minute_card import render_zone_breakout_batch, zone_breakout_batches
from delivery.tg_bot import MINUTE_ALERT_TOPIC, TelegramBot
from storage.sqlite_repo import SQLiteRepo


def test_outbox_recovers_interrupted_claims_without_resending(tmp_path):
    async def exercise():
        path = tmp_path / "outbox.db"
        repo = SQLiteRepo(path)
        await repo.initialize()
        await repo.enqueue_delivery({"text": "first"})
        first = await repo.claim_delivery()
        assert first["sending_started_at_ms"] >= first["created_at_ms"]
        await repo.close()

        repo = SQLiteRepo(path)
        try:
            await repo.initialize()
            assert await repo.recover_delivery_claims() == 1
            assert await repo.claim_delivery() is None
            await repo.finish_delivery(first["id"], "SENT")
            await repo.enqueue_delivery({"text": "second"})
            second = await repo.claim_delivery()
            assert await repo.recover_delivery_claims(second["sending_started_at_ms"] - 1) == 0
            assert await repo.recover_delivery_claims(second["sending_started_at_ms"]) == 1
            assert await repo.claim_delivery() is None
            with repo._connection() as db:
                assert [r[0] for r in db.execute("SELECT state FROM delivery_outbox ORDER BY id")] == [
                    "AMBIGUOUS", "AMBIGUOUS",
                ]
        finally:
            await repo.close()

    asyncio.run(exercise())


def test_zone_batch_keeps_true_support_and_false_resistance_separate():
    items = [(("A", "z1"), 500, {"direction": "SHORT", "kind": "DISPLACED", "side": "support"})]
    items.extend(
        ((f"B{i}", "z2"), 510 + i, {"direction": "SHORT", "kind": "RECLAIMED", "side": "resistance"})
        for i in range(5)
    )
    groups = list(zone_breakout_batches(items, now=900, interval=300))
    assert [(key, len(group)) for key, group in groups] == [
        (("DISPLACED", "support"), 1), (("RECLAIMED", "resistance"), 5),
    ]
    (kind, side), group = groups[1]
    text = render_zone_breakout_batch(kind, side, [key[0] for key, _, _ in group], "+3.83%")
    assert "Синхронный ложный пробой сопротивлений" in text and "A" not in text


def test_minute_alerts_enabled_requires_topic_or_explicit_main_flag(monkeypatch):
    for key in (
        "EDGEHUNTER_TG_TOPIC_4",
        "EDGEHUNTER_TG_TOPIC_6",
        "EDGEHUNTER_TG_RADAR_TOPIC_ID",
    ):
        monkeypatch.delenv(key, raising=False)

    bot_disabled = TelegramBot(chat_id="-100123", topic_ids={}, send_minute_alerts_to_main=False)
    assert bot_disabled.minute_alerts_enabled() is False

    bot_main = TelegramBot(chat_id="-100123", topic_ids={}, send_minute_alerts_to_main=True)
    assert bot_main.minute_alerts_enabled() is True

    bot_topic = TelegramBot(chat_id="-100123", topic_ids={MINUTE_ALERT_TOPIC: 42}, send_minute_alerts_to_main=False)
    assert bot_topic.minute_alerts_enabled() is True
