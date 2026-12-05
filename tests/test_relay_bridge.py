import os
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from cogs import ai_reply as ar
from cogs.ai_reply import AIReply
from cogs.relay_bridge import (OpsError, RelayBridge, RelayQueue, RelayService,
                               key_matches, kyote_attachment_payload,
                               kyote_create_content, kyote_create_payload)


def make_item(event_id="100", **overrides):
    item = {
        "event_id": event_id,
        "guild_id": "1",
        "channel_id": "5",
        "author_id": "7",
        "author": "質問者",
        "content": "天気は？",
        "created_at": "2026-11-30T23:00:00+09:00",
        "context": [],
    }
    item.update(overrides)
    return item


class KeyMatchesTests(unittest.TestCase):
    def test_correct_key(self):
        self.assertTrue(key_matches("secret", "secret"))

    def test_wrong_key(self):
        self.assertFalse(key_matches("wrong", "secret"))

    def test_missing_key(self):
        self.assertFalse(key_matches(None, "secret"))
        self.assertFalse(key_matches("", "secret"))
        self.assertFalse(key_matches("secret", ""))
        self.assertFalse(key_matches("secret", None))


class RelayQueueTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.path = Path(self.tmp.name) / "relay_queue.json"
        self.queue = RelayQueue(self.path)

    def tearDown(self):
        self.tmp.cleanup()

    async def test_enqueue_dedupes_by_event_id(self):
        self.assertTrue(await self.queue.enqueue(make_item()))
        self.assertFalse(await self.queue.enqueue(make_item()))
        self.assertTrue(self.queue.has_pending())

    async def test_claim_moves_to_processing_oldest_first(self):
        await self.queue.enqueue(make_item("1"))
        await self.queue.enqueue(make_item("2"))
        await self.queue.enqueue(make_item("3"))
        claimed = await self.queue.claim(2)
        self.assertEqual([item["event_id"] for item in claimed], ["1", "2"])
        self.assertTrue(all(item["state"] == "processing" for item in claimed))
        self.assertTrue(self.queue.has_pending())   # 3 がまだ pending
        rest = await self.queue.claim(10)
        self.assertEqual([item["event_id"] for item in rest], ["3"])
        self.assertFalse(self.queue.has_pending())

    async def test_claim_limit_is_capped(self):
        for i in range(12):
            await self.queue.enqueue(make_item(str(i)))
        claimed = await self.queue.claim(100)
        self.assertEqual(len(claimed), 10)

    async def test_expired_lease_returns_to_pending(self):
        await self.queue.enqueue(make_item())
        await self.queue.claim(1)
        self.queue._items["100"]["claimed_at"] = time.time() - 10000
        claimed = await self.queue.claim(1)
        self.assertEqual([item["event_id"] for item in claimed], ["100"])

    async def test_complete_only_from_processing(self):
        await self.queue.enqueue(make_item())
        self.assertIsNone(await self.queue.complete("100", "555"))
        await self.queue.claim(1)
        done = await self.queue.complete("100", "555")
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["result_message_id"], "555")
        self.assertIsNone(await self.queue.complete("100", "556"))

    async def test_silent_marks_done_with_flag(self):
        await self.queue.enqueue(make_item())
        await self.queue.claim(1)
        done = await self.queue.silent("100")
        self.assertEqual(done["state"], "done")
        self.assertTrue(done["silent"])

    async def test_release_returns_to_pending(self):
        await self.queue.enqueue(make_item())
        await self.queue.claim(1)
        released = await self.queue.release("100")
        self.assertEqual(released["state"], "pending")
        claimed = await self.queue.claim(1)
        self.assertEqual([item["event_id"] for item in claimed], ["100"])

    async def test_close_for_fallback(self):
        await self.queue.enqueue(make_item("1"))
        await self.queue.enqueue(make_item("2"))
        await self.queue.claim(1)   # 1 は processing、2 は pending
        self.assertEqual((await self.queue.close("1", "fallback_done"))["state"],
                         "fallback_done")
        self.assertEqual((await self.queue.close("2", "fallback_done"))["state"],
                         "fallback_done")
        self.assertIsNone(await self.queue.close("1", "fallback_done"))

    async def test_persistence_across_instances(self):
        await self.queue.enqueue(make_item())
        reopened = RelayQueue(self.path)
        self.assertTrue(reopened.has_pending())
        claimed = await reopened.claim(1)
        self.assertEqual(claimed[0]["content"], "天気は？")


class RelayServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.queue = RelayQueue(Path(self.tmp.name) / "relay_queue.json")
        self.posted = []

        async def poster(item, text, reaction):
            self.posted.append((item, text, reaction))
            return "555"

        self.service = RelayService(self.queue, poster)

    def tearDown(self):
        self.tmp.cleanup()

    async def enqueue_and_claim(self):
        await self.queue.enqueue(make_item())
        items = await self.service.fetch_queue(10)
        self.assertEqual(len(items), 1)
        return items[0]

    async def test_flag(self):
        self.assertEqual(await self.service.flag(), {"pending": False})
        await self.queue.enqueue(make_item())
        self.assertEqual(await self.service.flag(), {"pending": True})

    async def test_fetch_queue_returns_public_fields_only(self):
        item = await self.enqueue_and_claim()
        self.assertEqual(item["event_id"], "100")
        self.assertEqual(item["content"], "天気は？")
        self.assertEqual(item["kind"], "mention")
        self.assertEqual(item["payload"], {})
        self.assertNotIn("enqueued_at", item)
        self.assertNotIn("state", item)

    async def test_fetch_queue_returns_kyote_payload(self):
        payload = kyote_create_payload(
            scenario="化石を落とす話", section="第3問", difficulty="難",
            image=True, daily_pool=True, guild_id=1, channel_id=5,
            author_id=7, author="質問者", created_at="2026-12-05T10:00:00+09:00")
        await self.queue.enqueue(make_item(
            "200", kind="kyote_create", payload=payload,
            content=kyote_create_content(payload)))
        items = await self.service.fetch_queue(10)
        self.assertEqual(items[0]["kind"], "kyote_create")
        self.assertEqual(items[0]["payload"]["scenario"], "化石を落とす話")
        self.assertTrue(items[0]["content"].startswith("[[KYOTE_CREATE]] "))

    def test_kyote_attachment_payload(self):
        payload = kyote_attachment_payload(
            1, filename="bgm.mp3", url="https://example.invalid/bgm.mp3",
            size=123, content_type="audio/mpeg")
        self.assertEqual(payload["index"], 1)
        self.assertEqual(payload["filename"], "bgm.mp3")
        with self.assertRaises(ValueError):
            kyote_attachment_payload(
                1, filename="note.txt", url="https://example.invalid/note.txt",
                size=123, content_type="text/plain")
        with self.assertRaises(ValueError):
            kyote_attachment_payload(
                1, filename="big.mp3", url="https://example.invalid/big.mp3",
                size=9 * 1024 * 1024, content_type="audio/mpeg")

    def test_kyote_payload_defaults(self):
        payload = kyote_create_payload(
            scenario="  テスト  ", section=None, difficulty=None,
            image=False, daily_pool=True, guild_id=None, channel_id=5,
            author_id=7, author="質問者", created_at="2026-12-05T10:00:00+09:00")
        self.assertEqual(payload["scenario"], "テスト")
        self.assertEqual(payload["section"], "auto")
        self.assertEqual(payload["difficulty"], "標準")
        self.assertEqual(payload["guild_id"], "")

    async def test_reply_posts_and_completes(self):
        await self.enqueue_and_claim()
        status, payload = await self.service.reply("100", "晴れです", "🔍")
        self.assertEqual(status, 200)
        self.assertEqual(payload, {"ok": True, "message_id": "555"})
        self.assertEqual(self.posted[0][1], "晴れです")
        self.assertEqual(self.posted[0][2], "🔍")
        self.assertEqual((await self.queue.get("100"))["state"], "done")

    async def test_reply_unknown_event(self):
        status, _ = await self.service.reply("999", "回答")
        self.assertEqual(status, 404)

    async def test_reply_requires_processing(self):
        await self.queue.enqueue(make_item())   # claim していない
        status, payload = await self.service.reply("100", "回答")
        self.assertEqual(status, 409)
        self.assertEqual(payload["state"], "pending")
        self.assertEqual(self.posted, [])

    async def test_reply_rejects_empty_text(self):
        await self.enqueue_and_claim()
        status, _ = await self.service.reply("100", "  ")
        self.assertEqual(status, 400)

    async def test_reply_poster_failure_keeps_processing(self):
        async def failing_poster(item, text, reaction):
            raise RuntimeError("投稿失敗")

        self.service.poster = failing_poster
        await self.enqueue_and_claim()
        status, _ = await self.service.reply("100", "回答")
        self.assertEqual(status, 502)
        self.assertEqual((await self.queue.get("100"))["state"], "processing")

    async def test_silent_and_release(self):
        await self.enqueue_and_claim()
        status, _ = await self.service.silent("100")
        self.assertEqual(status, 200)
        status, _ = await self.service.silent("100")
        self.assertEqual(status, 409)   # 既に done
        status, _ = await self.service.silent("999")
        self.assertEqual(status, 404)

        await self.queue.enqueue(make_item("200"))
        await self.service.fetch_queue(10)
        status, _ = await self.service.release("200")
        self.assertEqual(status, 200)
        self.assertEqual((await self.queue.get("200"))["state"], "pending")


def make_message(content, msg_id=10):
    return SimpleNamespace(
        id=msg_id,
        guild=SimpleNamespace(id=1),
        content=content,
        attachments=[],
        mentions=[SimpleNamespace(id=999, display_name="Pちゃん")],
        mention_everyone=False,
        reference=None,
        author=SimpleNamespace(id=1, bot=False, display_name="質問者"),
        channel=SimpleNamespace(id=5),
        add_reaction=AsyncMock(),
    )


def make_relay(enabled=True):
    return SimpleNamespace(
        enabled=enabled,
        enqueue_mention=AsyncMock(return_value=True),
        mark_fallback_done=AsyncMock(),
    )


def make_cog(relay):
    cog = AIReply.__new__(AIReply)
    cog.bot = SimpleNamespace(
        user=SimpleNamespace(id=999),
        get_cog=lambda name: relay if name == "RelayBridge" else None)
    cog._respond = AsyncMock()
    cog.scheduled = []
    cog._schedule_fallback = lambda message, question: cog.scheduled.append((message, question))
    return cog


class RelayServiceOpsTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.queue = RelayQueue(Path(self.tmp.name) / "relay_queue.json")
        self.service = RelayService(self.queue, AsyncMock(return_value="555"))
        self.executed_with = []

        async def executor(item, operations):
            self.executed_with.append((item, operations))
            return 2, []

        self.executor = executor

    def tearDown(self):
        self.tmp.cleanup()

    async def claim(self):
        await self.queue.enqueue(make_item())
        await self.service.fetch_queue(10)

    async def test_ops_executes_and_closes_item(self):
        await self.claim()
        status, payload = await self.service.ops(
            "100", [{"name": "task_my", "args": {}}], self.executor)
        self.assertEqual(status, 200)
        self.assertEqual(payload["executed"], 2)
        self.assertEqual(payload["rejected"], [])
        item = await self.queue.get("100")
        self.assertEqual(item["state"], "done")

    async def test_ops_unknown_event(self):
        status, _ = await self.service.ops(
            "999", [{"name": "task_my", "args": {}}], self.executor)
        self.assertEqual(status, 404)

    async def test_ops_requires_processing(self):
        await self.queue.enqueue(make_item())   # pending のまま
        status, _ = await self.service.ops(
            "100", [{"name": "task_my", "args": {}}], self.executor)
        self.assertEqual(status, 409)

    async def test_ops_rejects_empty_and_too_many(self):
        await self.claim()
        status, _ = await self.service.ops("100", [], self.executor)
        self.assertEqual(status, 400)
        status, _ = await self.service.ops(
            "100", [{"name": "task_my", "args": {}}] * 7, self.executor)
        self.assertEqual(status, 400)

    async def test_ops_no_valid_operations_keeps_processing(self):
        await self.claim()

        async def none_executor(item, operations):
            return 0, ["bogus"]

        status, payload = await self.service.ops(
            "100", [{"name": "bogus", "args": {}}], none_executor)
        self.assertEqual(status, 400)
        self.assertEqual(payload["rejected"], ["bogus"])
        item = await self.queue.get("100")
        self.assertEqual(item["state"], "processing")

    async def test_ops_executor_ops_error(self):
        await self.claim()

        async def failing(item, operations):
            raise OpsError(503, {"error": "chat operations are unavailable"})

        status, payload = await self.service.ops(
            "100", [{"name": "task_my", "args": {}}], failing)
        self.assertEqual(status, 503)
        self.assertEqual(payload["error"], "chat operations are unavailable")

    async def test_ops_executor_unexpected_error(self):
        await self.claim()

        async def broken(item, operations):
            raise RuntimeError("boom")

        status, _ = await self.service.ops(
            "100", [{"name": "task_my", "args": {}}], broken)
        self.assertEqual(status, 502)


class RelayRoutingTests(unittest.IsolatedAsyncioTestCase):
    async def test_normal_mention_is_enqueued_and_fallback_scheduled(self):
        relay = make_relay(enabled=True)
        cog = make_cog(relay)
        message = make_message("<@999> 天気は？")
        await cog.on_message(message)
        relay.enqueue_mention.assert_awaited_once_with(message, "天気は？")
        self.assertEqual(cog.scheduled, [(message, "天気は？")])
        cog._respond.assert_not_awaited()

    async def test_disabled_relay_is_not_enqueued(self):
        relay = make_relay(enabled=False)
        cog = make_cog(relay)
        message = make_message("<@999> 天気は？")
        await cog.on_message(message)
        relay.enqueue_mention.assert_not_awaited()
        self.assertEqual(cog.scheduled, [(message, "天気は？")])

    async def test_urgent_mention_is_never_enqueued(self):
        relay = make_relay(enabled=True)
        cog = make_cog(relay)
        await cog.on_message(make_message("<@999> すぐに返答して、天気は？"))
        relay.enqueue_mention.assert_not_awaited()
        cog._respond.assert_awaited_once()


class RelayFallbackTests(unittest.IsolatedAsyncioTestCase):
    def make_cog(self, relay, answered_sequence):
        cog = AIReply.__new__(AIReply)
        cog.bot = SimpleNamespace(
            user=SimpleNamespace(id=999),
            get_cog=lambda name: relay if name == "RelayBridge" else None)
        cog._respond = AsyncMock()
        cog._answered_by_bot = AsyncMock(side_effect=answered_sequence)
        return cog

    async def test_groq_fallback_closes_queue_item(self):
        relay = make_relay()
        cog = self.make_cog(relay, [False, True])
        message = make_message("<@999> 天気は？")
        with patch.object(ar, "FALLBACK_DELAY_SECONDS", 0):
            await cog._fallback_later(message, "天気は？")
        cog._respond.assert_awaited_once()
        relay.mark_fallback_done.assert_awaited_once_with(message.id)

    async def test_failed_groq_post_keeps_queue_item_open(self):
        relay = make_relay()
        cog = self.make_cog(relay, [False, False])
        message = make_message("<@999> 天気は？")
        with patch.object(ar, "FALLBACK_DELAY_SECONDS", 0):
            await cog._fallback_later(message, "天気は？")
        relay.mark_fallback_done.assert_not_awaited()


class RelayBridgeSettingsTests(unittest.TestCase):
    def test_reads_settings_from_bot_config(self):
        # faa_botの設定は .env → bot.config 経由（DISCORD_BOT_TOKEN や GROQ_API と同じ）
        with TemporaryDirectory() as tmp:
            queue_path = str(Path(tmp) / "q.json")
            cog = RelayBridge(SimpleNamespace(config={
                "RELAY_KEY": "secret",
                "RELAY_PORT": "9999",
                "RELAY_QUEUE_PATH": queue_path,
            }))
            self.assertEqual(cog.key, "secret")
            self.assertEqual(cog.port, 9999)
            self.assertEqual(str(cog.queue.path), queue_path)

    def test_environ_fallback_and_config_priority(self):
        with TemporaryDirectory() as tmp:
            queue_path = str(Path(tmp) / "q.json")
            env = {"RELAY_KEY": "from-env", "RELAY_QUEUE_PATH": queue_path}
            with patch.dict(os.environ, env, clear=True):
                cog = RelayBridge(SimpleNamespace(config={}))
                self.assertEqual(cog.key, "from-env")
                cog = RelayBridge(SimpleNamespace(config={"RELAY_KEY": "from-config"}))
                self.assertEqual(cog.key, "from-config")

    def test_defaults_without_settings(self):
        with TemporaryDirectory() as tmp:
            queue_path = str(Path(tmp) / "q.json")
            with patch.dict(os.environ, {}, clear=True):
                cog = RelayBridge(SimpleNamespace(
                    config={"RELAY_QUEUE_PATH": queue_path}))
                self.assertEqual(cog.key, "")
                self.assertEqual(cog.port, 8080)


if __name__ == "__main__":
    unittest.main()
