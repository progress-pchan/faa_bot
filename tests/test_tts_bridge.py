import json
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock

from cogs.relay_bridge import (
    TTS_MAX_AUDIO_BYTES,
    RelayBridge,
    TtsModelStore,
    TtsQueue,
    TtsService,
    TtsUserPrefs,
    resolve_style,
    valid_model_names,
    valid_speed_pitch,
)


def make_job(job_id="100", **overrides):
    job = {
        "job_id": job_id,
        "guild_id": "1",
        "channel_id": "5",
        "message_id": "900",
        "author_id": "7",
        "author": "依頼者",
        "text": "こんにちは",
        "style_id": 3,
        "created_at": "2026-12-01T21:00:00+09:00",
    }
    job.update(overrides)
    return job


class TtsQueueTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.path = Path(self.tmp.name) / "tts_queue.json"
        self.queue = TtsQueue(self.path)

    def tearDown(self):
        self.tmp.cleanup()

    async def test_enqueue_dedupes_by_job_id(self):
        self.assertTrue(await self.queue.enqueue(make_job()))
        self.assertFalse(await self.queue.enqueue(make_job()))
        self.assertTrue(self.queue.has_pending())

    async def test_claim_moves_to_processing_oldest_first(self):
        await self.queue.enqueue(make_job("1"))
        await self.queue.enqueue(make_job("2"))
        claimed = await self.queue.claim(1)
        self.assertEqual([c["job_id"] for c in claimed], ["1"])
        self.assertEqual(claimed[0]["state"], "processing")
        # もう1件は pending のまま
        self.assertTrue(self.queue.has_pending())

    async def test_claim_limit_is_capped(self):
        for i in range(8):
            await self.queue.enqueue(make_job(str(i)))
        claimed = await self.queue.claim(99)
        self.assertEqual(len(claimed), 5)

    async def test_expired_lease_returns_to_pending(self):
        await self.queue.enqueue(make_job())
        claimed = await self.queue.claim(1)
        self.queue._items["100"]["claimed_at"] = time.time() - 10000
        reclaimed = await self.queue.claim(1)
        self.assertEqual([c["job_id"] for c in reclaimed], ["100"])

    async def test_complete_only_from_processing(self):
        await self.queue.enqueue(make_job())
        self.assertIsNone(await self.queue.complete("100", "555"))
        await self.queue.claim(1)
        done = await self.queue.complete("100", "555")
        self.assertEqual(done["state"], "done")
        self.assertEqual(done["result_message_id"], "555")

    async def test_fail_only_from_processing(self):
        await self.queue.enqueue(make_job())
        self.assertIsNone(await self.queue.fail("100", "x"))
        await self.queue.claim(1)
        failed = await self.queue.fail("100", "model missing")
        self.assertEqual(failed["state"], "failed")
        self.assertEqual(failed["reason"], "model missing")

    async def test_release_returns_to_pending(self):
        await self.queue.enqueue(make_job())
        await self.queue.claim(1)
        released = await self.queue.release("100")
        self.assertEqual(released["state"], "pending")

    async def test_expire_stale(self):
        await self.queue.enqueue(make_job("old"))
        await self.queue.enqueue(make_job("new"))
        self.queue._items["old"]["enqueued_at"] = time.time() - 10000
        expired = await self.queue.expire_stale()
        self.assertEqual([e["job_id"] for e in expired], ["old"])
        self.assertEqual(self.queue._items["old"]["state"], "failed")
        self.assertTrue(self.queue.has_pending())

    async def test_persistence_across_instances(self):
        await self.queue.enqueue(make_job())
        other = TtsQueue(self.path)
        self.assertTrue(other.has_pending())


class TtsServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.path = Path(self.tmp.name) / "tts_queue.json"
        self.queue = TtsQueue(self.path)
        self.delivered = []
        self.notices = []

        async def deliver(item, filename, data):
            self.delivered.append((item["job_id"], filename, data))
            return "777"

        async def notify(item, text):
            self.notices.append((item["job_id"], text))

        self.service = TtsService(self.queue, deliver, notify)

    def tearDown(self):
        self.tmp.cleanup()

    async def _claimed_job(self):
        await self.queue.enqueue(make_job())
        await self.service.fetch_queue(1)

    async def test_flag(self):
        self.assertEqual(await self.service.flag(), {"pending": False})
        await self.queue.enqueue(make_job())
        self.assertEqual(await self.service.flag(), {"pending": True})

    async def test_fetch_queue_returns_public_fields_only(self):
        await self.queue.enqueue(make_job())
        items = await self.service.fetch_queue(1)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["text"], "こんにちは")
        self.assertEqual(items[0]["style_id"], 3)
        self.assertNotIn("message_id", items[0])
        self.assertNotIn("state", items[0])

    async def test_deliver_audio_posts_and_completes(self):
        await self._claimed_job()
        status, payload = await self.service.deliver_audio(
            "100", "tts.ogg", b"fake-opus")
        self.assertEqual(status, 200)
        self.assertEqual(payload["message_id"], "777")
        self.assertEqual(self.delivered, [("100", "tts.ogg", b"fake-opus")])
        item = await self.queue.get("100")
        self.assertEqual(item["state"], "done")

    async def test_deliver_audio_unknown_job(self):
        status, _ = await self.service.deliver_audio("nope", "a.ogg", b"x")
        self.assertEqual(status, 404)

    async def test_deliver_audio_requires_processing(self):
        await self.queue.enqueue(make_job())
        status, _ = await self.service.deliver_audio("100", "a.ogg", b"x")
        self.assertEqual(status, 409)

    async def test_deliver_audio_rejects_bad_extension(self):
        await self._claimed_job()
        status, _ = await self.service.deliver_audio("100", "a.exe", b"x")
        self.assertEqual(status, 400)

    async def test_deliver_audio_rejects_empty(self):
        await self._claimed_job()
        status, _ = await self.service.deliver_audio("100", "a.ogg", b"")
        self.assertEqual(status, 400)

    async def test_deliver_audio_rejects_too_large(self):
        await self._claimed_job()
        status, _ = await self.service.deliver_audio(
            "100", "a.ogg", b"x" * (TTS_MAX_AUDIO_BYTES + 1))
        self.assertEqual(status, 413)

    async def test_deliver_audio_poster_failure_keeps_processing(self):
        async def broken(item, filename, data):
            raise RuntimeError("discord down")

        service = TtsService(self.queue, broken, AsyncMock())
        await self.queue.enqueue(make_job())
        await service.fetch_queue(1)
        status, _ = await service.deliver_audio("100", "a.ogg", b"x")
        self.assertEqual(status, 502)
        item = await self.queue.get("100")
        self.assertEqual(item["state"], "processing")

    async def test_fetch_queue_includes_speed_and_pitch(self):
        await self.queue.enqueue(make_job(speed=1.5, pitch=0.05))
        items = await self.service.fetch_queue(1)
        self.assertEqual(items[0]["speed"], 1.5)
        self.assertEqual(items[0]["pitch"], 0.05)

    async def test_fetch_queue_speed_pitch_defaults(self):
        await self.queue.enqueue(make_job())
        items = await self.service.fetch_queue(1)
        self.assertEqual(items[0]["speed"], 1.0)
        self.assertEqual(items[0]["pitch"], 0.0)

    async def test_fail_marks_failed_and_notifies(self):
        await self._claimed_job()
        status, _ = await self.service.fail("100", "style not loaded")
        self.assertEqual(status, 200)
        item = await self.queue.get("100")
        self.assertEqual(item["state"], "failed")
        self.assertEqual(len(self.notices), 1)

    async def test_fail_unknown_job(self):
        status, _ = await self.service.fail("nope")
        self.assertEqual(status, 404)

    async def test_expire_stale_notifies(self):
        await self.queue.enqueue(make_job())
        self.queue._items["100"]["enqueued_at"] = time.time() - 10000
        expired = await self.service.expire_stale()
        self.assertEqual(len(expired), 1)
        self.assertEqual(len(self.notices), 1)


class TtsHandlerAuthTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        bot = SimpleNamespace(config={
            "RELAY_KEY": "relay-secret",
            "TTS_KEY": "tts-secret",
            "TTS_QUEUE_PATH": str(Path(self.tmp.name) / "tts_queue.json"),
            "TTS_MODELS_PATH": str(Path(self.tmp.name) / "tts_models.json"),
            "TTS_PREFS_PATH": str(Path(self.tmp.name) / "tts_user_prefs.json"),
            "RELAY_QUEUE_PATH": str(Path(self.tmp.name) / "relay_queue.json"),
        })
        self.cog = RelayBridge(bot)

    def tearDown(self):
        self.tmp.cleanup()

    def test_tts_authorized(self):
        ok = SimpleNamespace(headers={"X-Tts-Key": "tts-secret"})
        ng = SimpleNamespace(headers={"X-Tts-Key": "wrong"})
        none = SimpleNamespace(headers={})
        self.assertTrue(self.cog._tts_authorized(ok))
        self.assertFalse(self.cog._tts_authorized(ng))
        self.assertFalse(self.cog._tts_authorized(none))

    async def test_queue_handler_requires_auth(self):
        request = SimpleNamespace(headers={}, query={}, remote="127.0.0.1")
        response = await self.cog._handle_tts_queue(request)
        self.assertEqual(response.status, 401)

    async def test_queue_handler_returns_claimed_jobs(self):
        await self.cog.tts_queue.enqueue(make_job())
        request = SimpleNamespace(
            headers={"X-Tts-Key": "tts-secret"}, query={}, remote="127.0.0.1")
        response = await self.cog._handle_tts_queue(request)
        self.assertEqual(response.status, 200)
        jobs = json.loads(response.text)
        self.assertEqual(jobs[0]["text"], "こんにちは")


class FakeRequest:
    def __init__(self, headers=None, body=None, query=None):
        self.headers = headers or {}
        self.query = query or {}
        self.remote = "127.0.0.1"
        self._body = body

    async def json(self):
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


class TtsModelTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        bot = SimpleNamespace(config={
            "RELAY_KEY": "relay-secret",
            "TTS_KEY": "tts-secret",
            "TTS_QUEUE_PATH": str(Path(self.tmp.name) / "tts_queue.json"),
            "TTS_MODELS_PATH": str(Path(self.tmp.name) / "tts_models.json"),
            "TTS_PREFS_PATH": str(Path(self.tmp.name) / "tts_user_prefs.json"),
            "RELAY_QUEUE_PATH": str(Path(self.tmp.name) / "relay_queue.json"),
        })
        self.cog = RelayBridge(bot)

    def tearDown(self):
        self.tmp.cleanup()

    def test_valid_model_names(self):
        self.assertEqual(valid_model_names(["0.vvm", "3.vvm", "0.vvm"]),
                         ["0.vvm", "3.vvm"])
        self.assertEqual(valid_model_names([]), [])
        self.assertIsNone(valid_model_names(["../evil.vvm"]))
        self.assertIsNone(valid_model_names(["0.exe"]))
        self.assertIsNone(valid_model_names("0.vvm"))
        self.assertIsNone(valid_model_names(["0.vvm"] * 30))

    def test_store_defaults_and_persistence(self):
        store = self.cog.tts_models
        self.assertEqual(store.snapshot()["desired"], ["0.vvm"])
        self.assertIsNone(store.reported_styles())
        store.set_desired(["0.vvm", "5.vvm"])
        store.set_reported(["0.vvm"], [3, 10, 1], "")
        other = TtsModelStore(store.path)
        self.assertEqual(other.snapshot()["desired"], ["0.vvm", "5.vvm"])
        self.assertEqual(other.reported_styles(), [1, 3, 10])

    async def test_desired_requires_relay_key(self):
        body = {"models": ["1.vvm"]}
        ng = await self.cog._handle_tts_models_desired(
            FakeRequest(headers={"X-Tts-Key": "tts-secret"}, body=body))
        self.assertEqual(ng.status, 401)
        ok = await self.cog._handle_tts_models_desired(
            FakeRequest(headers={"X-Relay-Key": "relay-secret"}, body=body))
        self.assertEqual(ok.status, 200)
        self.assertEqual(self.cog.tts_models.snapshot()["desired"], ["1.vvm"])

    async def test_desired_rejects_invalid_names(self):
        response = await self.cog._handle_tts_models_desired(FakeRequest(
            headers={"X-Relay-Key": "relay-secret"},
            body={"models": ["../../etc/passwd"]}))
        self.assertEqual(response.status, 400)

    async def test_report_requires_tts_key(self):
        body = {"installed": ["0.vvm"], "styles": [3, 10]}
        ng = await self.cog._handle_tts_models_report(
            FakeRequest(headers={"X-Relay-Key": "relay-secret"}, body=body))
        self.assertEqual(ng.status, 401)
        ok = await self.cog._handle_tts_models_report(
            FakeRequest(headers={"X-Tts-Key": "tts-secret"}, body=body))
        self.assertEqual(ok.status, 200)
        self.assertEqual(self.cog.tts_models.reported_styles(), [3, 10])

    async def test_models_get_allows_either_key(self):
        for headers in ({"X-Relay-Key": "relay-secret"},
                        {"X-Tts-Key": "tts-secret"}):
            response = await self.cog._handle_tts_models_get(
                FakeRequest(headers=headers))
            self.assertEqual(response.status, 200)
        response = await self.cog._handle_tts_models_get(FakeRequest())
        self.assertEqual(response.status, 401)


class TtsOptionsTests(unittest.TestCase):
    def test_resolve_style_priority(self):
        self.assertEqual(resolve_style(3, 10), 3)      # 明示指定が最優先
        self.assertEqual(resolve_style(None, 3), 3)    # 次にユーザーの既定
        self.assertEqual(resolve_style(None, None), 10)  # 最後に全体の既定（雨晴はう）

    def test_valid_speed_pitch(self):
        self.assertTrue(valid_speed_pitch(1.0, 0.0))
        self.assertTrue(valid_speed_pitch(0.5, -0.15))
        self.assertTrue(valid_speed_pitch(2.0, 0.15))
        self.assertFalse(valid_speed_pitch(0.4, 0.0))
        self.assertFalse(valid_speed_pitch(2.1, 0.0))
        self.assertFalse(valid_speed_pitch(1.0, 0.16))
        self.assertFalse(valid_speed_pitch(1.0, -0.16))
        self.assertFalse(valid_speed_pitch("x", 0.0))
        self.assertFalse(valid_speed_pitch(None, 0.0))


class TtsUserPrefsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.path = Path(self.tmp.name) / "tts_user_prefs.json"
        self.prefs = TtsUserPrefs(self.path)

    def tearDown(self):
        self.tmp.cleanup()

    def test_set_get_and_persistence(self):
        self.assertIsNone(self.prefs.get(42))
        self.prefs.set(42, 3)
        self.assertEqual(self.prefs.get(42), 3)
        self.assertEqual(self.prefs.get("42"), 3)
        other = TtsUserPrefs(self.path)
        self.assertEqual(other.get(42), 3)

    def test_users_are_independent(self):
        self.prefs.set(1, 3)
        self.prefs.set(2, 10)
        self.assertEqual(self.prefs.get(1), 3)
        self.assertEqual(self.prefs.get(2), 10)


if __name__ == "__main__":
    unittest.main()
