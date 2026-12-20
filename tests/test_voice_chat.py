import asyncio
import io
import json
import time
import unittest
import wave
from array import array
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from cogs.relay_bridge import (
    RelayBridge,
    affinity_tone_instruction,
    VoiceQueue,
    VoiceService,
    parse_voice_reply_output,
)
from cogs.voice_chat import (
    PLAYBACK_FRAME_BYTES,
    OpusPacketSource,
    PcmAudioSource,
    parse_ogg_opus_packets,
    UtteranceSegmenter,
    VoiceChat,
    extract_pcm48_stereo,
    pcm48_stereo_to_wav16k,
)


def pcm_chunk(seconds=0.1, amplitude=1000):
    """48kHzステレオ16bit PCMの塊（左右同じ値）。"""
    frames = int(48000 * seconds)
    samples = array("h", [amplitude, amplitude] * frames)
    return samples.tobytes()


def make_job(job_id="job-1", session_id="session-1", **overrides):
    job = {
        "job_id": job_id,
        "session_id": session_id,
        "guild_id": "1",
        "channel_id": "5",
        "voice_channel_id": "5",
        "author_id": "7",
        "author": "話者",
        "format": "wav16k",
        "created_at": "2026-12-20T13:00:00+09:00",
        "expires_at": time.time() + 60,
        "expires_at_iso": "2026-12-20T13:01:00+09:00",
    }
    job.update(overrides)
    return job


class SegmenterTests(unittest.TestCase):
    def test_silence_gap_cuts_utterance(self):
        segmenter = UtteranceSegmenter()
        self.assertIsNone(segmenter.feed("7", "話者", pcm_chunk(0.5), now=100.0))
        self.assertIsNone(segmenter.tick(now=100.5))   # 無音0.5秒では切れない
        utterance = segmenter.tick(now=100.9)          # 無音0.8秒超で区切る
        self.assertIsNotNone(utterance)
        self.assertEqual(utterance.speaker_id, "7")
        self.assertAlmostEqual(utterance.duration, 0.5, places=2)

    def test_max_duration_cuts_utterance(self):
        segmenter = UtteranceSegmenter()
        utterance = None
        now = 0.0
        for _ in range(31):
            utterance = segmenter.feed("7", "話者", pcm_chunk(1.0), now=now)
            now += 1.0
            if utterance is not None:
                break
        self.assertIsNotNone(utterance)
        self.assertGreaterEqual(utterance.duration, 30.0)

    def test_simultaneous_speech_keeps_first_speaker(self):
        segmenter = UtteranceSegmenter()
        segmenter.feed("7", "先", pcm_chunk(0.5), now=0.0)
        segmenter.feed("8", "後", pcm_chunk(0.5), now=0.1)
        utterance = segmenter.tick(now=1.0)
        self.assertEqual(utterance.speaker_id, "7")
        self.assertAlmostEqual(utterance.duration, 0.5, places=2)

    def test_silence_frames_and_short_noise_are_dropped(self):
        segmenter = UtteranceSegmenter()
        # 無音フレームは発話にならない
        self.assertIsNone(segmenter.feed("7", "話者", pcm_chunk(0.5, 0), now=0.0))
        self.assertIsNone(segmenter.tick(now=2.0))
        # 短すぎる発話は破棄
        segmenter.feed("7", "話者", pcm_chunk(0.1), now=3.0)
        self.assertIsNone(segmenter.tick(now=4.0))

    def test_silence_gap_inside_utterance_is_kept(self):
        segmenter = UtteranceSegmenter()
        segmenter.feed("7", "話者", pcm_chunk(0.3), now=0.0)
        segmenter.feed("7", "話者", pcm_chunk(0.3, 0), now=0.3)
        segmenter.feed("7", "話者", pcm_chunk(0.3), now=0.6)
        utterance = segmenter.tick(now=1.5)
        self.assertIsNotNone(utterance)
        self.assertAlmostEqual(utterance.duration, 0.9, places=2)

    def test_wav_conversion_is_16k_mono(self):
        wav_bytes = pcm48_stereo_to_wav16k(pcm_chunk(1.0))
        with wave.open(io.BytesIO(wav_bytes), "rb") as wav:
            self.assertEqual(wav.getframerate(), 16000)
            self.assertEqual(wav.getnchannels(), 1)
            self.assertEqual(wav.getsampwidth(), 2)
            self.assertEqual(wav.getnframes(), 16000)


class VoiceQueueTests(unittest.IsolatedAsyncioTestCase):
    async def test_enqueue_dedupes_by_job_id(self):
        queue = VoiceQueue()
        self.assertTrue(await queue.enqueue(make_job(), b"wav"))
        self.assertFalse(await queue.enqueue(make_job(), b"wav"))
        self.assertTrue(queue.has_pending("session-1"))

    async def test_claim_returns_audio_and_caps_limit(self):
        queue = VoiceQueue()
        for i in range(8):
            await queue.enqueue(make_job(f"job-{i}"), b"wav-data")
        claimed = await queue.claim(99, "session-1")
        self.assertEqual(len(claimed), 5)
        self.assertTrue(all(c["audio_base64"] for c in claimed))
        self.assertEqual(claimed[0]["state"], "processing")

    async def test_claim_discards_expired_and_other_session(self):
        queue = VoiceQueue()
        await queue.enqueue(make_job("expired", expires_at=time.time() - 1), b"w")
        await queue.enqueue(make_job("other", session_id="session-2"), b"w")
        await queue.enqueue(make_job("ok"), b"w")
        claimed = await queue.claim(5, "session-1")
        self.assertEqual([c["job_id"] for c in claimed], ["ok"])
        self.assertEqual((await queue.get("expired"))["state"], "discarded")
        self.assertEqual((await queue.get("other"))["state"], "discarded")

    async def test_discard_session_and_fail_transition(self):
        queue = VoiceQueue()
        await queue.enqueue(make_job("a"), b"w")
        await queue.enqueue(make_job("b"), b"w")
        await queue.claim(1, "session-1")
        failed = await queue.fail("a", "stt error")
        self.assertEqual(failed["state"], "failed")
        self.assertEqual(await queue.discard_session("session-1"), 1)
        self.assertEqual((await queue.get("b"))["state"], "discarded")
        self.assertFalse(queue.has_pending("session-1"))


class VoiceServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.queue = VoiceQueue()
        self.played = []
        self.notices = []
        self.finished = []
        self.session_id = "session-1"

        async def play(item, filename, data):
            self.played.append((item["job_id"], filename, data))
            return True

        async def notify(item, text):
            self.notices.append((item["job_id"], text))

        async def reply_generator(payload):
            return "進捗しなさい！"

        self.service = VoiceService(
            self.queue, play, notify,
            lambda: self.session_id, reply_generator,
            on_job_finished=self.finished.append)

    async def _enqueue_and_claim(self, job=None):
        status, _ = await self.service.enqueue_job(job or make_job(), b"wav")
        self.assertEqual(status, 200)
        claimed = await self.service.fetch_queue(5)
        self.assertEqual(len(claimed), 1)
        return claimed[0]

    async def test_flag_reports_pending_and_session(self):
        flag = await self.service.flag()
        self.assertEqual(flag, {"pending": False, "session_active": True, "opus_upload": True})
        await self.service.enqueue_job(make_job(), b"wav")
        flag = await self.service.flag()
        self.assertEqual(flag, {"pending": True, "session_active": True, "opus_upload": True})
        self.session_id = None
        flag = await self.service.flag()
        self.assertEqual(flag, {"pending": False, "session_active": False, "opus_upload": True})

    async def test_enqueue_rejects_other_session_and_duplicates(self):
        status, _ = await self.service.enqueue_job(
            make_job(session_id="session-2"), b"wav")
        self.assertEqual(status, 409)
        status, _ = await self.service.enqueue_job(make_job(), b"wav")
        self.assertEqual(status, 200)
        status, payload = await self.service.enqueue_job(make_job(), b"wav")
        self.assertEqual(status, 200)
        self.assertTrue(payload["duplicate"])

    async def test_deliver_audio_plays_and_completes(self):
        await self._enqueue_and_claim()
        status, _ = await self.service.deliver_audio(
            "job-1", "reply.wav", b"audio")
        self.assertEqual(status, 200)
        # 再生はバックグラウンド。完了を待ってから状態を確認する
        await asyncio.gather(*self.service._play_tasks)
        self.assertEqual(self.played[0][0], "job-1")
        self.assertEqual((await self.queue.get("job-1"))["state"], "done")
        # 二重の音声返却は受理しない
        status, _ = await self.service.deliver_audio(
            "job-1", "reply.wav", b"audio")
        self.assertEqual(status, 409)

    async def test_deliver_audio_not_played_for_other_session(self):
        await self._enqueue_and_claim()
        self.session_id = "session-2"  # leave→再joinでセッションが変わった
        status, _ = await self.service.deliver_audio(
            "job-1", "reply.wav", b"audio")
        self.assertEqual(status, 409)
        self.assertEqual(self.played, [])
        self.assertEqual((await self.queue.get("job-1"))["state"], "discarded")

    async def test_deliver_audio_not_played_when_expired(self):
        await self._enqueue_and_claim()
        self.queue._items["job-1"]["expires_at"] = time.time() - 1
        status, _ = await self.service.deliver_audio(
            "job-1", "reply.wav", b"audio")
        self.assertEqual(status, 409)
        self.assertEqual(self.played, [])
        self.assertEqual((await self.queue.get("job-1"))["state"], "discarded")

    async def test_fail_marks_failed_and_notifies(self):
        await self._enqueue_and_claim()
        status, _ = await self.service.fail("job-1", "synthesis error")
        self.assertEqual(status, 200)
        self.assertEqual((await self.queue.get("job-1"))["state"], "failed")
        self.assertEqual(len(self.notices), 1)

    async def test_fail_silent_reasons_do_not_notify(self):
        # 無音・期限切れは正常な終了。失敗通知を出さず静かに閉じる
        for reason in ("empty_transcript", "expired"):
            await self._enqueue_and_claim(make_job(f"job-{reason}"))
            status, _ = await self.service.fail(f"job-{reason}", reason)
            self.assertEqual(status, 200)
            self.assertEqual(
                (await self.queue.get(f"job-{reason}"))["state"], "failed")
        self.assertEqual(self.notices, [])
        # 通知は出さなくても処理中フラグ解放は必ず行う
        # （解放しないと次の発話が捨てられ続ける）
        self.assertEqual(
            self.finished,
            ["job-empty_transcript", "job-expired"])

    async def test_reply_validates_session_and_history(self):
        status, payload = await self.service.reply({
            "session_id": "session-1",
            "speaker": {"speaker_id": "7", "speaker_name": "話者"},
            "history": [{"speaker_id": "7", "speaker_name": "話者",
                         "text": "前の発言"}],
            "text": "こんにちは",
        })
        self.assertEqual(status, 200)
        self.assertEqual(payload["reply_text"], "進捗しなさい！")
        # 旧形式（文字列だけ）の生成器では muse_task は None
        self.assertIsNone(payload["muse_task"])
        status, _ = await self.service.reply({
            "session_id": "session-2", "speaker": {}, "history": [],
            "text": "こんにちは",
        })
        self.assertEqual(status, 409)


class VoiceHandlerAuthTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        bot = SimpleNamespace(config={"VOICE_KEY": "voice-secret"})
        self.cog = RelayBridge(bot)
        self.cog.voice_enabled = True

    def test_voice_authorized(self):
        ok = SimpleNamespace(headers={"X-Voice-Key": "voice-secret"})
        ok_tts_header = SimpleNamespace(headers={"X-Tts-Key": "voice-secret"})
        ng = SimpleNamespace(headers={"X-Voice-Key": "wrong"})
        ng_tts_header = SimpleNamespace(headers={"X-Tts-Key": "wrong"})
        none = SimpleNamespace(headers={})
        self.assertTrue(self.cog._voice_authorized(ok))
        self.assertTrue(self.cog._voice_authorized(ok_tts_header))
        self.assertFalse(self.cog._voice_authorized(ng))
        self.assertFalse(self.cog._voice_authorized(ng_tts_header))
        self.assertFalse(self.cog._voice_authorized(none))

    def test_voice_key_takes_priority_over_tts_key(self):
        bot = SimpleNamespace(config={"VOICE_KEY": "voice-secret",
                                       "TTS_KEY": "tts-secret"})
        cog = RelayBridge(bot)
        self.assertEqual(cog.voice_key, "voice-secret")
        tts_value = SimpleNamespace(headers={"X-Tts-Key": "tts-secret"})
        self.assertFalse(cog._voice_authorized(tts_value))

    def test_tts_key_fallback_when_voice_key_unset(self):
        bot = SimpleNamespace(config={"TTS_KEY": "tts-secret"})
        cog = RelayBridge(bot)
        self.assertEqual(cog.voice_key, "tts-secret")
        ok = SimpleNamespace(headers={"X-Tts-Key": "tts-secret"})
        ok_voice_header = SimpleNamespace(headers={"X-Voice-Key": "tts-secret"})
        ng = SimpleNamespace(headers={"X-Tts-Key": "wrong"})
        self.assertTrue(cog._voice_authorized(ok))
        self.assertTrue(cog._voice_authorized(ok_voice_header))
        self.assertFalse(cog._voice_authorized(ng))

    async def test_queue_and_reply_require_auth(self):
        request = SimpleNamespace(headers={}, query={}, remote="127.0.0.1")
        self.assertEqual((await self.cog._handle_voice_queue(request)).status, 401)
        self.assertEqual((await self.cog._handle_voice_reply(request)).status, 401)
        self.assertEqual((await self.cog._handle_voice_fail(request)).status, 401)
        self.assertEqual((await self.cog._handle_voice_say(request)).status, 401)

    async def test_flag_is_unauthenticated_and_has_session_active(self):
        request = SimpleNamespace(headers={}, query={}, remote="127.0.0.1")
        response = await self.cog._handle_voice_flag(request)
        self.assertEqual(response.status, 200)
        payload = json.loads(response.text)
        self.assertEqual(payload, {"pending": False, "session_active": False, "opus_upload": True})


class ParseVoiceReplyOutputTests(unittest.TestCase):
    """Groqの構造化出力 {reply_text, muse_task} のパース。"""

    def test_immediate_answer_has_no_muse_task(self):
        reply, task = parse_voice_reply_output(
            '{"reply_text": "進捗しなさい！", "muse_task": null}')
        self.assertEqual(reply, "進捗しなさい！")
        self.assertIsNone(task)

    def test_delegated_request_has_muse_task(self):
        reply, task = parse_voice_reply_output(
            '{"reply_text": "確認します。",'
            ' "muse_task": "今日のニュースを調べて要約して"}')
        self.assertEqual(reply, "確認します。")
        self.assertEqual(task, "今日のニュースを調べて要約して")

    def test_code_fence_and_surrounding_text(self):
        reply, task = parse_voice_reply_output(
            '```json\n{"reply_text": "はい。", "muse_task": "調べて"}\n```')
        self.assertEqual((reply, task), ("はい。", "調べて"))

    def test_empty_and_null_string_muse_task_normalized(self):
        for raw in ('{"reply_text": "はい。", "muse_task": ""}',
                    '{"reply_text": "はい。", "muse_task": "null"}',
                    '{"reply_text": "はい。"}'):
            reply, task = parse_voice_reply_output(raw)
            self.assertEqual(reply, "はい。")
            self.assertIsNone(task)

    def test_parse_failure_falls_back_to_plain_reply(self):
        # JSONでない・壊れている場合は従来通り全文が reply_text
        for raw in ("ただの返答です。", '{"reply_text": "壊れたJSON"',
                    '{"muse_task": "指示だけ"}'):
            reply, task = parse_voice_reply_output(raw)
            self.assertEqual(reply, raw)
            self.assertIsNone(task)


class VoiceReplyStructuredTests(unittest.IsolatedAsyncioTestCase):
    """二段構成: muse_task判定と整形モード（muse_result）。"""

    def _service(self, generator):
        return VoiceService(VoiceQueue(), AsyncMock(return_value=True),
                            AsyncMock(), lambda: "session-1", generator)

    async def test_reply_returns_muse_task(self):
        async def generator(payload):
            self.assertIsNone(payload["muse_result"])
            return {"reply_text": "確認します。",
                    "muse_task": "今日のニュースを調べて要約して"}

        status, payload = await self._service(generator).reply({
            "session_id": "session-1", "speaker": {}, "history": [],
            "text": "今日のニュース教えて"})
        self.assertEqual(status, 200)
        self.assertEqual(payload, {
            "reply_text": "確認します。",
            "muse_task": "今日のニュースを調べて要約して"})

    async def test_format_mode_without_text_forces_no_muse_task(self):
        seen = {}

        async def generator(payload):
            seen.update(payload)
            return {"reply_text": "ニュースの件だけど、晴れだよ。",
                    "muse_task": "余計な指示"}

        status, payload = await self._service(generator).reply({
            "session_id": "session-1", "speaker": {}, "history": [],
            "muse_result": "今日は晴れです（出典略）"})
        self.assertEqual(status, 200)
        self.assertEqual(seen["muse_result"], "今日は晴れです（出典略）")
        self.assertEqual(payload["reply_text"], "ニュースの件だけど、晴れだよ。")
        self.assertIsNone(payload["muse_task"])

    async def test_reply_requires_text_or_muse_result(self):
        service = self._service(AsyncMock(return_value="はい。"))
        status, _ = await service.reply({"session_id": "session-1"})
        self.assertEqual(status, 400)
        status, _ = await service.reply({
            "session_id": "session-1", "muse_result": "x" * 8001})
        self.assertEqual(status, 400)

    async def test_generate_voice_reply_prompts_and_parse(self):
        """Groqへの指示（判定・整形の話題一言）と応答パースの通し。"""
        requests = []
        contents = [
            '{"reply_text": "確認します。", "muse_task": "ニュースを調べて"}',
            "ニュースの件だけど、今日は晴れだよ。",
            "JSONじゃない返答",
        ]

        async def fake_groq(request, speaker_id):
            requests.append(request)
            return {"choices": [{"message": {"content": contents.pop(0)}}]}

        ai = SimpleNamespace(api_key="key", session=object(),
                             model="openai/gpt-oss-20b",
                             deep_model="openai/gpt-oss-120b",
                             _groq=fake_groq)
        bot = SimpleNamespace(
            config={},
            get_cog=lambda name: ai if name == "AIReply" else None)
        cog = RelayBridge(bot)
        base = {"session_id": "session-1",
                "speaker": {"speaker_id": "7", "speaker_name": "話者"},
                "history": []}

        result = await cog._generate_voice_reply(
            {**base, "text": "今日のニュース教えて", "muse_result": None})
        self.assertEqual(result, {"reply_text": "確認します。",
                                  "muse_task": "ニュースを調べて"})
        system = requests[0]["messages"][0]["content"]
        self.assertIn("muse_task", system)
        self.assertIn("即答できない", system)
        # 即時返答は一言で終わらせず100〜150文字目安で充実させる
        self.assertIn("100〜150文字", system)
        self.assertIn("一言で終わらせず", system)
        self.assertIn("今分かる範囲の見通し", system)
        # 話者名は自然な場面で呼び、毎回は呼ばない
        self.assertIn("自然な場面では", system)
        self.assertIn("毎回は呼ばず", system)
        self.assertIn("話者: 今日のニュース教えて",
                      requests[0]["messages"][1]["content"])
        self.assertEqual(requests[0]["model"], "openai/gpt-oss-20b")

        result = await cog._generate_voice_reply(
            {**base, "text": "今日のニュース教えて",
             "muse_result": "今日は晴れです"})
        self.assertEqual(result, {
            "reply_text": "ニュースの件だけど、今日は晴れだよ。",
            "muse_task": None})
        system = requests[1]["messages"][0]["content"]
        # 複数依頼の結果が混線しないよう冒頭に話題の一言を指示する
        self.assertIn("冒頭に話題が分かる一言", system)
        self.assertIn("200文字", system)
        self.assertIn("今日は晴れです",
                      requests[1]["messages"][1]["content"])

        # JSONパース失敗時は従来通り reply_text のみ
        result = await cog._generate_voice_reply(
            {**base, "text": "こんにちは", "muse_result": None})
        self.assertEqual(result, {"reply_text": "JSONじゃない返答",
                                  "muse_task": None})

        # VOICE_GROQ_MODEL でVC即時返答だけ120bへ差し替えられる
        contents.append('{"reply_text": "充実した返答です。", "muse_task": null}')
        bot120 = SimpleNamespace(
            config={"VOICE_GROQ_MODEL": "openai/gpt-oss-120b"},
            get_cog=lambda name: ai if name == "AIReply" else None)
        cog120 = RelayBridge(bot120)
        result = await cog120._generate_voice_reply(
            {**base, "text": "こんにちは", "muse_result": None})
        self.assertEqual(result["reply_text"], "充実した返答です。")
        self.assertEqual(requests[-1]["model"], "openai/gpt-oss-120b")
        # 120bでも即時返答は速さ優先で reasoning_effort=low のまま
        self.assertEqual(requests[-1]["reasoning_effort"], "low")

        # 表示名が取れずIDが来た場合はIDで呼ばせない
        contents.append('{"reply_text": "こんにちは。", "muse_task": null}')
        result = await cog._generate_voice_reply(
            {"session_id": "session-1",
             "speaker": {"speaker_id": "1365224970439098398",
                         "speaker_name": "1365224970439098398"},
             "history": [{"speaker_id": "1365224970439098398",
                          "speaker_name": "1365224970439098398",
                          "text": "前の発話"}],
             "text": "こんにちは", "muse_result": None})
        user_prompt = requests[-1]["messages"][1]["content"]
        self.assertNotIn("1365224970439098398", user_prompt)
        self.assertIn("話者: こんにちは", user_prompt)


class AffinityToneTests(unittest.TestCase):
    """好感度による口調段階（2026-12-20のすけ指示）。"""

    def test_tiers(self):
        self.assertIn("通常の進捗ちゃん口調", affinity_tone_instruction(None))
        self.assertIn("通常の進捗ちゃん口調", affinity_tone_instruction(0))
        self.assertIn("通常の進捗ちゃん口調", affinity_tone_instruction(19))
        self.assertIn("通常の進捗ちゃん口調", affinity_tone_instruction(-19))
        self.assertIn("丁寧に", affinity_tone_instruction(20))
        self.assertIn("丁寧な口調", affinity_tone_instruction(100))
        self.assertIn("丁寧な敬語", affinity_tone_instruction(300))
        self.assertIn("かなり丁寧", affinity_tone_instruction(600))
        self.assertIn("最上級に丁寧", affinity_tone_instruction(1000))
        self.assertEqual(affinity_tone_instruction(1000),
                         affinity_tone_instruction(5000))
        self.assertIn("冷笑的で雑", affinity_tone_instruction(-20))
        self.assertIn("強め", affinity_tone_instruction(-100))
        self.assertIn("最大限に冷笑的", affinity_tone_instruction(-300))
        for points in (-500, -50, 0, 50, 1000):
            text = affinity_tone_instruction(points)
            self.assertIn("事実の正確さ", text)
            self.assertIn("リッチー", text)
        self.assertIn("侮辱", affinity_tone_instruction(-500))


class VoiceSayTests(unittest.IsolatedAsyncioTestCase):
    """/voice/say: セッション一致・不一致・認証・再生直列化。"""

    def setUp(self):
        self.played = []
        self.session_id = "session-1"

        async def play(item, filename, data):
            self.played.append((item["job_id"], item["session_id"],
                                filename, data))
            return True

        self.service = VoiceService(
            VoiceQueue(), play, AsyncMock(),
            lambda: self.session_id, AsyncMock(return_value="はい。"))

    async def test_say_plays_for_current_session(self):
        status, payload = await self.service.say(
            "session-1", "reply.wav", b"audio")
        self.assertEqual(status, 200)
        self.assertTrue(payload["playing"])
        await asyncio.gather(*self.service._play_tasks)
        self.assertEqual(len(self.played), 1)
        self.assertEqual(self.played[0][1:], ("session-1", "reply.wav",
                                               b"audio"))

    async def test_say_discarded_for_other_or_no_session(self):
        status, payload = await self.service.say(
            "session-2", "reply.wav", b"audio")
        self.assertEqual(status, 409)
        self.assertTrue(payload["discarded"])
        self.session_id = None  # セッション終了後
        status, payload = await self.service.say(
            "session-1", "reply.wav", b"audio")
        self.assertEqual(status, 409)
        self.assertTrue(payload["discarded"])
        await asyncio.gather(*self.service._play_tasks)
        self.assertEqual(self.played, [])

    async def test_say_validates_input(self):
        self.assertEqual(
            (await self.service.say("", "reply.wav", b"a"))[0], 400)
        self.assertEqual(
            (await self.service.say("session-1", "reply.txt", b"a"))[0], 400)
        self.assertEqual(
            (await self.service.say("session-1", "reply.wav", b""))[0], 400)

    async def test_say_handler_auth_and_session(self):
        bot = SimpleNamespace(config={"TTS_KEY": "tts-secret"})
        cog = RelayBridge(bot)
        cog.voice_service = self.service
        cog._read_voice_multipart = AsyncMock(
            return_value=({"session_id": "session-1"}, "reply.wav", b"audio"))
        # 認証なしは401（multipartも読まない）
        request = SimpleNamespace(headers={})
        self.assertEqual((await cog._handle_voice_say(request)).status, 401)
        # VOICE_KEY未設定時はTTS_KEYを X-Tts-Key / X-Voice-Key どちらでも受理
        for header in ("X-Tts-Key", "X-Voice-Key"):
            request = SimpleNamespace(headers={header: "tts-secret"})
            self.assertEqual(
                (await cog._handle_voice_say(request)).status, 200)
        await asyncio.gather(*self.service._play_tasks)
        self.assertEqual(len(self.played), 2)
        # セッション不一致は破棄して409
        cog._read_voice_multipart = AsyncMock(
            return_value=({"session_id": "session-2"}, "reply.wav", b"audio"))
        request = SimpleNamespace(headers={"X-Tts-Key": "tts-secret"})
        response = await cog._handle_voice_say(request)
        self.assertEqual(response.status, 409)
        self.assertTrue(json.loads(response.text)["discarded"])

    async def test_playback_is_serialized_across_reply_and_say(self):
        """通常返答の再生中は再返答（say）が順番待ちし、重ならない。"""
        events = []
        gate = asyncio.Event()

        async def play(item, filename, data):
            events.append(("start", item["job_id"]))
            if item["job_id"] == "job-1":
                await gate.wait()
            events.append(("end", item["job_id"]))
            return True

        service = VoiceService(
            VoiceQueue(), play, AsyncMock(), lambda: "session-1",
            AsyncMock(return_value="はい。"))
        await service.enqueue_job(make_job(), b"wav")
        await service.fetch_queue(5)
        status, _ = await service.deliver_audio("job-1", "reply.wav", b"a")
        self.assertEqual(status, 200)
        await asyncio.sleep(0)  # 通常返答の再生開始を待つ
        status, payload = await service.say("session-1", "say1.wav", b"b")
        self.assertEqual(status, 200)
        self.assertTrue(payload["queued"])
        status, _ = await service.say("session-1", "say2.wav", b"c")
        self.assertEqual(status, 200)
        await asyncio.sleep(0.05)
        # 再生中は次が始まっていない（割り込まない）
        self.assertEqual(events, [("start", "job-1")])
        gate.set()
        await asyncio.gather(*service._play_tasks)
        kinds = [kind for kind, _ in events]
        self.assertEqual(kinds, ["start", "end"] * 3)
        self.assertEqual(events[0][1], "job-1")
        self.assertEqual(events[1][1], "job-1")
        # say同士も投入順に再生される
        say_ids = [job for kind, job in events if kind == "start"][1:]
        self.assertEqual(len(set(say_ids)), 2)

    async def test_queued_say_discarded_if_session_ends_while_waiting(self):
        gate = asyncio.Event()
        played = []

        async def play(item, filename, data):
            played.append(item["job_id"])
            await gate.wait()
            return True

        service = VoiceService(
            VoiceQueue(), play, AsyncMock(), lambda: self.session_id,
            AsyncMock(return_value="はい。"))
        await service.say("session-1", "say1.wav", b"a")
        await asyncio.sleep(0)
        await service.say("session-1", "say2.wav", b"b")
        self.session_id = None  # 順番待ち中にセッション終了
        gate.set()
        await asyncio.gather(*service._play_tasks)
        self.assertEqual(len(played), 1)  # 2件目は再生されず破棄


class PlaybackPauseTests(unittest.IsolatedAsyncioTestCase):
    async def test_recording_paused_during_playback(self):
        bot = MagicMock()
        cog = VoiceChat(bot)
        cog.session_id = "session-1"
        cog._dave_ready = True
        paused_during_play = []

        def play(source, after=None):
            paused_during_play.append(cog._recording_paused)
            # 再生中のパケットは録音されない
            user = SimpleNamespace(id=7, bot=False, display_name="話者")
            cog._on_packet(user, SimpleNamespace(pcm=pcm_chunk(0.5)))
            if after is not None:
                after(None)

        vc = MagicMock()
        vc.is_connected.return_value = True
        vc.play.side_effect = play
        cog.voice_client = vc
        item = make_job()
        played = await cog.play_reply(item, "reply.wav", pcm_chunk(0.1))
        self.assertTrue(played)
        self.assertEqual(paused_during_play, [True])
        self.assertFalse(cog._recording_paused)
        self.assertFalse(cog.segmenter.active)

    async def test_play_reply_rejects_other_session_and_expired(self):
        bot = MagicMock()
        cog = VoiceChat(bot)
        cog.session_id = "session-1"
        vc = MagicMock()
        vc.is_connected.return_value = True
        cog.voice_client = vc
        self.assertFalse(await cog.play_reply(
            make_job(session_id="session-2"), "reply.wav", b"audio"))
        self.assertFalse(await cog.play_reply(
            make_job(expires_at=time.time() - 1), "reply.wav", b"audio"))
        vc.play.assert_not_called()

    async def test_play_reply_timeout_releases_recording_pause(self):
        # after が呼ばれないまま止まっても録音停止が続かない
        bot = MagicMock()
        cog = VoiceChat(bot)
        cog.session_id = "session-1"
        cog._active_job_id = "job-1"
        vc = MagicMock()
        vc.is_connected.return_value = True
        vc.play.side_effect = lambda source, after=None: None
        cog.voice_client = vc
        with patch("cogs.voice_chat.PLAYBACK_TIMEOUT_MARGIN_SECONDS", 0.01):
            played = await cog.play_reply(make_job(), "reply.wav",
                                          pcm_chunk(0.01))
        self.assertTrue(played)
        self.assertFalse(cog._recording_paused)
        self.assertIsNone(cog._active_job_id)
        vc.stop.assert_called_once()

    def test_packet_before_dave_ready_is_dropped(self):
        bot = MagicMock()
        cog = VoiceChat(bot)
        cog.session_id = "session-1"
        cog._dave_ready = False
        user = SimpleNamespace(id=7, bot=False, display_name="話者")
        cog._on_packet(user, SimpleNamespace(pcm=pcm_chunk(0.5)))
        self.assertFalse(cog.segmenter.active)
        # 話者不明・空PCMでも落ちない
        cog._dave_ready = True
        cog._on_packet(None, SimpleNamespace(pcm=pcm_chunk(0.5)))
        cog._on_packet(user, SimpleNamespace(pcm=b""))
        self.assertFalse(cog.segmenter.active)


class PcmPlaybackTests(unittest.TestCase):
    """FFmpegなし再生: 48kHzステレオPCM WAVをそのまま流す。"""

    def _wav(self, rate=48000, channels=2, pcm=None):
        buffer = io.BytesIO()
        with wave.open(buffer, "wb") as wav:
            wav.setnchannels(channels)
            wav.setsampwidth(2)
            wav.setframerate(rate)
            wav.writeframes(pcm if pcm is not None else pcm_chunk(0.1))
        return buffer.getvalue()

    def test_extract_pcm_from_wav(self):
        pcm = pcm_chunk(0.1)
        self.assertEqual(extract_pcm48_stereo(self._wav(pcm=pcm)), pcm)

    def test_extract_raw_pcm_passthrough(self):
        pcm = pcm_chunk(0.1)
        self.assertEqual(extract_pcm48_stereo(pcm), pcm)

    def test_extract_converts_24k_mono_to_48k_stereo(self):
        mono = array("h", [100, -200, 300]).tobytes()
        out = array("h")
        out.frombytes(extract_pcm48_stereo(
            self._wav(rate=24000, channels=1, pcm=mono)))
        self.assertEqual(list(out),
                         [100, 100, 100, 100, -200, -200, -200, -200,
                          300, 300, 300, 300])

    def test_extract_rejects_wrong_format_wav(self):
        with self.assertRaises(ValueError):
            extract_pcm48_stereo(self._wav(rate=16000, channels=1,
                                           pcm=b"\x00\x00" * 1600))

    def test_source_reads_20ms_frames_and_pads_tail(self):
        source = PcmAudioSource(pcm_chunk(0.05))  # 9600バイト
        frames = []
        while True:
            frame = source.read()
            if not frame:
                break
            frames.append(frame)
        self.assertEqual([len(f) for f in frames],
                         [PLAYBACK_FRAME_BYTES] * 3)
        self.assertFalse(source.is_opus())
        self.assertEqual(source.read(), b"")


def ogg_page(packets, sequence=0):
    """テスト用に最小のOggページを組み立てる（CRCは検証されない）。"""
    segments = []
    body = bytearray()
    for packet in packets:
        body += packet
        remaining = len(packet)
        while remaining >= 255:
            segments.append(255)
            remaining -= 255
        segments.append(remaining)
    header = (b"OggS" + bytes([0, 0]) + (0).to_bytes(8, "little")
              + (1).to_bytes(4, "little") + sequence.to_bytes(4, "little")
              + (0).to_bytes(4, "little") + bytes([len(segments)])
              + bytes(segments))
    return header + bytes(body)


class OpusPlaybackTests(unittest.TestCase):
    """Ogg Opusを分解してパケットのまま流す（再エンコードなし）。"""

    def _ogg_opus(self, frames):
        head = b"OpusHead" + bytes([1, 1]) + (312).to_bytes(2, "little") \
            + (24000).to_bytes(4, "little") + (0).to_bytes(2, "little") \
            + bytes([0])
        tags = b"OpusTags" + (0).to_bytes(4, "little") \
            + (0).to_bytes(4, "little")
        return ogg_page([head, tags], 0) + ogg_page(frames, 1)

    def test_parse_strips_headers_and_keeps_packets(self):
        frames = [bytes([0x78, 1, 2, 3]), bytes([0x78, 4, 5])]
        self.assertEqual(
            parse_ogg_opus_packets(self._ogg_opus(frames)), frames)

    def test_parse_packet_spanning_segments(self):
        frame = bytes([0x78]) + b"x" * 600
        self.assertEqual(
            parse_ogg_opus_packets(self._ogg_opus([frame])), [frame])

    def test_parse_rejects_non_ogg(self):
        with self.assertRaises(ValueError):
            parse_ogg_opus_packets(b"RIFF....WAVEfmt ")

    def test_source_reads_packets_and_is_opus(self):
        frames = [b"a", b"bb"]
        source = OpusPacketSource(frames)
        self.assertTrue(source.is_opus())
        self.assertEqual(source.read(), b"a")
        self.assertEqual(source.read(), b"bb")
        self.assertEqual(source.read(), b"")


if __name__ == "__main__":
    unittest.main()
