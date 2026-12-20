import asyncio
import io
import json
import time
import unittest
import wave
from array import array
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from cogs.relay_bridge import RelayBridge, VoiceQueue, VoiceService
from cogs.voice_chat import (
    PLAYBACK_FRAME_BYTES,
    PcmAudioSource,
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
            lambda: self.session_id, reply_generator)

    async def _enqueue_and_claim(self, job=None):
        status, _ = await self.service.enqueue_job(job or make_job(), b"wav")
        self.assertEqual(status, 200)
        claimed = await self.service.fetch_queue(5)
        self.assertEqual(len(claimed), 1)
        return claimed[0]

    async def test_flag_reports_pending_and_session(self):
        flag = await self.service.flag()
        self.assertEqual(flag, {"pending": False, "session_active": True})
        await self.service.enqueue_job(make_job(), b"wav")
        flag = await self.service.flag()
        self.assertEqual(flag, {"pending": True, "session_active": True})
        self.session_id = None
        flag = await self.service.flag()
        self.assertEqual(flag, {"pending": False, "session_active": False})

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

    async def test_flag_is_unauthenticated_and_has_session_active(self):
        request = SimpleNamespace(headers={}, query={}, remote="127.0.0.1")
        response = await self.cog._handle_voice_flag(request)
        self.assertEqual(response.status, 200)
        payload = json.loads(response.text)
        self.assertEqual(payload, {"pending": False, "session_active": False})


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


if __name__ == "__main__":
    unittest.main()
