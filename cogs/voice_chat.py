"""Discord VC通話（v0.2.1）: VCに入って発話を聞き、返答音声を再生する。

耳と口だけを担当する。文字起こし・返答生成・音声合成はVM側デーモンと
Bot側の /voice/* キュー（cogs/relay_bridge.py）が担う。

- 受信は discord-ext-voice-recv（DAVE復号対応のPR #54コミット固定）。
  未導入・読み込み失敗でもBot全体は止めず、/voice join でエラーを返す。
- DAVEハンドシェイク完了前（最大5秒、0.1秒間隔で確認）のパケットは破棄。
- 復号・デコード失敗パケット（pcmが空、話者がNone等）はスキップし、
  受信ループを止めない。
- 発話区切りは無音0.8秒・1発話上限30秒。同時発話は最初に区切れた
  ものだけ処理し、処理中の次の発話は破棄する。
- 録音は16kHzモノラルWAVにして /voice キューへ入れる（同一プロセスの
  RelayBridge へ直接渡す。HTTPの POST /voice/enqueue も同じ受け口）。
- 返答音声はVM側のOgg Opus（約40kbps、24kHzモノラルPCM WAVの
  約1/12）を受け取り、Oggページを純Pythonで分解してOpusパケットを
  そのまま流す（is_opus=True、再エンコードなし）。従来の24kHz
  モノラル16bit PCM WAV・48kHzステレオWAVも受け付ける。
  FFmpeg / imageio-ffmpeg は使わない（Wispbyte 1GB diskで
  imageio-ffmpeg のwheel約68MBが入り切らずインストール失敗したため、
  2026-12-20）。
- 返答音声の再生中は録音を一時停止する（自分の声を拾わないため）。
- session_id は join ごとに発行し、expires_at（+60秒）を過ぎたジョブや
  別セッションのジョブは再生しない（判定は relay_bridge 側でも行う）。
"""
from __future__ import annotations

import asyncio
import io
import logging
import math
import threading
import time
import uuid
import wave
from array import array
from dataclasses import dataclass
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import discord
from discord import app_commands
from discord.ext import commands

try:
    from discord.ext import voice_recv
except Exception:  # 未導入でもBot全体を止めない
    voice_recv = None  # type: ignore[assignment]

LOGGER = logging.getLogger(__name__)
JST = ZoneInfo("Asia/Tokyo")

SILENCE_SECONDS = 0.8          # 無音区切り
MAX_UTTERANCE_SECONDS = 30.0   # 1発話の上限
MIN_UTTERANCE_SECONDS = 0.25   # これ未満はノイズとして破棄
JOB_TTL_SECONDS = 60           # ジョブの有効期限（created_at + 60秒）
DAVE_WAIT_SECONDS = 5.0        # DAVEハンドシェイク待ちの上限
DAVE_POLL_SECONDS = 0.1
AUTO_LEAVE_SECONDS = 30.0      # VCが空（Botだけ）になってから自動退出するまで
TICK_SECONDS = 0.1
PLAYBACK_TIMEOUT_MARGIN_SECONDS = 5.0  # 再生完了通知待ちの余裕
PCM_SAMPLE_RATE = 48000        # voice-recv の PCM（48kHzステレオ16bit）
WAV_SAMPLE_RATE = 16000        # SenseVoice入力に合わせる
SILENCE_RMS = 30               # これ未満のRMSは無音フレームとして扱う


# discord.py の AudioSource が要求する形式: 48kHzステレオ16bit PCM、
# 1フレーム = 20ms = 3840バイト。
PLAYBACK_FRAME_BYTES = 48000 * 2 * 2 // 50


def extract_pcm48_stereo(data: bytes) -> bytes:
    """返答音声を48kHzステレオ16bit PCMに変換して取り出す。

    WAVならヘッダを検証する。VMデーモンの現行形式は24kHzモノラル
    （アップロード量を48kHzステレオの1/4にするため）で、48kHz
    ステレオ・48kHzモノラル・24kHzステレオも変換して受け付ける。
    WAVでなければ生PCM（48kHzステレオ）としてそのまま返す。
    それ以外の形式は ValueError（FFmpegなしでは変換できないため）。"""
    if not (data[:4] == b"RIFF" and data[8:12] == b"WAVE"):
        return data
    with wave.open(io.BytesIO(data), "rb") as wav:
        rate, channels = wav.getframerate(), wav.getnchannels()
        if (rate not in (24000, PCM_SAMPLE_RATE) or channels not in (1, 2)
                or wav.getsampwidth() != 2 or wav.getcomptype() != "NONE"):
            raise ValueError(
                "返答音声は24/48kHz・モノラル/ステレオ16bit PCM WAVで"
                f"ある必要があります（実際: {rate}Hz {channels}ch "
                f"{wav.getsampwidth() * 8}bit）")
        pcm = wav.readframes(wav.getnframes())
    if rate == PCM_SAMPLE_RATE and channels == 2:
        return pcm
    samples = array("h")
    samples.frombytes(pcm[: len(pcm) - (len(pcm) % 2)])
    repeat = PCM_SAMPLE_RATE // rate  # 24kHzなら2、48kHzなら1
    out = array("h")
    if channels == 1:
        for sample in samples:
            out.extend([sample, sample] * repeat)
    else:
        for i in range(0, len(samples) - 1, 2):
            out.extend([samples[i], samples[i + 1]] * repeat)
    return out.tobytes()


class PcmAudioSource(discord.AudioSource):
    """48kHzステレオ16bit PCM を20msフレームで流す AudioSource。

    FFmpegPCMAudio の代替。最後の端数フレームは無音で埋める。"""

    def __init__(self, pcm: bytes):
        self._pcm = pcm
        self._pos = 0

    def read(self) -> bytes:
        chunk = self._pcm[self._pos:self._pos + PLAYBACK_FRAME_BYTES]
        self._pos += len(chunk)
        if not chunk:
            return b""
        if len(chunk) < PLAYBACK_FRAME_BYTES:
            chunk += b"\x00" * (PLAYBACK_FRAME_BYTES - len(chunk))
        return chunk

    def is_opus(self) -> bool:
        return False


def parse_ogg_opus_packets(data: bytes) -> list[bytes]:
    """Ogg Opus を Opus パケット列に分解する（純Python、FFmpeg不要）。

    OpusHead / OpusTags ヘッダは除く。各パケットはエンコーダ側で
    20msフレームになっている想定（discord.py の Opus 再生単位）。
    Oggとして読めない・Opusでない場合は ValueError。"""
    packets: list[bytes] = []
    current = bytearray()
    pos = 0
    while pos < len(data):
        if data[pos:pos + 4] != b"OggS" or pos + 27 > len(data):
            raise ValueError("Ogg Opus として読めません")
        segment_count = data[pos + 26]
        segments = data[pos + 27:pos + 27 + segment_count]
        if len(segments) != segment_count:
            raise ValueError("Ogg Opus として読めません")
        body_start = pos + 27 + segment_count
        body = data[body_start:body_start + sum(segments)]
        if len(body) != sum(segments):
            raise ValueError("Ogg Opus として読めません")
        offset = 0
        for size in segments:
            current += body[offset:offset + size]
            offset += size
            if size < 255:
                packets.append(bytes(current))
                current = bytearray()
        pos = body_start + sum(segments)
    if not packets or not packets[0].startswith(b"OpusHead"):
        raise ValueError("Ogg Opus として読めません")
    return [p for p in packets[1:]
            if p and not p.startswith(b"OpusTags")]


class OpusPacketSource(discord.AudioSource):
    """Opusパケットを1フレーム（20ms）ずつ流す AudioSource。

    is_opus=True のため discord.py は再エンコードせずそのまま送る。
    libopus は受信デコードで既に使われている環境前提だが、送信側は
    エンコーダ不要。"""

    def __init__(self, packets: list[bytes]):
        self._packets = packets
        self._pos = 0

    def read(self) -> bytes:
        if self._pos >= len(self._packets):
            return b""
        packet = self._packets[self._pos]
        self._pos += 1
        return packet

    def is_opus(self) -> bool:
        return True


def pcm_rms(pcm: bytes) -> float:
    """16bit PCM の RMS。空・奇数バイトでも落ちない。"""
    samples = array("h")
    samples.frombytes(pcm[: len(pcm) - (len(pcm) % 2)])
    if not samples:
        return 0.0
    return math.sqrt(sum(int(s) * int(s) for s in samples) / len(samples))


def pcm_peak(pcm: bytes) -> int:
    """16bit PCM の最大振幅（デバッグ用統計。音声自体は残さない）。"""
    samples = array("h")
    samples.frombytes(pcm[: len(pcm) - (len(pcm) % 2)])
    return max((abs(int(s)) for s in samples), default=0)


def pcm48_stereo_to_wav16k(pcm: bytes) -> bytes:
    """48kHzステレオ16bit PCM を 16kHzモノラル WAV に変換する。

    左右を平均してモノラル化し、3サンプル平均で 48k→16k に落とす
    （簡易な間引き。文字起こし入力としては十分な想定で、実地で確認する）。
    """
    samples = array("h")
    samples.frombytes(pcm[: len(pcm) - (len(pcm) % 2)])
    mono = array("h")
    for i in range(0, len(samples) - 1, 2):
        mono.append((int(samples[i]) + int(samples[i + 1])) // 2)
    out = array("h")
    for i in range(0, len(mono) - 2, 3):
        out.append((int(mono[i]) + int(mono[i + 1]) + int(mono[i + 2])) // 3)
    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(WAV_SAMPLE_RATE)
        wav.writeframes(out.tobytes())
    return buffer.getvalue()


@dataclass
class Utterance:
    speaker_id: str
    speaker_name: str
    pcm: bytes
    started_at: float
    ended_at: float

    @property
    def duration(self) -> float:
        # PCMバイト数から実長を求める（48kHzステレオ16bit = 192000 byte/秒）
        return len(self.pcm) / (PCM_SAMPLE_RATE * 2 * 2)


class UtteranceSegmenter:
    """発話の区切り（無音0.8秒・上限30秒）。受信スレッドとtickの両方から
    呼ばれるためロックで守る。同時発話は最初に話し始めた話者だけ拾う。"""

    def __init__(self, silence_seconds: float = SILENCE_SECONDS,
                 max_seconds: float = MAX_UTTERANCE_SECONDS,
                 min_seconds: float = MIN_UTTERANCE_SECONDS):
        self.silence_seconds = silence_seconds
        self.max_seconds = max_seconds
        self.min_seconds = min_seconds
        self._lock = threading.Lock()
        self._speaker_id: str | None = None
        self._speaker_name = ""
        self._chunks: list[bytes] = []
        self._started_at = 0.0
        self._last_speech_at = 0.0

    @property
    def active(self) -> bool:
        with self._lock:
            return self._speaker_id is not None

    def clear(self):
        with self._lock:
            self._reset_locked()

    def _reset_locked(self):
        self._speaker_id = None
        self._speaker_name = ""
        self._chunks = []
        self._started_at = 0.0
        self._last_speech_at = 0.0

    def _finish_locked(self, now: float) -> Utterance | None:
        utterance = Utterance(
            speaker_id=self._speaker_id or "",
            speaker_name=self._speaker_name,
            pcm=b"".join(self._chunks),
            started_at=self._started_at,
            ended_at=now,
        )
        self._reset_locked()
        if utterance.duration < self.min_seconds:
            return None
        return utterance

    def feed(self, speaker_id: str, speaker_name: str, pcm: bytes,
             now: float | None = None) -> Utterance | None:
        """音声パケットを入れる。上限30秒に達したら区切って返す。"""
        if not pcm or not speaker_id:
            return None
        now = time.monotonic() if now is None else now
        if pcm_rms(pcm) < SILENCE_RMS:
            # 発話開始前の無音は数えない。発話中の無音は間として残す
            # （除去すると音声が時間圧縮され文字起こしが崩れるため）。
            # ただし無音区切りの判定時刻は更新しない。
            with self._lock:
                if (self._speaker_id is not None
                        and self._speaker_id == str(speaker_id)
                        and now - self._last_speech_at < self.silence_seconds):
                    self._chunks.append(pcm)
            return None
        with self._lock:
            if self._speaker_id is None:
                self._speaker_id = str(speaker_id)
                self._speaker_name = str(speaker_name or "")
                self._started_at = now
            elif self._speaker_id != str(speaker_id):
                return None  # 同時発話は最初の話者だけ
            self._chunks.append(pcm)
            self._last_speech_at = now
            total = sum(len(c) for c in self._chunks)
            if total >= self.max_seconds * PCM_SAMPLE_RATE * 2 * 2:
                return self._finish_locked(now)
            return None

    def tick(self, now: float | None = None) -> Utterance | None:
        """無音が続いていたら区切って返す。"""
        now = time.monotonic() if now is None else now
        with self._lock:
            if self._speaker_id is None:
                return None
            if now - self._last_speech_at >= self.silence_seconds:
                return self._finish_locked(now)
            return None


if voice_recv is not None:
    _SinkBase = voice_recv.AudioSink
else:
    class _SinkBase:  # voice-recv 未導入時のプレースホルダ
        def __init__(self, *args, **kwargs):
            pass


class VoiceSink(_SinkBase):
    """voice-recv の受け口。復号失敗・話者不明のパケットは黙って捨てる。"""

    def __init__(self, cog: "VoiceChat"):
        super().__init__()
        self.cog = cog

    def wants_opus(self) -> bool:
        return False  # デコード済みPCM（48kHzステレオ）を受け取る

    def write(self, user, data):
        try:
            self.cog._on_packet(user, data)
        except Exception:
            # 受信ループを止めない（DAVE復号失敗・話者None等）
            LOGGER.debug("音声パケットの処理に失敗しました", exc_info=True)

    def cleanup(self):
        pass


class VoiceChat(commands.Cog):
    """VC通話の耳と口。/voice join・leave（誰でも可、1VCのみ）。"""

    voice = app_commands.Group(
        name="voice", description="VC通話（入って話すと音声で返答します）",
        guild_only=True)

    def __init__(self, bot: commands.Bot):
        self.bot = bot
        self.session_id: str | None = None
        self.voice_client = None
        self.channel_id: int | None = None
        self.guild_id: int | None = None
        self.segmenter = UtteranceSegmenter()
        self._dave_ready = False
        self._recording_paused = False   # 再生中だけ True
        self._active_job_id: str | None = None  # 処理中ジョブ（同時発話の破棄用）
        self._empty_since: float | None = None
        self._loop_task: asyncio.Task | None = None
        self._dave_task: asyncio.Task | None = None
        self._busy_clear_task: asyncio.Task | None = None

    # ---------- relay_bridge から使う入口 ----------

    @property
    def session_active(self) -> bool:
        return bool(self.session_id and self.voice_client is not None
                    and self._is_connected())

    def _is_connected(self) -> bool:
        vc = self.voice_client
        if vc is None:
            return False
        is_connected = getattr(vc, "is_connected", None)
        return bool(is_connected()) if callable(is_connected) else True

    def job_finished(self, job_id: str):
        """再生完了・失敗・破棄で処理中ジョブを解放する。"""
        if self._active_job_id == str(job_id):
            self._active_job_id = None

    async def play_reply(self, item: dict, filename: str, data: bytes) -> bool:
        """返答音声をVCで再生する。別セッション・期限切れは再生しない。

        再生が終わるまで待って True。再生しなかった場合は False。
        """
        if not self.session_active:
            self.job_finished(str(item.get("job_id") or ""))
            return False
        if str(item.get("session_id") or "") != str(self.session_id):
            self.job_finished(str(item.get("job_id") or ""))
            return False
        expires_at = item.get("expires_at")
        if isinstance(expires_at, (int, float)) and time.time() > float(expires_at):
            self.job_finished(str(item.get("job_id") or ""))
            return False
        vc = self.voice_client
        if data[:4] == b"OggS":
            packets = parse_ogg_opus_packets(data)
            source = OpusPacketSource(packets)
            audio_seconds = len(packets) * 0.02
        else:
            pcm = extract_pcm48_stereo(data)
            source = PcmAudioSource(pcm)
            audio_seconds = len(pcm) / (48000 * 2 * 2)
        done = asyncio.Event()
        loop = asyncio.get_running_loop()
        error: list[BaseException] = []

        def _after(exc):
            if exc is not None:
                error.append(exc)
            loop.call_soon_threadsafe(done.set)

        self._recording_paused = True
        self.segmenter.clear()
        try:
            vc.play(source, after=_after)
            # after が呼ばれないまま止まると録音停止と再生ロックが
            # 解放されず発話が届かなくなるため、音声長+余裕で打ち切る
            timeout = audio_seconds + PLAYBACK_TIMEOUT_MARGIN_SECONDS
            try:
                await asyncio.wait_for(done.wait(), timeout)
            except asyncio.TimeoutError:
                LOGGER.warning("VC再生の完了通知が来ないため打ち切ります")
                stop = getattr(vc, "stop", None)
                if callable(stop):
                    stop()
        finally:
            self._recording_paused = False
            self.segmenter.clear()
            self.job_finished(str(item.get("job_id") or ""))
        if error:
            raise RuntimeError(f"VC再生に失敗しました: {error[0]}")
        return True

    # ---------- コマンド ----------

    @voice.command(name="join", description="VCに入って通話を開始します（録音します）")
    @app_commands.describe(channel="入るVC（省略時は自分が入っているVC）")
    async def join(self, interaction: discord.Interaction,
                   channel: discord.VoiceChannel | None = None):
        if voice_recv is None:
            await interaction.response.send_message(
                "音声受信ライブラリが未導入のため、VC通話は使えません。",
                ephemeral=True)
            return
        target = channel
        if target is None:
            state = getattr(interaction.user, "voice", None)
            target = getattr(state, "channel", None)
        if target is None or not isinstance(target, discord.VoiceChannel):
            await interaction.response.send_message(
                "入るVCを指定するか、先にVCへ入ってください。", ephemeral=True)
            return
        # 1VCのみ。既に別のVCにいる場合は移動しない
        for vc in getattr(self.bot, "voice_clients", []) or []:
            current = getattr(vc, "channel", None)
            if current is None:
                continue
            if current.id == target.id:
                await interaction.response.send_message(
                    "すでにそのVCに入っています。", ephemeral=True)
                return
            await interaction.response.send_message(
                f"すでに別のVC（{current.name}）に入っているため移動できません。"
                "先に /voice leave してください。", ephemeral=True)
            return
        me = interaction.guild.me if interaction.guild else None
        if me is not None:
            perms = target.permissions_for(me)
            if not (perms.connect and perms.speak):
                await interaction.response.send_message(
                    "そのVCへ接続・発話する権限がBotにありません。",
                    ephemeral=True)
                return
        await interaction.response.defer(ephemeral=True)
        try:
            vc = await target.connect(
                cls=voice_recv.VoiceRecvClient,
                self_deaf=False, self_mute=False)
        except Exception:
            LOGGER.exception("VCへの接続に失敗しました")
            await interaction.followup.send(
                "VCへの接続に失敗しました。少し待ってからもう一度お試しください。",
                ephemeral=True)
            return
        self.voice_client = vc
        self.channel_id = target.id
        self.guild_id = target.guild.id if target.guild else interaction.guild_id
        self.session_id = str(uuid.uuid4())
        self._dave_ready = False
        self._recording_paused = False
        self._active_job_id = None
        self._empty_since = None
        self.segmenter.clear()
        try:
            vc.listen(VoiceSink(self), after=self._on_listen_end)
        except Exception:
            LOGGER.exception("音声受信の開始に失敗しました")
            await self._teardown(disconnect=True)
            await interaction.followup.send(
                "音声受信の開始に失敗しました。", ephemeral=True)
            return
        self._dave_task = asyncio.create_task(self._wait_dave_ready(vc))
        self._loop_task = asyncio.create_task(self._tick_loop())
        await interaction.followup.send(
            f"{target.name} に入りました。話しかけてください。", ephemeral=True)
        # 録音開始の通知（VCのテキストチャンネルへ）
        try:
            await target.send(
                "🎙️ 録音を開始します。VCで話すと音声で返答します。"
                "録音されたくない場合はVCから退出してください。")
        except discord.HTTPException:
            LOGGER.warning("録音開始の通知を送れませんでした", exc_info=True)

    @voice.command(name="leave", description="VCから出て通話を終了します")
    async def leave(self, interaction: discord.Interaction):
        if not self.session_active and self.voice_client is None:
            await interaction.response.send_message(
                "VCに入っていません。", ephemeral=True)
            return
        await self._teardown(disconnect=True)
        await interaction.response.send_message(
            "VCから退出しました。", ephemeral=True)

    # ---------- 内部処理 ----------

    def _on_listen_end(self, exc):
        if exc is not None:
            LOGGER.warning("音声受信が終了しました: %s", exc)

    async def _wait_dave_ready(self, vc):
        """DAVEハンドシェイク完了を0.1秒間隔・最大5秒待つ。

        完了前のパケットは _on_packet 側で破棄する。時間内に完了しなくても
        受信自体は続け、復号できないパケットは空PCMとして捨てられる。
        """
        deadline = time.monotonic() + DAVE_WAIT_SECONDS
        while time.monotonic() < deadline:
            session = getattr(getattr(vc, "_connection", None),
                              "dave_session", None)
            if session is not None and getattr(session, "ready", False):
                self._dave_ready = True
                LOGGER.info("DAVEハンドシェイクが完了しました")
                return
            await asyncio.sleep(DAVE_POLL_SECONDS)
        LOGGER.warning("DAVEハンドシェイク完了を確認できませんでした（受信は継続）")
        self._dave_ready = True

    def _on_packet(self, user, data):
        """受信スレッドから呼ばれる。例外を外へ出さない。"""
        if not self._dave_ready or self._recording_paused:
            return
        if user is None or getattr(user, "bot", False):
            return
        pcm = getattr(data, "pcm", None)
        if not pcm:
            return  # 復号・デコード失敗パケットはスキップ
        utterance = self.segmenter.feed(
            str(user.id), getattr(user, "display_name", "") or str(user),
            bytes(pcm))
        if utterance is not None:
            self._schedule_utterance(utterance)

    def _schedule_utterance(self, utterance: Utterance):
        loop = getattr(self.bot, "loop", None)
        if loop is None:
            return
        loop.call_soon_threadsafe(
            lambda: asyncio.create_task(self._handle_utterance(utterance)))

    async def _tick_loop(self):
        try:
            while self.session_id is not None:
                await asyncio.sleep(TICK_SECONDS)
                if not self._recording_paused:
                    utterance = self.segmenter.tick()
                    if utterance is not None:
                        await self._handle_utterance(utterance)
                await self._check_auto_leave()
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.exception("VC通話のtickループでエラーが発生しました")

    async def _check_auto_leave(self):
        vc = self.voice_client
        if vc is None or not self._is_connected():
            return
        channel = getattr(vc, "channel", None)
        members = getattr(channel, "members", []) or []
        humans = [m for m in members if not getattr(m, "bot", False)]
        if humans:
            self._empty_since = None
            return
        now = time.monotonic()
        if self._empty_since is None:
            self._empty_since = now
        elif now - self._empty_since >= AUTO_LEAVE_SECONDS:
            LOGGER.info("VCが空のため自動退出します")
            await self._teardown(disconnect=True)

    async def _handle_utterance(self, utterance: Utterance):
        if not self.session_active:
            return
        if self._active_job_id is not None:
            return  # 同時発話・処理中は最初に区切れたものだけ
        relay = None
        get_cog = getattr(self.bot, "get_cog", None)
        if callable(get_cog):
            relay = get_cog("RelayBridge")
        if relay is None or not getattr(relay, "voice_enabled", False):
            LOGGER.warning("VC通話の認証キー（VOICE_KEY / TTS_KEY）未設定のため発話を処理できません")
            return
        now = datetime.now(JST)
        job_id = str(uuid.uuid4())
        item = {
            "job_id": job_id,
            "session_id": self.session_id,
            "guild_id": str(self.guild_id or ""),
            "channel_id": str(self.channel_id or ""),
            "voice_channel_id": str(self.channel_id or ""),
            "author_id": utterance.speaker_id,
            "author": utterance.speaker_name,
            # VMデーモンが読むキー名でも表示名を渡す（authorだけだと
            # デーモン側で名前が取れずID文字列になっていた）。
            "author_name": utterance.speaker_name,
            "display_name": utterance.speaker_name,
            "speaker_name": utterance.speaker_name,
            "format": "wav16k",
            "created_at": now.isoformat(),
            "expires_at": time.time() + JOB_TTL_SECONDS,
            "expires_at_iso": (now + timedelta(seconds=JOB_TTL_SECONDS)).isoformat(),
        }
        LOGGER.info(
            "発話を区切りました: %.2f秒 rms=%.0f peak=%d",
            utterance.duration, pcm_rms(utterance.pcm),
            pcm_peak(utterance.pcm))
        wav = pcm48_stereo_to_wav16k(utterance.pcm)
        self._active_job_id = job_id
        status, payload = await relay.voice_service.enqueue_job(item, wav)
        if status != 200:
            LOGGER.warning("発話ジョブのenqueueに失敗しました: %s", payload)
            self._active_job_id = None
            return
        # 期限切れで返ってこなかった場合に備えて処理中フラグを解放する
        if self._busy_clear_task is not None:
            self._busy_clear_task.cancel()
        self._busy_clear_task = asyncio.create_task(
            self._clear_busy_later(job_id, JOB_TTL_SECONDS + 5))

    async def _clear_busy_later(self, job_id: str, delay: float):
        try:
            await asyncio.sleep(delay)
            self.job_finished(job_id)
        except asyncio.CancelledError:
            raise

    async def _teardown(self, *, disconnect: bool):
        session_id = self.session_id
        self.session_id = None
        self._dave_ready = False
        self._recording_paused = False
        self._active_job_id = None
        self._empty_since = None
        self.segmenter.clear()
        for task in (self._loop_task, self._dave_task, self._busy_clear_task):
            if task is not None and task is not asyncio.current_task():
                task.cancel()
        self._loop_task = self._dave_task = self._busy_clear_task = None
        vc = self.voice_client
        self.voice_client = None
        self.channel_id = None
        self.guild_id = None
        # そのセッションの未処理・処理中ジョブを破棄する（failed扱いにしない）
        if session_id:
            get_cog = getattr(self.bot, "get_cog", None)
            relay = get_cog("RelayBridge") if callable(get_cog) else None
            if relay is not None:
                try:
                    await relay.voice_queue.discard_session(session_id)
                except Exception:
                    LOGGER.warning("セッションジョブの破棄に失敗しました",
                                   exc_info=True)
        if vc is not None:
            try:
                stop_listening = getattr(vc, "stop_listening", None)
                if callable(stop_listening):
                    stop_listening()
            except Exception:
                LOGGER.debug("受信停止に失敗しました", exc_info=True)
            if disconnect:
                try:
                    await vc.disconnect()
                except Exception:
                    LOGGER.debug("VC切断に失敗しました", exc_info=True)

    @commands.Cog.listener()
    async def on_voice_state_update(self, member, before, after):
        # Bot自身がVCから外されたらセッションを畳む
        bot_user = getattr(self.bot, "user", None)
        if bot_user is not None and member.id == bot_user.id:
            if after.channel is None and self.session_id is not None:
                await self._teardown(disconnect=False)

    async def cog_unload(self):
        await self._teardown(disconnect=True)


async def setup(bot: commands.Bot):
    await bot.add_cog(VoiceChat(bot))
