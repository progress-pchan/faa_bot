"""連携先Claudeへのリレー（Wispbyte側リレー方式）。

faa_bot本体がGatewayでメンションを即時検知し（cogs/ai_reply.py）、通常メンションを
このモジュールのキューへ保存する。連携先ClaudeはHTTP APIでキューだけを確認し、
返信文を戻す。Discordへの投稿はこのモジュールが検証して行う。
DiscordトークンはWispbyte側だけに置き、Claude側へは渡さない。

設定（.env ファイル＝bot.config、または環境変数。他のCogと同じ流儀）:
  RELAY_KEY        リレー用キー（未設定ならリレーは無効。ai_replyは従来通り
                   Groqフォールバックのみで動く）
  RELAY_PORT      待ち受けポート（既定 8080。Wispbyteの割り当てポートに合わせる）
  RELAY_QUEUE_PATH キューの保存先（既定はリポジトリ直下の relay_queue.json）

API（キーは X-Relay-Key ヘッダー。/relay/flag のみ未認証）:
  GET  /relay/flag           未処理キューの有無だけを返す（本文・IDは返さない）
  GET  /relay/queue?limit=N  未処理項目を返し、状態を processing にする（最大10件）
  POST /relay/reply          {event_id, text, reaction?} processing の場合だけ
                             元のメンションへのリプライ形式で投稿し、done にする
  POST /relay/silent         {event_id} 無言判定として done にする
  POST /relay/release        {event_id} 処理失敗時に pending へ戻す

読み上げ（TTS）も同じサーバーで受け渡す。生成はこのVMでは行わず、
Muse の VM 上の常駐デーモンが VOICEVOX で生成して音声ファイルを戻し、
このモジュールが Discord へ投稿する。キーはリレーとは別の TTS_KEY を使う
（連携先Claudeには渡さない、nosuke側VM専用のキー）。

設定（リレーと同じ流儀）:
  TTS_KEY          TTS用キー（未設定なら読み上げは無効）
  TTS_QUEUE_PATH   キューの保存先（既定はリポジトリ直下の tts_queue.json）
  TTS_MODELS_PATH  モデル管理の保存先（既定はリポジトリ直下の tts_models.json）
  TTS_PREFS_PATH   ユーザー別既定声の保存先（既定はリポジトリ直下の tts_user_prefs.json）

API（キーは X-Tts-Key ヘッダー。/tts/flag のみ未認証）:
  GET  /tts/flag             未処理ジョブの有無だけを返す
  GET  /tts/queue?limit=N    未処理ジョブを返し、processing にする（最大5件）
  POST /tts/audio            multipart（job_id, file）processing の場合だけ
                             音声ファイルを元のチャンネルへ投稿し、done にする
  POST /tts/fail             {job_id, reason?} 生成失敗として failed にし、
                             チャンネルへ失敗を通知する

モデル管理（インストールする音声モデルの変更）も同じサーバーで行う。
「希望するモデル一覧（desired）」は連携先Claudeが RELAY_KEY で設定し、
生成デーモンが TTS_KEY で取得して自分のVMへダウンロード/削除し、
実際に読み込めたモデルとスタイルを報告（report）する。

  GET  /tts/models           desired と最新の report を返す（RELAY_KEY / TTS_KEY のどちらでも可）
  POST /tts/models/desired   {models: ["0.vvm", ...]} desired を置き換える（RELAY_KEY のみ）
  POST /tts/models/report    {installed, styles, error?} デーモンの状態報告（TTS_KEY のみ）

Discordコマンド:
  /tts text:<文章> style:<番号（任意）> speed:<話速（任意）> pitch:<高さ（任意）>
       style を省略すると、そのユーザーの既定（/tts-default で設定、未設定なら
       10=雨晴はう ノーマル）を使う
  /tts-default style:<番号>  自分の既定の声を設定する
"""
from __future__ import annotations

import asyncio
import hmac
import io
import json
import logging
import os
import re
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import discord
from aiohttp import web
from discord import app_commands
from discord.ext import commands, tasks

LOGGER = logging.getLogger(__name__)
JST = ZoneInfo("Asia/Tokyo")

RELAY_PORT_DEFAULT = 8080
QUEUE_FILE_DEFAULT = Path(__file__).parent.parent / "relay_queue.json"
MAX_QUEUE_LIMIT = 10          # 1回の取得で渡す最大件数
LEASE_SECONDS = 900           # processing のまま放置された項目を pending に戻すまでの時間
CONTEXT_MESSAGES = 8          # キュー項目に含める直前の文脈の件数
CONTEXT_CHARS = 300           # 文脈1件の最大文字数
MAX_REPLY_CHARS = 2000        # Discordの投稿上限
FLAG_CACHE_SECONDS = 2        # /relay/flag の結果キャッシュ（負荷対策）
FLAG_RATE_LIMIT = 120         # /relay/flag の1分あたりIP別リクエスト上限

STATE_PENDING = "pending"
STATE_PROCESSING = "processing"
STATE_DONE = "done"
STATE_FALLBACK_DONE = "fallback_done"
STATE_FAILED = "failed"

# ---- 読み上げ（TTS） ----
TTS_QUEUE_FILE_DEFAULT = Path(__file__).parent.parent / "tts_queue.json"
TTS_MAX_QUEUE_LIMIT = 5       # 1回の取得で渡す最大件数
TTS_LEASE_SECONDS = 600       # processing のまま放置されたジョブを pending に戻すまでの時間
TTS_STALE_SECONDS = 300       # pending のまま生成が始まらないジョブを失敗にするまでの時間
TTS_MAX_TEXT_CHARS = 500      # 読み上げ対象の最大文字数
TTS_DEFAULT_STYLE_ID = 10     # 雨晴はう ノーマル
TTS_SPEED_MIN, TTS_SPEED_MAX = 0.5, 2.0     # 話速の指定範囲
TTS_PITCH_MIN, TTS_PITCH_MAX = -0.15, 0.15  # 声の高さの指定範囲
TTS_PREFS_FILE_DEFAULT = Path(__file__).parent.parent / "tts_user_prefs.json"
TTS_FALLBACK_STYLE_IDS = (1, 3, 5, 7, 10)  # デーモン未報告時に使えるスタイル（ずんだもん全種＋雨晴はう）
TTS_MAX_STYLE_ID = 999
TTS_MODELS_FILE_DEFAULT = Path(__file__).parent.parent / "tts_models.json"
TTS_MAX_MODELS = 29           # voicevox_vvm 0.17.1 の全モデル数
_MODEL_NAME_RE = re.compile(r"^(n0|s0|[0-9]{1,2})\.vvm$")
TTS_MAX_AUDIO_BYTES = 8 * 1024 * 1024   # Discordの添付上限に合わせた受け入れ上限
TTS_AUDIO_EXTENSIONS = {".ogg", ".opus", ".mp3", ".wav", ".m4a"}


def key_matches(provided: str | None, expected: str | None) -> bool:
    """リレー用キーの照合（タイミング攻撃を避けるため定数時間比較）。"""
    if not provided or not expected:
        return False
    return hmac.compare_digest(provided, expected)


class RelayQueue:
    """メンションのキュー。JSONファイルに永続化し、再起動後も未処理分が残る。

    状態: pending → processing → done / （releaseで）pending へ戻る。
    Groqフォールバックが投稿した項目は fallback_done に閉じられ、
    Claude側の遅延返信は「processing でない」ことを理由に拒否される。
    """

    def __init__(self, path):
        self.path = Path(path)
        self._items: dict[str, dict] = {}
        self._lock = asyncio.Lock()
        self._load()

    def _load(self):
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        for item in data.get("items", []):
            if isinstance(item, dict) and item.get("event_id"):
                self._items[str(item["event_id"])] = item

    def _save(self):
        text = json.dumps({"items": list(self._items.values())},
                          ensure_ascii=False, indent=1)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, self.path)

    def has_pending(self) -> bool:
        return any(item.get("state") == STATE_PENDING
                   for item in self._items.values())

    async def enqueue(self, item: dict) -> bool:
        """項目を追加する。同じ event_id が既にあれば追加しない（重複排除）。"""
        event_id = str(item["event_id"])
        async with self._lock:
            if event_id in self._items:
                return False
            stored = dict(item)
            stored["state"] = STATE_PENDING
            stored["enqueued_at"] = time.time()
            stored["claimed_at"] = None
            self._items[event_id] = stored
            self._save()
            return True

    async def claim(self, limit: int) -> list[dict]:
        """古い pending から最大 limit 件を processing にして返す。

        リース切れ（claimed_at から LEASE_SECONDS 経過）の processing は
        pending に戻してから配るため、Claude側が途中で落ちても項目は失われない。
        """
        limit = max(1, min(int(limit), MAX_QUEUE_LIMIT))
        now = time.time()
        async with self._lock:
            for item in self._items.values():
                if (item.get("state") == STATE_PROCESSING
                        and item.get("claimed_at")
                        and now - item["claimed_at"] >= LEASE_SECONDS):
                    item["state"] = STATE_PENDING
                    item["claimed_at"] = None
            pending = [item for item in self._items.values()
                       if item.get("state") == STATE_PENDING]
            pending.sort(key=lambda item: item.get("enqueued_at", 0))
            claimed = pending[:limit]
            for item in claimed:
                item["state"] = STATE_PROCESSING
                item["claimed_at"] = now
            if claimed:
                self._save()
            return [dict(item) for item in claimed]

    async def get(self, event_id: str) -> dict | None:
        item = self._items.get(str(event_id))
        return dict(item) if item is not None else None

    async def _transition(self, event_id: str, from_states, to_state: str,
                          **fields) -> dict | None:
        """状態遷移の共通処理。対象が from_states に無ければ None（変更なし）。"""
        async with self._lock:
            item = self._items.get(str(event_id))
            if item is None or item.get("state") not in from_states:
                return None
            item["state"] = to_state
            item.update(fields)
            self._save()
            return dict(item)

    async def complete(self, event_id: str, result_message_id: str) -> dict | None:
        return await self._transition(
            event_id, {STATE_PROCESSING}, STATE_DONE,
            result_message_id=str(result_message_id), claimed_at=None)

    async def silent(self, event_id: str) -> dict | None:
        return await self._transition(
            event_id, {STATE_PROCESSING}, STATE_DONE,
            silent=True, claimed_at=None)

    async def release(self, event_id: str) -> dict | None:
        return await self._transition(
            event_id, {STATE_PROCESSING}, STATE_PENDING, claimed_at=None)

    async def close(self, event_id: str, state: str) -> dict | None:
        """フォールバック等で項目を閉じる（pending / processing のどちらからでも）。"""
        return await self._transition(
            event_id, {STATE_PENDING, STATE_PROCESSING}, state, claimed_at=None)


class RelayService:
    """APIの本体。HTTP層から切り離してあるので、投稿処理を差し替えてテストできる。

    poster: async (item, text, reaction) -> 投稿したメッセージのID（文字列）
    """

    def __init__(self, queue: RelayQueue, poster):
        self.queue = queue
        self.poster = poster

    async def flag(self) -> dict:
        return {"pending": self.queue.has_pending()}

    async def fetch_queue(self, limit: int) -> list[dict]:
        items = await self.queue.claim(limit)
        return [{
            "event_id": item["event_id"],
            "guild_id": item.get("guild_id", ""),
            "channel_id": item.get("channel_id", ""),
            "author_id": item.get("author_id", ""),
            "author": item.get("author", ""),
            "content": item.get("content", ""),
            "created_at": item.get("created_at", ""),
            "context": item.get("context", []),
        } for item in items]

    async def reply(self, event_id, text, reaction=None) -> tuple[int, dict]:
        if not isinstance(text, str) or not text.strip():
            return 400, {"error": "text is required"}
        item = await self.queue.get(str(event_id))
        if item is None:
            return 404, {"error": "unknown event_id"}
        if item.get("state") != STATE_PROCESSING:
            return 409, {"error": "not processing", "state": item.get("state")}
        try:
            result_id = await self.poster(item, text[:MAX_REPLY_CHARS],
                                          reaction or None)
        except Exception:
            LOGGER.exception("リレー返信の投稿に失敗しました (event_id=%s)", event_id)
            return 502, {"error": "failed to post"}
        await self.queue.complete(str(event_id), result_id)
        return 200, {"ok": True, "message_id": str(result_id)}

    async def silent(self, event_id) -> tuple[int, dict]:
        item = await self.queue.get(str(event_id))
        if item is None:
            return 404, {"error": "unknown event_id"}
        if await self.queue.silent(str(event_id)) is None:
            return 409, {"error": "not processing", "state": item.get("state")}
        return 200, {"ok": True}

    async def release(self, event_id) -> tuple[int, dict]:
        item = await self.queue.get(str(event_id))
        if item is None:
            return 404, {"error": "unknown event_id"}
        if await self.queue.release(str(event_id)) is None:
            return 409, {"error": "not processing", "state": item.get("state")}
        return 200, {"ok": True}


class TtsQueue:
    """読み上げジョブのキュー。RelayQueue と同じ流儀（JSON永続化・状態遷移）。

    状態: pending → processing → done / failed。
    生成デーモンが落ちてもリース切れで pending に戻り、ジョブは失われない。
    """

    def __init__(self, path):
        self.path = Path(path)
        self._items: dict[str, dict] = {}
        self._lock = asyncio.Lock()
        self._load()

    def _load(self):
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        for item in data.get("items", []):
            if isinstance(item, dict) and item.get("job_id"):
                self._items[str(item["job_id"])] = item

    def _save(self):
        text = json.dumps({"items": list(self._items.values())},
                          ensure_ascii=False, indent=1)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, self.path)

    def has_pending(self) -> bool:
        return any(item.get("state") == STATE_PENDING
                   for item in self._items.values())

    async def enqueue(self, item: dict) -> bool:
        """ジョブを追加する。同じ job_id が既にあれば追加しない（重複排除）。"""
        job_id = str(item["job_id"])
        async with self._lock:
            if job_id in self._items:
                return False
            stored = dict(item)
            stored["state"] = STATE_PENDING
            stored["enqueued_at"] = time.time()
            stored["claimed_at"] = None
            self._items[job_id] = stored
            self._save()
            return True

    async def claim(self, limit: int) -> list[dict]:
        """古い pending から最大 limit 件を processing にして返す（リース切れは戻す）。"""
        limit = max(1, min(int(limit), TTS_MAX_QUEUE_LIMIT))
        now = time.time()
        async with self._lock:
            for item in self._items.values():
                if (item.get("state") == STATE_PROCESSING
                        and item.get("claimed_at")
                        and now - item["claimed_at"] >= TTS_LEASE_SECONDS):
                    item["state"] = STATE_PENDING
                    item["claimed_at"] = None
            pending = [item for item in self._items.values()
                       if item.get("state") == STATE_PENDING]
            pending.sort(key=lambda item: item.get("enqueued_at", 0))
            claimed = pending[:limit]
            for item in claimed:
                item["state"] = STATE_PROCESSING
                item["claimed_at"] = now
            if claimed:
                self._save()
            return [dict(item) for item in claimed]

    async def get(self, job_id: str) -> dict | None:
        item = self._items.get(str(job_id))
        return dict(item) if item is not None else None

    async def _transition(self, job_id: str, from_states, to_state: str,
                          **fields) -> dict | None:
        async with self._lock:
            item = self._items.get(str(job_id))
            if item is None or item.get("state") not in from_states:
                return None
            item["state"] = to_state
            item.update(fields)
            self._save()
            return dict(item)

    async def complete(self, job_id: str, result_message_id: str) -> dict | None:
        return await self._transition(
            job_id, {STATE_PROCESSING}, STATE_DONE,
            result_message_id=str(result_message_id), claimed_at=None)

    async def fail(self, job_id: str, reason: str = "") -> dict | None:
        return await self._transition(
            job_id, {STATE_PROCESSING}, STATE_FAILED,
            reason=str(reason)[:200], claimed_at=None)

    async def release(self, job_id: str) -> dict | None:
        return await self._transition(
            job_id, {STATE_PROCESSING}, STATE_PENDING, claimed_at=None)

    async def expire_stale(self, stale_seconds: int = TTS_STALE_SECONDS) -> list[dict]:
        """pending のまま stale_seconds を過ぎたジョブを failed にして返す。"""
        now = time.time()
        expired = []
        async with self._lock:
            for item in self._items.values():
                if (item.get("state") == STATE_PENDING
                        and now - item.get("enqueued_at", now) >= stale_seconds):
                    item["state"] = STATE_FAILED
                    item["reason"] = "timeout"
                    expired.append(dict(item))
            if expired:
                self._save()
        return expired


class TtsService:
    """TTS APIの本体。投稿処理を差し替えてテストできるようHTTP層と分離する。

    deliver: async (item, filename, data) -> 投稿したメッセージのID（文字列）
    notify:  async (item, text) -> None（失敗・タイムアウトの通知。ベストエフォート）
    """

    def __init__(self, queue: TtsQueue, deliver, notify):
        self.queue = queue
        self.deliver = deliver
        self.notify = notify

    async def flag(self) -> dict:
        return {"pending": self.queue.has_pending()}

    async def fetch_queue(self, limit: int) -> list[dict]:
        items = await self.queue.claim(limit)
        return [{
            "job_id": item["job_id"],
            "channel_id": item.get("channel_id", ""),
            "author_id": item.get("author_id", ""),
            "author": item.get("author", ""),
            "text": item.get("text", ""),
            "style_id": item.get("style_id", TTS_DEFAULT_STYLE_ID),
            "speed": float(item.get("speed", 1.0)),
            "pitch": float(item.get("pitch", 0.0)),
            "created_at": item.get("created_at", ""),
        } for item in items]

    async def deliver_audio(self, job_id, filename, data: bytes) -> tuple[int, dict]:
        if not filename or Path(filename).suffix.lower() not in TTS_AUDIO_EXTENSIONS:
            return 400, {"error": "unsupported audio file"}
        if not data:
            return 400, {"error": "empty audio"}
        if len(data) > TTS_MAX_AUDIO_BYTES:
            return 413, {"error": "audio too large"}
        item = await self.queue.get(str(job_id))
        if item is None:
            return 404, {"error": "unknown job_id"}
        if item.get("state") != STATE_PROCESSING:
            return 409, {"error": "not processing", "state": item.get("state")}
        try:
            result_id = await self.deliver(item, Path(filename).name, data)
        except Exception:
            LOGGER.exception("読み上げ音声の投稿に失敗しました (job_id=%s)", job_id)
            return 502, {"error": "failed to post"}
        await self.queue.complete(str(job_id), result_id)
        return 200, {"ok": True, "message_id": str(result_id)}

    async def fail(self, job_id, reason: str = "") -> tuple[int, dict]:
        item = await self.queue.get(str(job_id))
        if item is None:
            return 404, {"error": "unknown job_id"}
        if await self.queue.fail(str(job_id), reason) is None:
            return 409, {"error": "not processing", "state": item.get("state")}
        await self._notify_safely(item, "読み上げの生成に失敗しました。")
        return 200, {"ok": True}

    async def expire_stale(self) -> list[dict]:
        expired = await self.queue.expire_stale()
        for item in expired:
            await self._notify_safely(
                item, "読み上げの生成がタイムアウトしました（生成サーバーが応答しません）。")
        return expired

    async def _notify_safely(self, item: dict, text: str):
        try:
            await self.notify(item, text)
        except Exception:
            LOGGER.debug("読み上げの通知に失敗しました", exc_info=True)


def valid_model_names(models) -> list[str] | None:
    """desired として受け付けるモデル名一覧を検証し、正規化して返す。不正なら None。

    受け付けるのは voicevox_vvm の配布名（0.vvm 〜 26.vvm、n0.vvm、s0.vvm）だけ。
    生成デーモンはこの一覧の名前しかダウンロードしない。
    """
    if not isinstance(models, list) or len(models) > TTS_MAX_MODELS:
        return None
    cleaned = []
    for name in models:
        if not isinstance(name, str) or not _MODEL_NAME_RE.match(name):
            return None
        if name not in cleaned:
            cleaned.append(name)
    return cleaned


class TtsModelStore:
    """読み上げモデルの「希望一覧（desired）」とデーモンの「報告（reported）」。

    desired は連携先Claudeが設定し、生成デーモンが取得して自分のVMの
    モデル置き場をそれに合わせ、読み込めたモデルとスタイルを reported に返す。
    """

    def __init__(self, path):
        self.path = Path(path)
        self._desired: list[str] = ["0.vvm"]
        self._reported: dict | None = None
        self._load()

    def _load(self):
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        desired = valid_model_names(data.get("desired"))
        if desired is not None:
            self._desired = desired
        reported = data.get("reported")
        if isinstance(reported, dict):
            self._reported = reported

    def _save(self):
        text = json.dumps({"desired": self._desired, "reported": self._reported},
                          ensure_ascii=False, indent=1)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, self.path)

    def snapshot(self) -> dict:
        return {"desired": list(self._desired), "reported": self._reported}

    def set_desired(self, models: list[str]) -> list[str]:
        self._desired = list(models)
        self._save()
        return list(self._desired)

    def set_reported(self, installed, styles, error: str = "") -> dict:
        self._reported = {
            "installed": [str(m) for m in installed],
            "styles": sorted({int(s) for s in styles}),
            "error": str(error)[:200],
            "updated_at": datetime.now(JST).isoformat(),
        }
        self._save()
        return dict(self._reported)

    def reported_styles(self) -> list[int] | None:
        """デーモンが報告した利用可能スタイル。未報告なら None。"""
        if not self._reported:
            return None
        styles = self._reported.get("styles")
        return [int(s) for s in styles] if isinstance(styles, list) else None


def resolve_style(explicit, user_default) -> int:
    """使うスタイル番号を決める。明示指定 > ユーザーの既定 > 全体の既定。"""
    if explicit is not None:
        return int(explicit)
    if user_default is not None:
        return int(user_default)
    return TTS_DEFAULT_STYLE_ID


def valid_speed_pitch(speed, pitch) -> bool:
    """話速・声の高さが指定範囲内か。"""
    try:
        return (TTS_SPEED_MIN <= float(speed) <= TTS_SPEED_MAX
                and TTS_PITCH_MIN <= float(pitch) <= TTS_PITCH_MAX)
    except (TypeError, ValueError):
        return False


class TtsUserPrefs:
    """ユーザーごとの既定スタイル。JSONファイルに保存する。"""

    def __init__(self, path):
        self.path = Path(path)
        self._styles: dict[str, int] = {}
        self._load()

    def _load(self):
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        styles = data.get("styles")
        if isinstance(styles, dict):
            for user_id, style_id in styles.items():
                try:
                    self._styles[str(user_id)] = int(style_id)
                except (TypeError, ValueError):
                    continue

    def _save(self):
        text = json.dumps({"styles": self._styles}, ensure_ascii=False, indent=1)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        os.replace(tmp, self.path)

    def get(self, user_id) -> int | None:
        return self._styles.get(str(user_id))

    def set(self, user_id, style_id: int) -> int:
        self._styles[str(user_id)] = int(style_id)
        self._save()
        return int(style_id)


class RelayBridge(commands.Cog):
    """キューの保持とリレーAPIの公開、Discordへの投稿を担う Cog。"""

    def __init__(self, bot: commands.Bot):
        self.bot = bot
        # 設定は他のCogと同様に .env（bot.config）を優先し、環境変数でも上書きできる
        config = getattr(bot, "config", {}) or {}

        def setting(name: str, default: str = "") -> str:
            return str(config.get(name) or os.environ.get(name) or default)

        self.key = setting("RELAY_KEY").strip()
        try:
            self.port = int(setting("RELAY_PORT", str(RELAY_PORT_DEFAULT)))
        except ValueError:
            self.port = RELAY_PORT_DEFAULT
        queue_path = setting("RELAY_QUEUE_PATH", str(QUEUE_FILE_DEFAULT))
        self.queue = RelayQueue(queue_path)
        self.service = RelayService(self.queue, self._post_reply)
        self.tts_key = setting("TTS_KEY").strip()
        tts_queue_path = setting("TTS_QUEUE_PATH", str(TTS_QUEUE_FILE_DEFAULT))
        self.tts_queue = TtsQueue(tts_queue_path)
        self.tts_service = TtsService(self.tts_queue, self._post_audio,
                                      self._post_notice)
        tts_models_path = setting("TTS_MODELS_PATH", str(TTS_MODELS_FILE_DEFAULT))
        self.tts_models = TtsModelStore(tts_models_path)
        tts_prefs_path = setting("TTS_PREFS_PATH", str(TTS_PREFS_FILE_DEFAULT))
        self.tts_prefs = TtsUserPrefs(tts_prefs_path)
        self.enabled = False
        self.tts_enabled = False
        self._runner: web.AppRunner | None = None
        self._flag_cache: tuple[float, bool] = (0.0, False)
        self._flag_hits: dict[str, list[float]] = {}
        self._tts_flag_cache: tuple[float, bool] = (0.0, False)
        self._tts_flag_hits: dict[str, list[float]] = {}

    async def cog_load(self):
        if not self.key and not self.tts_key:
            LOGGER.info("RELAY_KEY / TTS_KEY が未設定のため、ブリッジは無効です")
            return
        app = web.Application(client_max_size=TTS_MAX_AUDIO_BYTES + 1024 * 1024)
        if self.key:
            app.router.add_get("/relay/flag", self._handle_flag)
            app.router.add_get("/relay/queue", self._handle_queue)
            app.router.add_post("/relay/reply", self._handle_reply)
            app.router.add_post("/relay/silent", self._handle_silent)
            app.router.add_post("/relay/release", self._handle_release)
        if self.tts_key:
            app.router.add_get("/tts/flag", self._handle_tts_flag)
            app.router.add_get("/tts/queue", self._handle_tts_queue)
            app.router.add_post("/tts/audio", self._handle_tts_audio)
            app.router.add_post("/tts/fail", self._handle_tts_fail)
            app.router.add_post("/tts/models/report", self._handle_tts_models_report)
        if self.key or self.tts_key:
            app.router.add_get("/tts/models", self._handle_tts_models_get)
        if self.key:
            app.router.add_post("/tts/models/desired", self._handle_tts_models_desired)
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        try:
            await web.TCPSite(self._runner, "0.0.0.0", self.port).start()
        except OSError:
            LOGGER.exception("ブリッジAPIのポート %s を開けませんでした", self.port)
            await self._runner.cleanup()
            self._runner = None
            return
        self.enabled = bool(self.key)
        self.tts_enabled = bool(self.tts_key)
        if self.tts_enabled:
            self._tts_stale_loop.start()
        LOGGER.info("ブリッジAPIを開始しました (port=%s, relay=%s, tts=%s)",
                    self.port, self.enabled, self.tts_enabled)

    async def cog_unload(self):
        self.enabled = False
        self.tts_enabled = False
        if self._tts_stale_loop.is_running():
            self._tts_stale_loop.cancel()
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None

    # ---------- ai_reply から使う入口 ----------

    async def enqueue_mention(self, message: discord.Message, question: str) -> bool:
        """通常メンションをキューへ保存する（直前8件の文脈つき）。"""
        context = []
        try:
            async for item in message.channel.history(limit=CONTEXT_MESSAGES,
                                                      before=message):
                context.append({
                    "author_id": str(item.author.id),
                    "author": item.author.display_name,
                    "content": (item.content or "")[:CONTEXT_CHARS],
                    "created_at": item.created_at.astimezone(JST).isoformat(),
                })
        except discord.HTTPException:
            context = []
        context.reverse()
        return await self.queue.enqueue({
            "event_id": str(message.id),
            "guild_id": str(message.guild.id) if message.guild else "",
            "channel_id": str(message.channel.id),
            "author_id": str(message.author.id),
            "author": message.author.display_name,
            "content": question,
            "created_at": message.created_at.astimezone(JST).isoformat(),
            "context": context,
        })

    async def mark_fallback_done(self, message_id: int):
        """Groqフォールバックが投稿した項目を閉じ、Claude側の遅延返信を防ぐ。"""
        await self.queue.close(str(message_id), STATE_FALLBACK_DONE)

    # ---------- Discordへの投稿 ----------

    async def _post_reply(self, item: dict, text: str, reaction) -> str:
        channel = self.bot.get_channel(int(item["channel_id"]))
        if channel is None:
            channel = await self.bot.fetch_channel(int(item["channel_id"]))
        message = await channel.fetch_message(int(item["event_id"]))
        sent = await message.reply(
            content=text,
            allowed_mentions=discord.AllowedMentions(
                everyone=False, users=True, roles=False, replied_user=True))
        if reaction:
            try:
                await message.add_reaction(reaction)
            except Exception:
                # 絵文字を付けられなくても、投稿自体は成功として扱う
                LOGGER.debug("リレーの絵文字を追加できませんでした", exc_info=True)
        return str(sent.id)

    # ---------- HTTPハンドラ ----------

    def _authorized(self, request: web.Request) -> bool:
        return key_matches(request.headers.get("X-Relay-Key"), self.key)

    async def _handle_flag(self, request: web.Request) -> web.Response:
        now = time.monotonic()
        ip = request.remote or "?"
        hits = [t for t in self._flag_hits.get(ip, []) if now - t < 60]
        if len(hits) >= FLAG_RATE_LIMIT:
            return web.json_response({"error": "rate limited"}, status=429)
        hits.append(now)
        self._flag_hits[ip] = hits
        cached_at, value = self._flag_cache
        if now - cached_at >= FLAG_CACHE_SECONDS:
            value = self.queue.has_pending()
            self._flag_cache = (now, value)
        return web.json_response({"pending": value})

    async def _handle_queue(self, request: web.Request) -> web.Response:
        if not self._authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        try:
            limit = int(request.query.get("limit", MAX_QUEUE_LIMIT))
        except ValueError:
            limit = MAX_QUEUE_LIMIT
        return web.json_response(await self.service.fetch_queue(limit))

    async def _json_body(self, request: web.Request) -> dict | None:
        try:
            body = await request.json()
        except Exception:
            return None
        return body if isinstance(body, dict) else None

    async def _handle_reply(self, request: web.Request) -> web.Response:
        if not self._authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        body = await self._json_body(request)
        if body is None or not body.get("event_id"):
            return web.json_response({"error": "event_id is required"}, status=400)
        status, payload = await self.service.reply(
            body["event_id"], body.get("text"), body.get("reaction"))
        return web.json_response(payload, status=status)

    async def _handle_silent(self, request: web.Request) -> web.Response:
        if not self._authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        body = await self._json_body(request)
        if body is None or not body.get("event_id"):
            return web.json_response({"error": "event_id is required"}, status=400)
        status, payload = await self.service.silent(body["event_id"])
        return web.json_response(payload, status=status)

    async def _handle_release(self, request: web.Request) -> web.Response:
        if not self._authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        body = await self._json_body(request)
        if body is None or not body.get("event_id"):
            return web.json_response({"error": "event_id is required"}, status=400)
        status, payload = await self.service.release(body["event_id"])
        return web.json_response(payload, status=status)


    # ---------- 読み上げ（TTS） ----------

    def _available_styles(self) -> list[int]:
        """現在使えるスタイル番号。デーモンの報告があればそれ、無ければ当初の組。"""
        reported = self.tts_models.reported_styles()
        return reported if reported is not None else list(TTS_FALLBACK_STYLE_IDS)

    @app_commands.command(
        name="tts",
        description="文章を音声ファイルに変換して投稿します（VOICEVOX・生成は少し時間がかかります）")
    @app_commands.describe(
        text="読み上げる文章（500文字まで）",
        style="声のスタイル番号（任意。省略時は自分の既定、未設定なら 10=雨晴はう ノーマル）",
        speed="話速 0.5〜2.0（任意・既定 1.0）",
        pitch="声の高さ -0.15〜0.15（任意・既定 0.0）")
    async def tts(self, interaction: discord.Interaction, text: str,
                  style: int | None = None, speed: float = 1.0,
                  pitch: float = 0.0):
        if not self.tts_enabled:
            await interaction.response.send_message(
                "読み上げは現在無効です。", ephemeral=True)
            return
        text = (text or "").strip()
        if not text:
            await interaction.response.send_message(
                "文章が空です。", ephemeral=True)
            return
        if len(text) > TTS_MAX_TEXT_CHARS:
            await interaction.response.send_message(
                f"文章が長すぎます（{TTS_MAX_TEXT_CHARS}文字まで）。", ephemeral=True)
            return
        if not valid_speed_pitch(speed, pitch):
            await interaction.response.send_message(
                f"話速は {TTS_SPEED_MIN}〜{TTS_SPEED_MAX}、声の高さは "
                f"{TTS_PITCH_MIN}〜{TTS_PITCH_MAX} で指定してください。",
                ephemeral=True)
            return
        style = resolve_style(style, self.tts_prefs.get(interaction.user.id))
        if not 0 <= style <= TTS_MAX_STYLE_ID:
            await interaction.response.send_message(
                "スタイル番号が範囲外です。", ephemeral=True)
            return
        available = self._available_styles()
        if style not in available:
            await interaction.response.send_message(
                f"その声は現在使えません（使えるスタイル: {', '.join(str(s) for s in available)}）。",
                ephemeral=True)
            return
        await interaction.response.defer()
        ack = await interaction.followup.send("🔊 読み上げを生成しています…")
        await self.tts_queue.enqueue({
            "job_id": str(interaction.id),
            "guild_id": str(interaction.guild_id or ""),
            "channel_id": str(interaction.channel_id or ""),
            "message_id": str(ack.id),
            "author_id": str(interaction.user.id),
            "author": interaction.user.display_name,
            "text": text,
            "style_id": int(style),
            "speed": float(speed),
            "pitch": float(pitch),
            "created_at": datetime.now(JST).isoformat(),
        })

    @app_commands.command(
        name="tts-default",
        description="読み上げ（/tts）で自分の既定にする声を設定します")
    @app_commands.describe(style="声のスタイル番号")
    async def tts_default(self, interaction: discord.Interaction, style: int):
        if not self.tts_enabled:
            await interaction.response.send_message(
                "読み上げは現在無効です。", ephemeral=True)
            return
        available = self._available_styles()
        if style not in available:
            await interaction.response.send_message(
                f"その声は現在使えません（使えるスタイル: {', '.join(str(s) for s in available)}）。",
                ephemeral=True)
            return
        self.tts_prefs.set(interaction.user.id, style)
        await interaction.response.send_message(
            f"既定の声をスタイル {style} に設定しました。", ephemeral=True)

    @tasks.loop(seconds=60)
    async def _tts_stale_loop(self):
        await self.tts_service.expire_stale()

    async def _post_audio(self, item: dict, filename: str, data: bytes) -> str:
        channel = self.bot.get_channel(int(item["channel_id"]))
        if channel is None:
            channel = await self.bot.fetch_channel(int(item["channel_id"]))
        file = discord.File(io.BytesIO(data), filename=filename)
        target_id = item.get("message_id")
        if target_id:
            try:
                target = await channel.fetch_message(int(target_id))
                sent = await target.reply(file=file)
                return str(sent.id)
            except (discord.HTTPException, ValueError):
                pass  # 返信先が消えている場合は通常投稿に切り替える
        sent = await channel.send(file=file)
        return str(sent.id)

    async def _post_notice(self, item: dict, text: str):
        channel = self.bot.get_channel(int(item["channel_id"]))
        if channel is None:
            channel = await self.bot.fetch_channel(int(item["channel_id"]))
        target_id = item.get("message_id")
        if target_id:
            try:
                target = await channel.fetch_message(int(target_id))
                await target.reply(content=text)
                return
            except (discord.HTTPException, ValueError):
                pass
        await channel.send(text)

    # ---------- TTS HTTPハンドラ ----------

    def _tts_authorized(self, request: web.Request) -> bool:
        return key_matches(request.headers.get("X-Tts-Key"), self.tts_key)

    async def _handle_tts_flag(self, request: web.Request) -> web.Response:
        now = time.monotonic()
        ip = request.remote or "?"
        hits = [t for t in self._tts_flag_hits.get(ip, []) if now - t < 60]
        if len(hits) >= FLAG_RATE_LIMIT:
            return web.json_response({"error": "rate limited"}, status=429)
        hits.append(now)
        self._tts_flag_hits[ip] = hits
        cached_at, value = self._tts_flag_cache
        if now - cached_at >= FLAG_CACHE_SECONDS:
            value = self.tts_queue.has_pending()
            self._tts_flag_cache = (now, value)
        return web.json_response({"pending": value})

    async def _handle_tts_queue(self, request: web.Request) -> web.Response:
        if not self._tts_authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        try:
            limit = int(request.query.get("limit", TTS_MAX_QUEUE_LIMIT))
        except ValueError:
            limit = TTS_MAX_QUEUE_LIMIT
        return web.json_response(await self.tts_service.fetch_queue(limit))

    async def _handle_tts_audio(self, request: web.Request) -> web.Response:
        if not self._tts_authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        job_id = None
        filename = None
        data = b""
        try:
            reader = await request.multipart()
            async for part in reader:
                if part.name == "job_id":
                    job_id = await part.text()
                elif part.name == "file":
                    filename = part.filename
                    chunks = []
                    size = 0
                    while True:
                        chunk = await part.read_chunk(64 * 1024)
                        if not chunk:
                            break
                        size += len(chunk)
                        if size > TTS_MAX_AUDIO_BYTES:
                            return web.json_response(
                                {"error": "audio too large"}, status=413)
                        chunks.append(chunk)
                    data = b"".join(chunks)
        except Exception:
            return web.json_response({"error": "invalid multipart"}, status=400)
        if not job_id:
            return web.json_response({"error": "job_id is required"}, status=400)
        status, payload = await self.tts_service.deliver_audio(
            job_id, filename, data)
        return web.json_response(payload, status=status)

    async def _handle_tts_fail(self, request: web.Request) -> web.Response:
        if not self._tts_authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        body = await self._json_body(request)
        if body is None or not body.get("job_id"):
            return web.json_response({"error": "job_id is required"}, status=400)
        status, payload = await self.tts_service.fail(
            body["job_id"], str(body.get("reason") or ""))
        return web.json_response(payload, status=status)

    # ---------- TTSモデル管理ハンドラ ----------

    async def _handle_tts_models_get(self, request: web.Request) -> web.Response:
        if not (self._authorized(request) or self._tts_authorized(request)):
            return web.json_response({"error": "unauthorized"}, status=401)
        return web.json_response(self.tts_models.snapshot())

    async def _handle_tts_models_desired(self, request: web.Request) -> web.Response:
        # desired の設定は連携先Claude（RELAY_KEY）のみ
        if not self._authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        body = await self._json_body(request)
        if body is None:
            return web.json_response({"error": "invalid body"}, status=400)
        models = valid_model_names(body.get("models"))
        if models is None:
            return web.json_response({"error": "invalid models"}, status=400)
        return web.json_response({"desired": self.tts_models.set_desired(models)})

    async def _handle_tts_models_report(self, request: web.Request) -> web.Response:
        # 状態報告は生成デーモン（TTS_KEY）のみ
        if not self._tts_authorized(request):
            return web.json_response({"error": "unauthorized"}, status=401)
        body = await self._json_body(request)
        if body is None:
            return web.json_response({"error": "invalid body"}, status=400)
        installed = valid_model_names(body.get("installed"))
        styles = body.get("styles")
        if installed is None or not isinstance(styles, list):
            return web.json_response({"error": "invalid report"}, status=400)
        try:
            reported = self.tts_models.set_reported(
                installed, styles, str(body.get("error") or ""))
        except (TypeError, ValueError):
            return web.json_response({"error": "invalid report"}, status=400)
        return web.json_response({"reported": reported})


async def setup(bot: commands.Bot):
    await bot.add_cog(RelayBridge(bot))
