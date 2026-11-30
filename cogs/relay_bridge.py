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
"""
from __future__ import annotations

import asyncio
import hmac
import json
import logging
import os
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import discord
from aiohttp import web
from discord.ext import commands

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
        self.enabled = False
        self._runner: web.AppRunner | None = None
        self._flag_cache: tuple[float, bool] = (0.0, False)
        self._flag_hits: dict[str, list[float]] = {}

    async def cog_load(self):
        if not self.key:
            LOGGER.info("RELAY_KEY が未設定のため、リレーは無効です")
            return
        app = web.Application()
        app.router.add_get("/relay/flag", self._handle_flag)
        app.router.add_get("/relay/queue", self._handle_queue)
        app.router.add_post("/relay/reply", self._handle_reply)
        app.router.add_post("/relay/silent", self._handle_silent)
        app.router.add_post("/relay/release", self._handle_release)
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        try:
            await web.TCPSite(self._runner, "0.0.0.0", self.port).start()
        except OSError:
            LOGGER.exception("リレーAPIのポート %s を開けませんでした", self.port)
            await self._runner.cleanup()
            self._runner = None
            return
        self.enabled = True
        LOGGER.info("リレーAPIを開始しました (port=%s)", self.port)

    async def cog_unload(self):
        self.enabled = False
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


async def setup(bot: commands.Bot):
    await bot.add_cog(RelayBridge(bot))
