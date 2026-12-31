import hashlib
import json
import logging
import os
from pathlib import Path

import discord
from discord.ext import commands

BASE_DIR = Path(__file__).parent
GUILD_IDS = [1405430304767873085, 1428304833307475990, 1502415792036249734, 1526887667252334652]
# メンション返答の方式。"ai": Groq AIが返答 / "manual": 原稿チャンネル式（cogs/manual_reply.py）
# manual を使う場合は cogs/manual_reply.py 先頭の設定（MANUAL_REPLY_ENABLED・各ID）も変更する。
REPLY_MODE = "ai"
REPLY_EXTENSION = "cogs.manual_reply" if REPLY_MODE == "manual" else "cogs.ai_reply"
EXTENSIONS = ["cogs.general", "cogs.tasks", "cogs.countdown", "cogs.affinity", "cogs.typst_render", "cogs.m45", "cogs.operations", REPLY_EXTENSION, "cogs.special_days", "cogs.deploy", "cogs.chat_ops", "cogs.manual_dm", "cogs.backup", "cogs.status_notify", "cogs.emoji_react", "cogs.reaction_rank", "cogs.message_rank", "cogs.ranktime", "cogs.shiritori", "cogs.debate", "cogs.tokuhen", "cogs.relay_bridge", "cogs.voice_chat", "cogs.quake_notify"]

logging.basicConfig(level=logging.INFO)

BOT_ICON_PATH = BASE_DIR / "assets" / "bot_icon.gif"
BOT_ICON_STATE_PATH = BASE_DIR / "bot_icon_state.json"


def _read_icon_state(path=BOT_ICON_STATE_PATH):
    try:
        return json.loads(path.read_text(encoding="utf-8")).get("sha256", "")
    except (OSError, ValueError):
        return ""


async def ensure_bot_icon(bot, icon_path=BOT_ICON_PATH, state_path=BOT_ICON_STATE_PATH):
    """repo 内の assets/bot_icon.gif を Bot のアイコンに反映する。

    適用済みハッシュを bot_icon_state.json に記録し、アイコンが変わった
    ときだけ1回差し替える（Discord のアイコン変更はレート制限が厳しいため）。
    失敗しても Bot の起動は止めない。
    """
    try:
        data = icon_path.read_bytes()
    except OSError:
        return False
    digest = hashlib.sha256(data).hexdigest()
    if _read_icon_state(state_path) == digest:
        return False
    try:
        await bot.user.edit(avatar=data)
    except discord.HTTPException:
        logging.warning("Botアイコンの更新に失敗しました（レート制限の可能性があります）",
                        exc_info=True)
        return False
    try:
        state_path.write_text(json.dumps({"sha256": digest}), encoding="utf-8")
    except OSError:
        logging.warning("Botアイコンの適用状態の保存に失敗しました", exc_info=True)
    logging.info("Botアイコンを更新しました")
    return True


# Botのトークンを.envファイルから取得
def load_env():
    env = {}
    env_path = BASE_DIR / ".env"
    if env_path.exists():
        with env_path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                value = value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in ("\"", "'"):
                    value = value[1:-1]
                env[key.strip()] = value
    return env


class AcademicBot(commands.Bot):
    def __init__(self, config=None):
        self.config = dict(config or {})
        # Typst変換のためメッセージ本文を読む（Developer Portalで MESSAGE CONTENT INTENT をONにすること）
        intents = discord.Intents.default()
        intents.message_content = True
        # 全員ランキングのため既定で有効。Developer PortalのSERVER MEMBERS INTENTもONにする。
        intents.members = self.config.get("ENABLE_MEMBERS_INTENT", "true").lower() in ("1", "true", "yes")
        super().__init__(command_prefix=commands.when_mentioned_or("!"), intents=intents,
                         chunk_guilds_at_startup=intents.members)

    async def setup_hook(self):
        # DB列追加前にもバックアップを1回作成。通常運用の自動保存はOperationsが担当。
        import asyncio
        from cogs.operations import create_backup
        try:
            await asyncio.to_thread(create_backup, self.config)
        except Exception:
            logging.exception("起動前バックアップに失敗しました")
        for ext in EXTENSIONS:
            await self.load_extension(ext)
        await self.sync_to_guilds()

    async def sync_to_guilds(self):
        synced_total = 0
        for guild_id in GUILD_IDS:
            guild = discord.Object(id=guild_id)
            self.tree.copy_global_to(guild=guild)
            try:
                synced = await self.tree.sync(guild=guild)
            except (discord.Forbidden, discord.NotFound):
                logging.warning(
                    "guild %s にアクセスできないため、コマンド同期をスキップします。", guild_id
                )
                continue
            synced_total += len(synced)
        logging.info("Synced %s command(s).", synced_total)

    async def on_ready(self):
        logging.info("Logged in as %s (%s)", self.user.name, self.user.id)
        try:
            await ensure_bot_icon(self)
        except Exception:
            logging.exception("Botアイコンの確認に失敗しました")


def main():
    env = load_env()
    token = env.get("DISCORD_BOT_TOKEN") or os.environ.get("DISCORD_BOT_TOKEN")
    if not token:
        raise RuntimeError("DISCORD_BOT_TOKEN が .env に設定されていません")
    AcademicBot({**os.environ, **env}).run(token)


if __name__ == "__main__":
    main()
