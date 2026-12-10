"""指定ユーザーのメッセージを、指定したソートでランキング表示する。

ソートは自由入力。既知のデータ系キーワード（リアクション合計・長文など）は
集計で順位付けし、それ以外（「やさしさ」など）は主観基準として扱い、
候補メッセージを Groq に渡して順位と理由を出させる。

Discord にはユーザー別にメッセージを検索する Bot 向け API が無いため、
reaction_rank と同じく Bot が読める全チャンネル・スレッドの履歴を走査する。
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
from datetime import datetime

import aiohttp
import discord
from discord import app_commands
from discord.ext import commands

from .reaction_rank import JST, RankingView, _paginate, period_start

LOGGER = logging.getLogger(__name__)

MAX_COUNT = 25
DEFAULT_COUNT = 10
SNIPPET_LEN = 80
CONTENT_LEN = 120          # 主観判定で Groq に渡す1件あたりの本文上限
# Groq無料枠は gpt-oss-20b で TPM 8000。1リクエストを約2500トークン以下に
# 抑え、429 は retry-after を待って再試行する（並行しすぎると即429になる）。
CHUNK_SIZE = 30            # 主観判定1回あたりの候補上限
KEEP_PER_CHUNK = 10        # 予選1チャンクから決勝へ残す件数
JUDGE_CONCURRENCY = 2      # Groqへ同時に送る判定数
JUDGE_MAX_RETRIES = 6      # 429/5xx の再試行回数
FINALISTS = 30             # 決勝判定（連携先Claude）に渡す候補数
FINAL_TIMEOUT_SECONDS = 600  # 連携先Claudeの決勝判定を待つ上限（超えたらGroqで決勝）
FINAL_POLL_SECONDS = 20    # 決勝判定の完了確認間隔
GROQ_MODEL = "openai/gpt-oss-20b"
GROQ_BASE_URL = "https://api.groq.com/openai/v1"
REQUEST_TIMEOUT_SECONDS = 60

# データ系ソート: key -> (表示ラベル, 並び替えキー, 降順か, 値の表示)
DATA_SORTS = {
    "reactions": ("リアクション合計が多い順", "reactions_total", True,
                  lambda r: f"リアクション×{r['reactions_total']}"),
    "reaction_kinds": ("リアクションの種類が多い順", "reaction_kinds", True,
                       lambda r: f"{r['reaction_kinds']}種類"),
    "long": ("文字数が多い順", "length", True,
             lambda r: f"{r['length']}文字"),
    "short": ("文字数が少ない順", "length", False,
              lambda r: f"{r['length']}文字"),
    "attachments": ("添付ファイルが多い順", "attachments", True,
                    lambda r: f"添付×{r['attachments']}"),
}

# オートコンプリート候補（データ系ラベル＋主観の例）
SORT_SUGGESTIONS = [label for label, *_ in DATA_SORTS.values()] + [
    "やさしさ", "面白さ", "怖さ", "かっこよさ", "エモさ", "役に立つ順",
]


def parse_sort(text: str) -> tuple[str, str]:
    """ソート指定を ("data", key) か ("subjective", 基準文) に分ける。"""
    t = (text or "").strip()
    for key, (label, *_) in DATA_SORTS.items():
        if t == label:
            return ("data", key)
    if "リアクション" in t and "種類" in t:
        return ("data", "reaction_kinds")
    if "リアクション" in t:
        return ("data", "reactions")
    if "添付" in t or "画像" in t or "ファイル" in t:
        return ("data", "attachments")
    if "短" in t:
        return ("data", "short")
    if "長" in t or "文字数" in t:
        return ("data", "long")
    return ("subjective", t)


def make_user_record(message) -> dict:
    content = " ".join((message.content or "").split())
    snippet = content[:SNIPPET_LEN] + "…" if len(content) > SNIPPET_LEN else content
    reactions = getattr(message, "reactions", None) or []
    channel = message.channel
    # 主観判定用本文はURLを落としてトークンを節約する
    judge_content = " ".join(re.sub(r"https?://\S+", "", content).split())
    return {
        "created_at": message.created_at,
        "channel": getattr(channel, "name", None) or str(getattr(channel, "id", "")),
        "snippet": snippet or "（本文なし）",
        "content": judge_content[:CONTENT_LEN],
        "length": len(message.content or ""),
        "reactions_total": sum(int(r.count) for r in reactions),
        "reaction_kinds": len(reactions),
        "attachments": len(getattr(message, "attachments", None) or []),
        "url": message.jump_url,
        "message_id": getattr(message, "id", None),
    }


def rank_data(records: list[dict], sort_key: str, limit: int) -> list[dict]:
    """データ系ソートで上位 limit 件を返す。値が0のものは除く（短文は本文ありのみ）。"""
    _, field, reverse, _ = DATA_SORTS[sort_key]
    if sort_key == "short":
        pool = [r for r in records if r["length"] > 0]
    else:
        pool = [r for r in records if r[field] > 0]
    pool.sort(key=lambda r: (r[field], r["created_at"]), reverse=reverse)
    if not reverse:
        # 昇順でも同値は新しい順にしたいので安定ソートで整える
        pool.sort(key=lambda r: r["created_at"], reverse=True)
        pool.sort(key=lambda r: r[field])
    return pool[:limit]


async def reduce_pool(judge_fn, records: list[dict], count: int,
                      stop_at: int = FINALISTS,
                      chunk_size: int = CHUNK_SIZE,
                      keep_per_chunk: int = KEEP_PER_CHUNK,
                      concurrency: int = JUDGE_CONCURRENCY,
                      on_progress=None) -> list[dict]:
    """全メッセージを予選判定で stop_at 件以下まで絞る（トーナメント方式）。

    チャンクごとに判定して上位を残し、stop_at 以下になるまで繰り返す。
    judge_fn(candidates, count) -> [(record, 理由), ...] を想定。
    on_progress(予選ラウンド数, チャンク数, 残り件数) は任意のコールバック。
    """
    pool = list(records)
    semaphore = asyncio.Semaphore(concurrency)

    async def judge_limited(candidates, n):
        async with semaphore:
            return await judge_fn(candidates, n)

    round_no = 0
    while len(pool) > stop_at:
        round_no += 1
        chunks = [pool[i:i + chunk_size]
                  for i in range(0, len(pool), chunk_size)]
        keep = max(count, keep_per_chunk)
        results = await asyncio.gather(
            *(judge_limited(chunk, keep) for chunk in chunks),
            return_exceptions=True)
        winners: list[dict] = []
        failures = 0
        for result in results:
            if isinstance(result, Exception):
                failures += 1
                LOGGER.warning("予選判定チャンク失敗: %s", result)
                continue
            winners.extend(record for record, _ in result)
        if not winners:
            raise RuntimeError("主観判定がすべて失敗しました")
        if failures:
            LOGGER.warning("予選判定 %d/%d チャンク失敗", failures, len(chunks))
        pool = winners
        if on_progress is not None:
            await on_progress(round_no, len(chunks), len(pool))
    return pool


def build_final_task_content(user_name: str, criterion: str,
                             finalists: list[dict], count: int,
                             total: int) -> str:
    """連携先Claudeへの決勝判定タスク本文。返信がそのまま結果投稿になる。"""
    lines = [
        f"【ランキング決勝判定】{user_name} のメッセージ全{total}件を"
        f"「{criterion}」で予選判定し、決勝候補{len(finalists)}件に絞りました。",
        f"この中から「{criterion}」に最も当てはまる順に上位{count}件を選び、",
        "次の形式で返信してください（理由は一文、全体で2000文字以内）:",
        f"## {user_name} のメッセージランキング（{criterion}）",
        "### 1位　理由",
        "> 本文の抜粋",
        "#チャンネル ・ 日付 ・ [メッセージへ](URL)",
        "",
        "決勝候補:",
    ]
    for i, r in enumerate(finalists, 1):
        date = r["created_at"].astimezone(JST).strftime("%Y/%m/%d")
        lines.append(f"{i}. {r['content']}")
        lines.append(f"   （#{r['channel']} ・ {date} ・ {r['url']}）")
    return "\n".join(lines)


def build_judge_prompt(criterion: str, candidates: list[dict], count: int) -> str:
    lines = [
        "以下はあるユーザーのDiscordメッセージ一覧です。",
        f"「{criterion}」という基準で、最も当てはまる順に上位{count}件を選んでください。",
        "各件に、その基準に当てはまる理由を一文で添えてください。",
        '出力はJSONのみ: {"ranking": [{"index": 番号, "reason": "理由"}, ...]}',
        "",
    ]
    for i, r in enumerate(candidates, 1):
        lines.append(f"{i}. {r['content']}")
    return "\n".join(lines)


def parse_judge_response(text: str, candidates: list[dict],
                         count: int) -> list[tuple[dict, str]]:
    """Groq応答JSONを (record, 理由) のリストにする。不正な要素は捨てる。"""
    m = re.search(r"\{.*\}", text or "", re.DOTALL)
    if not m:
        return []
    try:
        data = json.loads(m.group(0))
    except ValueError:
        return []
    result: list[tuple[dict, str]] = []
    seen: set[int] = set()
    for item in data.get("ranking") or []:
        try:
            index = int(item.get("index"))
        except (TypeError, ValueError, AttributeError):
            continue
        if not 1 <= index <= len(candidates) or index in seen:
            continue
        seen.add(index)
        reason = str(item.get("reason") or "").strip()
        result.append((candidates[index - 1], reason))
        if len(result) >= count:
            break
    return result


def format_entry(rank: int, record: dict, value_text: str) -> str:
    date = record["created_at"].astimezone(JST).strftime("%Y/%m/%d")
    return (f"### {rank}位　{value_text}\n"
            f"> {record['snippet']}\n"
            f"#{record['channel']} ・ {date} ・ [メッセージへ]({record['url']})")


class MessageRank(commands.Cog):
    def __init__(self, bot: commands.Bot):
        self.bot = bot
        config = getattr(bot, "config", {}) or {}
        self.api_key = config.get("GROQ_API") or config.get("GROQ_API_KEY") or ""
        self.model = config.get("GROQ_MODEL") or GROQ_MODEL
        self.base_url = (config.get("GROQ_BASE_URL") or GROQ_BASE_URL).rstrip("/")
        self._running: set[int] = set()

    async def _targets(self, guild: discord.Guild):
        """Bot が履歴を読めるチャンネルとスレッドを列挙する（重複は除く）。"""
        seen: set[int] = set()
        me = guild.me

        def readable(channel) -> bool:
            try:
                perms = channel.permissions_for(me)
            except Exception:
                return False
            return perms.view_channel and perms.read_message_history

        for channel in guild.channels:
            if not hasattr(channel, "history"):
                continue
            if channel.id not in seen and readable(channel):
                seen.add(channel.id)
                yield channel
            for thread in getattr(channel, "threads", []) or []:
                if thread.id not in seen and readable(thread):
                    seen.add(thread.id)
                    yield thread
            archived = getattr(channel, "archived_threads", None)
            if archived is not None:
                try:
                    async for thread in archived(limit=None):
                        if thread.id not in seen and readable(thread):
                            seen.add(thread.id)
                            yield thread
                except (discord.Forbidden, discord.HTTPException):
                    pass

    async def _collect(self, guild: discord.Guild, user_id: int,
                       after: datetime | None) -> tuple[list[dict], int, int]:
        records: list[dict] = []
        scanned = 0
        channels = 0
        async for channel in self._targets(guild):
            channels += 1
            try:
                async for message in channel.history(limit=None, after=after):
                    scanned += 1
                    if message.author.id == user_id:
                        records.append(make_user_record(message))
            except (discord.Forbidden, discord.HTTPException):
                LOGGER.warning("履歴走査に失敗: channel=%s", getattr(channel, "id", "?"))
        return records, scanned, channels

    async def _judge(self, criterion: str, candidates: list[dict],
                     count: int) -> list[tuple[dict, str]]:
        if not self.api_key:
            raise RuntimeError("Groq APIキーが未設定のため主観判定ができません")
        payload = {
            "model": self.model,
            "messages": [{"role": "user",
                          "content": build_judge_prompt(criterion, candidates, count)}],
            "temperature": 0.3,
            "max_completion_tokens": 1500,
        }
        if self.model.startswith("openai/gpt-oss"):
            payload["reasoning_effort"] = "low"
        headers = {"Authorization": f"Bearer {self.api_key}"}
        timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SECONDS)
        last_error: Exception | None = None
        async with aiohttp.ClientSession(timeout=timeout) as session:
            for attempt in range(JUDGE_MAX_RETRIES + 1):
                try:
                    async with session.post(f"{self.base_url}/chat/completions",
                                            json=payload, headers=headers) as resp:
                        if resp.status == 429:
                            # TPM制限。retry-after（秒）だけ待って再試行する
                            try:
                                wait = float(resp.headers.get("retry-after", "30"))
                            except ValueError:
                                wait = 30.0
                            last_error = RuntimeError("Groq HTTP 429 (TPM制限)")
                            LOGGER.info("Groq 429: %.0f秒待って再試行 (%d/%d)",
                                        wait, attempt + 1, JUDGE_MAX_RETRIES)
                            await asyncio.sleep(min(wait, 70) + 1)
                            continue
                        if resp.status >= 500:
                            last_error = RuntimeError(f"Groq HTTP {resp.status}")
                            await asyncio.sleep(2)
                            continue
                        if resp.status != 200:
                            body = await resp.text()
                            raise RuntimeError(f"Groq HTTP {resp.status}: {body[:200]}")
                        data = await resp.json()
                except (aiohttp.ClientError, asyncio.TimeoutError) as error:
                    last_error = error
                    await asyncio.sleep(2)
                    continue
                text = ((data.get("choices") or [{}])[0].get("message") or {}).get("content") or ""
                return parse_judge_response(text, candidates, count)
        raise RuntimeError(f"主観判定に失敗しました: {last_error}")

    async def _run(self, guild: discord.Guild, status: discord.Message,
                   user: discord.abc.User, sort_text: str,
                   count: int, scope_label: str, after: datetime | None):
        handed_off = False
        try:
            records, scanned, channels = await self._collect(guild, user.id, after)
            kind, key = parse_sort(sort_text)
            header = (f"## {user.display_name} のメッセージランキング"
                      f"（{sort_text}・{scope_label}）\n"
                      f"走査：{channels}チャンネル・スレッド／{scanned}件中"
                      f" 本人のメッセージ{len(records)}件")
            if not records:
                await status.edit(content=header + "\n対象メッセージは見つからなかったよ。",
                                  view=None)
                return
            if kind == "data":
                _, _, _, value_format = DATA_SORTS[key]
                top = rank_data(records, key, count)
                entries = [format_entry(i, r, value_format(r))
                           for i, r in enumerate(top, 1)]
                pages = _paginate(header, entries,
                                  "条件に合うメッセージは見つからなかったよ。")
            else:
                candidates = [r for r in records if r["content"]]
                if not candidates:
                    await status.edit(
                        content=header + "\n本文のあるメッセージがなかったよ。",
                        view=None)
                    return
                await status.edit(
                    content=f"🤔 全{len(candidates)}件を「{key}」で予選判定中…")

                async def on_progress(round_no, chunks, remaining):
                    await status.edit(
                        content=(f"🤔 「{key}」予選{round_no}回戦終了"
                                 f"（{chunks}グループ判定、残り{remaining}件）…"))

                finalists = await reduce_pool(
                    lambda cands, n: self._judge(key, cands, n),
                    candidates, count, on_progress=on_progress)
                header += f"\n-# 主観判定：全{len(candidates)}件を予選判定"
                relay = self._relay_cog()
                if relay is not None and relay.enabled:
                    # 決勝は連携先Claudeに任せる。無応答ならGroqで決勝（_watch_final）
                    content = build_final_task_content(
                        user.display_name, key, finalists, count, len(candidates))
                    if await relay.enqueue_task(status, "ranking_final", content,
                                                author=user.display_name):
                        await status.edit(
                            content=(header + f"\n🤔 決勝候補{len(finalists)}件の"
                                     "判定を連携先Claudeに依頼中…"))
                        asyncio.create_task(self._watch_final(
                            guild, status, header, key, finalists, count))
                        handed_off = True
                        return  # _running の解放は _watch_final が行う
                judged = await self._judge(key, finalists, count)
                entries = [format_entry(i, r, reason or "（理由なし）")
                           for i, (r, reason) in enumerate(judged, 1)]
                pages = _paginate(header, entries,
                                  "判定結果を取得できなかったよ。もう一度試してね。")
            view = RankingView(pages) if len(pages) > 1 else None
            await status.edit(content=pages[0], view=view)
        except Exception as error:
            LOGGER.exception("message-rank 失敗")
            await status.edit(content=f"ランキング作成に失敗しました: {error}", view=None)
        finally:
            if not handed_off:
                self._running.discard(guild.id)

    def _relay_cog(self):
        """リレーCog（cogs/relay_bridge.py）を返す。未登録・取得失敗なら None。"""
        try:
            return self.bot.get_cog("RelayBridge")
        except Exception:
            return None

    async def _watch_final(self, guild: discord.Guild, status: discord.Message,
                           header: str, criterion: str,
                           finalists: list[dict], count: int):
        """連携先Claudeの決勝判定を待ち、無応答ならGroqで決勝判定する。"""
        try:
            relay = self._relay_cog()
            waited = 0
            while waited < FINAL_TIMEOUT_SECONDS:
                await asyncio.sleep(FINAL_POLL_SECONDS)
                waited += FINAL_POLL_SECONDS
                item = await relay.queue.get(str(status.id)) if relay else None
                if item is not None and item.get("state") == "done" \
                        and not item.get("silent"):
                    await status.edit(
                        content=header + "\n決勝判定は下の返信（連携先Claude）を見てね。",
                        view=None)
                    return
                if item is not None and item.get("silent"):
                    break  # 無言判定＝結果なし。Groq決勝へ
            # タイムアウト: Groqで決勝判定し、遅延返信を止める
            if relay is not None:
                await relay.mark_fallback_done(status.id)
            judged = await self._judge(criterion, finalists, count)
            entries = [format_entry(i, r, reason or "（理由なし）")
                       for i, (r, reason) in enumerate(judged, 1)]
            pages = _paginate(
                header + "\n-# 連携先Claudeが無応答のためGroqで決勝判定",
                entries, "判定結果を取得できなかったよ。もう一度試してね。")
            view = RankingView(pages) if len(pages) > 1 else None
            await status.edit(content=pages[0], view=view)
        except Exception as error:
            LOGGER.exception("message-rank 決勝判定の監視に失敗")
            try:
                await status.edit(
                    content=f"ランキング作成に失敗しました: {error}", view=None)
            except Exception:
                pass
        finally:
            self._running.discard(guild.id)

    @app_commands.command(
        name="message-rank",
        description="指定ユーザーのメッセージを指定したソートでランキング（データ系／主観判定）")
    @app_commands.describe(
        user="対象ユーザー",
        sort="ソート（例: リアクション合計が多い順／長文／やさしさ／面白さ）",
        count="表示する件数（1〜25、省略時は10）",
        scope="対象期間（省略時は今年）",
    )
    @app_commands.choices(scope=[
        app_commands.Choice(name="今年", value="year"),
        app_commands.Choice(name="過去1年", value="past_year"),
        app_commands.Choice(name="全期間", value="all"),
    ])
    @app_commands.guild_only()
    async def message_rank(self, interaction: discord.Interaction,
                           user: discord.Member, sort: str,
                           count: int = DEFAULT_COUNT, scope: str = "year"):
        guild = interaction.guild
        if guild.id in self._running:
            await interaction.response.send_message(
                "このサーバーでは既に集計が実行中です。終わってからもう一度どうぞ。",
                ephemeral=True)
            return
        if not 1 <= count <= MAX_COUNT:
            await interaction.response.send_message(
                f"件数は1〜{MAX_COUNT}で指定してください。", ephemeral=True)
            return
        if not sort.strip():
            await interaction.response.send_message(
                "sort にソートを指定してください。", ephemeral=True)
            return
        self._running.add(guild.id)
        after = period_start(scope)
        if scope == "past_year":
            scope_label = "過去1年"
        elif after is not None:
            scope_label = f"{after.year}年"
        else:
            scope_label = "全期間"
        await interaction.response.send_message(
            f"{user.display_name} の「{sort}」ランキングの集計を開始します"
            f"（{scope_label}）。結果はこのチャンネルに出します。", ephemeral=True)
        status = await interaction.channel.send(
            f"🔍 {user.display_name} のメッセージを集計中… サーバーの履歴を走査しています")
        asyncio.create_task(self._run(
            guild, status, user, sort.strip(), count, scope_label, after))

    @message_rank.autocomplete("sort")
    async def sort_autocomplete(self, interaction: discord.Interaction,
                                current: str) -> list[app_commands.Choice[str]]:
        return [app_commands.Choice(name=s, value=s)
                for s in SORT_SUGGESTIONS if current in s][:25]


async def setup(bot: commands.Bot):
    await bot.add_cog(MessageRank(bot))
