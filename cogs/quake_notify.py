"""地震通知: P2P地震情報の WebSocket から地震情報と緊急地震速報を受けて投稿する。

設計原則（仕様書 quake-notify-spec）: 表示する予想震度・到達予想時刻はすべて
気象庁が発表し P2P地震情報が中継した値をそのまま使う「伝達」に限定し、
Bot は対象地域の選択・転記・残り秒数の差分表示だけを行う。

投稿先（既定値はコード内。.env で上書き可）:
  QUAKE_CHANNEL_NATIONWIDE_ID  全国の地震情報（最大震度2以上）
  QUAKE_CHANNEL_NAGANO_ID      長野県の地震情報（県内震度1以上）と EEW
  QUAKE_COUNTDOWN_INTERVAL     EEW カウントダウンの編集間隔秒（既定2）
"""
from __future__ import annotations

import asyncio
import io
import json
import logging
import math
import re
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import aiohttp
import discord
from discord import app_commands
from discord.ext import commands

from cogs import quake_map

LOGGER = logging.getLogger(__name__)
JST = ZoneInfo("Asia/Tokyo")
WS_URL = "wss://api.p2pquake.net/v2/ws"

EMOJI_DIR = Path(__file__).parent.parent / "assets" / "emoji"

# 投稿先チャンネルの既定値（countdown と同じ流儀でコードに持つ。.env で上書き可）
DEFAULT_NATIONWIDE_CHANNEL_ID = 1579056501623103529
DEFAULT_NAGANO_CHANNEL_ID = 1579056525043966003

SCALE_LABELS = {10: "1", 20: "2", 30: "3", 40: "4", 45: "5弱", 50: "5強",
                55: "6弱", 60: "6強", 70: "7"}
BADGE_NAMES = {10: "s1", 20: "s2", 30: "s3", 40: "s4", 45: "s5l", 50: "s5u",
               55: "s6l", 60: "s6u", 70: "s7"}

NATIONWIDE_MIN_SCALE = 20   # 全国チャンネル: 最大震度2以上
NAGANO_MIN_SCALE = 10       # 長野チャンネル: 県内震度1以上
EEW_MIN_SCALE = 40          # EEW: 予想震度4以上
EVERYONE_SCALE = 45         # 長野で5弱以上なら @everyone

TSUNAMI_TEXTS = {
    "None": "この地震による津波の心配はありません",
    "Unknown": "津波の有無は不明です",
    "Checking": "津波の有無を調査中です",
    "NonEffective": "若干の海面変動があるかもしれませんが、被害の心配はありません",
    "Watch": "津波注意報が発表されています",
    "Warning": "津波警報等が発表されています",
}

# 長野県の全市町村（観測点名 addr の先頭一致で市町村名を取り出すため）
NAGANO_MUNICIPALITIES = [
    "長野市", "松本市", "上田市", "岡谷市", "飯田市", "諏訪市", "須坂市", "小諸市",
    "伊那市", "駒ヶ根市", "中野市", "大町市", "飯山市", "茅野市", "塩尻市", "佐久市",
    "千曲市", "東御市", "安曇野市",
    "小海町", "川上村", "南牧村", "南相木村", "北相木村", "佐久穂町", "軽井沢町",
    "御代田町", "立科町", "青木村", "長和町", "下諏訪町", "富士見町", "原村",
    "辰野町", "箕輪町", "飯島町", "南箕輪村", "中川村", "宮田村", "松川町",
    "高森町", "阿南町", "阿智村", "平谷村", "根羽村", "下條村", "売木村",
    "天龍村", "泰阜村", "喬木村", "豊丘村", "大鹿村", "上松町", "南木曽町",
    "木祖村", "大桑村", "木曽町", "麻績村", "生坂村", "山形村", "朝日村",
    "筑北村", "池田町", "松川村", "白馬村", "小谷村", "坂城町", "小布施町",
    "高山村", "山ノ内町", "木島平村", "野沢温泉村", "信濃町", "小川村",
    "飯綱町", "栄村",
]


def scale_label(code) -> str:
    try:
        code = int(code)
    except (TypeError, ValueError):
        return "不明"
    if code in SCALE_LABELS:
        return SCALE_LABELS[code]
    if code >= 70:
        return "7"
    if code <= 0:
        return "不明"
    return f"{code / 10:g}"


def format_scale_range(scale_from, scale_to) -> str:
    """EEW の予想震度範囲。scaleTo=99 は上限なし（〜以上）。"""
    label_from = scale_label(scale_from)
    try:
        scale_to = int(scale_to)
    except (TypeError, ValueError):
        return label_from
    if scale_to == 99 or scale_to <= int(scale_from):
        return f"{label_from}以上" if scale_to == 99 else label_from
    return f"{label_from}〜{scale_label(scale_to)}"


def parse_p2p_time(text: str) -> datetime:
    """P2P の時刻文字列（JST, "YYYY/MM/DD HH:MM:SS[.fff]"）を datetime にする。"""
    text = text.strip()
    fmt = "%Y/%m/%d %H:%M:%S.%f" if "." in text else "%Y/%m/%d %H:%M:%S"
    return datetime.strptime(text, fmt).replace(tzinfo=JST)


def depth_text(depth) -> str:
    try:
        depth = int(depth)
    except (TypeError, ValueError):
        return "深さ不明"
    if depth == 0:
        return "深さごく浅い"
    if depth < 0:
        return "深さ不明"
    return f"深さ約{depth}km"


def magnitude_text(magnitude) -> str | None:
    try:
        magnitude = float(magnitude)
    except (TypeError, ValueError):
        return None
    if magnitude < 0:
        return None
    return f"M{magnitude:g}"


def tsunami_text(code) -> str | None:
    return TSUNAMI_TEXTS.get(code)


def municipality_name(addr: str) -> str:
    """観測点名（例: 茅野市葛井公園）から市町村名（茅野市）を取り出す。"""
    best = None
    for name in NAGANO_MUNICIPALITIES:
        if addr.startswith(name) and (best is None or len(name) > len(best)):
            best = name
    if best:
        return best
    m = re.match(r"(.+?[市町村])", addr)
    return m.group(1) if m else addr


def nagano_points(item: dict) -> list[dict]:
    return [p for p in item.get("points", []) if p.get("pref") == "長野県"]


def nagano_max_scale(item: dict) -> int:
    scales = [int(p.get("scale", 0)) for p in nagano_points(item)]
    return max(scales) if scales else 0


def quake_targets(item: dict) -> tuple[bool, bool]:
    """(全国チャンネル対象か, 長野チャンネル対象か)。"""
    eq = item.get("earthquake", {})
    nationwide = int(eq.get("maxScale", 0)) >= NATIONWIDE_MIN_SCALE
    hypo_name = eq.get("hypocenter", {}).get("name", "")
    nagano = nagano_max_scale(item) >= NAGANO_MIN_SCALE or "長野県" in hypo_name
    return nationwide, nagano


def _hypo_line(item: dict) -> str:
    eq = item.get("earthquake", {})
    hypo = eq.get("hypocenter", {})
    parts = [hypo.get("name", "不明"), depth_text(hypo.get("depth"))]
    mag = magnitude_text(hypo.get("magnitude"))
    if mag:
        parts.append(mag)
    return "・".join(parts) + f" / 最大震度: {scale_label(eq.get('maxScale', 0))}"


def _time_line(item: dict) -> str:
    eq_time = parse_p2p_time(item["earthquake"]["time"])
    label = eq_time.strftime("%m/%d %H:%M").lstrip("0").replace("/0", "/")
    return f"{label}ごろ（<t:{int(eq_time.timestamp())}:R>）"


def format_nationwide(item: dict, badge) -> str:
    eq = item.get("earthquake", {})
    hypo = eq.get("hypocenter", {})
    max_scale = int(eq.get("maxScale", 0))
    lines = [
        f"## 震度{badge(max_scale)} （{hypo.get('name', '不明')}）",
        _time_line(item),
        f"震源: {_hypo_line(item)}",
    ]
    tsunami = tsunami_text(eq.get("domesticTsunami"))
    if tsunami:
        lines.append(f"津波: {tsunami}")
    lines.append("-# 出典: P2P地震情報（気象庁発表）")
    return "\n".join(lines)


def _nagano_detail_line(item: dict) -> str | None:
    points = nagano_points(item)
    if not points:
        return None
    if all(p.get("isArea") for p in points):
        ordered = sorted(points, key=lambda p: -int(p.get("scale", 0)))
        body = "、".join(f"{p.get('addr', '')} {scale_label(p.get('scale', 0))}"
                         for p in ordered)
        return f"長野県内の震度: {body}"
    best: dict[str, int] = {}
    for p in points:
        name = municipality_name(p.get("addr", ""))
        best[name] = max(best.get(name, 0), int(p.get("scale", 0)))
    ordered = sorted(best.items(), key=lambda kv: -kv[1])[:5]
    body = "、".join(f"{name} {scale_label(scale)}" for name, scale in ordered)
    return f"主な地点: {body}"


def format_nagano(item: dict, badge) -> str:
    eq = item.get("earthquake", {})
    hypo = eq.get("hypocenter", {})
    pref_scale = nagano_max_scale(item) or int(eq.get("maxScale", 0))
    lines = [
        f"# 震度{badge(pref_scale)} （{hypo.get('name', '不明')}）",
        _time_line(item),
        f"震源: {_hypo_line(item)}",
    ]
    detail = _nagano_detail_line(item)
    if detail:
        lines.append(detail)
    lines.append("-# 出典: P2P地震情報（気象庁発表）")
    return "\n".join(lines)


# ---------- 緊急地震速報（code 556） ----------

def nagano_areas(item: dict) -> list[dict]:
    return [a for a in item.get("areas", [])
            if a.get("pref") == "長野" or a.get("name", "").startswith("長野県")]


def targeted_nagano_areas(item: dict) -> list[dict]:
    areas = [a for a in nagano_areas(item) if int(a.get("scaleFrom", 0)) >= EEW_MIN_SCALE]
    return sorted(areas, key=lambda a: a.get("arrivalTime", ""))


def primary_area(areas: list[dict]) -> dict:
    """カウントダウンの基準地域。松本を含む長野県中部を優先し、無ければ到達が最も早い地域。"""
    for area in areas:
        if area.get("name") == "長野県中部":
            return area
    return areas[0]


def _eew_hypo_line(item: dict) -> str:
    eq = item.get("earthquake", {})
    if eq.get("condition") == "仮定震源要素":
        return "震源: 仮定震源要素（未確定）"
    hypo = eq.get("hypocenter", {})
    parts = [hypo.get("name", "不明")]
    mag = magnitude_text(hypo.get("magnitude"))
    if mag:
        parts.append(mag)
    parts.append(depth_text(hypo.get("depth")))
    return "震源: " + " / ".join(parts)


def format_eew(item: dict, now: datetime, *, arrived: bool = False,
               cancelled: bool = False, out_of_area: bool = False,
               everyone: bool = False) -> str:
    issue = item.get("issue", {})
    serial = issue.get("serial", "?")
    footer = (f"-# 出典: P2P地震情報（気象庁発表）/ 発表 "
              f"{issue.get('time', '')[11:]}・第{serial}報")
    if cancelled:
        return "\n".join([
            "# 緊急地震速報 ― 取り消されました",
            "先ほどの緊急地震速報は取り消されました。",
            footer,
        ])
    areas = targeted_nagano_areas(item)
    if out_of_area or not areas:
        return "\n".join([
            "# 緊急地震速報 ― 長野県は対象地域から外れました",
            _eew_hypo_line(item),
            footer,
        ])
    primary = primary_area(areas)
    lines = []
    if everyone:
        lines.append("@everyone 長野県に強い揺れが予想されています")
    lines.append(f"# 緊急地震速報 ― 震度{scale_label(primary.get('scaleFrom', 0))} "
                 f"（{primary.get('name', '')}）")
    lines.append(_eew_hypo_line(item))
    for area in areas:
        arrival = parse_p2p_time(area["arrivalTime"])
        remaining = math.ceil((arrival - now).total_seconds())
        rng = format_scale_range(area.get("scaleFrom", 0), area.get("scaleTo", 0))
        if arrived or remaining < 0:
            lines.append(f"{area.get('name', '')}: 予想震度 {rng}・"
                         f"到達予想 {arrival.strftime('%H:%M:%S')}")
        else:
            lines.append(f"{area.get('name', '')}: 予想震度 {rng}・"
                         f"到達予想 {arrival.strftime('%H:%M:%S')}（あと {remaining} 秒）")
    arrival = parse_p2p_time(primary["arrivalTime"])
    if arrived:
        lines.append(f"{primary.get('name', '')}の到達予想時刻 "
                     f"{arrival.strftime('%H:%M:%S')} を過ぎました")
    else:
        remaining = max(0, math.ceil((arrival - now).total_seconds()))
        label = "松本" if primary.get("name") == "長野県中部" else primary.get("name", "")
        lines.append(f"# {label} ゆれ到達まで あと {remaining} 秒")
    lines.append(footer)
    return "\n".join(lines)


# ---------- デバッグ用サンプル（/quake-test） ----------

def _now_str(now: datetime) -> str:
    return now.strftime("%Y/%m/%d %H:%M:%S")


def debug_quake_item(kind: str, now: datetime) -> dict:
    """テスト送信用の地震情報サンプル（本物の payload と同じ形、時刻は now）。"""
    if kind == "nagano":
        return {
            "code": 551,
            "issue": {"type": "ScalePrompt", "time": _now_str(now), "source": "気象庁"},
            "earthquake": {
                "time": _now_str(now.replace(second=0)),
                "hypocenter": {"name": "長野県南部", "depth": 10, "latitude": 35.9,
                               "longitude": 138.0, "magnitude": 3.7},
                "maxScale": 30, "domesticTsunami": "None",
            },
            "points": [
                {"pref": "長野県", "addr": "長野県南部", "scale": 30, "isArea": True},
                {"pref": "長野県", "addr": "長野県中部", "scale": 20, "isArea": True},
                {"pref": "長野県", "addr": "長野県北部", "scale": 10, "isArea": True},
            ],
        }
    return {
        "code": 551,
        "issue": {"type": "ScalePrompt", "time": _now_str(now), "source": "気象庁"},
        "earthquake": {
            "time": _now_str(now.replace(second=0)),
            "hypocenter": {"name": "静岡県中部", "depth": 10, "latitude": 34.9,
                           "longitude": 138.2, "magnitude": 4.1},
            "maxScale": 30, "domesticTsunami": "None",
        },
        "points": [
            {"pref": "静岡県", "addr": "静岡県中部", "scale": 30, "isArea": True},
        ],
    }


def debug_eew_item(now: datetime) -> dict:
    """テスト送信用の EEW サンプル。到達予想は now の約75秒後（中部）でカウントダウンを見られる。"""
    fmt = "%Y/%m/%d %H:%M:%S"
    return {
        "code": 556,
        "issue": {"eventId": f"debug-{int(now.timestamp())}", "serial": "1",
                  "time": _now_str(now)},
        "earthquake": {
            "originTime": _now_str(now),
            "arrivalTime": _now_str(now + timedelta(seconds=5)),
            "condition": "",
            "hypocenter": {"name": "長野県南部", "depth": 10, "latitude": 35.9,
                           "longitude": 138.0, "magnitude": 5.4},
            "maxScale": 55,
        },
        "areas": [
            {"pref": "長野", "name": "長野県中部", "scaleFrom": 45, "scaleTo": 50,
             "kindCode": "19",
             "arrivalTime": (now + timedelta(seconds=75)).strftime(fmt)},
            {"pref": "長野", "name": "長野県南部", "scaleFrom": 50, "scaleTo": 55,
             "kindCode": "19",
             "arrivalTime": (now + timedelta(seconds=67)).strftime(fmt)},
        ],
        "cancelled": False,
    }


class QuakeNotify(commands.Cog):
    """P2P地震情報を受けて、地震情報と EEW を決まったチャンネルへ投稿する。"""

    def __init__(self, bot: commands.Bot):
        self.bot = bot
        config = getattr(bot, "config", {}) or {}
        self.nationwide_id = self._config_int(config, "QUAKE_CHANNEL_NATIONWIDE_ID") \
            or DEFAULT_NATIONWIDE_CHANNEL_ID
        self.nagano_id = self._config_int(config, "QUAKE_CHANNEL_NAGANO_ID") \
            or DEFAULT_NAGANO_CHANNEL_ID
        try:
            self.countdown_interval = float(config.get("QUAKE_COUNTDOWN_INTERVAL", 2))
        except (TypeError, ValueError):
            self.countdown_interval = 2.0
        self._badges: dict[tuple[int, int], str] = {}
        self._emoji_guilds: set[int] = set()
        self._quake_posts: dict[str, dict[str, dict[str, discord.Message]]] = {}
        self._eew_states: dict[str, dict] = {}
        self._eew_closed: dict[str, None] = {}  # 終了した EEW の eventId（再投稿防止）
        self._ws_task: asyncio.Task | None = None
        self._emoji_task: asyncio.Task | None = None

    @staticmethod
    def _config_int(config: dict, key: str) -> int | None:
        try:
            return int(config.get(key))
        except (TypeError, ValueError):
            return None

    @property
    def enabled(self) -> bool:
        return self.nationwide_id is not None or self.nagano_id is not None

    async def cog_load(self):
        if not self.enabled:
            LOGGER.info("地震通知はチャンネル未設定のため無効です")
            return
        self._emoji_task = asyncio.create_task(self._ensure_emojis())
        self._ws_task = asyncio.create_task(self._ws_loop())

    async def cog_unload(self):
        for task in (self._ws_task, self._emoji_task):
            if task:
                task.cancel()
        for state in self._eew_states.values():
            task = state.get("task")
            if task:
                task.cancel()
        self._eew_states.clear()

    # ---------- 震度バッジ絵文字 ----------

    def _badge(self, guild_id: int, scale: int) -> str:
        return self._badges.get((guild_id, int(scale))) or scale_label(scale)

    async def _ensure_emojis(self) -> None:
        """投稿先サーバーに震度バッジが無ければ Bot 経由で登録する（権限が無ければ諦める）。"""
        try:
            await self.bot.wait_until_ready()
            for channel_id in {self.nationwide_id, self.nagano_id} - {None}:
                channel = await self._get_channel(channel_id)
                guild = getattr(channel, "guild", None)
                if guild is None or guild.id in self._emoji_guilds:
                    continue
                self._emoji_guilds.add(guild.id)
                existing = {e.name: e for e in guild.emojis}
                for code, name in BADGE_NAMES.items():
                    if name in existing:
                        self._badges[(guild.id, code)] = str(existing[name])
                        continue
                    path = EMOJI_DIR / f"{name}.png"
                    try:
                        emoji = await guild.create_custom_emoji(
                            name=name, image=path.read_bytes())
                        self._badges[(guild.id, code)] = str(emoji)
                        LOGGER.info("震度バッジ %s をサーバー %s に登録しました", name, guild.id)
                    except (discord.Forbidden, discord.HTTPException, OSError) as exc:
                        LOGGER.warning("震度バッジ %s の登録をスキップしました: %s", name, exc)
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.exception("震度バッジの確認に失敗しました")

    # ---------- 受信ループ ----------

    async def _ws_loop(self) -> None:
        backoff = 5.0
        while True:
            try:
                async with aiohttp.ClientSession(
                        headers={"User-Agent": "faa-bot/quake-notify"}) as session:
                    async with session.ws_connect(WS_URL, heartbeat=60) as ws:
                        LOGGER.info("P2P地震情報 WebSocket に接続しました")
                        backoff = 5.0
                        async for msg in ws:
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                await self._dispatch(msg.data)
                            elif msg.type in (aiohttp.WSMsgType.CLOSED,
                                              aiohttp.WSMsgType.ERROR):
                                break
            except asyncio.CancelledError:
                raise
            except Exception:
                LOGGER.exception("P2P地震情報 WebSocket でエラー。再接続します")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 300)

    async def _dispatch(self, raw: str) -> None:
        try:
            item = json.loads(raw)
        except ValueError:
            return
        if not isinstance(item, dict):
            return
        try:
            if item.get("code") == 551:
                await self.handle_quake(item)
            elif item.get("code") == 556:
                await self.handle_eew(item)
        except Exception:
            LOGGER.exception("地震情報の処理に失敗しました (code=%s)", item.get("code"))

    # ---------- 投稿の共通処理 ----------

    async def _get_channel(self, channel_id: int):
        channel = self.bot.get_channel(channel_id)
        if channel is None:
            channel = await self.bot.fetch_channel(channel_id)
        return channel

    async def _render_map_file(self, hypocenter, circles, filename: str):
        try:
            loop = asyncio.get_running_loop()
            data = await loop.run_in_executor(
                None, quake_map.render_map, hypocenter, circles)
            return discord.File(io.BytesIO(data), filename=filename)
        except Exception:
            LOGGER.exception("地震地図の描画に失敗しました（本文のみ投稿します）")
            return None

    @staticmethod
    def _hypocenter_tuple(item: dict):
        hypo = item.get("earthquake", {}).get("hypocenter", {})
        lat, lon = hypo.get("latitude"), hypo.get("longitude")
        if not lat or not lon:
            return None
        return (float(lat), float(lon), hypo.get("name", ""))

    def _close_eew(self, event_id: str) -> None:
        self._eew_states.pop(event_id, None)
        self._eew_closed[event_id] = None
        while len(self._eew_closed) > 100:
            self._eew_closed.pop(next(iter(self._eew_closed)))

    # ---------- 地震情報（551） ----------

    async def handle_quake(self, item: dict, *, debug: bool = False,
                           only_role: str | None = None) -> None:
        issue_type = item.get("issue", {}).get("type")
        if issue_type not in ("ScalePrompt", "ScaleAndDestination", "DetailScale"):
            return
        eq = item.get("earthquake", {})
        key = ("debug|" if debug else "") + \
            f"{eq.get('time')}|{eq.get('hypocenter', {}).get('name', '')}"
        nationwide, nagano = quake_targets(item)
        roles = []
        if nationwide and self.nationwide_id is not None:
            roles.append(("nationwide", self.nationwide_id, format_nationwide, False))
        if nagano and self.nagano_id is not None:
            everyone = not debug and nagano_max_scale(item) >= EVERYONE_SCALE
            roles.append(("nagano", self.nagano_id, format_nagano, everyone))
        if only_role is not None:
            roles = [r for r in roles if r[0] == only_role]
        for role, channel_id, formatter, everyone in roles:
            posted = self._quake_posts.setdefault(key, {}).setdefault(role, {})
            if issue_type == "DetailScale":
                if "detail" in posted:
                    continue
            elif "first" in posted:
                continue
            channel = await self._get_channel(channel_id)
            guild_id = getattr(getattr(channel, "guild", None), "id", 0)
            badge = lambda code, gid=guild_id: self._badge(gid, code)  # noqa: E731
            content = formatter(item, badge)
            if debug:
                content = "【テスト送信】\n" + content
            file = None
            if "first" not in posted:
                if everyone:
                    content = "@everyone 長野県内で震度5弱以上を観測しました\n" + content
                hypo = self._hypocenter_tuple(item)
                if hypo:
                    circles = quake_map.circles_for_quake(
                        hypo[0], hypo[1], int(eq.get("maxScale", 0)))
                    file = await self._render_map_file(hypo, circles, "quake_map.png")
            send_kwargs = {}
            if file is not None:
                send_kwargs["file"] = file
            reply_to = posted.get("first") if issue_type == "DetailScale" else None
            if reply_to is not None:
                message = await reply_to.reply(content, **send_kwargs)
            else:
                message = await channel.send(content, **send_kwargs)
            if issue_type == "DetailScale":
                posted["detail"] = message
                posted.setdefault("first", message)
            else:
                posted["first"] = message

    # ---------- 緊急地震速報（556） ----------

    async def handle_eew(self, item: dict, *, debug: bool = False) -> None:
        if self.nagano_id is None:
            return
        issue = item.get("issue", {})
        event_id = issue.get("eventId")
        if not event_id:
            return
        try:
            serial = int(issue.get("serial", 0))
        except (TypeError, ValueError):
            serial = 0
        state = self._eew_states.get(event_id)
        if item.get("cancelled"):
            if state:
                await self._finish_eew(state, format_eew(
                    state["item"], datetime.now(JST), cancelled=True))
            return
        if state is None and event_id in self._eew_closed:
            return
        targeted = targeted_nagano_areas(item)
        if not targeted:
            if state:
                await self._finish_eew(state, format_eew(
                    item, datetime.now(JST), out_of_area=True))
            return
        if state is not None:
            if serial > state["serial"]:
                state["serial"] = serial
                state["item"] = item
            return
        channel = await self._get_channel(self.nagano_id)
        everyone = not debug and \
            any(int(a.get("scaleFrom", 0)) >= EVERYONE_SCALE for a in targeted)
        now = datetime.now(JST)
        primary = primary_area(targeted)
        arrived = now >= parse_p2p_time(primary["arrivalTime"])
        content = format_eew(item, now, arrived=arrived, everyone=everyone)
        if debug:
            content = "【テスト送信】\n" + content
        hypo = self._hypocenter_tuple(item)
        circles = quake_map.circles_for_eew(item.get("areas", []))
        file = await self._render_map_file(hypo, circles, "eew_map.png")
        send_kwargs = {}
        if file is not None:
            send_kwargs["file"] = file
        message = await channel.send(content, **send_kwargs)
        if arrived:
            self._close_eew(event_id)
            return
        state = {
            "event_id": event_id,
            "serial": serial,
            "item": item,
            "message": message,
            "everyone": everyone,
            "debug": debug,
            "last_text": content,
            "task": None,
        }
        self._eew_states[event_id] = state
        state["task"] = asyncio.create_task(self._countdown_loop(state))

    async def _countdown_loop(self, state: dict) -> None:
        failures = 0
        try:
            while True:
                await asyncio.sleep(self.countdown_interval)
                if self._eew_states.get(state["event_id"]) is not state:
                    return
                item = state["item"]
                targeted = targeted_nagano_areas(item)
                if not targeted:
                    return
                now = datetime.now(JST)
                primary = primary_area(targeted)
                arrival = parse_p2p_time(primary["arrivalTime"])
                arrived = now >= arrival
                text = format_eew(item, now, arrived=arrived,
                                  everyone=state["everyone"])
                if state.get("debug"):
                    text = "【テスト送信】\n" + text
                if text != state["last_text"]:
                    try:
                        await state["message"].edit(content=text)
                        state["last_text"] = text
                        failures = 0
                    except discord.HTTPException:
                        failures += 1
                        if failures >= 5:
                            LOGGER.warning("EEW カウントダウンの編集に連続失敗したため終了します")
                            self._close_eew(state["event_id"])
                            return
                if arrived:
                    self._close_eew(state["event_id"])
                    return
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.exception("EEW カウントダウンでエラーが発生しました")
            self._close_eew(state["event_id"])

    async def _finish_eew(self, state: dict, final_text: str) -> None:
        self._close_eew(state["event_id"])
        task = state.get("task")
        if task and task is not asyncio.current_task():
            task.cancel()
        try:
            await state["message"].edit(content=final_text)
        except discord.HTTPException:
            LOGGER.warning("EEW の最終編集に失敗しました")

    # ---------- デバッグ用テスト送信 ----------

    @app_commands.command(
        name="quake-test",
        description="地震通知のテスト送信（管理者のみ・テストでは @everyone は付きません）")
    @app_commands.guild_only()
    @app_commands.describe(kind="送るテストの種類")
    @app_commands.choices(kind=[
        app_commands.Choice(name="地震情報（全国チャンネル）", value="nationwide"),
        app_commands.Choice(name="地震情報（長野チャンネル）", value="nagano"),
        app_commands.Choice(name="緊急地震速報（長野・カウントダウン付き）", value="eew"),
    ])
    async def quake_test(self, interaction: discord.Interaction, kind: str):
        if not interaction.user.guild_permissions.administrator:
            await interaction.response.send_message(
                "⚠️ テスト送信はサーバー管理者のみ実行できます。", ephemeral=True)
            return
        channel_id = self.nagano_id if kind in ("nagano", "eew") else self.nationwide_id
        if channel_id is None:
            await interaction.response.send_message(
                "⚠️ 投稿先チャンネルが未設定のため、テスト送信できません。", ephemeral=True)
            return
        await interaction.response.defer(ephemeral=True)
        now = datetime.now(JST)
        try:
            if kind == "eew":
                await self.handle_eew(debug_eew_item(now), debug=True)
            else:
                await self.handle_quake(debug_quake_item(kind, now),
                                        debug=True, only_role=kind)
        except Exception:
            LOGGER.exception("地震通知のテスト送信に失敗しました")
            await interaction.followup.send("⚠️ テスト送信に失敗しました。", ephemeral=True)
            return
        where = "長野チャンネル" if kind in ("nagano", "eew") else "全国チャンネル"
        await interaction.followup.send(f"✅ {where}へテスト送信しました。", ephemeral=True)


async def setup(bot: commands.Bot):
    await bot.add_cog(QuakeNotify(bot))
