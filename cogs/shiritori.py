"""分野限定しりとり（文系は理系科目、理系は文系科目の用語だけを出す）。

仕様: ~/workspace/your_files/faa-shiritori/bunkei-rikei-shiritori-spec-v0.3.md
対象チャンネル: 1582034092491284511

- 用語は漢字か英語で送る（ひらがな入力も可）。Groq は読みをひらがなに
  直すところまで担当する。科目判定は連携先Claudeがリレー経由で行う。
- 読みで末尾・重複をチェックし、通れば仮に記録してしりとりは判定を
  待たずに続く。判定結果が出たら目印メッセージを編集して出す。
  判定がダメなら ❌ のメッセージを送り直し、21時の好感度減点に記録する。
  判定が来ないときは何もしない（タイムアウト・Groqへの代替なし）。
- んで終わる語と長音ーで終わる語は1つ前の文字から続ける。
  小書き仮名（ゃ・ゅ・ょ・っ等）で終わる語は、対応する大文字
  （や・ゆ・よ・つ等）から続ける。
  重複は日付を超えても不可。
  前の語の末尾と合わない・読みが取れない場合はエラー。
- 通った回答に ✅、エラーに ❌ のリアクションを付ける。
- ターン制ではない。Botの自発投稿のタイミングは連携先Claudeが決める。
  30分ほど止まったらBotが「出すかどうか」をリレーで聞き（kind:
  shiritori_bot_turn_decide）、出す場合は連携先Claudeが用語を返し、
  出さない場合は無言。Bot側の気まぐれ参加（20%）はない。
  決める依頼は前回から30分以上あけて送る。
- Botの出す用語はGroqではなく連携先Claudeがリレー経由で考える。
  10分返信がなければ出さない（Groqへのフォールバックなし）。
  Bot自身の投稿もユーザー回答と同じく判定する。Groqは読みを
  ひらがなに直すだけ、科目判定は連携先Claudeがリレー経由で行う。
  Botの用語に好感度の減点はない（Botに好感度はない）。
- 初回回答時にDMでボタン付きアンケート（文系／理系）を送る。
  /shiritori bunri でも文系／理系を選択・変更できる（省略時は現在の登録を表示）。
- 重複チェックはJSONに保存し、バックアップにも保存する。
- 毎日の好感度判定（21時・知人のMuse）はBotが自動で送る。
  毎日21:00 JSTにその日の daily_summary() をリレーで送る
  （kind: shiritori_daily_affinity）。送信記録が空の日は送らない。
  送信済みの日は store に記録し、再起動・再読込でも二重送信しない。
  21:00にBotが落ちていて後から起動した場合は、当日中であれば
  遅れて送る。管理者は /shiritori daily-affinity でも送れる。
  知人Museは POST /relay/affinity-adjust で1人ずつ増減し、
  終わったら POST /relay/result でタスクを閉じる。
  増減する人がいなければ POST /relay/silent で閉じる。
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import aiohttp
import discord
from discord import app_commands
from discord.ext import commands, tasks

LOGGER = logging.getLogger(__name__)
JST = ZoneInfo("Asia/Tokyo")

CHANNEL_ID = 1582034092491284511
GROQ_MODEL = "openai/gpt-oss-20b"
GROQ_BASE_URL = "https://api.groq.com/openai/v1"
REQUEST_TIMEOUT_SECONDS = 30
JUDGE_MAX_RETRIES = 3

STATE_FILE = Path(__file__).parent.parent / "shiritori_state.json"
BACKUP_FILE = Path(__file__).parent.parent / "shiritori_state_backup.json"

# Botの自発投稿のタイミングは連携先Claudeが決める（Bot側の気まぐれ参加なし）。
# 30分以上止まったら「出すかどうか」を聞く。決める依頼は前回から
# 30分以上あけて送り、待ち受け中の依頼がある間は送らない。
IDLE_MINUTES = 30
IDLE_CHECK_SECONDS = 300
DECIDE_MIN_INTERVAL_MINUTES = 30

# ユーザー回答の科目判定は連携先Claudeにリレーで依頼する（Groqは使わない）。
# 返信はJSONのみ。判定が来ないときは何もしない（タイムアウトなし）。
JUDGE_KIND = "shiritori_judge"
JUDGE_POLL_SECONDS = 20

# 毎日の好感度判定は21:00 JSTにその日の送信記録を連携先Claudeへ送る。
# 知人Museは POST /relay/affinity-adjust で1人ずつ増減し、終わったら
# POST /relay/result でタスクを閉じる（増減する人がいなければ
# POST /relay/silent）。BotはDiscordへの返信を待たない。待ち受けは
# 完了・タイムアウトの監視だけで、タイムアウトしたら
# mark_fallback_done で遅れてきた増減を止める。
DAILY_KIND = "shiritori_daily_affinity"
DAILY_TIME = time(21, 0, tzinfo=JST)
DAILY_ANCHOR_TEXT = "📊 しりとり 21時の好感度判定（知人Muse用）"
DAILY_WATCH_POLL_SECONDS = 20
DAILY_WATCH_TIMEOUT_SECONDS = 3600

# Botの自発投稿は連携先Claudeが決める。Botは「出すかどうか」をリレーで
# 聞くだけで、用語は連携先Claudeが返す（Groqは使わない）。
# 返信はひらがなか漢字の用語そのまま。10分返信がなければ出さない。
BOT_DECIDE_KIND = "shiritori_bot_turn_decide"
BOT_DECIDE_TIMEOUT_SECONDS = 600
BOT_DECIDE_POLL_SECONDS = 20
BOT_DECIDE_MAX_USED_TERMS = 200

# 科目と文理の対応。Groqの判定結果をこの表で文理に分ける。
SUBJECT_FIELD = {
    "数学": "理系", "理科": "理系", "物理": "理系", "化学": "理系",
    "生物": "理系", "地学": "理系", "算数": "理系",
    "国語": "文系", "社会": "文系", "地理": "文系", "歴史": "文系",
    "公民": "文系", "英語": "文系",
}

HIRAGANA_RE = re.compile(r"^[\u3040-\u309fー]+$")
KATAKANA_RE = re.compile(r"^[\u30a0-\u30ffー]+$")


# ダウト／チャレンジの返信は用語回答ではないので判定対象から外す。
# 「ダウト」は「ダウト」だけ（前後の空白・句読点程度は可）の厳密な形。
# 「チャレンジ」は文面に含まれていればチャレンジ判定にする
# （「チャレンジしたい」「チャレンジだと思う」のような文も含む）。
DOUBT_RE = re.compile(r"^ダウト[\s。．.!！?？]*$")


def is_doubt_or_challenge(text: str) -> bool:
    """ダウト／チャレンジの返信なら True（用語判定の対象外）。"""
    t = (text or "").strip()
    return bool(DOUBT_RE.match(t) or "チャレンジ" in t)


def is_reply_message(message) -> bool:
    """何かのメッセージへのリプライなら True（用語判定の対象外）。

    メンションの有無は関係ない。ダウト／チャレンジもリプライで
    来るため、この除外が上位で効く。
    """
    return getattr(message, "reference", None) is not None


def is_kana_only(text: str) -> bool:
    """ひらがなだけ、またはカタカナだけ（長音ー可）なら True。混在・他文字は False。"""
    t = (text or "").strip()
    if not t:
        return False
    return bool(HIRAGANA_RE.match(t) or KATAKANA_RE.match(t))


def kata_to_hira(text: str) -> str:
    """カタカナをひらがなに直す（重複チェック・つなぎ判定の正規化用）。"""
    out = []
    for ch in text:
        code = ord(ch)
        if 0x30A1 <= code <= 0x30F6:
            out.append(chr(code - 0x60))
        else:
            out.append(ch)
    return "".join(out)


def normalize_term(text: str) -> str:
    """重複チェック用のキー。空白を除きカタカナをひらがな化する。"""
    return kata_to_hira("".join((text or "").split()))


SMALL_KANA_TO_LARGE = str.maketrans(
    "ぁぃぅぇぉっゃゅょゎ", "あいうえおつやゆよわ")


def effective_last_kana(term: str) -> str:
    """しりとりのつなぎに使う末尾の文字。

    んで終わる語と長音ーで終わる語は、直前の文字から続ける
    （例: こんぴゅーたー -> た、すきー -> き）。
    末尾にん・ーが連続する場合は、実在の文字に届くまで遡る。
    語全体がん・ーだけの場合はそのまま返す。
    小書き仮名で終わる語は、対応する大文字から続ける
    （例: うじのちょうじゃ -> や。次に「ゃ」から始まる語は
    存在しないため、そのまま要求すると続けられなくなる）。
    """
    t = normalize_term(term)
    if not t:
        return ""
    while len(t) >= 2 and t[-1] in "んー":
        t = t[:-1]
    return t[-1].translate(SMALL_KANA_TO_LARGE)


def expected_start(last_term: str | None) -> str | None:
    """次の回答が始まるべき文字。まだ語がなければ None（何でも可）。"""
    if not last_term:
        return None
    return effective_last_kana(last_term)


def field_of(subject: str | None) -> str | None:
    """科目名から文理を返す。分からなければ None。"""
    if not subject:
        return None
    return SUBJECT_FIELD.get(subject.strip())


_kakasi = None
_kakasi_failed = False


def _get_kakasi():
    """pykakasiの変換器を遅延初期化して返す。使えなければ None。

    辞書の読み込みは初回だけ。インポートに失敗したら以後は試さない。
    """
    global _kakasi, _kakasi_failed
    if _kakasi is None and not _kakasi_failed:
        try:
            from pykakasi import kakasi
            _kakasi = kakasi()
        except Exception:
            _kakasi_failed = True
    return _kakasi


_e2k = None
_e2k_failed = False


def _get_e2k():
    """e2kの変換器（C2K, NGram）を遅延初期化して返す。使えなければ (None, None)。

    モデルの読み込みは初回だけ。インポートや初期化に失敗したら以後は試さない。
    """
    global _e2k, _e2k_failed
    if _e2k is None and not _e2k_failed:
        try:
            from e2k import C2K, NGram
            _e2k = (C2K(), NGram())
        except Exception:
            _e2k_failed = True
    return _e2k if _e2k is not None else (None, None)


# アルファベットの読み（略語を1文字ずつ読む用）。DNA -> でぃーえぬえー。
LETTER_READING = {
    "A": "えー", "B": "びー", "C": "しー", "D": "でぃー", "E": "いー",
    "F": "えふ", "G": "じー", "H": "えいち", "I": "あい", "J": "じぇー",
    "K": "けー", "L": "える", "M": "えむ", "N": "えぬ", "O": "おー",
    "P": "ぴー", "Q": "きゅー", "R": "あーる", "S": "えす", "T": "てぃー",
    "U": "ゆー", "V": "ぶい", "W": "だぶりゅー", "X": "えっくす",
    "Y": "わい", "Z": "ぜっと",
}


def english_reading(term: str) -> str:
    """e2kで英語をひらがな読みに直す。読めなければ "" を返す。

    英字だけの用語が対象。略語（NGramがカタカナ化に不向きと判定）は
    1文字ずつ読む（DNA -> でぃーえぬえー）。それ以外はC2Kでカタカナ化
    してひらがなにする。結果がかなだけのときだけ採用する。
    """
    if not term or not re.fullmatch(r"[A-Za-z]+", term):
        return ""
    try:
        c2k, ngram = _get_e2k()
        if c2k is None:
            return ""
        if ngram is not None and not ngram(term):
            return "".join(LETTER_READING[ch] for ch in term.upper())
        kata = c2k(term)
    except Exception:
        return ""
    hira = normalize_term(kata)
    return hira if hira and is_kana_only(hira) else ""


def dictionary_reading(term: str) -> str:
    """pykakasiで用語をひらがなに直す。読めなければ "" を返す。

    辞書は漢字・かな・カタカナを扱う。英語など辞書で読めない文字は
    そのまま残るため、結果がかなだけのときだけ採用する。
    """
    try:
        converter = _get_kakasi()
        if converter is None:
            return ""
        hira = "".join(part.get("hira", "")
                       for part in converter.convert(term))
    except Exception:
        return ""
    hira = normalize_term(hira)
    return hira if hira and is_kana_only(hira) else ""


def build_reading_prompt(term: str) -> str:
    """Groqへ送る読み変換のプロンプト。短くし、JSONだけ返させる。

    v0.3ではGroqの担当は読みをひらがなに直すところまで。科目判定はしない。
    """
    return (
        "次の用語の読みをひらがなで返してください。\n"
        f"用語: {term}\n"
        "高校の教科書に出る用語として、最も一般的な読みを返してください。\n"
        "漢字ならその読みを、英語ならカタカナ読みをひらがなで書いてください。\n"
        "ひらがな・カタカナで書かれている用語は、そのままひらがなで返してください。\n"
        '出力はJSONのみ: {"kana": "ひらがなの読み"}'
    )


def parse_reading_response(text: str) -> dict:
    """Groq応答JSONを {kana} にする。読みがひらがなだけなければ空 dict。"""
    m = re.search(r"\{.*\}", text or "", re.DOTALL)
    if not m:
        return {}
    try:
        data = json.loads(m.group(0))
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}
    kana = str(data.get("kana") or "").strip()
    if not kana or not is_kana_only(kana):
        return {}
    return {"kana": normalize_term(kana)}


def build_judge_task_content(term: str, reading: str,
                             field: str | None, *, is_bot: bool = False) -> str:
    """連携先Claudeへの科目判定の依頼文。返信はJSONのみと指定する。

    Bot自身の用語の場合は is_bot=True。Botには文系／理系の区別が
    ないことを依頼文に明記する。
    """
    if is_bot:
        field_text = "Bot（文系／理系の区別なし）"
        who = "これはBot自身の用語です（ユーザーの回答ではありません）。\n"
    else:
        field_text = field or "未回答"
        who = ""
    return (
        "分野限定しりとりで、用語の科目判定をしてください。\n"
        + who +
        f"用語: {term}\n"
        f"読み: {reading}\n"
        f"送った人の分野: {field_text}（文系の人は理系科目、理系の人は文系科目の用語だけを出すルールです）\n"
        "読みは辞書で機械変換したもので、誤っていることがあります"
        "（例: ヨウ素デンプン反応→ようもとでんぷんはんのう）。"
        "判定は用語そのもので行い、読みが用語の正しい読みと違うことだけを"
        "理由に不適切にしないでください。用語がひらがなだけで書かれている"
        "場合は、その表記自体が読みです。\n"
        "対象となる言葉は、高校生の教科書や大学入試に出るような言葉のみです。\n"
        "誤った言葉、存在しない言葉、受験に出てこないような適さない言葉、"
        "さすがに簡単すぎる言葉は不適切としてください。\n"
        "科目は次の中から選んでください: 国語・社会・地理・歴史・公民・"
        "数学・理科・物理・化学・生物・地学・英語。\n"
        "理科か社会にカタカナ用語としてある場合は、その科目を優先してください。\n"
        "返信はJSONのみで、余計な文は書かないでください。\n"
        "適切な言葉の場合: "
        '{"verdict": "ok", "subject": "科目", "meaning": "簡潔な意味を1文で", '
        '"reading": "用語の正しい読み（ひらがな）"}。\n'
        "不適切な言葉の場合: "
        '{"verdict": "ng", "reason": "不適切な理由（例: 受験に出てこない言葉です）"}。'
    )


def parse_judge_reply(text: str) -> dict:
    """連携先Claudeの判定返信JSONを確かめる。不正なら空 dict。

    ok なら {"verdict": "ok", "subject": ..., "meaning": ...}、
    ng なら {"verdict": "ng", "reason": ...} を返す。
    ok で正しい読み（reading）がかなで付いていれば、それも返す
    （辞書の誤読を記録側で直すため）。不正な reading は無視する。
    """
    m = re.search(r"\{.*\}", text or "", re.DOTALL)
    if not m:
        return {}
    try:
        data = json.loads(m.group(0))
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}
    verdict = str(data.get("verdict") or "").strip()
    if verdict == "ok":
        subject = str(data.get("subject") or "").strip()
        if not subject:
            return {}
        result = {"verdict": "ok", "subject": subject,
                  "meaning": str(data.get("meaning") or "").strip()}
        corrected = str(data.get("reading") or "").strip()
        if corrected and is_kana_only(corrected):
            result["reading"] = normalize_term(corrected)
        return result
    if verdict == "ng":
        return {"verdict": "ng",
                "reason": str(data.get("reason") or "").strip()}
    return {}


def build_daily_affinity_task_content(day: str, summary: dict) -> str:
    """連携先Claudeへの1日の好感度判定の依頼文。

    summary は ShiritoriStore.daily_summary(day) の返り値
    {user_id: {"field", "subjects", "terms", "penalties"}}。
    判定ルールとタスクの閉じ方（/relay/result か /relay/silent）を
    本文自体に書く。返信はDiscordに投稿されない。
    """
    lines = [
        "分野限定しりとりの1日の好感度判定をしてください。",
        f"対象日: {day}",
        "",
        "【判定ルール】",
        "- 下の一覧にいるユーザーだけが対象です。その日に用語を送っていないユーザーには何もしません。",
        "- 文系の人が理系科目の用語を送っていたらボーナス、理系の人が文系科目の用語を送っていたらボーナスにしてください。",
        "- 分野が合わなくても、送信自体で少しは増やしてください。",
        "- 判定でダメだった用語（penalties）があったユーザーは、その分を減点してください。減点の幅はあなたが決めてください。",
        "- ユーザーの文系／理系は下の field を使ってください（Botが初回回答時にDMで聞いたボタンアンケートの結果です）。field が空のユーザーは分野ボーナスの判定ができないので、送信自体での増加だけにしてください。",
        "",
        "【反映方法】",
        "- POST /relay/affinity-adjust で1人ずつ増減してください。",
        "- URL: https://faa.wispbyte.app/relay/affinity-adjust、ヘッダー: X-Relay-Key。",
        "- 本文: {\"user_id\": <ユーザーID>, \"amount\": <増減量>, "
        "\"reason\": \"しりとり " + day + "分\"}。",
        "- 1回の呼び出しは±200までです。1人の合計が±200を超える場合は、複数回に分けて送ってください。",
        "- 対象はサーバーメンバーのみです。サーバーメンバーでないユーザーには送らないでください。",
        "",
        "【終わり方】",
        "- 全員分の affinity-adjust が終わったら、POST /relay/result でこのタスクを閉じてください。",
        "- URL: https://faa.wispbyte.app/relay/result、ヘッダー: X-Relay-Key。",
        "- 本文: {\"event_id\": <タスクのevent_id>, "
        "\"result\": {\"adjusted\": [<ユーザーIDの文字列>, ...]}}。",
        "- 調整する人が誰もいない場合は、POST /relay/silent に "
        "{\"event_id\": <タスクのevent_id>} を送って閉じてください。",
        "- /relay/reply は使わないでください（チャンネルに投稿されてしまいます）。",
        "- このタスクは1回だけ処理してください。受け取ったら15分以内に終えてください（それ以上かかると再取得され、二重に増減される恐れがあります）。",
        "",
        "【その日の送信記録】",
    ]
    for user_id, entry in summary.items():
        subjects = ", ".join(entry.get("subjects") or []) or "なし"
        terms = ", ".join(entry.get("terms") or []) or "なし"
        penalties = entry.get("penalties") or []
        if penalties:
            penalty_text = ", ".join(
                f"{p.get('term', '')}（理由: {p.get('reason', '')}）"
                for p in penalties)
        else:
            penalty_text = "なし"
        lines.append(f"ユーザー <@{user_id}>（field: {entry.get('field') or '不明'}）")
        lines.append(f"  科目: {subjects}")
        lines.append(f"  用語: {terms}")
        lines.append(f"  ダメだった用語: {penalty_text}")
    return "\n".join(lines)


def build_bot_decide_task_content(start_kana: str,
                                  used_terms: list[str]) -> str:
    """連携先Claudeへの「Botが今、用語を出すかどうか」の依頼文。

    用語を出す場合はひらがなか漢字の用語そのままを返してもらい、
    出さない場合は無言でかまわない。JSONは使わない。
    """
    used = list(used_terms or [])[:BOT_DECIDE_MAX_USED_TERMS]
    lines = [
        "分野限定しりとりで、Botが今、用語を出すかどうか決めてください。",
        "しりとりが30分以上止まっています。",
        f"出す場合は「{start_kana}」から始まる学校の科目の用語を1つだけ、"
        "ひらがなか漢字でそのまま返信してください。",
        "科目は次の中から選んでください: 国語・社会・地理・歴史・公民・"
        "数学・理科・物理・化学・生物・地学・英語。",
        "理科か社会にカタカナ用語としてある場合は、その科目を優先してください。",
        "出さない場合は、無言でかまいません。",
    ]
    if used:
        extra = ""
        if len(used_terms or []) > BOT_DECIDE_MAX_USED_TERMS:
            extra = f"（他 {len(used_terms) - BOT_DECIDE_MAX_USED_TERMS}件）"
        lines.append(f"次の用語はすでに出ているので使えません: {'、'.join(used)}{extra}")
    return "\n".join(lines)


def parse_bot_turn_reply(text: str) -> dict:
    """連携先Claudeの返信JSONを {kana, kanji, subject} にする。不正なら空 dict。

    旧 kind（shiritori_bot_turn）のJSON返信が来た場合の互換用。
    決める依頼（shiritori_bot_turn_decide）の返信は素の用語のはずだが、
    JSONで返ってきた場合、ここで用語だけを取り出して投稿し直す。
    """
    m = re.search(r"\{.*\}", text or "", re.DOTALL)
    if not m:
        return {}
    try:
        data = json.loads(m.group(0))
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}
    kana = str(data.get("kana") or "").strip()
    if not kana:
        return {}
    kanji = str(data.get("kanji") or "").strip()
    subject = str(data.get("subject") or "").strip()
    return {"kana": kana, "kanji": kanji or kana, "subject": subject}


def is_bot_output(text: str) -> bool:
    """Bot自身の判定文・エラー文・考え中表示など、判定対象外の投稿なら True。

    Botの用語そのもの（ひらがな・漢字・英語）は False。判定文は
    「## 用語」から始まるか「科目：」を含むので、ここで弾いて
    自分の出力でループしないようにする。
    """
    t = (text or "").strip()
    if not t:
        return True
    if t.startswith("##"):
        return True
    if "科目：" in t:
        return True
    if t.startswith(("❌", "⚠️", "❓", "🤔", "🤖")):
        return True
    # PR #89 の合格メンション（<@id> ✅判定に合格しました…）と
    # 21時の好感度判定アンカーは Bot自身の通常投稿として送られるため、
    # ここで弾かないと on_message が _handle_self_term で用語回答として
    # 判定してしまう（追加メッセージ自体が回答判定になる）。
    if "判定に合格しました" in t:
        return True
    if t.startswith(DAILY_ANCHOR_TEXT):
        return True
    return False


# ---------- メッセージフォーマット（仕様書の文言そのまま） ----------

def format_judged(kanji: str, subject: str, next_kana: str,
                  ended_with_n: bool = False, prev_kana: str = "") -> str:
    field = field_of(subject) or ""
    label = f"科目：{subject}" + (f"（{field}）" if field else "")
    lines = [f"## {kanji}", label]
    if ended_with_n:
        lines.append(f"「ん」で終わるので、1つ前の「{prev_kana}」から続けます")
    lines.append("")
    lines.append(f"# 次は「{next_kana}」から")
    return "\n".join(lines)


def format_judged_with_meaning(kanji: str, subject: str, meaning: str,
                               next_kana: str, ended_with_n: bool = False,
                               prev_kana: str = "") -> str:
    """判定結果の表示。format_judged に簡潔な意味の1行を入れる。"""
    field = field_of(subject) or ""
    label = f"科目：{subject}" + (f"（{field}）" if field else "")
    lines = [f"## {kanji}", label]
    if ended_with_n:
        lines.append(f"「ん」で終わるので、1つ前の「{prev_kana}」から続けます")
    if meaning:
        lines.append(f"意味：{meaning}")
    lines.append("")
    lines.append(f"# 次は「{next_kana}」から")
    if meaning:
        # ダウトルール：意味には意図的な嘘が混ざることがあるため、
        # 告発の案内を一番最後に入れる（嘘の有無によらず常に入れる）
        lines.append("-# このメッセージに「ダウト」と返信して意図的な嘘を告発する")
    return "\n".join(lines)


def format_judging(kanji: str, next_kana: str,
                   ended_with_n: bool = False, prev_kana: str = "") -> str:
    """判定中の目印メッセージ。判定結果と同じ形で、科目と意味だけ「判定中」。

    okの判定が来たら、このメッセージを編集して科目と意味を埋める
    （次は「う」からの部分は変わらない）。
    """
    lines = [f"## {kanji}", "科目：判定中"]
    if ended_with_n:
        lines.append(f"「ん」で終わるので、1つ前の「{prev_kana}」から続けます")
    lines.append("意味：判定中")
    lines.append("")
    lines.append(f"# 次は「{next_kana}」から")
    return "\n".join(lines)


def format_ng(reading: str, reason: str) -> str:
    """判定でダメだった場合のメッセージ（新規投稿）。

    チャレンジルール：意図しない間違い（誤判定）を告発できるよう、
    一番最後にチャレンジ案内の行を入れる。
    """
    reason = reason or "不適切な言葉です"
    return (f"❌ 「{reading}」\n理由：{reason}\n"
            "-# このメッセージにチャレンジと返信して意図しない間違いを告発する")


def format_no_reading() -> str:
    return "❌ 読みが取れませんでした。漢字か英語で送ってください"


def format_duplicate(first_date: str, next_kana: str) -> str:
    return (f"⚠️ その用語はすでに出ています（{first_date}）\n"
            f"別の用語で頑張って！\n\n"
            f"# 次は「{next_kana}」から")


def format_mismatch(expected: str) -> str:
    return (f"❌ 前の語の末尾と合いません\n"
            f"前は「{expected}」からです")


def format_not_kana() -> str:
    return "❌ ひらがなかカタカナで送ってください"


SURVEY_TEXT = ("こんにちは！\n"
               "あなたは文系・理系のどちらですか？\n"
               "(希望でも可)")


# ---------- 保存（JSON＋バックアップ） ----------

class ShiritoriStore:
    """重複チェック・進行状態・文理アンケート結果の保存。

    data の形:
    {"words": {正規化した用語: {"kanji", "subject", "date", "user_id"}},
     "last_term": str|None, "last_by_bot": bool, "last_activity": ISO時刻|None,
     "users": {user_id: {"field": "文系"|"理系"|None, "surveyed": bool}},
     "daily": {日付: {user_id: [{"term", "subject", "field"}]}}}
    daily は21時の好感度判定（知人のMuse）のための記録。
    """

    def __init__(self, path: Path = STATE_FILE, backup_path: Path = BACKUP_FILE):
        self.path = Path(path)
        self.backup_path = Path(backup_path)
        self.data = self._load()

    def _load(self) -> dict:
        for path in (self.path, self.backup_path):
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    return data
            except (OSError, ValueError):
                continue
        return {"words": {}, "last_term": None, "last_by_bot": False,
                "last_activity": None, "users": {}, "daily": {},
                "daily_affinity_sent": {}}

    def is_daily_affinity_sent(self, day: str) -> bool:
        """その日の好感度判定を送信済みかどうか（送信済み日付の記録）。"""
        return day in (self.data.get("daily_affinity_sent") or {})

    def mark_daily_affinity_sent(self, day: str, anchor_id: int,
                                 via: str) -> None:
        """その日の好感度判定を送信済みとして記録する（永続化する）。"""
        sent = self.data.setdefault("daily_affinity_sent", {})
        sent[day] = {"sent_at": datetime.now(JST).isoformat(),
                     "anchor_id": str(anchor_id), "via": via}
        self.save()

    def save(self):
        """本体JSONに保存し、同じ内容をバックアップにも保存する。"""
        text = json.dumps(self.data, ensure_ascii=False)
        for path in (self.path, self.backup_path):
            try:
                tmp = path.with_suffix(".tmp")
                tmp.write_text(text, encoding="utf-8")
                os.replace(tmp, path)
            except OSError:
                LOGGER.warning("しりとりの保存に失敗しました: %s", path)

    def is_duplicate(self, term: str) -> bool:
        return normalize_term(term) in self.data["words"]

    def first_date(self, term: str) -> str:
        entry = self.data["words"].get(normalize_term(term)) or {}
        return entry.get("date", "")

    def record_word(self, term: str, kanji: str, subject: str, user_id: int,
                    *, by_bot: bool = False, now: datetime | None = None):
        now = now or datetime.now(JST)
        key = normalize_term(term)
        self.data["words"][key] = {
            "kanji": kanji, "subject": subject,
            "date": now.strftime("%m/%d"), "user_id": user_id,
        }
        self.data["last_term"] = term
        self.data["last_by_bot"] = by_bot
        self.data["last_activity"] = now.isoformat()
        if not by_bot:
            day = now.date().isoformat()
            daily = self.data["daily"].setdefault(day, {})
            daily.setdefault(str(user_id), []).append({
                "term": term, "subject": subject,
                "field": field_of(subject) or "",
            })
        self.save()

    def update_word_subject(self, term: str, subject: str, user_id: int):
        """判定で科目が決まった用語の記録を更新する（仮記録の補完）。

        words の科目と、その日の daily 記録の同じ用語の科目・文理を入れる。
        """
        key = normalize_term(term)
        entry = self.data["words"].get(key)
        if entry is not None:
            entry["subject"] = subject
        for day_entries in (self.data["daily"] or {}).values():
            for e in day_entries.get(str(user_id), []):
                if normalize_term(e.get("term", "")) == key and not e.get("penalty"):
                    e["subject"] = subject
                    e["field"] = field_of(subject) or ""
        self.save()

    def correct_word_reading(self, old_reading: str, new_reading: str,
                             user_id: int) -> bool:
        """辞書の誤読で仮記録した用語を、正しい読みへ付け替える。

        words のキーと、その日の daily 記録の用語を直す。まだ最新の語なら
        last_term も直し、次の開始文字が正しい読みの末尾になるようにする
        （しりとりが先へ進んでいる場合は last_term には触らない）。
        正しい読みが既出として記録済みなら、そちらの記録を残して
        誤読側の記録だけを消す。直したら True。
        """
        old_key = normalize_term(old_reading)
        new_key = normalize_term(new_reading)
        if not old_key or not new_key or old_key == new_key:
            return False
        entry = self.data["words"].pop(old_key, None)
        if entry is not None and new_key not in self.data["words"]:
            self.data["words"][new_key] = entry
        for day_entries in (self.data["daily"] or {}).values():
            for e in day_entries.get(str(user_id), []):
                if (normalize_term(e.get("term", "")) == old_key
                        and not e.get("penalty")):
                    e["term"] = new_key
        if normalize_term(self.data.get("last_term") or "") == old_key:
            self.data["last_term"] = new_key
        self.save()
        return True

    def record_penalty(self, user_id: int, term: str, reason: str,
                       now: datetime | None = None):
        """判定でダメだった用語を、21時の好感度減点の対象として記録する。

        用語自体は重複チェックの記録に残したままにする（ここでは消さない）。
        """
        now = now or datetime.now(JST)
        day = now.date().isoformat()
        daily = self.data["daily"].setdefault(day, {})
        daily.setdefault(str(user_id), []).append({
            "term": term, "reason": reason, "penalty": True,
            "subject": "", "field": "",
        })
        self.save()

    def correct_ng(self, term: str, reading: str, subject: str,
                   user_id: int, *, now: datetime | None = None) -> dict:
        """ng判定へのチャレンジが認められた用語を是正する。

        仮記録済みの words の表記・科目・回答者を正しい値へ更新し
        （無ければ作る。既存の date は保持する）、daily の通常記録の
        科目・文理も更新して、同じ用語の penalty 記録（全日付分）を
        取り消す。あわせて last_term をこの用語の読みへ上書きする。
        チャレンジの再確認中にしりとりが先へ進んでいても、割り込み
        投稿で示す次の開始文字と Bot 内部の開始文字を一致させるため
        で、last_by_bot は False、last_activity は現在時刻にする。
        削除した penalty 件数と次の開始文字を返す。
        """
        now = now or datetime.now(JST)
        key = normalize_term(reading)
        # daily の記録は読みで入っているが、表記で入っていた分も拾う
        keys = {key, normalize_term(term)} - {""}
        words = self.data.setdefault("words", {})
        entry = words.get(key)
        if entry is None:
            entry = {"date": now.strftime("%m/%d")}
            words[key] = entry
        entry["kanji"] = term
        entry["subject"] = subject
        entry["user_id"] = user_id
        entry.setdefault("date", now.strftime("%m/%d"))
        removed = 0
        for day_entries in (self.data.get("daily") or {}).values():
            entries = day_entries.get(str(user_id))
            if not entries:
                continue
            kept = []
            for e in entries:
                if normalize_term(e.get("term", "")) not in keys:
                    kept.append(e)
                elif e.get("penalty"):
                    removed += 1
                else:
                    e["subject"] = subject
                    e["field"] = field_of(subject) or ""
                    kept.append(e)
            day_entries[str(user_id)] = kept
        self.data["last_term"] = key
        self.data["last_by_bot"] = False
        self.data["last_activity"] = now.isoformat()
        self.save()
        return {"removed_penalties": removed,
                "next_kana": effective_last_kana(key)}

    def set_field(self, user_id: int, field: str):
        self.data["users"][str(user_id)] = {"field": field, "surveyed": True}
        self.save()

    def field_of_user(self, user_id: int) -> str | None:
        return (self.data["users"].get(str(user_id)) or {}).get("field")

    def needs_survey(self, user_id: int) -> bool:
        return not (self.data["users"].get(str(user_id)) or {}).get("surveyed", False)

    def daily_summary(self, day: str | None = None) -> dict:
        """21時の好感度判定（知人のMuse）へのフック。

        指定日の送信記録を {user_id: {"field", "subjects": [...],
        "terms": [...], "penalties": [{"term", "reason"}]}} で返す。
        penalties は判定でダメだった用語で、21時の減点対象になる。
        判定・反映は知人側で行う。ここでは集計だけする。
        """
        day = day or datetime.now(JST).date().isoformat()
        out = {}
        for user_id, entries in (self.data["daily"].get(day) or {}).items():
            normal = [e for e in entries if not e.get("penalty")]
            out[user_id] = {
                "field": self.field_of_user(int(user_id)),
                "subjects": [e.get("subject", "") for e in normal],
                "terms": [e.get("term", "") for e in normal],
                "penalties": [{"term": e.get("term", ""), "reason": e.get("reason", "")}
                              for e in entries if e.get("penalty")],
            }
        return out


class FieldSurveyView(discord.ui.View):
    """初回回答時にDMで送る文系／理系アンケート。"""

    def __init__(self, store: ShiritoriStore, user_id: int):
        super().__init__(timeout=None)
        self.store = store
        self.user_id = user_id

    async def _answer(self, interaction: discord.Interaction, field: str):
        if interaction.user.id != self.user_id:
            await interaction.response.send_message(
                "このアンケートはあなた宛ではありません。", ephemeral=True)
            return
        self.store.set_field(self.user_id, field)
        for child in self.children:
            child.disabled = True
        await interaction.response.edit_message(
            content=f"{SURVEY_TEXT}\n\n{field}ですね！ありがとうございます。",
            view=self)

    @discord.ui.button(label="文系", style=discord.ButtonStyle.primary)
    async def bunkei(self, interaction: discord.Interaction,
                     button: discord.ui.Button):
        await self._answer(interaction, "文系")

    @discord.ui.button(label="理系", style=discord.ButtonStyle.success)
    async def rikei(self, interaction: discord.Interaction,
                    button: discord.ui.Button):
        await self._answer(interaction, "理系")


class Shiritori(commands.Cog):
    """分野限定しりとり。"""

    shiritori = app_commands.Group(name="shiritori", description="分野限定しりとり",
                                    guild_only=True)

    def __init__(self, bot: commands.Bot, store: ShiritoriStore | None = None):
        self.bot = bot
        config = getattr(bot, "config", {}) or {}
        self.api_key = config.get("GROQ_API") or config.get("GROQ_API_KEY") or ""
        self.model = config.get("GROQ_MODEL") or GROQ_MODEL
        self.base_url = (config.get("GROQ_BASE_URL") or GROQ_BASE_URL).rstrip("/")
        state_path = config.get("SHIRITORI_STATE_PATH") or STATE_FILE
        backup_path = config.get("SHIRITORI_BACKUP_PATH") or BACKUP_FILE
        self.store = store or ShiritoriStore(state_path, backup_path)
        self._session: aiohttp.ClientSession | None = None
        self._bot_turn_pending = False
        self._bot_turn_task: asyncio.Task | None = None
        self._last_decide_request: datetime | None = None
        self._judge_tasks: list[asyncio.Task] = []
        self._daily_watch_tasks: list[asyncio.Task] = []
        self._daily_catch_up_task: asyncio.Task | None = None
        # 同時回答の競合を防ぐロック。チェック→記録→目印までを
        # 1つの回答ずつ直列化する（読みの解決はロックの外）。
        self._answer_lock = asyncio.Lock()

    async def cog_load(self):
        self.session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SECONDS))
        self._idle_loop.start()
        self._daily_affinity_loop.start()
        self._daily_catch_up_task = asyncio.create_task(
            self._catch_up_daily_affinity())

    async def cog_unload(self):
        self._idle_loop.cancel()
        self._daily_affinity_loop.cancel()
        if self._daily_catch_up_task is not None:
            self._daily_catch_up_task.cancel()
            self._daily_catch_up_task = None
        for task in self._daily_watch_tasks:
            task.cancel()
        self._daily_watch_tasks = []
        if self.session:
            await self.session.close()

    # ---------- 読みの解決（辞書 → Groq） ----------

    async def _resolve_reading(self, text: str) -> str:
        """用語のひらがな読みを決める。読めなければ "" を返す。

        かな入力ならそのまま。漢字・カタカナは辞書（pykakasi）を先に試し、
        辞書で読めたらGroqは呼ばない。辞書で読めない英語はe2kで読み、
        e2kでも読めないものだけGroqに回す。
        """
        if is_kana_only(text):
            return normalize_term(text)
        reading = dictionary_reading(text)
        if reading:
            return reading
        reading = english_reading(text)
        if reading:
            return reading
        data = await self._groq_json(build_reading_prompt(text),
                                     parser=parse_reading_response)
        reading = (data.get("kana") or "").strip()
        return reading if is_kana_only(reading) else ""

    # ---------- Groq ----------

    async def _groq_json(self, prompt: str,
                         parser=parse_reading_response) -> dict:
        """Groqに短いJSON返答を求める。429は retry-after を待って再試行。

        v0.3ではGroqは読み変換だけを担当する（既定の parser は
        parse_reading_response）。
        """
        if not self.api_key:
            return {}
        payload = {
            "model": self.model,
            "messages": [{"role": "user", "content": prompt}],
            "temperature": 0.3,
            "max_completion_tokens": 200,
        }
        if self.model.startswith("openai/gpt-oss"):
            payload["reasoning_effort"] = "low"
        headers = {"Authorization": f"Bearer {self.api_key}"}
        last_error: Exception | None = None
        for attempt in range(JUDGE_MAX_RETRIES + 1):
            try:
                async with self.session.post(
                        f"{self.base_url}/chat/completions",
                        json=payload, headers=headers) as resp:
                    if resp.status == 429:
                        try:
                            wait = float(resp.headers.get("retry-after", "10"))
                        except ValueError:
                            wait = 10.0
                        last_error = RuntimeError("Groq HTTP 429")
                        LOGGER.info("しりとり Groq 429: %.0f秒待って再試行 (%d/%d)",
                                    wait, attempt + 1, JUDGE_MAX_RETRIES)
                        await asyncio.sleep(min(wait, 30) + 1)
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
            return parser(text)
        LOGGER.warning("しりとりのGroq判定に失敗しました: %s", last_error)
        return {}

    def _relay_cog(self):
        """リレーCog（cogs/relay_bridge.py）を返す。未登録・取得失敗なら None。"""
        try:
            return self.bot.get_cog("RelayBridge")
        except Exception:
            return None

    async def _delete_quietly(self, message):
        try:
            await message.delete()
        except Exception:
            pass

    async def _request_bot_decide(self, channel, start_kana: str):
        """Botが今、用語を出すかどうかを連携先Claudeにリレーで聞く。

        出すかどうかは連携先Claudeが決める（Bot側の気まぐれ参加はない）。
        考え中の目印メッセージを投稿し、それをアンカーにしてタスクを
        キューへ入れる。返信が10分以内に来なければ黙ってやめる
        （Groqへのフォールバックなし）。待ち受けは _watch_bot_decide が行う。
        前回の依頼から30分未満のときと、待ち受け中の依頼があるときは送らない。
        """
        if self._bot_turn_pending:
            return
        if self._last_decide_request is not None and (
                datetime.now(JST) - self._last_decide_request
                < timedelta(minutes=DECIDE_MIN_INTERVAL_MINUTES)):
            return
        relay = self._relay_cog()
        if relay is None or not relay.enabled:
            return
        anchor_text = "🤔 しりとりが30分止まってるけど、出すか考え中…"
        try:
            anchor = await channel.send(anchor_text)
        except discord.HTTPException:
            return
        used = list(self.store.data.get("words", {}).keys())
        content = build_bot_decide_task_content(start_kana, used)
        try:
            ok = await relay.enqueue_task(anchor, BOT_DECIDE_KIND, content,
                                          author="しりとり")
        except Exception:
            LOGGER.exception("しりとりのBot用語の依頼に失敗")
            ok = False
        if not ok:
            await self._delete_quietly(anchor)
            return
        self._last_decide_request = datetime.now(JST)
        self._bot_turn_pending = True
        self._bot_turn_task = asyncio.create_task(
            self._watch_bot_decide(channel, anchor, start_kana))

    async def _watch_bot_decide(self, channel, anchor, start_kana: str):
        """連携先Claudeの「出すかどうか」の返信を待つ。

        返信は /relay/reply でアンカーへの返信としてそのまま投稿される。
        リプライ形式の投稿は on_message の判定対象外のため、素の用語
        （ひらがな・漢字・英語）でも消して通常投稿として出し直し、
        on_messageの自分投稿の判定に任せる。目印も消して終わる。
        JSONで返ってきた場合は、用語だけを取り出してBotの用語として
        新たに投稿し直す（旧 kind の返信形式への互換。判定文を直接
        投稿するのではなく、on_messageの判定を通すため）。JSONから
        用語が取れなければ、黙ってやめる。
        無言・タイムアウト・不正な返信のときは黙ってやめる
        （Groqでは考えない）。
        """
        relay = self._relay_cog()
        try:
            waited = 0
            silent = False
            while waited < BOT_DECIDE_TIMEOUT_SECONDS:
                await asyncio.sleep(BOT_DECIDE_POLL_SECONDS)
                waited += BOT_DECIDE_POLL_SECONDS
                item = await relay.queue.get(str(anchor.id)) if relay else None
                if item is not None and item.get("state") == "done" \
                        and not item.get("silent"):
                    raw = None
                    result_id = item.get("result_message_id")
                    if result_id:
                        try:
                            raw = await channel.fetch_message(int(result_id))
                        except (ValueError, discord.HTTPException):
                            raw = None
                    if raw is None:
                        await self._delete_quietly(anchor)
                        return
                    raw_text = (raw.content or "").strip()
                    if is_bot_output(raw_text):
                        # Botの出力に似た返信（判定文など）は用語ではない
                        await self._delete_quietly(raw)
                        await self._delete_quietly(anchor)
                        return
                    term = parse_bot_turn_reply(raw_text)
                    if term:
                        # JSON返信：用語だけをBotの用語として投稿し直す
                        await self._delete_quietly(raw)
                        try:
                            await channel.send(term["kana"])
                        except discord.HTTPException:
                            pass
                        await self._delete_quietly(anchor)
                        return
                    if "{" in raw_text:
                        # JSONの形だが用語が取れない返信は用語ではない
                        await self._delete_quietly(raw)
                        await self._delete_quietly(anchor)
                        return
                    # 素の用語：リプライ形式のままでは判定対象外になる
                    # ため、消して通常投稿として出し直し、on_messageの
                    # 判定に任せる。
                    await self._delete_quietly(raw)
                    try:
                        await channel.send(raw_text)
                    except discord.HTTPException:
                        pass
                    await self._delete_quietly(anchor)
                    return
                if item is not None and item.get("silent"):
                    silent = True
                    break  # 無言＝出さない。黙ってやめる
            # タイムアウト：遅れてきた返信を止め、目印を消す
            # （無言のときは項目は既に閉じているので止める必要はない）
            if not silent and relay is not None:
                await relay.mark_fallback_done(anchor.id)
            await self._delete_quietly(anchor)
        except Exception:
            LOGGER.exception("しりとりのBot用語の待ち受けに失敗")
            await self._delete_quietly(anchor)
        finally:
            self._bot_turn_pending = False

    # ---------- ユーザー回答の科目判定（連携先Claude） ----------

    async def _request_judgement(self, user_message, placeholder,
                                 term: str, reading: str, next_kana: str,
                                 *, by_bot: bool = False):
        """回答の科目判定を連携先Claudeにリレーで依頼する。

        ユーザー回答とBot自身の用語で共通。Bot自身の用語の場合は
        by_bot=True（分野は「Bot」で、文系／理系の区別なし）。
        判定の待ち受けは _watch_judgement が行う。リレー無効・依頼失敗の
        ときは何もしない（目印メッセージはそのまま残る）。
        """
        relay = self._relay_cog()
        if relay is None or not relay.enabled:
            return
        if by_bot:
            content = build_judge_task_content(term, reading, "Bot",
                                               is_bot=True)
        else:
            field = self.store.field_of_user(user_message.author.id)
            content = build_judge_task_content(term, reading, field)
        try:
            ok = await relay.enqueue_task(placeholder, JUDGE_KIND, content,
                                          author="しりとり")
        except Exception:
            LOGGER.exception("しりとりの科目判定の依頼に失敗")
            ok = False
        if not ok:
            return
        task = asyncio.create_task(self._watch_judgement(
            user_message.channel, placeholder, user_message,
            term, reading, next_kana, by_bot=by_bot))
        self._judge_tasks.append(task)

    async def _watch_judgement(self, channel, placeholder, user_message,
                               term: str, reading: str, next_kana: str,
                               *, by_bot: bool = False):
        """連携先Claudeの科目判定の返信を待つ。

        ok なら目印メッセージを編集して判定結果（意味つき）を出し、✅ を付ける。
        さらに投稿者へのメンション付きで合格メッセージを別途送る。
        Bot自身の用語のときは送らない。
        ng なら目印を消し、❌ のメッセージを新たに送る。ユーザー回答の
        ときは21時の減点に記録するが、Bot自身の用語のときは減点しない
        （Botに好感度はない）。用語は重複チェックの記録に残したまま。
        判定が来ないときは何もしない（タイムアウト・Groqへの代替なし）。
        無言・不正な返信のときも何もしない（目印はそのまま残る）。

        判定JSONは /relay/result で項目に保存された result を直接読む
        （チャンネルに投稿されない）。result が無く result_message_id が
        ある場合は、従来通り投稿を読み取って削除する（移行期互換）。
        """
        relay = self._relay_cog()
        if relay is None:
            return
        ended_with_n = normalize_term(reading).endswith("ん")
        prev_kana = normalize_term(reading)[-2] if ended_with_n else ""
        try:
            while True:
                await asyncio.sleep(JUDGE_POLL_SECONDS)
                item = await relay.queue.get(str(placeholder.id)) if relay else None
                if item is None:
                    continue
                if item.get("silent"):
                    return  # 無言＝判定なし。何もしない
                if item.get("state") != "done":
                    continue
                result = item.get("result")
                if result is not None:
                    # /relay/result 経由。チャンネルには投稿されていない
                    judged = parse_judge_reply(
                        result if isinstance(result, str)
                        else json.dumps(result, ensure_ascii=False))
                else:
                    result_id = item.get("result_message_id")
                    if not result_id:
                        return
                    try:
                        raw = await channel.fetch_message(int(result_id))
                    except (ValueError, discord.HTTPException):
                        return
                    judged = parse_judge_reply(raw.content)
                    # 生の返信（JSON）はチャンネルに残さない
                    await self._delete_quietly(raw)
                if not judged:
                    return  # 不正な返信は何もしない
                if judged["verdict"] == "ok":
                    subject = judged["subject"]
                    # 判定が正しい読みを返したら、辞書の誤読で仮記録した
                    # 分を付け替える。表示する次の文字も正しい読みから出す。
                    corrected = judged.get("reading") or reading
                    if normalize_term(corrected) != normalize_term(reading):
                        self.store.correct_word_reading(
                            reading, corrected, user_message.author.id)
                        next_kana = effective_last_kana(corrected)
                        ended_with_n = normalize_term(corrected).endswith("ん")
                        prev_kana = (normalize_term(corrected)[-2]
                                     if ended_with_n and len(normalize_term(corrected)) >= 2
                                     else "")
                    self.store.update_word_subject(
                        corrected, subject, user_message.author.id)
                    try:
                        await placeholder.edit(content=format_judged_with_meaning(
                            term, subject, judged.get("meaning", ""),
                            next_kana, ended_with_n=ended_with_n,
                            prev_kana=prev_kana))
                    except discord.HTTPException:
                        pass
                    if not by_bot:
                        try:
                            await channel.send(
                                f"<@{user_message.author.id}> ✅判定に合格しました\n"
                                "意味に嘘が含まれていればダウト！")
                        except discord.HTTPException:
                            pass
                    await self._react(placeholder, "✅")
                    return
                if judged["verdict"] == "ng":
                    reason = judged.get("reason", "")
                    if not by_bot:
                        self.store.record_penalty(
                            user_message.author.id, reading, reason)
                    await self._delete_quietly(placeholder)
                    try:
                        await user_message.reply(
                            format_ng(reading, reason), mention_author=False,
                            allowed_mentions=discord.AllowedMentions.none())
                    except discord.HTTPException:
                        pass
                    return
                return
        except Exception:
            LOGGER.exception("しりとりの科目判定の待ち受けに失敗")

    # ---------- 30分停止時の再開 ----------

    @tasks.loop(seconds=IDLE_CHECK_SECONDS)
    async def _idle_loop(self):
        last = self.store.data.get("last_activity")
        if not last or self.store.data.get("last_by_bot"):
            return
        try:
            last_dt = datetime.fromisoformat(last)
        except ValueError:
            return
        if datetime.now(JST) - last_dt < timedelta(minutes=IDLE_MINUTES):
            return
        channel = self.bot.get_channel(CHANNEL_ID)
        if channel is None:
            return
        start = expected_start(self.store.data.get("last_term"))
        if start:
            await self._request_bot_decide(channel, start)

    @_idle_loop.before_loop
    async def _before_idle_loop(self):
        await self.bot.wait_until_ready()

    # ---------- 毎日の好感度判定（21時・知人のMuse） ----------

    async def _send_daily_affinity(self, day: date, *, via: str) -> str:
        """その日の好感度判定を連携先Claudeへ送る（自動送信と管理者コマンドの共通処理）。

        戻り値: "sent" | "empty" | "already_sent" | "no_channel" |
        "no_relay" | "failed"。送信記録が空の日は送らない。送信済みの日は
        送らない。送信に成功したら送信済み日付を永続化する。
        """
        day_str = day.isoformat()
        if self.store.is_daily_affinity_sent(day_str):
            return "already_sent"
        summary = self.store.daily_summary(day_str)
        if not summary:
            return "empty"
        channel = self.bot.get_channel(CHANNEL_ID)
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(CHANNEL_ID)
            except Exception:
                return "no_channel"
            if channel is None:
                return "no_channel"
        relay = self._relay_cog()
        if relay is None or not relay.enabled:
            return "no_relay"
        try:
            anchor = await channel.send(DAILY_ANCHOR_TEXT)
        except discord.HTTPException:
            return "failed"
        content = build_daily_affinity_task_content(day_str, summary)
        try:
            ok = await relay.enqueue_task(anchor, DAILY_KIND, content,
                                          author="しりとり")
        except Exception:
            LOGGER.exception("しりとりの好感度判定の依頼に失敗")
            ok = False
        if not ok:
            await self._delete_quietly(anchor)
            return "failed"
        self.store.mark_daily_affinity_sent(day_str, anchor.id, via)
        self._daily_watch_tasks.append(asyncio.create_task(
            self._watch_daily_affinity(channel, anchor)))
        return "sent"

    async def _watch_daily_affinity(self, channel, anchor):
        """好感度判定タスクの完了・タイムアウトだけを監視する。

        増減は POST /relay/affinity-adjust 経由のため、BotはDiscordへの
        返信を待たない。知人Museが /relay/result か /relay/silent で
        タスクを閉じたらアンカーを消す。タイムアウトしたら
        mark_fallback_done で遅れてきた増減を止め、アンカーを消す。
        """
        relay = self._relay_cog()
        try:
            waited = 0
            while waited < DAILY_WATCH_TIMEOUT_SECONDS:
                await asyncio.sleep(DAILY_WATCH_POLL_SECONDS)
                waited += DAILY_WATCH_POLL_SECONDS
                item = await relay.queue.get(str(anchor.id)) if relay else None
                if item is not None and item.get("state") in ("done", "fallback_done"):
                    await self._delete_quietly(anchor)
                    return
            if relay is not None:
                await relay.mark_fallback_done(anchor.id)
            await self._delete_quietly(anchor)
        except asyncio.CancelledError:
            await self._delete_quietly(anchor)
            raise
        except Exception:
            LOGGER.exception("しりとりの好感度判定の待ち受けに失敗")
            await self._delete_quietly(anchor)

    async def _catch_up_daily_affinity(self):
        """21:00にBotが落ちていて後から起動した場合の遅れ送信。

        起動時に当日21:00を過ぎていて、その日の分が未送信なら当日中に
        遅れて送る。前の日以前の分は送らない（翌日に回さない）。
        """
        try:
            await self.bot.wait_until_ready()
            now = datetime.now(JST)
            if now.hour >= 21:
                await self._send_daily_affinity(now.date(), via="catch-up")
        except asyncio.CancelledError:
            raise
        except Exception:
            LOGGER.exception("しりとりの好感度判定の遅れ送信に失敗")

    @tasks.loop(time=DAILY_TIME)
    async def _daily_affinity_loop(self):
        await self._send_daily_affinity(datetime.now(JST).date(), via="auto")

    @_daily_affinity_loop.before_loop
    async def _before_daily_affinity_loop(self):
        await self.bot.wait_until_ready()

    @shiritori.command(name="daily-affinity",
                       description="今日分のしりとり好感度判定を知人Museへ送る（管理者だけ）")
    @app_commands.describe(day="対象日（YYYY-MM-DD、省略時は今日）")
    async def shiritori_daily_affinity(self, interaction: discord.Interaction,
                                       day: str | None = None):
        is_admin = bool(getattr(
            getattr(interaction.user, "guild_permissions", None),
            "administrator", False))
        if not is_admin:
            await interaction.response.send_message(
                "管理者だけが使えます。", ephemeral=True)
            return
        if day is None:
            target = datetime.now(JST).date()
        else:
            try:
                target = date.fromisoformat(day.strip())
            except ValueError:
                await interaction.response.send_message(
                    "日付は YYYY-MM-DD で指定してください。", ephemeral=True)
                return
        status = await self._send_daily_affinity(target, via="command")
        messages = {
            "sent": f"{target.isoformat()}分の好感度判定を送りました。",
            "empty": f"{target.isoformat()}分の送信記録がないため送りませんでした。",
            "already_sent": f"{target.isoformat()}分はすでに送信済みです。",
            "no_channel": "しりとりチャンネルが見つかりません。",
            "no_relay": "リレーが無効なため送れませんでした。",
            "failed": "送信に失敗しました。",
        }
        await interaction.response.send_message(
            messages.get(status, "送信に失敗しました。"), ephemeral=True)

    @shiritori.command(name="bunri",
                       description="しりとりの文系／理系を選択・変更する")
    @app_commands.describe(field="文系か理系か（省略すると現在の登録を表示）")
    @app_commands.choices(field=[
        app_commands.Choice(name="文系", value="文系"),
        app_commands.Choice(name="理系", value="理系"),
    ])
    async def shiritori_bunri(self, interaction: discord.Interaction,
                              field: app_commands.Choice[str] | None = None):
        current = self.store.field_of_user(interaction.user.id)
        if field is None:
            if current:
                text = (f"現在の登録は{current}です。\n"
                        "変更するには /shiritori bunri で文系／理系を選んでください。")
            else:
                text = ("文系／理系はまだ未登録です。\n"
                        "/shiritori bunri で文系／理系を選んでください。")
            await interaction.response.send_message(text, ephemeral=True)
            return
        self.store.set_field(interaction.user.id, field.value)
        opposite = "理系" if field.value == "文系" else "文系"
        if current == field.value:
            text = f"登録は{field.value}のままです。"
        elif current:
            text = f"登録を{current}から{field.value}に変更しました。"
        else:
            text = f"{field.value}で登録しました。"
        text += f"\n{field.value}の人は{opposite}科目の用語を出してください。"
        await interaction.response.send_message(text, ephemeral=True)

    # ---------- 回答の受付 ----------

    async def _react(self, message: discord.Message, emoji: str):
        try:
            await message.add_reaction(emoji)
        except discord.HTTPException:
            pass

    async def _send_survey(self, user: discord.abc.User) -> bool:
        """初回回答のユーザーにDMで文系／理系アンケートを送る。送れたら True。"""
        try:
            await user.send(SURVEY_TEXT,
                            view=FieldSurveyView(self.store, user.id))
            return True
        except (discord.Forbidden, discord.HTTPException):
            LOGGER.info("しりとりのアンケートDMを送れませんでした: user=%s", user.id)
            return False

    @commands.Cog.listener()
    async def on_message(self, message: discord.Message):
        if message.guild is None:
            return
        if message.channel.id != CHANNEL_ID:
            return
        # 何かのメッセージへのリプライは、メンションの有無に関係なく
        # 用語回答ではないので判定しない（ダウト／チャレンジ含む）。
        # Bot自身の用語投稿は通常投稿（リプライ形式ではない）なので
        # 影響しない。リレー返信で来たBot用語は _watch_bot_decide が
        # 通常投稿として出し直す。
        if is_reply_message(message):
            return
        # 自分（Bot）名義の用語が投稿された場合も、ユーザーの回答と
        # 同じ流れで受付ける（読みを決め、仮記録して科目判定を
        # 連携先Claudeにリレーで依頼する。手動投稿分も含む）。
        # 判定結果・エラー・考え中表示など、Botの出力そのものは対象外なので、
        # 判定の返信でループすることはない。
        # 他のBotの投稿は従来どおり無視する。
        is_self = (self.bot.user is not None
                   and message.author.id == self.bot.user.id)
        if message.author.bot and not is_self:
            return
        if message.content.startswith("!"):
            return  # Botコマンドはしりとりの回答ではない
        text = (message.content or "").strip()
        if not text:
            return
        # ダウト／チャレンジの返信は用語回答ではないので判定しない
        if is_doubt_or_challenge(text):
            return
        # ハイフン・ハッシュを含む回答は回答として見なさず無視する
        if any(c in text for c in ("-", "#", "－", "＃")):
            return
        if is_self and is_bot_output(text):
            return
        if is_self:
            await self._handle_self_term(message, text)
        else:
            await self._handle_user_answer(message, text)

    async def _handle_self_term(self, message: discord.Message, text: str):
        """Bot自身の用語（ひらがな・漢字・英語）の受付。

        ユーザー回答と同じ流れ。読みは辞書（pykakasi）を先に試し、辞書で読めない英語はe2kで読み、
        e2kでも読めないものだけGroqで読む。
        読みで末尾・重複をチェックし、通れば仮に記録して判定を
        待たずにしりとりを続ける。科目判定は連携先Claudeにリレーで
        依頼し、結果が出たら目印を編集する。判定でダメでも減点は
        しない（Botに好感度はない）。アンケートはしない。
        """
        # 読みを決める（かな入力はそのまま、漢字は辞書、英語はe2k、残りはGroq）
        reading = await self._resolve_reading(text)
        if not reading:
            await self._react(message, "❌")
            await message.reply(format_no_reading(), mention_author=False,
                                allowed_mentions=discord.AllowedMentions.none())
            return

        # チェック→記録→目印までをロックで囲む。同時回答が同じ
        # last_term でチェックを通るのを防ぐ。判定の依頼はロックの外。
        placeholder = None
        async with self._answer_lock:
            # 前の語の末尾と合わなければエラー
            expected = expected_start(self.store.data.get("last_term"))
            if expected is not None and normalize_term(reading)[0] != expected:
                await self._react(message, "❌")
                await message.reply(format_mismatch(expected), mention_author=False,
                                    allowed_mentions=discord.AllowedMentions.none())
                return

            # 重複はエラー
            if self.store.is_duplicate(reading):
                await self._react(message, "❌")
                await message.reply(
                    format_duplicate(self.store.first_date(reading),
                                     expected_start(self.store.data.get("last_term")) or ""),
                    mention_author=False,
                    allowed_mentions=discord.AllowedMentions.none())
                return

            next_kana = effective_last_kana(reading)
            ended_with_n = normalize_term(reading).endswith("ん")

            # 仮に記録する（科目は判定が出たら update_word_subject で入れる）。
            # しりとりは判定を待たずにここから続く。
            await self._react(message, "✅")
            self.store.record_word(reading, text, "", message.author.id,
                                   by_bot=True)

            # 判定中の目印メッセージを出す。
            # 目印は判定結果と同じ形で、科目と意味だけ「判定中」。
            try:
                placeholder = await message.reply(
                    format_judging(text, next_kana, ended_with_n=ended_with_n,
                                   prev_kana=normalize_term(reading)[-2] if ended_with_n else ""),
                    mention_author=False,
                    allowed_mentions=discord.AllowedMentions.none())
            except discord.HTTPException:
                placeholder = None
        if placeholder is not None:
            await self._request_judgement(message, placeholder, text,
                                          reading, next_kana, by_bot=True)

    async def _handle_user_answer(self, message: discord.Message, text: str):
        """ユーザー回答の受付（v0.3）。

        Groqは読みをひらがなに直すだけ。辞書（pykakasi）で読めた漢字と
        e2kで読めた英語はGroqを呼ばない。読みで末尾・重複をチェックし、
        通れば仮に記録して判定を待たずにしりとりを続ける。科目判定は
        連携先Claudeにリレーで依頼し、結果が出たら目印を編集する。
        """
        # 読みを決める（かな入力はそのまま、漢字は辞書、英語はe2k、残りはGroq）
        reading = await self._resolve_reading(text)
        if not reading:
            await self._react(message, "❌")
            await message.reply(format_no_reading(), mention_author=False,
                                allowed_mentions=discord.AllowedMentions.none())
            return

        # チェック→記録→目印までをロックで囲む。同時回答が同じ
        # last_term でチェックを通るのを防ぐ。判定の依頼と
        # アンケートはロックの外。
        placeholder = None
        async with self._answer_lock:
            # 前の語の末尾と合わなければエラー
            expected = expected_start(self.store.data.get("last_term"))
            if expected is not None and normalize_term(reading)[0] != expected:
                await self._react(message, "❌")
                await message.reply(format_mismatch(expected), mention_author=False,
                                    allowed_mentions=discord.AllowedMentions.none())
                return

            # 重複はエラー
            if self.store.is_duplicate(reading):
                await self._react(message, "❌")
                await message.reply(
                    format_duplicate(self.store.first_date(reading),
                                     expected_start(self.store.data.get("last_term")) or ""),
                    mention_author=False,
                    allowed_mentions=discord.AllowedMentions.none())
                return

            next_kana = effective_last_kana(reading)
            ended_with_n = normalize_term(reading).endswith("ん")

            # 仮に記録する（科目は判定が出たら update_word_subject で入れる）。
            # しりとりは判定を待たずにここから続く。
            await self._react(message, "✅")
            self.store.record_word(reading, text, "", message.author.id)

            # 判定中の目印メッセージを出す。
            # 目印は判定結果と同じ形で、科目と意味だけ「判定中」。
            try:
                placeholder = await message.reply(
                    format_judging(text, next_kana, ended_with_n=ended_with_n,
                                   prev_kana=normalize_term(reading)[-2] if ended_with_n else ""),
                    mention_author=False,
                    allowed_mentions=discord.AllowedMentions.none())
            except discord.HTTPException:
                placeholder = None
        if placeholder is not None:
            await self._request_judgement(message, placeholder, text,
                                          reading, next_kana)

        # 初回回答のユーザーに文系／理系アンケートをDMで送る。
        # DMが送れたときだけ送信済みにする（送れなければ次回また試す）。
        # 実際の文理の記録はボタンの回答時に set_field で行う。
        if self.store.needs_survey(message.author.id):
            if await self._send_survey(message.author):
                self.store.data["users"].setdefault(
                    str(message.author.id), {})["surveyed"] = True
                self.store.save()


async def setup(bot: commands.Bot):
    await bot.add_cog(Shiritori(bot))
