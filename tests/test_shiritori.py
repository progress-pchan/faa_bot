"""分野限定しりとり（cogs/shiritori.py）の単体テスト。"""
import json
import sys
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from cogs.shiritori import (Shiritori, ShiritoriStore, build_judge_prompt,
                            effective_last_kana, expected_start, field_of,
                            format_bot_term, format_duplicate,
                            format_judged, format_mismatch, format_not_kana,
                            format_unknown, is_kana_only, kata_to_hira,
                            normalize_term, parse_judge_response)

JST = ZoneInfo("Asia/Tokyo")


class KanaTests(unittest.TestCase):
    def test_hiragana_ok(self):
        self.assertTrue(is_kana_only("さんすう"))
        self.assertTrue(is_kana_only("うみ"))

    def test_katakana_ok(self):
        self.assertTrue(is_kana_only("エネルギー"))
        self.assertTrue(is_kana_only("サン"))

    def test_mixed_rejected(self):
        self.assertFalse(is_kana_only("さんすう1"))
        self.assertFalse(is_kana_only("算数"))
        self.assertFalse(is_kana_only("さんすう 算数"))
        self.assertFalse(is_kana_only("サンすう"))  # ひらがな・カタカナ混在
        self.assertFalse(is_kana_only(""))
        self.assertFalse(is_kana_only("hello"))

    def test_kata_to_hira(self):
        self.assertEqual(kata_to_hira("エネルギー"), "えねるぎー")
        self.assertEqual(kata_to_hira("サン"), "さん")

    def test_normalize_term(self):
        self.assertEqual(normalize_term("エネルギー"), "えねるぎー")
        self.assertEqual(normalize_term(" さんすう "), "さんすう")


class ChainTests(unittest.TestCase):
    def test_effective_last_kana(self):
        self.assertEqual(effective_last_kana("うみ"), "み")
        self.assertEqual(effective_last_kana("さん"), "さ")  # んは1つ前の文字
        self.assertEqual(effective_last_kana("ほん"), "ほ")
        self.assertEqual(effective_last_kana("ん"), "ん")  # 1文字だけならそのまま

    def test_expected_start(self):
        self.assertIsNone(expected_start(None))
        self.assertEqual(expected_start("うみ"), "み")
        self.assertEqual(expected_start("さん"), "さ")


class JudgeTests(unittest.TestCase):
    def test_parse_full(self):
        r = parse_judge_response(
            '{"kanji": "算数", "subject": "数学", "subjects": ["数学"]}')
        self.assertEqual(r["kanji"], "算数")
        self.assertEqual(r["subject"], "数学")
        self.assertEqual(r["subjects"], ["数学"])

    def test_parse_multiple_subjects(self):
        r = parse_judge_response(
            '判定します {"kanji": "算数", "subject": "", "subjects": ["数学", "物理"]}')
        self.assertEqual(r["subject"], "")
        self.assertEqual(r["subjects"], ["数学", "物理"])

    def test_parse_invalid(self):
        self.assertEqual(parse_judge_response("判定できません"), {})
        self.assertEqual(parse_judge_response(""), {})

    def test_prompt_mentions_katakana_priority(self):
        prompt = build_judge_prompt("えねるぎー")
        self.assertIn("えねるぎー", prompt)
        self.assertIn("カタカナ用語", prompt)
        self.assertIn("JSON", prompt)

    def test_field_of(self):
        self.assertEqual(field_of("数学"), "理系")
        self.assertEqual(field_of("地理"), "文系")
        self.assertIsNone(field_of("不明な科目"))


class FormatTests(unittest.TestCase):
    def test_judged(self):
        self.assertEqual(
            format_judged("算数", "数学", "う"),
            "## 算数\n科目：数学（理系）\n\n# 次は「う」から")

    def test_judged_with_n(self):
        text = format_judged("山", "地理", "さ", ended_with_n=True, prev_kana="さ")
        self.assertIn("## 山", text)
        self.assertIn("1つ前の「さ」から続けます", text)
        self.assertIn('# 次は「さ」から', text)

    def test_unknown_lists_multiple(self):
        text = format_unknown("さんすう", "算数", ["数学", "物理"])
        self.assertEqual(
            text, "❓ 科目がはっきりしません\n"
                  "「さんすう → 算数」の可能性：数学／物理")

    def test_duplicate(self):
        self.assertEqual(
            format_duplicate("12/10", "み"),
            "⚠️ その用語はすでに出ています（12/10）\n"
            "別の用語で頑張って！\n\n# 次は「み」から")

    def test_mismatch(self):
        self.assertEqual(
            format_mismatch("み"),
            "❌ 前の語の末尾と合いません\n前は「み」からです")

    def test_not_kana(self):
        self.assertEqual(format_not_kana(), "❌ ひらがなかカタカナで送ってください")

    def test_bot_term(self):
        text = format_bot_term("うみ", "海", "地理", "み")
        self.assertEqual(text, "🤖 ぼくの番：うみ → 海（地理・文系）\n次は「み」からどうぞ")
        idle = format_bot_term("うみ", "海", "地理", "み", idle=True)
        self.assertTrue(idle.startswith("🤖 30分止まったので、ぼくが出します\n"))


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(__file__).resolve().parent / "tmp_shiritori_test"
        self.tmp.mkdir(exist_ok=True)
        self.path = self.tmp / "state.json"
        self.backup = self.tmp / "state_backup.json"

    def tearDown(self):
        for p in self.tmp.iterdir():
            p.unlink()
        self.tmp.rmdir()

    def test_save_writes_main_and_backup(self):
        store = ShiritoriStore(self.path, self.backup)
        store.record_word("さんすう", "算数", "数学", 42,
                          now=datetime(2026, 12, 10, 12, 0, tzinfo=JST))
        self.assertTrue(self.path.exists())
        self.assertTrue(self.backup.exists())
        self.assertEqual(json.loads(self.path.read_text(encoding="utf-8")),
                         json.loads(self.backup.read_text(encoding="utf-8")))

    def test_duplicate_across_dates(self):
        store = ShiritoriStore(self.path, self.backup)
        store.record_word("さんすう", "算数", "数学", 42,
                          now=datetime(2026, 12, 10, 12, 0, tzinfo=JST))
        # 日付が変わっても重複。カタカナ表記でも同じ語とみなす
        self.assertTrue(store.is_duplicate("さんすう"))
        self.assertTrue(store.is_duplicate("サンスウ"))
        self.assertEqual(store.first_date("さんすう"), "12/10")
        self.assertFalse(store.is_duplicate("うみ"))

    def test_load_falls_back_to_backup(self):
        store = ShiritoriStore(self.path, self.backup)
        store.record_word("さんすう", "算数", "数学", 42)
        self.path.unlink()
        reloaded = ShiritoriStore(self.path, self.backup)
        self.assertTrue(reloaded.is_duplicate("さんすう"))

    def test_daily_summary_hook(self):
        store = ShiritoriStore(self.path, self.backup)
        store.set_field(42, "文系")
        store.record_word("さんすう", "算数", "数学", 42,
                          now=datetime(2026, 12, 10, 12, 0, tzinfo=JST))
        summary = store.daily_summary("2026-12-10")
        self.assertEqual(summary["42"]["field"], "文系")
        self.assertEqual(summary["42"]["subjects"], ["数学"])
        self.assertEqual(summary["42"]["terms"], ["さんすう"])


def fake_bot():
    return SimpleNamespace(config={}, user=SimpleNamespace(id=1))


def fake_message(content, author_id=42):
    author = SimpleNamespace(id=author_id, bot=False,
                             send=AsyncMock(return_value=None))
    channel = SimpleNamespace(id=1582034092491284511,
                              send=AsyncMock(return_value=None))
    return SimpleNamespace(
        content=content, author=author, channel=channel,
        guild=SimpleNamespace(id=100),
        add_reaction=AsyncMock(return_value=None),
        reply=AsyncMock(return_value=None))


class OnMessageTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = Path(__file__).resolve().parent / "tmp_shiritori_test2"
        self.tmp.mkdir(exist_ok=True)
        store = ShiritoriStore(self.tmp / "state.json",
                               self.tmp / "state_backup.json")
        self.cog = Shiritori(fake_bot(), store=store)
        self.cog._groq_json = AsyncMock(
            return_value={"kanji": "算数", "subject": "数学",
                          "subjects": ["数学"]})
        self.cog._post_bot_term = AsyncMock(return_value=None)
        self.cog._rng = __import__("random").Random(0)  # Bot参加は確率0寄りに

    def tearDown(self):
        for p in self.tmp.iterdir():
            p.unlink()
        self.tmp.rmdir()

    async def test_accepted_answer(self):
        msg = fake_message("さんすう")
        await self.cog.on_message(msg)
        msg.add_reaction.assert_awaited_with("✅")
        self.assertIn("## 算数", msg.reply.await_args.args[0])
        self.assertIn('# 次は「う」から', msg.reply.await_args.args[0])
        self.assertTrue(self.cog.store.is_duplicate("さんすう"))

    async def test_not_kana_error(self):
        msg = fake_message("算数")
        await self.cog.on_message(msg)
        msg.add_reaction.assert_awaited_with("❌")
        self.assertEqual(msg.reply.await_args.args[0], format_not_kana())

    async def test_mismatch_error(self):
        await self.cog.on_message(fake_message("さんすう"))
        msg = fake_message("かぜ")
        await self.cog.on_message(msg)
        msg.add_reaction.assert_awaited_with("❌")
        self.assertIn("前の語の末尾と合いません", msg.reply.await_args.args[0])

    async def test_duplicate_error(self):
        await self.cog.on_message(fake_message("さんすう"))
        # 「う」から始まる語を入れてから、再度「さんすう」は末尾不一致になるため
        # 重複だけを確かめる: last_term をリセットしてから再送する
        self.cog.store.data["last_term"] = None
        msg = fake_message("さんすう")
        await self.cog.on_message(msg)
        msg.add_reaction.assert_awaited_with("❌")
        self.assertIn("すでに出ています", msg.reply.await_args.args[0])

    async def test_unknown_subject_lists_candidates(self):
        self.cog._groq_json = AsyncMock(
            return_value={"kanji": "算数", "subject": "",
                          "subjects": ["数学", "物理"]})
        msg = fake_message("さんすう")
        await self.cog.on_message(msg)
        msg.add_reaction.assert_awaited_with("✅")
        self.assertIn("数学／物理", msg.reply.await_args.args[0])

    async def test_survey_dm_on_first_answer(self):
        msg = fake_message("さんすう")
        await self.cog.on_message(msg)
        msg.author.send.assert_awaited_once()
        sent_text = msg.author.send.await_args.args[0]
        self.assertIn("文系・理系のどちらですか", sent_text)

    async def test_other_channel_ignored(self):
        msg = fake_message("さんすう")
        msg.channel.id = 123
        await self.cog.on_message(msg)
        msg.reply.assert_not_awaited()
        msg.add_reaction.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
