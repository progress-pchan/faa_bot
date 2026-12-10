"""message_rank（ユーザーメッセージランキング）の単体テスト。"""
import asyncio
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from cogs.message_rank import (build_final_task_content, build_judge_prompt,
                               make_user_record, parse_judge_response,
                               parse_sort, rank_data, reduce_pool)


def fake_message(content="本文", reactions=(), attachments=(), created_at=None,
                 jump_url="https://example.com/m"):
    return SimpleNamespace(
        content=content, reactions=list(reactions),
        attachments=list(attachments),
        created_at=created_at or datetime(2026, 3, 1, tzinfo=timezone.utc),
        author=SimpleNamespace(id=42), channel=SimpleNamespace(name="general", id=1),
        jump_url=jump_url, id=999)


def reaction(count):
    return SimpleNamespace(count=count)


class ParseSortTests(unittest.TestCase):
    def test_data_labels(self):
        self.assertEqual(parse_sort("リアクション合計が多い順"), ("data", "reactions"))
        self.assertEqual(parse_sort("リアクションの種類が多い順"), ("data", "reaction_kinds"))
        self.assertEqual(parse_sort("文字数が多い順"), ("data", "long"))
        self.assertEqual(parse_sort("文字数が少ない順"), ("data", "short"))
        self.assertEqual(parse_sort("添付ファイルが多い順"), ("data", "attachments"))

    def test_data_keywords(self):
        self.assertEqual(parse_sort("リアクション"), ("data", "reactions"))
        self.assertEqual(parse_sort("リアクションの種類"), ("data", "reaction_kinds"))
        self.assertEqual(parse_sort("長文"), ("data", "long"))
        self.assertEqual(parse_sort("短い順"), ("data", "short"))

    def test_subjective(self):
        self.assertEqual(parse_sort("やさしさ"), ("subjective", "やさしさ"))
        self.assertEqual(parse_sort("一番面白い"), ("subjective", "一番面白い"))


class RecordTests(unittest.TestCase):
    def test_fields(self):
        r = make_user_record(fake_message(
            content="こんにちは 世界", reactions=[reaction(3), reaction(2)],
            attachments=[object()]))
        self.assertEqual(r["reactions_total"], 5)
        self.assertEqual(r["reaction_kinds"], 2)
        self.assertEqual(r["length"], 8)
        self.assertEqual(r["attachments"], 1)
        self.assertEqual(r["channel"], "general")

    def test_empty_content(self):
        r = make_user_record(fake_message(content=""))
        self.assertEqual(r["snippet"], "（本文なし）")
        self.assertEqual(r["length"], 0)

    def test_judge_content_strips_urls(self):
        r = make_user_record(fake_message(
            content="見て https://example.com/very/long/path すごい"))
        self.assertEqual(r["content"], "見て すごい")
        self.assertIn("https://", r["snippet"])


class RankDataTests(unittest.TestCase):
    def setUp(self):
        self.records = [
            make_user_record(fake_message(content="あ", reactions=[reaction(1)])),
            make_user_record(fake_message(content="あいうえお", reactions=[reaction(9)])),
            make_user_record(fake_message(content="あいう", reactions=[])),
        ]

    def test_reactions_excludes_zero(self):
        top = rank_data(self.records, "reactions", 10)
        self.assertEqual([r["reactions_total"] for r in top], [9, 1])

    def test_long(self):
        top = rank_data(self.records, "long", 2)
        self.assertEqual([r["length"] for r in top], [5, 3])

    def test_short_excludes_empty(self):
        records = self.records + [make_user_record(fake_message(content=""))]
        top = rank_data(records, "short", 10)
        self.assertEqual([r["length"] for r in top], [1, 3, 5])


class TournamentTests(unittest.TestCase):
    """judge_fn を「文字数が多い順」の決定的な判定に差し替えて検証する。"""

    def make_records(self, n):
        return [make_user_record(fake_message(content="あ" * (i + 1)))
                for i in range(n)]

    def fake_judge(self, calls):
        async def judge(candidates, count):
            calls.append(len(candidates))
            ranked = sorted(candidates, key=lambda r: r["length"], reverse=True)
            return [(r, "理由") for r in ranked[:count]]
        return judge

    def test_small_pool_no_judging(self):
        calls = []
        pool = asyncio.run(reduce_pool(
            self.fake_judge(calls), self.make_records(5), 3, stop_at=30))
        self.assertEqual(calls, [])
        self.assertEqual(len(pool), 5)

    def test_all_messages_judged_and_top_survives(self):
        calls = []
        pool = asyncio.run(reduce_pool(
            self.fake_judge(calls), self.make_records(200), 5,
            stop_at=30, chunk_size=30, keep_per_chunk=10))
        # 予選1: 30×6+20 → 70件、予選2: 30+30+10 → 30件で終了
        self.assertEqual(sorted(calls), [10, 20, 30, 30, 30, 30, 30, 30, 30, 30])
        self.assertEqual(len(pool), 30)
        self.assertIn(200, [r["length"] for r in pool])

    def test_chunk_failure_is_skipped(self):
        async def flaky(candidates, count):
            if any(r["length"] == 1 for r in candidates):
                raise RuntimeError("boom")
            ranked = sorted(candidates, key=lambda r: r["length"], reverse=True)
            return [(r, "") for r in ranked[:count]]

        pool = asyncio.run(reduce_pool(
            flaky, self.make_records(60), 3,
            stop_at=30, chunk_size=30, keep_per_chunk=10))
        self.assertIn(60, [r["length"] for r in pool])


class FinalTaskTests(unittest.TestCase):
    def test_content(self):
        finalists = [make_user_record(fake_message(content="候補です"))]
        text = build_final_task_content("nosuke", "やさしさ", finalists, 10, 500)
        self.assertIn("ランキング決勝判定", text)
        self.assertIn("やさしさ", text)
        self.assertIn("全500件", text)
        self.assertIn("1. 候補です", text)
        self.assertIn("https://example.com/m", text)


class JudgeTests(unittest.TestCase):
    def setUp(self):
        self.candidates = [make_user_record(fake_message(content=f"候補{i}"))
                           for i in range(3)]

    def test_prompt_contains_criterion_and_items(self):
        prompt = build_judge_prompt("やさしさ", self.candidates, 2)
        self.assertIn("やさしさ", prompt)
        self.assertIn("1. 候補0", prompt)
        self.assertIn("3. 候補2", prompt)

    def test_parse_valid(self):
        text = '{"ranking": [{"index": 2, "reason": "理由B"}, {"index": 1, "reason": "理由A"}]}'
        result = parse_judge_response(text, self.candidates, 10)
        self.assertEqual([r["content"] for r, _ in result], ["候補1", "候補0"])
        self.assertEqual(result[0][1], "理由B")

    def test_parse_with_surrounding_text(self):
        text = '結果です:\n{"ranking": [{"index": 3, "reason": "x"}]}\n以上'
        result = parse_judge_response(text, self.candidates, 10)
        self.assertEqual(len(result), 1)

    def test_parse_rejects_invalid_and_duplicates(self):
        text = ('{"ranking": [{"index": 9, "reason": "範囲外"},'
                ' {"index": 1, "reason": "ok"}, {"index": 1, "reason": "重複"}]}')
        result = parse_judge_response(text, self.candidates, 10)
        self.assertEqual(len(result), 1)

    def test_parse_garbage(self):
        self.assertEqual(parse_judge_response("JSONではない", self.candidates, 10), [])


if __name__ == "__main__":
    unittest.main()
