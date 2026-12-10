"""message_rank（ユーザーメッセージランキング）の単体テスト。"""
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from cogs.message_rank import (build_judge_prompt, make_user_record,
                               parse_judge_response, parse_sort,
                               pick_candidates, rank_data)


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


class CandidateTests(unittest.TestCase):
    def test_under_limit_returns_all_with_content(self):
        records = [make_user_record(fake_message(content=f"msg{i}")) for i in range(5)]
        records.append(make_user_record(fake_message(content="")))
        self.assertEqual(len(pick_candidates(records, limit=60)), 5)

    def test_over_limit_mixes_top_reactions(self):
        records = []
        for i in range(100):
            records.append(make_user_record(fake_message(
                content=f"msg{i}", reactions=[reaction(i)],
                created_at=datetime(2026, 1, 1, tzinfo=timezone.utc))))
        picked = pick_candidates(records, limit=60)
        self.assertEqual(len(picked), 60)
        contents = {r["content"] for r in picked}
        self.assertIn("msg99", contents)  # リアクション最多は必ず入る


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
