import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock

from cogs.relay_bridge import (
    ListeningQuizStore, RelayBridge, quiz_choice_from_emoji, quiz_delta,
    quiz_dm_chunks)


def quiz_body(**overrides):
    body = {
        "guild_id": "10",
        "channel_id": "20",
        "message_id": "30",
        "question_id": "Q9",
        "choices": ["1", "2", "3", "4"],
        "correct_label": "3",
        "role_id": "1510507219278631104",
        "expires_at": "2026-12-05T12:00:00+09:00",
    }
    body.update(overrides)
    return body


class ListeningQuizTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.store = ListeningQuizStore(Path(self.tmp.name) / "relay_quiz.json")

    def tearDown(self):
        self.tmp.cleanup()

    def test_register_and_persistence(self):
        status, payload = self.store.register(quiz_body())
        self.assertEqual(status, 200)
        self.assertEqual(payload["question_id"], "Q9")
        reopened = ListeningQuizStore(Path(self.tmp.name) / "relay_quiz.json")
        self.assertEqual(reopened.get("30")["correct_label"], "3")

    def test_register_rejects_bad_correct_label(self):
        status, _ = self.store.register(quiz_body(correct_label="9"))
        self.assertEqual(status, 400)

    def test_register_stores_dm_text(self):
        status, _ = self.store.register(quiz_body(dm_text="答え: 3\nスクリプト…"))
        self.assertEqual(status, 200)
        reopened = ListeningQuizStore(Path(self.tmp.name) / "relay_quiz.json")
        self.assertEqual(reopened.get("30")["dm_text"], "答え: 3\nスクリプト…")

    def test_register_rejects_bad_dm_text(self):
        status, _ = self.store.register(quiz_body(dm_text=123))
        self.assertEqual(status, 400)
        status, _ = self.store.register(quiz_body(dm_text="x" * 8001))
        self.assertEqual(status, 400)

    def test_dm_chunks_split_long_text(self):
        chunks = quiz_dm_chunks("\n".join("a" * 100 for _ in range(50)))
        self.assertTrue(all(len(c) <= 1900 for c in chunks))
        self.assertGreater(len(chunks), 1)
        self.assertEqual(quiz_dm_chunks("x" * 4000)[0], "x" * 1900)

    def test_record_answer_only_once(self):
        self.store.register(quiz_body())
        self.assertTrue(self.store.record_answer("30", "40", "3", True, 20))
        self.assertFalse(self.store.record_answer("30", "40", "1", False, -20))
        self.assertTrue(self.store.has_answered("30", "40"))

    def test_emoji_mapping(self):
        self.assertEqual(quiz_choice_from_emoji("3️⃣", ["1", "2", "3", "4"]), "3")
        self.assertEqual(quiz_choice_from_emoji("🇦", ["A", "B", "C", "D"]), "A")
        self.assertIsNone(quiz_choice_from_emoji("👀", ["1", "2"]))

    def test_scoring(self):
        quiz = {"role_correct": 20, "role_wrong": -20, "other_points": 10}
        self.assertEqual(quiz_delta(True, True, quiz), 20)
        self.assertEqual(quiz_delta(True, False, quiz), -20)
        self.assertEqual(quiz_delta(False, True, quiz), 10)
        self.assertEqual(quiz_delta(False, False, quiz), 10)

    def test_scoring_user_override(self):
        # こんにゃくはロール有無によらず正解+55000000 / 不正解-55500000
        quiz = {"role_correct": 20, "role_wrong": -20, "other_points": 10}
        konnyaku = "1226415364582412309"
        self.assertEqual(quiz_delta(True, True, quiz, konnyaku), 55000000)
        self.assertEqual(quiz_delta(True, False, quiz, konnyaku), -55500000)
        self.assertEqual(quiz_delta(False, True, quiz, konnyaku), 55000000)
        self.assertEqual(quiz_delta(False, False, quiz, konnyaku), -55500000)
        self.assertEqual(quiz_delta(True, True, quiz, "999"), 20)


class FakeQuizMessage:
    """reply / remove_reaction の呼び出しを記録する。"""

    def __init__(self):
        self.replies = []
        self.removed = []

    async def reply(self, **kwargs):
        self.replies.append(kwargs)

    async def remove_reaction(self, emoji, member):
        self.removed.append((emoji, member.id))


class QuizReactionRemoveTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = TemporaryDirectory()
        quiz_path = Path(self.tmp.name) / "relay_quiz.json"
        self.sent_dms = []

        async def send_dm(content=None):
            self.sent_dms.append(content)

        self.member = SimpleNamespace(
            id=40, bot=False, send=send_dm,
            roles=[SimpleNamespace(id=1510507219278631104)])
        self.message = FakeQuizMessage()
        self.channel = SimpleNamespace(
            fetch_message=AsyncMock(return_value=self.message))
        self.affinity = SimpleNamespace(_add=lambda *args, **kwargs: 20)
        self.bot = SimpleNamespace(
            config={"RELAY_QUIZ_PATH": str(quiz_path)},
            user=SimpleNamespace(id=999),
            get_guild=lambda guild_id: SimpleNamespace(
                get_member=lambda user_id: self.member),
            get_cog=lambda name: self.affinity if name == "Affinity" else None,
            get_channel=lambda channel_id: self.channel,
            fetch_channel=AsyncMock(return_value=self.channel),
        )
        self.cog = RelayBridge(self.bot)
        self.cog.enabled = True
        status, _ = self.cog.quiz_store.register(quiz_body(
            expires_at="2026-12-31T12:00:00+09:00"))
        self.assertEqual(status, 200)

    def tearDown(self):
        self.tmp.cleanup()

    def _payload(self):
        return SimpleNamespace(
            message_id=30, channel_id=20, guild_id=10, user_id=40,
            emoji="3️⃣", member=self.member)

    async def test_reaction_removed_after_answer(self):
        await self.cog.on_raw_reaction_add(self._payload())
        self.assertTrue(self.cog.quiz_store.has_answered("30", "40"))
        self.assertEqual(len(self.message.replies), 1)
        self.assertEqual(self.message.removed, [("3️⃣", 40)])

    async def test_answer_dm_sent_once_with_script(self):
        status, _ = self.cog.quiz_store.register(quiz_body(
            expires_at="2026-12-31T12:00:00+09:00",
            dm_text="スクリプト: Hello.\n解説: 挨拶です。"))
        self.assertEqual(status, 200)
        await self.cog.on_raw_reaction_add(self._payload())
        self.assertEqual(len(self.sent_dms), 1)
        self.assertIn("正解: 3", self.sent_dms[0])
        self.assertIn("スクリプト: Hello.", self.sent_dms[0])
        self.assertIn("解説: 挨拶です。", self.sent_dms[0])
        # 2回目のリアクションでは再送しない
        await self.cog.on_raw_reaction_add(self._payload())
        self.assertEqual(len(self.sent_dms), 1)

    async def test_no_dm_without_dm_text(self):
        await self.cog.on_raw_reaction_add(self._payload())
        self.assertEqual(self.sent_dms, [])

    async def test_reaction_removed_for_repeat_answer(self):
        await self.cog.on_raw_reaction_add(self._payload())
        self.message.removed.clear()
        self.message.replies.clear()
        await self.cog.on_raw_reaction_add(self._payload())
        self.assertEqual(self.message.removed, [("3️⃣", 40)])
        self.assertEqual(self.message.replies, [])


if __name__ == "__main__":
    unittest.main()
