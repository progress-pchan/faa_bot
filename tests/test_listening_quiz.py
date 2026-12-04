import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from cogs.relay_bridge import ListeningQuizStore, quiz_choice_from_emoji, quiz_delta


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


if __name__ == "__main__":
    unittest.main()
