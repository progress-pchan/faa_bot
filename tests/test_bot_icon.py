import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path

import discord

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from main import ensure_bot_icon  # noqa: E402


class FakeResponse:
    status = 429
    reason = "Too Many Requests"


class FakeUser:
    def __init__(self, fail=False):
        self.edits = []
        self.fail = fail

    async def edit(self, *, avatar=None):
        if self.fail:
            raise discord.HTTPException(FakeResponse(), "rate limited")
        self.edits.append(avatar)


class FakeBot:
    def __init__(self, fail=False):
        self.user = FakeUser(fail=fail)


class EnsureBotIconTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.icon = self.dir / "bot_icon.png"
        self.state = self.dir / "bot_icon_state.json"
        self.icon.write_bytes(b"fake-png-bytes")

    def tearDown(self):
        self.tmp.cleanup()

    async def test_applies_once_then_skips(self):
        bot = FakeBot()
        self.assertTrue(await ensure_bot_icon(bot, self.icon, self.state))
        self.assertEqual(bot.user.edits, [b"fake-png-bytes"])
        saved = json.loads(self.state.read_text(encoding="utf-8"))
        self.assertEqual(saved["sha256"], hashlib.sha256(b"fake-png-bytes").hexdigest())
        self.assertFalse(await ensure_bot_icon(bot, self.icon, self.state))
        self.assertEqual(len(bot.user.edits), 1)

    async def test_reapplies_when_icon_changes(self):
        bot = FakeBot()
        await ensure_bot_icon(bot, self.icon, self.state)
        self.icon.write_bytes(b"new-png-bytes")
        self.assertTrue(await ensure_bot_icon(bot, self.icon, self.state))
        self.assertEqual(bot.user.edits[-1], b"new-png-bytes")

    async def test_missing_icon_file_is_noop(self):
        bot = FakeBot()
        missing = self.dir / "nope.png"
        self.assertFalse(await ensure_bot_icon(bot, missing, self.state))
        self.assertEqual(bot.user.edits, [])

    async def test_http_error_does_not_write_state(self):
        bot = FakeBot(fail=True)
        self.assertFalse(await ensure_bot_icon(bot, self.icon, self.state))
        self.assertFalse(self.state.exists())
        bot2 = FakeBot()  # 次回起動で再試行できる
        self.assertTrue(await ensure_bot_icon(bot2, self.icon, self.state))


if __name__ == "__main__":
    unittest.main()
