import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from cogs.chat_ops import MAX_TOOL_CALLS, OPERATION_NAMES, ChatOps


def make_cog():
    bot = SimpleNamespace(get_cog=lambda name: None,
                          user=SimpleNamespace(id=999))
    return ChatOps(bot)


def make_message():
    channel = SimpleNamespace(id=5, send=AsyncMock(return_value=SimpleNamespace()))
    return SimpleNamespace(
        mentions=[], guild=SimpleNamespace(id=1),
        author=SimpleNamespace(id=7, display_name="依頼者"),
        channel=channel, created_at=None,
        reply=AsyncMock(return_value=SimpleNamespace()))


class OperationNamesTests(unittest.TestCase):
    def test_every_operation_has_a_handler(self):
        for name in OPERATION_NAMES:
            self.assertTrue(hasattr(ChatOps, f"_do_{name}"), name)


class RelayOperationsTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.cog = make_cog()
        self.message = make_message()
        self.calls = []

        async def fake_do(message, args, mention_ids):
            self.calls.append(args)

        self.cog._do_task_my = fake_do

    async def test_valid_operation_executes(self):
        executed, rejected = await self.cog.run_relay_operations(
            self.message, [{"name": "task_my", "args": {}}])
        self.assertEqual(executed, 1)
        self.assertEqual(rejected, [])
        self.assertEqual(len(self.calls), 1)

    async def test_unknown_operation_rejected(self):
        executed, rejected = await self.cog.run_relay_operations(
            self.message, [{"name": "rm_rf", "args": {}}])
        self.assertEqual(executed, 0)
        self.assertEqual(rejected, ["rm_rf"])
        self.assertEqual(self.calls, [])

    async def test_non_dict_args_rejected(self):
        executed, rejected = await self.cog.run_relay_operations(
            self.message, [{"name": "task_my", "args": "x"}])
        self.assertEqual(executed, 0)
        self.assertEqual(rejected, ["task_my"])

    async def test_non_list_operations(self):
        executed, rejected = await self.cog.run_relay_operations(self.message, None)
        self.assertEqual((executed, rejected), (0, []))

    async def test_cap_at_max_tool_calls(self):
        ops = [{"name": "task_my", "args": {}}] * (MAX_TOOL_CALLS + 2)
        executed, _ = await self.cog.run_relay_operations(self.message, ops)
        self.assertEqual(executed, MAX_TOOL_CALLS)

    async def test_handler_error_does_not_stop_others(self):
        async def broken(message, args, mention_ids):
            raise RuntimeError("boom")

        self.cog._do_affinity_my = broken
        executed, _ = await self.cog.run_relay_operations(
            self.message, [{"name": "affinity_my", "args": {}},
                           {"name": "task_my", "args": {}}])
        self.assertEqual(executed, 1)
        self.assertEqual(len(self.calls), 1)


class AffinityAdjustTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.adjust_calls = []
        self.adjust_result = (10, 25)

        def adjust_by_admin(user_id, amount, actor_id, guild_id, message_id, reason, now):
            self.adjust_calls.append((user_id, amount, actor_id, reason))
            if isinstance(self.adjust_result, Exception):
                raise self.adjust_result
            return self.adjust_result

        fake_affinity = SimpleNamespace(adjust_by_admin=adjust_by_admin)
        bot = SimpleNamespace(
            get_cog=lambda name: fake_affinity if name == "Affinity" else None,
            user=SimpleNamespace(id=999))
        self.cog = ChatOps(bot)

    @staticmethod
    def sent_text(message):
        return message.reply.call_args[0][0]

    def make_message(self, *, admin=True):
        author = SimpleNamespace(
            id=7, display_name="管理者", bot=False,
            guild_permissions=SimpleNamespace(administrator=admin))
        bot_member = SimpleNamespace(id=123456, display_name="ボット君", bot=True)
        guild = SimpleNamespace(
            id=1, members=[author],
            get_member=lambda uid: bot_member if uid == 123456 else None)
        channel = SimpleNamespace(
            id=5, send=AsyncMock(return_value=SimpleNamespace()))
        return SimpleNamespace(
            id=424242, mentions=[], guild=guild, author=author,
            channel=channel, created_at=None,
            reply=AsyncMock(return_value=SimpleNamespace()))

    async def run_adjust(self, message, args):
        await self.cog._do_affinity_adjust(message, args, set())

    async def test_admin_can_adjust_own_points(self):
        message = self.make_message()
        await self.run_adjust(message, {"user": "me", "amount": 15, "reason": "テスト"})
        self.assertEqual(len(self.adjust_calls), 1)
        user_id, amount, actor_id, reason = self.adjust_calls[0]
        self.assertEqual((user_id, amount, actor_id), (7, 15, 7))
        text = self.sent_text(message)
        self.assertIn("+10", text)
        self.assertIn("+25", text)

    async def test_non_admin_is_denied(self):
        message = self.make_message(admin=False)
        await self.run_adjust(message, {"user": "me", "amount": 15})
        self.assertEqual(self.adjust_calls, [])
        self.assertIn("管理者", self.sent_text(message))

    async def test_zero_amount_is_rejected_by_cog(self):
        self.adjust_result = ValueError("増減値には0以外の整数を指定してください。")
        message = self.make_message()
        await self.run_adjust(message, {"user": "me", "amount": 0})
        self.assertIn("0以外", self.sent_text(message))

    async def test_non_integer_amount(self):
        message = self.make_message()
        await self.run_adjust(message, {"user": "me", "amount": "abc"})
        self.assertEqual(self.adjust_calls, [])
        self.assertIn("整数", self.sent_text(message))

    async def test_duplicate_returns_none(self):
        self.adjust_result = None
        message = self.make_message()
        await self.run_adjust(message, {"user": "me", "amount": 5})
        self.assertIn("すでに処理済み", self.sent_text(message))

    async def test_bot_target_is_rejected(self):
        message = self.make_message()
        await self.run_adjust(message, {"user": "123456", "amount": 5})
        self.assertEqual(self.adjust_calls, [])
        self.assertIn("Botの好感度は調整できません", self.sent_text(message))


if __name__ == "__main__":
    unittest.main()
