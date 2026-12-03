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


if __name__ == "__main__":
    unittest.main()
