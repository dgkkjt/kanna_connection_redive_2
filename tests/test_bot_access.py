import asyncio
import importlib.util
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

# Load the router without starting the WebUI or the bot.
spec = importlib.util.spec_from_file_location(
    "bot_access", Path(__file__).resolve().parents[1] / "webui" / "bot_access.py"
)
router = importlib.util.module_from_spec(spec)
spec.loader.exec_module(router)


class BotAccessTests(unittest.IsolatedAsyncioTestCase):
    async def test_legacy_cache_is_live_and_only_routes_online_bots(self):
        module = SimpleNamespace(group_cache={"100": 1, 200: 2, "300": 3})
        access = router.BotAccess(None, lambda: [1, 2], module, None)
        access.bind_loop(asyncio.get_running_loop())
        self.assertEqual((await access.group(100))["self_id"], 1)
        self.assertEqual((await access.group(200))["self_id"], 2)
        self.assertIsNone(await access.group(300))
        module.group_cache["100"] = 2
        self.assertEqual((await access.group(100))["self_id"], 2)

    async def test_cache_api_and_monitor_fallback(self):
        cache = Mock()
        cache.get.side_effect = ["2", None]
        access = router.BotAccess(None, lambda: [1, 2], SimpleNamespace(cache=cache),
                                  None, monitor_bot=lambda group: 1)
        access.bind_loop(asyncio.get_running_loop())
        self.assertEqual((await access.group(100))["self_id"], 2)
        cache.get.assert_called_once_with("100", "group")
        self.assertEqual((await access.group(100))["self_id"], 1)

    async def test_notification_delivery_rechecks_membership_only_for_pending_groups(self):
        check = AsyncMock(side_effect=[True, False, False])
        events = [{"group_id": 100, "type": kind} for kind in ("notice", "report", "monitor")]
        private = {"group_id": None, "type": "arena"}

        async def deliver(batch):
            return [e async for e in router.authorized_notifications(batch, 7, check)]

        self.assertEqual(await deliver([]), [])
        check.assert_not_awaited()
        self.assertEqual(await deliver(events), events)
        check.assert_awaited_once_with(100, 7)
        # Membership can change between polls. Never reuse the previous grant.
        self.assertEqual(await deliver(events + [private, {"group_id": 200}]), [private])
        self.assertEqual(check.await_count, 3)
        check.assert_awaited_with(200, 7)
