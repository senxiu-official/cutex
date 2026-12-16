import asyncio
import unittest

from cute_claude.mcp_recovery import RecoveringSdkClient


class MaintenanceCatalogRefreshTests(unittest.IsolatedAsyncioTestCase):
    async def test_unchanged_revision_and_approved_call_do_not_disable_cutex(self):
        calls = []
        revision = 3
        pending_grant = True

        class Client:
            async def toggle_mcp_server(self, name, enabled):
                nonlocal revision
                calls.append((name, enabled))
                if enabled:
                    revision = 4

        wrapper = RecoveringSdkClient(Client(), host_tools_busy=lambda: pending_grant,
                                      catalog_revision=lambda: revision)
        await wrapper._reconnect_cutex_tools(3)
        self.assertEqual(calls, [])
        refresh = asyncio.create_task(wrapper._reconnect_cutex_tools(4))
        await asyncio.sleep(0)
        self.assertEqual(calls, [])
        pending_grant = False
        await asyncio.wait_for(refresh, 2)
        self.assertEqual(calls, [('cutex', False), ('cutex', True)])

    async def test_failed_enable_retries_without_disabling_again_or_blocking_new_turns(self):
        calls, status = [], []
        lock = asyncio.Lock()

        class Client:
            async def toggle_mcp_server(self, name, enabled):
                calls.append((name, enabled))
                if calls == [('cutex', False), ('cutex', True)]:
                    raise TimeoutError()

        async def report(healthy):
            self.assertFalse(lock.locked())
            status.append(healthy)

        wrapper = RecoveringSdkClient(Client(), catalog_lock=lock, catalog_status=report)
        await asyncio.wait_for(wrapper._reconnect_cutex_tools(1), 5)
        await wrapper._catalog_health(True)
        self.assertEqual(calls, [('cutex', False), ('cutex', True), ('cutex', True)])
        self.assertEqual(status, [False, True])

    async def test_busy_tools_report_timeout_and_refresh_once_idle(self):
        calls, status = [], []
        busy = True

        class Client:
            async def toggle_mcp_server(self, name, enabled):
                calls.append((name, enabled))

        async def report(healthy):
            status.append(healthy)

        wrapper = RecoveringSdkClient(Client(), host_tools_busy=lambda: busy, catalog_status=report)
        wrapper.TOOL_IDLE_TIMEOUT = 0.02
        with self.assertRaises(TimeoutError):
            await wrapper._reconnect_cutex_tools(1)
        self.assertEqual(status, [False])
        self.assertEqual(calls, [])
        busy = False
        await wrapper._reconnect_cutex_tools(1)
        await wrapper._catalog_health(True)
        self.assertEqual(status, [False, True])
        self.assertEqual(calls, [('cutex', False), ('cutex', True)])
