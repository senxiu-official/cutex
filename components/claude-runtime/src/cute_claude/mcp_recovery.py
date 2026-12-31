"""Recovery of the pinned SDK's private, in-memory cutex MCP transport.

This does not reconnect a daemon or restart Claude. Failed tool calls are never
replayed. The SDK 0.2.166 bridge otherwise stays dead after Server.run returns.
The narrow private integration is covered against the real SDK, without a CLI.
"""
from __future__ import annotations

import asyncio
from contextlib import aclosing
from copy import deepcopy
import logging
import json

log = logging.getLogger(__name__)


def cancelled_host_tool_result():
    log.warning('cutex MCP host child task cancelled; isolated to one tool result (effects uncertain)')
    return {'content': [{'type': 'text', 'text': json.dumps({
        'code': 'cutex_tool_cancelled', 'retryable': False, 'outcomeUnknown': True,
        'message': 'Host tool was cancelled; effects may be uncertain. The tool was not replayed; inspect its receipt before retrying.',
    })}], 'is_error': True}


class RecoveringMcpBridge:
    def __init__(self, bridge):
        self.bridge = bridge
        self.lock = asyncio.Lock()
        self.closed = False
        self.initialize = None
        self.recoveries = 0
        self.needs_handshake = False

    def stopped(self):
        session = self.bridge._session
        return session is not None and session.finished

    async def _recover(self):
        async with self.lock:
            if self.closed or (not self.stopped() and not self.needs_handshake):
                return
            self.needs_handshake = True
            self.recoveries += 1
            # Usually recorded from the CLI's initial handshake. A server can
            # have initialized during client.connect(), before we were installed;
            # these tool-only servers need no client capabilities on that path.
            init = deepcopy(self.initialize) if self.initialize else {
                'jsonrpc': '2.0', 'method': 'initialize', 'params': {
                    'protocolVersion': '2025-11-25', 'capabilities': {},
                    'clientInfo': {'name': 'cutex-mcp-recovery', 'version': '1'},
                },
            }
            init['id'] = f'cutex-mcp-recovery-{self.recoveries}'
            log.warning('cutex SDK MCP session stopped; rebuilding in-memory session (attempt=%d)', self.recoveries)
            async with asyncio.timeout(10):
                result = await self.bridge.handle(init)
                if not isinstance(result, dict) or 'error' in result:
                    raise RuntimeError('cutex MCP recovery handshake refused')
                await self.bridge.handle({'jsonrpc': '2.0', 'method': 'notifications/initialized'})
            self.needs_handshake = False
            log.warning('cutex SDK MCP in-memory session recovered (attempt=%d)', self.recoveries)

    @staticmethod
    def failure(message, *, unknown):
        # Once submitted, even a closed response cannot prove lack of effects.
        # A model may inspect durable receipts; no automatic mutation replay.
        detail = {
            'code': 'cutex_mcp_session_interrupted' if unknown else 'cutex_mcp_recovering',
            'retryable': not unknown, 'outcomeUnknown': unknown,
            'message': ('MCP session interrupted; this tool was not replayed. Inspect its durable receipt before retrying.'
                        if unknown else 'MCP transport recovery is pending; this request was not executed and may be retried.'),
        }
        if 'id' not in message:
            return None
        if message.get('method') == 'tools/call':
            return {'jsonrpc': '2.0', 'id': message['id'], 'result': {
                'content': [{'type': 'text', 'text': json.dumps(detail)}], 'isError': True,
            }}
        return {'jsonrpc': '2.0', 'id': message['id'], 'error': {
            'code': -32603, 'message': detail['message'], 'data': detail,
        }}

    async def handle(self, message):
        if self.closed:
            raise RuntimeError('cutex MCP bridge is closed')
        if message.get('method') == 'initialize':
            async with self.lock:
                self.initialize = deepcopy(message)
                result = await self.bridge.handle(message)
                if isinstance(result, dict) and 'error' not in result:
                    self.needs_handshake = False
                return result
        try:
            await self._recover()
        except Exception as error:
            log.warning('cutex SDK MCP recovery unavailable (%s)', type(error).__name__)
            return self.failure(message, unknown=False)
        try:
            sent_session = self.bridge._session
            result = await self.bridge.handle(message)
        except Exception:
            if not self.stopped():
                raise
            result = None
        # The server can send a CONNECTION_CLOSED response just before its task
        # finishes. Yield so the SDK can publish that terminal session state.
        closed_reply = (isinstance(result, dict)
                        and result.get('error', {}).get('code') == -32000
                        and result.get('error', {}).get('message') == 'Connection closed')
        if closed_reply and sent_session is not None:
            try:
                async with asyncio.timeout(.25):
                    await sent_session._task.wait()
            except Exception:
                pass
            if self.bridge._session is sent_session:
                self.needs_handshake = True
        if closed_reply or self.stopped() or (sent_session is not None and sent_session.finished):
            try:
                await self._recover()
            except Exception as error:
                log.warning('cutex SDK MCP recovery unavailable (%s)', type(error).__name__)
            return self.failure(message, unknown=True) if result is None or closed_reply else result
        return result

    async def aclose(self):
        self.closed = True
        async with self.lock:
            await self.bridge.aclose()


class RecoveringSdkClient:
    """Delegate public SDK methods, installing recovery on each new connection."""
    TOOL_IDLE_TIMEOUT = 30

    def __init__(self, client, catalog_changes=None, host_tools_busy=None,
                 catalog_revision=None, catalog_status=None, catalog_lock=None, role_catalog_revision=None):
        self.client = client
        self.catalog_changes = catalog_changes
        self.host_tools_busy = host_tools_busy
        self.catalog_revision = catalog_revision
        self.catalog_status = catalog_status
        self.catalog_lock = catalog_lock or asyncio.Lock()
        self.role_catalog_revision = role_catalog_revision
        self.catalog_task = None
        self.catalog_failed = False

    def __getattr__(self, name):
        return getattr(self.client, name)

    async def connect(self, *args, **kwargs):
        await self.client.connect(*args, **kwargs)
        query = getattr(self.client, '_query', None)
        if query is None:  # Offline fake clients have no SDK control channel.
            return
        bridges = getattr(query, '_sdk_mcp_bridges', None)
        if bridges is None:
            if 'cutex' in getattr(query, 'sdk_mcp_servers', {}):
                raise RuntimeError('SDK cutex MCP recovery integration is unavailable')
            return
        if 'cutex' in bridges and not isinstance(bridges['cutex'], RecoveringMcpBridge):
            bridges['cutex'] = RecoveringMcpBridge(bridges['cutex'])
        if self.catalog_changes is not None and self.catalog_task is None:
            self.catalog_task = asyncio.create_task(self._refresh_catalog())

    async def _refresh_catalog(self):
        retry = 2
        while True:
            try:
                async with aclosing(self.catalog_changes()) as changes:
                    async for revision in changes:
                        await self._reconnect_cutex_tools(revision)
                        await self._catalog_health(True)
                        retry = 2
            except Exception as error:
                log.warning('cutex SDK MCP tool catalog refresh deferred (%s)', type(error).__name__)
            if retry >= 4:
                await self._catalog_health(False)
            await asyncio.sleep(retry)
            retry = min(60, retry * 2)

    async def refresh_roles_before_turn(self):
        if self.role_catalog_revision is None or (self.host_tools_busy and self.host_tools_busy()):
            return
        try:
            revision = await self.role_catalog_revision()
            if revision is None:
                await self._catalog_health(False)
                return
            # The role may have changed since the last list_changed receipt.
            # Reconnect only the existing MCP server at the idle turn boundary.
            if self.catalog_revision is not None and self.catalog_revision() != revision:
                async with asyncio.timeout(12):
                    await self._reconnect_cutex_tools(revision)
        except Exception as error:
            log.warning('cutex SDK role catalog refresh deferred (%s)', type(error).__name__)
            await self._catalog_health(False)

    async def _catalog_health(self, healthy):
        if self.catalog_failed == (not healthy):
            return
        if self.catalog_status is not None:
            try:
                await self.catalog_status(healthy)
            except Exception as error:
                log.warning('cutex SDK MCP catalog status delivery deferred (%s)', type(error).__name__)
                return
        self.catalog_failed = not healthy

    async def _reconnect_cutex_tools(self, revision):
        deadline = asyncio.get_running_loop().time() + self.TOOL_IDLE_TIMEOUT
        while True:
            if self.catalog_revision is not None and self.catalog_revision() == revision:
                return
            try:
                async with asyncio.timeout_at(deadline):
                    await self.catalog_lock.acquire()
            except TimeoutError:
                await self._catalog_health(False)
                raise
            try:
                if not (self.host_tools_busy is not None and self.host_tools_busy()):
                    # A send reserves this same lock before beginning a turn.
                    # With no live binding, grants, or background callbacks,
                    # the SDK can safely disable just its Cutex server.
                    enabled = await self._toggle_cutex_tools()
                    break
            finally:
                self.catalog_lock.release()
            try:
                async with asyncio.timeout_at(deadline):
                    await asyncio.sleep(0.25)
            except TimeoutError:
                await self._catalog_health(False)
                raise
        retry = 2
        while not enabled:
            # Only the attempted disable needs to exclude new turns. Once it
            # has finished, enabling cannot disconnect an in-flight tool call.
            await self._catalog_health(False)
            await asyncio.sleep(retry)
            retry = min(60, retry * 2)
            enabled = await self._enable_cutex_tools()
        if self.catalog_revision is not None and self.catalog_revision() is None:
            raise RuntimeError('enabled Cutex MCP has no authenticated catalog')

    async def _toggle_cutex_tools(self):
        # The pinned CLI refuses reconnect_mcp_server for SDK transports.
        # Even an ambiguous disable must be followed by a verified enable.
        try:
            async with asyncio.timeout(10):
                await self.client.toggle_mcp_server('cutex', False)
        except Exception as error:
            log.warning('cutex SDK MCP disable outcome is unknown (%s)', type(error).__name__)
        return await self._enable_cutex_tools()

    async def _enable_cutex_tools(self):
        try:
            async with asyncio.timeout(10):
                await self.client.toggle_mcp_server('cutex', True)
            return True
        except Exception as error:
            log.warning('cutex SDK MCP enable deferred (%s)', type(error).__name__)
            return False

    async def disconnect(self):
        if self.catalog_task is not None:
            self.catalog_task.cancel()
            await asyncio.gather(self.catalog_task, return_exceptions=True)
            self.catalog_task = None
        await self.client.disconnect()
