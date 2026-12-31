"""Real pinned SDK + MCP memory transport, no Claude CLI or daemon connection."""
import asyncio
import json
from types import SimpleNamespace

import pytest

sdk = pytest.importorskip('claude_agent_sdk')
from claude_agent_sdk._internal.sdk_mcp_bridge import SdkMcpBridge
from cute_claude.mcp_recovery import RecoveringMcpBridge, RecoveringSdkClient
from cute_claude.subscription import CALL_FIELD, SdkToolBridge, install_live_catalog, install_role_catalog


def make_bridge(handler):
    server = sdk.create_sdk_mcp_server(name='cutex', tools=[sdk.SdkMcpTool(
        name='probe', description='offline transport probe',
        input_schema={'type': 'object', 'properties': {'mode': {'type': 'string'}}}, handler=handler)])
    return SdkMcpBridge('cutex', server['instance'])


async def initialize(bridge):
    reply = await bridge.handle({'jsonrpc': '2.0', 'id': 1, 'method': 'initialize', 'params': {
        'protocolVersion': '2025-11-25', 'capabilities': {}, 'clientInfo': {'name': 'test', 'version': '1'}}})
    assert 'result' in reply
    await bridge.handle({'jsonrpc': '2.0', 'method': 'notifications/initialized'})


async def test_live_catalog_checks_each_sdk_listing_including_the_first():
    visible = set()
    name = 'host_maintenance_start'

    async def list_for_thread(thread):
        assert thread == 'the-thread'
        return visible.copy()

    async def handler(_args):
        return {'content': []}

    tools = [sdk.SdkMcpTool(name=tool, description='catalog fixture',
                           input_schema={'type': 'object'}, handler=handler)
             for tool in ('ordinary', name)]
    server = sdk.create_sdk_mcp_server(name='cutex', tools=tools)
    registry = SimpleNamespace(live_catalog=list_for_thread, live_tool_names={name})
    install_live_catalog(server, tools, registry, 'the-thread')
    bridge = SdkMcpBridge('cutex', server['instance'])
    try:
        await initialize(bridge)

        async def listed(request_id):
            reply = await bridge.handle({'jsonrpc': '2.0', 'id': request_id, 'method': 'tools/list'})
            return {tool['name'] for tool in reply['result']['tools']}

        assert await listed(2) == {'ordinary'}
        visible.add(name)
        assert await listed(3) == {'ordinary', name}
        visible.clear()
        assert await listed(4) == {'ordinary'}
    finally:
        await bridge.aclose()


async def test_role_catalog_promotes_and_revokes_with_one_sdk_server():
    current = {'agent_list'}
    registered = {}
    executed = []
    revisions = []

    async def role_catalog(_thread):
        return ','.join(sorted(current)), [
            {'name': name, 'description': 'private fixture schema', 'inputSchema': {'type': 'object'}}
            for name in sorted(current)]

    def register(definition):
        name = definition['name']
        registered[name] = SimpleNamespace(name=name, description=definition['description'],
                                           schema=definition['inputSchema'])
        return registered[name]

    async def execute(name, _args):
        # The real facade rechecks role at execution even with an old catalog.
        if name not in current:
            return {'is_error': True, 'content': [{'type': 'text', 'text': '{"code":"tool_unavailable"}'}]}
        executed.append(name)
        return {'content': [{'type': 'text', 'text': 'fixture OK'}]}

    adapter = SimpleNamespace(live_role_catalog=role_catalog, register_live_cutextool=register)
    native = sdk.create_sdk_mcp_server(name='cutex', tools=[])
    install_role_catalog(native, [], adapter, 'thread', SimpleNamespace(
        execute=execute, observe_catalog_revision=revisions.append))
    bridge = SdkMcpBridge('cutex', native['instance'])
    try:
        await initialize(bridge)

        async def listing(request_id):
            reply = await bridge.handle({'jsonrpc': '2.0', 'id': request_id, 'method': 'tools/list'})
            return {row['name'] for row in reply['result']['tools']}

        async def call_director(request_id):
            return (await bridge.handle({'jsonrpc': '2.0', 'id': request_id, 'method': 'tools/call',
                'params': {'name': 'agent_pause', 'arguments': {'arguments': {}}}}))['result']

        assert await listing(2) == {'agent_list'}
        assert 'agent_pause' not in registered
        assert (await call_director(3))['isError']
        current.add('agent_pause')
        assert await listing(4) == {'agent_list', 'agent_pause'}
        assert not (await call_director(5)).get('isError', False)
        current.remove('agent_pause')
        assert (await call_director(6))['isError']
        assert await listing(7) == {'agent_list'}
        assert json.loads((await call_director(8))['content'][0]['text'])['code'] == 'tool_unavailable'
        assert executed == ['agent_pause']
        assert revisions[0] == revisions[-1] != revisions[1]
    finally:
        await bridge.aclose()


def test_account_inputs_follow_only_typed_paths_in_the_announced_schema():
    from cute_claude.account_tools import account_arguments

    account = {'properties': {'account': {'type': 'string'}}}
    old = {'profile': 'P'}
    new = {'account': 'P'}
    assert account_arguments('agent_create', old, account) == new
    assert account_arguments('agent_create', old, {'properties': {'profile': {}}}) == old
    assert account_arguments('member_replace', {'successor': old}, {
        'properties': {'successor': account}}) == {'successor': new}
    assert account_arguments('workflow_start', {'default_profile': 'P', 'args': old}, {
        'properties': {'default_account': {}}}) == {'default_account': 'P', 'args': old}
    for name, kind, path in [('pa_self_action', 'account', []), ('pa_project_manage', 'createHelper', ['spec']),
                             ('pa_project_manage', 'createProject', ['setup', 'director'])]:
        original, expected, schema = old, new, account
        for key in reversed(path):
            original, expected, schema = {key: original}, {key: expected}, {'properties': {key: schema}}
        variant = {'properties': {'kind': {'const': kind}, **schema['properties']}}
        active = {'properties': {'operation': {'oneOf': [variant]}}}
        args = {'operation': {'kind': kind if path else 'profile', **original}}
        assert account_arguments(name, args, active) == {'operation': {'kind': kind, **expected}}
    assert old == {'profile': 'P'}


async def test_historical_account_calls_follow_active_sdk_catalog_and_original_grant():
    from cute_claude.tools import ToolRegistry, Tool
    calls = []
    current = {}
    registry = ToolRegistry(SimpleNamespace(tool_timeout=5, max_tool_bytes=65536), include_builtins=False)

    async def catalog(_thread):
        return 'current', list(current.values())

    def register(definition):
        name = definition['name']

        async def run(args, _ctx):
            calls.append((name, args))
            return 'ok'

        registry.tools[name] = Tool(name, 'fixture', definition['inputSchema'], run, mcp_server='cutex')
        return registry.tools[name]

    registry.live_role_catalog = catalog
    registry.register_live_cutextool = register
    host = host_bridge()
    host.engine = SimpleNamespace(tools=registry)
    host.observe_catalog_revision = lambda _revision: None

    async def execute(_turn, name, call):
        result = await registry.execute(name, call['input'], SimpleNamespace())
        return {'content': result.mcp_content(), 'is_error': not result.success}

    host._execute_bound = execute
    native = sdk.create_sdk_mcp_server(name='cutex', tools=[])
    install_role_catalog(native, [], registry, 'thread', host)
    bridge = SdkMcpBridge('cutex', native['instance'])
    try:
        await initialize(bridge)

        async def refresh(i, spelling):
            current.clear()
            if spelling:
                for name in (spelling + '_list', 'pa_' + spelling + '_quota', 'pa_' + spelling + '_suggest',
                             'pa_reset_credit_list'):
                    props = {} if name.endswith('_list') and not name.startswith('pa_') else {spelling + 'Id': {'type': 'string'}}
                    current[name] = {'name': name, 'description': 'fixture', 'inputSchema': {
                        'type': 'object', 'properties': props, 'required': list(props), 'additionalProperties': False}}
            reply = await bridge.handle({'jsonrpc': '2.0', 'id': i, 'method': 'tools/list'})
            assert {t['name'] for t in reply['result']['tools']} == set(current)

        async def invoke(i, name, args, grant=None):
            host.grants[str(i)] = (host.binding, {'id': str(i), 'name': name, 'input': args if grant is None else grant})
            reply = await bridge.handle({'jsonrpc': '2.0', 'id': i, 'method': 'tools/call',
                'params': {'name': name, 'arguments': {CALL_FIELD: str(i), 'arguments': args}}})
            return reply['result'].get('isError', False)

        await refresh(2, 'profile')
        old = {'profileId': 'P'}
        assert not await invoke(3, 'pa_profile_quota', old)
        await refresh(4, 'account')
        assert not await invoke(5, 'profile_list', {})
        assert not await invoke(6, 'pa_profile_quota', old)
        assert not await invoke(7, 'pa_profile_suggest', old)
        assert not await invoke(8, 'pa_reset_credit_list', old)
        assert await invoke(9, 'pa_profile_quota', {**old, 'accountId': 'X'})
        assert await invoke(10, 'pa_profile_quota', old, {'profileId': 'Q'})
        await refresh(11, None)
        assert await invoke(12, 'profile_list', {})
        assert await invoke(13, 'pa_profile_quota', old)
        assert calls == [('pa_profile_quota', old), ('account_list', {}),
                         ('pa_account_quota', {'accountId': 'P'}), ('pa_account_suggest', {'accountId': 'P'}),
                         ('pa_reset_credit_list', {'accountId': 'P'})]
    finally:
        await bridge.aclose()


async def call(bridge, request_id, mode):
    async with asyncio.timeout(4):
        return await bridge.handle({'jsonrpc': '2.0', 'id': request_id, 'method': 'tools/call',
                                    'params': {'name': 'probe', 'arguments': {'mode': mode}}})


def host_bridge():
    bridge = SdkToolBridge.__new__(SdkToolBridge)
    bridge.binding = ('turn', 'nonce')
    bridge.accepting = True
    bridge.grants = {}
    bridge.host_tasks = set()
    return bridge


async def test_host_child_cancel_is_an_error_result_and_parallel_sdk_tools_survive():
    host = host_bridge()
    running = {}
    started = asyncio.Event()
    executions = []

    async def execute_bound(turn, name, request):
        mode = request['input']['mode']
        executions.append(mode)
        if mode == 'cancel':
            running[mode] = asyncio.current_task()
            started.set()
            await asyncio.Event().wait()
        await asyncio.sleep(.05)
        return {'content': [{'type': 'text', 'text': 'ok'}]}

    host._execute_bound = execute_bound

    async def handler(args):
        mode = args['mode']
        host.grants[mode] = (host.binding, {'name': 'probe', 'input': args})
        return await host.execute('probe', {'arguments': args, CALL_FIELD: mode})

    raw = make_bridge(handler)
    try:
        await initialize(raw)
        failed = asyncio.create_task(call(raw, 2, 'cancel'))
        sibling = asyncio.create_task(call(raw, 3, 'sibling'))
        await asyncio.wait_for(started.wait(), 2)
        running['cancel'].cancel()
        first, second = await asyncio.gather(failed, sibling)
        assert first['result']['isError']
        assert 'not replayed' in first['result']['content'][0]['text']
        assert not second['result'].get('isError')
        assert not raw._session.finished
        third = await call(raw, 4, 'next')
        assert not third['result'].get('isError')
        assert sorted(executions) == ['cancel', 'next', 'sibling']
        assert not host.host_tasks
    finally:
        await raw.aclose()


async def test_cancellation_of_the_mcp_request_itself_is_not_swallowed():
    host = host_bridge()
    started = asyncio.Event()

    async def execute_bound(*args):
        started.set()
        await asyncio.Event().wait()

    host._execute_bound = execute_bound
    host.grants['one'] = (host.binding, {'name': 'probe', 'input': {}})
    task = asyncio.create_task(host.execute('probe', {'arguments': {}, CALL_FIELD: 'one'}))
    await asyncio.wait_for(started.wait(), 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not host.host_tasks


async def test_unexpected_server_exit_rebuilds_once_for_parallel_calls_without_replay():
    executions = []

    async def handler(args):
        executions.append(args['mode'])
        if args['mode'] == 'cancel':
            await asyncio.sleep(.03)
            raise asyncio.CancelledError('injected foreign handler cancellation')
        await asyncio.sleep(.1)
        return {'content': [{'type': 'text', 'text': 'ok'}]}

    recovered = RecoveringMcpBridge(make_bridge(handler))
    try:
        await initialize(recovered)
        original = recovered.bridge._session
        results = await asyncio.gather(call(recovered, 2, 'cancel'), call(recovered, 3, 'sibling'))
        for result in results:
            assert result['result']['isError']
            detail = json.loads(result['result']['content'][0]['text'])
            assert detail['outcomeUnknown'] and not detail['retryable']
        assert recovered.recoveries == 1
        assert recovered.bridge._session is not original
        assert not (await call(recovered, 4, 'next'))['result'].get('isError')
        assert sorted(executions) == ['cancel', 'next', 'sibling']
    finally:
        await recovered.aclose()
    with pytest.raises(RuntimeError, match='closed'):
        await call(recovered, 5, 'after-close')
    assert recovered.recoveries == 1


async def test_dead_bridge_installed_after_sdk_connect_can_recover_without_cached_handshake():
    async def handler(args):
        if args['mode'] == 'cancel':
            raise asyncio.CancelledError()
        return {'content': [{'type': 'text', 'text': 'ok'}]}

    raw = make_bridge(handler)
    await initialize(raw)
    await call(raw, 2, 'cancel')
    await asyncio.sleep(.01)
    assert raw._session.finished

    class Client:
        _query = None
        async def connect(self):
            self._query = SimpleNamespace(_sdk_mcp_bridges={'cutex': raw, 'external': object()})

    client = Client()
    wrapped = RecoveringSdkClient(client)
    await wrapped.connect()
    recovered = client._query._sdk_mcp_bridges['cutex']
    try:
        assert isinstance(recovered, RecoveringMcpBridge)
        assert client._query._sdk_mcp_bridges['external'] is not None
        assert not (await call(recovered, 3, 'next'))['result'].get('isError')
    finally:
        await recovered.aclose()


async def test_failed_recovery_is_retryable_without_executing_the_waiting_tool():
    executions = []

    async def handler(args):
        executions.append(args['mode'])
        if args['mode'] == 'cancel':
            raise asyncio.CancelledError()
        return {'content': [{'type': 'text', 'text': 'ok'}]}

    raw = make_bridge(handler)
    recovered = RecoveringMcpBridge(raw)
    try:
        await initialize(recovered)
        await call(raw, 2, 'cancel')
        await asyncio.sleep(.01)
        original_handle = raw.handle
        failures = 0

        async def flaky(message):
            nonlocal failures
            if message.get('method') == 'initialize' and failures == 0:
                failures += 1
                return {'jsonrpc': '2.0', 'id': message['id'], 'error': {'code': -32603, 'message': 'injected handshake error'}}
            return await original_handle(message)

        raw.handle = flaky
        refused = await call(recovered, 3, 'not-executed')
        detail = json.loads(refused['result']['content'][0]['text'])
        assert detail['retryable'] and not detail['outcomeUnknown']
        assert executions == ['cancel']
        assert not (await call(recovered, 4, 'next'))['result'].get('isError')
        assert executions == ['cancel', 'next']
    finally:
        await recovered.aclose()


async def test_real_sdk_query_routes_only_cutex_through_recovery():
    from claude_agent_sdk._internal.query import Query

    async def handler(args):
        return {'content': [{'type': 'text', 'text': 'ok'}]}

    raw = make_bridge(handler)
    query = Query(transport=object(), is_streaming_mode=True, sdk_mcp_servers={'cutex': raw._server})
    external = object()
    query._sdk_mcp_bridges['external'] = external

    class Client:
        _query = query
        async def connect(self):
            pass

    client = RecoveringSdkClient(Client())
    await client.connect()
    installed = query._sdk_mcp_bridges['cutex']
    try:
        assert isinstance(installed, RecoveringMcpBridge)
        assert query._sdk_mcp_bridges['external'] is external
        await initialize(installed)
        reply = await query._handle_sdk_mcp_request('cutex', {
            'jsonrpc': '2.0', 'id': 2, 'method': 'tools/call',
            'params': {'name': 'probe', 'arguments': {'mode': 'query-path'}},
        })
        assert not reply['result'].get('isError')
    finally:
        await installed.aclose()
@pytest.mark.asyncio
async def test_role_revision_uses_only_compact_facade_reply(monkeypatch, tmp_path):
    from cute_claude import cutex_tools

    calls = []
    revision = 'a' * 64

    async def request(executable, binding, thread, *, method='tools/list'):
        calls.append(method)
        return {'result': {'catalogRevision': revision}}

    monkeypatch.setattr(cutex_tools, 'request_catalog', request)
    assert await cutex_tools.role_revision('fixture', tmp_path, 'thread') == revision
    assert calls == ['cutex/catalogRevision']
    assert cutex_tools.read_role_catalog({'result': {'_meta': {
        'cutex.dev/roleCatalogV1': True, 'cutex.dev/catalogRevision': revision,
    }, 'tools': []}}) == (revision, [])
