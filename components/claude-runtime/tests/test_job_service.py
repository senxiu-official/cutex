"""Job tools are distinct from the cutex role catalog and never supply their own authority."""
import hashlib
import json
import sys
from dataclasses import replace
from unittest.mock import AsyncMock
from types import SimpleNamespace

import pytest

from cute_claude import job_service as jobs
from cute_claude.config import JOB_UNAVAILABLE
from cute_claude.subscription import SdkToolBridge
from cute_claude.tools import ToolContext
from test_subscription import emit_reply, sh


def config(tmp_path, ceiling='workspace-write', approval='never'):
    return {'version': 1, 'policy': {'ceiling': ceiling, 'approval': approval},
            'adapterSha256': hashlib.sha256(b'reviewed').hexdigest(),
            'mcp': {'command': str(tmp_path/'adapter'),
                    'args': ['mcp-stdio', *(str(tmp_path/p) for p in ('socket', 'api', 'grant', 'launcher'))]}}


def install(sh, tmp_path, *, ceiling='workspace-write', approval='never', **changes):
    sh.engine.settings = sh.tools.settings = replace(sh.settings, **{
        'external_owner_id': 'owner', 'allow_write': True, 'allow_exec': True, **changes})
    sh.engine.external_inputs.runtime_generation = 7
    jobs.configure(sh.engine, config(tmp_path, ceiling, approval), tmp_path/'binding')
    return getattr(sh.engine, 'job_client', None)


def args(sh):
    return {'actionId': 'stable', 'argv': ['echo', 'ok'], 'cwd': str(sh.settings.workspace)}


async def test_availability_and_reserved_names(sh, tmp_path, monkeypatch):
    monkeypatch.setattr(jobs.sys, 'platform', 'win32')
    assert install(sh, tmp_path) is None
    assert JOB_UNAVAILABLE in sh.engine.job_hint
    assert 'cutex_job_submit' not in sh.tools.tools
    monkeypatch.setattr(jobs.sys, 'platform', 'linux')
    assert install(sh, tmp_path, personal_assistant_agent=True) is None
    assert install(sh, tmp_path, external_owner_id=None) is None
    jobs.configure(sh.engine, {'unavailable': 'reviewFailed'}, tmp_path/'binding')
    assert 'could not verify' in sh.engine.job_hint


linux = pytest.mark.skipif(sys.platform != 'linux', reason='Linux Job Service')


@linux
@pytest.mark.parametrize('flags', [{'allow_exec': False}, {'allow_write': False}, {'ceiling': 'read-only'},
                                   {'ceiling': 'custom'}, {'approval': 'unknown'}])
async def test_execution_disabled_but_subscriber_controls_available(sh, tmp_path, flags):
    client = install(sh, tmp_path, **flags)
    assert not client.can_submit and 'cutex_job_submit' not in sh.tools.tools
    assert 'cannot submit' in sh.engine.job_hint and 'cutex_job_query' in sh.tools.tools
    with pytest.raises(ValueError):
        client.sandbox('bypassPermissions', args(sh)['cwd'])


@linux
async def test_sandbox_is_anchored_in_workspace_and_cannot_follow_escape(sh, tmp_path):
    client = install(sh, tmp_path)
    work = sh.settings.workspace
    (work/'out').symlink_to(tmp_path)
    for cwd in ('.', str(tmp_path), str(work/'out'), str(work/'missing')):
        with pytest.raises(ValueError):
            client.sandbox('bypassPermissions', cwd)
    for mode in ('plan', 'unknown'):
        with pytest.raises(ValueError):
            client.sandbox(mode, str(work))
    (work/'sub').mkdir()
    for mode in ('default', 'auto', 'acceptEdits', 'bypassPermissions'):
        meta = client.sandbox(mode, str(work/'sub'))
        assert meta['sandboxCwd'] == work.as_uri()
        profile = meta['permissionProfile']
        assert profile['type'] == 'managed' and profile['network'] == 'restricted'
        fs = profile['file_system']
        assert fs['type'] == 'restricted'
        writes = [entry['path']['path'] for entry in fs['entries'] if entry['access'] == 'write']
        assert writes == ([] if mode == 'default' else [str(work)])
        if writes:
            assert {str(work/name) for name in ('.git', '.agents', '.codex', '.aws')} <= {
                e['path'].get('path') for e in fs['entries'] if e['access'] == 'read'}


@linux
async def test_full_access_needs_both_live_and_persisted_never(sh, tmp_path):
    client = install(sh, tmp_path, ceiling='danger-full-access')
    cwd = args(sh)['cwd']
    assert client.sandbox('bypassPermissions', cwd)['permissionProfile']['type'] == 'disabled'
    assert client.sandbox('acceptEdits', cwd)['permissionProfile']['type'] == 'managed'
    client.approval = 'on-request'
    assert client.sandbox('bypassPermissions', cwd)['permissionProfile']['type'] == 'managed'


@linux
async def test_job_mcp_bridge_uses_one_shot_grants_and_exposes_real_tool_identity(sh, tmp_path):
    client = install(sh, tmp_path)
    assert 'mcp__cutex_job__submit' in sh.settings.preset_append('', job_hint=sh.engine.job_hint)
    assert JOB_UNAVAILABLE not in sh.settings.preset_append('', job_hint=sh.engine.job_hint)
    client.call = AsyncMock(return_value={'content': [{'type': 'text', 'text': '{"job":{"jobId":"j"}}'}]})

    async def behavior(**kw):
        bridge = SdkToolBridge(kw['engine'], kw['tid'], kw['turn_id'], kw['session_id'])
        data = {'session_id': kw['session_id'], 'tool_name': 'mcp__cutex_job__submit',
                'tool_input': {'arguments': args(sh)}}
        for invalid in ({'tool_name': 'mcp__cutex__cutex_job_submit'}, {'agent_id': 'unknown-child'}):
            refused = await bridge.pre_tool({**data, **invalid}, 'foreign', {})
            assert refused['hookSpecificOutput']['permissionDecision'] == 'deny'
        permit = await bridge.pre_tool(data, 'invocation', {})
        params = permit['hookSpecificOutput']['updatedInput']
        assert not (await bridge.execute('cutex_job_submit', params))['is_error']
        assert (await bridge.execute('cutex_job_submit', params))['is_error']
        await emit_reply(kw['on_message'], kw['session_id'], 'done')

    sh.provider.behavior = behavior
    tid = await sh.thread()
    turn = await sh.turn(tid, 'run')
    await sh.drain()
    assert sh.store.turn(turn)['status'] == 'completed'
    client.call.assert_awaited_once_with(tid, 'submit', args(sh), mode='bypassPermissions')
    calls = [i for i in sh.store.items(turn) if i['type'] == 'mcpToolCall']
    assert len(calls) == 1 and calls[0]['server'] == 'cutex_job' and calls[0]['tool'] == 'submit'
    assert calls[0]['status'] == 'completed'


@linux
async def test_decline_plan_child_and_forged_metadata_never_reach_adapter(sh, tmp_path):
    client = install(sh, tmp_path, approval='on-request')
    client.call = AsyncMock()
    tid = await sh.thread()
    context = ToolContext(tid, 'turn', 'call', sh.settings.workspace)
    sh.engine.approve_tool = AsyncMock(return_value='decline')
    for arg in ('_meta', 'threadId', 'sandboxCwd', 'permissionProfile', 'ownerId'):
        assert not (await sh.tools.execute('cutex_job_submit', {**args(sh), arg: 'bad'}, context)).success
    child = replace(context, native_subagent_id='child')
    assert not (await sh.tools.execute('cutex_job_query', {'jobId': 'j'}, child)).success
    await sh.engine.permissions.set_plan(tid, True)
    assert not (await sh.tools.execute('cutex_job_submit', args(sh), context)).success
    await sh.engine.permissions.set_plan(tid, False)
    sh.engine.approve_tool.assert_not_awaited()
    assert not (await sh.tools.execute('cutex_job_submit', args(sh), context)).success
    sh.engine.approve_tool.assert_awaited_once_with(tid, 'turn', 'cutex_job.submit', args(sh), 'call')

    async def changed(*_):
        sh.engine.external_inputs.runtime_generation += 1
        return 'accept'
    sh.engine.approve_tool = changed
    assert not (await sh.tools.execute('cutex_job_submit', args(sh), context)).success
    client.call.assert_not_awaited()


@linux
async def test_controller_can_only_query_and_cancel(sh, tmp_path):
    client = install(sh, tmp_path)
    client.call = AsyncMock(return_value={'content': []})
    tid = await sh.thread()
    params = {'threadId': tid, 'server': 'cutex_job', 'tool': 'query', 'arguments': {'jobId': 'j'}}
    for change in ({'tool': 'submit', 'arguments': args(sh)}, {'tool': 'read_output'},
                   {'server': 'cutex'}, {'_meta': {}}, {'tool': 'cancel'},
                   {'arguments': {'jobId': 'j', 'ownerId': 'other'}}):
        with pytest.raises(ValueError):
            await client.control({**params, **change})
    client.call.assert_not_awaited()
    assert (await sh.call('mcpServer/tool/call', params, error=True))['code'] == -32011
    sh.peer = sh.server.connect(sh.send)
    await sh.call('initialize', {'clientInfo': {'name': 'cutex'}, 'capabilities': {'claudeJobControl': True}})
    await sh.server.handle(sh.peer, {'method': 'initialized'})
    assert (await sh.call('mcpServer/tool/call', params, error=True))['code'] == -32011
    sh.peer.subscriptions.add(tid)
    assert await sh.call('mcpServer/tool/call', params) == {'content': []}
    cancel = {'jobId': 'j', 'expectedRevision': 1}
    await client.control({**params, 'tool': 'cancel', 'arguments': cancel})
    client.call.assert_awaited_with(tid, 'cancel', cancel)


@linux
async def test_generation_thread_binary_and_mode_checked_before_spawn(sh, tmp_path, monkeypatch):
    client = install(sh, tmp_path)
    tid = await sh.thread()
    binding = dict(runtimeAgentId='runtime', generation=7, threadId=tid, url='http://127.0.0.1:1234/', token='fake')
    client.binding_path.write_text(json.dumps(binding))
    spawn = AsyncMock()
    monkeypatch.setattr(jobs.asyncio, 'create_subprocess_exec', spawn)
    client.command.write_bytes(b'replaced')
    with pytest.raises(ValueError, match='identity'):
        await client.call(tid, 'query', {'jobId': 'j'})
    with pytest.raises(ValueError, match='thread binding'):
        await client.call('other', 'query', {'jobId': 'j'})
    with pytest.raises(ValueError, match='Permission mode'):
        await client.call(tid, 'submit', args(sh), mode='default')
    sh.engine.external_inputs.runtime_generation += 1
    with pytest.raises(ValueError, match='Stale'):
        await client.call(tid, 'query', {'jobId': 'j'})
    spawn.assert_not_awaited()


@linux
async def test_approved_submit_only_transmits_bound_metadata_and_agent_credentials(sh, tmp_path, monkeypatch):
    client = install(sh, tmp_path, approval='on-request')
    tid = await sh.thread()
    binding = dict(runtimeAgentId='runtime', generation=7, threadId=tid, url='http://127.0.0.1:1234/', token='fake')
    client.binding_path.write_text(json.dumps(binding))
    client.command.write_bytes(b'reviewed')
    invocations = []
    response = json.dumps({'id': 1, 'result': {'content': [{'type': 'text', 'text': 'ok'}]}}).encode()
    stdin = SimpleNamespace(write=invocations.append, drain=AsyncMock(), close=lambda: None)
    proc = SimpleNamespace(stdin=stdin, stdout=SimpleNamespace(readline=AsyncMock(return_value=response)),
                           wait=AsyncMock(return_value=0), returncode=0)
    spawn = AsyncMock(return_value=proc)
    monkeypatch.setattr(jobs.asyncio, 'create_subprocess_exec', spawn)
    monkeypatch.setenv('ANTHROPIC_API_KEY', 'private-fixture')
    sh.engine.approve_tool = AsyncMock(return_value='acceptForSession')
    context = ToolContext(tid, 'turn', 'call', sh.settings.workspace)
    for action in ('one', 'two'):
        result = await sh.tools.execute('cutex_job_submit', {**args(sh), 'actionId': action}, context)
        assert result.success and result.text == 'ok'
    assert sh.engine.approve_tool.await_count == 2
    assert spawn.await_args.kwargs['env'] == {
        'CUTEX_AGENT_ID': 'runtime', 'CUTEX_AGENT_BUS_TOKEN': 'fake', 'CUTEX_AGENT_BUS_URL': 'http://127.0.0.1:1234'}
    assert spawn.await_args.args[0].startswith('/proc/self/fd/')
    params = json.loads(invocations[0])['params']
    assert params['name'] == 'submit' and params['arguments']['actionId'] == 'one'
    assert params['_meta'] == {'threadId': tid, 'codex/sandbox-state-meta': client.sandbox(
        'bypassPermissions', str(sh.settings.workspace))}
