import asyncio
import json
from dataclasses import replace
from types import SimpleNamespace
import pytest
from test_persistent import ph
from test_questions_plan import begin
from cute_claude.native_tools import preview, exclusions, BYPASS_SAFETY_HINT

async def test_native_result_is_observation_not_mcp_execution(ph):
    tid,turn,b=await begin(ph)
    args={'query':'Claude SDK'}
    assert await b.pre_tool({'session_id':b.sid,'tool_name':'WebSearch','tool_input':args},'search',{})=={}
    assert not b.grants
    assert await b.pre_tool({'session_id':b.sid,'tool_name':'WebSearch','tool_input':args},'search',{})=={}
    assert len([i for i in ph.store.items(turn) if i.get("type")=='webSearch'])==1
    await b.native.post({'session_id':'wrong','tool_response':'bad'},'search',{})
    assert 'search' in b.native.calls
    await b.native.post({'session_id':b.sid,'hook_event_name':'PostToolUse','tool_response':{'results':['ok']}},'search',{})
    item=ph.store.items(turn)[-1]
    assert item['type']=='webSearch' and item['query']=='Claude SDK' and item['results']==['ok']
    assert item['action']=={'type':'search','query':'Claude SDK','queries':None}
    await b.native.post({'session_id':b.sid,'tool_response':'overwrite'},'search',{})
    assert ph.store.items(turn)[-1]==item
    assert ph.store.db.execute('SELECT count(*) FROM tool_calls').fetchone()[0]==0

async def test_native_permissions_correlate_and_deny_without_ui(ph):
    tid,turn,b=await begin(ph);ph.peer.interactive=False
    args={'url':'https://example.com','prompt':'title'}
    await b.pre_tool({'session_id':b.sid,'tool_name':'WebFetch','tool_input':args},'fetch',{})
    assert not (await b.native.approve('WebFetch',{'url':'wrong'},SimpleNamespace(tool_use_id='fetch')))['allow']
    assert not (await b.native.approve('WebFetch',args,SimpleNamespace(tool_use_id='fetch')))['allow']
    assert ph.store.items(turn)[-1]['success'] is False

async def test_native_callbacks_after_revoke_do_not_complete_another_turn(ph):
    tid,turn,b=await begin(ph)
    await b.pre_tool({'session_id':b.sid,'tool_name':'Read','tool_input':{'file_path':'hello.txt'}},'read',{})
    before=ph.store.items(turn)
    b.revoke()
    await b.native.post({'session_id':b.sid,'tool_response':'late'},'read',{})
    assert ph.store.items(turn)==before

async def test_disabled_native_tools_and_diagnostics(ph):
    tid,turn,b=await begin(ph)
    for name in ['Write','Bash','SendMessage','ListAgents','SendFile']:
        denied=await b.pre_tool({'session_id':b.sid,'tool_name':name,'tool_input':{}},name,{})
        assert denied['hookSpecificOutput']['permissionDecision']=='deny'
    assert 'WebSearch' not in exclusions(ph.settings)
    # Cross-session messaging stays off even with full write / exec.
    full=replace(ph.settings,allow_write=True,allow_exec=True)
    assert {'ListAgents','SendFile'} <= set(exclusions(full))
    assert 'SendMessage' not in exclusions(full)  # Each destination is checked in PreToolUse.
    assert 'Bash' not in exclusions(replace(ph.settings,allow_exec=True))
    result=await ph.call('claude/tools/list',{'threadId':tid})
    assert result['preset']=='claude_code' and result['observedTools'] is None


async def test_disabled_subagent_resume_is_hidden_and_denied(ph):
    ph.engine.settings = replace(ph.settings, subagent_resume=False)
    _, _, bridge = await begin(ph)
    options = ph.sdk.clients[0].options
    assert 'SendMessage' in options.disallowed_tools
    prompt = ph.engine.settings.preset_append('')
    assert 'SendMessage' not in prompt
    assert 'cannot be resumed after it restarts' in prompt
    decision = await bridge.pre_tool(
        {'session_id': bridge.sid, 'tool_name': 'SendMessage', 'tool_input': {}}, 'send-disabled', {})
    assert decision['hookSpecificOutput']['permissionDecisionReason'] == 'Tool is not enabled by this runtime configuration'
    legacy = await bridge.pre_tool(
        {'session_id': bridge.sid, 'tool_name': 'Agent', 'tool_input': {'resume': 'old-child'}}, 'agent-resume', {})
    assert legacy['hookSpecificOutput']['permissionDecisionReason'] == (
        'Agent cannot resume a subagent in this configuration. Start a new subagent.')


def test_preview_bounds_large_native_outputs_and_omits_binary():
    result=preview({'text':'x'*1000000,'image':{'data':'secret-base64'}})
    assert len(json.dumps(result))<17000
    assert 'secret-base64' not in json.dumps(result)


def test_subscription_registry_can_omit_duplicate_basic_tools(tmp_path):
    from cute_claude.config import Settings
    from cute_claude.tools import ToolRegistry
    settings=Settings(tmp_path,tmp_path/'state',backend='subscription',mock=False)
    assert not ToolRegistry(settings,include_builtins=False).tools
    assert 'read_file' in ToolRegistry(settings).tools

async def test_transcript_validation_failure_without_execution_hook(ph):
    tid,turn,b=await begin(ph)
    await b.native.message({'content':[{'type':'tool_use','id':'bad-call','name':'Bash','input':{'command':'invalid'}}]})
    await b.native.message({'content':[{'type':'tool_result','tool_use_id':'bad-call','is_error':True,'content':'Native validation rejected command'}]})
    item=ph.store.items(turn)[-1]
    assert item['type']=='commandExecution' and item['status']=='failed'
    assert item['command']=='invalid' and 'validation' in item['aggregatedOutput']
    await b.native.message({'content':[{'type':'tool_use','id':'bad-call','name':'Bash','input':{'command':'invalid'}}]})
    assert ph.store.items(turn)[-1]==item
    assert not b.native.calls

def ask_mode(ph, tid, mode='default'):
    # Set the thread's approval mode directly (configure() refuses while the turn runs).
    ph.server.store.db.execute('INSERT OR REPLACE INTO thread_tool_approvals(thread_id, mode) VALUES (?, ?)', (tid, mode))

async def test_native_bash_uses_existing_command_approval_ui(ph):
    ph.engine.settings=replace(ph.settings,allow_exec=True)
    tid,turn,b=await begin(ph)
    ask_mode(ph,tid)
    args={'command':'printf approval-test'}
    await b.pre_tool({'session_id':b.sid,'tool_name':'Bash','tool_input':args},'bash-approve',{})
    task=asyncio.create_task(b.native.approve('Bash',args,SimpleNamespace(tool_use_id='bash-approve')))
    try:
        async with asyncio.timeout(2):
            while not ph.server.approvals.pending:await asyncio.sleep(.001)
        req=next(x for x in ph.out if x.get('method')=='item/commandExecution/requestApproval')
        assert req['params']['command']=='printf approval-test'
        assert req['params']['kind']=='command' and 'acceptForSession' in req['params']['availableDecisions']
        await ph.server.handle(ph.peer,{'id':req['id'],'result':{'decision':'accept'}})
        assert (await task)['allow']
    finally:
        if not task.done():task.cancel();await asyncio.gather(task,return_exceptions=True)


@pytest.mark.parametrize(('name', 'command'), [('Bash', 'printf *'), ('PowerShell', 'Get-Location')])
async def test_shell_approval_hides_inexact_session_and_project_rules(ph, name, command):
    ph.engine.settings = replace(ph.settings, allow_exec=True)
    tid, _, bridge = await begin(ph)
    ask_mode(ph, tid)
    args = {'command': command}
    await bridge.pre_tool({'session_id': bridge.sid, 'tool_name': name, 'tool_input': args}, 'shell', {})
    task = asyncio.create_task(bridge.native.approve(name, args, SimpleNamespace(tool_use_id='shell')))
    try:
        async with asyncio.timeout(2):
            while not ph.server.approvals.pending:
                await asyncio.sleep(.001)
        request = next(message for message in ph.out if message.get('method') == 'item/commandExecution/requestApproval')
        assert request['params']['availableDecisions'] == ['accept', 'decline', 'cancel']
        await ph.server.handle(ph.peer, {'id': request['id'], 'result': {'decision': 'acceptForSession'}})
        assert await task == {'allow': True, 'session': False, 'interrupt': False}
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def approve_with_suggestions(ph, name, command, contents, decision):
    """Answer one shell approval through the SDK callback; returns (request params, SDK result)."""
    ph.engine.settings = replace(ph.settings, allow_exec=True)
    tid, _, bridge = await begin(ph)
    ask_mode(ph, tid)
    args = {'command': command}
    await bridge.pre_tool({'session_id': bridge.sid, 'tool_name': name, 'tool_input': args}, 'shell', {})
    context = SimpleNamespace(tool_use_id='shell', suggestions=[{
        'type': 'addRules', 'behavior': 'allow', 'destination': 'projectSettings',
        'rules': [{'toolName': name, **({'ruleContent': content} if content else {})} for content in contents],
    }])
    invoke = ph.sdk.clients[0].options.can_use_tool
    task = asyncio.create_task(invoke(name, args, context))
    try:
        async with asyncio.timeout(2):
            while not ph.server.approvals.pending:
                await asyncio.sleep(.001)
        request = next(message for message in ph.out if message.get('method') == 'item/commandExecution/requestApproval')
        await ph.server.handle(ph.peer, {'id': request['id'], 'result': {'decision': decision}})
        return request['params'], await task
    finally:
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def test_session_approval_keeps_the_exact_command_not_a_wider_suggestion(ph):
    command = 'git push origin topic'
    params, result = await approve_with_suggestions(ph, 'Bash', command, ['git push:*'], 'acceptForSession')
    assert 'acceptForSession' in params['availableDecisions']
    # The project option still offers (and shows) the runtime's own suggestion.
    assert params['claudePermissionRules'] == ['Bash(git push:*)']
    assert result.behavior == 'allow'
    [update] = result.updated_permissions
    assert update.destination == 'session'
    assert [(rule.tool_name, rule.rule_content) for rule in update.rules] == [('Bash', command)]


@pytest.mark.parametrize(('name', 'command', 'contents', 'offered'), [
    ('Bash', 'python -c "print(1)"', ['python:*'], ['Bash(python:*)']),
    ('PowerShell', 'Get-ChildItem *.txt', [None, '*', 'Get-ChildItem *.txt'], ['PowerShell(Get-ChildItem *.txt)']),
])
async def test_suggestion_without_an_exact_rule_offers_no_session_option(ph, name, command, contents, offered):
    # An unoffered session answer allows this call only and keeps no rule.
    params, result = await approve_with_suggestions(ph, name, command, contents, 'acceptForSession')
    assert 'acceptForSession' not in params['availableDecisions']
    assert params['claudePermissionRules'] == offered
    assert result.behavior == 'allow' and not result.updated_permissions


async def test_full_access_declines_claude_safety_checks_without_asking(ph):
    # Under bypassPermissions Claude Code still asks about e.g. `rm -rf $S/$v`; nobody is asked.
    ph.engine.settings=replace(ph.settings,allow_exec=True)
    tid,turn,b=await begin(ph)
    assert ph.server.approvals.effective_mode(tid)=='bypassPermissions'
    args={'command':'rm -rf $S/$v'}
    await b.pre_tool({'session_id':b.sid,'tool_name':'Bash','tool_input':args},'bash-rm',{})
    reason='Dangerous rm operation on possibly-empty variable path: $S/$v'
    decision=await b.native.approve('Bash',args,SimpleNamespace(tool_use_id='bash-rm',title=reason))
    assert decision['allow'] is False and decision['interrupt'] is False
    assert reason in decision['message'] and BYPASS_SAFETY_HINT in decision['message']
    assert not any(x.get('method')=='item/commandExecution/requestApproval' for x in ph.out)
    assert not ph.server.approvals.pending
    item=ph.store.items(turn)[-1]
    assert item['type']=='commandExecution' and item['status']!='completed'
    assert BYPASS_SAFETY_HINT in item['aggregatedOutput']
