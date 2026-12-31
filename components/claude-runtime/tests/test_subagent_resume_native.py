"""Exercise session isolation and continuation with the pinned CLI and a loopback model."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import groupby
import json
import os
from pathlib import Path
import shutil
import threading

import pytest

from cute_claude.config import Settings
from cute_claude.subscription import OfficialSdkDriver, RESUME_DENIED, SdkToolBridge
from cute_claude.subscription_auth import ApiAccount, CONFLICTING_ENV
from test_checkpoint_recovery_native import tool_response
from test_retry_history_native import sse
from test_subscription import SubHarness


@pytest.mark.skipif(not os.environ.get('CUTEX_TEST_CLAUDE_CLI'), reason='explicit private CLI required')
@pytest.mark.parametrize('background', [False, True], ids=['foreground', 'background'])
async def test_resume_direct_child_and_reject_peer_targets(tmp_path, monkeypatch, native_git_bash, background):
    for name in CONFLICTING_ENV:
        monkeypatch.delenv(name, raising=False)
    for name in ('HOME', 'USERPROFILE', 'APPDATA', 'LOCALAPPDATA', 'TEMP', 'TMP', 'TMPDIR'):
        folder = tmp_path / name.lower()
        folder.mkdir()
        monkeypatch.setenv(name, str(folder))
    monkeypatch.setenv('ENABLE_TOOL_SEARCH', 'false')
    work = tmp_path / 'workspace'
    work.mkdir()
    note_file = work / 'fixture.txt'
    note_file.write_text('PRIVATE_FIXTURE_READ')
    directives, child_requests, send_decisions, read_decisions, catalogs = {}, [], [], [], []
    request_count = 0

    original = SdkToolBridge.pre_tool

    async def observe(bridge, data, call_id, context):
        decision = await original(bridge, data, call_id, context)
        if data.get('tool_name') == 'SendMessage':
            send_decisions.append((bridge.tid, data['tool_input']['to'], decision))
        if data.get('tool_name') == 'Read' and data.get('agent_id'):
            read_decisions.append((data['agent_id'], decision))
        return decision

    monkeypatch.setattr(SdkToolBridge, 'pre_tool', observe)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            nonlocal request_count
            payload = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            if self.path.split('?')[0].endswith('/messages'):
                request_count += 1
                number = request_count
                last = json.dumps(payload['messages'][-1])
                child = 'cc_is_subagent=true' in json.dumps(payload.get('system', []))
                if child:
                    child_requests.append(last)
                    tools = [('Read', {'file_path': str(note_file)})] if 'PRIVATE_CONTINUATION' in last else []
                else:
                    catalogs.append({tool.get('name') for tool in payload.get('tools', [])})
                    marker = next((m for m in directives if m in last), None)
                    tools = directives.pop(marker, [])
                data = tool_response(tools, number) if tools else sse(number, 'FIXTURE_DONE')
                media = 'text/event-stream'
            else:
                data, media = b'{"input_tokens":1}', 'application/json'
            self.send_response(200)
            self.send_header('Content-Type', media)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    serving = threading.Thread(target=server.serve_forever, daemon=True)
    serving.start()
    key = 'local-fixture-not-real'
    key_file = tmp_path / 'fake-key.json'
    key_file.write_text(json.dumps({'apiKey': key}))
    account = ApiAccount('fixture', 'ANTHROPIC_API_KEY', f'http://127.0.0.1:{server.server_port}',
                         {'CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC': '1'}, key, key_file)
    cli = Path(os.environ['CUTEX_TEST_CLAUDE_CLI'])
    state = {}

    async def open_harness(name, account_dir='account'):
        settings = Settings(work, tmp_path / name, model='claude-sonnet-4-6', backend='subscription',
                            mock=False, thinking='disabled')
        harness = SubHarness(settings, OfficialSdkDriver(cli, tmp_path / account_dir, api_account=account))
        state[name] = harness
        await harness.init()
        return harness

    async def send(harness, tid, label, tools):
        directives[label] = tools
        turn = await harness.turn(tid, label)
        async with asyncio.timeout(45):
            while harness.engine.workers:
                await asyncio.sleep(.02)
        assert harness.store.turn(turn)['status'] == 'completed'
        return turn

    def child_row(harness):
        return harness.store.db.execute('SELECT * FROM subagent_runs').fetchone()

    def message(target, text):
        return 'SendMessage', {'to': target, 'message': text, 'summary': 'Continue the private fixture'}

    async def resume(harness, tid, target, label):
        event_index = len(harness.out)
        turn = await send(harness, tid, label, [message(
            target, f'PRIVATE_CONTINUATION {label}. Continue the synthetic child and read its private fixture file.')])
        async with asyncio.timeout(10):
            while not any(e.get('method') == 'claude/task/updated' and
                          e['params']['task'].get('notifyParent', {}).get('originTurnId') == turn for e in harness.out):
                await asyncio.sleep(.02)
        tasks = [e['params']['task'] for e in harness.out[event_index:]
                 if e.get('method') == 'claude/task/updated' and e['params']['task']['taskId'] == target]
        statuses = [status for status, _ in groupby(task['status'] for task in tasks)]
        assert statuses == ['running', 'completed']
        resume_calls = {task['toolUseId'] for task in tasks}
        assert len(resume_calls) == 1 and child_row(harness)['call_id'] not in resume_calls
        events = harness.store.events(tid, 0, 10000)
        ref = f"claude:{child_row(harness)['session_id']}:task:{target}"
        activities = [e['params']['item']['kind'] for e in events
                      if e['method'] == 'item/completed' and e['params']['turnId'] == turn
                      and e['params']['item']['type'] == 'subAgentActivity'
                      and e['params']['item']['agentThreadId'] == ref]
        assert activities == ['started', 'completed']
        notices = [e['params']['task']['notifyParent'] for e in events if e['method'] == 'claude/task/updated'
                   and e['params']['task'].get('notifyParent')]
        matching = [notice for notice in notices if notice['originTurnId'] == turn]
        assert len(matching) == 1
        assert matching[0]['taskId'] == target and matching[0]['status'] == 'completed'
        assert matching[0]['summary'] == 'FIXTURE_DONE'
        usage = json.loads(harness.store.db.execute('SELECT usage FROM turns WHERE id=?', (turn,)).fetchone()[0])
        entries = [r for r in usage['modelRequests'] if r['kind'] == 'background-task']
        assert len(entries) == 1 and entries[0]['resumeId'] == matching[0]['noticeId']
        assert entries[0]['usage']['input_tokens'] == 20  # only Read plus this phase's reply
        assert entries[0]['usage']['output_tokens'] == 9
        return matching[0]['noticeId']

    try:
        a, b = await open_harness('state-a'), await open_harness('state-b')
        ta, tb = await a.thread(), await b.thread()
        for harness, tid, label in ((a, ta, 'FIXTURE_CREATE_A'), (b, tb, 'FIXTURE_CREATE_B')):
            await send(harness, tid, label, [('Agent', {'description': 'Private fixture child',
                       'prompt': f'Finish {label}.', 'subagent_type': 'general-purpose', 'run_in_background': background})])
            if background:
                async with asyncio.timeout(10):
                    while not any(e.get('method') == 'claude/task/updated'
                                  and e['params']['task'].get('notifyParent', {}).get('status') == 'completed'
                                  for e in harness.out):
                        await asyncio.sleep(.02)
        aa, ab = child_row(a)['task_id'], child_row(b)['task_id']
        assert aa != ab and len(child_requests) == 2
        for harness, tid, target, peer, label in ((a, ta, ab, child_row(b)['session_id'], 'FIXTURE_CROSS_A'),
                                                 (b, tb, aa, child_row(a)['session_id'], 'FIXTURE_CROSS_B')):
            await send(harness, tid, label, [message(address, 'This message must stay local')
                                             for address in (target, peer)])
            decisions = {address: d for caller, address, d in send_decisions if caller == tid}
            assert decisions[target]['hookSpecificOutput']['permissionDecisionReason'] == RESUME_DENIED
            if peer in decisions:  # The CLI can itself reject a session address before the hook.
                assert decisions[peer]['hookSpecificOutput']['permissionDecisionReason'] == RESUME_DENIED
        assert len(child_requests) == 2
        assert any('SendMessage' in catalog for catalog in catalogs)
        assert all(catalog.isdisjoint({'ListAgents', 'SendFile'}) for catalog in catalogs)
        warm = await resume(a, ta, aa, 'FIXTURE_WARM')
        await state.pop('state-a').close()
        a = await open_harness('state-a')
        await a.call('thread/resume', {'threadId': ta})
        cold = await resume(a, ta, aa, 'FIXTURE_COLD')
        assert warm != cold
        assert read_decisions == [(aa, {}), (aa, {})]
        assert len(child_requests) == 6
        assert sum('PRIVATE_FIXTURE_READ' in request for request in child_requests) == 2

        await send(a, ta, 'FIXTURE_CREATE_TASK', [('TaskCreate', {
            'subject': 'Keep this native task', 'description': 'Private account transfer test',
            'activeForm': 'Keeping the native task',
        })])

        # Carry the selected native files across account homes. The Cutex
        # projection stays in state-a and the real CLI looks up the same UUID.
        sid = child_row(a)['session_id']
        source_dir = tmp_path / 'account'
        target_dir = tmp_path / 'other-account'

        def transfer_files(source, target):
            transcript, = (source / 'projects').glob(f'*/{sid}.jsonl')
            destination = target / transcript.relative_to(source)
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(transcript, destination)
            shutil.copytree(transcript.with_suffix(''), destination.with_suffix(''), dirs_exist_ok=True)
            tasks = source / 'tasks' / sid
            assert tasks.is_dir()
            shutil.copytree(tasks, target / 'tasks' / sid, dirs_exist_ok=True, ignore=shutil.ignore_patterns('.lock'))

        async def reopen_account(source, target):
            await state.pop('state-a').close()
            transfer_files(source, target)
            harness = await open_harness('state-a', target.name)
            started = await harness.call('claude/runtime/start', {'threadId': ta})
            assert started['sessionId'] == sid
            rebound = await harness.call('claude/accountSwitch/rebind', {
                'threadId': ta, 'nativeSessionId': sid, 'runtimeId': harness.server.runtime_id,
                'sourceConfigDir': str(source),
            })
            assert rebound['updated'] == 1
            return harness

        a = await reopen_account(source_dir, target_dir)
        across = await resume(a, ta, aa, 'FIXTURE_OTHER_ACCOUNT')
        await send(a, ta, 'FIXTURE_LIST_MOVED_TASKS', [('TaskList', {})])
        task_plan = a.store.db.execute('SELECT state FROM thread_plan_state WHERE thread_id=?', (ta,)).fetchone()
        assert [task['subject'] for task in json.loads(task_plan[0])['tasks']] == ['Keep this native task']
        a = await reopen_account(target_dir, source_dir)
        back = await resume(a, ta, aa, 'FIXTURE_RETURNED_ACCOUNT')
        assert len({warm, cold, across, back}) == 4
    finally:
        await asyncio.gather(*(harness.close() for harness in state.values()))
        server.shutdown()
        server.server_close()
        serving.join()
