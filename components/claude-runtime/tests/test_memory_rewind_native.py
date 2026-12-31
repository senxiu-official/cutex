"""Real pinned Claude CLI checkpoint against a loopback model and private memory files."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib
import hashlib
import json
import os
from pathlib import Path
import shlex
import sys
import threading

import pytest

from cute_claude.config import Settings
from cute_claude.memory_writes import CAPABILITY, REWIND_PARAM, RewindWindow
from cute_claude.subscription import OfficialSdkDriver
from cute_claude.subscription_auth import CONFLICTING_ENV
from test_checkpoint_recovery_native import tool_response
from test_retry_history_native import sse
from test_subscription import SubHarness

pytestmark = pytest.mark.skipif(not os.environ.get('CUTEX_TEST_CLAUDE_CLI'), reason='explicit private CLI required')


@pytest.mark.parametrize('mode', ['history_only', 'sdk_only', 'protected', 'later_before_sdk', 'later_after_sdk',
                                  'attribution', 'child_attribution', 'correction'])
async def test_real_checkpoint_rewind_touches_project_memory_before_history(tmp_path, monkeypatch, native_git_bash, mode):
    for name in CONFLICTING_ENV:
        monkeypatch.delenv(name, raising=False)
    for name in ('HOME', 'USERPROFILE', 'APPDATA', 'LOCALAPPDATA', 'TEMP', 'TMP', 'TMPDIR'):
        folder = tmp_path / name.lower()
        folder.mkdir(exist_ok=True)
        monkeypatch.setenv(name, str(folder))
    work = tmp_path / 'workspace'
    inside = work / 'memory' / 'inside.md'
    outside = tmp_path / 'project-state' / 'memory' / 'outside.md'
    selected = outside.with_name('selected.md')
    created = outside.with_name('created.md')
    shell_write = outside.with_name('shell.md')
    regular = work / 'code.txt'
    for path in (inside, outside, selected, shell_write, regular):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('before', encoding='utf-8')
    command = 'from pathlib import Path; Path(' + repr(shell_write.as_posix()) + ').write_text("after", encoding="utf-8")'
    tools = [('Edit', {'file_path': inside.as_posix(), 'old_string': 'before', 'new_string': 'after'}),
             ('Write', {'file_path': outside.as_posix(), 'content': 'after'}),
             ('Edit', {'file_path': selected.as_posix(), 'old_string': 'before', 'new_string': 'after'}),
             ('Write', {'file_path': created.as_posix(), 'content': 'after'}),
             ('Write', {'file_path': regular.as_posix(), 'content': 'after'}),
             ('Bash', {'command': shlex.quote(Path(sys.executable).as_posix()) + ' -c ' + shlex.quote(command),
                       'description': 'write synthetic memory in private fixture'})]
    requests = []

    class Model(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            raw = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            messages = self.path.split('?')[0].endswith('/messages')
            if messages:
                requests.append(json.loads(raw))
                sequence = len(requests)
                if mode == 'child_attribution' and sequence == 2:
                    data = tool_response([('Agent', {'description': 'write one private fixture topic',
                        'prompt': 'Run the private child writer fixture', 'subagent_type': 'general-purpose',
                        'run_in_background': False})], sequence)
                elif mode == 'child_attribution' and sequence == 3:
                    data = tool_response([('Write', {'file_path': outside.as_posix(), 'content': 'after'})], sequence)
                elif sequence == 2 and mode not in {'correction', 'child_attribution'}:
                    data = tool_response(tools, sequence)
                else:
                    data = sse(sequence)
            else:
                data = b'{"input_tokens":1}'
            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream' if messages else 'application/json')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Model)
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    sdk = importlib.import_module('claude_agent_sdk')
    real_client = sdk.ClaudeSDKClient

    def client(*, options):
        options.env.update({'ANTHROPIC_API_KEY': 'synthetic-fixture-key',
                            'ANTHROPIC_BASE_URL': f'http://127.0.0.1:{server.server_port}',
                            'CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC': '1',
                            'DISABLE_TELEMETRY': '1', 'DISABLE_ERROR_REPORTING': '1'})
        options.add_dirs = [str(outside.parent)]
        options.permission_mode = 'bypassPermissions'
        return real_client(options=options)

    monkeypatch.setattr(sdk, 'ClaudeSDKClient', client)
    driver = OfficialSdkDriver(Path(os.environ['CUTEX_TEST_CLAUDE_CLI']), tmp_path / 'native')
    harness = SubHarness(Settings(work, tmp_path / 'state', model='claude-sonnet-4-6', mock=False,
                                  backend='subscription', thinking='disabled', allow_exec=True,
                                  allow_write=True, file_checkpointing=True, external_owner_id='owner',
                                  external_runtime_generation=7), driver)
    paths = {'inside': inside, 'outside': outside, 'selected': selected, 'created': created,
             'bash': shell_write, 'ordinary': regular}

    def contents():
        return {key: path.read_text(encoding='utf-8') if path.exists() else None for key, path in paths.items()}

    try:
        host_requests = []
        parked = set()
        send = harness.peer.send

        async def host(frame):
            if frame.get('method', '').startswith('cutex/memory/write/'):
                host_requests.append(frame)
                result = {'tracked': True, 'writeId': 'fixture-' + frame['params']['callId']}
                path = Path(frame['params']['path'])
                if (mode == 'attribution' and frame['method'].endswith('/begin')
                        and path == outside and path not in parked):
                    parked.add(path)
                    assert path.read_bytes() == b'before'
                    result = {'tracked': False, 'reason': 'memory_rewind_busy', 'retryAfterMs': 250}
                await harness.server.handle(harness.peer, {'id': frame['id'],
                    'result': result})
            else:
                await send(frame)

        harness.peer.send = host
        capabilities = {'claudeExtensions': True, REWIND_PARAM: True}
        if mode in {'attribution', 'child_attribution'}:
            capabilities[CAPABILITY] = {'directory': str(outside.parent), 'pauseOnRewind': True}
        await harness.call('initialize', {'clientInfo': {'name': 'cutex'}, 'capabilities': capabilities})
        await harness.server.handle(harness.peer, {'method': 'initialized'})
        tid = await harness.thread()
        await harness.engine.start_runtime(tid)
        for prompt in ('Keep this first turn', 'Write the private fixture paths'):
            if mode == 'correction' and prompt.startswith('Write'):
                from cute_claude.external_input import semantic_digest
                from test_r8_services import binding, envelope
                note = envelope(tid, 'fixture-memory-correction', passive=True)
                correction = ('Project memory was corrected by the owner. Disregard earlier versions. '
                              'Read the current MEMORY.md and relevant topic files before relying on project memory.')
                note['message'].update(source={'kind': 'service', 'id': 'cutex-memory'},
                                       type='memory_index_changed', text=correction)
                note['semanticSha256'] = semantic_digest(note)
                request_count = len(requests)
                await harness.call('thread/externalInput/submit', note)
                await asyncio.sleep(.05)
                assert len(requests) == request_count
            turn = await harness.turn(tid, prompt)
            async with asyncio.timeout(75):
                while harness.engine.workers:
                    await asyncio.gather(*list(harness.engine.workers.values()))
            assert harness.store.turn(turn)['status'] == 'completed'
        if mode == 'correction':
            assert correction in json.dumps(requests[-1]['messages'])
            assert requests[-1]['system'] == requests[0]['system']
            stored = await harness.call('thread/externalInput/status', {**binding(tid),
                'messages': [{'messageId': note['message']['id'], 'semanticSha256': note['semanticSha256']}]})
            assert stored['statuses'][0]['deliveryState'] == 'context_persisted'
            print(json.dumps({'mode': mode, 'receipt': 'context_persisted', 'systemPromptUnchanged': True}))
            return
        if mode == 'child_attribution':
            assert contents()['outside'] == 'after'
            issued = [f['params'] for f in host_requests if f['method'] == 'cutex/memory/write/begin']
            finished = [f['params'] for f in host_requests if f['method'] == 'cutex/memory/write/finish']
            assert len(issued) == len(finished) == 1
            assert issued[0]['subagentId'] and issued[0]['threadId'] == tid and issued[0]['turnId'] == turn
            assert finished[0]['outcome'] == 'unknown' and finished[0]['callId'] == issued[0]['callId']
            print(json.dumps({'mode': mode, 'rootTurn': True, 'subagentId': issued[0]['subagentId'],
                              'outcome': finished[0]['outcome']}))
            return
        assert contents() == dict.fromkeys(paths, 'after'), (contents(), requests, harness.store.items(turn))
        if mode == 'attribution':
            finished = {Path(f['params']['path']).name: f['params'] for f in host_requests
                        if f['method'] == 'cutex/memory/write/finish'}
            assert {name: params['outcome'] for name, params in finished.items()} == {
                'outside.md': 'verified', 'selected.md': 'verified', 'created.md': 'verified', 'shell.md': 'unknown'}
            assert all(params['threadId'] == tid and params['turnId'] == turn for params in finished.values())
            assert finished['created.md']['beforeSha256'] is None
            assert finished['selected.md']['beforeSha256'] == hashlib.sha256(b'before').hexdigest()
            assert finished['selected.md']['afterSha256'] == hashlib.sha256(b'after').hexdigest()
            assert parked == {outside}
            print(json.dumps({'mode': mode, 'pausedBeforeWrite': True,
                              'outcomes': {name: params['outcome'] for name, params in finished.items()}}))
            return

        snapshot = {key: path.read_bytes() for key, path in paths.items() if path.parent == outside.parent}
        observed = []
        control = harness.engine.runtime_control

        async def measure(*args, **kwargs):
            if mode == 'later_before_sdk':
                outside.write_bytes(b'another member before SDK')
            result = await control(*args, **kwargs)
            observed.append((contents(), [value['id'] for value in harness.server.r8.sessions.visible_turns(tid)]))
            return result

        monkeypatch.setattr(harness.engine, 'runtime_control', measure)
        mode_after = RewindWindow.after

        def capture(window):
            result = mode_after(window)
            if mode == 'later_after_sdk':
                outside.write_bytes(b'another member after SDK')
            return result

        monkeypatch.setattr(RewindWindow, 'after', capture)
        rewind = mode != 'history_only'
        params = {'threadId': tid, 'beforeTurnId': turn, 'rewindFiles': rewind}
        if rewind:
            preview = await harness.call('claude/thread/memoryRewindPreview',
                {'threadId': tid, 'beforeTurnId': turn, 'directory': str(outside.parent)})
            assert preview['status'] == 'overlap' and {'outside.md', 'created.md'} <= set(preview['paths'])
            params[REWIND_PARAM] = None if mode == 'sdk_only' else {
                'directory': str(outside.parent), 'protection': 'snapshot', 'actionId': 'fixture-window'}
        if mode == 'later_before_sdk':
            receipt = await harness.call('claude/thread/revert', params)
            assert receipt['filesRewound'] and outside.read_bytes() == b'before'
            print(json.dumps({'mode': mode, 'native_receipt': receipt['filesRewound'], 'after_history': contents()}))
            return
        receipt = await harness.call('claude/thread/revert', params)
        print(json.dumps({'mode': mode, 'rewindFiles': rewind, 'just_after_sdk': observed, 'after_history': contents(),
                          'filesRewound': receipt['filesRewound'], 'historyCommitted': receipt['historyCommitted']}))
        assert receipt['historyCommitted'] and receipt['filesRewound'] is rewind
        if rewind:
            assert observed and turn in observed[0][1]
            assert observed[0][0] == {'inside': 'before', 'outside': 'before', 'selected': 'before',
                                      'created': None, 'bash': 'after', 'ordinary': 'before'}
            if mode in {'protected', 'later_after_sdk'}:
                # Simulated host restoration: only overwrite SDK output that
                # still matches the post-SDK capture. Leave selected.md for
                # the independent version-store restore below.
                after = receipt['memoryRewindAfter']
                assert after['complete'] and after['actionId'] == 'fixture-window'
                conflicts = []
                for key in snapshot.keys() - {'selected'}:
                    path = paths[key]
                    current = path.read_bytes() if path.exists() else None
                    current_hash = None if current is None else hashlib.sha256(current).hexdigest()
                    if current_hash == after['files'].get(path.name):
                        path.write_bytes(snapshot[key])
                    else:
                        conflicts.append(key)
                selected.write_bytes(b'before')  # selected owner's version-store image
                expected_outside = 'another member after SDK' if mode == 'later_after_sdk' else 'after'
                assert conflicts == (['outside'] if mode == 'later_after_sdk' else [])
                assert contents() == {'inside': 'before', 'outside': expected_outside, 'selected': 'before',
                                      'created': 'after', 'bash': 'after', 'ordinary': 'before'}
                print(json.dumps({'mode': mode, 'after_host': contents(), 'conflicts': conflicts}))
            else:
                assert contents() == observed[0][0]
        else:
            assert not observed and contents() == dict.fromkeys(paths, 'after')
    finally:
        await harness.close()
        server.shutdown()
        server.server_close()
        server_thread.join(timeout=5)
