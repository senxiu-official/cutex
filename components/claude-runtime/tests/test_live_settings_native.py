"""Opt-in native check for the model and effort boundaries on a running child.

Set CUTEX_TEST_CLAUDE_CLI to an explicitly selected Claude executable. A fake loopback Anthropic endpoint
answers the turn's first request with one Bash `sleep` tool call and records every request; only a synthetic
key is used, no real credential, login or network.
"""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import threading

import pytest

from cute_claude.config import Settings
from cute_claude.live_settings import DEFER_COUPLED_SWITCH
from cute_claude.subscription import OfficialSdkDriver
from cute_claude.subscription_auth import ApiAccount, CONFLICTING_ENV
from test_api_key_tool_env import message
from test_subscription import SubHarness

FAKE_KEY = 'sk-ant-fixture-0000-do-not-use-live-settings-probe'


@pytest.mark.skipif(not os.environ.get('CUTEX_TEST_CLAUDE_CLI'), reason='private native CLI not explicitly selected')
@pytest.mark.parametrize('coupled', [True, False], ids=['coupled', 'model-only'])
async def test_mid_turn_model_and_effort_switch_preserves_the_turn_and_resume(tmp_path, monkeypatch, native_git_bash, coupled):
    requests, tool_started = [], threading.Event()
    first_input = 'r56-first-user-fixture'

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass

        def do_POST(self):
            raw = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            if self.path.split('?')[0].endswith('/messages/count_tokens'):
                return self.reply(json.dumps({'input_tokens': 1}).encode(), 'application/json')
            body = json.loads(raw or b'{}')
            if not body.get('stream'):
                # Claude Code's `set_model` validates the model with one small non-streaming request.
                return self.reply(json.dumps({'id': 'msg_check', 'type': 'message', 'role': 'assistant', 'model': body.get('model'),
                    'content': [{'type': 'text', 'text': 'ok'}], 'stop_reason': 'end_turn', 'stop_sequence': None,
                    'usage': {'input_tokens': 1, 'output_tokens': 1}}).encode(), 'application/json')
            user = next((m for m in reversed(body.get('messages') or []) if m.get('role') == 'user'), {})
            content = user.get('content') if isinstance(user.get('content'), list) else []
            result = any(isinstance(c, dict) and c.get('type') == 'tool_result' for c in content)
            requests.append({'model': body.get('model'), 'effort': (body.get('output_config') or {}).get('effort'),
                             'after_tool': result, 'first_input_count': sum(
                                 first_input in json.dumps(m.get('content')) for m in body.get('messages', [])
                                 if m.get('role') == 'user')})
            if not result and not tool_started.is_set():
                tool_started.set()
                out = message([{'type': 'tool_use', 'id': 'toolu_fixture_sleep', 'name': 'Bash',
                                'input': {'command': 'sleep 4', 'description': 'wait'}}], 'tool_use')
            else:
                out = message([{'type': 'text', 'text': 'done'}], 'end_turn')
            self.reply(out, 'text/event-stream')

        def reply(self, raw, ctype):
            self.send_response(200)
            self.send_header('Content-Type', ctype)
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    serving = threading.Thread(target=server.serve_forever, daemon=True)
    serving.start()
    private_home = tmp_path / 'home'
    private_home.mkdir()
    monkeypatch.setenv('HOME', str(private_home))
    monkeypatch.setenv('USERPROFILE', str(private_home))
    for name in CONFLICTING_ENV + ('CLAUDE_CODE_EFFORT_LEVEL', 'CLAUDE_CODE_DISABLE_EXPERIMENTAL_BETAS'):
        monkeypatch.delenv(name, raising=False)
    key_file = tmp_path / 'keys' / 'ca-loopback.json'
    key_file.parent.mkdir()
    key_file.write_text(json.dumps({'apiKey': FAKE_KEY}), encoding='utf-8')
    account = ApiAccount('ca-loopback', 'ANTHROPIC_API_KEY', f'http://127.0.0.1:{server.server_port}', {
        'CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC': '1', 'DISABLE_TELEMETRY': '1', 'DISABLE_ERROR_REPORTING': '1',
    }, FAKE_KEY, key_file)
    workspace = tmp_path / 'workspace'
    workspace.mkdir()
    cli = Path(os.environ['CUTEX_TEST_CLAUDE_CLI']).resolve()
    driver = OfficialSdkDriver(cli, private_home / 'claude', api_account=account)
    h = SubHarness(Settings(workspace, tmp_path / 'state', model='claude-opus-5-5', effort='high', mock=False,
                            backend='subscription', allow_exec=True, allow_write=True), driver)
    try:
        await h.init()
        tid = await h.thread()
        turn = await h.turn(tid, 'Run the fixture tool. ' + first_input)
        assert await asyncio.to_thread(tool_started.wait, 60), 'the first step asked for the tool'
        owner = h.engine.driver.owners[tid]
        generation = owner.native_connection_generation
        native_id, pid = owner.session_id, owner.process.pid
        await asyncio.sleep(0.5)  # the tool is running now
        version = await h.server.model_catalog.probe.read(cli)
        assert version, 'could not determine the selected CLI version'
        defer = coupled and version in DEFER_COUPLED_SWITCH
        target_effort = 'low' if coupled else 'high'
        settings = {'threadId': tid, 'model': 'claude-sonnet-5-5'}
        if coupled:
            settings['effort'] = target_effort
        update = await h.call('thread/settings/update', settings)
        assert update == ({'appliesOn': 'nextTurn'} if defer else {})
        async with asyncio.timeout(120):
            while h.engine.workers:
                await asyncio.gather(*list(h.engine.workers.values()))
        result = h.store.turn(turn)
        assert result['status'] == 'completed', result.get('error')
        assert owner.native_connection_generation == generation, 'no new Claude Code child'
        first, after = requests[0], next(r for r in requests if r['after_tool'])
        assert (first['model'], first['effort']) == ('claude-opus-5-5', 'high')
        next_turn = await h.turn(tid, 'Run one new turn after the effort update.')
        await h.drain()
        assert owner.native_connection_generation == generation
        assert (owner.session_id, owner.process.pid) == (native_id, pid)
        assert h.store.turn(next_turn)['status'] == 'completed'
        assert len(requests) == 3 and (requests[-1]['model'], requests[-1]['effort']) == (
            'claude-sonnet-5-5', target_effort), requests
        expected_after = ('claude-opus-5-5', 'high') if defer else ('claude-sonnet-5-5', target_effort)
        assert (after['model'], after['effort']) == expected_after, requests
        assert h.store.db.execute('SELECT COUNT(*) FROM turns WHERE thread_id=?', (tid,)).fetchone()[0] == 2

        await h.call('claude/runtime/close', {'threadId': tid})
        await h.call('claude/runtime/start', {'threadId': tid})
        assert h.engine.driver.owners[tid].session_id == native_id
        resumed = await h.turn(tid, 'Run one turn after reopening the native session.')
        await h.drain()
        assert h.store.turn(resumed)['status'] == 'completed'
        assert len(requests) == 4 and (requests[-1]['model'], requests[-1]['effort'],
                                      requests[-1]['first_input_count']) == ('claude-sonnet-5-5', target_effort, 1), requests
        assert h.store.db.execute('SELECT COUNT(*) FROM turns WHERE thread_id=?', (tid,)).fetchone()[0] == 3
    finally:
        await h.close()
        server.shutdown()
        server.server_close()
        serving.join()
