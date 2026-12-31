"""Owner's one-use approval round trip with the pinned CLI and a loopback model."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import threading

import pytest

from cute_claude.config import Settings
from cute_claude.subscription import OfficialSdkDriver
from cute_claude.subscription_auth import ApiAccount, CONFLICTING_ENV
from test_api_key_tool_env import message
from test_subscription import SubHarness


class FixtureAccount(ApiAccount):
    def cli_settings(self, python=None):
        return {**super().cli_settings(python), 'permissions': {'ask': ['Bash(printf cutex-fixture)']}}


@pytest.mark.skipif(not os.environ.get('CUTEX_TEST_CLAUDE_CLI'), reason='private native CLI not explicitly selected')
async def test_owner_grant_retries_a_benign_shell_call_in_the_hook_directory(tmp_path, monkeypatch, native_git_bash):
    results = []
    requested = set()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers.get('Content-Length', 0))) or b'{}')
            if self.path.split('?')[0].endswith('/messages/count_tokens'):
                return self.reply(b'{"input_tokens":1}', 'application/json')
            user = next((entry for entry in reversed(body.get('messages') or []) if entry.get('role') == 'user'), {})
            content = user.get('content')
            if isinstance(content, list):
                results.extend(block for block in content if block.get('type') == 'tool_result')
            prompt = json.dumps(content)
            marker = next((label for label in ('fixture-first', 'fixture-retry') if label in prompt), None)
            if marker and marker not in requested:
                requested.add(marker)
                raw = message([{'type': 'tool_use', 'id': f'toolu_{marker.replace("-", "_")}', 'name': 'Bash',
                                'input': {'command': 'printf cutex-fixture', 'description': 'Print fixture'}}], 'tool_use')
            else:
                raw = message([{'type': 'text', 'text': 'done'}], 'end_turn')
            self.reply(raw, 'text/event-stream')

        def reply(self, raw, kind):
            self.send_response(200)
            self.send_header('Content-Type', kind)
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    serving = threading.Thread(target=server.serve_forever, daemon=True)
    serving.start()
    home, workspace = tmp_path / 'home', tmp_path / 'workspace'
    home.mkdir()
    workspace.mkdir()
    for name in CONFLICTING_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv('HOME', str(home))
    monkeypatch.setenv('USERPROFILE', str(home))
    key = 'sk-ant-cutex-local-fixture-only'
    key_file = home / 'fixture-key.json'
    key_file.write_text(json.dumps({'apiKey': key}), encoding='utf-8')
    account = FixtureAccount('ca-loopback', 'ANTHROPIC_API_KEY', f'http://127.0.0.1:{server.server_port}',
                             {'CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC': '1', 'DISABLE_TELEMETRY': '1'}, key, key_file)
    driver = OfficialSdkDriver(Path(os.environ['CUTEX_TEST_CLAUDE_CLI']).resolve(), home / 'claude', api_account=account)
    harness = SubHarness(Settings(workspace, tmp_path / 'state', model='claude-opus-5-5', mock=False,
                                  backend='subscription', allow_exec=True, allow_write=True), driver)

    async def turn(thread, prompt):
        turn_id = await harness.turn(thread, prompt)
        async with asyncio.timeout(60):
            while harness.engine.workers:
                await asyncio.gather(*list(harness.engine.workers.values()))
        record = harness.store.turn(turn_id)
        assert record['status'] == 'completed', record.get('error')

    try:
        await harness.init()
        harness.peer.interactive = True
        tid = await harness.thread()
        assert harness.server.approvals.effective_mode(tid) == 'bypassPermissions'
        await turn(tid, 'fixture-first')
        response = await harness.call('thread/safetyCheck/list', {'threadId': tid, 'state': 'blocked'})
        [block] = response['data']
        assert Path(block['hookCwd']).resolve() == workspace.resolve()
        await harness.call('thread/safetyCheck/grant', {'threadId': tid, 'blockId': block['blockId'],
                                                       'decidedBy': {'kind': 'owner'}})
        await turn(tid, 'fixture-retry')
        response = await harness.call('thread/safetyCheck/list', {'threadId': tid, 'state': 'used'})
        assert [entry['blockId'] for entry in response['data']] == [block['blockId']]
        assert any(result.get('is_error') for result in results)
        assert any(not result.get('is_error') and 'cutex-fixture' in json.dumps(result.get('content')) for result in results)
    finally:
        await harness.close()
        await asyncio.to_thread(server.shutdown)
        server.server_close()
