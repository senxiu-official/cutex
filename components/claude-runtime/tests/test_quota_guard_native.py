"""Quota guard keepalive with the real pinned CLI against a loopback fake API (cutex review
2026-12-29, P2-5). No credentials and no model calls: synthetic child credentials, the SDK
child env points at the fake API only.

The main agent's tool call is held at the tool gate (a guard pause); `thread/cacheKeepalive`
then sends Claude Code's side question. The test checks that it reaches the API as one request
on the main conversation's prefix (same model, system and tools, same first messages; the
question appended), that the held call stays held, and that the tool runs after the release.
"""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib
import json
import os
from pathlib import Path
import threading

import pytest

from cute_claude.cache_keepalive import QUESTION
from cute_claude.config import Settings
from cute_claude.subscription import OfficialSdkDriver
from cute_claude.subscription_auth import CONFLICTING_ENV
from test_subscription import SubHarness
from fake_sdk import materialize


pytestmark = pytest.mark.skipif(not os.environ.get('CUTEX_TEST_CLAUDE_CLI'), reason='explicit private native CLI required')

MODEL = 'claude-sonnet-4-6'


def sse(number, block, delta, stop, usage):
    events = [
        ('message_start', {'type': 'message_start', 'message': {'id': f'msg_{number}', 'type': 'message',
            'role': 'assistant', 'model': MODEL, 'content': [], 'stop_reason': None,
            'stop_sequence': None, 'usage': usage}}),
        ('content_block_start', {'type': 'content_block_start', 'index': 0, 'content_block': block}),
        ('content_block_delta', {'type': 'content_block_delta', 'index': 0, 'delta': delta}),
        ('content_block_stop', {'type': 'content_block_stop', 'index': 0}),
        ('message_delta', {'type': 'message_delta', 'delta': {'stop_reason': stop, 'stop_sequence': None},
                           'usage': {'output_tokens': 2}}),
        ('message_stop', {'type': 'message_stop'})]
    return ''.join(f'event: {name}\ndata: {json.dumps(data)}\n\n' for name, data in events).encode()


def text_of(message):
    content = message.get('content')
    if isinstance(content, str):
        return content
    return ''.join(part.get('text', '') for part in content or [] if isinstance(part, dict))


async def test_keepalive_reaches_the_api_while_a_tool_call_is_held(tmp_path, monkeypatch):
    for name in CONFLICTING_ENV:
        monkeypatch.delenv(name, raising=False)
    for name in ('HOME', 'USERPROFILE', 'APPDATA', 'LOCALAPPDATA'):
        path = tmp_path / name.lower()
        path.mkdir()
        monkeypatch.setenv(name, str(path))
    workspace = tmp_path / 'workspace'
    workspace.mkdir()
    readable = workspace / 'fixture.txt'
    readable.write_text('read this fixture only', encoding='utf-8')
    requests, tool_calls = [], []
    paused = threading.Event()  # the first model reply waits for the guard pause
    usage = {'input_tokens': 10, 'output_tokens': 0, 'cache_read_input_tokens': 20_000,
             'cache_creation_input_tokens': 500,
             'cache_creation': {'ephemeral_5m_input_tokens': 0, 'ephemeral_1h_input_tokens': 500}}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            if not self.path.split('?')[0].endswith('/messages'):
                raw = json.dumps({'input_tokens': 1}).encode()
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            request = json.loads(body)
            requests.append(request)
            messages = request.get('messages') or []
            side = bool(messages) and QUESTION in text_of(messages[-1])
            first = not side and not any(
                isinstance(part, dict) and part.get('type') == 'tool_result'
                for message in messages for part in (message.get('content') if isinstance(message.get('content'), list) else []))
            if first:
                paused.wait(60)
                raw = sse(len(requests), {'type': 'tool_use', 'id': 'tool_held', 'name': 'Read', 'input': {}},
                          {'type': 'input_json_delta', 'partial_json': json.dumps({'file_path': str(readable)})},
                          'tool_use', usage)
            else:
                raw = sse(len(requests), {'type': 'text', 'text': ''},
                          {'type': 'text_delta', 'text': 'OK' if side else 'fixture complete'}, 'end_turn',
                          {'input_tokens': 12, 'output_tokens': 0, 'cache_read_input_tokens': 20_500})
            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    sdk = importlib.import_module('claude_agent_sdk')
    native_client = sdk.ClaudeSDKClient

    def client_for_fixture(*, options):
        options.env.update({'ANTHROPIC_API_KEY': 'synthetic-fixture-key',
                            'ANTHROPIC_BASE_URL': f'http://127.0.0.1:{server.server_port}',
                            'CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC': '1', 'DISABLE_TELEMETRY': '1',
                            'DISABLE_ERROR_REPORTING': '1'})
        for matcher in options.hooks.get('PreToolUse', []):
            original = matcher.hooks[0]

            async def pre_tool(data, tool_use_id, context, original=original):
                tool_calls.append(data.get('tool_name'))
                return await original(data, tool_use_id, context)

            matcher.hooks[0] = pre_tool
        client = native_client(options=options)
        original_query = client.query

        async def query(prompt, *args, **kwargs):
            _, replay = await materialize(prompt)
            return await original_query(replay, *args, **kwargs)

        client.query = query
        return client

    monkeypatch.setattr(sdk, 'ClaudeSDKClient', client_for_fixture)
    driver = OfficialSdkDriver(Path(os.environ['CUTEX_TEST_CLAUDE_CLI']), tmp_path / 'native-config')
    h = SubHarness(Settings(workspace, tmp_path / 'state', model=MODEL, mock=False,
                            backend='subscription', thinking='disabled'), driver)
    try:
        await h.init()
        tid = await h.thread()
        turn = await h.turn(tid, 'Use the fixture Read tool.')
        # The guard pauses mid-turn (a closed gate also holds queued turns): the main agent's
        # next tool call waits at the gate.
        async with asyncio.timeout(60):
            while not requests:
                await asyncio.sleep(0.05)
        await h.call('claude/toolGate/set', {'threadId': tid, 'held': True, 'stopSubagents': True})
        paused.set()
        for _ in range(1800):
            if h.engine.tool_gate.waiting.get(tid) or not h.engine.workers:
                break
            await asyncio.sleep(0.05)
        assert h.engine.tool_gate.waiting.get(tid), {'turn': h.store.turn(turn), 'requests': len(requests), 'tools': tool_calls}
        assert tool_calls == ['Read'] and len(requests) == 1, requests
        main = requests[0]
        result = await h.call('thread/cacheKeepalive', {'threadId': tid, 'minIdleSeconds': 0})
        evidence = {'result': result, 'requests': len(requests),
                    'sideMessages': len(requests[-1].get('messages') or []), 'mainMessages': len(main.get('messages') or [])}
        print(json.dumps(evidence))
        assert result['sent'] is True and result['requested'] is True and result['reason'] is None, evidence
        assert result['estimatedCacheReadTokens'] == 20_510 and result['cacheTtlSeconds'] == 3600, evidence
        assert len(requests) == 2, evidence
        side = requests[1]
        # One request on the main prefix, the question appended.
        assert side['model'] == main['model']
        assert side.get('system') == main.get('system')
        assert side.get('tools') == main.get('tools')
        assert side['messages'][:len(main['messages'])] == main['messages'] or \
            text_of(side['messages'][0]) == text_of(main['messages'][0]), evidence
        assert QUESTION in text_of(side['messages'][-1])
        assert 'cache_control' in json.dumps(side), 'the side question reads the prompt cache'
        # The held call stays held in the same turn; no turn or tool ran.
        await asyncio.sleep(0.2)
        assert h.engine.tool_gate.waiting.get(tid) and tool_calls == ['Read'] and len(requests) == 2
        assert h.store.turn(turn)['status'] == 'inProgress'
        # The guard resumes: the tool runs and the turn completes.
        await h.call('claude/toolGate/set', {'threadId': tid, 'held': False})
        async with asyncio.timeout(90):
            while h.engine.workers:
                await asyncio.gather(*list(h.engine.workers.values()))
        assert h.store.turn(turn)['status'] == 'completed', h.store.turn(turn)
        follow = requests[-1]
        assert any(isinstance(part, dict) and part.get('type') == 'tool_result' and part.get('tool_use_id') == 'tool_held'
                   for message in follow['messages'] if isinstance(message.get('content'), list)
                   for part in message['content'])
        assert 'synthetic-fixture-key' not in json.dumps(evidence)
    finally:
        paused.set()
        await h.close()
        server.shutdown()
        server.server_close()
        thread.join()
