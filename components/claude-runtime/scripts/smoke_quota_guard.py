#!/usr/bin/env python3
"""LIVE smoke of the quota guard adapter parts: uses your official login and a little account usage.

A temporary workspace and adapter state. Checks against the real Claude CLI that:
1. `thread/cacheKeepalive` skips while the main conversation is fresh and reports the cache it saw;
2. a keepalive with minIdleSeconds=0 sends a side question, writes nothing to history and the next
   turn still reads the whole prefix from the cache;
3. `claude/toolGate/set {held: true, stopSubagents: true}` stops a running subagent at its next tool
   call (its later commands never run) while the main thread's next tool call waits for the release.
Prints marker evidence and token counts only (no conversation text).
"""
from __future__ import annotations
import argparse
import asyncio
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
# About 20k tokens of stable filler (read once into history) so the prefix is well above the cache minimum.
FILLER = '\n'.join(f'Reference line {i:05d}: the quick brown fox jumps over the lazy dog near the river bank.'
                   for i in range(1000))


async def smoke(args):
    usage, gate_changes, tasks, completed = [], [], [], {}
    with tempfile.TemporaryDirectory(prefix='qg-smoke-') as temporary:
        base = Path(temporary)
        workspace = base / 'w'
        workspace.mkdir()
        (workspace / 'reference.txt').write_text(FILLER + '\n', encoding='utf-8')
        cmd = [sys.executable, '-m', 'cute_claude', '--backend', 'subscription', '--model', args.model,
               '--workspace', str(workspace), '--state-dir', str(base / 's'), '--allow-write', '--allow-exec']
        if args.claude_cli:
            cmd += ['--claude-cli', str(args.claude_cli)]
        if args.claude_config_dir:
            cmd += ['--claude-config-dir', str(args.claude_config_dir)]
        env = {**os.environ, 'PYTHONPATH': str(ROOT / 'src') + os.pathsep + os.environ.get('PYTHONPATH', '')}
        print('LIVE smoke: uses the official logged-in account; usage applies.')
        proc = await asyncio.create_subprocess_exec(*cmd, env=env, stdin=asyncio.subprocess.PIPE,
                                                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                                                    limit=64 * 1024 * 1024)
        counter = 0
        started = time.monotonic()

        def mark(text):
            print(f'[{time.monotonic() - started:6.1f}s] {text}', flush=True)

        async def write(m):
            proc.stdin.write((json.dumps(m) + '\n').encode())
            await proc.stdin.drain()

        async def read():
            line = await asyncio.wait_for(proc.stdout.readline(), args.timeout)
            if not line:
                raise RuntimeError('Server closed: ' + (await proc.stderr.read()).decode(errors='replace')[-2000:])
            m = json.loads(line)
            method = m.get('method')
            if method == 'turn/completed' and not str(m['params']['threadId']).startswith('claude:'):
                completed[m['params']['turn']['id']] = m['params']['turn']
            elif method == 'thread/tokenUsage/updated':
                usage.append(m['params'])
            elif method == 'claude/toolGate/changed':
                gate_changes.append(m['params'])
            elif method == 'claude/task/updated':
                tasks.append(m['params']['task'])
            return m

        async def call(method, params=None):
            nonlocal counter
            counter += 1
            await write({'id': counter, 'method': method, 'params': params or {}})
            while True:
                m = await read()
                if m.get('id') == counter:
                    if 'error' in m:
                        raise RuntimeError(f'{method}: {m["error"]}')
                    return m['result']

        async def until(predicate, what, timeout=None):
            async with asyncio.timeout(timeout or args.timeout):
                while not predicate():
                    await read()
            mark(what)

        def last_usage():
            if not usage:
                return None
            last = usage[-1].get('tokenUsage', {}).get('last') or {}
            return {k: last.get(k) for k in ('inputTokens', 'cachedInputTokens', 'cacheWriteInputTokens', 'outputTokens')}

        try:
            await call('initialize', {'clientInfo': {'name': 'quota-guard-live-smoke', 'version': '0.1.0'},
                                      'capabilities': {'claudeExtensions': True}})
            await write({'method': 'initialized'})
            caps = await call('claude/capabilities')
            assert caps.get('cacheKeepalive') == 'thread/cacheKeepalive', 'adapter lacks cacheKeepalive'
            assert caps.get('toolGateStopSubagents') is True, 'adapter lacks toolGateStopSubagents'
            tid = (await call('thread/start'))['thread']['id']
            await call('claude/runtime/start', {'threadId': tid})

            async def turn(text, what):
                turn_id = (await call('turn/start', {'threadId': tid, 'input': [{'type': 'text', 'text': text}]}))['turn']['id']
                await until(lambda: turn_id in completed, what)
                assert completed[turn_id]['status'] == 'completed', completed[turn_id]['status']
                return turn_id

            await turn('Read reference.txt with the Read tool (the whole file), do not repeat it, then reply only READY.',
                       'first turn completed')
            mark(f'first turn usage {last_usage()}')

            fresh = await call('thread/cacheKeepalive', {'threadId': tid})
            mark(f'keepalive (default idle) -> {fresh}')
            assert fresh['sent'] is False and fresh['reason'] == 'not_idle_long_enough', fresh
            assert fresh['lastMainRequestAt'] and fresh['cacheTtlSeconds'] in (300, 3600), fresh
            assert (fresh['estimatedCacheReadTokens'] or 0) > 20000, fresh

            sent = await call('thread/cacheKeepalive', {'threadId': tid, 'minIdleSeconds': 0})
            mark(f'keepalive (idle 0) -> {sent}')
            assert sent['sent'] is True and sent['lastKeepaliveAt'], sent
            history = (await call('thread/read', {'threadId': tid, 'includeTurns': True}))['thread']
            assert len(history['turns']) == 1, f'keepalive changed history: {len(history["turns"])} turns'

            await turn('Reply only PONG.', 'second turn completed')
            second = last_usage()
            mark(f'second turn usage {second}')
            assert (second.get('cachedInputTokens') or 0) > 20000, f'second turn did not read the cache: {second}'

            nonce = secrets.token_hex(4)
            prompt = ('Use the Agent tool (subagent_type general-purpose, NOT in the background) for this task: '
                      f'"Run these Bash commands one at a time, each as its own tool call: first `sleep 25`, then '
                      f'`echo {nonce} > sub-one.txt`, then `echo {nonce} > sub-two.txt`. Then reply done." '
                      f'When the Agent tool returns, run the Bash command `echo {nonce} > main-after.txt` yourself, '
                      'then reply with one word: finished.')
            gate_turn = (await call('turn/start', {'threadId': tid, 'input': [{'type': 'text', 'text': prompt}]}))['turn']['id']
            await until(lambda: any(t.get('taskType') == 'local_agent' for t in tasks), 'subagent started')
            await asyncio.sleep(6)  # inside its `sleep 25`
            held = await call('claude/toolGate/set', {'threadId': tid, 'held': True, 'stopSubagents': True})
            mark(f'gate closed with stopSubagents -> {held}')
            await until(lambda: any((c.get('stoppedSubagentCalls') or 0) >= 1 for c in gate_changes),
                        'a subagent call was stopped', timeout=120)
            await until(lambda: any(c.get('held') and (c.get('waitingCount') or 0) >= 1 for c in gate_changes),
                        'main tool call held', timeout=240)
            assert not (workspace / 'sub-one.txt').exists(), 'the stopped subagent still ran its next command'
            assert not (workspace / 'main-after.txt').exists(), 'the held main call ran before the release'
            await call('claude/toolGate/set', {'threadId': tid, 'held': False})
            mark('gate opened')
            await until(lambda: gate_turn in completed, 'gated turn completed')
            assert (workspace / 'main-after.txt').exists(), 'the main call did not run after the release'
            assert not (workspace / 'sub-one.txt').exists() and not (workspace / 'sub-two.txt').exists(), \
                'the stopped subagent ran later commands'
            mark(f'gate changes {[{k: c.get(k) for k in ("held", "waitingCount", "stopSubagents", "stoppedSubagentCalls")} for c in gate_changes]}')
            closed = await call('claude/runtime/close', {'threadId': tid})
            assert closed.get('processExitConfirmed') is True, 'child exit unverified'
            print('LIVE quota-guard smoke passed: keepalive skipped when fresh, sent a side question without '
                  'touching history, the next turn read the cache; a guard gate stopped the subagent at its next '
                  'tool call and held the main call until the release.')
        finally:
            if proc.stdin:
                proc.stdin.close()
            try:
                await asyncio.wait_for(proc.wait(), 45)
            except TimeoutError:
                proc.kill()
                await proc.wait()


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--model', required=True)
    p.add_argument('--claude-cli', type=Path)
    p.add_argument('--claude-config-dir', type=Path)
    p.add_argument('--timeout', type=float, default=300)
    args = p.parse_args()
    try:
        asyncio.run(smoke(args))
    except (AssertionError, RuntimeError, OSError, TimeoutError) as e:
        print('Live smoke failed: ' + str(e), file=sys.stderr)
        raise SystemExit(1) from None
