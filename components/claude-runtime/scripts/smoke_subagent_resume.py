"""Private Claude subagent-resume acceptance on EVA with Profile Ceobe.

From components/claude-runtime, install .[subscription,test] in a private
venv, then run:

  python scripts/smoke_subagent_resume.py --run-ceobe --claude-cli <private-cli> --credential-copy <private-copy>

Use the pinned bundled CLI (2.1.337) and an owner-authorized Ceobe Claude
credential copy in an owner-private directory under D:/at. Pass only the
file path. The script injects the short-lived access token into its CLI
subprocesses. The operator is responsible for retiring the input copy.

Two isolated adapter states share a new native account directory. Each
creates a foreground child. The main sessions try each other's child IDs, then
the first session continues its own child before and after a runtime restart.
Each continuation must return that child's remembered phrase through the
background notification. Expect about 12–16 model requests, including any
Claude notification turns. Stop at 16 observed model response IDs or on
failure. This budget counts observed responses, not failed HTTP attempts.
"""
import argparse
import asyncio
import csv
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'src'), str(ROOT / 'tests')]

from cute_claude.config import Settings
from cute_claude.runtime_tasks import field
from cute_claude.sdk_runtime import RuntimeOwner, OutcomeUncertain
from cute_claude.subscription import OfficialSdkDriver, RESUME_DENIED, SdkToolBridge
from cute_claude.subscription_auth import CONFLICTING_ENV
from test_subscription import SubHarness

EXPECTED_CHECKS = ('bToARejected', 'aToBRejected', 'warmResume', 'coldResume')
MAX_OBSERVED_REQUESTS = 16
PRIVATE_ROOT = Path('D:/at')


async def run(root, cli, access_token, result):
    account_dir = root / 'account'
    account_dir.mkdir()
    for name in CONFLICTING_ENV:
        os.environ.pop(name, None)
    for name in ('HOME', 'USERPROFILE', 'APPDATA', 'LOCALAPPDATA', 'TEMP', 'TMP', 'TMPDIR'):
        folder = root / name.lower()
        folder.mkdir()
        os.environ[name] = str(folder)
    os.environ.update(CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC='1', DISABLE_TELEMETRY='1',
                      DISABLE_ERROR_REPORTING='1', ENABLE_TOOL_SEARCH='false')
    work = root / 'workspace'
    work.mkdir()
    requests, decisions = set(), []
    active = {}
    original_event, original_hook = RuntimeOwner._event, SdkToolBridge.pre_tool

    async def event(owner, message, *args, **kwargs):
        message_id = None
        if type(message).__name__ == 'StreamEvent':
            info = field(message, 'event', {})
            if info.get('type') == 'message_start':
                message_id = info.get('message', {}).get('id')
        elif type(message).__name__ == 'AssistantMessage':
            message_id = field(message, 'message_id')
        if message_id and message_id not in requests:
            requests.add(message_id)
            result['observedModelRequests'] = len(requests)
            if len(requests) >= MAX_OBSERVED_REQUESTS:
                result['budgetReached'] = True
                raise OutcomeUncertain('Private Ceobe model response budget reached')
        return await original_event(owner, message, *args, **kwargs)

    async def gate(bridge, data, call_id, context):
        answer = await original_hook(bridge, data, call_id, context)
        if data.get('tool_name') == 'SendMessage':
            decisions.append((bridge.tid, data['tool_input'].get('to'),
                              answer.get('hookSpecificOutput', {}).get('permissionDecisionReason')))
        return answer

    RuntimeOwner._event, SdkToolBridge.pre_tool = event, gate

    class PrivateCeobeDriver(OfficialSdkDriver):
        async def make_client(self, *args, **kwargs):
            client, bridge = await super().make_client(*args, **kwargs)
            client.options.env['CLAUDE_CODE_OAUTH_TOKEN'] = access_token
            return client, bridge

    async def open_agent(name):
        settings = Settings(work, root / name, model='haiku', backend='subscription',
                            mock=False, thinking='disabled', allow_write=False, allow_exec=False)
        harness = SubHarness(settings, PrivateCeobeDriver(cli, account_dir))
        active[name] = harness
        await harness.init()
        return harness

    async def turn(harness, thread, prompt):
        if result['budgetReached']:
            raise RuntimeError('Private Ceobe model response budget reached')
        tid = await harness.turn(thread, prompt)
        async with asyncio.timeout(70):
            while harness.engine.workers:
                await asyncio.sleep(.05)
        if harness.store.turn(tid)['status'] != 'completed':
            raise RuntimeError('A Ceobe turn did not complete')
        return tid

    def completed_child(harness):
        rows = harness.store.db.execute("SELECT task_id FROM subagent_runs WHERE resume_state='completed'").fetchall()
        assert len(rows) == 1
        return rows[0]['task_id']

    def spawn(key):
        return ('Call Agent once with subagent_type general-purpose and run_in_background false. '
                f'Pass this exact child prompt: "Remember {key}. Reply READY." After Agent returns, reply OK.')

    def send(target, prompt):
        return (f"Call SendMessage once with to='{target}', message='{prompt}', "
                "and summary='Continue the private smoke fixture', then reply OK.")

    async def notice(harness, turn_id, child, phrase):
        async with asyncio.timeout(20):
            while True:
                notices = [n['params']['task'].get('notifyParent') for n in harness.out
                           if n.get('method') == 'claude/task/updated']
                found = [n for n in notices if n and n.get('originTurnId') == turn_id]
                if found:
                    assert len(found) == 1 and found[0]['status'] == 'completed' and found[0]['taskId'] == child
                    assert phrase in (found[0].get('summary') or '')
                    return found[0]['noticeId']
                await asyncio.sleep(.05)

    try:
        a, b = await open_agent('state-a'), await open_agent('state-b')
        ta, tb = await a.thread(), await b.thread()
        first_phrase = 'FIXTURE-' + secrets.token_hex(4)
        second_phrase = 'FIXTURE-' + secrets.token_hex(4)
        result['lastStep'] = 'create-a'
        await turn(a, ta, spawn(first_phrase))
        aa = completed_child(a)
        native_a = a.engine.session(ta)['session_id']
        result['lastStep'] = 'b-to-a-and-create-b'
        await turn(b, tb, f"First call SendMessage with to='{aa}', message='peer test', "
                          "and summary='Check the private session boundary'. "
                          f"If refused, continue. {spawn(second_phrase)}")
        ab = completed_child(b)
        assert aa != ab and native_a != b.engine.session(tb)['session_id']
        assert (tb, aa, RESUME_DENIED) in decisions
        result['bToARejected'] = True
        result['lastStep'] = 'a-to-b-and-warm-resume'
        warm = await turn(a, ta, f"First call SendMessage with to='{ab}', message='peer test', "
                                 "and summary='Check the private session boundary'. "
                                 "If refused, continue. " + send(aa, 'What exact phrase did you remember?'))
        assert (ta, ab, RESUME_DENIED) in decisions
        result['aToBRejected'] = True
        warm_notice = await notice(a, warm, aa, first_phrase)
        result['warmResume'] = True
        result['lastStep'] = 'cold-resume'
        await active.pop('state-a').close()
        a = await open_agent('state-a')
        await a.call('thread/resume', {'threadId': ta})
        assert a.engine.session(ta)['session_id'] == native_a
        cold = await turn(a, ta, send(aa, 'Repeat the exact phrase from your initial instructions.'))
        assert await notice(a, cold, aa, first_phrase) != warm_notice
        result['coldResume'] = True
    finally:
        try:
            await asyncio.gather(*(h.close() for h in active.values()))
        finally:
            RuntimeOwner._event, SdkToolBridge.pre_tool = original_event, original_hook


def active_tokens(data):
    account = json.loads(data).get('claudeAiOauth', {})
    tokens = [account[k].encode() for k in ('accessToken', 'refreshToken') if isinstance(account.get(k), str)]
    access_token = account.get('accessToken')
    if not isinstance(access_token, str) or len(access_token) < 16:
        raise ValueError('Expected official subscription credential copy')
    if account.get('expiresAt', 0) / 1000 < time.time() + 300:
        raise ValueError('Ceobe access token is too close to expiration for this run')
    return access_token, set(tokens)


def private_acl(path):
    if os.name == 'nt':
        receipt = subprocess.check_output(['whoami.exe', '/user', '/fo', 'csv', '/nh'], text=True)
        sid = next(csv.reader(receipt.splitlines()))[1]
        subprocess.run(['icacls.exe', str(path), '/inheritance:r', '/grant:r', f'*{sid}:(OI)(CI)F'],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True)


def main():
    parser = argparse.ArgumentParser(description='Run private Claude subagent acceptance using Profile Ceobe')
    parser.add_argument('--run-ceobe', action='store_true', required=True, help='confirm the approved Ceobe test')
    parser.add_argument('--claude-cli', type=Path, required=True, help='explicit pinned private Claude CLI')
    parser.add_argument('--credential-copy', type=Path, required=True, help='owner-private, authorized copy under D:/at')
    args = parser.parse_args()
    result = {**dict.fromkeys(EXPECTED_CHECKS, False), 'observedModelRequests': 0, 'budgetReached': False,
              'credentialLeakMatches': 0, 'fixtureRemoved': False, 'lastStep': 'private-input-check'}
    root = None
    try:
        supplied = args.credential_copy
        if supplied != supplied.resolve(strict=True) or not supplied.is_relative_to(PRIVATE_ROOT.resolve()):
            raise ValueError('Expected an isolated authorized credential copy under D:/at')
        access_token, tokens = active_tokens(supplied.read_bytes())
        cli = args.claude_cli.resolve(strict=True)
        with tempfile.TemporaryDirectory(dir=PRIVATE_ROOT, prefix='ceobe-resume-fixture-') as folder:
            root = Path(folder)
            private_acl(root)
            try:
                asyncio.run(run(root, cli, access_token, result))
            finally:
                for path in root.rglob('*'):
                    if path.is_file() and not path.is_symlink() and any(token in path.read_bytes() for token in tokens):
                        result['credentialLeakMatches'] += 1
    except Exception as exc:
        result['failureType'] = type(exc).__name__
    finally:
        result['fixtureRemoved'] = root is not None and not root.exists()
    print(json.dumps(result))
    return int('failureType' in result or result['budgetReached'] or not all(result[key] for key in EXPECTED_CHECKS)
               or not result['fixtureRemoved'] or result['credentialLeakMatches'] != 0)


if __name__ == '__main__':
    sys.exit(main())
