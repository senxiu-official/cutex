import asyncio
import hashlib
from types import SimpleNamespace

import pytest

from cute_claude.errors import RpcError
from cute_claude.memory_writes import BARRIER, CAPABILITY, GUARD, RewindWindow, require_separate_rewind


def digest(value):
    return hashlib.sha256(value).hexdigest()


async def owner(h, root, tid, *, pause=False, before_result=None):
    requests = []

    async def send(frame):
        if not frame.get('method', '').startswith('cutex/memory/write/'):
            return
        requests.append(frame)
        # A guessed response from another peer has no effect.
        await h.server.handle(h.peer, {'id': frame['id'], 'result': {'writeId': 'wrong'}})
        result = {'tracked': True, 'writeId': 'registration'} if before_result is None else before_result(frame)
        if result is not None:
            await h.server.handle(peer, {'id': frame['id'], 'result': result})

    peer = h.server.connect(send)
    peer.subscriptions.add(tid)
    result, _ = await h.server.dispatch(peer, 'initialize', {'clientInfo': {'name': 'cutex'},
        'capabilities': {CAPABILITY: {'directory': str(root), 'pauseOnRewind': pause}}})
    subscription = h.settings.backend == 'subscription'
    assert result[GUARD] is subscription and result[BARRIER] is subscription
    await h.server.handle(peer, {'method': 'initialized'})
    return peer, requests


def context(tid):
    return SimpleNamespace(tid=tid, sid='provider-session', memory_calls={}, binding=('root-turn', 'lease'),
                           background_calls={}, background={}, callback_valid=lambda _data, _call: True)


def hook(tool, arguments, **fields):
    return {'tool_name': tool, 'tool_input': arguments, 'session_id': 'provider-session', **fields}


@pytest.mark.parametrize('current,original,expected', [(b'after', 'before', 'verified'),
                            (b'after', 'proposal-only', 'unknown'), (b'other writer', 'before', 'unknown')])
async def test_write_requires_the_actual_preimage_and_matching_disk(h, tmp_path, current, original, expected):
    tid = await h.thread()
    root = tmp_path / 'memory'
    root.mkdir()
    path = root / 'topic.md'
    path.write_bytes(b'before')
    _, requests = await owner(h, root, tid)
    bridge = context(tid)
    service = h.server.memory_writes
    pre = hook('Edit', {'file_path': str(path), 'old_string': 'wrong proposal', 'new_string': 'after'})
    assert await service.begin(bridge, pre, 'tool-call', 'root-turn')
    path.write_bytes(current)
    post = hook('Edit', {}, hook_event_name='PostToolUse', tool_response={'originalFile': original,
                'filePath': str(path), 'oldString': 'before', 'newString': 'after', 'replaceAll': False,
                'userModified': False, 'structuredPatch': [{'lines': ['-before', '+after']}]})
    await service.finish(bridge, post, 'tool-call')
    initial, final = requests
    assert initial['method'] == 'cutex/memory/write/begin'
    assert initial['params'] == {'threadId': tid, 'turnId': 'root-turn', 'callId': 'tool-call', 'path': str(path),
                                'operation': 'update'}
    assert final['method'] == 'cutex/memory/write/finish'
    assert final['params']['writeId'] == 'registration'
    assert final['params']['outcome'] == expected
    assert final['params']['beforeSha256'] == (digest(b'before') if expected == 'verified' else None)
    assert final['params']['afterSha256'] == (digest(b'after') if expected == 'verified' else None)
    assert not bridge.memory_calls
    assert not any(frame.get('method', '').startswith('cutex/memory/write/') for frame in h.out)


async def test_shell_and_subagent_writes_are_candidates(h, tmp_path):
    tid = await h.thread()
    root = tmp_path / 'memory'
    root.mkdir()
    path = root / 'topic.md'
    _, requests = await owner(h, root, tid)
    bridge = context(tid)
    service = h.server.memory_writes
    for tool, args, agent in [('Bash', {'command': f'echo "after" > "{path.as_posix()}"'}, None),
                              ('Write', {'file_path': str(path), 'content': 'after'}, 'child-id')]:
        path.unlink(missing_ok=True)
        assert await service.begin(bridge, hook(tool, args, agent_id=agent), 'call-' + tool, 'root-turn')
        path.write_bytes(b'after')
        await service.finish(bridge, hook(tool, {}, agent_id=agent, hook_event_name='PostToolUse',
            tool_response={'type': 'create', 'originalFile': None, 'filePath': str(path),
                           'content': 'after', 'userModified': False}), 'call-' + tool)
        begin, finish = requests[-2:]
        assert begin['params'].get('subagentId') == agent
        assert finish['params']['outcome'] == 'unknown'


async def test_project_file_waits_for_the_barrier_and_disconnect_does_not_open_it(h, tmp_path):
    tid = await h.thread()
    root = tmp_path / 'memory'
    root.mkdir()
    calls = []
    open_barrier = False

    def respond(frame):
        calls.append(frame['params'])
        return ({'tracked': True, 'writeId': 'after-rewind'} if open_barrier
                else {'tracked': False, 'reason': 'memory_rewind_busy', 'retryAfterMs': 250})

    peer, _ = await owner(h, root, tid, pause=True, before_result=respond)
    bridge = context(tid)
    data = hook('Write', {'file_path': str(root / 'topic.md')})
    service = h.server.memory_writes
    pending = asyncio.create_task(service.begin(bridge, data, 'held', 'root-turn'))
    async with asyncio.timeout(2):
        while not calls:
            await asyncio.sleep(.01)
    assert not pending.done()
    assert await service.begin(bridge, hook('Write', {'file_path': str(tmp_path / 'code.txt')}), 'other', 'root-turn')
    open_barrier = True
    assert await asyncio.wait_for(pending, 2)
    assert len(calls) >= 2 and all(call == calls[0] for call in calls)
    h.server.disconnect(peer)
    assert not await service.begin(bridge, data, 'after-disconnect', 'root-turn')


async def test_no_memory_rpc_from_the_index_or_an_unqualified_peer(h, tmp_path):
    root = tmp_path / 'memory'
    root.mkdir()
    tid = await h.thread()
    service = h.server.memory_writes
    service.initialize(h.peer, {'name': 'codex-tui'}, {CAPABILITY: {'directory': str(root)}})
    assert h.peer.memory_directory is None
    bridge = context(tid)
    assert await service.begin(bridge, hook('Write', {'file_path': str(root / 'topic.md')}), 'unqualified', 'root-turn')
    qualified, requests = await owner(h, root, tid)
    assert await service.begin(bridge, hook('Write', {'file_path': str(root / 'MEMORY.md')}), 'index', 'root-turn')
    assert not requests
    h.server.disconnect(qualified)
    with pytest.raises(RpcError) as error:
        require_separate_rewind(h.store)
    assert error.value.data['outcomeUnknown'] is False


async def test_missing_begin_reply_does_not_admit_a_fenced_write(h, tmp_path, monkeypatch):
    root = tmp_path / 'memory'
    root.mkdir()
    tid = await h.thread()
    await owner(h, root, tid, pause=True)
    service = h.server.memory_writes

    async def lost_reply(*args):
        return None

    monkeypatch.setattr(service, '_request', lost_reply)
    monkeypatch.setattr('cute_claude.memory_writes.MAX_HOLD_SECONDS', 0)
    bridge = context(tid)
    assert not await service.begin(bridge, hook('Write', {'file_path': str(root / 'topic.md')}),
                                   'timeout', 'root-turn')
    assert await service.begin(bridge, hook('Write', {'file_path': str(tmp_path / 'ordinary.md')}),
                               'ordinary', 'root-turn')


async def test_partial_fenced_admission_releases_the_registered_write(h, tmp_path):
    root = tmp_path / 'memory'
    root.mkdir()
    tid = await h.thread()

    def respond(frame):
        if frame['method'].endswith('/begin') and frame['params']['path'].endswith('blocked.md'):
            return {'tracked': False, 'reason': 'scope_changed'}
        return {'tracked': True, 'writeId': 'admitted'}

    _, requests = await owner(h, root, tid, pause=True, before_result=respond)
    service = h.server.memory_writes
    bridge = context(tid)
    data = hook('MultiEdit', {'file_path': str(root / 'first.md'),
                              'edits': [{'file_path': str(root / 'blocked.md')}]})
    assert not await service.begin(bridge, data, 'partial', 'root-turn')
    assert not bridge.memory_calls
    finished = [f['params'] for f in requests if f['method'].endswith('/finish')]
    assert len(finished) == 1 and finished[0]['path'] == str(root / 'first.md')
    assert finished[0]['writeId'] == 'admitted' and finished[0]['outcome'] == 'failed'


async def test_failed_before_reread_releases_its_fenced_write(h, tmp_path, monkeypatch):
    root = tmp_path / 'memory'
    root.mkdir()
    tid = await h.thread()
    _, requests = await owner(h, root, tid, pause=True)
    reads = 0

    def changed(path):
        nonlocal reads
        reads += 1
        if reads > 1:
            raise OSError('fixture identity changed')
        return b'before'

    monkeypatch.setattr('cute_claude.memory_writes._bytes', changed)
    bridge = context(tid)
    service = h.server.memory_writes
    data = hook('Write', {'file_path': str(root / 'topic.md')})
    assert not await service.begin(bridge, data, 'unreadable', 'root-turn')
    assert [f['method'] for f in requests] == ['cutex/memory/write/begin', 'cutex/memory/write/finish']
    assert requests[-1]['params']['writeId'] == 'registration'
    assert requests[-1]['params']['outcome'] == 'failed'
    assert not bridge.memory_calls


def test_rewind_after_hashes_only_topics_and_reports_incomplete_directory(tmp_path):
    root = tmp_path / 'memory'
    root.mkdir()
    (root / 'MEMORY.md').write_bytes(b'index')
    (root / 'topic.md').write_bytes(b'after')
    window = RewindWindow(root, 'snapshot', 'action')
    assert window.after() == {'actionId': 'action', 'files': {'topic.md': digest(b'after')}, 'complete': True}
    (root / 'oversized.md').write_bytes(b'x' * (64 * 1024 + 1))
    assert window.after()['complete'] is False
