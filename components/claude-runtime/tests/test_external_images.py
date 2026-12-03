from __future__ import annotations

import asyncio
import base64
from copy import deepcopy
from dataclasses import replace
import hashlib
import json
import os
import subprocess
import uuid

import pytest

from cute_claude.external_input import semantic_digest
from test_r8_services import binding, envelope
from test_subscription import emit_reply, sh  # noqa: F401


def private(path, *, directory=False):
    if os.name == 'nt':
        owner = subprocess.check_output(['whoami'], text=True).strip()
        flags = '(OI)(CI)' if directory else ''
        subprocess.run(['icacls', str(path), '/reset'], check=True, capture_output=True)
        subprocess.run(['icacls', str(path), '/inheritance:r', '/grant:r', f'{owner}:{flags}F'],
                       check=True, capture_output=True)
    else:
        path.chmod(0o700 if directory else 0o600)


def snapshot(root, number, *, contents=None):
    contents = contents if contents is not None else b'\x89PNG\r\n\x1a\n' + bytes([number])
    digest = hashlib.sha256(contents).hexdigest()
    path = root / f'{digest}.png'
    path.write_bytes(contents)
    private(path)
    return {'attachmentRef': f'cutex:attachment/{uuid.UUID(int=number)}', 'mime': 'image/png',
            'size': len(contents), 'sha256': digest, 'localPath': str(path),
            'origin': {'kind': 'owner', 'sessionId': 'source-session', 'messageId': '原始消息'}}


def make(tid, mid, images, *, passive=False):
    value = envelope(tid, mid, passive=passive, version=2,
                     view={'schema': 'test.v1', 'data': {'z': 1, 'a': '世界'}})
    value['version'] = 3
    value['message'].update(source={'kind': 'agent', 'id': 'forwarder'}, images=images, text=mid)
    value['semanticSha256'] = semantic_digest(value)
    return value


def test_image_digest_uses_framed_ordered_metadata(tmp_path):
    value = make('thread', '任务', [snapshot(tmp_path, 1), snapshot(tmp_path, 2)])
    images = value['message']['images']
    assert semantic_digest(value) == '7cc92b523417e9519f83443e0d869d40428ae35cf3be8f724222fb869467b650'
    images[0]['localPath'] = '/transport/location/changed'
    assert semantic_digest(value) == value['semanticSha256']
    images.reverse()
    assert semantic_digest(value) != value['semanticSha256']


async def bind(harness, root):
    tid = await harness.thread()
    sidecar = root.parent / 'external-input-images-v1.json'
    private(sidecar.parent, directory=True)
    root.mkdir(mode=0o700)
    private(root, directory=True)
    sidecar.write_text(json.dumps({**binding(tid), 'imageSnapshotRoot': str(root)}), encoding='utf-8')
    private(sidecar)
    service = harness.server.external_inputs
    service.settings = replace(service.settings, external_owner_id='owner', external_runtime_generation=7,
                               external_input_images_sidecar=sidecar)
    service.runtime_generation = 7
    return tid, sidecar


async def status(harness, tid, value):
    return (await harness.call('thread/externalInput/status', {**binding(tid), 'messages': [
        {'messageId': value['message']['id'], 'semanticSha256': value['semanticSha256']}]}))['statuses'][0]


async def test_images_stay_with_the_external_message_at_the_next_turn(sh, tmp_path):
    root = tmp_path.resolve() / 'snapshots'
    tid, sidecar = await bind(sh, root)
    caps = await sh.call('claude/capabilities')
    assert caps['externalInputImagesV1'] is True
    assert caps['externalInputVersions'] == [1, 2]
    first = asyncio.Event()
    release = asyncio.Event()

    async def behavior(**kw):
        if kw['prompt'] == 'owner first':
            first.set()
            await release.wait()
        await emit_reply(kw['on_message'], kw['session_id'], 'done')

    sh.provider.behavior = behavior
    await sh.turn(tid, 'owner first')
    await asyncio.wait_for(first.wait(), 2)
    quiet = make(tid, 'quiet note', [snapshot(root, 1)], passive=True)
    active = make(tid, 'delegated task', [snapshot(root, 2), snapshot(root, 3)])
    try:
        await sh.call('thread/externalInput/submit', quiet)
        assert sh.store.take_notes(tid, sh.provider.requests[0]['turn_id']) == []
        await sh.call('thread/externalInput/submit', active)
        assert (await status(sh, tid, active))['processing']['state'] == 'pending'
        assert len(sh.provider.requests) == 1
    finally:
        release.set()
    await sh.drain()
    assert len(sh.provider.requests) == 2
    request = sh.provider.requests[1]
    blocks = request['message']['message']['content']
    assert request['message']['client_composed']
    assert [part['type'] for part in blocks] == ['text', 'image', 'text', 'image', 'image']
    assert all(json.loads(blocks[i]['text'].split('\n', 1)[1])['source'] == {'kind': 'agent', 'id': 'forwarder'}
               for i in (0, 2))
    assert 'quiet note' in blocks[0]['text'] and 'delegated task' in blocks[2]['text']
    assert [base64.b64decode(blocks[index]['source']['data'])[-1] for index in (1, 3, 4)] == [1, 2, 3]
    for value in (quiet, active):
        assert (await status(sh, tid, value))['deliveryState'] == 'context_persisted'
    items = json.dumps(sh.store.items(request['turn_id']))
    assert 'attachmentRef' in items and 'origin' in items and 'localPath' not in items and 'sha256' not in items
    sidecar.unlink()
    assert 'externalInputImagesV1' not in await sh.call('claude/capabilities')
    assert (await sh.call('thread/externalInput/submit', active))['statuses'][0] == await status(sh, tid, active)
    assert len(sh.provider.requests) == 2


async def test_quiet_images_wait_for_owner_and_missing_notes_do_not_ack(sh, tmp_path):
    root = tmp_path.resolve() / 'snapshots'
    tid, _ = await bind(sh, root)
    absent, good = snapshot(root, 1), snapshot(root, 2)
    broken = make(tid, 'missing note', [absent], passive=True)
    quiet = make(tid, 'good note', [good], passive=True)
    await sh.call('thread/externalInput/submit', broken)
    await sh.call('thread/externalInput/submit', quiet)
    assert not sh.engine.workers
    (root / f"{absent['sha256']}.png").unlink()
    await sh.turn(tid, 'owner text @file')
    await sh.drain()
    request, = sh.provider.requests
    blocks = request['message']['message']['content']
    assert 'client_composed' not in request['message']
    assert [part['type'] for part in blocks] == ['text', 'image', 'text']
    assert 'good note' in blocks[0]['text'] and blocks[2]['text'] == 'owner text @file'
    held = await status(sh, tid, broken)
    assert held['receipt'] is None and held['processing']['reason'] == 'attachmentUnavailable'
    assert (await status(sh, tid, quiet))['deliveryState'] == 'context_persisted'


@pytest.mark.parametrize('invalid', ['outside', 'name', 'hash', 'size', 'signature'])
async def test_invalid_snapshots_return_typed_failure(sh, tmp_path, invalid):
    root = tmp_path.resolve() / 'snapshots'
    tid, _ = await bind(sh, root)
    image = snapshot(root, 1, contents=b'fake PNG' if invalid == 'signature' else None)
    if invalid == 'outside':
        image['localPath'] = str(root.parent / f"{image['sha256']}.png")
    elif invalid == 'name':
        image['localPath'] = str(root / 'other.png')
    elif invalid == 'hash':
        path = root / f"{image['sha256']}.png"
        contents = path.read_bytes()
        path.write_bytes(contents[:-1] + b'\x11')
    elif invalid == 'size':
        image['size'] += 1
    value = make(tid, 'task', [image])
    error = await sh.call('thread/externalInput/submit', value, error=True)
    assert error['data'] == {'code': 'attachmentUnavailable'} and image['localPath'] not in json.dumps(error)
    assert not sh.provider.requests
    assert (await status(sh, tid, value))['deliveryState'] == 'unknown'


async def test_new_contract_is_opt_in_and_strict(sh, tmp_path):
    root = tmp_path.resolve() / 'snapshots'
    tid, sidecar = await bind(sh, root)
    image = snapshot(root, 1)
    good = make(tid, 'task', [image])
    for mutate in (
        lambda v: v['message'].update(images=[]),
        lambda v: v['message']['images'].append(image),
        lambda v: v['message']['images'][0].update(extra='unexpected'),
        lambda v: v['message']['images'][0]['origin'].update(kind='agent'),
        lambda v: v['message'].update(delivery='soon'),
        lambda v: v['message'].update(source={'kind': 'service', 'id': 'forwarder'}),
        lambda v: v.update(version=2),
    ):
        bad = deepcopy(good)
        mutate(bad)
        bad['semanticSha256'] = semantic_digest(bad)
        assert (await sh.call('thread/externalInput/submit', bad, error=True))['code'] == -32602
    data = json.loads(sidecar.read_text())
    service = sh.server.external_inputs
    for changed in ({'threadId': 'another'}, {'ownerId': 'another'}, {'runtimeGeneration': 8}):
        sidecar.write_text(json.dumps({**data, **changed}))
        assert 'externalInputImagesV1' not in await sh.call('claude/capabilities')
        assert (await sh.call('thread/externalInput/submit', good, error=True))['data']['code'] == 'attachmentUnavailable'
    service.settings = replace(service.settings, backend='messages')
    assert 'externalInputImagesV1' not in await sh.call('claude/capabilities')
    assert (await sh.call('thread/externalInput/submit', good, error=True))['code'] == -32602


async def test_old_launcher_and_text_fallback_use_original_v2(sh):
    tid = await sh.thread()
    service = sh.server.external_inputs
    service.settings = replace(service.settings, external_owner_id='owner', external_runtime_generation=7)
    service.runtime_generation = 7
    caps = await sh.call('claude/capabilities')
    assert 'externalInputImagesV1' not in caps
    assert caps['externalInputVersions'] == [1, 2]
    value = envelope(tid, version=2)
    value['message']['text'] = 'task\n附件：cutex:attachment/00000000-0000-0000-0000-000000000001（此模型无法看图）'
    value['semanticSha256'] = semantic_digest(value)
    await sh.call('thread/externalInput/submit', value)
    await sh.drain()
    request, = sh.provider.requests
    assert request['message']['message']['content'] == request['prompt']
    assert '此模型无法看图' in request['prompt']
    assert (await status(sh, tid, value))['deliveryState'] == 'context_persisted'


async def test_authenticated_rebind_rotates_the_snapshot_sidecar(sh, tmp_path):
    root = tmp_path.resolve() / 'snapshots'
    tid, sidecar = await bind(sh, root)
    message = make(tid, 'queued image', [snapshot(root, 1)], passive=True)
    await sh.call('thread/externalInput/submit', message)
    next_state = root.parent / 'next'
    next_state.mkdir(mode=0o700)
    private(next_state, directory=True)
    next_sidecar = next_state / sidecar.name
    next_sidecar.write_text(json.dumps({**json.loads(sidecar.read_text()), 'runtimeGeneration': 8}))
    private(next_sidecar)
    await sh.call('claude/externalInput/bind', {'ownerId': 'owner', 'runtimeGeneration': 8,
                                              'imageSidecarPath': str(next_sidecar)})
    assert (await sh.call('claude/capabilities'))['externalInputImagesV1']
    assert str(next_sidecar) not in sh.store.db.execute(
        "SELECT value FROM meta WHERE key='external_input_binding'").fetchone()[0]
    await sh.turn(tid, 'owner')
    await sh.drain()
    request, = sh.provider.requests
    assert [part['type'] for part in request['message']['message']['content']] == ['text', 'image', 'text']
    await sh.call('claude/externalInput/bind', {'ownerId': 'owner', 'runtimeGeneration': 9,
                                              'imageSidecarPath': str(next_sidecar)})
    assert 'externalInputImagesV1' not in await sh.call('claude/capabilities')


async def test_linked_snapshot_is_unavailable(sh, tmp_path):
    root = tmp_path.resolve() / 'snapshots'
    tid, _ = await bind(sh, root)
    image = snapshot(root, 1)
    path = root / f"{image['sha256']}.png"
    other = path.rename(root.parent / 'unrelated.png')
    try:
        path.symlink_to(other)
    except OSError:
        pytest.skip('platform does not allow symlink creation')
    error = await sh.call('thread/externalInput/submit', make(tid, 'linked', [image]), error=True)
    assert error['data']['code'] == 'attachmentUnavailable'


@pytest.mark.skipif(os.name != 'nt', reason='Windows directory junction')
async def test_snapshot_junction_disables_capability(sh, tmp_path):
    root = tmp_path.resolve() / 'snapshots'
    tid, _ = await bind(sh, root)
    old_root = root.rename(root.with_name('old-snapshots'))
    subprocess.run(['cmd', '/c', 'mklink', '/J', str(root), str(old_root)], check=True, capture_output=True)
    try:
        assert 'externalInputImagesV1' not in await sh.call('claude/capabilities')
        image = snapshot(old_root, 1)
        image['localPath'] = str(root / f"{image['sha256']}.png")
        error = await sh.call('thread/externalInput/submit', make(tid, 'junction', [image]), error=True)
        assert error['data']['code'] == 'attachmentUnavailable'
    finally:
        root.rmdir()


@pytest.mark.skipif(os.name != 'nt', reason='Windows snapshot directory sharing')
async def test_can_read_snapshot_while_daemon_holds_directory_for_write(sh, tmp_path):
    import _winapi

    root = tmp_path.resolve() / 'snapshots'
    tid, _ = await bind(sh, root)
    image = snapshot(root, 1)
    # The daemon can hold GENERIC_WRITE on this directory while writing a
    # different child. The adapter must still open immutable snapshots.
    handle = _winapi.CreateFile(str(root), 0x40000000, 7, 0, _winapi.OPEN_EXISTING, 0x02000000, 0)
    try:
        assert (await sh.call('claude/capabilities'))['externalInputImagesV1']
        await sh.call('thread/externalInput/submit', make(tid, 'after', [image]))
        await sh.drain()
        assert len(sh.provider.requests) == 1
    finally:
        _winapi.CloseHandle(handle)
