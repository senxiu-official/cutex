"""Private memory write evidence. The host owns history, scope and before-images."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import hashlib
import os
from pathlib import Path
import re
import stat
from typing import Any

from .errors import RpcError
from .store import identifier


CAPABILITY = 'cutexMemoryWriteV1'
GUARD = 'memoryRewindGuardV1'
BARRIER = 'memoryWriteBarrierV1'
GUARD_KEY = 'claudeProjectMemoryRewindGuardV1'
REWIND_PARAM = 'cutexMemoryRewindV1'
REQUEST_PREFIX = 'cutex-memory-write-'
TOPIC = re.compile(r'[a-z0-9][a-z0-9._-]*\.md\Z', re.ASCII)
MAX_FILE = 64 * 1024
MAX_PATHS = 8
MAX_TRACKED = 128
MAX_REWIND_FILES = 512
MAX_HOLD_SECONDS = 30


def directory(value: Any) -> Path | None:
    value = value.get('directory') if isinstance(value, dict) else None
    if isinstance(value, str) and len(value) <= 32768 and '\x00' not in value:
        path = Path(value)
        if path.is_absolute() and '..' not in path.parts:
            return path
    return None


def require_separate_rewind(store, scope: Path | None = None) -> None:
    if scope is not None or store.db.execute('SELECT 1 FROM meta WHERE key=?', (GUARD_KEY,)).fetchone():
        raise RpcError(-32009, 'memory_rewind_overlap',
                       {'reason': 'memory_rewind_overlap', 'outcomeUnknown': False})


@dataclass(frozen=True)
class RewindWindow:
    directory: Path
    protection: str
    action_id: str

    def after(self) -> dict:
        files = {}
        result = {'actionId': self.action_id, 'files': files, 'complete': False}
        try:
            metadata = self.directory.lstat()
            if not stat.S_ISDIR(metadata.st_mode) or getattr(metadata, 'st_file_attributes', 0) & getattr(
                    stat, 'FILE_ATTRIBUTE_REPARSE_POINT', 0):
                return result
            with os.scandir(self.directory) as entries:
                for entry in entries:
                    if len(entry.name) > 128 or not TOPIC.fullmatch(entry.name):
                        continue
                    if len(files) >= MAX_REWIND_FILES:
                        return result
                    files[entry.name] = _hash(_bytes(self.directory / entry.name))
            result['complete'] = True
        except (OSError, ValueError):
            pass
        return result


def observed_paths(root: Path, cwd: Path, entries: list[dict]) -> list[str]:
    paths = set()
    for entry in entries:
        message = entry.get('message')
        content = message.get('content') if isinstance(message, dict) else None
        if not isinstance(content, list):
            continue
        for block in content:
            if not isinstance(block, dict) or block.get('type') != 'tool_use' or not isinstance(block.get('input'), dict):
                continue
            paths.update(path.name for path in _paths(root, cwd, block.get('name'), block['input']))
    return sorted(paths)[:MAX_REWIND_FILES]


def _normal_path(path: Path) -> Path:
    result = os.path.abspath(path)
    if os.name == 'nt':
        if result.startswith('\\\\?\\UNC\\'):
            result = '\\\\' + result[8:]
        elif result.startswith('\\\\?\\'):
            result = result[4:]
    return Path(result)


def _topic(root: Path, cwd: Path, value: Any) -> Path | None:
    if not isinstance(value, str) or not value or len(value) > 32768 or '\x00' in value:
        return None
    path = _normal_path(cwd / value)
    if path.parent == _normal_path(root) and len(path.name) <= 128 and TOPIC.fullmatch(path.name):
        return root / path.name
    return None


def _paths(root: Path, cwd: Path, tool: str, arguments: dict) -> list[Path]:
    if tool in {'Write', 'Edit', 'MultiEdit'}:
        raw = [arguments.get('file_path')]
        if tool == 'MultiEdit' and isinstance(arguments.get('edits'), list):
            raw += [item.get('file_path') for item in arguments['edits'] if isinstance(item, dict)]
    elif tool == 'Bash' and isinstance(arguments.get('command'), str):
        # An explicit literal gives us a candidate only. Never evaluate shell
        # syntax or infer the effects of programs, variables or substitutions.
        command = arguments['command'].replace('\\', '/')[:32768]
        prefixes = {_normal_path(root).as_posix().rstrip('/')}
        try:
            prefixes.add(Path(os.path.relpath(root, cwd)).as_posix())
        except ValueError:
            pass  # Separate Windows drives have no relative spelling.
        pattern = r'(?<![\w./-])(?:' + '|'.join(map(re.escape, sorted(prefixes))) + r')/([a-z0-9][a-z0-9._-]{0,124}\.md)(?![\w./-])'
        raw = [str(root / match.group(1)) for match in re.finditer(pattern, command, re.ASCII)]
    else:
        return []
    return list(dict.fromkeys(path for value in raw if (path := _topic(root, cwd, value)) is not None))[:MAX_PATHS + 1]


def _bytes(path: Path) -> bytes | None:
    try:
        before = path.lstat()
    except FileNotFoundError:
        return None
    if (not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or before.st_size > MAX_FILE
            or getattr(before, 'st_file_attributes', 0) & getattr(stat, 'FILE_ATTRIBUTE_REPARSE_POINT', 0)):
        raise ValueError('unsupported memory file')
    flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_NONBLOCK', 0) | getattr(os, 'O_BINARY', 0)
    with os.fdopen(os.open(path, flags), 'rb') as stream:
        opened = os.fstat(stream.fileno())
        if (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino) or opened.st_nlink != 1:
            raise ValueError('memory identity changed')
        data = stream.read(MAX_FILE + 1)
        after = os.fstat(stream.fileno())
    if len(data) > MAX_FILE or (after.st_size, after.st_mtime_ns) != (before.st_size, before.st_mtime_ns):
        raise ValueError('memory changed during read')
    return data


def _hash(data: bytes | None) -> str | None:
    return hashlib.sha256(data).hexdigest() if data is not None else None


@dataclass(frozen=True)
class Write:
    peer: Any
    tid: str
    turn: str
    call: str
    agent: str | None
    tool: str
    path: Path
    before: bytes | None
    write_id: str

    def evidence(self) -> dict:
        return {'threadId': self.tid, 'turnId': self.turn, 'callId': self.call, 'path': str(self.path)}


def _actual_bytes(write: Write, response: Any) -> bytes | None:
    if (not isinstance(response, dict) or response.get('userModified') is not False
            or 'originalFile' not in response
            or _topic(write.path.parent, write.path.parent, response.get('filePath')) != write.path):
        return None
    original = response['originalFile']
    if original is not None and not isinstance(original, str):
        return None
    if (None if original is None else original.encode('utf-8')) != write.before:
        return None
    if write.tool == 'Write':
        value = response.get('content')
        if (response.get('type') == ('create' if original is None else 'update') and isinstance(value, str)):
            return value.encode('utf-8')
    if write.tool == 'Edit' and isinstance(original, str) and response.get('structuredPatch'):
        old, new = response.get('oldString'), response.get('newString')
        replace_all = response.get('replaceAll')
        if isinstance(old, str) and old and isinstance(new, str) and type(replace_all) is bool:
            if (replace_all and old in original) or original.count(old) == 1:
                return original.replace(old, new, -1 if replace_all else 1).encode('utf-8')
    return None


class MemoryWrites:
    def __init__(self, server):
        self.server = server
        self.pending = {}
        self.fenced_roots = set()

    def initialize(self, peer, client: Any, caps: dict) -> None:
        root = directory(caps.get(CAPABILITY))
        if root is None or not isinstance(client, dict) or client.get('name') != 'cutex':
            return
        # Persist only the guard: reconnects or direct peers without the
        # capability cannot turn checkpoint rewinds back on for this state.
        self.server.store.db.execute('INSERT OR IGNORE INTO meta VALUES(?,?)', (GUARD_KEY, '1'))
        peer.memory_directory = root
        peer.memory_pause_on_rewind = caps[CAPABILITY].get('pauseOnRewind') is True
        if peer.memory_pause_on_rewind:
            self.fenced_roots.add(root)

    def disconnect(self, peer):
        for owner, result in list(self.pending.values()):
            if owner is peer and not result.done():
                result.set_result(None)

    def respond(self, peer, message) -> bool:
        request_id = message.get('id')
        if not isinstance(request_id, str) or not request_id.startswith(REQUEST_PREFIX):
            return False
        pending = self.pending.get(request_id)
        if pending and pending[0] is peer and not pending[1].done():
            pending[1].set_result(message.get('result') if 'error' not in message else None)
        return True

    async def _request(self, peer, method, params):
        if peer not in self.server.peers or not peer.ready or len(self.pending) >= MAX_TRACKED:
            return None
        request_id = REQUEST_PREFIX + identifier()
        response = asyncio.get_running_loop().create_future()
        self.pending[request_id] = (peer, response)
        try:
            async with asyncio.timeout(2):
                await peer.send({'id': request_id, 'method': f'cutex/memory/write/{method}', 'params': params})
                return await response
        except Exception:
            return None
        finally:
            self.pending.pop(request_id, None)

    async def begin(self, bridge, data, call_id: str, turn: str) -> bool:
        owners = [p for p in self.server.peers if p.ready and p.memory_directory is not None
                  and bridge.tid in p.subscriptions]
        arguments = data.get('tool_input')
        if not isinstance(arguments, dict):
            return True
        cwd = self.server.settings.workspace
        tool = data.get('tool_name')
        if len(owners) != 1:
            # A second claiming peer must not allow a known memory write to
            # slip past the first peer's barrier, including after disconnect.
            return not any(_paths(root, cwd, tool, arguments) for root in self.fenced_roots)
        peer = owners[0]
        fenced = peer.memory_pause_on_rewind or peer.memory_directory in self.fenced_roots
        paths = _paths(peer.memory_directory, cwd, tool, arguments)
        if not paths:
            return not any(_paths(root, cwd, tool, arguments) for root in self.fenced_roots if root != peer.memory_directory)
        if fenced and len(paths) > MAX_PATHS:
            return False
        if call_id in bridge.memory_calls:
            return not fenced or bool(bridge.memory_calls[call_id])
        if len(bridge.memory_calls) >= MAX_TRACKED:
            return not fenced
        agent = data.get('agent_id') or None
        opened = []

        async def track(path):
            try:
                before = _bytes(path)
            except (OSError, ValueError):
                return None
            params = {'threadId': bridge.tid, 'turnId': turn, 'callId': call_id, 'path': str(path),
                      'operation': 'create' if before is None else 'update'}
            if agent:
                params['subagentId'] = agent
            deadline = asyncio.get_running_loop().time() + MAX_HOLD_SECONDS
            while True:
                accepted = await self._request(peer, 'begin', params)
                write_id = accepted.get('writeId') if isinstance(accepted, dict) and accepted.get('tracked') is True else None
                if isinstance(write_id, str) and 0 < len(write_id) <= 512:
                    issued = Write(peer, bridge.tid, turn, call_id, agent, tool, path, before, write_id)
                    opened.append(issued)
                    # A legitimate write may have completed while this begin
                    # waited. Re-read for evidence; the host's registered
                    # before-image must still agree with the native callback.
                    try:
                        before = _bytes(path)
                    except (OSError, ValueError):
                        return None
                    return Write(peer, bridge.tid, turn, call_id, agent, tool, path, before, write_id)
                reason = accepted.get('reason') if isinstance(accepted, dict) else None
                if not fenced or reason not in (None, 'busy', 'memory_rewind_busy'):
                    return None
                if peer not in self.server.peers or asyncio.get_running_loop().time() >= deadline:
                    return None
                await asyncio.sleep(.25)

        bridge.memory_calls[call_id] = ()
        try:
            writes = tuple(write for write in await asyncio.gather(*(track(path) for path in paths[:MAX_PATHS])) if write)
        except asyncio.CancelledError:
            await asyncio.shield(self._release(opened, 'failed'))
            raise
        finally:
            bridge.memory_calls.pop(call_id, None)
        if fenced and len(writes) != len(paths):
            await self._release(opened, 'failed')
            return False
        registered = {write.write_id for write in writes}
        await self._release((write for write in opened if write.write_id not in registered), 'unknown')
        if writes:
            bridge.memory_calls[call_id] = writes
        return True

    async def reject(self, bridge, call_id):
        await self._release(bridge.memory_calls.pop(call_id, ()), 'failed')

    async def _release(self, writes, outcome):
        await asyncio.gather(*(self._request(write.peer, 'finish', {**write.evidence(), 'writeId': write.write_id,
            'outcome': outcome, 'beforeSha256': None, 'afterSha256': None}) for write in writes))

    async def finish(self, bridge, data, call_id):
        writes = bridge.memory_calls.get(call_id)
        if not writes or data.get('session_id') != bridge.sid or (data.get('agent_id') or None) != writes[0].agent:
            return
        event = data.get('hook_event_name')
        if event not in {'PostToolUse', 'PostToolUseFailure'} or data.get('tool_name') != writes[0].tool:
            return
        background = bridge.background_calls.get(call_id)
        binding = bridge.background.get(background) if background is not None else bridge.binding
        if not binding or writes[0].turn != binding[0] or (background is None and not bridge.callback_valid(data, call_id)):
            return
        del bridge.memory_calls[call_id]

        async def complete(write):
            outcome, before, after = 'unknown', None, None
            if event == 'PostToolUseFailure':
                outcome = 'failed'
            elif not write.agent:
                try:
                    expected = _actual_bytes(write, data.get('tool_response'))
                    if expected is not None and _bytes(write.path) == expected:
                        outcome, before, after = 'verified', _hash(write.before), _hash(expected)
                except (OSError, ValueError):
                    pass
            await self._request(write.peer, 'finish', {**write.evidence(), 'writeId': write.write_id,
                'outcome': outcome, 'beforeSha256': before, 'afterSha256': after})

        await asyncio.gather(*(complete(write) for write in writes))
