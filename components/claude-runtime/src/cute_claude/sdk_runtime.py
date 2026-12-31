"""Persistent SDK owner. No SDK object escapes to an RPC handler.

One owner task connects, sends queries/interrupts and disconnects. Its one child
reader consumes receive_messages() continuously, including while idle. A Result
ends a turn, not the connection. The Engine's worker only submits commands and
awaits receipts. Never cancel the owner to implement a routine turn interrupt.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sys
import tempfile
from contextlib import suppress
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
import time
from typing import Any, Awaitable, Callable
import uuid

from .model_catalog import parse_cli_version, reference_catalog, resolved_display
from .provider import ProviderError, TransportFailure
from .runtime_diagnostics import RuntimeDiagnostics
from .runtime_tasks import stop_outcome
from .subscription_auth import SubscriptionSetupError


# A turn Claude Code starts by itself (a background task's notification) has no
# adapter input. An input arriving while one streams waits for its Result, or for
# this long without a frame of it, so that none of its frames or its Result count
# for that input (docs/BUSY_DELIVERY.md, "Autonomous turns"). A notification
# gets the longer start window: its turn's first frame follows the model's
# first-token latency. The input never waits longer than the bound; it is then
# submitted anyway.
AUTONOMOUS_QUIET_SECONDS = 3.0
AUTONOMOUS_START_SECONDS = 10.0
AUTONOMOUS_WAIT_SECONDS = 120.0
EFFORT_RESOLUTION_WAIT_SECONDS = 8.0


def tool_results(message: Any) -> bool:
    """Whether a user frame carries tool results (a tool round of the turn)."""
    content = field(message, 'content')
    if not isinstance(content, list):
        inner = field(message, 'message')
        content = inner.get('content') if isinstance(inner, dict) else None
    return isinstance(content, list) and any(
        (block.get('type') if isinstance(block, dict) else type(block).__name__) in {'tool_result', 'ToolResultBlock'}
        for block in content)


def recovery_activity(message: Any) -> bool:
    return (message_type(message) in {'StreamEvent', 'stream_event', 'AssistantMessage', 'assistant',
            'UserMessage', 'user', 'ResultMessage', 'result', 'TaskStartedMessage', 'TaskProgressMessage',
            'TaskNotificationMessage', 'TaskUpdatedMessage', 'ConversationResetMessage'}
            or field(message, 'subtype') in {'hook_started', 'hook_response', 'compact_boundary'})


class TurnInterrupted(ProviderError):
    pass


class OutcomeUncertain(ProviderError):
    pass


# Thread property: digest of the `append` the thread's native session recorded.
PROMPT_RECORD = 'systemPromptRecord'


def prompt_digest(append: str) -> str:
    return hashlib.sha256(append.encode('utf-8')).hexdigest()


def note_recorded_prompt(store: Any, tid: str, digest: str | None) -> None:
    """The native session now records the system prompt with this `append`."""
    if digest is None:
        return
    props = store.thread_properties(tid)
    if (props.get(PROMPT_RECORD) or {}).get('digest') != digest:
        props[PROMPT_RECORD] = {'digest': digest}
        store.set_thread_properties(tid, props)


def system_prompt_option(store: Any, tid: str, append: str, resume: bool) -> tuple[dict, str]:
    """The SDK `system_prompt` for a new Claude Code process, and its `append` digest.

    Claude Code records a session's system prompt on its first request and sends
    that record on every later request and resume (`snapshot`, default on), even
    when a later launch passes another append (text or file), until a
    compaction re-records the launch's current prompt. A changed host prompt
    (harness text, runtime limits, instructions, auto mode) would otherwise never
    reach the model. So a resume whose `append` differs from the recorded one, or
    whose record is unknown (sessions from before claude-r21's fix), runs with
    `snapshot: false` (rendered fresh on every request; nothing is recorded); an
    unchanged one keeps the record and its prompt-cache prefix. Forks (Side
    chats, revert, session fork) copy the thread properties with the transcript,
    so they inherit the parent's record."""
    digest = prompt_digest(append)
    option = {'type': 'preset', 'preset': 'claude_code', 'append': append}
    if not resume:
        note_recorded_prompt(store, tid, digest)  # The first request records this prompt.
    elif (store.thread_properties(tid).get(PROMPT_RECORD) or {}).get('digest') != digest:
        option['snapshot'] = False
    return option, digest


def file_backed_system_prompt(option: dict, directory: Path, tid: str) -> tuple[dict, dict[str, str]]:
    """Keep the Claude preset/snapshot, moving only its append out of argv.

    SDK 0.2.175 passes extra_args through to its bundled CLI 2.1.314, whose
    --append-system-prompt-file reads UTF-8. The SDK still sends snapshot in
    initialize. The caller has the native-session lease before writing this
    per-thread file; forks have different thread IDs. Files remain available
    for the whole native process/subagent lifetime and are replaced on resume.
    """
    uuid.UUID(tid)
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    path = directory / f'{tid}.md'
    fd, temporary = tempfile.mkstemp(prefix='.append-', dir=directory)
    try:
        with os.fdopen(fd, 'wb') as out:
            out.write(option['append'].encode('utf-8'))
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary, path)
    finally:
        with suppress(FileNotFoundError):
            os.unlink(temporary)
    return {key: value for key, value in option.items() if key != 'append'}, {
        'append-system-prompt-file': str(path),
    }


def field(obj: Any, key: str, default: Any = None) -> Any:
    return obj.get(key, default) if isinstance(obj, dict) else getattr(obj, key, default)


def message_type(obj: Any) -> str:
    return obj.get('type', '') if isinstance(obj, dict) else type(obj).__name__


def safe_error(exc: BaseException, stage: str) -> ProviderError:
    """Do not expose SDK exception bodies: they may contain prompts or secrets."""
    if isinstance(exc, ProviderError):
        return exc
    if isinstance(exc, SubscriptionSetupError):
        return ProviderError(str(exc))
    kind = type(exc).__name__
    if stage in {'connect', 'receive', 'stream'} and isinstance(exc, (TimeoutError, ConnectionError)):
        failure = TransportFailure(f'Official Claude transport failed ({kind}); the input is not replayed.')
        failure.before_submission = stage == 'connect'
        return failure
    hint = ('Check the selected CLI and isolated official login.' if stage == 'connect'
            else 'Inspect the native session and tool journal; the input is not replayed.')
    return ProviderError(f'SDK {stage} failed ({kind}). {hint}')


def side_question_error(exc: BaseException) -> ProviderError:
    """A failed `side_question`, without its body. `unsupported`: this CLI does not know the subtype."""
    message = str(exc).lower()
    error = ProviderError(f'Claude Code side question failed ({type(exc).__name__})')
    error.error_class = type(exc).__name__
    error.unsupported = (any(word in message for word in ('unknown', 'unsupported', 'not supported', 'unrecognized'))
                         and any(word in message for word in ('subtype', 'side_question', 'control request')))
    # The SDK raises its timeout only after it wrote the request: the CLI may have sent it to the API.
    error.requested = 'control request timeout' in message
    return error


class NativeSessionLease:
    """Cooperative lock shared by adapters using the same account home + UUID.

    Not a lock on OAuth files; it does not prevent an unrelated native CLI user
    from manually resuming the same session. Never unlink an active lock file.
    """
    def __init__(self, config_dir: Path, sid: str):
        uuid.UUID(sid)
        directory = config_dir / '.cutex-session-locks'
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.file = open(directory / f'{sid}.lock', 'a+b')
        try:
            if __import__('os').name == 'nt':
                import msvcrt
                self.file.seek(0, 2)
                if self.file.tell() == 0:
                    self.file.write(b'0'); self.file.flush()
                self.file.seek(0)
                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.file.close()
            raise ProviderError('Another adapter owns this native session in the selected Claude config directory.') from None
        # The cooperative writer lock alone cannot prove that a child of a
        # crashed adapter exited. Retain one process occurrence in this same file.
        try:
            self.file.seek(0)
            raw = self.file.read(4097)
            if len(raw) > 1:
                previous = json.loads(raw[1:])
                pid = previous['pid']
                if self.process_stamp(pid) == previous['stamp']:
                    raise ProviderError(f'Prior native Claude process {pid} is still running; close that occurrence before resuming this session.')
        except BaseException:
            self.file.close()
            raise

    @staticmethod
    def process_stamp(pid: int) -> str | None:
        if sys.platform.startswith('linux'):
            try:
                raw = Path(f'/proc/{pid}/stat').read_text()
                fields = raw[raw.rfind(')') + 2:].split()
                if fields[0] == 'Z':
                    return None
                boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
                return boot + ':' + fields[19]
            except FileNotFoundError:
                return None
        if os.name == 'nt':
            import ctypes
            from ctypes import wintypes
            kernel = ctypes.WinDLL('kernel32', use_last_error=True)
            kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            kernel.OpenProcess.restype = wintypes.HANDLE
            kernel.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
            kernel.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
            kernel.CloseHandle.argtypes = [wintypes.HANDLE]
            handle = kernel.OpenProcess(0x1000, False, pid)
            if not handle:
                if ctypes.get_last_error() == 87:
                    return None
                raise ProviderError('Cannot inspect the prior native process occurrence.')
            try:
                code = wintypes.DWORD()
                if not kernel.GetExitCodeProcess(handle, ctypes.byref(code)):
                    raise ProviderError('Cannot inspect the prior native process state.')
                if code.value != 259:
                    return None
                times = [wintypes.FILETIME() for _ in range(4)]
                if not kernel.GetProcessTimes(handle, *(ctypes.byref(t) for t in times)):
                    raise ProviderError('Cannot inspect the native process creation time.')
                return f'{times[0].dwHighDateTime}:{times[0].dwLowDateTime}'
            finally:
                kernel.CloseHandle(handle)
        if sys.platform == 'darwin':
            # libproc PROC_PIDTBSDINFO: struct proc_bsdinfo (136 bytes); the
            # occurrence is pid + start time (seconds:microseconds since epoch).
            import ctypes
            import errno

            class BsdInfo(ctypes.Structure):
                _fields_ = [('flags', ctypes.c_uint32), ('status', ctypes.c_uint32),
                            ('xstatus', ctypes.c_uint32), ('pid', ctypes.c_uint32),
                            ('ppid', ctypes.c_uint32), ('ids', ctypes.c_uint32 * 6),
                            ('rfu', ctypes.c_uint32), ('comm', ctypes.c_char * 16),
                            ('name', ctypes.c_char * 32), ('nfiles', ctypes.c_uint32),
                            ('pgid', ctypes.c_uint32), ('pjobc', ctypes.c_uint32),
                            ('tdev', ctypes.c_uint32), ('tpgid', ctypes.c_uint32),
                            ('nice', ctypes.c_int32), ('start_sec', ctypes.c_uint64),
                            ('start_usec', ctypes.c_uint64)]

            libproc = ctypes.CDLL('/usr/lib/libproc.dylib', use_errno=True)
            libproc.proc_pidinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64,
                                             ctypes.c_void_p, ctypes.c_int]
            libproc.proc_pidinfo.restype = ctypes.c_int
            info = BsdInfo()
            size = ctypes.sizeof(info)
            got = libproc.proc_pidinfo(pid, 3, 0, ctypes.byref(info), size)
            if got != size:
                if ctypes.get_errno() == errno.ESRCH:
                    return None
                raise ProviderError('Cannot inspect the prior native process occurrence.')
            if info.status == 5:  # SZOMB
                return None
            return f'{info.start_sec}:{info.start_usec}'
        raise ProviderError('Native process occurrence checking requires Linux, macOS or Windows.')

    def record_process(self, pid: int) -> None:
        stamp = self.process_stamp(pid)
        if stamp is None:
            raise ProviderError('Native child exited before its process occurrence was saved.')
        self.file.seek(0)
        self.file.truncate()
        self.file.write(b'0' + json.dumps({'pid':pid,'stamp':stamp}).encode())
        self.file.flush()
        os.fsync(self.file.fileno())

    def close(self) -> None:
        self.file.close()


@dataclass
class Run:
    turn_id: str
    # A prompt string, or one streamed SDK user message (content blocks,
    # `client_composed`); see inputs.sdk_user_message.
    prompt: str | dict
    callback: Callable[[Any], Awaitable[None]]
    future: asyncio.Future
    interrupted: bool = False


async def one_message(message: dict):
    yield message


@dataclass
class Control:
    kind: str
    future: asyncio.Future | None = None
    turn_id: str | None = None
    model: str | None = None
    effort: str | None = None
    permission_mode: str | None = None
    arguments: dict | None = None
    fast: bool | None = None
    # Model / effort / fast mode go to the running child (live_settings); False = replace the child.
    live: bool = False
    defer_coupled: bool = False


@dataclass(frozen=True)
class PendingModelEffort:
    after_turn_id: str
    prior_model: str
    prior_effort: str | None


@dataclass
class Event:
    message: Any
    recovery_revision: int | None = None


@dataclass
class End:
    error: BaseException | None = None


class RuntimeOwner:
    def __init__(self, driver, engine, tid: str, session: dict):
        self.driver, self.engine, self.tid = driver, engine, tid
        self.session_id = session['session_id']
        self.resume = bool(session['attempted'])
        self.mailbox: asyncio.Queue = asyncio.Queue(maxsize=256)
        self.ready = asyncio.get_running_loop().create_future()
        # Observe otherwise-unawaited startup failures when a controller vanishes.
        self.ready.add_done_callback(self._observe)
        self.active: Run | None = None
        self.interrupt_waiters: list[asyncio.Future] = []
        self.cancelled_turns: set[str] = set()
        self.interrupt_deadline: float | None = None
        # Loop-time end of an autonomous turn's quiet window (None: none seen),
        # the inputs held behind it and when the first of them stops waiting.
        self.autonomous_until: float | None = None
        # A background task's notification seen while an adapter turn ran: Claude Code may
        # start its own notification turn right after that turn's Result (claude-r23).
        # Cleared when the turn's next model request must carry it (claude-r36):
        # `notice_drained` is a main-chain tool result after it.
        self.notified_in_turn = False
        self.notice_drained = False
        self.notification_held = False
        self.finishing_turn_id = None
        self.deferred: list[Run] = []
        self.deferred_until: float | None = None
        self.side_requests: set[asyncio.Task] = set()  # side_question replies being awaited
        self.client = self.bridge = self.reader = self.process = self.lease = None
        self.accepting = True
        self.state = 'starting'
        self.last_error: str | None = None
        self.connection_id = str(uuid.uuid4())
        self.connected_at: int | None = None
        self.identity_observed = False
        self.model_catalog: dict[str, str] = {}
        self.model_efforts: dict[str, list[str]] = {}
        self.resolved_models: dict[str, str] = {}
        self.resolved_model_display: dict[str, dict] = {}
        self.applied_effort: dict | None = None
        self.pending_model_effort: PendingModelEffort | None = None
        self.effort_resolution_deadline: float | None = None
        self.effort_resolution_unreported = False
        self.native_connection_generation = 1
        self.recovery_revision = 0
        self.recovery_arrivals = 0
        # A -> B -> A must not confirm A using evidence from before either change.
        self.model_selection_id = str(uuid.uuid4())
        self.process_exit_confirmed: bool | None = None
        self.reconnect_attempts = 0
        from .runtime_tasks import RuntimeTasks
        self.tasks = RuntimeTasks(engine, tid, self.session_id)
        self.diagnostics = RuntimeDiagnostics(engine, tid)
        self.task = asyncio.create_task(self._own(), name=f'claude-sdk-owner:{tid}')

    @staticmethod
    def _observe(future: asyncio.Future) -> None:
        if not future.cancelled():
            future.exception()

    def process_observation(self) -> tuple[int | None, int | None]:
        # SDK process handles may already be closed. Diagnostics must remain
        # readable after failure; an unreadable handle is not proof of exit.
        try:
            pid = getattr(self.process, 'pid', None)
        except (ValueError, OSError):
            pid = None
        try:
            code = getattr(self.process, 'returncode', None)
        except (ValueError, OSError):
            code = None
        return pid, code

    def snapshot(self) -> dict:
        pid, code = self.process_observation()
        return {'threadId': self.tid, 'sessionId': self.session_id,
                'model': self.engine.store.thread(self.tid)['model'], 'effort': self.engine.thread_effort(self.tid),
                'nativeConnectionGeneration': self.native_connection_generation,
                'connectionId': self.connection_id, 'state': self.state,
                'processId': pid if type(pid) is int else None,
                'processExitCode': code if type(code) is int else None,
                'processExitConfirmed': self.process_exit_confirmed,
                'connectedAtMs': self.connected_at, 'nativeIdentityObserved': self.identity_observed,
                'activeTurnId': self.active.turn_id if self.active else None,
                'lastError': self.last_error, 'automaticReconnect': True,
                'reconnectAttempts': self.reconnect_attempts,
                'pidObservation': 'sdk-private-diagnostic-only',
                'modelObservation': self.engine.model_status(self.tid),
                'reasoningResolution': self.applied_effort,
                'reasoningResolutionPending': self.effort_resolution_deadline is not None,
                'reasoningResolutionUnreported': self.effort_resolution_unreported,
                'modelResolution': {
                    'resolvedModels': self.resolved_models.copy(),
                    'resolvedModelDisplay': self.resolved_model_display.copy(),
                    'supportedEffortLevels': self.model_efforts.copy(),
                    'source': 'sdkHandshake',
                },
                'ownerTaskAlive': not self.task.done()}

    async def status(self, state: str) -> None:
        self.state = state
        await self.engine.emit(self.tid, 'claude/runtime/statusChanged', self.snapshot())

    async def submit(self, turn_id: str, prompt: str, callback) -> None:
        await asyncio.shield(self.ready)
        if not self.accepting or self.task.done():
            raise ProviderError('Runtime is not accepting input; explicitly start it again. No input was replayed.')
        future = asyncio.get_running_loop().create_future()
        future.add_done_callback(self._observe)
        await self.mailbox.put(Run(turn_id, prompt, callback, future))
        # Cancelling an RPC/Engine waiter must not cancel the SDK owner/future.
        try:
            await asyncio.shield(future)
        except asyncio.CancelledError:
            await self.interrupt(turn_id)
            raise

    async def read_metrics(self, kind: str) -> dict:
        if not self.ready.done() or self.task.done() or not self.accepting:
            raise ProviderError('Runtime metrics unavailable while offline or starting')
        future = asyncio.get_running_loop().create_future()
        await self.mailbox.put(Control(kind, future))
        # Cancelling this read cancels only its reply, not the runtime owner.
        return await asyncio.wait_for(future, timeout=4)

    async def side_question(self, question: str, timeout: float) -> dict:
        """Claude Code's `side_question` control request (cache_keepalive.py), idle or mid-turn.

        The owner loop hands it to the SDK like `get_usage`; the reply is awaited in its own task
        so the loop keeps draining events (a long wait must not stall the SDK reader).
        """
        if not self.ready.done() or self.task.done() or not self.accepting:
            raise ProviderError('Runtime is offline or starting; no side question was sent')
        future = asyncio.get_running_loop().create_future()
        future.add_done_callback(self._observe)
        await self.mailbox.put(Control('side_question', future, arguments={'question': question, 'timeout': timeout}))
        return await asyncio.shield(future)

    async def _cancel_side_requests(self) -> None:
        """Before the SDK child goes away: an unanswered side question fails instead of timing out."""
        for task in list(self.side_requests):
            task.cancel()
        await asyncio.gather(*self.side_requests, return_exceptions=True)

    async def _side_question(self, command: Control) -> None:
        args = command.arguments or {}
        try:
            result = await self.client._query._send_control_request(
                {'subtype': 'side_question', 'question': args['question'], 'history': []}, timeout=args['timeout'])
        except asyncio.CancelledError:
            if not command.future.done():
                command.future.set_exception(ProviderError('Runtime closed before the side question was answered'))
            raise
        except Exception as exc:
            if not command.future.done():
                command.future.set_exception(side_question_error(exc))
            return
        if not command.future.done():
            command.future.set_result(result if isinstance(result, dict) else {})

    async def control(self, kind: str, **arguments):
        if kind not in {'mcp_status', 'mcp_reconnect', 'mcp_toggle', 'task_list', 'task_stop', 'rewind_files',
                        'flag_settings', 'apply_inherited_effort'}:
            raise ProviderError('Unknown native runtime control operation')
        await asyncio.shield(self.ready)
        if not self.accepting or self.task.done():
            if kind == 'task_stop':
                return stop_outcome(self.tid, arguments['task_id'], 'refused', 'runtimeOffline')
            raise ProviderError('Runtime is offline; start it before using native controls')
        future = asyncio.get_running_loop().create_future()
        future.add_done_callback(self._observe)
        await self.mailbox.put(Control(kind, future, arguments=arguments))
        return await asyncio.shield(future)

    async def set_permission_mode(self, mode: str) -> str | None:
        await asyncio.shield(self.ready)
        if not self.accepting or self.task.done():
            raise ProviderError('Runtime is offline; start it before changing permissions')
        future = asyncio.get_running_loop().create_future()
        future.add_done_callback(self._observe)
        await self.mailbox.put(Control('permissions', future, permission_mode=mode))
        return await asyncio.shield(future)

    async def set_model(self, model: str) -> None:
        await asyncio.shield(self.ready)
        if not self.accepting or self.task.done():
            raise ProviderError('Runtime is offline; start it before changing model')
        future = asyncio.get_running_loop().create_future()
        future.add_done_callback(self._observe)
        await self.mailbox.put(Control('model', future, model=model))
        await asyncio.shield(future)

    async def set_model_effort(self, model: str, effort: str | None, fast: bool | None = None, *,
                               live: bool = False, defer_coupled: bool = False) -> str | None:
        await asyncio.shield(self.ready)
        if not self.accepting or self.task.done():
            raise ProviderError('Runtime is offline; start it before changing effort')
        future = asyncio.get_running_loop().create_future()
        future.add_done_callback(self._observe)
        await self.mailbox.put(Control('model_effort', future, model=model, effort=effort, fast=fast,
                                       live=live, defer_coupled=defer_coupled))
        return await asyncio.shield(future)

    async def interrupt(self, turn_id: str) -> None:
        if self.task.done():
            return
        future = asyncio.get_running_loop().create_future()
        await self.mailbox.put(Control('interrupt', future, turn_id))
        await asyncio.shield(future)

    async def close(self) -> dict:
        self.accepting = False
        if not self.task.done():
            await self.mailbox.put(Control('close'))
        # Do not wrap disconnect in asyncio.wait_for or task.cancel(): the
        # official transport warns raw asyncio cancellation can skip reaping.
        await asyncio.shield(self.task)
        return self.snapshot()

    def _live_flags(self, current: str, model: str, effort: str | None, fast: bool | None):
        inherited = self.applied_effort
        if (inherited is not None and inherited['requestedModel'] == model
                and (model == current or self.pending_model_effort) and effort is None):
            settings: dict = {'effortLevel': inherited['effort']}
        else:
            inherited = None
            settings = {'effortLevel': effort}
        if fast is not None:
            settings['fastMode'] = fast
        compaction = getattr(self.engine, 'compaction', None)
        env = compaction.switch_env(current, model) if compaction is not None else None
        if env:
            settings['env'] = env
        return settings, inherited

    async def _apply_live(self, command: Control) -> None:
        """Apply settings to the running child, possibly during a turn."""
        engine, tid = self.engine, self.tid
        current, effort = engine.store.thread(tid)['model'], engine.thread_effort(tid)
        if self.pending_model_effort or (command.defer_coupled and self.active
                and command.model != current and command.effort != effort):
            # Save the selected values for resume and successive patches.
            # The current SDK turn retains its own model and effort.
            engine.save_model_effort(tid, command.model, command.effort, command.fast)
            if self.pending_model_effort is None:
                inherited = self.applied_effort
                if effort is None and inherited and inherited['requestedModel'] == current:
                    effort = inherited['effort']
                self.pending_model_effort = PendingModelEffort(self.active.turn_id, current, effort)
            if command.effort is not None:
                self.effort_resolution_deadline = None
                self.effort_resolution_unreported = False
            if self.active or engine.store.turn(self.pending_model_effort.after_turn_id)['status'] == 'inProgress':
                command.future.set_result('nextTurn')
                await self.status(self.state)
            else:
                try:
                    await self._apply_pending_model_effort()
                except OutcomeUncertain as exc:
                    try:
                        await self._recover(exc)
                    except BaseException:
                        command.future.set_exception(exc)
                        raise
                command.future.set_result(None)
                await self.status('waiting')
            return
        settings, inherited = self._live_flags(current, command.model, command.effort, command.fast)
        stage = 'set_model'
        try:
            async with asyncio.timeout(self.driver.control_timeout):
                if command.model != current:
                    await self.client.set_model(command.model)
                    engine.save_model_effort(tid, command.model, effort)
                    self.model_selection_id = str(uuid.uuid4())
                stage = 'apply_flag_settings'
                await self.client._query._send_control_request({'subtype': 'apply_flag_settings', 'settings': settings})
        except TimeoutError:
            # The child may or may not have applied it: replace it, as a failed set_model does.
            error = safe_error(TimeoutError(), stage)
            command.future.set_exception(error)
            raise OutcomeUncertain(str(error)) from None
        except Exception as exc:
            # Claude Code answered with an error: nothing after `stage` was applied.
            command.future.set_exception(safe_error(exc, stage))
            return
        if command.fast is None:
            engine.save_model_effort(tid, command.model, command.effort)
        else:
            engine.save_model_effort(tid, command.model, command.effort, command.fast)
        self.applied_effort = inherited
        if command.effort is not None:
            self.effort_resolution_deadline = None
            self.effort_resolution_unreported = False
        command.future.set_result(None)
        if not self.active:
            await self.status('waiting')

    async def _apply_pending_model_effort(self) -> None:
        pending = self.pending_model_effort
        if pending is None:
            return
        engine, tid = self.engine, self.tid
        model = engine.store.thread(tid)['model']
        effort = engine.thread_effort(tid)
        settings, inherited = self._live_flags(pending.prior_model, model, effort, engine.thread_fast(tid))
        settings['model'] = model
        try:
            async with asyncio.timeout(self.driver.control_timeout):
                await self.client._query._send_control_request({'subtype': 'apply_flag_settings', 'settings': settings})
        except Exception:
            raise OutcomeUncertain('Claude Code did not confirm the selected model and effort. '
                                   'If automatic recovery fails, restart the Claude runtime.') from None
        self.pending_model_effort = None
        if pending.prior_model != model:
            self.model_selection_id = str(uuid.uuid4())
        self.applied_effort = inherited
        if effort is not None:
            self.effort_resolution_deadline = None
            self.effort_resolution_unreported = False

    async def model_effort_after_completion(self, turn_id: str) -> None:
        pending = self.pending_model_effort
        if pending and pending.after_turn_id == turn_id and self.accepting:
            await self.mailbox.put(Control('apply_completed_model_effort', turn_id=turn_id))

    async def _read(self) -> None:
        """The only application reader for this client. No ResultMessage break."""
        try:
            async for message in self.client.receive_messages():
                if recovery_activity(message):
                    self.recovery_arrivals += 1
                await self.mailbox.put(Event(message, self.recovery_arrivals))
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self.recovery_arrivals += 1
            await self.mailbox.put(End(exc))
        else:
            self.recovery_arrivals += 1
            await self.mailbox.put(End())

    def _check_identity(self, message: Any) -> None:
        sid = field(message, 'session_id')
        if message_type(message) in {'system', 'SystemMessage'}:
            sid = field(message, 'data', {}).get('session_id', sid)
        if sid and sid != self.session_id:
            raise OutcomeUncertain('Official SDK returned a different native session ID; no identity switch or replay.')
        if sid == self.session_id:
            self.identity_observed = True
        if message_type(message) in {'ConversationResetMessage', 'conversation_reset'}:
            raise OutcomeUncertain('Native conversation reset is not supported; explicitly inspect/create another thread.')

    def _observe_autonomous(self, message: Any, typ: str) -> None:
        """Track a turn Claude Code runs with no adapter turn active.

        Its stream frames, or a task notification (which starts one), open or
        extend the quiet window; its Result closes it. Subagent frames and rate
        limits never open it: they are routed by other means, not to an input.
        """
        from .runtime_tasks import TYPES
        if field(message, 'parent_tool_use_id'):
            return
        if self.active is not None:
            if TYPES.get(typ, field(message, 'subtype')) == 'task_notification':
                # A foreground task's notification starts no turn: its result
                # returns to the model inside this one (claude-r36).
                if self.tasks.background_notice(message):
                    self.notified_in_turn, self.notice_drained = True, False
            elif self.notified_in_turn and typ in {'UserMessage', 'user'} and tool_results(message):
                # Claude Code drains queued notifications into the request after a
                # tool round, so they reach the model in this turn. A replayed user
                # message is no such evidence.
                self.notice_drained = True
            elif self.notified_in_turn and self.notice_drained and typ in {
                    'StreamEvent', 'stream_event', 'AssistantMessage', 'assistant'}:
                # That request runs: the notification is folded into this turn.
                self.notified_in_turn = self.notice_drained = False
            return
        if typ in {'ResultMessage', 'result'}:
            self.autonomous_until = None
            return
        if typ in {'StreamEvent', 'stream_event', 'AssistantMessage', 'assistant', 'UserMessage', 'user'}:
            window = AUTONOMOUS_QUIET_SECONDS
        elif TYPES.get(typ, field(message, 'subtype')) == 'task_notification':
            window = AUTONOMOUS_START_SECONDS
        elif self.autonomous_until is not None and typ not in {'RateLimitEvent', 'rate_limit_event'}:
            window = AUTONOMOUS_QUIET_SECONDS
        else:
            return
        until = asyncio.get_running_loop().time() + window
        self.autonomous_until = max(until, self.autonomous_until or until)

    def _due_deferred(self) -> Run | None:
        """The next held input once the autonomous turn ended or the bound passed."""
        if not self.deferred:
            return None
        now = asyncio.get_running_loop().time()
        if self.effort_resolution_deadline is not None:
            return None
        if self.autonomous_until is not None and now >= self.autonomous_until:
            self.autonomous_until = None
        if self.autonomous_until is not None:
            if now < self.deferred_until:
                return None
            print(f'claude runtime {self.tid}: an autonomous Claude Code turn still streams after '
                  f'{AUTONOMOUS_WAIT_SECONDS:g} s; submitting the waiting input anyway', file=sys.stderr)
        run = self.deferred.pop(0)
        self.deferred_until = (now + AUTONOMOUS_WAIT_SECONDS) if self.deferred else None
        return run

    async def _expire_effort_resolution(self) -> None:
        deadline = self.effort_resolution_deadline
        if deadline is None or asyncio.get_running_loop().time() < deadline:
            return
        self.effort_resolution_deadline = None
        self.effort_resolution_unreported = True
        print(f'claude runtime {self.tid}: generation {self.native_connection_generation} '
              f'effort resolution timed out after {EFFORT_RESOLUTION_WAIT_SECONDS:g}s; '
              'using this child\'s default effort until host resolution succeeds', file=sys.stderr)
        await self.status(self.state)

    def _fail_deferred(self, error: BaseException) -> None:
        for run in self.deferred:
            if not run.future.done():
                run.future.set_exception(error)
        self.deferred.clear()
        self.deferred_until = None

    async def _publish_notification_hold(self):
        held = bool(self.deferred and self.autonomous_until is not None)
        if held == self.notification_held:
            return
        self.notification_held = held
        active = self.engine.store.db.execute("SELECT 1 FROM turns WHERE thread_id=? AND state='inProgress'", (self.tid,)).fetchone()
        flags = getattr(self.engine, 'active_flags', lambda tid: ['heldByNotification'] if held else [])(self.tid)
        await self.engine.emit(self.tid, 'thread/status/changed', {
            'threadId': self.tid, 'status': {'type': 'active', 'activeFlags': flags} if active else {'type': 'idle'}})

    async def _event(self, message: Any, recovery_revision: int | None = None) -> None:
        self._check_identity(message)
        typ = message_type(message)
        if recovery_revision is None:
            self.recovery_arrivals += int(recovery_activity(message))
            recovery_revision = self.recovery_arrivals
        self.recovery_revision = recovery_revision
        checkpoint = getattr(self.engine, 'checkpoints', {}).get(self.active.turn_id) if self.active else None
        if checkpoint is not None:
            checkpoint.observe(message)
        if self.active and (field(message, 'subtype') in {'hook_started', 'hook_response'}
                            or typ in {'TaskStartedMessage', 'TaskProgressMessage', 'TaskNotificationMessage'}):
            # These events bypass the ordinary turn callback, but may describe
            # effects that make a silent-turn retry unsafe.
            self.engine.retry_blocked.add(self.active.turn_id)
        if typ in {'SystemMessage', 'system', 'HookEventMessage'}:
            if self.active and self.active.interrupted and field(message, 'subtype') == 'hook_started':
                return
            if await self.diagnostics.settings_or_hook(message):
                return
        self._observe_autonomous(message, typ)
        await self._publish_notification_hold()
        if await self.tasks.observe(message, self.active.turn_id if self.active else None):
            return
        # Subagent text and reasoning must never become the parent's reply.
        # Native hooks still enforce the same tool/permission policy for children.
        if field(message, 'parent_tool_use_id'):
            subagents = getattr(self.engine, 'subagents', None)
            if subagents is not None:
                await subagents.observe(message)
            return
        if typ in {'SystemMessage', 'system'} and field(message, 'subtype') == 'init':
            names = field(message, 'data', {}).get('tools')
            if isinstance(names, list):
                self.engine.native_tool_inventory[self.tid] = [name[:200] for name in names[:512] if isinstance(name, str)]
        if typ in {'RateLimitEvent', 'rate_limit_event'}:
            row = self.engine.rate_limits.observe(message)
            if row is not None:
                snapshot = self.engine.rate_limits.response()
                await self.engine.emit(self.tid, 'account/rateLimits/updated', {'rateLimits': snapshot['rateLimits']})
            return
        # Compaction re-records the system prompt this process was launched with.
        if typ in {'SystemMessage', 'system'} and field(message, 'subtype') == 'compact_boundary':
            note_recorded_prompt(self.engine.store, self.tid, getattr(self.bridge, 'prompt_digest', None))
        # A compaction boundary inside a running turn (/compact or auto-compact)
        # belongs to that turn's timeline.
        if (typ in {'SystemMessage', 'system'} and field(message, 'subtype') == 'compact_boundary'
                and self.active and not self.active.interrupted):
            await self.active.callback(message)
            return
        terminal = typ in {'ResultMessage', 'result'}
        if terminal and field(message, 'session_id') == self.session_id:
            await self.diagnostics.clear_hooks()
        # Background/status events are session-scoped, never guessed to belong
        # to the next user turn. Do not save their raw text or data in diagnostics.
        ordinary = {'StreamEvent', 'stream_event', 'AssistantMessage', 'assistant', 'UserMessage', 'user', 'ResultMessage', 'result'}
        if typ not in ordinary or not self.active:
            await self.engine.emit(self.tid, 'claude/runtime/event', {
                'threadId': self.tid, 'sessionId': self.session_id,
                'connectionId': self.connection_id, 'kind': typ[:80],
                'whileIdle': self.active is None, 'rawContentRetained': False,
                'status': field(message, 'status') if field(message, 'status') in
                    {'running', 'completed', 'failed', 'stopped', 'cancelled'} else None})
            return
        active = self.active
        if typ in {'AssistantMessage','assistant','UserMessage','user'}:
            await self.bridge.native.message(message)
        if terminal:
            if field(message, 'session_id') != self.session_id:
                raise OutcomeUncertain('Terminal result omitted the bound native session ID.')
            boundary_error = None
            success = (not field(message, 'is_error') and field(message, 'subtype') == 'success'
                       and field(message, 'terminal_reason') in (None, 'completed'))
            if self.pending_model_effort and (success or active.interrupted):
                # Send the pair as soon as the CLI proves this turn ended.
                # The CLI can start an autonomous wake before acknowledging it.
                try:
                    await self._apply_pending_model_effort()
                except OutcomeUncertain as exc:
                    boundary_error = exc
            if checkpoint is not None:
                from .queue_recovery import owner_stamp
                checkpoint.empty_terminal_stamp = owner_stamp(self)
            # Close tool-context admission before callbacks emit/await receipts.
            # A late PostToolUse cannot claim another input at the turn boundary.
            self.bridge.accepting = False
            self.finishing_turn_id = active.turn_id
            await self.engine.busy_delivery.context_receipts.flush(self.tid, active.turn_id)
            await self.engine.busy_delivery.context_receipts.close(self.tid)
            try:
                await active.callback(message)
            except ProviderError:
                if not active.interrupted:
                    raise
            if checkpoint is not None:
                checkpoint.terminal(self, message)
            await self.bridge.end_turn()
            self.active = None
            if self.notified_in_turn:
                # The next input waits like after an idle notification (start window).
                self.notified_in_turn = self.notice_drained = False
                self.autonomous_until = asyncio.get_running_loop().time() + AUTONOMOUS_START_SECONDS
            self.reconnect_attempts = 0
            self.interrupt_deadline = None
            await self.status('waiting')
            if not active.future.done():
                if active.interrupted:
                    active.future.set_exception(TurnInterrupted('Turn interrupted; terminal result drained, client retained.'))
                else:
                    active.future.set_result(None)
            self._complete_interrupts()
            if boundary_error is not None:
                await self._recover(boundary_error)
        else:
            await active.callback(message)

    def _complete_interrupts(self) -> None:
        for future in self.interrupt_waiters:
            if not future.done(): future.set_result(None)
        self.interrupt_waiters.clear()

    async def _command(self, command: Run | Control, released: bool = False) -> bool:
        if isinstance(command, Run):
            if command.turn_id in self.cancelled_turns:
                self.cancelled_turns.discard(command.turn_id)
                command.future.set_exception(TurnInterrupted('Interrupted before query submission.'))
                return True
            if self.active or not self.accepting:
                command.future.set_exception(ProviderError('Runtime busy or closing; request was not submitted.'))
                return True
            # Hold, not reject: the owner loop submits it when the autonomous
            # turn ends. Inputs already held keep their order.
            if not released and (self.effort_resolution_deadline is not None
                                 or self.autonomous_until is not None or self.deferred):
                if not self.deferred:
                    self.deferred_until = asyncio.get_running_loop().time() + AUTONOMOUS_WAIT_SECONDS
                self.deferred.append(command)
                await self._publish_notification_hold()
                return True
            self.autonomous_until = None
            await self._publish_notification_hold()
            pending = self.pending_model_effort
            if pending and pending.after_turn_id != command.turn_id:
                try:
                    await self._apply_pending_model_effort()
                except OutcomeUncertain as exc:
                    command.future.set_exception(ProviderError(f'{exc} The input was not sent.'))
                    await self._recover(exc)
                    return True
            checkpoint = getattr(self.engine, 'checkpoints', {}).get(command.turn_id)
            if checkpoint is not None and checkpoint.pending_note is not None and not checkpoint.stable(self):
                command.future.set_exception(ProviderError('Continuation checkpoint changed; no request was submitted.'))
                return True
            queue_retry = checkpoint is not None and getattr(checkpoint, 'queue_retry', False)
            if queue_retry:
                from .queue_recovery import QueueRetryHeld, verified_receipt
                if (not checkpoint.queue_authorized and not await verified_receipt(self.engine, self.tid, command.turn_id, checkpoint.queue_receipt, self)) or checkpoint.live_effects(self) or self.recovery_arrivals != self.recovery_revision:
                    command.future.set_exception(QueueRetryHeld('New runtime activity arrived; the original input stays queued for Resume.'))
                    return True
                checkpoint.queue_revision = self.recovery_arrivals
            self.engine.metrics.context.pop(self.tid, None)
            refresh_roles = getattr(self.client, 'refresh_roles_before_turn', None)
            if refresh_roles is not None:
                await refresh_roles()
            self.active = command
            self.finishing_turn_id = None
            async with self.bridge.catalog_lock:
                self.bridge.begin_turn(command.turn_id)
            if checkpoint is not None and checkpoint.pending_note is not None:
                self.bridge.native.turn_diff = checkpoint.prior_diff
            await self.status('working')
            if checkpoint is not None and checkpoint.pending_note is not None and (
                    self.engine.closing or self.tid in self.engine.offline_threads
                    or command.turn_id in self.cancelled_turns
                    or self.engine.tool_gate.closed(self.tid)
                    or self.recovery_arrivals != checkpoint.snapshot[2]):
                await self.bridge.end_turn()
                self.active = None
                command.future.set_exception(TurnInterrupted('Continuation stopped before query submission.'))
                await self.status('waiting')
                return True
            if queue_retry and (self.engine.closing or self.tid in self.engine.offline_threads
                    or command.turn_id in self.cancelled_turns or self.engine.tool_gate.closed(self.tid)
                    or self.recovery_arrivals != checkpoint.queue_revision or checkpoint.live_effects(self)
                    or (not checkpoint.queue_authorized and not await verified_receipt(self.engine, self.tid, command.turn_id, checkpoint.queue_receipt, self))):
                from .queue_recovery import QueueRetryHeld
                await self.bridge.end_turn()
                self.active = None
                command.future.set_exception(QueueRetryHeld('Retry stopped before submission; the original input stays queued for Resume.'))
                await self.status('waiting')
                return True
            # Native UUID was allocated durably before connect; attempted means
            # "may have reached query", not a model-persisted delivery receipt.
            self.engine.store.db.execute('UPDATE sdk_sessions SET attempted=1 WHERE thread_id=?', (self.tid,))
            try:
                async with asyncio.timeout(self.engine.settings.api_timeout):
                    prompt = command.prompt
                    if queue_retry:
                        from .queue_recovery import dispatch_probe
                        dispatch_probe(self.engine.store, command.turn_id, 'dispatching')
                    await self.client.query(one_message(prompt) if isinstance(prompt, dict) else prompt)
                    if queue_retry:
                        dispatch_probe(self.engine.store, command.turn_id, 'submitted')
                    if checkpoint is not None:
                        await checkpoint.submitted()
            except BaseException as exc:
                raise OutcomeUncertain(str(safe_error(exc, 'query'))) from None
            return True
        if command.kind in {'mcp_status', 'mcp_reconnect', 'mcp_toggle', 'task_list', 'task_stop', 'rewind_files', 'flag_settings', 'apply_inherited_effort'}:
            args = command.arguments or {}
            try:
                if command.kind in {'mcp_reconnect', 'mcp_toggle', 'rewind_files'} and (
                        self.active or self.engine.store.user_turn_busy(self.tid)):
                    raise ProviderError('Finish or interrupt the turn before changing native runtime state')
                if command.kind == 'task_list':
                    result = self.tasks.snapshot()
                else:
                    async with asyncio.timeout(self.driver.control_timeout):
                        if command.kind == 'mcp_status':
                            result = await self.client.get_mcp_status()
                        elif command.kind == 'mcp_reconnect':
                            result = await self.client.reconnect_mcp_server(args['server_name'])
                        elif command.kind == 'mcp_toggle':
                            result = await self.client.toggle_mcp_server(args['server_name'], args['enabled'])
                        elif command.kind == 'flag_settings':
                            # Claude Code's `apply_flag_settings` control request (persistent
                            # allow rules changed in cutex). Python 0.2.166 has no public wrapper;
                            # a runtime that refuses it applies the rules at its next start.
                            result = await self.client._query._send_control_request(
                                {'subtype': 'apply_flag_settings', 'settings': args['settings']})
                        elif command.kind == 'apply_inherited_effort':
                            model = self.engine.store.thread(self.tid)['model']
                            if (args['model'] != model or args['connection_id'] != self.connection_id
                                    or args['generation'] != self.native_connection_generation
                                    or self.engine.thread_effort(self.tid) is not None or self.active):
                                raise ProviderError('Claude inherited effort configuration changed')
                            effort = args['effort']
                            previous = self.applied_effort
                            if not self.pending_model_effort and (effort is not None or previous is not None):
                                await self.client._query._send_control_request({
                                    'subtype': 'apply_flag_settings', 'settings': {'effortLevel': effort}})
                            self.applied_effort = {
                                'requestedModel': model,
                                'resolvedModel': self.resolved_models.get(model),
                                'effort': effort,
                            }
                            self.effort_resolution_deadline = None
                            self.effort_resolution_unreported = False
                            result = self.applied_effort
                        elif command.kind == 'task_stop':
                            try:
                                if args.get('expected_connection_id', self.connection_id) != self.connection_id:
                                    raise ProviderError('Runtime owner changed before stop')
                                self.tasks.require_running(args['task_id'])
                            except ProviderError:
                                result = stop_outcome(self.tid, args['task_id'], 'refused', 'taskNotRunning')
                            else:
                                subagents = getattr(self.engine, 'subagents', None)
                                if subagents is not None:
                                    subagents.stop_requested(self.tid, self.session_id, args['task_id'])
                                try:
                                    await self.client.stop_task(args['task_id'])
                                except Exception:
                                    # SDK errors may follow a successful write. They do not
                                    # distinguish a native refusal from a lost reply.
                                    result = stop_outcome(self.tid, args['task_id'], 'unknown', 'stopUnconfirmed')
                                else:
                                    result = stop_outcome(self.tid, args['task_id'], 'accepted', 'sdkAcknowledged')
                        else:
                            result = await self.client.rewind_files(args['user_message_id'])
                command.future.set_result(result)
            except Exception as exc:
                command.future.set_exception(safe_error(exc, command.kind))
            return True
        if command.kind == 'side_question':
            if command.future.done():
                return True
            if not self.accepting or self.client is None:
                command.future.set_exception(ProviderError('Runtime is closing; no side question was sent'))
                return True
            task = asyncio.create_task(self._side_question(command), name=f'claude-sdk-side-question:{self.tid}')
            self.side_requests.add(task)
            task.add_done_callback(self.side_requests.discard)
            return True
        if command.kind in {'context_usage', 'plan_usage'}:
            if command.future.done():
                return True
            try:
                async with asyncio.timeout(3):
                    if command.kind == 'context_usage':
                        result = await self.client.get_context_usage()
                    else:
                        # Official TypeScript SDK's experimental get_usage wire API.
                        # Python 0.2.166 still has no public wrapper; isolate this bridge here.
                        result = await self.client._query._send_control_request({'subtype': 'get_usage'})
                if not command.future.done():
                    command.future.set_result(result)
            except Exception as exc:
                if not command.future.done():
                    command.future.set_exception(ProviderError(f'Metrics unavailable ({type(exc).__name__})'))
            return True
        if command.kind == 'apply_completed_model_effort':
            pending = self.pending_model_effort
            if pending and pending.after_turn_id == command.turn_id and not self.active and self.accepting:
                # Error results may lead to a same-turn retry. The engine asks
                # for this control only once that logical turn has finished.
                try:
                    await self._apply_pending_model_effort()
                except OutcomeUncertain as exc:
                    await self._recover(exc)
                else:
                    await self.status('waiting')
            return True
        if command.kind == 'model_effort' and command.live:
            if not self.accepting:
                command.future.set_exception(ProviderError('Runtime is offline; start it before changing effort'))
                return True
            await self._apply_live(command)
            return True
        if command.kind == 'model_effort':
            if self.active or not self.accepting or self.engine.store.user_turn_busy(self.tid):
                command.future.set_exception(ProviderError('Finish or interrupt the current turn before changing effort'))
                return True
            try:
                # Keep this owner and its native UUID/lease. Only replace the
                # SDK child, in its owning task, after confirmed idle teardown.
                self.bridge.revoke()
                await self.bridge.cancel_tools()
                self.reader.cancel()
                await asyncio.gather(self.reader, return_exceptions=True)
                await self._cancel_side_requests()
                await self.client.disconnect()
                if self.process is None or self.process.returncode is None:
                    raise ProviderError('Prior Claude child exit is unverified; effort was not changed')
                await self.bridge.end_turn()
                await self.tasks.lost('The Claude runtime restarted to change the model or effort while it ran.')
                queued = []
                while not self.mailbox.empty():
                    item = self.mailbox.get_nowait()
                    if not isinstance(item, (Event, End)):
                        queued.append(item)
                for item in queued:
                    self.mailbox.put_nowait(item)
                if command.fast is None:
                    self.engine.save_model_effort(self.tid, command.model, command.effort)
                else:
                    self.engine.save_model_effort(self.tid, command.model, command.effort, command.fast)
                session = self.engine.session(self.tid)
                self.resume = bool(session['attempted'])
                self.client, self.bridge = await self.driver.make_client(self.engine, self.tid, self.session_id, self.resume)
                self.process = None
                async with asyncio.timeout(self.driver.connect_timeout):
                    await self.client.connect()
                self.process = getattr(getattr(self.client, '_transport', None), '_process', None)
                if self.process is not None:
                    self.lease.record_process(self.process.pid)
                await self.restore_model_handshake()
                self.native_connection_generation += 1
                self.connected_at = int(time.time() * 1000)
                # The replaced child's autonomous turn ended with it.
                self.autonomous_until = None
                self.notified_in_turn = self.notice_drained = False
                self.reader = asyncio.create_task(self._read(), name=f'claude-sdk-reader:{self.tid}')
                await self.status('waiting')
                command.future.set_result(None)
            except BaseException as exc:
                error = safe_error(exc, 'reconnect-for-effort')
                if not command.future.done():
                    command.future.set_exception(error)
                raise OutcomeUncertain(str(error)) from None
            return True
        if command.kind == 'permissions':
            # Also while a turn runs (Claude Code's shift+tab): the control
            # request is answered by the live native session.
            if not self.accepting:
                command.future.set_exception(ProviderError('Runtime is offline; start it before changing permissions'))
                return True
            try:
                async with asyncio.timeout(self.driver.control_timeout):
                    receipt = await self.client.set_permission_mode(command.permission_mode)
                actual = receipt.get('mode') if isinstance(receipt, dict) else None
                if receipt is None:
                    with suppress(PackageNotFoundError):
                        installed = parse_cli_version(version('claude-agent-sdk'))
                        if installed is not None and tuple(map(int, installed.split('.'))) < (0, 2, 201):
                            actual = command.permission_mode
                command.future.set_result(actual)
            except Exception as exc:
                command.future.set_exception(safe_error(exc, 'set_permission_mode'))
            return True
        if command.kind == 'model':
            if self.active or not self.accepting:
                command.future.set_exception(ProviderError('Finish or interrupt the current turn before changing model'))
                return True
            try:
                async with asyncio.timeout(self.driver.control_timeout):
                    await self.client.set_model(command.model)
                self.engine.store.set_thread_model(self.tid, command.model)
                self.model_selection_id = str(uuid.uuid4())
                command.future.set_result(None)
                await self.status('waiting')
            except BaseException as exc:
                error = safe_error(exc, 'set_model')
                if not command.future.done(): command.future.set_exception(error)
                raise OutcomeUncertain(str(error)) from None
            return True
        if command.kind == 'close':
            return False
        if command.kind == 'interrupt':
            held = next((run for run in self.deferred if run.turn_id == command.turn_id), None)
            if held is not None:
                self.deferred.remove(held)
                if not self.deferred:
                    self.deferred_until = None
                await self._publish_notification_hold()
                held.future.set_exception(TurnInterrupted('Interrupted before query submission.'))
                if command.future and not command.future.done(): command.future.set_result(None)
                return True
            if not self.active:
                # Race: Engine claimed a turn but run() is still waiting on
                # connect. The queued command must not later submit that turn.
                self.cancelled_turns.add(command.turn_id)
                if command.future and not command.future.done(): command.future.set_result(None)
                return True
            if command.turn_id != self.active.turn_id:
                if command.future and not command.future.done(): command.future.set_result(None)
                return True
            if command.future: self.interrupt_waiters.append(command.future)
            if self.active.interrupted:
                return True
            self.active.interrupted = True
            self.bridge.revoke()
            await self.diagnostics.clear_hooks()
            await self.status('interrupting')
            await self.bridge.cancel_tools()
            try:
                async with asyncio.timeout(self.driver.control_timeout):
                    await self.client.interrupt()
            except BaseException as exc:
                raise OutcomeUncertain(str(safe_error(exc, 'interrupt'))) from None
            self.interrupt_deadline = asyncio.get_running_loop().time() + self.driver.interrupt_timeout
            return True
        raise ProviderError('Unknown runtime control operation.')

    async def _recover(self, failure: BaseException) -> None:
        """Replace a failed child, never a submitted prompt, under the same lease.

        Only one consecutive recovery is attempted. A successful terminal result
        resets this budget; an immediately dying replacement cannot spin forever.
        The logical connection ID stays stable for Cutex's observation binding.
        """
        if self.active and self.engine.open_tools.get(self.active.turn_id):
            failure.tool_effects_uncertain = True
        if not self.accepting or self.reconnect_attempts >= 1:
            raise failure
        self.reconnect_attempts += 1
        self.last_error = str(failure)[:512]
        self.bridge.accepting = False
        if self.active:
            self.finishing_turn_id = self.active.turn_id
        await self.diagnostics.clear()
        await self.status('reconnecting')
        if self.active:
            await self.engine.busy_delivery.context_receipts.flush(self.tid, self.active.turn_id)
        await self.engine.busy_delivery.context_receipts.close(self.tid)
        self.bridge.revoke()
        await self.bridge.cancel_tools()
        self.reader.cancel()
        await asyncio.gather(self.reader, return_exceptions=True)
        await self._cancel_side_requests()
        if self.process is None:
            self.process = getattr(getattr(self.client, '_transport', None), '_process', None)
        await self.client.disconnect()
        if self.process is None or self.process_observation()[1] is None:
            raise OutcomeUncertain('Prior native child exit is unverified; supervised reconnect refused, input not replayed.')
        self.process_exit_confirmed = True
        await self.bridge.end_turn()
        # Background subagents and commands ended with the child (claude-r23).
        await self.tasks.lost('The Claude Code process ended and was restarted while it ran.')
        self.tasks.disconnected()
        if not self.accepting:
            raise failure
        # Reader frames from the dead generation can never finish a new turn.
        # Inputs already queued in this mailbox are failed, never replayed.
        self._fail_deferred(failure)
        self.autonomous_until = None
        await self._publish_notification_hold()
        self.notified_in_turn = self.notice_drained = False
        controls = []
        while not self.mailbox.empty():
            pending = self.mailbox.get_nowait()
            if isinstance(pending, Run):
                if not pending.future.done(): pending.future.set_exception(failure)
            elif isinstance(pending, Control):
                controls.append(pending)
        for pending in controls:
            self.mailbox.put_nowait(pending)
        session = self.engine.session(self.tid)
        self.resume = bool(session['attempted'])
        self.client, self.bridge = await self.driver.make_client(self.engine, self.tid, self.session_id, self.resume)
        self.process = None
        self.process_exit_confirmed = None
        async with asyncio.timeout(self.driver.connect_timeout):
            await self.client.connect()
        self.process = getattr(getattr(self.client, '_transport', None), '_process', None)
        if self.process is None:
            raise OutcomeUncertain('Replacement child has no observable process; refusing an unleased writer.')
        self.lease.record_process(self.process.pid)
        # Replacement launch already uses the saved selection.
        self.pending_model_effort = None
        await self.restore_model_handshake()
        self.process_exit_confirmed = None
        self.native_connection_generation += 1
        self.connected_at = int(time.time() * 1000)
        self.identity_observed = False
        self.reader = asyncio.create_task(self._read(), name=f'claude-sdk-reader:{self.tid}')
        active, self.active = self.active, None
        self.interrupt_deadline = None
        await self.status('waiting')
        if active and not active.future.done():
            active.future.set_exception(failure)
        self._complete_interrupts()

    async def restore_model_handshake(self) -> None:
        previous, self.applied_effort = self.applied_effort, None
        async with asyncio.timeout(self.driver.control_timeout):
            await self.read_model_handshake()
            model = self.engine.store.thread(self.tid)['model']
            if self.engine.thread_effort(self.tid) is not None:
                self.effort_resolution_deadline = None
                self.effort_resolution_unreported = False
                return
            if previous is None:
                return
            target = self.resolved_models.get(model)
            effort = previous['effort']
            levels = self.model_efforts.get(model, self.model_efforts.get(target))
            if (previous['requestedModel'] != model or target != previous['resolvedModel']
                    or (effort is not None and levels is not None and effort not in levels)):
                self.effort_resolution_deadline = (
                    asyncio.get_running_loop().time() + EFFORT_RESOLUTION_WAIT_SECONDS)
                return
            # The owner finishes this control before it can dequeue a query.
            if effort is not None:
                await self.client._query._send_control_request({
                    'subtype': 'apply_flag_settings', 'settings': {'effortLevel': effort}})
            self.applied_effort = previous

    async def read_model_handshake(self) -> None:
        # Evidence belongs to the current child, even when it reports no model information.
        self.model_catalog.clear()
        self.model_efforts.clear()
        self.resolved_models.clear()
        self.resolved_model_display.clear()
        info_method = getattr(self.client, 'get_server_info', None)
        if info_method is None:
            return
        info = await info_method()
        models = info.get('models') if isinstance(info, dict) else None
        if not isinstance(models, list):
            return
        for model in models[:128]:
            if not isinstance(model, dict):
                continue
            value = model.get('value')
            label = model.get('displayName', value)
            if not (isinstance(value, str) and 0 < len(value) <= 256
                    and isinstance(label, str) and 0 < len(label) <= 256
                    and not any(ord(c) < 32 for c in value + label)):
                continue
            self.model_catalog[value] = label
            resolved = model.get('resolvedModel')
            if isinstance(resolved, str) and 0 < len(resolved) <= 200 and not any(
                    ch.isspace() or ord(ch) < 32 for ch in resolved):
                self.resolved_models[value] = resolved
            levels = model.get('supportedEffortLevels')
            if isinstance(levels, list):
                self.model_efforts[value] = [
                    x for x in levels if isinstance(x, str) and x in {'low', 'medium', 'high', 'xhigh', 'max'}
                ]
        if self.resolved_models:
            with suppress(OSError, ValueError, KeyError, TypeError):
                rows = {row['id']: row for row in reference_catalog()['models']}
                for target in set(self.resolved_models.values()):
                    if display := resolved_display(rows, target):
                        self.resolved_model_display[target] = display

    async def _own(self) -> None:
        failure: BaseException | None = None
        stage = 'connect'
        connected = False
        connect_attempted = False
        try:
            self.lease = NativeSessionLease(self.driver.config_dir, self.session_id)
            self.client, self.bridge = await self.driver.make_client(self.engine, self.tid, self.session_id, self.resume)
            connect_attempted = True
            async with asyncio.timeout(self.driver.connect_timeout):
                await self.client.connect()
            connected = True
            await self.read_model_handshake()
            # Not a control dependency: the process object is retained only to
            # distinguish SDK disconnect from observed child exit. Version-pinned
            # internal accessor, absent -> close_unverified, never fake success.
            self.process = getattr(getattr(self.client, '_transport', None), '_process', None)
            if self.process is not None:
                self.lease.record_process(self.process.pid)
            self.connected_at = int(time.time() * 1000)
            self.reader = asyncio.create_task(self._read(), name=f'claude-sdk-reader:{self.tid}')
            await self.status('waiting')
            self.ready.set_result(None)
            stage = 'stream'
            while True:
                await self._expire_effort_resolution()
                command = self._due_deferred()
                released = command is not None
                if command is None:
                    now = asyncio.get_running_loop().time()
                    deadlines = [self.interrupt_deadline] if self.interrupt_deadline is not None else []
                    if self.effort_resolution_deadline is not None:
                        deadlines.append(self.effort_resolution_deadline)
                    elif self.deferred:
                        deadlines.append(self.deferred_until)
                        if self.autonomous_until is not None:
                            deadlines.append(self.autonomous_until)
                    remaining = max(0, min(deadlines) - now) if deadlines else None
                    try:
                        async with asyncio.timeout(remaining):
                            command = await self.mailbox.get()
                    except TimeoutError:
                        if (self.interrupt_deadline is not None
                                and asyncio.get_running_loop().time() >= self.interrupt_deadline):
                            raise OutcomeUncertain('Interrupt result was not drained before deadline; connection closed, input not replayed.') from None
                        continue
                if isinstance(command, Event):
                    await self._event(command.message, command.recovery_revision)
                elif isinstance(command, End):
                    error = safe_error(command.error, 'receive') if command.error else ProviderError('SDK stream ended unexpectedly')
                    failure = OutcomeUncertain(f'{error}; input not replayed.')
                    failure.transport_failure = getattr(error, 'transport_failure', False)
                    await self._recover(failure)
                else:
                    try:
                        if not await self._command(command, released):
                            break
                    except OutcomeUncertain as exc:
                        if not isinstance(command, Run):
                            raise
                        await self._recover(exc)
        except asyncio.CancelledError:
            failure = OutcomeUncertain('Runtime owner was unexpectedly cancelled; inspect effects, no replay.')
        except BaseException as exc:
            failure = safe_error(exc, stage)
            if self.active and self.engine.open_tools.get(self.active.turn_id):
                failure.tool_effects_uncertain = True
        finally:
            self.accepting = False
            # Cleanup failures must not skip the remaining cleanup steps or
            # strand Engine futures. Keep lifecycle calls in this owner task.
            def record_cleanup(exc: BaseException, at: str) -> None:
                nonlocal failure
                failure = failure or safe_error(exc, at)
                self.last_error = str(failure)[:512]

            if failure:
                self.last_error = str(failure)[:512]
            if self.bridge:
                self.bridge.accepting = False
                if self.active:
                    self.finishing_turn_id = self.active.turn_id
            try:
                await self.diagnostics.clear()
                await self.status('closing')
            except BaseException as exc:
                record_cleanup(exc, 'publish-close')
            tools_stopped = True
            try:
                if self.active:
                    await self.engine.busy_delivery.context_receipts.flush(self.tid, self.active.turn_id)
                await self.engine.busy_delivery.context_receipts.close(self.tid)
            except BaseException as exc:
                record_cleanup(exc, 'context-receipts')
            if self.bridge:
                self.bridge.revoke()
                try:
                    await self.bridge.cancel_tools()
                except BaseException as exc:
                    tools_stopped = False
                    record_cleanup(exc, 'cancel-tools')
            if self.reader:
                self.reader.cancel()
                await asyncio.gather(self.reader, return_exceptions=True)
                await self._cancel_side_requests()
            if self.client:
                # Capture even a partially started child before SDK clears its
                # private handle. PID observation is not a public SDK guarantee.
                if self.process is None:
                    self.process = getattr(getattr(self.client, '_transport', None), '_process', None)
                try:
                    await self.client.disconnect()
                except BaseException as exc:
                    record_cleanup(exc, 'disconnect')
            if self.process is not None:
                self.process_exit_confirmed = self.process_observation()[1] is not None
            if self.client:
                try:
                    await self.tasks.lost('The Claude runtime was closed while it ran.')
                except BaseException as exc:
                    record_cleanup(exc, 'background-tasks')
            if self.bridge:
                try:
                    await self.bridge.end_turn()
                except BaseException as exc:
                    tools_stopped = False
                    record_cleanup(exc, 'end-tools')
            no_child_attempted = not connect_attempted
            closed = (self.process_exit_confirmed is True or no_child_attempted) and tools_stopped
            if self.lease and closed:
                self.lease.close(); self.lease = None
            # Closing mid-turn without draining Result is NOT proof of a clean
            # interrupted result. Surface unknown outcome, never auto-resubmit.
            active, self.active = self.active, None
            self._fail_deferred(failure or TurnInterrupted('Runtime closed before query submission.'))
            try:
                await self._publish_notification_hold()
            except BaseException as exc:
                record_cleanup(exc, 'publish-notification-release')
            self.state = 'closed' if closed else 'close_unverified'
            if not closed and not self.last_error:
                self.last_error = 'Child exit or host-tool cleanup could not be verified; another writer is blocked.'
            if not self.ready.done():
                self.ready.set_exception(failure or ProviderError('Runtime closed before connect completed.'))
            if active and not active.future.done():
                active.future.set_exception(failure or OutcomeUncertain('Runtime closed before terminal result; inspect effects, no replay.'))
            self._complete_interrupts()
            while not self.mailbox.empty():
                pending = self.mailbox.get_nowait()
                future = getattr(pending, 'future', None)
                if future and not future.done():
                    if isinstance(pending, Run):
                        future.set_exception(failure or TurnInterrupted('Runtime closed before query submission.'))
                    elif isinstance(pending, Control) and pending.kind not in {'close', 'interrupt'}:
                        # A queued control has never reached the SDK. In
                        # particular, a file rewind must not receive a success
                        # receipt that lets a history mutation commit afterwards.
                        future.set_exception(ProviderError(
                            f'Runtime closed before control {pending.kind!r} was executed.'))
                    else:
                        future.set_result(None)
            try:
                await self.status(self.state)
            except BaseException as exc:
                record_cleanup(exc, 'publish-closed')
