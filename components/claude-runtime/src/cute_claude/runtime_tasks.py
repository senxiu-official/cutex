"""Observed SDK task lifecycle, with native Codex SubAgentActivity projection.

SDK task identities are namespaced references, not independently resumable Codex
threads. Their originating adapter turn is captured once and never guessed from
whichever user turn happens to be active when a late notification arrives.

Background tasks (claude-r23, ``input.backgroundSubagents``): a background
subagent (``local_agent``, ``is_backgrounded``) or a main-agent background shell
command (``local_bash``) that ends adds ``notifyParent`` to its
``claude/task/updated``; cutex turns it into one message to this agent (source
"Claude Task", deduplicated by ``noticeId``). Statuses: completed, failed,
stopped, lost (the Claude runtime restarted or closed while it ran). Shell
notices are rate limited: at most one per ``SHELL_NOTICE_SECONDS``, later ones
coalesced into the next.
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
import sys
import time
import uuid

from .provider import ProviderError

TERMINAL = {'completed', 'failed', 'stopped', 'killed', 'cancelled', 'lost'}
AGENT_TYPES = {'local_agent', 'agent', 'subagent'}
SHELL_TYPES = {'local_bash', 'local_shell', 'bash'}
SUMMARY_CHARS = 4000
# A terminal task_updated / SubagentStop waits this long for the task_notification
# that carries the summary before the notice goes out without it.
NOTICE_GRACE_SECONDS = 3.0
# A task notification can precede the CLI's final transcript flush.
RESUME_USAGE_FLUSH_SECONDS = 0.5
SHELL_NOTICE_SECONDS = 60.0
SHELL_BATCH = 20


def notice_status(status):
    return {'completed': 'completed', 'failed': 'failed', 'lost': 'lost'}.get(status, 'stopped')


def notice(task, status, summary, *, transcript=None, reason=None, tasks=None, notice_id=None):
    """`notifyParent` of a background task that ended (bounded)."""
    text = summary if isinstance(summary, str) and summary.strip() else None
    result = {'noticeId': notice_id or task['taskId'], 'taskId': task['taskId'],
              'taskType': 'local_agent' if task.get('taskType') in AGENT_TYPES else 'local_bash',
              'status': notice_status(status), 'description': str(task.get('description') or task.get('command') or '')[:2048],
              'summary': text[:SUMMARY_CHARS] if text else None, 'summaryTruncated': bool(text and len(text) > SUMMARY_CHARS)}
    for key, value in (('originTurnId', task.get('turnId')), ('toolUseId', task.get('toolUseId')),
                       ('transcript', transcript), ('reason', reason)):
        if isinstance(value, str) and value:
            result[key] = value[:600]
    if tasks:
        result['tasks'] = tasks
    return result
TYPES = {'TaskStartedMessage': 'task_started', 'TaskProgressMessage': 'task_progress',
         'TaskNotificationMessage': 'task_notification', 'TaskUpdatedMessage': 'task_updated'}


def stop_outcome(tid, task_id, outcome, reason):
    """A control receipt, never evidence that a task has ended."""
    return {'threadId': tid, 'taskId': task_id, 'outcome': outcome, 'reason': reason,
            'stopRequested': {'accepted': True, 'refused': False, 'unknown': None}[outcome],
            'terminalConfirmed': False}


def field(message, key, default=None):
    value = message.get(key, default) if isinstance(message, dict) else getattr(message, key, default)
    if value is default:
        data = message.get('data', {}) if isinstance(message, dict) else getattr(message, 'data', {})
        if isinstance(data, dict):
            return data.get(key, default)
    return value


class RuntimeTasks:
    def __init__(self, engine, tid, sid):
        self.engine, self.tid, self.sid = engine, tid, sid
        self.rows = {}
        self.timers: dict[str, asyncio.TimerHandle] = {}
        # Shell notices: when the last one went out, and the ones waiting for the next.
        self.shell_sent: float | None = None
        self.shell_waiting: list[dict] = []
        self.shell_timer: asyncio.TimerHandle | None = None

    def snapshot(self):
        return {'tasks': [self._public(row) for row in self.rows.values()], 'source': 'observedSdkLifecycle',
                'completeInventory': False}

    def background_notice(self, message):
        """Whether a task_notification may make Claude Code start its own turn.

        Claude Code also notifies the end of a foreground task: a Bash command
        that ran 2 s or more is registered as a ``local_bash`` task with
        ``is_backgrounded: false`` and notified when it ends in the foreground
        (claude-r36). Its result goes back to the model in the running turn, so
        it starts no turn. Only a task known to be foreground, never moved to the
        background, counts as foreground; an unknown task counts as background.
        """
        task_id = field(message, 'task_id')
        row = self.rows.get(task_id) if isinstance(task_id, str) else None
        return row is None or bool(row.get('background')) or row.get('_backgrounded') is not False

    def require_running(self, task_id):
        task = self.rows.get(task_id)
        if not task or task['status'] in TERMINAL or task['status'] == 'unknown':
            raise ProviderError('Task is not a known running task of this native session')

    async def approval_denied(self, task_id):
        row = self.rows.get(task_id)
        if not row or not row.get('background') or row['status'] not in {'running', 'pending'}:
            return
        if row.get('approvalState') == 'deniedUnattended':
            return
        row['approvalState'] = 'deniedUnattended'
        await self.engine.emit(self.tid, 'claude/task/updated', {'threadId': self.tid, 'task': self._public(row)})

    def disconnected(self):
        for task in self.rows.values():
            if task['status'] not in TERMINAL | {'lost'}:
                task['status'] = 'unknown'

    async def activity(self, row, kind):
        if not row.get('turnId') or row.get('taskType') not in AGENT_TYPES:
            return
        if kind == 'interacted' and row.get('background'):
            return  # Progress of a run outliving its turn: claude/task/updated only.
        item = {'type': 'subAgentActivity', 'id': str(uuid.uuid4()), 'kind': kind,
                'agentThreadId': f'claude:{self.sid}:task:{row["taskId"]}',
                'agentPath': f'/claude/{row["taskId"]}'}
        self.engine.store.put_item(row['turnId'], item)
        # Native event_mapping.rs emits a completed event for *every* activity,
        # including kind=started. This is an occurrence, not a mutable task row.
        await self.engine.emit(self.tid, 'item/completed', {
            'threadId': self.tid, 'turnId': row['turnId'], 'item': item})

    async def _transcript_seen(self, agent_id, turn_id, call_id=None):
        subagents = getattr(self.engine, 'subagents', None)
        if subagents is not None and turn_id:
            await subagents.agent_seen(self.tid, self.sid, turn_id, agent_id, call_id)

    async def child_started(self, agent_id, turn_id):
        await self._child_started(agent_id, turn_id)
        # After the activity item: it names the transcript reference first.
        await self._transcript_seen(agent_id, turn_id)

    async def _child_started(self, agent_id, turn_id):
        if agent_id not in self.rows:
            self.rows[agent_id] = {'taskId': agent_id, 'turnId': turn_id,
                                  'taskType': 'local_agent', 'status': 'running'}
            await self.activity(self.rows[agent_id], 'started')
        elif self.rows[agent_id]['status'] in TERMINAL | {'unknown'}:
            # Agent(resume=...) reuses the native child identity. A new start
            # hook is affirmative evidence for the new originating turn.
            row = self.rows[agent_id]
            row.update(turnId=turn_id, status='running')
            await self.activity(row, 'interacted')

    async def child_stopped(self, agent_id):
        row = self.rows.get(agent_id)
        if row and row.get('_resumeId'):
            return  # The authenticated SDK run notification supplies the status and final usage.
        if row and row['status'] not in TERMINAL:
            row['status'] = 'completed'
            await self.activity(row, 'completed')
            if row.get('background'):
                await self._ended(row)
                await self.engine.emit(self.tid, 'claude/task/updated', {'threadId': self.tid, 'task': self._public(row)})

    async def shell_started(self, task_id, turn_id, call_id, arguments):
        if not isinstance(task_id, str) or not task_id or len(task_id) > 256:
            return
        row = self.rows.setdefault(task_id, {'taskId': task_id, 'turnId': turn_id, 'status': 'running'})
        row.update(taskType='local_bash', toolUseId=call_id, itemId=call_id,
                   command=str(arguments.get('command', ''))[:8192],
                   cwd=str(self.engine.settings.workspace), processId=None)
        # A main-agent command started with run_in_background.
        if arguments.get('run_in_background') is True:
            row['background'] = True
        await self.engine.emit(self.tid, 'claude/task/updated', {'threadId': self.tid, 'task': self._public(row)})

    @staticmethod
    def _public(row):
        return {key: deepcopy(value) for key, value in row.items() if not key.startswith('_')}

    def _bridge(self):
        owner = getattr(self.engine.driver, 'owners', {}).get(self.tid)
        return owner.bridge if owner else None

    async def _ended(self, row, summary=None, *, final=False):
        """A background task reached a terminal status. Its notice goes out with the
        task_notification (summary), or after NOTICE_GRACE_SECONDS without one."""
        if not row.get('_closed'):
            row['_closed'] = True
            bridge = self._bridge()
            if bridge is not None:
                bridge.background.pop(row['taskId'], None)
            subagents = getattr(self.engine, 'subagents', None)
            if subagents is not None and row.get('taskType') in AGENT_TYPES:
                try:
                    await subagents.background_ended(self.sid, row['taskId'], notice_status(row['status']),
                                                     note=row.get('_reason'))
                except Exception as exc:  # Presentation only: never fail the reader.
                    print(f'claude runtime {self.tid}: background transcript not closed ({type(exc).__name__})', file=sys.stderr)
                await self._usage(row)
        if row.get('_notified') or row.get('ownedBySubagent'):
            return
        if not final:
            if row['taskId'] not in self.timers:
                loop = asyncio.get_running_loop()
                self.timers[row['taskId']] = loop.call_later(
                    NOTICE_GRACE_SECONDS, lambda: asyncio.ensure_future(self._late_notice(row['taskId'])))
            return
        timer = self.timers.pop(row['taskId'], None)
        if timer is not None:
            timer.cancel()
        row['_notified'] = True
        if row.get('taskType') in SHELL_TYPES:
            await self._shell_notice(row, summary)
            return
        subagents = getattr(self.engine, 'subagents', None)
        ref = f'claude:{self.sid}:task:{row["taskId"]}' if subagents is not None else None
        row['notifyParent'] = notice(row, row['status'], summary, transcript=ref, reason=row.get('_reason'),
                                     notice_id=row.get('_noticeId'))

    async def _late_notice(self, task_id):
        self.timers.pop(task_id, None)
        row = self.rows.get(task_id)
        if row is None or row.get('_notified'):
            return
        await self._ended(row, final=True)
        if row.get('notifyParent'):
            await self.engine.emit(self.tid, 'claude/task/updated', {'threadId': self.tid, 'task': self._public(row)})
            row.pop('notifyParent', None)

    async def _finish_resume(self, row):
        completion = row.pop('_resumeCompletion', None)
        if completion is None:
            return
        timer = self.timers.pop(row['taskId'], None)
        if timer is not None:
            timer.cancel()
        run_id, call_id, status, summary = completion
        await self._ended(row, summary, final=True)
        self.engine.subagents.native_finished(self.tid, self.sid, row['taskId'], run_id, call_id, status)
        await self.engine.emit(self.tid, 'claude/task/updated', {'threadId': self.tid, 'task': self._public(row)})
        row.pop('notifyParent', None)

    async def _usage(self, row):
        """Background subagent usage is billed to its origin turn (best effort)."""
        subagents = getattr(self.engine, 'subagents', None)
        add = getattr(self.engine, 'add_task_usage', None)
        if subagents is None or add is None:
            return
        try:
            resume_id = row.get('_resumeId')
            usage = (subagents.take_usage(self.sid, row['taskId'], after=row['_usageBaseline'])
                     if resume_id else subagents.take_usage(self.sid, row['taskId']))
            if usage and row.get('turnId'):
                if resume_id:
                    await add(self.tid, row['turnId'], row['taskId'], usage, resume_id=resume_id)
                else:
                    await add(self.tid, row['turnId'], row['taskId'], usage)
        except Exception as exc:  # A late frame must never fail the reader.
            print(f'claude runtime {self.tid}: background usage not recorded ({type(exc).__name__})', file=sys.stderr)

    async def _shell_notice(self, row, summary):
        entry = {'taskId': row['taskId'], 'status': notice_status(row['status']),
                 'description': str(row.get('description') or row.get('command') or '')[:500]}
        if isinstance(summary, str) and summary.strip():
            entry['summary'] = summary[:500]
        now = time.monotonic()
        if self.shell_sent is None or now - self.shell_sent >= SHELL_NOTICE_SECONDS:
            self.shell_sent = now
            row['notifyParent'] = notice(row, row['status'], summary)
            return
        # Within the interval: coalesced into one notice when it ends.
        self.shell_waiting = (self.shell_waiting + [entry])[-SHELL_BATCH:]
        if self.shell_timer is None:
            self.shell_timer = asyncio.get_running_loop().call_later(
                SHELL_NOTICE_SECONDS - (now - self.shell_sent), lambda: asyncio.ensure_future(self._flush_shell()))

    async def _flush_shell(self):
        self.shell_timer = None
        waiting, self.shell_waiting = self.shell_waiting, []
        if not waiting:
            return
        self.shell_sent = time.monotonic()
        last = self.rows.get(waiting[-1]['taskId'], {'taskId': waiting[-1]['taskId'], 'taskType': 'local_bash'})
        statuses = {entry['status'] for entry in waiting}
        status = 'completed' if statuses == {'completed'} else ('failed' if 'failed' in statuses else 'stopped')
        description = f'{len(waiting)} background commands' if len(waiting) > 1 else waiting[0]['description']
        task = {**self._public(last), 'description': description}
        task['notifyParent'] = notice(task, status, waiting[0].get('summary') if len(waiting) == 1 else None,
                                      tasks=waiting if len(waiting) > 1 else None,
                                      notice_id=f'shells:{waiting[0]["taskId"]}' if len(waiting) > 1 else None)
        await self.engine.emit(self.tid, 'claude/task/updated', {'threadId': self.tid, 'task': task})

    async def lost(self, reason):
        """The Claude Code process ended with background tasks still running. The notice
        also waits for the next `thread/resume` (`Store.recovered_events`): cutex's
        observer may be reconnecting (a management restart); cutex queues it once."""
        for row in list(self.rows.values()):
            if row.get('_resumeCompletion'):
                await self._finish_resume(row)
            unfinished = row['status'] not in TERMINAL or (row.get('_resumeId') and not row.get('_closed'))
            if unfinished and row.get('_nativeRunId'):
                self.engine.subagents.stop_requested(self.tid, self.sid, row['taskId'])
            if unfinished and row.get('background') and not row.get('ownedBySubagent'):
                row['status'] = 'lost'
                row['_reason'] = reason
                await self._ended(row, final=True)
                params = {'threadId': self.tid, 'task': self._public(row)}
                await self.engine.emit(self.tid, 'claude/task/updated', params)
                recovered = getattr(self.engine.store, 'recovered_events', None)
                if recovered is not None and row.get('notifyParent'):
                    recovered.setdefault(self.tid, []).append(
                        ('claude/task/updated', self.engine.store.stamp_event('claude/task/updated', deepcopy(params))))
                row.pop('notifyParent', None)
        for timer in self.timers.values():
            timer.cancel()
        self.timers.clear()

    async def observe(self, message, active_turn_id):
        typ = message.get('type', '') if isinstance(message, dict) else type(message).__name__
        subtype = TYPES.get(typ, field(message, 'subtype'))
        if subtype not in TYPES.values():
            return False
        task_id = field(message, 'task_id')
        if not isinstance(task_id, str) or not task_id or len(task_id) > 256:
            return False
        row = self.rows.get(task_id)
        run_id = field(message, 'run_id')
        call_id = field(message, 'tool_use_id')
        bridge = self._bridge()
        subagents = getattr(self.engine, 'subagents', None)
        direct_start = (
            subtype == 'task_started' and field(message, 'session_id') == self.sid
            and field(message, 'task_type') == 'local_agent' and field(message, 'spawn_depth') == 1
            and not field(message, 'parent_task_id') and not field(message, 'owned_by_subagent')
            and isinstance(run_id, str) and 0 < len(run_id) <= 256 and isinstance(call_id, str))
        resume = None
        if bridge is not None and task_id in bridge.pending_resumes and subtype == 'task_started':
            if (direct_start and field(message, 'is_backgrounded') is True
                    and (row is None or (run_id != row.get('_nativeRunId') and row['status'] in TERMINAL))):
                resume = bridge.adopt_resume(task_id, call_id)
            if resume is None:
                pending = bridge.pending_resumes[task_id]
                subagents.reject_resume_start(self.tid, self.sid, task_id, pending[0])
                return True
        if row and row.get('_nativeRunId') and subtype != 'task_started' and run_id != row['_nativeRunId']:
            return True
        first = row is None
        if first:
            # Only a start frame has evidence tying a task to the current turn.
            row = {'taskId': task_id, 'turnId': active_turn_id if subtype == 'task_started' else None,
                   'taskType': field(message, 'task_type'), 'status': 'running'}
            self.rows[task_id] = row
        restarted = False
        if resume is not None:
            _, origin, spawn, baseline, prompt = resume
            timer = self.timers.pop(task_id, None)
            if timer is not None:
                timer.cancel()
            row.clear()
            notice_id = subagents.resume_notice_id(task_id, call_id)
            row.update(taskId=task_id, turnId=origin[0], taskType='local_agent', status='running',
                       background=True, _originBinding=origin, _spawnCallId=spawn, _resumeId=notice_id,
                       _noticeId=notice_id, _usageBaseline=baseline)
            await subagents.resume_started(self.tid, self.sid, task_id, spawn, call_id, origin[0], run_id, prompt)
            restarted = True
        elif subtype == 'task_started' and not first and row['status'] in TERMINAL and row.get('background'):
            # CLI can finish a child while its background shell runs, then start
            # the same spawn again when the shell completes. Only a fresh SDK
            # start tied to that proven spawn may restore its original binding.
            start_uuid = field(message, 'uuid')
            starts = row.get('_startUuids', set())
            bridge = self._bridge()
            if (not isinstance(start_uuid, str) or not start_uuid or start_uuid in starts or len(starts) >= 4096
                    or field(message, 'tool_use_id') != row.get('toolUseId')
                    or field(message, 'task_type') not in AGENT_TYPES
                    or field(message, 'is_backgrounded') is not True or bridge is None
                    or (row.get('_nativeRunId') and (not direct_start or run_id == row['_nativeRunId']))):
                return True
            if row.get('_resumeCompletion'):
                await self._finish_resume(row)
            if not bridge.resume_background(task_id, row.get('_originBinding')):
                return True
            timer = self.timers.pop(task_id, None)
            if timer is not None:
                timer.cancel()
            for key in ('_closed', '_notified', '_reason', 'notifyParent', 'approvalState'):
                row.pop(key, None)
            row['status'] = 'running'
            row['_noticeId'] = f'{task_id}:run:{start_uuid}'
            restarted = True
            subagents = getattr(self.engine, 'subagents', None)
            if subagents is not None:
                await subagents.background_restarted(self.sid, task_id, row.get('_spawnCallId', row['toolUseId']))
        elif subtype == 'task_started' and row.get('_nativeRunId'):
            return True  # A duplicate or unrelated start cannot change a running child's binding.
        if subtype == 'task_started':
            start_uuid = field(message, 'uuid')
            if isinstance(start_uuid, str) and start_uuid and len(row.setdefault('_startUuids', set())) < 4096:
                row['_startUuids'].add(start_uuid)
            description = field(message, 'description')
            if isinstance(description, str):
                row['description'] = description[:2048]
            if field(message, 'owned_by_subagent') is True:
                row['ownedBySubagent'] = True
            call_id = field(message, 'tool_use_id')
            if isinstance(call_id, str):
                row['toolUseId'] = call_id[:256]
                bridge = self._bridge()
                call = bridge.native.calls.get(call_id) if bridge else None
                if call and call[1] == 'Bash':
                    await self.shell_started(task_id, call[0][0], call_id, call[2])
                if bridge is not None and row.get('taskType') in AGENT_TYPES:
                    backgrounded = field(message, 'is_backgrounded')
                    origin = bridge.adopt_background(task_id, call_id, backgrounded is not False)
                    subagents = getattr(self.engine, 'subagents', None)
                    if origin is not None:
                        row['_originBinding'] = origin
                        row['background'] = True
                        row['turnId'] = row.get('turnId') or origin[0]
                    if subagents is not None and backgrounded is False:
                        subagents.set_background(call_id, False)
            if field(message, 'is_backgrounded') is True and row.get('taskType') in SHELL_TYPES \
                    and not row.get('ownedBySubagent'):
                row['background'] = True
        previous = row['status']
        if previous == 'unknown' and subtype in {'task_started', 'task_progress'}:
            row['status'] = 'running'
        patch = field(message, 'patch', {})
        patch = patch if isinstance(patch, dict) else {}
        # Foreground or background as Claude Code registered it; a foreground task
        # moved to the background (task_updated) stays there.
        moved = field(message, 'is_backgrounded') if subtype == 'task_started' else (
            patch.get('is_backgrounded') if subtype == 'task_updated' else None)
        if isinstance(moved, bool) and row.get('_backgrounded') is not True:
            row['_backgrounded'] = moved
        status = field(message, 'status') or patch.get('status')
        corrected_failure = previous == 'completed' and status in {'failed', 'stopped', 'killed', 'cancelled'}
        if status in TERMINAL | {'running', 'pending'}:
            # Never reopen a terminal task due to an out-of-order progress frame.
            # SubagentStop has no success flag; a later authoritative task
            # notification may refine its apparent completion into a failure.
            if previous not in TERMINAL or corrected_failure:
                row['status'] = status
        usage = field(message, 'usage')
        if isinstance(usage, dict):
            row['usage'] = {key: value for key, value in usage.items()
                            if key in {'total_tokens', 'tool_uses', 'duration_ms'} and type(value) is int and value >= 0}
        if subtype == 'task_started' and (first or restarted):
            await self.activity(row, 'started')
        if subtype == 'task_started' and row.get('toolUseId') and row.get('taskType') in AGENT_TYPES:
            spawn = row.get('_spawnCallId', row['toolUseId'])
            if not row.get('_resumeId'):
                await self._transcript_seen(task_id, row.get('turnId'), spawn)
            if direct_start and subagents is not None:
                verified = resume is not None or subagents.native_started(
                    self.tid, self.sid, task_id, spawn, run_id, restarted=restarted)
                if verified or row.get('_nativeRunId'):
                    row['_nativeRunId'] = run_id
        elif row['status'] in TERMINAL and (previous not in TERMINAL or corrected_failure):
            await self.activity(row, 'completed' if row['status'] == 'completed' else 'interrupted')
        elif subtype == 'task_progress' and previous not in TERMINAL:
            await self.activity(row, 'interacted')
        notification = subtype == 'task_notification'
        if (notification and subagents is not None and row.get('_nativeRunId')
                and field(message, 'session_id') == self.sid and call_id == row.get('toolUseId')):
            if row.get('_resumeId') and status in TERMINAL and not row.get('_closed'):
                if not row.get('_resumeCompletion'):
                    row['_resumeCompletion'] = (run_id, call_id, status, field(message, 'summary'))
                    self.timers[task_id] = asyncio.get_running_loop().call_later(
                        RESUME_USAGE_FLUSH_SECONDS, lambda: asyncio.ensure_future(self._finish_resume(row)))
                return True
            subagents.native_finished(self.tid, self.sid, task_id, run_id, call_id, status)
        if row.get('background') and row['status'] in TERMINAL and not row.get('_resumeId'):
            # The summary (the subagent's final reply, or the command's) only goes to
            # the parent, in notifyParent; never into the task row itself.
            await self._ended(row, field(message, 'summary') if notification else None, final=notification)
        # Deliberately omit summary, output_file and arbitrary patch fields from
        # public diagnostics; the full text belongs to native session history.
        await self.engine.emit(self.tid, 'claude/task/updated', {'threadId': self.tid, 'task': self._public(row)})
        row.pop('notifyParent', None)
        return True
