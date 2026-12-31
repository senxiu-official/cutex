"""Agent pause at the next tool boundary (cutex r276, docs/agent-pause.md).

cutex closes the gate of a thread with `claude/toolGate/set {threadId, held: true}` when the agent is
paused and opens it on resume; it sends the state again after every runtime (re)connect, the gate is
not stored here. While the gate is closed every tool call waits in the PreToolUse hook before it starts:
the main agent, foreground subagents and background subagents. A call that is already running
finishes. Opening the gate lets the waiting calls run in the same turn; Stop or the end of the turn
cancels them, and the tool is not run.

Checked on 2026-11-04 against Claude Code 2.1.314 (SDK 0.2.175, private home, fake Messages API):
a hook callback without a timeout was awaited for 90 s and the tool ran only after it returned; with a
configured timeout the CLI cancels the callback at the deadline and does not run the tool ("PreToolUse
hook did not respond before its timeout ... The tool call was not executed"). The hook matcher sets
HOOK_TIMEOUT so a long pause is not cut short, and a wait answers itself before that deadline.
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass

GET, SET, CHANGED = 'claude/toolGate/get', 'claude/toolGate/set', 'claude/toolGate/changed'
METHODS = {GET, SET}
# The PreToolUse matcher's timeout (seconds). A wait gives up HOLD_MARGIN earlier with its own refusal.
HOOK_TIMEOUT = 7 * 24 * 3600
HOLD_MARGIN = 600
MAX_LISTED = 64
EXPIRED = ('The agent stayed paused too long; this tool call was not run. Call it again if it is still needed.')
ENDED = 'The turn ended while the agent was paused; this tool call was not run.'
STOP_REASON = ('Cutex quota guard paused this agent. Stop now; your parent will decide what to do '
               'after the quota resets.')
# wait() outcome for a subagent call while the gate stops subagents; the hook answers STOP_OUTPUT.
STOPPED = 'stopped'


def stop_output() -> dict:
    # `continue: false` alone ends the subagent only after this tool call ran (checked against
    # Claude Code 2.1.354, 2026-12-26): deny the call too, so nothing more runs.
    return {'continue': False, 'stopReason': STOP_REASON,
            'hookSpecificOutput': {'hookEventName': 'PreToolUse', 'permissionDecision': 'deny',
                                   'permissionDecisionReason': STOP_REASON}}


@dataclass
class Waiting:
    call_id: str
    tool: str
    agent_id: str | None
    turn_id: str | None
    since_ms: int

    def wire(self) -> dict:
        return {'callId': self.call_id, 'tool': self.tool, 'agentId': self.agent_id,
                'turnId': self.turn_id, 'sinceMs': self.since_ms}


class ToolGate:
    def __init__(self, engine, hold_limit: float = HOOK_TIMEOUT - HOLD_MARGIN):
        self.engine = engine
        self.hold_limit = hold_limit
        self.opened: dict[str, asyncio.Event] = {}  # closed threads -> set when the gate opens
        self.waiting: dict[str, dict[str, Waiting]] = {}
        # Closed threads only. `wakes` is set (and replaced) whenever a closed gate's stop flag
        # changes, and when the gate opens, so waiting calls look at the state again.
        self.stopping: set[str] = set()
        self.stopped: dict[str, int] = {}  # subagent calls stopped since the gate closed
        self.wakes: dict[str, asyncio.Event] = {}

    def closed(self, tid: str) -> bool:
        return tid in self.opened

    def snapshot(self, tid: str) -> dict:
        rows = sorted(self.waiting.get(tid, {}).values(), key=lambda w: w.since_ms)
        snapshot = {'threadId': tid, 'held': self.closed(tid), 'waiting': [w.wire() for w in rows[:MAX_LISTED]],
                    'waitingCount': len(rows)}
        if tid in self.stopping:
            # Optional fields, present only while the gate stops subagents (older readers ignore them).
            snapshot.update(stopSubagents=True, stoppedSubagentCalls=self.stopped.get(tid, 0))
        return snapshot

    def stops_subagents(self, tid: str) -> bool:
        return tid in self.stopping

    async def set(self, tid: str, held: bool, stop_subagents: bool = False) -> dict:
        if held:
            changed = tid not in self.opened
            if changed:
                self.opened[tid] = asyncio.Event()
                self.wakes[tid] = asyncio.Event()
                self.stopped[tid] = 0
            if stop_subagents != (tid in self.stopping):
                changed = True
                self.stopping.add(tid) if stop_subagents else self.stopping.discard(tid)
                wake, self.wakes[tid] = self.wakes[tid], asyncio.Event()
                wake.set()
            if changed:
                await self._changed(tid, None)
        elif tid in self.opened:
            self.stopping.discard(tid)
            self.stopped.pop(tid, None)
            self.opened.pop(tid).set()
            self.wakes.pop(tid).set()
            await self._changed(tid, None)
        return self.snapshot(tid)

    async def wait(self, tid: str, call_id: str, tool: str, agent_id: str | None,
                   turn_id: str | None) -> bool | str:
        """Hold one call while the gate is closed.

        True: the gate opened (the call goes on). False: the hold ran out (the call must not run).
        STOPPED: a subagent's call while the gate stops subagents (the subagent must stop).
        """
        opened = self.opened.get(tid)
        if opened is None:
            return True
        if agent_id and tid in self.stopping:
            await self._stop(tid, turn_id)
            return STOPPED
        rows = self.waiting.setdefault(tid, {})
        rows[call_id] = Waiting(call_id, tool, agent_id, turn_id, int(time.time() * 1000))
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.hold_limit
        try:
            await self._changed(tid, turn_id)
            while not opened.is_set():
                if agent_id and tid in self.stopping:
                    self.stopped[tid] = self.stopped.get(tid, 0) + 1
                    return STOPPED  # The `finally` below reports the released row.
                remaining = deadline - loop.time()
                if remaining <= 0:
                    return False
                try:
                    await asyncio.wait_for(self.wakes[tid].wait(), remaining)
                except TimeoutError:
                    return False
            return True
        finally:
            # Cancellation (Stop, interrupt, child exit) also lands here.
            rows.pop(call_id, None)
            if not rows:
                self.waiting.pop(tid, None)
            await asyncio.shield(self._changed(tid, turn_id))

    async def _stop(self, tid: str, turn_id: str | None) -> None:
        self.stopped[tid] = self.stopped.get(tid, 0) + 1
        await self._changed(tid, turn_id)

    async def _changed(self, tid: str, turn_id: str | None) -> None:
        await self.engine.emit(tid, CHANGED, self.snapshot(tid), durable=False)
        # The status flag only for a turn still running: a late release after Stop must not
        # report an ended thread as active again.
        running = turn_id is not None and self.engine.store.db.execute(
            "SELECT 1 FROM turns WHERE id=? AND thread_id=? AND state='inProgress'", (turn_id, tid)).fetchone()
        if running:
            flags = self.engine.active_flags(tid) if hasattr(self.engine, 'active_flags') else []
            await self.engine.emit(tid, 'thread/status/changed', {
                'threadId': tid, 'status': {'type': 'active', 'activeFlags': flags}}, durable=False)

    def flags(self, tid: str) -> list[str]:
        return ['pausedAtTool'] if self.waiting.get(tid) else []
