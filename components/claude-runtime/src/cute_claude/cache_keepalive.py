"""Prompt-cache keepalive while an agent is paused (cutex quota guard, 2026-12-26).

`thread/cacheKeepalive {threadId, minIdleSeconds?}` reads the main conversation's prompt cache once
through the thread's live Claude Code process, so a 1-hour cache survives a long pause. It sends
Claude Code's `side_question` control request (the CLI's "/btw" side question): the CLI answers it
from the main session's prefix, does not write it to the transcript and does not start a turn. The
request goes through the runtime owner's mailbox like `get_usage` (sdk_runtime.py).

Checked against Claude Code 2.1.354 (claude-opus-5-5): the reply is `{"response": "OK",
"synthetic": false}`; the next normal turn read the whole old prefix from the cache, and a read at
55 min kept a 1 h cache warm until 110 min. The reply has no usage: the result carries
`estimatedCacheReadTokens` (the prefix of the last main request) for the host to account.

The adapter only answers one request at a time per thread and decides nothing about when to send
it; cutex schedules it. Nothing here touches history, turns, prompts or settings.
"""
from __future__ import annotations

import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .errors import require, text

METHOD = 'thread/cacheKeepalive'
QUESTION = 'Reply with exactly: OK'
TIMEOUT = 180
DEFAULT_MIN_IDLE = 3000
MAX_MIN_IDLE = 7 * 24 * 3600
# Skip reasons (result `reason`; `error:<ExceptionClass>` for other failures).
NOT_IDLE, NO_RUNTIME, TTL_5M, BUSY, NO_CACHE, UNSUPPORTED = (
    'not_idle_long_enough', 'no_runtime', 'ttl_5m', 'busy', 'no_cache', 'unsupported')
# The CLI answered without a model reply: a synthetic reply (an API error the CLI turned into text)
# or no reply text. Neither read the cache, so neither counts as sent.
SYNTHETIC, EMPTY_REPLY = 'synthetic_reply', 'empty_reply'


def rfc3339(seconds: float | None) -> str | None:
    if seconds is None:
        return None
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')


def owner_binding(owner: Any) -> tuple | None:
    """The native child a main request ran in. A restarted child re-reads CLAUDE.md and the git
    snapshot, so its prefix (and cache) differs from the old one."""
    if owner is None:
        return None
    return (getattr(owner, 'connection_id', None), getattr(owner, 'native_connection_generation', None))


@dataclass
class State:
    binding: tuple | None = None
    last_main_at: float | None = None  # wall clock, seconds
    last_message_id: str | None = None
    prefix_tokens: int | None = None
    ttl: int | None = None
    last_keepalive_at: float | None = None


class CacheKeepalive:
    def __init__(self, engine, clock=time.time):
        self.engine = engine
        self.clock = clock
        self.states: dict[str, State] = {}
        self.in_flight: set[str] = set()

    def _owner(self, tid: str):
        return getattr(getattr(self.engine, 'driver', None), 'owners', {}).get(tid)

    def observe_main_request(self, tid: str, message_id: Any, usage: Any) -> None:
        """A main-conversation model request (not a subagent's, not a background task's).

        Called at its stream `message_start` and again with the complete assistant message; the
        first sighting of a message id gives the request time.
        """
        if not isinstance(usage, dict):
            return
        counts = [usage.get(k) for k in ('input_tokens', 'cache_read_input_tokens', 'cache_creation_input_tokens')]
        if not any(type(v) is int for v in counts):
            return
        state = self.states.setdefault(tid, State())
        binding = owner_binding(self._owner(tid))
        now = self.clock()
        new_request = not (isinstance(message_id, str) and message_id and message_id == state.last_message_id)
        if binding != state.binding:
            state.binding, state.ttl, state.last_keepalive_at, new_request = binding, None, None, True
        if new_request:
            state.last_main_at = now
            state.last_message_id = message_id if isinstance(message_id, str) and message_id else None
        state.prefix_tokens = sum(max(0, v) for v in counts if type(v) is int)
        creation = usage.get('cache_creation')
        if isinstance(creation, dict):
            five, hour = creation.get('ephemeral_5m_input_tokens'), creation.get('ephemeral_1h_input_tokens')
            if type(five) is int and five > 0:
                state.ttl = 300
            elif type(hour) is int and hour > 0:
                state.ttl = 3600

    def _ttl(self, tid: str, state: State | None) -> int | None:
        if state is not None and state.ttl is not None:
            return state.ttl
        ttl = getattr(self.engine, '__dict__', {}).get('_cache_ttls', {}).get(tid)
        return ttl if ttl in (300, 3600) else None

    def _result(self, tid: str, state: State | None, sent: bool, reason: str | None, requested: bool = False) -> dict:
        if state is not None and state.binding != owner_binding(self._owner(tid)):
            state = None  # Another native child: its cache is not the one observed.
        # `requested`: the side question may have reached the API although no reply confirmed it
        # (a timeout after the request was written); the host meters it like a sent one.
        result = {'sent': sent, 'requested': sent or requested, 'reason': reason,
                  'lastMainRequestAt': rfc3339(state.last_main_at if state else None),
                  'lastKeepaliveAt': rfc3339(state.last_keepalive_at if state else None),
                  'cacheTtlSeconds': self._ttl(tid, state),
                  'estimatedCacheReadTokens': state.prefix_tokens if state else None}
        tokens = result['estimatedCacheReadTokens']
        what = 'sent' if sent else f'not sent ({reason}{", may have reached the API" if requested else ""})'
        print(f'claude runtime {tid}: cache keepalive {what}; estimated cache read {tokens if tokens is not None else "unknown"} tokens',
              file=sys.stderr)
        return result

    async def request(self, params: dict) -> dict:
        tid = text(params.get('threadId'), 'threadId', limit=256)
        self.engine.store.thread(tid)
        min_idle = params.get('minIdleSeconds')
        min_idle = DEFAULT_MIN_IDLE if min_idle is None else min_idle
        require(type(min_idle) is int and 0 <= min_idle <= MAX_MIN_IDLE,
                f'minIdleSeconds must be an integer from 0 to {MAX_MIN_IDLE}')
        owner = self._owner(tid)
        state = self.states.get(tid)
        live = (owner is not None and owner.ready.done() and not owner.ready.cancelled()
                and owner.ready.exception() is None and not owner.task.done() and owner.accepting
                and owner.client is not None)
        if not live:
            return self._result(tid, state, False, NO_RUNTIME)
        if state is None or state.last_main_at is None or state.binding != owner_binding(owner):
            return self._result(tid, state, False, NO_CACHE)
        if self._ttl(tid, state) == 300:
            return self._result(tid, state, False, TTL_5M)
        freshness = max(state.last_main_at, state.last_keepalive_at or state.last_main_at)
        if self.clock() - freshness < min_idle:
            return self._result(tid, state, False, NOT_IDLE)
        if tid in self.in_flight:
            return self._result(tid, state, False, BUSY)
        self.in_flight.add(tid)
        try:
            reply = await owner.side_question(QUESTION, TIMEOUT)
        except Exception as exc:
            if getattr(exc, 'unsupported', False):
                return self._result(tid, state, False, UNSUPPORTED)
            reason = f"error:{getattr(exc, 'error_class', None) or type(exc).__name__}"
            requested = bool(getattr(exc, 'requested', False))
            if requested and state.binding == owner_binding(self._owner(tid)):
                # Probably read the cache: wait the full idle time before the next one.
                state.last_keepalive_at = self.clock()
            return self._result(tid, state, False, reason, requested=requested)
        finally:
            self.in_flight.discard(tid)
        if not isinstance(reply, dict) or reply.get('synthetic') is True:
            return self._result(tid, state, False, SYNTHETIC)
        if not (isinstance(reply.get('response'), str) and reply['response'].strip()):
            return self._result(tid, state, False, EMPTY_REPLY)
        if state.binding == owner_binding(self._owner(tid)):
            state.last_keepalive_at = self.clock()
        return self._result(tid, state, True, None)
