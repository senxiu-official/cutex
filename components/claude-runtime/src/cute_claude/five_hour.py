"""The account's 5-hour window while a host watches it (cutex quota guard, 2026-12-29).

Claude Code's `rate_limit_event` describes only the representative window of the account: the one
closest to its limit. While that is the weekly window (a team account in the 2026-12-29 live test:
representative `seven_day`, 5-hour utilization 7 %), the adapter never reports the 5-hour window
during a turn, and a quota guard watching it learns of it only through slower account readings.

`account/rateLimits/watch {threadId, intervalSeconds}` asks the adapter to read Claude Code's plan
usage (the `get_usage` control request, `rate_limits.RateLimits.observe_usage`; no model request)
when a main-conversation model request of that thread starts, at most once per interval, and to
push the result as `account/rateLimits/updated` (the 5-hour window is `rateLimits.primary`). A watch
lapses after `WATCH_TTL` seconds unless the host renews it, so a host that went away leaves no
polling behind; `intervalSeconds: 0` ends it. Nothing here changes turns, history or settings.
"""
from __future__ import annotations

import asyncio
import sys
import time

from .errors import require, text

METHOD = 'account/rateLimits/watch'
DEFAULT_INTERVAL = 60
MIN_INTERVAL = 30
MAX_INTERVAL = 3600
WATCH_TTL = 900


class FiveHourWatch:
    def __init__(self, engine, clock=time.monotonic):
        self.engine = engine
        self.clock = clock
        self.watches: dict[str, tuple[int, float]] = {}  # threadId -> (interval, expires)
        self.last_read: dict[str, float] = {}
        self.tasks: dict[str, asyncio.Task] = {}

    def request(self, params: dict) -> dict:
        require(set(params) <= {'threadId', 'intervalSeconds'}, 'only threadId and intervalSeconds are accepted')
        tid = text(params.get('threadId'), 'threadId', limit=256)
        self.engine.store.thread(tid)
        interval = params.get('intervalSeconds')
        interval = DEFAULT_INTERVAL if interval is None else interval
        require(type(interval) is int and (interval == 0 or MIN_INTERVAL <= interval <= MAX_INTERVAL),
                f'intervalSeconds must be 0 or an integer from {MIN_INTERVAL} to {MAX_INTERVAL}')
        if interval == 0:
            self.watches.pop(tid, None)
            return {'threadId': tid, 'watching': False, 'intervalSeconds': None, 'expiresInSeconds': None}
        self.watches[tid] = (interval, self.clock() + WATCH_TTL)
        return {'threadId': tid, 'watching': True, 'intervalSeconds': interval, 'expiresInSeconds': WATCH_TTL}

    def note_main_request(self, tid: str) -> None:
        """A main-conversation model request of `tid` starts (its stream `message_start`)."""
        watch = self.watches.get(tid)
        if watch is None:
            return
        interval, expires = watch
        now = self.clock()
        if now >= expires:
            del self.watches[tid]
            return
        if tid in self.tasks or now - self.last_read.get(tid, float('-inf')) < interval:
            return
        self.last_read[tid] = now
        # Not awaited here: the plan-usage reply arrives through the same runtime owner whose
        # event stream is calling us.
        self.tasks[tid] = asyncio.get_running_loop().create_task(self._read(tid), name=f'claude-5h:{tid}')

    async def _read(self, tid: str) -> None:
        try:
            owner = self.engine.metrics.owner(tid)
            if owner is None:
                return
            raw = await owner.read_metrics('plan_usage')
            if not self.engine.rate_limits.observe_usage(raw):
                return
            snapshot = self.engine.rate_limits.response()
            await self.engine.emit(tid, 'account/rateLimits/updated', {'rateLimits': snapshot['rateLimits']})
        except Exception as error:  # A failed reading leaves the host's other sources in charge.
            print(f'cute-claude: 5-hour window read for {tid} failed: {type(error).__name__}', file=sys.stderr)
        finally:
            self.tasks.pop(tid, None)
