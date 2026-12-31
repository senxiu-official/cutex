"""Quota guard (cutex 2026-12-26): subagents stop at a held tool gate; the main prompt cache is kept
warm with Claude Code's `side_question` (tool_gate.py, cache_keepalive.py). Offline fake SDK only."""
from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

from cute_claude.cache_keepalive import QUESTION
from cute_claude.store import identifier
from cute_claude.tool_gate import STOP_REASON
from test_persistent import ph, until  # noqa: F401  (fixture)
from test_questions_plan import begin
from test_background_subagents import replay
from test_tool_gate import call, denied, gate_events

STOP = {'continue': False, 'stopReason': STOP_REASON,
        'hookSpecificOutput': {'hookEventName': 'PreToolUse', 'permissionDecision': 'deny',
                               'permissionDecisionReason': STOP_REASON}}
CHILD = 'a0123456789abcdef'
SIDE = ('control', {'subtype': 'side_question', 'question': 'Reply with exactly: OK', 'history': []})


def waiting(ph, tid):
    return ph.engine.tool_gate.waiting.get(tid, {})


# --- A1b: stop subagents while the gate is held ---------------------------------------------

async def test_capabilities_and_parameter_validation(ph):
    caps = await ph.call('claude/capabilities')
    assert caps['toolGateStopSubagents'] is True and caps['cacheKeepalive'] == 'thread/cacheKeepalive'
    init = ph.out[0]['result']
    assert init['toolGateStopSubagents'] is True and init['cacheKeepalive'] == 'thread/cacheKeepalive'
    tid = await ph.thread()
    error = await ph.call('claude/toolGate/set', {'threadId': tid, 'held': True, 'stopSubagents': 'yes'}, error=True)
    assert 'stopSubagents must be a boolean' in error['message']
    assert not ph.engine.tool_gate.closed(tid)
    # Absent or null: today's behaviour and today's payload.
    assert await ph.call('claude/toolGate/set', {'threadId': tid, 'held': True, 'stopSubagents': None}) == {
        'threadId': tid, 'held': True, 'waiting': [], 'waitingCount': 0}


async def test_stop_subagents_stops_subagent_calls_and_still_holds_the_main_agent(ph):
    tid, turn, bridge = await begin(ph)
    bridge.children[CHILD] = bridge.binding
    snapshot = await ph.call('claude/toolGate/set', {'threadId': tid, 'held': True, 'stopSubagents': True})
    assert snapshot == {'threadId': tid, 'held': True, 'waiting': [], 'waitingCount': 0,
                        'stopSubagents': True, 'stoppedSubagentCalls': 0}
    # A foreground subagent's call does not wait.
    _, child = call(bridge, 'Read', agent_id=CHILD)
    assert await asyncio.wait_for(child, 2) == STOP
    # The main agent's call waits as before.
    main_id, main = call(bridge, 'Grep', {'pattern': 'x'})
    await until(lambda: main_id in waiting(ph, tid))
    await asyncio.sleep(0.05)
    assert not main.done()
    snapshot = await ph.call('claude/toolGate/get', {'threadId': tid})
    assert snapshot['stoppedSubagentCalls'] == 1 and snapshot['waitingCount'] == 1
    assert snapshot['waiting'][0]['agentId'] is None
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': False})
    assert denied(await asyncio.wait_for(main, 2)) is None
    assert gate_events(ph, tid)[-1] == {'threadId': tid, 'held': False, 'waiting': [], 'waitingCount': 0}


async def test_without_stop_subagents_a_subagent_call_is_held(ph):
    tid, turn, bridge = await begin(ph)
    bridge.children[CHILD] = bridge.binding
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': True, 'stopSubagents': False})
    call_id, child = call(bridge, 'Read', agent_id=CHILD)
    await until(lambda: call_id in waiting(ph, tid))
    await asyncio.sleep(0.05)
    assert not child.done()
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': False})
    assert denied(await asyncio.wait_for(child, 2)) is None


async def test_waiting_subagent_calls_are_released_with_stop_and_the_main_call_keeps_waiting(ph):
    tid, turn, bridge = await begin(ph)
    bridge.children[CHILD] = bridge.binding
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': True})
    child_id, child = call(bridge, 'Read', agent_id=CHILD)
    main_id, main = call(bridge, 'Glob', {'pattern': '*'})
    await until(lambda: {child_id, main_id} <= set(waiting(ph, tid)))
    snapshot = await ph.call('claude/toolGate/set', {'threadId': tid, 'held': True, 'stopSubagents': True})
    assert snapshot['stopSubagents'] is True
    assert await asyncio.wait_for(child, 2) == STOP
    await asyncio.sleep(0.05)
    assert not main.done() and set(waiting(ph, tid)) == {main_id}
    last = gate_events(ph, tid)[-1]
    assert last['stoppedSubagentCalls'] == 1 and [w['callId'] for w in last['waiting']] == [main_id]
    # Turning the stop off again holds the next subagent call; opening releases both.
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': True})
    assert 'stopSubagents' not in ph.engine.tool_gate.snapshot(tid)
    later_id, later = call(bridge, 'Read', agent_id=CHILD)
    await until(lambda: later_id in waiting(ph, tid))
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': False})
    assert [denied(d) for d in await asyncio.wait_for(asyncio.gather(main, later), 2)] == [None, None]


async def test_held_false_clears_stop_subagents(ph):
    tid, turn, bridge = await begin(ph)
    bridge.children[CHILD] = bridge.binding
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': True, 'stopSubagents': True})
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': False})
    assert not ph.engine.tool_gate.stops_subagents(tid)
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': True})
    call_id, child = call(bridge, 'Read', agent_id=CHILD)
    await until(lambda: call_id in waiting(ph, tid))
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': False})
    assert denied(await asyncio.wait_for(child, 2)) is None


async def test_background_subagent_call_is_stopped(ph):
    run = await replay(ph, 'default', mode='default')
    await run.until(lambda e: e['kind'] == 'msg' and e['data'].get('type') == 'result')
    await run.until(lambda e: e['kind'] == 'hook:PreToolUse' and e['data'].get('agent_id'))
    agent = 'aa335f43da4fb68e1'
    assert agent in run.bridge.background
    await ph.call('claude/toolGate/set', {'threadId': run.tid, 'held': True, 'stopSubagents': True})
    call_id = identifier()
    result = await asyncio.wait_for(run.bridge.pre_tool({'session_id': run.owner.session_id, 'agent_id': agent,
        'hook_event_name': 'PreToolUse', 'tool_name': 'Read', 'tool_input': {}}, call_id, {}), 2)
    assert result == STOP
    assert call_id not in run.bridge.background_calls
    await ph.call('claude/toolGate/set', {'threadId': run.tid, 'held': False})


# --- A1: cache keepalive ----------------------------------------------------------------------

def usage(*, read=0, create=0, fresh=5, ttl='1h'):
    value = {'input_tokens': fresh, 'cache_read_input_tokens': read, 'cache_creation_input_tokens': create,
             'output_tokens': 7}
    if create:
        value['cache_creation'] = {f'ephemeral_{ttl}_input_tokens': create}
    return value


async def started(ph, clock):
    tid = await ph.thread()
    await ph.call('claude/runtime/start', {'threadId': tid})
    ph.engine.cache_keepalive.clock = lambda: clock[0]
    return tid, ph.engine.driver.owners[tid].client


async def main_request(ph, tid, *frames):
    await ph.turn(tid, 'USAGE:' + json.dumps({'frames': list(frames)}))
    await ph.drain()


async def keepalive(ph, tid, **params):
    return await ph.call('thread/cacheKeepalive', {'threadId': tid, **params})


async def test_keepalive_skip_reasons(ph):
    clock = [1_800_000_000.0]
    tid = await ph.thread()
    result = await keepalive(ph, tid)
    assert result == {'sent': False, 'requested': False, 'reason': 'no_runtime', 'lastMainRequestAt': None, 'lastKeepaliveAt': None,
                      'cacheTtlSeconds': None, 'estimatedCacheReadTokens': None}
    await ph.call('claude/runtime/start', {'threadId': tid})
    ph.engine.cache_keepalive.clock = lambda: clock[0]
    client = ph.engine.driver.owners[tid].client
    assert (await keepalive(ph, tid))['reason'] == 'no_cache'
    # A subagent's request (parent_tool_use_id) is not the main conversation.
    await main_request(ph, tid, {'id': 'msg_sub', 'parent': 'toolu_1', 'usage': usage(read=900)})
    assert (await keepalive(ph, tid))['reason'] == 'no_cache'
    await main_request(ph, tid, {'id': 'msg_main', 'usage': usage(read=1000, create=200)},
                       {'id': 'msg_sub2', 'parent': 'toolu_2', 'usage': usage(read=50_000)})
    result = await keepalive(ph, tid)
    assert result == {'sent': False, 'requested': False, 'reason': 'not_idle_long_enough', 'lastMainRequestAt': '2027-01-15T08:00:00.000Z',
                      'lastKeepaliveAt': None, 'cacheTtlSeconds': 3600, 'estimatedCacheReadTokens': 1205}
    clock[0] += 2999
    assert (await keepalive(ph, tid))['reason'] == 'not_idle_long_enough'
    assert (await keepalive(ph, tid, minIdleSeconds=2999))['sent'] is True
    # A 5-minute cache (usage credits) is not kept alive.
    await main_request(ph, tid, {'id': 'msg_5m', 'usage': usage(read=1000, create=10, ttl='5m')})
    clock[0] += 4000
    result = await keepalive(ph, tid)
    assert (result['reason'], result['cacheTtlSeconds']) == ('ttl_5m', 300)
    assert client.controls.count(SIDE) == 1
    assert (await ph.call('thread/cacheKeepalive', {'threadId': tid, 'minIdleSeconds': -1}, error=True))['code'] == -32602
    assert (await ph.call('thread/cacheKeepalive', {'threadId': tid, 'minIdleSeconds': 1.5}, error=True))['code'] == -32602


async def test_keepalive_sends_one_side_question_and_touches_nothing_else(ph):
    clock = [1_800_000_000.0]
    tid, client = await started(ph, clock)
    await main_request(ph, tid, {'id': 'msg_1', 'usage': usage(read=40_000, create=1_000)})
    turns = ph.store.db.execute('SELECT COUNT(*) FROM turns WHERE thread_id=?', (tid,)).fetchone()[0]
    queries, sent_before = client.query_count, len(ph.out)
    controls = list(client.controls)
    clock[0] += 3000
    result = await keepalive(ph, tid)
    assert result == {'sent': True, 'requested': True, 'reason': None, 'lastMainRequestAt': '2027-01-15T08:00:00.000Z',
                      'lastKeepaliveAt': '2027-01-15T08:50:00.000Z', 'cacheTtlSeconds': 3600,
                      'estimatedCacheReadTokens': 41_005}
    assert client.controls[len(controls):] == [SIDE] and client.control_timeouts == [180]
    assert SIDE[1]['question'] == QUESTION
    assert client.query_count == queries
    assert ph.store.db.execute('SELECT COUNT(*) FROM turns WHERE thread_id=?', (tid,)).fetchone()[0] == turns
    # Only the RPC reply: no turn, item, usage or status notification.
    assert [m for m in ph.out[sent_before:] if 'method' in m] == []
    assert ph.engine.driver.owners[tid].state == 'waiting'


async def test_keepalive_freshness_counts_from_the_last_keepalive(ph):
    clock = [1_800_000_000.0]
    tid, client = await started(ph, clock)
    await main_request(ph, tid, {'id': 'msg_1', 'usage': usage(read=10, create=10)})
    clock[0] += 3000
    assert (await keepalive(ph, tid))['sent'] is True
    clock[0] += 1000
    result = await keepalive(ph, tid)
    assert (result['sent'], result['reason']) == (False, 'not_idle_long_enough')
    assert result['lastKeepaliveAt'] == '2027-01-15T08:50:00.000Z'
    clock[0] += 2000
    assert (await keepalive(ph, tid))['sent'] is True
    assert client.controls.count(SIDE) == 2
    # A new main request moves freshness forward again.
    clock[0] += 3000
    await main_request(ph, tid, {'id': 'msg_2', 'usage': usage(read=20)})
    assert (await keepalive(ph, tid))['reason'] == 'not_idle_long_enough'


async def test_concurrent_keepalive_is_busy(ph):
    clock = [1_800_000_000.0]
    tid, client = await started(ph, clock)
    await main_request(ph, tid, {'id': 'msg_1', 'usage': usage(read=10)})
    entered, answer = asyncio.Event(), asyncio.Event()
    requests = []

    async def control(request, timeout=None):
        requests.append((request, timeout))
        entered.set()
        await answer.wait()
        return {'response': 'OK', 'synthetic': False}

    client._query = SimpleNamespace(_send_control_request=control)
    clock[0] += 3600
    first = asyncio.create_task(keepalive(ph, tid))
    await asyncio.wait_for(entered.wait(), 2)
    second = await keepalive(ph, tid)
    assert (second['sent'], second['reason']) == (False, 'busy')
    answer.set()
    assert (await asyncio.wait_for(first, 2))['sent'] is True
    assert requests == [(SIDE[1], 180)]


async def test_keepalive_errors(ph):
    clock = [1_800_000_000.0]
    tid, client = await started(ph, clock)
    await main_request(ph, tid, {'id': 'msg_1', 'usage': usage(read=10)})
    clock[0] += 3600

    async def unknown(request, timeout=None):
        raise Exception('Unsupported control request subtype: side_question')

    async def broken(request, timeout=None):
        raise RuntimeError('boom')

    client._query = SimpleNamespace(_send_control_request=unknown)
    result = await keepalive(ph, tid)
    assert (result['sent'], result['reason'], result['lastKeepaliveAt']) == (False, 'unsupported', None)
    client._query = SimpleNamespace(_send_control_request=broken)
    assert (await keepalive(ph, tid))['reason'] == 'error:RuntimeError'
    # The runtime goes on.
    await ph.turn(tid, 'still works')
    await ph.drain()
    assert ph.engine.driver.owners[tid].state == 'waiting'


async def test_keepalive_without_a_model_reply_is_not_sent(ph):
    # Review 2026-12-29 (P3-1, P2-3): a synthetic or empty reply read no cache; a timeout after the
    # request was written may have, so it is reported as requested (the host meters it).
    clock = [1_800_000_000.0]
    tid, client = await started(ph, clock)
    await main_request(ph, tid, {'id': 'msg_1', 'usage': usage(read=300_000, create=5)})
    clock[0] += 3100
    replies = []

    async def answer(request, timeout=None):
        reply = replies.pop(0)
        if isinstance(reply, BaseException):
            raise reply
        return reply

    client._query = SimpleNamespace(_send_control_request=answer)
    for reply, reason in [({'response': 'API Error: usage limit reached', 'synthetic': True}, 'synthetic_reply'),
                          ({}, 'empty_reply'), ({'response': '  ', 'synthetic': False}, 'empty_reply'), (None, 'empty_reply')]:
        replies.append(reply)
        result = await keepalive(ph, tid)
        assert (result['sent'], result['requested'], result['reason'], result['lastKeepaliveAt']) == (False, False, reason, None)
    # The SDK's timeout comes after it wrote the request.
    replies.append(Exception('Control request timeout: side_question'))
    result = await keepalive(ph, tid)
    assert (result['sent'], result['requested'], result['reason']) == (False, True, 'error:Exception')
    assert result['lastKeepaliveAt'] == '2027-01-15T08:51:40.000Z'
    # The next one waits the full idle time again.
    clock[0] += 120
    assert (await keepalive(ph, tid))['reason'] == 'not_idle_long_enough'
    # Any other failure did not reach the API.
    clock[0] += 3000
    replies.append(RuntimeError('boom'))
    result = await keepalive(ph, tid)
    assert (result['requested'], result['reason']) == (False, 'error:RuntimeError')


async def test_runtime_close_fails_a_pending_keepalive_and_restart_has_no_cache(ph):
    clock = [1_800_000_000.0]
    tid, client = await started(ph, clock)
    await main_request(ph, tid, {'id': 'msg_1', 'usage': usage(read=10)})
    entered = asyncio.Event()

    async def hang(request, timeout=None):
        entered.set()
        await asyncio.Event().wait()

    client._query = SimpleNamespace(_send_control_request=hang)
    clock[0] += 3600
    pending = asyncio.create_task(keepalive(ph, tid))
    await asyncio.wait_for(entered.wait(), 2)
    await ph.call('claude/runtime/close', {'threadId': tid})
    result = await asyncio.wait_for(pending, 5)
    assert (result['sent'], result['reason']) == (False, 'error:ProviderError')
    assert (await keepalive(ph, tid))['reason'] == 'no_runtime'
    await ph.call('claude/runtime/start', {'threadId': tid})
    # The new child's prefix (CLAUDE.md, git snapshot) is not the cache observed before.
    assert (await keepalive(ph, tid))['reason'] == 'no_cache'


async def test_keepalive_while_the_gate_holds_a_main_tool_call(ph):
    clock = [1_800_000_000.0]
    tid, turn, bridge = await begin(ph)
    keeper = ph.engine.cache_keepalive
    keeper.clock = lambda: clock[0]
    keeper.observe_main_request(tid, 'msg_1', usage(read=30_000, create=500))
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': True, 'stopSubagents': True})
    call_id, task = call(bridge)
    await until(lambda: call_id in waiting(ph, tid))
    client = ph.engine.driver.owners[tid].client
    clock[0] += 3300
    result = await keepalive(ph, tid)
    assert result['sent'] is True and result['estimatedCacheReadTokens'] == 30_505
    assert client.controls.count(SIDE) == 1
    # The held call is still held, in the same turn.
    await asyncio.sleep(0.05)
    assert not task.done() and set(waiting(ph, tid)) == {call_id}
    await ph.call('claude/toolGate/set', {'threadId': tid, 'held': False})
    assert denied(await asyncio.wait_for(task, 2)) is None
    assert bridge.binding[0] == turn


async def test_keepalive_requires_the_subscription_backend(h):
    tid = (await h.call('thread/start'))['thread']['id']
    assert (await h.call('thread/cacheKeepalive', {'threadId': tid}, error=True))['code'] == -32601
    caps = await h.call('claude/capabilities')
    assert caps['cacheKeepalive'] is None and caps['toolGateStopSubagents'] is None
    assert (await h.call('account/rateLimits/watch', {'threadId': tid}, error=True))['code'] == -32601
    assert caps['fiveHourRateLimits'] is None


# --- 5-hour window while the host watches it (five_hour.py) -----------------------------------

PLAN_USAGE = {'rate_limits_available': True, 'rate_limits': {
    'five_hour': {'utilization': 61.5, 'resets_at': '2099-01-01T00:00:00Z'},
    'seven_day': {'utilization': 20, 'resets_at': '2099-01-03T00:00:00Z'}}}


def answer_plan_usage(client, reply=PLAN_USAGE):
    """Claude Code's `get_usage` reply; other control requests keep the fake's behaviour."""
    reads = []
    original = client._query._send_control_request

    async def control(request, timeout=None):
        if request == {'subtype': 'get_usage'}:
            reads.append(request)
            if isinstance(reply, Exception):
                raise reply
            return reply
        return await original(request, timeout)
    client._query = SimpleNamespace(_send_control_request=control)
    return reads


def rate_updates(ph):
    return [m['params'] for m in ph.out if m.get('method') == 'account/rateLimits/updated']


async def watch(ph, tid, **params):
    return await ph.call('account/rateLimits/watch', {'threadId': tid, **params})


async def test_watched_thread_pushes_the_five_hour_window_at_most_once_per_interval(ph):
    clock = [1000.0]
    tid, client = await started(ph, clock)
    ph.engine.five_hour_watch.clock = lambda: clock[0]
    reads = answer_plan_usage(client)
    # Not watched: nothing is read.
    await main_request(ph, tid, {'id': 'msg_0', 'usage': usage(read=10)})
    assert await watch(ph, tid) == {'threadId': tid, 'watching': True, 'intervalSeconds': 60, 'expiresInSeconds': 900}
    # A subagent's request does not count.
    await main_request(ph, tid, {'id': 'msg_sub', 'parent': 'toolu_1', 'usage': usage(read=5)})
    await asyncio.sleep(0.05)
    assert reads == [] and rate_updates(ph) == []
    await main_request(ph, tid, {'id': 'msg_1', 'usage': usage(read=10)})
    await until(lambda: rate_updates(ph))
    update = rate_updates(ph)[-1]['rateLimits']
    assert update['primary'] == {'usedPercent': 62, 'usedPercentExact': 61.5, 'windowDurationMins': 300,
                                 'resetsAt': 4070908800}
    assert update['secondary']['windowDurationMins'] == 10080 and len(reads) == 1
    # Within the interval: not again.
    clock[0] += 59
    await main_request(ph, tid, {'id': 'msg_2', 'usage': usage(read=10)})
    await asyncio.sleep(0.05)
    assert len(reads) == 1
    clock[0] += 1
    await main_request(ph, tid, {'id': 'msg_3', 'usage': usage(read=10)})
    await until(lambda: len(rate_updates(ph)) == 2)
    assert len(reads) == 2
    # A renewal keeps it; without one the watch lapses.
    clock[0] += 600
    await watch(ph, tid)
    clock[0] += 899
    await main_request(ph, tid, {'id': 'msg_4', 'usage': usage(read=10)})
    await until(lambda: len(reads) == 3)
    clock[0] += 1
    await main_request(ph, tid, {'id': 'msg_5', 'usage': usage(read=10)})
    await asyncio.sleep(0.05)
    assert len(reads) == 3 and tid not in ph.engine.five_hour_watch.watches
    assert client.query_count == 7  # One per turn: the readings started no model request.


async def test_watch_capability_validation_stop_and_failed_reads(ph):
    caps = await ph.call('claude/capabilities')
    assert caps['fiveHourRateLimits'] == 'account/rateLimits/watch'
    assert ph.out[0]['result']['fiveHourRateLimits'] == 'account/rateLimits/watch'
    clock = [1000.0]
    tid, client = await started(ph, clock)
    ph.engine.five_hour_watch.clock = lambda: clock[0]
    for bad in ({'intervalSeconds': 29}, {'intervalSeconds': 3601}, {'intervalSeconds': 60.0},
                {'intervalSeconds': True}, {'other': 1}):
        assert (await ph.call('account/rateLimits/watch', {'threadId': tid, **bad}, error=True))['code'] == -32602
    assert ph.engine.five_hour_watch.watches == {}
    # A failed reading reports nothing and leaves the runtime working.
    reads = answer_plan_usage(client, RuntimeError('unavailable'))
    await watch(ph, tid, intervalSeconds=30)
    await main_request(ph, tid, {'id': 'msg_1', 'usage': usage(read=10)})
    await until(lambda: reads and not ph.engine.five_hour_watch.tasks)
    assert rate_updates(ph) == [] and ph.engine.driver.owners[tid].state == 'waiting'
    # intervalSeconds 0 ends the watch.
    assert await watch(ph, tid, intervalSeconds=0) == {'threadId': tid, 'watching': False, 'intervalSeconds': None,
                                                       'expiresInSeconds': None}
    clock[0] += 60
    await main_request(ph, tid, {'id': 'msg_2', 'usage': usage(read=10)})
    await asyncio.sleep(0.05)
    assert len(reads) == 1


async def test_watch_push_does_not_depend_on_the_cache_keepalive(ph):
    # Review P3-4: the 5-hour push follows main requests even without a keepalive.
    clock = [1000.0]
    tid, client = await started(ph, clock)
    ph.engine.five_hour_watch.clock = lambda: clock[0]
    ph.engine.cache_keepalive = None
    reads = answer_plan_usage(client)
    await watch(ph, tid)
    await main_request(ph, tid, {'id': 'msg_1', 'usage': usage(read=10)})
    await until(lambda: rate_updates(ph))
    assert len(reads) == 1 and rate_updates(ph)[-1]['rateLimits']['primary']['windowDurationMins'] == 300
