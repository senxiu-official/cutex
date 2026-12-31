"""Replay of synthetic SDK notifications through main and hidden side turns."""
import pytest

from test_reasoning import delta, item_events, result, run, sh, start, stop, stream
from test_side_chats import native, ph, read, settle


FIRST = '6874fce7-dff4-4da5-9a0e-2558263a7377'
SECOND = 'dea07312-9f9a-4a82-a30b-f231432bd120'
THIRD = '71ad0170-d64d-43af-84c5-ad3c74fe1089'
SUMMARY = 'Heading A\n\nHeading B'
EXTENDED = SUMMARY + '\n\nHeading C'


def snapshot(sid, *parts, uuid=FIRST):
    return {'type': 'assistant', 'session_id': sid, 'uuid': uuid, 'content': [
        {'type': 'thinking', 'thinking': part} for part in parts]}


def begin(sid, mid):
    return stream(sid, {'type': 'message_start', 'message': {'id': mid, 'role': 'assistant'}})


def streamed(sid, index, *chunks):
    return [start(sid, index, 'thinking'),
            *(delta(sid, index, 'thinking_delta', thinking=part) for part in chunks), stop(sid, index)]


def rows(h, turn):
    return [i for i in h.store.items(turn) if i['type'] == 'reasoning']


def assert_one(events, summary):
    starts = [p for m, t, p in events if t == 'reasoning' and m == 'item/started']
    completed = [p for m, t, p in events if t == 'reasoning' and m == 'item/completed']
    assert len(starts) == 1
    assert {p['id'] for p in completed} == {starts[0]['id']}
    assert completed[-1]['summary'] == [summary]
    assert all(p['itemId'] == starts[0]['id'] for m, _, p in events if m.startswith('item/reasoning/'))
    return starts[0]['id']


@pytest.mark.parametrize('mode', ['canonical', 'stream-confirm', 'restart', 'stream-replay'])
async def test_repeated_and_cumulative_updates_share_identity(sh, mode):
    def script(sid):
        if mode == 'stream-replay':
            return [begin(sid, 'msg_one'), *streamed(sid, 0, SUMMARY),
                    begin(sid, 'msg_one'), *streamed(sid, 0, 'Head', 'ing A\n\nHeading B\n\nHeading C'),
                    snapshot(sid, EXTENDED), result(sid)]
        events = []
        if mode == 'stream-confirm':
            events.extend([begin(sid, 'msg_one'), *streamed(sid, 0, SUMMARY)])
        for text in (SUMMARY, SUMMARY, EXTENDED):
            if mode == 'restart':
                events.append(stream(sid, {'type': 'message_start'}))
            events.append(snapshot(sid, text))
        return events + [result(sid)]
    tid, turn = await run(sh, script)
    events = item_events(sh, turn)
    rid = assert_one(events, EXTENDED)
    assert [p['summary'] for m, t, p in events if t == 'reasoning' and m == 'item/completed'] == [[SUMMARY], [EXTENDED]]
    if mode == 'stream-replay':
        assert ''.join(p['delta'] for m, _, p in events if m == 'item/reasoning/summaryTextDelta') == EXTENDED
    assert rows(sh, turn) == [{'type': 'reasoning', 'id': rid, 'summary': [EXTENDED], 'content': []}]
    history = await sh.call('thread/turns/list', {'threadId': tid, 'itemsView': 'full'})
    assert [item for item in history['data'][0]['items'] if item['type'] == 'reasoning'] == rows(sh, turn)


async def test_distinct_blocks_and_messages_never_merge_by_prefix_or_equal_text(sh):
    def script(sid):
        return [snapshot(sid, 'Yes', 'Yesterday'), snapshot(sid, 'Yes', 'Yesterday revised', 'Yes'),
                snapshot(sid, 'Yes', uuid=SECOND), snapshot(sid, 'Yes', uuid=None),
                snapshot(sid, 'Yes', uuid=None), result(sid)]
    _, turn = await run(sh, script)
    items = rows(sh, turn)
    assert [i['summary'][0] for i in items] == ['Yes', 'Yesterday revised', 'Yes', 'Yes', 'Yes', 'Yes']
    assert len({i['id'] for i in items}) == 6


async def test_interrupted_stream_replay_keeps_the_completed_summary(sh):
    def script(sid):
        return [begin(sid, 'msg_one'), *streamed(sid, 0, EXTENDED), snapshot(sid, EXTENDED),
                begin(sid, 'msg_one'), start(sid, 0, 'thinking'),
                delta(sid, 0, 'thinking_delta', thinking='Head')]
    _, turn = await run(sh, script)
    assert_one(item_events(sh, turn), EXTENDED)
    assert [i['summary'] for i in rows(sh, turn)] == [[EXTENDED]]


async def test_first_confirmation_can_arrive_after_the_next_message_start(sh):
    def script(sid):
        return [begin(sid, 'msg_one'), *streamed(sid, 0, 'first'),
                begin(sid, 'msg_two'), *streamed(sid, 0, 'second'),
                {**snapshot(sid, 'first!'), 'message_id': 'msg_one'},
                {**snapshot(sid, 'second!', uuid=SECOND), 'message_id': 'msg_two'}, result(sid)]
    _, turn = await run(sh, script)
    assert [i['summary'] for i in rows(sh, turn)] == [['first!'], ['second!']]


async def test_stream_confirmation_and_late_revision_do_not_steal_next_block(sh):
    def script(sid):
        return [begin(sid, 'msg_one'), *streamed(sid, 0, 'same'), snapshot(sid, 'same'),
                begin(sid, 'msg_two'), *streamed(sid, 0, 'other'),
                snapshot(sid, 'corrected'), snapshot(sid, 'other', uuid=SECOND), result(sid)]
    _, turn = await run(sh, script)
    assert [i['summary'] for i in rows(sh, turn)] == [['corrected'], ['other']]


@pytest.mark.parametrize('uuids', [(None, None), (FIRST, SECOND), (FIRST, FIRST)])
async def test_sdk_parser_streams_two_blocks_with_the_same_message_id(sh, uuids):
    parse = pytest.importorskip('claude_agent_sdk._internal.message_parser').parse_message
    def script(sid):
        def events():
            yield begin(sid, 'msg_real')
            yield start(sid, 0, 'redacted_thinking')
            yield stop(sid, 0)
            for index, text in enumerate(['Yes', 'Yesterday'], 1):
                yield from streamed(sid, index, text)
                yield {'type': 'assistant', 'session_id': sid,
                       'uuid': uuids[index - 1],
                       'message': {'id': 'msg_real', 'model': 'fixture', 'content': [
                           {'type': 'thinking', 'thinking': text, 'signature': f'test-{index}'}]}}
        for i, event in enumerate(events()):
            event.setdefault('uuid', f'event-{i}')
            yield parse(event)
        yield result(sid)
    _, turn = await run(sh, script)
    assert [i['summary'] for i in rows(sh, turn)] == [[], ['Yes'], ['Yesterday']]


@pytest.mark.parametrize('uuid', [FIRST, None])
async def test_split_confirmations_then_a_full_message_follow_stream_positions(sh, uuid):
    def script(sid):
        def confirm(*parts):
            return {**snapshot(sid, *parts, uuid=uuid), 'message_id': 'msg_one'}
        return [begin(sid, 'msg_one'), *streamed(sid, 0, 'a'), confirm('a'),
                *streamed(sid, 2, 'b'), confirm('b'), confirm('b!'),
                confirm('a!', 'b!!'), result(sid)]
    _, turn = await run(sh, script)
    assert [i['summary'] for i in rows(sh, turn)] == [['a!'], ['b!!']]
    assert len([1 for m, t, _ in item_events(sh, turn) if t == 'reasoning' and m == 'item/started']) == 2


async def test_canonical_message_id_without_uuid_and_without_stream(sh):
    def script(sid):
        return [{**snapshot(sid, part, uuid=None), 'message_id': 'msg_one'}
                for part in (SUMMARY, SUMMARY, EXTENDED)] + [result(sid)]
    _, turn = await run(sh, script)
    assert_one(item_events(sh, turn), EXTENDED)


async def test_multiple_unconfirmed_blocks_are_matched_in_order_even_if_text_changes(sh):
    def script(sid):
        return [begin(sid, 'msg_one'), *streamed(sid, 0, 'first'), *streamed(sid, 1, 'second'),
                snapshot(sid, 'second', 'corrected'), result(sid)]
    _, turn = await run(sh, script)
    assert [i['summary'] for i in rows(sh, turn)] == [['second'], ['corrected']]


def delayed_confirmation(sid, second=SECOND, replay='alpha'):
    def confirm(text, uuid):
        return {**snapshot(sid, text, uuid=uuid), 'message_id': 'msg_one'}
    return [begin(sid, 'msg_one'), *streamed(sid, 0, 'alpha'), confirm('alpha', FIRST),
            *streamed(sid, 1, 'beta'), confirm(replay, FIRST), confirm('beta', second)]


def rotating_snapshots(sid, with_stream):
    events = [begin(sid, 'msg_one'), *streamed(sid, 0, 'A')] if with_stream else []
    for uuid, text in [(FIRST, 'A'), (SECOND, 'A'), (THIRD, 'A more')]:
        events.append({**snapshot(sid, text, uuid=uuid), 'message_id': 'msg_one'})
    return events


@pytest.mark.parametrize('second,replay', [(SECOND, 'alpha'), (SECOND, 'revised'), (FIRST, 'alpha')])
async def test_late_callback_keeps_the_next_stream_position_free(sh, second, replay):
    _, turn = await run(sh, lambda sid: [*delayed_confirmation(sid, second, replay), result(sid)])
    items = rows(sh, turn)
    assert [i['summary'][0] for i in items] == [replay, 'beta']
    starts = [p['id'] for m, t, p in item_events(sh, turn) if m == 'item/started' and t == 'reasoning']
    assert starts == [i['id'] for i in items]
    assert [p['summary'] for m, t, p in item_events(sh, turn)
            if m == 'item/completed' and t == 'reasoning' and p['id'] == starts[1]] == [['beta']]


@pytest.mark.parametrize('with_stream', [True, False])
async def test_new_uuids_for_one_block_update_the_same_item(sh, with_stream):
    _, turn = await run(sh, lambda sid: [*rotating_snapshots(sid, with_stream), result(sid)])
    assert [i['summary'][0] for i in rows(sh, turn)] == ['A more']
    assert_one(item_events(sh, turn), 'A more')


def independent_callbacks(sid, mode):
    def confirm(text, uuid):
        return {**snapshot(sid, text, uuid=uuid), 'message_id': 'msg_one'}

    events = [begin(sid, 'msg_one'), *streamed(sid, 0, 'first')] if mode == 'first-stream' else []
    events.extend([confirm('first', FIRST), confirm('second', SECOND)])
    if mode == 'late':
        events.extend([confirm('first', FIRST), confirm('third', THIRD)])
    return events


@pytest.mark.parametrize('mode', ['no-stream', 'first-stream', 'late'])
async def test_independent_single_blocks_without_new_stream_positions_survive_history(sh, mode):
    tid, turn = await run(sh, lambda sid: [*independent_callbacks(sid, mode), result(sid)])
    items = rows(sh, turn)
    expected = ['first', 'second', 'third'] if mode == 'late' else ['first', 'second']
    assert [i['summary'][0] for i in items] == expected
    assert len({i['id'] for i in items}) == len(expected)
    history = await sh.call('thread/turns/list', {'threadId': tid, 'itemsView': 'full'})
    assert [i for i in history['data'][0]['items'] if i['type'] == 'reasoning'] == items


@pytest.mark.parametrize('confirm_second', [False, True])
async def test_late_uuidless_callback_never_rewrites_the_second_stream(sh, confirm_second):
    def script(sid):
        def confirm(text):
            return {**snapshot(sid, text, uuid=None), 'message_id': 'msg_one'}
        events = [begin(sid, 'msg_one'), *streamed(sid, 0, 'alpha'), confirm('alpha'),
                  *streamed(sid, 1, 'beta'), confirm('alpha')]
        if confirm_second:
            events.append(confirm('beta'))
        return events + [result(sid)]
    _, turn = await run(sh, script)
    assert [i['summary'] for i in rows(sh, turn)] == [['alpha'], ['beta']]
    assert [p['summary'] for m, t, p in item_events(sh, turn)
            if m == 'item/completed' and t == 'reasoning'] == [['alpha'], ['beta']]


async def test_a_late_replay_does_not_redirect_the_next_new_uuid_to_an_older_block(sh):
    def script(sid):
        events = delayed_confirmation(sid)
        events.extend([{**snapshot(sid, 'alpha'), 'message_id': 'msg_one'},
                       {**snapshot(sid, 'beta!', uuid=THIRD), 'message_id': 'msg_one'}])
        return events + [result(sid)]
    _, turn = await run(sh, script)
    assert [i['summary'] for i in rows(sh, turn)] == [['alpha'], ['beta!']]


async def test_uuid_replay_can_omit_message_id_but_cannot_cross_explicit_messages(sh):
    def script(sid):
        return [snapshot(sid, 'first'), {**snapshot(sid, 'first!'), 'message_id': 'msg_one'},
                snapshot(sid, 'first!!'), {**snapshot(sid, 'second'), 'message_id': 'msg_two'},
                result(sid)]
    _, turn = await run(sh, script)
    assert [i['summary'] for i in rows(sh, turn)] == [['first!!'], ['second']]


@pytest.mark.parametrize('mode', ['stable-stream', 'stable', 'delayed', 'rotating-stream', 'rotating', 'independent'])
async def test_repeated_snapshot_in_hidden_side_thread_is_stable_across_reads(ph, native, monkeypatch, mode):
    tid = await ph.thread()
    first = await ph.turn(tid, 'parent')
    await ph.drain()
    original = ph.sdk.ClaudeSDKClient.receive_messages

    async def replay(self):
        injected = False
        async for message in original(self):
            if not injected and message.get('type') in ('assistant', 'result'):
                injected = True
                sid = message['session_id']
                if mode == 'delayed':
                    updates = delayed_confirmation(sid)
                elif mode == 'independent':
                    updates = independent_callbacks(sid, 'late')
                elif mode.startswith('rotating'):
                    updates = rotating_snapshots(sid, mode == 'rotating-stream')
                else:
                    updates = [begin(sid, 'msg_side'), *streamed(sid, 0, SUMMARY)] if mode == 'stable-stream' else []
                    updates.extend(snapshot(sid, text) for text in (SUMMARY, SUMMARY, EXTENDED))
                for event in updates:
                    yield event
            yield message

    monkeypatch.setattr(ph.sdk.ClaudeSDKClient, 'receive_messages', replay)
    chat = (await ph.call('claude/side/open', {'threadId': tid, 'lastTurnId': first, 'anchorTurnId': first}))['chat']
    await ph.call('claude/side/send', {'threadId': tid, 'chatId': chat['id'], 'text': 'side', 'clientMessageId': 'msg1'})
    final = await settle(ph, tid, chat['id'])
    events = [(e['method'], e['params'].get('item', {}).get('type'), e['params'].get('item', e['params']))
              for e in final['events']]
    if mode in ('delayed', 'independent'):
        expected = ['alpha', 'beta'] if mode == 'delayed' else ['first', 'second', 'third']
        starts = [p['id'] for m, t, p in events if m == 'item/started' and t == 'reasoning']
        assert len(set(starts)) == len(starts) == len(expected)
        assert [(p['id'], p['summary']) for m, t, p in events if m == 'item/completed' and t == 'reasoning'] == [
            (rid, [text]) for rid, text in zip(starts, expected)]
    else:
        assert_one(events, 'A more' if mode.startswith('rotating') else EXTENDED)
    for _ in range(3):
        assert (await read(ph, tid, chat['id']))['events'] == final['events']
    assert not rows(ph, first)
