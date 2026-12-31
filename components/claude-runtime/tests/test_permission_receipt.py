from unittest.mock import AsyncMock

import pytest

from cute_claude import sdk_runtime
from test_persistent import ph


@pytest.mark.parametrize('receipt,stored', [
    ({'mode': 'auto'}, 'auto'),
    ({'mode': 'default'}, 'default'),
    ({'mode': 'acceptEdits'}, 'acceptEdits'),
    ({'mode': 'plan'}, 'default'),
    (None, 'default'),
    ({'mode': 'unknown'}, 'default'),
])
async def test_set_mode_reports_and_records_confirmed_outcome(ph, receipt, stored):
    thread = await ph.thread()
    await ph.call('claude/approvals/set', {'threadId': thread, 'mode': 'default'})
    await ph.call('claude/runtime/start', {'threadId': thread})
    client = ph.sdk.clients[-1]
    client.set_permission_mode = AsyncMock(return_value=receipt)
    confirmed = receipt.get('mode') if receipt else None
    reply = await ph.call('claude/approvals/set', {'threadId': thread, 'mode': 'auto'}, error=confirmed != 'auto')
    client.set_permission_mode.assert_awaited_once_with('auto')
    if confirmed == 'auto':
        assert reply['mode'] == 'auto'
    else:
        actual = confirmed if confirmed != 'unknown' else None
        assert reply['data'] == {'requestedMode': 'auto', 'actualMode': actual}
    assert ph.server.approvals.mode(thread) == stored
    assert ph.server.approvals.planning(thread) is (confirmed == 'plan')


async def test_permission_rejection_keeps_previous_mode(ph):
    thread = await ph.thread()
    await ph.call('claude/approvals/set', {'threadId': thread, 'mode': 'default'})
    await ph.call('claude/runtime/start', {'threadId': thread})
    ph.sdk.clients[-1].set_permission_mode = AsyncMock(side_effect=RuntimeError('refused'))
    error = await ph.call('claude/approvals/set', {'threadId': thread, 'mode': 'auto'}, error=True)
    assert error['code'] == -32020
    assert ph.server.approvals.effective_mode(thread) == 'default'


async def test_plan_confirmation_and_restore_keep_saved_preference_separate(ph):
    thread = await ph.thread()
    approvals = ph.server.approvals
    await approvals.configure(thread, 'default')
    await ph.call('claude/runtime/start', {'threadId': thread})
    set_mode = AsyncMock(side_effect=[None, {'mode': 'plan'}, {'mode': 'plan'}, {'mode': 'plan'}, {'mode': 'auto'}])
    ph.sdk.clients[-1].set_permission_mode = set_mode
    with pytest.raises(Exception, match='did not confirm permission mode plan'):
        await approvals.set_plan(thread, True)
    assert approvals.effective_mode(thread) == 'default'
    await approvals.set_plan(thread, True)
    await approvals.configure(thread, 'auto')
    assert approvals.mode(thread) == 'auto'
    assert approvals.effective_mode(thread) == 'plan'
    with pytest.raises(Exception, match='reported permission mode plan, not auto'):
        await approvals.set_plan(thread, False)
    assert approvals.effective_mode(thread) == 'plan'
    await approvals.set_plan(thread, False)
    assert approvals.effective_mode(thread) == 'auto'
    assert [call.args for call in set_mode.await_args_list] == [('plan',), ('plan',), ('plan',), ('auto',), ('auto',)]


async def test_legacy_sdk_uses_its_pre_receipt_contract(ph, monkeypatch):
    monkeypatch.setattr(sdk_runtime, 'version', lambda _: '0.2.190')
    thread = await ph.thread()
    await ph.call('claude/runtime/start', {'threadId': thread})
    ph.sdk.clients[-1].set_permission_mode = AsyncMock(return_value=None)
    reply = await ph.call('claude/approvals/set', {'threadId': thread, 'mode': 'auto'})
    assert reply['mode'] == ph.server.approvals.effective_mode(thread) == 'auto'
