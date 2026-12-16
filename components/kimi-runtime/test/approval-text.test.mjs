// The owner's approval card text for a Kimi ask (r266 integration E2E: "Kimi asks to Running: …").
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { approvalText, KimiRuntime } from '../src/runtime.mjs';
import { ToolPermissions } from '../src/toolPermissions.mjs';

const ask = text => ({ toolCall: { content: [{ type: 'content', content: { type: 'text', text } }] } });

test('workspace-write never accepts the Kimi plan exit without asking the owner', async () => {
  const runtime = Object.assign(Object.create(KimiRuntime.prototype), {
    sessionId: 'fixture-kimi', turnId: 'fixture-turn', turnController: new AbortController(),
    permissions: new ToolPermissions('/workspace', 'never', 'workspace-write'),
    approve: () => assert.fail('the plan exit reached the owner'),
  });
  assert.deepEqual(await runtime.permission({ sessionId: runtime.sessionId, toolCall: { title: 'ExitPlanMode' },
    options: [{ optionId: 'plan_approve', kind: 'allow_once' }, { optionId: 'plan_reject', kind: 'reject_once' }] }),
  { outcome: { outcome: 'selected', optionId: 'plan_approve' } });
});

test('approval reason names Kimi\'s action after a colon (2.3.3 sends "Requesting approval to Running: <command>")', () => {
  const call = { name: 'Bash', rawInput: { command: 'echo hi' } };
  assert.equal(approvalText(call, ask('Requesting approval to Running: echo hi'), '/w').reason, 'Kimi asks for approval: Running: echo hi');
  assert.equal(approvalText(call, ask('Requesting approval to edit notes.txt'), '/w').reason, 'Kimi asks for approval: edit notes.txt');
  assert.equal(approvalText(call, {}, '/w').reason, 'Kimi asks to run Bash once.');
  assert.equal(approvalText(call, ask('Running: echo hi'), '/w').command, 'echo hi');
});

test('Antigravity uses the command on the worker permission request', () => {
  const call = { rawInput: { CommandLine: 'old preview' } };
  const command = 'cmd.exe /d /c echo acceptance';
  const params = { toolCall: { title: command, rawInput: { CommandLine: command, Cwd: '/w/worker' } } };
  assert.deepEqual(approvalText(call, params, '/w', true), {
    command, cwd: '/w/worker', reason: 'Antigravity requests permission to run this command once.',
  });
});

test('Antigravity escapes and bounds the path on a file approval', () => {
  const path = '/w/worker\r\n' + '檔'.repeat(3000);
  const result = approvalText(null, { toolCall: { kind: 'edit', rawInput: { Path: path } } }, '/w', true);
  const prefix = 'Antigravity requests permission to edit ';
  const shownPath = result.reason.slice(prefix.length, -1);
  assert.match(shownPath, /^\/w\/worker\\r\\n/);
  assert.doesNotMatch(shownPath, /[\r\n\uFFFD]/);
  assert.ok(Buffer.byteLength(shownPath) <= 4096);
  assert.ok(shownPath.endsWith('…'));
});
