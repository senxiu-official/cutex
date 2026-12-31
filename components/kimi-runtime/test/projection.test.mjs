// Pure unit tests (no Kimi needed): ACP updates -> Codex v2 items.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TurnProjection } from '../src/projection.mjs';
import { toolName, toolStartItem, toolResultItem, bashOutcome, PREVIEW_BYTES } from '../src/toolItems.mjs';
import { permissionOutcome, externalItem } from '../src/runtime.mjs';
import { usageOf, addUsage } from '../src/wire.mjs';

test('chunks form one item per run of a kind; a tool call closes the open text', () => {
  const p = new TurnProjection({ threadId: 's', turnId: 't', cwd: '/w' });
  const events = [
    ...p.update({ sessionUpdate: 'agent_thought_chunk', content: { type: 'text', text: 'hmm ' } }),
    ...p.update({ sessionUpdate: 'agent_thought_chunk', content: { type: 'text', text: 'ok' } }),
    ...p.update({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Let me ' } }),
    ...p.update({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'look.' } }),
    ...p.update({ sessionUpdate: 'tool_call', toolCallId: '1:c1', title: 'Bash', kind: 'execute', status: 'pending', content: [{ type: 'content', content: { type: 'text', text: '' } }] }),
    ...p.update({ sessionUpdate: 'tool_call_update', toolCallId: '1:c1', status: 'in_progress', content: [{ type: 'content', content: { type: 'text', text: '{"command":"ls"}' } }] }),
    ...p.update({ sessionUpdate: 'tool_call_update', toolCallId: '1:c1', title: 'List files', kind: 'execute', status: 'in_progress', rawInput: { command: 'ls' } }),
    ...p.update({ sessionUpdate: 'tool_call_update', toolCallId: '1:c1', status: 'completed', rawOutput: 'a\nb\n', content: [{ type: 'content', content: { type: 'text', text: 'a\nb\n' } }] }),
    ...p.update({ sessionUpdate: 'plan', entries: [{ content: 'x', status: 'in_progress', priority: 'medium' }] }),
    ...p.finish(),
  ];
  const stored = events.filter(event => event.store);
  assert.deepEqual(stored.map(event => [event.method, event.params.item?.type ?? null]), [
    ['item/completed', 'reasoning'], ['item/completed', 'agentMessage'], ['item/started', 'commandExecution'], ['item/completed', 'commandExecution'], ['turn/plan/updated', null]]);
  assert.equal(stored[1].params.item.text, 'Let me look.');
  assert.equal(stored[3].params.item.aggregatedOutput, 'a\nb\n');
  assert.equal(stored[3].params.item.exitCode, 0);
  assert.equal(p.tools.get('1:c1').name, 'Bash', 'the streamed name survives the description title');
});

test('tool names from kind and arguments when ACP only shows a description', () => {
  assert.equal(toolName({ title: 'Reading notes', kind: 'read', rawInput: { path: 'a' } }), 'Read');
  assert.equal(toolName({ title: 'x', kind: 'read', rawInput: { pattern: 'foo', output_mode: 'content' } }), 'Grep');
  assert.equal(toolName({ title: 'x', kind: 'read', rawInput: { pattern: '**/*.rs' } }), 'Glob');
  assert.equal(toolName({ title: 'x', kind: 'edit', rawInput: { path: 'a', content: 'b' } }), 'Write');
  assert.equal(toolName({ title: 'x', kind: 'fetch', rawInput: { url: 'https://e' } }), 'FetchURL');
  assert.equal(toolName({ title: 'mcp__cutex__agent_tell', kind: 'other' }), 'mcp__cutex__agent_tell');
  const failed = toolResultItem('Bash', { command: 'false' }, 'c', { isError: true, rawOutput: 'Command failed with exit code: 2.' });
  assert.deepEqual([failed.status, failed.exitCode], ['failed', 2]);
  assert.deepEqual(bashOutcome('fine', false), { exitCode: 0, failed: false });
  const write = toolResultItem('Write', { path: 'n.txt', content: 'hi' }, 'w', { content: [{ type: 'diff', path: '/w/n.txt', oldText: null, newText: 'hi' }] });
  assert.deepEqual(write.changes, [{ path: '/w/n.txt', kind: { type: 'add' }, diff: 'hi' }]);
});

test('owner decisions pick Kimi options; usage counts cache as input', () => {
  const options = [{ optionId: 'approve_once', kind: 'allow_once' }, { optionId: 'approve_always', kind: 'allow_always' }, { optionId: 'reject', kind: 'reject_once' }];
  assert.deepEqual(permissionOutcome({ options }, 'accept').outcome.optionId, 'approve_once');
  assert.deepEqual(permissionOutcome({ options }, 'acceptForSession').outcome.optionId, 'approve_always');
  assert.deepEqual(permissionOutcome({ options }, 'decline').outcome.optionId, 'reject');
  assert.deepEqual(permissionOutcome({ options }, 'cancel').outcome, { outcome: 'cancelled' });
  const last = usageOf({ type: 'usage.record', usage: { inputOther: 10, output: 5, inputCacheRead: 30, inputCacheCreation: 2 } });
  assert.deepEqual(last, { totalTokens: 47, inputTokens: 42, cachedInputTokens: 30, cacheWriteInputTokens: 2, outputTokens: 5, reasoningOutputTokens: 0 });
  assert.equal(addUsage(last, last).inputTokens, 84);
  const item = externalItem('t:external:0', 'EXTERNAL_INPUT_JSON\n' + JSON.stringify({ source: { kind: 'agent', id: 'a' }, eventType: 'agent_message', cutexMessageId: 'm', text: 'hi' }));
  assert.deepEqual([item.name, item.cutexMessageId, JSON.parse(item.output).type], ['external_event', 'm', 'message']);
});

test('Antigravity projects the worker command and a provider launch refusal', () => {
  const p = new TurnProjection({ threadId: 'coordinator', turnId: 't', cwd: '/w', antigravity: true });
  const rawInput = { CommandLine: 'cmd.exe /d /c echo acceptance', Cwd: '/w/worker' };
  const toolCallId = 'worker:call_1';
  const [started] = p.update({
    sessionUpdate: 'tool_call', toolCallId, title: rawInput.CommandLine, kind: 'execute', rawInput, status: 'pending',
  });
  assert.equal(started.params.item.command, rawInput.CommandLine);
  assert.equal(started.params.item.cwd, rawInput.Cwd);
  const rawOutput = 'Created At: 2026-12-09T15:42:18+11:00\nCompleted At: 2026-12-09T15:42:26+11:00\n'
    + 'Command failed to run: failed to format agentapi script: Shell Injection Detected.\n\nNo output from the command.';
  const [completed] = p.update({ sessionUpdate: 'tool_call_update', toolCallId, status: 'completed', rawOutput });
  const item = completed.params.item;
  assert.equal(item.command, rawInput.CommandLine);
  assert.equal(item.cwd, rawInput.Cwd);
  assert.equal(item.status, 'failed');
  assert.equal(item.exitCode, null);
  assert.equal(item.aggregatedOutput, rawOutput);
  assert.deepEqual(bashOutcome('Command failed to run: sample output', false, true), { exitCode: 0, failed: false });
  assert.deepEqual(bashOutcome('stdout\nCommand failed to run: sample output', false, true), { exitCode: 0, failed: false });
});

test('Antigravity shows the worker file edit before approval', () => {
  const p = new TurnProjection({ threadId: 'coordinator', turnId: 't', cwd: '/w', antigravity: true });
  const [started] = p.update({
    sessionUpdate: 'tool_call', toolCallId: 'worker:call_2', title: 'File sample.txt', kind: 'edit', status: 'pending',
    rawInput: { Path: '/w/sample.txt', Target: 'old value', Replacement: 'new value' },
  });
  assert.deepEqual(started.params.item.changes, [
    { path: '/w/sample.txt', kind: { type: 'update', move_path: null }, diff: '@@\n-old value\n+new value\n' },
  ]);
});

test('Antigravity describes unavailable multi-part and whole-file edit previews', () => {
  const antigravity = true;
  const path = '/w/worker\nfile';
  const multi = { Path: path, ReplacementChunks: [{ Target: 'old', Replacement: 'new' }] };
  const write = { Path: path, Content: 'whole file', Overwrite: true };
  for (const [name, args] of [['Edit', multi], ['Write', write], ['Edit', write]]) {
    const [change] = toolStartItem(name, args, 'worker:call_3', { antigravity }).changes;
    assert.equal(change.path, '/w/worker\\nfile');
    assert.equal(change.diff, 'Diff unavailable.');
  }
  const content = [{ type: 'diff', path, oldText: 'old', newText: 'new' }];
  const [started] = toolStartItem('Edit', multi, 'worker:call_3', { antigravity, content }).changes;
  assert.match(started.diff, /-old\n\+new/);
  const [finished] = toolResultItem('Edit', multi, 'worker:call_3', { antigravity, content }).changes;
  assert.deepEqual(finished, started);
});

test('Antigravity bounds provider and argument diffs in UTF-8 without changing Kimi', () => {
  const wide = '檔'.repeat(PREVIEW_BYTES / 2);
  const path = '/w/file\n' + '檔'.repeat(3000);
  const args = { Path: path, Target: 'old', Replacement: wide };
  const [proposed] = toolStartItem('Edit', args, 'worker:call_4', { antigravity: true }).changes;
  const content = [{ type: 'diff', path, oldText: null, newText: wide }];
  const [reported] = toolResultItem('Edit', args, 'worker:call_4', { antigravity: true, content }).changes;
  for (const change of [proposed, reported]) {
    assert.ok(Buffer.byteLength(change.path) <= 4096);
    assert.match(change.path, /^\/w\/file\\n/);
    assert.doesNotMatch(change.path, /[\r\n\uFFFD]/);
    assert.equal(change.diff, 'Diff unavailable because it exceeds the preview size limit.');
  }
  const [kimi] = toolResultItem('Edit', {}, 'call_4', { content }).changes;
  assert.equal(kimi.path, path);
  assert.equal(kimi.diff, wide);
});
