import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { KimiRuntime, antigravityCapabilities } from '../../kimi-runtime/src/runtime.mjs';

const fixture = join(dirname(fileURLToPath(import.meta.url)), 'mock-acp.mjs');
const catalog = join(dirname(fixture), 'mock-cutex-list.mjs');

test('Antigravity reuses ACP projection, model selection and original-id resume', async () => {
  const cwd = await mkdtemp(join(tmpdir(), 'cutex-antigravity-acp-'));
  const events = [];
  let runtime;
  try {
    const launch = () => new KimiRuntime({
      command: process.execPath,
      args: [fixture],
      cwd,
      database: join(cwd, 'timeline.sqlite'),
      env: process.env,
      provider: 'antigravity',
      instructions: 'synthetic cutex instructions',
      model: 'fast',
      emit: event => events.push(event),
    });
    runtime = launch();
    await runtime.initialize();
    assert.equal(runtime.sessionId, 'antigravity-fixture');
    assert.equal(runtime.selection.model, 'fast');
    assert.equal(runtime.currentMode, 'default');
    assert.equal(runtime.modelList().length, 2);
    assert.equal(antigravityCapabilities.steer, false);
    assert.equal(antigravityCapabilities.fork, false);
    await runtime.prompt('normal', [], [], 'owner-one');
    assert.deepEqual(events.filter(event => event.params?.item?.type === 'userMessage').map(event => event.params.item.clientId), ['owner-one']);
    assert.ok(events.some(event => event.method === 'item/agentMessage/delta'));
    assert.ok(events.some(event => event.method === 'item/reasoning/textDelta'));
    assert.equal(events.filter(event => event.method === 'turn/completed').at(-1).params.turn.status, 'completed');
    for (const input of ['needs verification', 'split verification']) {
      await runtime.prompt(input);
      const blocked = events.filter(event => event.method === 'turn/completed').at(-1);
      assert.equal(blocked.params.turn.status, 'failed');
      assert.equal(blocked.params.turn.error.code, 'antigravity_verification_required');
    }
    assert.ok(!events.some(event => JSON.stringify(event).includes('⚠ Verification Required')));
    await runtime.prompt('similar text');
    assert.equal(events.filter(event => event.method === 'turn/completed').at(-1).params.turn.status, 'completed');
    assert.ok(events.some(event => event.method === 'item/agentMessage/delta' && event.params.delta === '⚠ Verification takes time.'));
    await runtime.close();
    runtime = launch();
    await runtime.initialize();
    assert.equal(runtime.sessionId, 'antigravity-fixture');
    assert.equal(runtime.selection.model, 'fast');
    assert.ok(runtime.store.replay().some(event => event.params?.item?.type === 'userMessage' && event.params.item.clientId === 'owner-one'));
    await runtime.prompt('normal');
  } finally {
    await runtime?.close();
    await rm(cwd, { recursive: true, force: true });
  }
});

test('Antigravity sends only listed cutex MCP calls with consistent identity directly to the server', async t => {
  for (const { label, servers = ['cutex'], policy = 'on-request', authority = 'cutex', input = 'internal', catalogMode, approved = false } of [
    { label: 'listed name without optional identity fields', policy: 'never', approved: true },
    { label: 'listed name with matching identity fields', input: 'identified', approved: true },
    { label: 'listed Cutex tool with native authority', authority: 'native', approved: true },
    { label: 'no cutex server', servers: [] },
    { label: 'ambiguous server name', servers: ['cutex', 'cutex_agent'] },
    { label: 'forged title names an unlisted tool', input: 'unlisted' },
    { label: 'actual list excludes the ordinary agent_list tool', catalogMode: 'alarm_list' },
    { label: 'actual list fails to respond', catalogMode: 'fail' },
    { label: 'request tool name disagrees with a listed title', input: 'forgedName' },
    { label: 'request source disagrees with a listed title', input: 'forgedSource' },
    { label: 'request MCP server disagrees with a listed title', input: 'forgedServer' },
    { label: 'earlier update disagrees with a listed title', input: 'forgedUpdate' },
  ]) {
    await t.test(label, async () => {
      const cwd = await mkdtemp(join(tmpdir(), 'cutex-antigravity-mcp-'));
      const approvals = [], events = [];
      const runtime = new KimiRuntime({ command: process.execPath, args: [fixture], cwd,
        database: join(cwd, 'timeline.sqlite'), provider: 'antigravity', approvalPolicy: policy, agyApproval: { authority },
        instructions: 'synthetic cutex instructions', emit: event => events.push(event),
        approve: async request => { approvals.push(request.params.command); return { decision: 'decline' }; },
      });
      try {
        await runtime.initialize(servers.map(name => ({ name, command: process.execPath,
          args: [catalog, ...(catalogMode ? [catalogMode] : [])],
          env: [{ name: 'CUTEX_CATALOG_FIXTURE', value: 'registered-env' }],
        })));
        await runtime.prompt(input);
        assert.deepEqual(approvals, approved ? [] : [input === 'unlisted' ? 'Run mcp_cutex_unlisted_tool' : 'Run mcp_cutex_agent_list']);
        const item = events.find(event => event.method === 'item/completed' && event.params.item.id === 'internal').params.item;
        assert.equal(item.status, approved ? 'completed' : 'failed');
        if (approved) {
          assert.deepEqual([item.type, item.server, item.tool], ['mcpToolCall', 'cutex', 'agent_list']);
        }
      } finally {
        await runtime.close();
        await rm(cwd, { recursive: true, force: true });
      }
    });
  }
});

test('Antigravity applies advertised native modes and restarts with the explicit skip flag', async () => {
  const cwd = await mkdtemp(join(tmpdir(), 'cutex-antigravity-native-'));
  const events = [], observed = [];
  let runtime;
  const native = { authority: 'native', nativeMode: 'vendor-preview', skipPermissions: false };
  const launch = settings => new KimiRuntime({ command: process.execPath,
    args: settings.skipPermissions ? [fixture, '--dangerously-skip-permissions'] : [fixture],
    cwd, database: join(cwd, 'timeline.sqlite'), provider: 'antigravity', agyApproval: settings,
    instructions: 'synthetic cutex instructions', emit: event => events.push(event),
    onAgyApproval: state => observed.push(state),
  });
  const state = async () => {
    await runtime.prompt('approval state');
    return JSON.parse(events.findLast(event => event.method === 'item/agentMessage/delta').params.delta);
  };
  try {
    runtime = launch({ authority: 'cutex' });
    await runtime.initialize();
    assert.deepEqual(await state(), { mode: 'default', skip: false });
    assert.ok(observed.at(-1).nativeModes.some(mode => mode.id === 'vendor-preview'));
    await runtime.updateAgyApproval({ ...native, nativeMode: 'unknown' });
    assert.equal(observed.at(-1).code, 'acp_approval_mode_unavailable');
    assert.deepEqual(await state(), { mode: 'default', skip: false });
    await runtime.updateAgyApproval(native);
    assert.deepEqual(await state(), { mode: 'vendor-preview', skip: false });
    assert.equal(observed.at(-1).authority, 'native');
    const underway = runtime.prompt('approval state');
    assert.equal(await runtime.updateAgyApproval({ authority: 'cutex' }), false);
    await underway;
    await new Promise(resolve => setImmediate(resolve));
    for (let attempt = 0; attempt < 50 && observed.at(-1).authority !== 'cutex'; attempt++) {
      await new Promise(resolve => setTimeout(resolve, 10));
    }
    assert.deepEqual(await state(), { mode: 'default', skip: false });
    await runtime.updateAgyApproval(native);
    const restartSettings = { ...native, skipPermissions: true };
    assert.equal(await runtime.updateAgyApproval(restartSettings), false);
    await runtime.close();
    runtime = launch(restartSettings);
    await runtime.initialize();
    assert.equal(runtime.sessionId, 'antigravity-fixture');
    assert.deepEqual(await state(), { mode: 'vendor-preview', skip: true });
    assert.equal(observed.at(-1).skipPermissions, true);
  } finally {
    await runtime?.close();
    await rm(cwd, { recursive: true, force: true });
  }
});

test('Antigravity recovers from a rejected live mode and reloads permission flags from the owner setting', async () => {
  const cwd = await mkdtemp(join(tmpdir(), 'cutex-antigravity-recovery-'));
  const reports = [], events = [];
  let saved = { authority: 'cutex' };
  const runtime = new KimiRuntime({ command: process.execPath, args: [fixture],
    cwd, database: join(cwd, 'timeline.sqlite'), provider: 'antigravity',
    instructions: 'synthetic cutex instructions', liveness: { restartDelays: [10, 10], approvalPreflightTimeout: 30 },
    readAgyApproval: () => saved, onAgyApproval: report => reports.push(report),
    emit: event => events.push(event),
  });
  const waitFor = async predicate => {
    for (let i = 0; i < 100; i++) {
      if (predicate()) return;
      await new Promise(done => setTimeout(done, 20));
    }
    assert.fail('Antigravity did not recover');
  };
  const state = async () => {
    await runtime.prompt('approval state');
    return JSON.parse(events.findLast(event => event.method === 'item/agentMessage/delta').params.delta);
  };
  try {
    await runtime.initialize();
    await runtime.prompt('mode drift');
    assert.equal(reports.at(-1).mode, 'plan');
    assert.deepEqual(await state(), { mode: 'default', skip: false });
    await runtime.prompt('fail next mode');
    await runtime.prompt('mode drift');
    const turns = events.filter(event => event.method === 'turn/started').length;
    await assert.rejects(runtime.prompt('normal'), { data: { reason: 'threadBusy' } });
    assert.equal(events.filter(event => event.method === 'turn/started').length, turns);
    await waitFor(() => runtime.available && reports.at(-1).mode === 'default');
    await runtime.prompt('ignore next mode');
    await runtime.prompt('mode drift');
    await assert.rejects(runtime.prompt('normal'), { data: { reason: 'threadBusy' } });
    assert.ok(!events.some(event => event.params?.item?.content?.some?.(block => block.text === 'normal')));
    await waitFor(() => runtime.available && reports.at(-1).mode === 'default');
    await runtime.prompt('fail next mode');
    saved = { authority: 'native', nativeMode: 'vendor-preview' };
    await assert.rejects(runtime.updateAgyApproval(), { code: -32005 });
    assert.equal(reports.at(-1).code, 'acp_approval_apply_failed');
    await waitFor(() => runtime.available && reports.at(-1).authority === 'native');
    assert.deepEqual(await state(), { mode: 'vendor-preview', skip: false });

    saved = { ...saved, skipPermissions: true };
    assert.equal(await runtime.updateAgyApproval(), false);
    runtime.rpc.kill();
    await waitFor(() => runtime.available && reports.at(-1).skipPermissions);
    assert.deepEqual(await state(), { mode: 'vendor-preview', skip: true });
    saved = { authority: 'cutex' };
    assert.equal(await runtime.updateAgyApproval(), false);
    await waitFor(() => runtime.available && !reports.at(-1).skipPermissions);
    assert.deepEqual(await state(), { mode: 'default', skip: false });
    assert.equal(runtime.sessionId, 'antigravity-fixture');

    const spawn = runtime.spawn;
    runtime.liveness.restartDelays = [10, 100];
    runtime.spawn = () => { throw new Error('fixture provider is unavailable'); };
    runtime.rpc.kill();
    await waitFor(() => !runtime.recovering && reports.at(-1).code === 'acp_approval_recovery_failed');
    await assert.rejects(runtime.prepareAgyPrompt(), { data: { reason: 'acp_approval_recovery_failed' } });
    assert.equal(events.at(-1).params.status.type, 'idle');
    runtime.spawn = spawn;
    await runtime.updateAgyApproval();
    await waitFor(() => runtime.available);
    assert.deepEqual(await state(), { mode: 'default', skip: false });
  } finally {
    await runtime.close();
    await rm(cwd, { recursive: true, force: true });
  }
});

test('Antigravity tolerates a missing legacy setter and retries an observation write', async () => {
  const cwd = await mkdtemp(join(tmpdir(), 'cutex-antigravity-observation-'));
  let failWrite = true;
  let observed;
  const runtime = new KimiRuntime({ command: process.execPath, args: [fixture, '--legacy-mode-no-setter'],
    cwd, database: join(cwd, 'timeline.sqlite'), provider: 'antigravity',
    instructions: 'synthetic cutex instructions',
    onAgyApproval: report => {
      if (failWrite) throw new Error('fixture report rename failure');
      observed = report;
    },
  });
  try {
    await runtime.initialize();
    failWrite = false;
    await runtime.prompt('normal');
    for (let i = 0; i < 100 && !observed; i++) await new Promise(done => setTimeout(done, 20));
    assert.equal(observed?.mode, 'default');
    assert.equal(observed.applied, true);
  } finally {
    await runtime.close();
    await rm(cwd, { recursive: true, force: true });
  }
});

test('Native authority respects the delivery policy for remaining agy requests', async t => {
  for (const policy of ['never', 'on-request']) await t.test(policy, async () => {
    const cwd = await mkdtemp(join(tmpdir(), 'cutex-antigravity-native-policy-'));
    const approvals = [], events = [];
    const runtime = new KimiRuntime({ command: process.execPath, args: [fixture], cwd,
      database: join(cwd, 'timeline.sqlite'), provider: 'antigravity', approvalPolicy: policy, sandboxMode: 'read-only',
      agyApproval: { authority: 'native', nativeMode: 'vendor-preview' },
      instructions: 'synthetic cutex instructions', emit: event => events.push(event),
      approve: async request => { approvals.push(request); return { decision: 'acceptForSession' }; },
    });
    try {
      await runtime.initialize();
      for (const input of ['edit', 'edit', 'external']) {
        await runtime.prompt(input);
        const item = events.findLast(event => event.method === 'item/completed' && event.params.item.id === input).params.item;
        assert.equal(item.status, policy === 'never' ? 'failed' : 'completed');
        if (policy === 'never') assert.equal(item.error.code, 'acp_policy_read_only');
      }
      await runtime.prompt('agy auto tool');
      const automatic = events.find(event => event.method === 'item/completed' && event.params.item.id === 'agy-auto').params.item;
      assert.equal(automatic.status, 'completed');
      assert.equal(automatic.approvedBy, undefined);
      assert.equal(approvals.length, policy === 'never' ? 0 : 2);
    } finally {
      await runtime.close();
      await rm(cwd, { recursive: true, force: true });
    }
  });
});

test('Antigravity routes an early edit request to the owner and continues after approval', async () => {
  const cwd = await mkdtemp(join(tmpdir(), 'cutex-antigravity-approval-'));
  const approvals = [], events = [];
  const runtime = new KimiRuntime({ command: process.execPath, args: [fixture], cwd,
    database: join(cwd, 'timeline.sqlite'), provider: 'antigravity', approvalPolicy: 'on-request',
    instructions: 'synthetic cutex instructions', emit: event => events.push(event),
    approve: async request => { approvals.push(request); return { decision: 'accept' }; },
  });
  try {
    await runtime.initialize([{ name: 'cutex', command: process.execPath, args: [], env: [] }]);
    await runtime.prompt('external');
    const external = events.find(event => event.method === 'item/completed' && event.params.item.id === 'external').params.item;
    assert.deepEqual([external.type, external.namespace, external.tool], ['dynamicToolCall', 'antigravity', 'Run mcp_external_tool']);
    await runtime.prompt('edit');
    assert.deepEqual(approvals.map(ask => ask.method), ['item/commandExecution/requestApproval', 'item/fileChange/requestApproval']);
    assert.deepEqual(approvals[1].params.availableDecisions, ['accept', 'acceptForSession', 'decline', 'cancel']);
    assert.match(approvals[1].params.reason, /note\.txt/);
    assert.equal(events.filter(event => event.method === 'item/agentMessage/delta' && event.params.delta === 'Finished after the tool.').length, 2);
  } finally {
    await runtime.close();
    await rm(cwd, { recursive: true, force: true });
  }
});

test('Antigravity automatic policies and remembered grants apply to the requested tool scope', async t => {
  for (const { mode, policy, cases } of [
    { mode: 'danger-full-access', policy: 'never', cases: [['execute', null], ['editOutside', null], ['external', null]] },
    { mode: 'workspace-write', policy: 'never', cases: [['edit', null], ['execute', 'acp_policy_workspace_tool'], ['editOutside', 'acp_policy_workspace_path']] },
    { mode: 'read-only', policy: 'never', cases: [['edit', 'acp_policy_read_only'], ['execute', 'acp_policy_read_only']] },
    { mode: 'workspace-write', policy: 'on-request', cases: [['edit', null], ['edit', null], ['editOther', null]] },
  ]) await t.test(`${policy} with ${mode}`, async () => {
    const cwd = await mkdtemp(join(tmpdir(), 'cutex-antigravity-policy-'));
    const approvals = [], events = [];
    const runtime = new KimiRuntime({ command: process.execPath, args: [fixture], cwd,
      database: join(cwd, 'timeline.sqlite'), provider: 'antigravity', approvalPolicy: policy, sandboxMode: mode,
      instructions: 'synthetic cutex instructions', emit: event => events.push(event),
      approve: async request => { approvals.push(request); return { decision: 'acceptForSession' }; },
    });
    try {
      await runtime.initialize();
      for (const [input, code] of cases) {
        const first = events.length;
        await runtime.prompt(input);
        const items = events.slice(first).filter(event => event.method === 'item/completed' && event.params.item.id === input);
        assert.equal(items.length, 1);
        assert.equal(items[0].params.item.status, code ? 'failed' : 'completed');
        if (code) {
          assert.equal(items[0].params.item.error.code, code);
          assert.match(items[0].params.item.aggregatedOutput, new RegExp(code));
          assert.doesNotMatch(JSON.stringify(items[0]), /user denied/);
        }
      }
      assert.equal(approvals.length, policy === 'never' ? 0 : 2);
    } finally {
      await runtime.close();
      await rm(cwd, { recursive: true, force: true });
    }
  });
});
