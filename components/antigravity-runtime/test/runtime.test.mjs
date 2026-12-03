import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { KimiRuntime, antigravityCapabilities } from '../../kimi-runtime/src/runtime.mjs';

const fixture = join(dirname(fileURLToPath(import.meta.url)), 'mock-acp.mjs');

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
    await runtime.prompt('normal');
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
  } finally {
    await runtime?.close();
    await rm(cwd, { recursive: true, force: true });
  }
});
