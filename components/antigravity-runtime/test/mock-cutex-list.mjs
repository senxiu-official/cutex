import assert from 'node:assert/strict';
import { createInterface } from 'node:readline';

assert.equal(process.env.CUTEX_CATALOG_FIXTURE, 'registered-env');
let initialized = false;
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params } = JSON.parse(line);
  if (method === 'notifications/initialized') {
    initialized = true;
    continue;
  }
  let result;
  if (method === 'initialize') {
    assert.equal(params.protocolVersion, '2024-11-05');
    result = { protocolVersion: params.protocolVersion, capabilities: { tools: {} } };
  } else {
    assert.equal(method, 'tools/list');
    assert.ok(initialized);
    if (process.argv[2] === 'fail') break;
    result = { tools: [{ name: process.argv[2] ?? 'agent_list' }] };
  }
  process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id, result }) + '\n');
}
