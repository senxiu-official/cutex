import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { closeSync, existsSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';

const key = 'sk-' + 'fake-kimi-startup-regression-a41d9';
const packageRoot = fileURLToPath(new URL('../', import.meta.url));
const provider = `
  import { createInterface } from 'node:readline';
  import { writeFileSync } from 'node:fs';
  const input = createInterface({ input: process.stdin });
  input.once('line', line => {
    const { id, method } = JSON.parse(line);
    if (method !== 'initialize') process.exit(70);
    writeFileSync(process.env.ACP_FIXTURE_SEEN, method);
    const message = 'synthetic provider diagnostic: ' + process.env.ACP_FIXTURE_KEY;
    process.stderr.write(message + '\\n');
    process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id, error: { code: -32000, message } }) + '\\n');
  });
`;

function runEntry(t, name, config, legacy = false) {
  const root = mkdtempSync(join(tmpdir(), 'cutex-startup-log-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const entry = fileURLToPath(new URL(`../../${name}-runtime/src/server.mjs`, import.meta.url));
  const log = join(root, 'adapter.log');
  const fd = openSync(log, 'a', 0o600);
  const ready = join(root, 'ready.json');
  const seen = join(root, 'initialize-seen');
  const configPath = join(root, config ? 'launch.json' : key + '.json');
  try {
    if (config) {
      writeFileSync(configPath, JSON.stringify({
        command: process.execPath,
        args: ['--input-type=module', '-e', provider],
        cwd: root,
        env: { ACP_FIXTURE_KEY: key, ACP_FIXTURE_SEEN: seen },
        database: join(root, 'timeline.sqlite'),
        readyFile: ready,
        token: 'fixture-local-app-server-token',
      }), { mode: 0o600 });
    }
    // The daemon gives stdout and stderr the same append-only adapter log.
    const child = spawnSync(process.execPath, legacy ? [entry] : [entry, '--cutex-daemon-pipe'], {
      cwd: root,
      env: { DSH_CUTEX_CONFIG: configPath, DSH_INSTALL_ROOT: packageRoot, CUTEX_ACP_NODE_ROOT: packageRoot },
      stdio: ['pipe', fd, fd],
      input: legacy ? undefined : 'a'.repeat(64),
      windowsHide: true,
      timeout: 15000,
    });
    assert.ifError(child.error);
    assert.equal(child.status, legacy ? 78 : 1);
  } finally {
    closeSync(fd);
  }
  assert.equal(existsSync(ready), false);
  if (config && !legacy) assert.equal(readFileSync(seen, 'utf8'), 'initialize');
  else assert.equal(existsSync(seen), false);
  const output = readFileSync(log, 'utf8').trim();
  assert.equal(output.includes(key), false, 'synthetic key reached adapter.log');
  return output;
}

test('old daemons launching interactive ACP adapters receive an immediate upgrade diagnostic', async t => {
  for (const name of ['antigravity', 'kimi', 'dsh']) {
    await t.test(name, t => assert.match(runEntry(t, name, true, true), /^acp_daemon_transport_required:/));
  }
});

test('Kimi config and ACP startup errors leave only stable diagnostics in adapter.log', async t => {
  await t.test('config file error', t => {
    assert.equal(runEntry(t, 'kimi', false),
      'Kimi app-server startup failed (kimi_start_config_failed); check explicit config and private runtime paths.');
  });
  await t.test('ACP initialize error', t => {
    assert.equal(runEntry(t, 'kimi', true),
      'Kimi app-server startup failed (kimi_start_server_failed); check explicit config and private runtime paths.');
  });
});

test('DSH and Antigravity keep raw ACP initialize errors out of adapter.log', async t => {
  await t.test('DSH', t => {
    assert.equal(runEntry(t, 'dsh', true),
      'DSH app-server startup failed; check explicit config and private runtime paths.');
  });
  await t.test('Antigravity', t => {
    assert.equal(runEntry(t, 'antigravity', true), 'antigravity_signed_out');
  });
});
