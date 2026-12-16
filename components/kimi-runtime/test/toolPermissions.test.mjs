import { strict as assert } from 'node:assert';
import { mkdtempSync, mkdirSync, rmSync, symlinkSync, linkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { ToolPermissions } from '../src/toolPermissions.mjs';

test('automatic file approval checks canonical paths, including dangling paths under a junction', t => {
  const root = mkdtempSync(join(tmpdir(), 'cutex-acp-policy-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const cwd = join(root, 'workspace');
  const elsewhere = join(root, 'workspace-other');
  mkdirSync(cwd);
  mkdirSync(elsewhere);
  const outside = join(elsewhere, 'existing');
  writeFileSync(outside, 'fixture');
  symlinkSync(elsewhere, join(cwd, 'redirect'), process.platform === 'win32' ? 'junction' : 'dir');
  linkSync(outside, join(cwd, 'hardlink'));
  const policy = new ToolPermissions(cwd, 'never', 'workspace-write');
  const edit = file_path => ({ name: 'Edit', args: { file_path } });
  assert.equal(policy.policy(edit('new.txt')), 'accept');
  for (const path of [outside, 'redirect/new.txt', 'redirect/existing', '../workspace-other/new', 'hardlink']) {
    assert.equal(policy.policy(edit(path)).code, 'acp_policy_workspace_path');
  }
  assert.equal(policy.policy({ name: 'Bash', args: { command: 'fixture' } }).code, 'acp_policy_workspace_tool');
  assert.equal(policy.policy({ name: 'Edit', args: { file_path: 'new', path: outside } }).code, 'acp_policy_workspace_tool');
});
