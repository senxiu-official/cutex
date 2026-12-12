import { createHash } from 'node:crypto';
import { lstatSync, realpathSync } from 'node:fs';
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';

const object = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const FILE_TOOLS = new Set(['Write', 'Edit', 'MultiEdit', 'write', 'edit', 'multi_edit']);
const AGY_EDITS = new Set(['edit', 'write', 'write_to_file', 'replace_file_content', 'multi_replace_file_content']);
const AGY_EDIT_FIELDS = new Set(['Path', 'Cwd', 'Content', 'Overwrite', 'Target', 'Replacement', 'ReplacementChunks', 'AllowMultiple', 'Instruction']);
const WINDOWS_DEVICE = /^(?:con|prn|aux|nul|com[1-9¹²³]|lpt[1-9¹²³])(?:\.|$)/i;

function fileArgument(name, kind, args, antigravity) {
  if (!object(args)) return undefined;
  if (antigravity) {
    if (kind !== 'edit' || (name && (typeof name !== 'string' || !AGY_EDITS.has(name.toLowerCase()))) || !Object.keys(args).every(key => AGY_EDIT_FIELDS.has(key))) return undefined;
    if (typeof args.Content !== 'string' && typeof args.Replacement !== 'string' && !Array.isArray(args.ReplacementChunks)) return undefined;
    return typeof args.Path === 'string' ? args.Path : undefined;
  }
  if (!FILE_TOOLS.has(name)) return undefined;
  const paths = [args.file_path, args.path].filter(value => value !== undefined);
  return typeof paths[0] === 'string' && paths.every(path => path === paths[0]) ? paths[0] : undefined;
}

function safePath(raw) {
  if (typeof raw !== 'string' || !raw.trim() || /[\x00-\x1f]/.test(raw)) return false;
  const isWindows = process.platform === 'win32';
  const parts = (isWindows ? raw.replace(/^[A-Za-z]:[\\/]/, '') : raw).split(isWindows ? /[\\/]/ : '/');
  if (parts.includes('..')) return false;
  if (!isWindows) return true;
  return !/^[\\/]{2}/.test(raw) && !parts.some(part => part !== '.' && (/[. ]$|:/.test(part) || WINDOWS_DEVICE.test(part)));
}

/** Resolve through the nearest existing ancestor without following a dangling link. */
function canonicalTarget(target, requireFile) {
  const tail = [];
  let path = target;
  for (;;) {
    let stat;
    try { stat = lstatSync(path); }
    catch (error) {
      if (error.code !== 'ENOENT' || dirname(path) === path) return undefined;
      tail.unshift(relative(dirname(path), path));
      path = dirname(path);
      continue;
    }
    try {
      const canonical = realpathSync.native(path);
      if (requireFile && !tail.length) {
        // A hard link could change a different workspace's files in place.
        if (!stat.isFile() || stat.nlink !== 1) return undefined;
      }
      return join(canonical, ...tail);
    } catch { return undefined; }
  }
}

function fileTarget(raw, args, cwd, requireFile) {
  const base = args.Cwd ?? args.cwd ?? cwd;
  if (!safePath(raw) || !safePath(base)) return undefined;
  return canonicalTarget(resolve(cwd, base, raw), requireFile);
}

const within = (root, path) => {
  const rel = relative(root, path);
  return !!rel && !isAbsolute(rel) && rel !== '..' && !rel.startsWith(`..${sep}`);
};

const readOnly = { code: 'acp_policy_read_only', message: 'The read-only policy rejected this tool.' };
const restricted = { code: 'acp_policy_workspace_tool', message: 'Automatic approval in workspace-write mode covers file edits only.' };
const outside = { code: 'acp_policy_workspace_path', message: 'The file target could not be verified inside the workspace.' };
const unspecified = { code: 'acp_policy_auto_approval_unavailable', message: 'Automatic approval requires an explicit sandbox mode.' };

export class ToolPermissions {
  constructor(cwd, approvalPolicy, sandboxMode, readOnlyAlways = false) {
    this.cwd = cwd;
    this.never = approvalPolicy === 'never';
    this.sandbox = sandboxMode;
    this.readOnlyAlways = readOnlyAlways;
    this.allowed = new Set();
  }

  policy(tool) {
    if (this.readOnlyAlways || (this.never && this.sandbox === 'read-only')) return readOnly;
    if (!this.never) return null;
    if (this.sandbox === 'danger-full-access') return 'accept';
    if (this.sandbox !== 'workspace-write') return unspecified;
    const raw = fileArgument(tool.name, tool.kind, tool.args, tool.antigravity);
    if (!raw) return restricted;
    const target = fileTarget(raw, tool.args, this.cwd, true);
    let root;
    try { root = realpathSync.native(this.cwd); } catch { return outside; }
    return target && within(root, target) ? 'accept' : outside;
  }

  key(tool) {
    if (!object(tool.args) || !(tool.name || tool.title)) return undefined;
    const raw = fileArgument(tool.name, tool.kind, tool.args, tool.antigravity);
    const target = raw ? fileTarget(raw, tool.args, this.cwd, false) : undefined;
    if (raw && !target) return undefined;
    const identity = tool.name || tool.title;
    const encoded = JSON.stringify([identity, target ?? tool.args], (_, value) => object(value)
      ? Object.fromEntries(Object.entries(value).sort(([a], [b]) => a.localeCompare(b))) : value);
    return createHash('sha256').update(encoded).digest('hex');
  }

  remember(key) {
    if (!key) return;
    if (this.allowed.size >= 256) this.allowed.delete(this.allowed.values().next().value);
    this.allowed.add(key);
  }
}

export function policyDeniedItem(item, reason) {
  if (!item || !reason) return item;
  const text = `[${reason.code}] ${reason.message}`;
  return { ...item, status: 'failed', error: reason, aggregatedOutput: text,
    ...(item.type === 'dynamicToolCall' ? { success: false, contentItems: [{ type: 'inputText', text }] } : {}),
    ...(item.type === 'mcpToolCall' ? { result: null } : {}),
    ...(item.type === 'fileChange' ? { changes: (item.changes ?? []).map(change => ({ ...change, diff: '' })) } : {}),
  };
}
