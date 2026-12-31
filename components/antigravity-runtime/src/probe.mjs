import { isAbsolute } from 'node:path';
import { AcpRpc } from './shared/rpc.mjs';

const [exe, root] = process.argv.slice(2);
if (!exe || !root || !isAbsolute(exe) || !isAbsolute(root)) process.exit(2);
const rpc = new AcpRpc(exe, ['acp', '--stdio', '--disable-telemetry', '--gemini-dir', root], {
  cwd: process.cwd(), env: process.env, stopGrace: 1000, update() {}, permission() {
    return { outcome: { outcome: 'cancelled' } };
  },
});
let sessionId;
let facts = { status: 'unavailable', cliVersion: null, tier: null, models: [] };
const safe = (value, length) => typeof value === 'string' && value.length <= length && !/[\u0000-\u001f\u007f]/.test(value);
try {
  const init = await rpc.request('initialize', { protocolVersion: 1, clientCapabilities: {},
    clientInfo: { name: 'cutex-antigravity', version: '1' } }, 6000);
  if (init.protocolVersion !== 1 || init.agentInfo?.name !== 'Antigravity ACP Server' ||
      !safe(init.agentInfo.version, 64) || !init.agentCapabilities?.sessionCapabilities?.resume) {
    throw new Error('agy_acp_incompatible');
  }
  facts.cliVersion = init.agentInfo.version;
  const session = await rpc.request('session/new', { cwd: process.cwd(), mcpServers: [] }, 7000);
  sessionId = session.sessionId;
  if (!safe(sessionId, 256)) throw new Error('missing session');
  facts.status = 'ready';
  const tier = session._meta?.antigravity?.tier?.id;
  if (safe(tier, 64) && /^[a-zA-Z0-9-]+$/.test(tier)) facts.tier = tier;
  const model = session.configOptions?.find(option => option.category === 'model');
  const effort = session.configOptions?.find(option => option.category === 'thought_level');
  const modes = (effort?.options ?? []).flatMap(item => item.options ?? [item])
    .filter(item => ['low', 'medium', 'high', 'extra', 'xhigh', 'max'].includes(item.value))
    .map(item => ({ reasoningEffort: item.value, description: safe(item.name, 128) ? item.name : item.value }));
  facts.models = (model?.options ?? []).flatMap(item => item.options ?? [item]).slice(0, 100)
    .filter(item => safe(item.value, 128) && /^[a-zA-Z0-9._/-]+$/.test(item.value))
    .map(item => ({
      id: item.value,
      displayName: safe(item.name, 128) ? item.name : item.value,
      inputModalities: item.value === model.currentValue && init.agentCapabilities?.promptCapabilities?.image ? ['text', 'image'] : ['text'],
      supportedReasoningEfforts: item.value === model.currentValue ? modes : [],
      defaultReasoningEffort: item.value === model.currentValue && modes.some(mode => mode.reasoningEffort === effort?.currentValue) ? effort.currentValue : null,
      isDefault: item.value === model.currentValue,
    }));
} catch (error) {
  if (error?.code === -32000) facts.status = 'signedOut';
} finally {
  if (sessionId) {
    try { await rpc.request('session/close', { sessionId }, 1000); } catch {}
  }
  await rpc.close();
}
process.stdout.write(JSON.stringify(facts) + '\n');
