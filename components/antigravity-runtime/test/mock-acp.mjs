import { createInterface } from 'node:readline';
import assert from 'node:assert/strict';

const sessionId = 'antigravity-fixture';
const capabilities = { promptCapabilities: { image: true }, sessionCapabilities: { resume: {} },
  _meta: { antigravity: { systemPrompt: { append: true } } } };
const mode = { id: 'mode', category: 'mode', type: 'select', currentValue: 'plan',
  options: [{ value: 'default', name: 'Default' }, { value: 'plan', name: 'Plan' }] };
const model = { id: 'model', category: 'model', type: 'select', currentValue: 'large',
  options: [{ group: 'Gemini', options: [{ value: 'fast', name: 'Fast' }, { value: 'large', name: 'Large' }] }] };
const configOptions = [mode, model];
const write = msg => process.stdout.write(JSON.stringify({ jsonrpc: '2.0', ...msg }) + '\n');
const update = (sessionUpdate, text) => write({ method: 'session/update', params: {
  sessionId, update: { sessionUpdate, content: { type: 'text', text } },
} });

createInterface({ input: process.stdin }).on('line', line => {
  const { id, method, params } = JSON.parse(line);
  let result = {};
  switch (method) {
    case 'initialize':
      result = { protocolVersion: 1, agentCapabilities: capabilities };
      break;
    case 'session/new':
    case 'session/resume':
      assert.equal(params._meta.antigravity.systemPrompt.append, 'synthetic cutex instructions');
      if (method === 'session/resume') assert.equal(params.sessionId, sessionId);
      result = { sessionId, configOptions };
      break;
    case 'session/set_config_option':
      configOptions.find(option => option.id === params.configId).currentValue = params.value;
      result = { configOptions };
      break;
    case 'session/prompt':
      if (params.prompt[0].text === 'needs verification') {
        update('agent_message_chunk', '\n⚠ Verification Required\n');
      } else if (params.prompt[0].text === 'split verification') {
        update('agent_message_chunk', '\n⚠ Veri');
        update('agent_message_chunk', 'fication ');
        update('agent_message_chunk', 'Required\n');
      } else if (params.prompt[0].text === 'similar text') {
        update('agent_message_chunk', '⚠ Verification ');
        update('agent_message_chunk', 'takes time.');
      } else {
        update('agent_thought_chunk', 'Synthetic thought');
        update('agent_message_chunk', 'Synthetic answer');
      }
      result = { stopReason: 'end_turn' };
      break;
    default:
      throw new Error('unexpected ACP request ' + method);
  }
  write({ id, result });
});
