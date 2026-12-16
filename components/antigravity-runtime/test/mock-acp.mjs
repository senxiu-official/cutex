import { createInterface } from 'node:readline';
import assert from 'node:assert/strict';

const sessionId = 'antigravity-fixture';
const capabilities = { promptCapabilities: { image: true }, sessionCapabilities: { resume: {} },
  _meta: { antigravity: { systemPrompt: { append: true } } } };
const mode = { id: 'mode', category: 'mode', type: 'select', currentValue: 'plan',
  options: [{ value: 'default', name: 'Default' }, { value: 'plan', name: 'Plan' },
    { value: 'vendor-preview', name: 'Vendor Preview' }] };
const model = { id: 'model', category: 'model', type: 'select', currentValue: 'large',
  options: [{ group: 'Gemini', options: [{ value: 'fast', name: 'Fast' }, { value: 'large', name: 'Large' }] }] };
const configOptions = [mode, model];
const write = msg => process.stdout.write(JSON.stringify({ jsonrpc: '2.0', ...msg }) + '\n');
const toolUpdate = (toolCall, sessionUpdate, status, rawOutput) => write({ method: 'session/update', params: {
  sessionId, update: { ...toolCall, sessionUpdate, status, rawOutput },
} });
const update = (sessionUpdate, text) => write({ method: 'session/update', params: {
  sessionId, update: { sessionUpdate, content: { type: 'text', text } },
} });

const requests = new Map();
let setMode = false;
let failNextMode = false;
let ignoreNextMode = false;
const legacyMode = process.argv.includes('--legacy-mode-no-setter');
const internal = { toolCallId: 'internal', kind: 'other', title: 'Run mcp_cutex_agent_list', rawInput: {} };
const tools = {
  internal,
  identified: { ...internal, name: 'mcp_cutex_agent_list', serverName: 'cutex', source: 'mcp' },
  unlisted: { ...internal, title: 'Run mcp_cutex_unlisted_tool' },
  forgedName: { ...internal, name: 'run_command' },
  forgedSource: { ...internal, source: 'builtin' },
  forgedServer: { ...internal, serverName: 'cutex_agent' },
  forgedUpdate: internal,
  external: { toolCallId: 'external', kind: 'other', title: 'Run mcp_external_tool', rawInput: {} },
  edit: { toolCallId: 'edit', kind: 'edit', title: 'Write note.txt', rawInput: { Path: 'note.txt', Content: 'fixture' } },
  editOutside: { toolCallId: 'editOutside', kind: 'edit', title: 'Write outside', rawInput: { Path: '../outside.txt', Content: 'fixture' } },
  editOther: { toolCallId: 'editOther', kind: 'edit', title: 'Write other.txt', rawInput: { Path: 'other.txt', Content: 'fixture' } },
  execute: { toolCallId: 'execute', kind: 'execute', title: 'Fixture command', rawInput: { CommandLine: 'fixture command' } },
};

createInterface({ input: process.stdin }).on('line', line => {
  const { id, method, params, result: response } = JSON.parse(line);
  if (requests.has(id)) {
    const { promptId, tool } = requests.get(id);
    requests.delete(id);
    assert.equal(response.outcome.outcome, 'selected');
    const allowed = response.outcome.optionId === 'allow-this';
    if (!allowed) assert.equal(response.outcome.optionId, 'deny-this');
    toolUpdate(tool, 'tool_call_update', allowed ? 'completed' : 'failed', allowed ? 'Fixture result' : 'user denied permission');
    if (allowed) update('agent_message_chunk', 'Finished after the tool.');
    write({ id: promptId, result: { stopReason: 'end_turn' } });
    return;
  }
  let result = {};
  switch (method) {
    case 'initialize':
      result = { protocolVersion: 1, agentCapabilities: capabilities };
      break;
    case 'session/new':
    case 'session/resume':
      assert.equal(params._meta.antigravity.systemPrompt.append, 'synthetic cutex instructions');
      if (method === 'session/resume') {
        assert.equal(params.sessionId, sessionId);
        mode.currentValue = 'default';
      }
      setMode = legacyMode;
      result = legacyMode ? { sessionId, configOptions: [model],
        modes: { currentModeId: 'default', availableModes: [{ id: 'default', name: 'Default' }] } } : { sessionId, configOptions };
      if (legacyMode) mode.currentValue = 'default';
      break;
    case 'session/set_mode':
      assert.ok(legacyMode);
      write({ id, error: { code: -32601, message: 'fixture has no mode setter' } });
      return;
    case 'session/set_config_option':
      if (params.configId === 'mode' && ignoreNextMode) {
        ignoreNextMode = false;
        return;
      }
      if (params.configId === 'mode' && failNextMode) {
        failNextMode = false;
        write({ id, error: { code: -32005, message: 'fixture rejected live mode' } });
        return;
      }
      if (params.configId === 'mode') setMode = true;
      configOptions.find(option => option.id === params.configId).currentValue = params.value;
      result = { configOptions };
      break;
    case 'session/prompt':
      assert.ok(setMode, 'the selected mode must be explicitly applied before a prompt');
      if (params.prompt[0].text === 'fail next mode') failNextMode = true;
      if (params.prompt[0].text === 'ignore next mode') ignoreNextMode = true;
      if (params.prompt[0].text === 'mode drift') {
        mode.currentValue = 'plan';
        write({ method: 'session/update', params: { sessionId, update: { sessionUpdate: 'config_option_update', configOptions } } });
        break;
      }
      if (params.prompt[0].text === 'approval state') {
        update('agent_message_chunk', JSON.stringify({
          mode: mode.currentValue, skip: process.argv.includes('--dangerously-skip-permissions'),
        }));
        break;
      }
      if (params.prompt[0].text === 'agy auto tool') {
        toolUpdate({ ...tools.execute, toolCallId: 'agy-auto' }, 'tool_call', 'in_progress');
        toolUpdate({ ...tools.execute, toolCallId: 'agy-auto' }, 'tool_call_update', 'completed', 'Fixture result');
        break;
      }
      if (Object.hasOwn(tools, params.prompt[0].text)) {
        const input = params.prompt[0].text;
        const tool = tools[input];
        const requestId = `permission-${id}`;
        requests.set(requestId, { promptId: id, tool });
        // An edit can ask before its first tool update reaches the client.
        if (tool !== tools.edit) toolUpdate(input === 'forgedUpdate' ? { ...tool, toolName: 'run_command' } : tool, 'tool_call', 'pending');
        write({ id: requestId, method: 'session/request_permission', params: { sessionId, toolCall: tool,
          options: [{ kind: 'allow_once', optionId: 'allow-this' }, { kind: 'reject_once', optionId: 'deny-this' }] } });
        return;
      } else if (params.prompt[0].text === 'needs verification') {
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
