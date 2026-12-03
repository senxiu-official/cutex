"""Private PA command-hook acceptance; fake loopback Bus/provider, no owner dialogs.

Run with explicit --facade, --native, --root (new directory) and --owner-sid on
Windows. Retains bounded structural evidence under root; never uses owner auth.
"""
import argparse
import base64
import hashlib
import http.server
import json
import os
from pathlib import Path
import queue
import subprocess
import threading
import time
import uuid


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def toml(value):
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, dict):
        return '{' + ','.join(json.dumps(k) + '=' + toml(v) for k, v in value.items()) + '}'
    if isinstance(value, list):
        return '[' + ','.join(map(toml, value)) + ']'
    return str(value)


class Rpc:
    def __init__(self, command, env, cwd):
        self.process = subprocess.Popen(command, env=env, cwd=cwd, stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                        creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)
        self.messages = queue.Queue()
        self.errors = bytearray()
        self.serial = 0
        self.hook_events = []
        def output():
            for line in self.process.stdout:
                try:
                    self.messages.put(json.loads(line))
                except (ValueError, UnicodeError):
                    pass
        def errors():
            for chunk in iter(lambda: self.process.stderr.read(4096), b''):
                self.errors.extend(chunk[:max(0, 32000 - len(self.errors))])
        threading.Thread(target=output, daemon=True).start()
        threading.Thread(target=errors, daemon=True).start()

    def send(self, value):
        self.process.stdin.write(json.dumps(value).encode() + b'\n')
        self.process.stdin.flush()

    def receive(self, predicate, timeout=35):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = self.messages.get(timeout=max(.1, deadline - time.monotonic()))
            if 'hook' in str(value.get('method', '')).lower() or 'hook' in str(value.get('params', {}).get('item', {}).get('type', '')).lower():
                self.hook_events.append(value)
            if 'method' in value and 'id' in value:
                # Private fixture never asks an owner. Reject unexpected native
                # prompts as protocol errors and preserve them in the evidence.
                self.send({'id': value['id'], 'error': {'code': -32601, 'message': 'Private fixture declines owner prompts'}})
            if predicate(value):
                return value
        raise TimeoutError('Native protocol deadline')

    def call(self, method, params):
        self.serial += 1
        self.send({'id': self.serial, 'method': method, 'params': params})
        value = self.receive(lambda value: value.get('id') == self.serial)
        require('error' not in value, 'Native rejected ' + method + ': ' + str(value.get('error')))
        return value['result']

    def close(self):
        self.process.stdin.close()
        try:
            self.process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            self.process.terminate()  # only this recorded fixture process
            self.process.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--facade', required=True)
    parser.add_argument('--native', required=True)
    parser.add_argument('--catalog', required=True, help='Fixture model catalog from the exact Native source/pin')
    parser.add_argument('--hook-options', help='Options emitted by the compiled Rust native_hook_options fixture')
    parser.add_argument('--root', required=True)
    parser.add_argument('--owner-sid')
    args = parser.parse_args()
    root = Path(args.root).resolve()
    require(not root.exists(), 'root must be a new private fixture directory')
    root.mkdir(parents=True)
    if os.name == 'nt':
        require(args.owner_sid and args.owner_sid.startswith('S-1-'), 'explicit Windows owner SID required')
        subprocess.run(['icacls', str(root), '/inheritance:r', '/grant:r',
                        '*' + args.owner_sid + ':(OI)(CI)F', 'SYSTEM:(OI)(CI)F'],
                       check=True, capture_output=True, creationflags=subprocess.CREATE_NO_WINDOW)
    else:
        root.chmod(0o700)
    facade = str(Path(args.facade).resolve(strict=True))
    native = str(Path(args.native).resolve(strict=True))
    home, temp, work, other = [root / part for part in ['home', 'tmp', 'work', 'other-project']]
    for directory in [home, temp, work, other]:
        directory.mkdir()
    (home / '.cutex-test-private-home').write_text('PA runtime fixture')
    env = {k: v for k, v in os.environ.items() if k.upper() in {
        'PATH', 'SYSTEMROOT', 'WINDIR', 'COMSPEC', 'PATHEXT', 'PROCESSOR_ARCHITECTURE', 'NUMBER_OF_PROCESSORS'}}
    env.update(HOME=str(home), USERPROFILE=str(home), CODEX_HOME=str(home / 'native'), TEMP=str(temp), TMP=str(temp),
               CUTEX_TEST_PRIVATE_HOME=str(home), CUTEX_TEST_FORBID_REAL_HOME='1',
               CUTEX_AGENT_ID='runtime-pa-fixture', CUTEX_RUNTIME_GENERATION='1', CUTEX_AGENT_BUS_TOKEN='fixture-only-token')
    Path(env['CODEX_HOME']).mkdir()
    state = {'thread': str(uuid.uuid4()), 'mode': 'allow', 'calls': [], 'modelCalls': 0, 'patch': '', 'toolOutputs': []}
    denial = {'hookSpecificOutput': {'hookEventName': 'PreToolUse', 'permissionDecision': 'deny',
                                    'permissionDecisionReason': 'Owner approval pending (private fixture)'}}

    class Bus(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        def log_message(self, *_):
            pass

        def do_POST(self):
            length = int(self.headers.get('Content-Length', '0'))
            body = json.loads(self.rfile.read(length))
            require(self.headers.get('Authorization') == 'Bearer fixture-only-token', 'Bus authentication missing')
            state['calls'].append({'path': self.path, 'tool': body.get('tool'),
                                   'thread': self.headers.get('X-Cutex-Mcp-Thread-Id'),
                                   'generation': self.headers.get('X-Cutex-Mcp-Generation')})
            if self.path.endswith('/toolset'):
                status, result = 200, {'ok': True, 'parentThreadId': state['thread'], 'personalAssistantWorkspace': str(work), 'tools': ['pa_file_write_check']}
            else:
                require(body.get('tool') == 'pa_file_write_check', 'Unexpected Bus operation')
                require(length <= 64 * 1024, 'Full file content leaked past the coordination body budget')
                require(self.headers.get('X-Cutex-Mcp-Thread-Id') == state['thread'], 'Bus thread fence missing')
                require(self.headers.get('X-Cutex-Mcp-Generation') == '1', 'Bus generation fence missing')
                mode = state['mode']
                if mode == 'slow':
                    time.sleep(6)
                status = 403 if mode == 'auth-denied' else 200
                result = {'ok': True, 'result': denial if mode == 'deny' else ({'unexpected': True} if mode == 'malformed' else {})}
            raw = json.dumps(result).encode()
            self.send_response(status)
            self.send_header('Content-Length', str(len(raw)))
            self.send_header('Connection', 'close')
            self.end_headers()
            try:
                self.wfile.write(raw)
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
                pass

    class Provider(http.server.BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'
        def log_message(self, *_):
            pass

        def do_POST(self):
            require(self.path == '/v1/responses', 'Unexpected provider operation')
            body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            offered = []
            declarations = list(body.get('tools', []))
            # Native's GPT-6 family uses Responses Lite: tool declarations are
            # developer input items rather than the top-level Responses field.
            for message in body.get('input', []):
                if isinstance(message, dict) and isinstance(message.get('tools'), list):
                    declarations += message['tools']
            for tool in declarations:
                if tool.get('type') == 'namespace':
                    offered += [{**child, '_namespace': tool['name']} for child in tool.get('tools', [])]
                else:
                    offered.append(tool)
            state['nativeTools'] = [{'name': tool.get('name'), 'type': tool.get('type'), 'namespace': tool.get('_namespace')} for tool in offered]
            state.setdefault('nativeToolsHistory', []).append({'model': body.get('model'), 'tools': state['nativeTools'],
                'keys': sorted(body), 'rawTools': body.get('tools'), 'toolChoice': body.get('tool_choice')})
            state['providerCalls'] = state.get('providerCalls', 0) + 1
            require(state['providerCalls'] < 100, 'Unexpected model loop')
            guardian = str(body.get('model', '')).startswith('codex-auto-review')
            if offered and not guardian:
                state['modelCalls'] += 1
            outputs = [item for item in body.get('input', []) if item.get('type') in {'custom_tool_call_output', 'function_call_output'}]
            state['toolOutputs'] += outputs
            item = {'type': 'message', 'id': 'fixture-' + uuid.uuid4().hex, 'role': 'assistant', 'status': 'completed',
                    'content': [{'type': 'output_text', 'text': 'FIXTURE_DONE', 'annotations': []}]}
            if guardian:
                # A protocol fixture verdict, not a real classifier claim.
                item['content'][0]['text'] = json.dumps({'outcome': 'allow'})
                state['guardianCalls'] = state.get('guardianCalls', 0) + 1
            elif offered and state['modelCalls'] == 1:
                patch_tool = next((tool for tool in offered if tool.get('name') == 'apply_patch'), None)
                if patch_tool:
                    state['editDispatch'] = 'directApplyPatch'
                    item = ({'type': 'custom_tool_call', 'name': 'apply_patch', 'input': state['patch'], 'call_id': 'fixture-edit'}
                            if patch_tool['type'] == 'custom' else
                            {'type': 'function_call', 'name': 'apply_patch', 'arguments': json.dumps({'input': state['patch']}), 'call_id': 'fixture-edit'})
                    if patch_tool.get('_namespace'):
                        item['namespace'] = patch_tool['_namespace']
                else:
                    state['editDispatch'] = 'codeModeNestedApplyPatch'
                    exec_tool = next((tool for tool in offered if tool.get('name') == 'exec'), None)
                    require(exec_tool is not None, 'No Native editing or code-mode tool was offered')
                    item = {'type': 'custom_tool_call', 'name': 'exec', 'input': 'text(await tools.apply_patch(' + json.dumps(state['patch']) + '));',
                            'call_id': 'fixture-edit'}
                    if exec_tool.get('_namespace'):
                        item['namespace'] = exec_tool['_namespace']
            response_id = 'resp_fixture_' + uuid.uuid4().hex
            events = [{'type': 'response.created', 'response': {'id': response_id, 'status': 'in_progress'}},
                      {'type': 'response.output_item.done', 'output_index': 0, 'item': item},
                      {'type': 'response.completed', 'response': {'id': response_id, 'status': 'completed', 'output': [item],
                       'usage': {'input_tokens': 10, 'output_tokens': 2, 'total_tokens': 12}}}]
            raw = ''.join('event: ' + e['type'] + '\ndata: ' + json.dumps(e) + '\n\n' for e in events).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream')
            self.send_header('Content-Length', str(len(raw)))
            self.send_header('Connection', 'close')
            self.end_headers()
            self.wfile.write(raw)

    bus = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Bus)
    provider = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Provider)
    for server in [bus, provider]:
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
    env['CUTEX_AGENT_BUS_URL'] = f'http://127.0.0.1:{bus.server_port}/'
    event = {'hook_event_name': 'PreToolUse', 'session_id': state['thread'], 'tool_name': 'apply_patch',
             'tool_input': {'command': '*** Begin Patch\n*** Add File: ' + str(other / 'entry.md') + '\n+x\n*** End Patch'}, 'cwd': str(work)}
    results = []
    try:
        for mode, code in [('allow', 0), ('deny', 0), ('auth-denied', 2), ('malformed', 2), ('slow', 2)]:
            state['mode'] = mode
            started = time.monotonic()
            result = subprocess.run([facade, '--pa-file-write-check'], input=json.dumps(event).encode(),
                                    env=env, cwd=work, capture_output=True, timeout=18,
                                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)
            require(result.returncode == code, f'{mode}: exit {result.returncode}, expected {code}')
            require(time.monotonic() - started < 18, 'Check exceeds Native timeout')
            if mode == 'deny':
                require(json.loads(result.stdout) == denial, 'Denial did not survive facade')
            if code == 2:
                require(result.stderr, 'Exit 2 must carry Native blocking feedback')
            results.append({'case': mode, 'exit': result.returncode, 'seconds': round(time.monotonic() - started, 2)})
        wrong = {**event, 'session_id': str(uuid.uuid4())}
        result = subprocess.run([facade, '--pa-file-write-check'], input=json.dumps(wrong).encode(), env=env,
                                cwd=work, capture_output=True, timeout=12,
                                creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)
        require(result.returncode == 2, 'Foreign native identity was accepted')
        results.append({'case': 'foreign-identity', 'exit': result.returncode})

        state['mode'] = 'allow'
        oversized = json.dumps(event).encode() + b' ' * (32 * 1024 * 1024)
        result = subprocess.run([facade, '--pa-file-write-check'], input=oversized, env=env,
                                cwd=work, capture_output=True, timeout=18,
                                creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)
        require(result.returncode == 2, 'Oversized hook input was accepted')
        results.append({'case': 'oversized-stdin-denied', 'exit': result.returncode})

        own_batch = {**event, 'tool_input': {'command': '*** Begin Patch\n' + ''.join('*** Add File: own-' + str(index) + '.md\n+' + 'x' * 60_000 + '\n' for index in range(300)) + '*** End Patch'}}
        state['mode'] = 'malformed'
        result = subprocess.run([facade, '--pa-file-write-check'], input=json.dumps(own_batch).encode(), env=env, cwd=work, capture_output=True, timeout=18,
                                creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)
        require(result.returncode == 0 and json.loads(result.stdout) == {}, 'Large own batch was blocked by coordination limits')
        results.append({'case': 'own-batch-before-limits', 'files': 300, 'bytes': 18_000_000, 'exit': result.returncode})
        state['mode'] = 'deny'
        catalog = root / 'fixture-models.json'
        catalog.write_bytes(Path(args.catalog).read_bytes())
        (Path(env['CODEX_HOME']) / 'config.toml').write_text(
            'model_provider="fixture"\nmodel="gpt-6.1-sol"\n'
            + 'model_catalog_json=' + json.dumps(str(catalog)) + '\n'
            +
            '[sandbox_workspace_write]\nnetwork_access=true\nwritable_roots=[]\n'
            f'[model_providers.fixture]\nname="fixture"\nbase_url="http://127.0.0.1:{provider.server_port}/v1"\n'
            'wire_api="responses"\nrequires_openai_auth=false\n'
            '[hooks]\nPreToolUse=[{matcher="Bash",hooks=[{type="command",command="exit 0",timeout=30}]}]\n')
        if os.name == 'nt':
            powershell = str(Path(os.environ['SystemRoot']) / 'System32/WindowsPowerShell/v1.0/powershell.exe')
            fallback = json.dumps({'hookSpecificOutput': {'hookEventName': 'PreToolUse', 'permissionDecision': 'deny',
                'permissionDecisionReason': 'Personal Assistant project-write check failed; the edit is blocked. Check the cutex connection and retry.'}}, separators=(',', ':'))
            script = ("$ErrorActionPreference='Stop'; try { $r=& '" + facade.replace("'", "''") +
                "' --pa-file-write-check 2>&1; if($LASTEXITCODE -ne 0){throw 'check'}; $v=($r|Out-String).Trim(); "
                "if(($v -ne '{}') -and (($v|ConvertFrom-Json).hookSpecificOutput.permissionDecision -ne 'deny')){throw 'result'}; "
                "[Console]::WriteLine($v) } catch { [Console]::WriteLine('" + fallback + "') }; exit 0")
            command_hook = powershell + ' -NoLogo -NoProfile -NonInteractive -EncodedCommand ' + base64.b64encode(script.encode('utf-16-le')).decode()
        else:
            command_hook = "'" + facade.replace("'", "'\\''") + "' --pa-file-write-check"
        handler = {'type': 'command', 'command': command_hook, 'async': False, 'timeout': 30,
                   'statusMessage': 'Checking the Personal Assistant project write'}
        group = {'matcher': 'apply_patch|ApplyPatch|Write|Edit|MultiEdit', 'hooks': [handler]}
        digest = 'sha256:' + hashlib.sha256(json.dumps({**group, 'event_name': 'pre_tool_use'}, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        source = 'C:\\<session-flags>\\config.toml' if os.name == 'nt' else '/<session-flags>/config.toml'
        options = [('features.hooks', True), ('hooks.PreToolUse', [group]),
                   ('hooks.state', {source + ':pre_tool_use:0:0': {'enabled': True, 'trusted_hash': digest}})]
        if args.hook_options:
            options = json.loads(Path(args.hook_options).read_text())
            command_hook = next(value[0]['hooks'][0]['command'] for key, value in options if key == 'hooks.PreToolUse')
        (root / 'hook-options.json').write_text(json.dumps(options, indent=2))
        command = [native]
        for key, value in options:
            command += ['-c', key + '=' + toml(value)]
        rpc = Rpc(command, env, work)
        try:
            initialized = rpc.call('initialize', {'clientInfo': {'name': 'pa-private-runtime-fixture', 'version': '1'},
                                                 'capabilities': {'experimentalApi': True}})
            rpc.send({'method': 'initialized'})
            thread = rpc.call('thread/start', {'cwd': str(work), 'model': 'gpt-6.1-sol', 'modelProvider': 'fixture',
                                               'sandbox': 'workspace-write', 'approvalPolicy': 'on-request',
                                               'approvalsReviewer': 'auto_review'})
            state['thread'] = thread['thread']['id']
            hooks = rpc.call('hooks/list', {'threadId': state['thread']})
            (root / 'loaded-hooks.json').write_text(json.dumps(hooks, indent=2))
            all_hooks = [hook for row in hooks['data'] for hook in row['hooks']]
            require(any(hook.get('source') == 'user' and hook.get('matcher') == 'Bash' for hook in all_hooks), 'PA injection erased the user hook layer')
            expected_group = next(value[0] for key, value in options if key == 'hooks.PreToolUse')
            expected_state = next(value for key, value in options if key == 'hooks.state')
            expected_key = next(iter(expected_state))
            require(any(hook.get('trustStatus') == 'trusted' and hook.get('command') == command_hook
                        and hook.get('key') == expected_key and hook.get('currentHash') == expected_state[expected_key]['trusted_hash']
                        and hook.get('eventName') == 'preToolUse' and hook.get('handlerType') == 'command'
                        and hook.get('matcher') == expected_group['matcher'] and hook.get('enabled') is True and hook.get('async') is False
                        for hook in all_hooks), 'The actual PA thread did not load the exact trusted declaration')

            def edit_case(label, mode, target, exists, reason=None, content='fixture'):
                state.update(mode=mode, modelCalls=0, toolOutputs=[])
                state['patch'] = '*** Begin Patch\n*** Add File: ' + str(target) + '\n+' + content + '\n*** End Patch'
                first_call = len(state['calls'])
                rpc.call('turn/start', {'threadId': state['thread'], 'input': [{'type': 'text', 'text': 'Private fixture explicit edit.'}]})
                completed = rpc.receive(lambda value: value.get('method') == 'turn/completed', timeout=45)
                require(target.exists() == exists, label + ': unexpected filesystem effect')
                require(any(call.get('path', '').endswith('/toolset') for call in state['calls'][first_call:]), label + ': hook did not authenticate its workspace')
                if target.parent != work:
                    require(any(call.get('tool') == 'pa_file_write_check' for call in state['calls'][first_call:]), label + ': foreign edit did not reach the check')
                if reason:
                    require(reason in json.dumps(state['toolOutputs']), label + ': hook denial did not reach the model')
                results.append({'case': label, 'native': initialized.get('userAgent'), 'modelCalls': state['modelCalls'],
                                'dispatch': state.get('editDispatch'),
                                'status': completed.get('params', {}).get('turn', {}).get('status'), 'fileExists': exists})

            edit_case('native-auto-denied-edit', 'deny', other / 'blocked.md', False, 'Owner approval pending')
            edit_case('native-auto-own-edit', 'allow', work / 'own.md', True)
            edit_case('native-auto-large-own-edit', 'allow', work / 'large-own.md', True, content='x' * 100_000)
            edit_case('native-auth-failure-blocked', 'auth-denied', other / 'auth-failure.md', False, 'edit is blocked')
            full = rpc.call('thread/start', {'cwd': str(work), 'model': 'gpt-6.1-sol', 'modelProvider': 'fixture',
                                             'sandbox': 'danger-full-access', 'approvalPolicy': 'never'})
            state['thread'] = full['thread']['id']
            edit_case('native-full-explicit-allow', 'allow', other / 'full.md', True)
            edit_case('native-full-opt-in-deny', 'deny', other / 'full-blocked.md', False, 'Owner approval pending')
        finally:
            rpc.close()
            (root / 'native-stderr.txt').write_bytes(rpc.errors)
            (root / 'native-hook-events.json').write_text(json.dumps(rpc.hook_events, indent=2))
        untrusted_options = json.loads(json.dumps(options))
        table = next(value for key, value in untrusted_options if key == 'hooks.state')
        table[next(iter(table))]['trusted_hash'] = 'sha256:' + '0' * 64
        untrusted_command = [native]
        for key, value in untrusted_options:
            untrusted_command += ['-c', key + '=' + toml(value)]
        untrusted_rpc = Rpc(untrusted_command, env, work)
        try:
            untrusted_rpc.call('initialize', {'clientInfo': {'name': 'pa-private-untrusted-fixture', 'version': '1'}, 'capabilities': {'experimentalApi': True}})
            untrusted_rpc.send({'method': 'initialized'})
            untrusted_thread = untrusted_rpc.call('thread/start', {'cwd': str(work), 'model': 'gpt-6.1-sol', 'modelProvider': 'fixture', 'sandbox': 'workspace-write', 'approvalPolicy': 'on-request', 'approvalsReviewer': 'auto_review'})
            untrusted_hooks = untrusted_rpc.call('hooks/list', {'threadId': untrusted_thread['thread']['id']})
            (root / 'untrusted-loaded-hooks.json').write_text(json.dumps(untrusted_hooks, indent=2))
            require(any(hook.get('command') == command_hook and hook.get('trustStatus') != 'trusted' for row in untrusted_hooks['data'] for hook in row['hooks']), 'Untrusted fixture did not expose the trust failure')
            results.append({'case': 'native-untrusted-hook-detected', 'admitted': False})
        finally:
            untrusted_rpc.close()
        print(json.dumps({'ok': True, 'root': str(root), 'results': results}, indent=2))
    finally:
        (root / 'result.json').write_text(json.dumps({'results': results, 'busCalls': state['calls'],
                                                     'modelCalls': state['modelCalls'], 'toolOutputs': state['toolOutputs'], 'nativeTools': state.get('nativeTools'),
                                                     'nativeToolsHistory': state.get('nativeToolsHistory')}, indent=2))
        bus.shutdown()
        provider.shutdown()
        bus.server_close()
        provider.server_close()


if __name__ == '__main__':
    main()
