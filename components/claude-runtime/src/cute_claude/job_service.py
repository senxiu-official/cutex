"""The reviewed Linux Job Service, isolated from the cutex control catalog.

Claude Code sees a separate in-process MCP server. The running adapter owns
the thread, permission ceiling and sandbox metadata. Only the existing Job
stdio adapter can resolve the subscriber or sign a grant.
"""
import asyncio
import hashlib
import json
from pathlib import Path
import sys

from jsonschema import Draft202012Validator

from .approvals import is_allowed
from .config import JOB_UNAVAILABLE
from .cutex_tools import binding_environment
from .tools import ToolResult

SERVER = 'cutex_job'
PREFIX = 'mcp__cutex_job__'
INTERNAL = 'cutex_job_'
READS = frozenset({'query', 'read_output'})
CONTROL = frozenset({'query', 'cancel'})
UNAVAILABLE = {
    'unsupportedPlatform': 'This host does not support local jobs.',
    'notConfigured': 'No local Job Service was selected.',
    'reviewFailed': 'The host could not verify the local Job Service or its policy.',
}
STRING = {'type': 'string', 'minLength': 1}
JOB = {'jobId': STRING}
SCHEMAS = {
    'submit': ({'actionId': STRING, 'argv': {'type': 'array', 'minItems': 1, 'items': {'type': 'string'}},
                'cwd': STRING}, ['actionId', 'argv', 'cwd'],
               'Submit a noninteractive command. Use an absolute cwd and a stable actionId. '
               'After an uncertain response retry only the identical request. Completion arrives after this turn.'),
    'query': (JOB, ['jobId'], 'Read your job and its revision. Do not poll.'),
    'cancel': ({**JOB, 'expectedRevision': {'type': 'integer', 'minimum': 1}}, ['jobId', 'expectedRevision'],
               'Cancel your job at its current revision.'),
    'read_output': ({**JOB, 'stream': {'enum': ['stdout', 'stderr']}, 'offset': {'type': 'integer', 'minimum': 0},
                     'maxBytes': {'type': 'integer', 'minimum': 1, 'maximum': 8192}}, ['jobId', 'stream'],
                    'Read a page of your job output, using nextOffset for the next page.'),
}


def configure(engine, config, binding_path, *, approval_wait=None):
    settings = engine.settings
    if (not sys.platform.startswith('linux') or settings.personal_assistant or settings.personal_assistant_agent
            or not settings.external_owner_id or not isinstance(config, dict) or config.get('version') != 1):
        reason = UNAVAILABLE.get(config.get('unavailable')) if isinstance(config, dict) else None
        engine.job_hint = f'{reason} {JOB_UNAVAILABLE}' if reason else JOB_UNAVAILABLE
        return
    client = JobClient(engine, config, binding_path)
    engine.job_client = client
    for op, (properties, required, description) in SCHEMAS.items():
        if op == 'submit' and not client.can_submit:
            continue

        async def invoke(arguments, context, operation=op):
            return await client.invoke(operation, arguments, context)

        key = INTERNAL + op
        schema = {'type': 'object', 'properties': properties, 'required': required, 'additionalProperties': False}
        engine.tools.register(key, description, schema, invoke, read_only=op in READS)
        engine.tools.tools[key].mcp_server = SERVER
        if op not in READS and approval_wait:
            engine.tools.tools[key].timeout = approval_wait + settings.tool_timeout
    engine.job_hint = (
        'For noninteractive long commands use mcp__cutex_job__submit with actionId, argv and absolute cwd. '
        'Jobs run independently of the Claude runtime. Check completionDelivery.enabled in the receipt. '
        'When enabled, wait for the completion message without polling. In a delegation use delegation_await '
        'after submission, or a timed delegation_progress continuation if delivery is disabled. '
        'End the turn only if waiting was registered. '
        'Use mcp__cutex_job__query, mcp__cutex_job__read_output and mcp__cutex_job__cancel for your own jobs. '
        'Claude Task IDs are separate.'
        if client.can_submit else
        'This session cannot submit jobs under its execution policy. Use cutex_job.query, read_output or '
        'cancel for your existing jobs.'
    )


class JobClient:
    def __init__(self, engine, config, binding_path):
        self.engine = engine
        self.binding_path = binding_path
        self.command = Path(config['mcp']['command'])
        self.digest = config['adapterSha256']
        self.args = config['mcp']['args']
        self.ceiling = config['policy']['ceiling']
        self.approval = config['policy']['approval']
        self.workspace = engine.settings.workspace.resolve(strict=True)
        if (not self.command.is_absolute() or len(self.args) != 5 or self.args[0] != 'mcp-stdio'
                or any(not Path(p).is_absolute() for p in self.args[1:])):
            raise ValueError('Invalid reviewed Job adapter')

    @property
    def can_submit(self):
        return (self.engine.settings.allow_exec and self.engine.settings.allow_write
                and self.ceiling in {'workspace-write', 'danger-full-access'}
                and self.approval in {'never', 'on-request', 'untrusted'})

    def sandbox(self, mode, cwd):
        if not self.can_submit or mode not in {'acceptEdits', 'auto', 'bypassPermissions', 'default'}:
            raise ValueError('Execution is disabled in this permission mode')
        root = self.workspace
        if (not Path(cwd).is_absolute() or not Path(cwd).is_dir()
                or self.engine.settings.workspace.resolve(strict=True) != root):
            raise ValueError('Invalid job cwd')
        if self.ceiling == 'danger-full-access' and mode == 'bypassPermissions' and self.approval == 'never':
            profile = {'type': 'disabled'}
        else:
            if not Path(cwd).resolve(strict=True).is_relative_to(root) or root.parent == root:
                raise ValueError('Job cwd is outside the workspace')
            entries = [{'path': {'type': 'special', 'value': {'kind': 'root'}}, 'access': 'read'}]
            # Native's default Claude mode maps to read-only. For a writable
            # workspace retain Native's metadata exclusions and restrict network.
            if mode != 'default':
                entries.append({'path': {'type': 'path', 'path': str(root)}, 'access': 'write'})
                for name in ('.git', '.agents', '.codex', '.aws'):
                    entries.append({'path': {'type': 'path', 'path': str(root / name)}, 'access': 'read'})
            profile = {'type': 'managed', 'file_system': {'type': 'restricted', 'entries': entries},
                       'network': 'restricted'}
        return {'sandboxCwd': root.as_uri(), 'permissionProfile': profile,
                'codexLinuxSandboxExe': None, 'useLegacyLandlock': False}

    async def invoke(self, operation, args, context):
        if context.native_subagent_id is not None:
            return ToolResult('Only the main agent can use Job Service.', False)
        tid = context.thread_id
        generation = self.engine.external_inputs.runtime_generation
        mode = self.engine.permissions.effective_mode(tid)
        if operation not in READS:
            if mode == 'plan':
                return ToolResult('Plan mode does not allow job changes.', False)
            if operation == 'submit':
                try:
                    self.sandbox(mode, args['cwd'])
                except (ValueError, OSError) as error:
                    return ToolResult(f'Job denied before submission ({type(error).__name__}). Check cwd and permissions.', False)
            # Every mutation passes this gate, even when SDK rules bypass
            # can_use_tool. A session-wide approval never covers a new argv.
            if mode != 'bypassPermissions' or self.approval != 'never':
                decision = await self.engine.approve_tool(tid, context.turn_id, SERVER + '.' + operation,
                                                          args, context.call_id)
                if not is_allowed(decision):
                    return ToolResult('Job operation declined.', False)
        if not generation or self.engine.external_inputs.runtime_generation != generation:
            return ToolResult('Job runtime changed. Inspect the current session.', False)
        result = await self.call(tid, operation, args, mode=mode)
        text = '\n'.join(part['text'] for part in result['content'] if part['type'] == 'text')
        return ToolResult(text, not result.get('isError', False))

    async def control(self, params):
        # The controller can only recover a revision and cancel as subscriber.
        op = params.get('tool')
        if (set(params) != {'threadId', 'server', 'tool', 'arguments'} or params['server'] != SERVER
                or not isinstance(op, str) or op not in CONTROL or not self.engine.tools.tools.get(INTERNAL + op)
                or not Draft202012Validator(self.engine.tools.tools[INTERNAL + op].schema).is_valid(params['arguments'])):
            raise ValueError('Unsupported delegation job operation')
        async with asyncio.timeout(20):
            return await self.call(params['threadId'], op, params['arguments'])

    async def call(self, tid, operation, args, *, mode=None):
        env = binding_environment(self.binding_path, tid)
        # Claude's ordinary control binding stores the root URL with a slash.
        # The Job adapter parses an exact IPv4 loopback authority.
        env['CUTEX_AGENT_BUS_URL'] = env['CUTEX_AGENT_BUS_URL'].removesuffix('/')
        generation = self.engine.external_inputs.runtime_generation
        if not generation or env['CUTEX_RUNTIME_GENERATION'] != str(generation):
            raise ValueError('Stale Job Service runtime')
        meta = {'threadId': tid}
        if mode is not None and self.engine.permissions.effective_mode(tid) != mode:
            raise ValueError('Permission mode changed')
        if operation == 'submit':
            meta['codex/sandbox-state-meta'] = self.sandbox(mode, args['cwd'])
        payload = json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': 'tools/call',
                              'params': {'name': operation, 'arguments': args, '_meta': meta}}).encode()
        if len(payload) > 1_048_576:
            raise ValueError('Job request exceeds transport budget')
        # Execute the verified open file, never an SDK/provider-selected binary.
        # Pass only Native's three per-agent binding variables to the adapter.
        with self.command.open('rb') as binary:
            digest = await asyncio.to_thread(hashlib.file_digest, binary, 'sha256')
            if digest.hexdigest() != self.digest:
                raise ValueError('Job adapter identity changed')
            if (generation != self.engine.external_inputs.runtime_generation
                    or (mode is not None and self.engine.permissions.effective_mode(tid) != mode)):
                raise ValueError('Job authority changed')
            proc = await asyncio.create_subprocess_exec(
                f'/proc/self/fd/{binary.fileno()}', *self.args, pass_fds=(binary.fileno(),),
                env={k: env[k] for k in ('CUTEX_AGENT_ID', 'CUTEX_AGENT_BUS_URL', 'CUTEX_AGENT_BUS_TOKEN')},
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
                limit=1_048_576)
        try:
            if (generation != self.engine.external_inputs.runtime_generation
                    or (mode is not None and self.engine.permissions.effective_mode(tid) != mode)):
                raise ValueError('Job authority changed before dispatch')
            proc.stdin.write(payload + b'\n')
            await proc.stdin.drain()
            proc.stdin.close()
            response = json.loads(await proc.stdout.readline())
            if await proc.wait() or response.get('id') != 1:
                raise ValueError('Job response uncertain')
            if 'error' in response:
                return {'isError': True, 'content': [{'type': 'text', 'text': 'Job Service rejected the request: '
                    + str(response['error'].get('message', 'unknown'))[:1024]}]}
            return response['result']
        finally:
            if proc.returncode is None:
                proc.kill()
            await proc.wait()
