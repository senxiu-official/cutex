"""Cutex's existing stdio MCP façade as host tools. No Claude-specific authority."""
import asyncio
import json
import os
import hashlib
import uuid
from pathlib import Path

from .tools import ToolContext, ToolResult
from .browser_content import BROWSER_TOOLS


# Tools whose owner-approval gate may hold the call on the Agent Bus
# (cutex approval-wait): a managed / persistent / outside-root service and an
# agent launch on an approval-gated profile.
HOLDING_TOOLS = frozenset({'service_register', 'service_update', 'agent_create', 'member_replace'})
# delegation_wait blocks up to 120 s on the Agent Bus (cutex asks §5.8).
DELEGATION_WAIT = 'delegation_wait'
DELEGATION_WAIT_SECS = 120
# Slack for the façade, the Bus and the action itself after a hold.
HOLD_SLACK_SECS = 30

RECEIPT_TOOLS = frozenset({'agent_create', 'agent_delegate'})


def receipt_arguments(name: str, arguments: dict, context) -> dict:
    """Allocate before launch/timeout; native call identity survives facade restarts.

    Never include the payload in the key: a changed payload on the same call
    must hit the daemon's idempotency conflict instead of creating new work.
    """
    if name not in RECEIPT_TOOLS or arguments.get('action_id') is not None:
        return arguments
    call = getattr(context, 'call_id', None) or uuid.uuid4().hex
    identity = [context.thread_id, getattr(context, 'turn_id', None), call, name]
    key = hashlib.sha256(json.dumps(identity, separators=(',', ':')).encode()).hexdigest()
    return {**arguments, 'action_id': 'call-' + key[:48]}


def uncertain_result(name: str, arguments: dict, code: str) -> ToolResult:
    return ToolResult(json.dumps({'status': 'response_uncertain', 'code': code,
        'action_id': arguments['action_id'], 'tool': name, 'outcomeUnknown': True,
        'detail': 'Query this action_id before retrying; no replacement action was submitted.'}), False)


def approval_wait_secs(config: dict) -> int | None:
    """The hold cutex opted this adapter in to (descriptor `approvalWaitSecs`, cutex
    sets it for adapters declaring features.approvalWait); None = answer at once."""
    value = config.get('approvalWaitSecs')
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return None
    return min(value, 600)


def tool_timeout(name: str, wait: int | None, default: float | None) -> float | None:
    """A per-tool timeout for cutex tools that may block on the Bus; None keeps the default."""
    # Keep the facade alive past the host's 230s file selection and 285s
    # script budgets. The host still enforces negotiated per-action limits.
    floor = {'browser': 250, 'browser_files': 250, 'browser_script': 300}.get(name, 0)
    if name in RECEIPT_TOOLS:
        # Rust: preflight 10s + create 120s / asks 150s; leave 20s
        # for spawning, serialization and reading the structured receipt.
        floor = (150 + (wait or 0)) if name == 'agent_create' else 180
    if wait and name in HOLDING_TOOLS:
        floor = max(floor, wait + HOLD_SLACK_SECS)
    if name == DELEGATION_WAIT:
        floor = DELEGATION_WAIT_SECS + HOLD_SLACK_SECS
    if not floor:
        return None
    return max(float(floor), float(default or 0))


def binding_environment(binding_path: Path, thread_id: str) -> dict:
    binding = json.loads(binding_path.read_text())
    if binding['threadId'] != thread_id:
        raise ValueError('Cutex MCP thread binding mismatch')
    env = dict(os.environ)
    for key in ('CUTEX_MCP_CHILD_ID', 'CUTEX_MCP_APPROVAL_WAIT_SECS', 'CUTEX_MCP_TURN_ID'):
        env.pop(key, None)
    env.update({
        'CUTEX_AGENT_ID': binding['runtimeAgentId'],
        'CUTEX_RUNTIME_GENERATION': str(binding['generation']),
        'CUTEX_MCP_THREAD_ID': binding['threadId'],
        'CUTEX_AGENT_BUS_URL': binding['url'],
        'CUTEX_AGENT_BUS_TOKEN': binding['token'],
    })
    return env


def read_catalog(response: dict) -> tuple[int | None, frozenset[str]]:
    result = response['result']
    revision = result.get('_meta', {}).get('cutex.dev/maintenanceGrantRevision')
    return (revision if type(revision) is int and revision >= 0 else None,
            frozenset(item['name'] for item in result['tools']))


def read_role_catalog(response: dict) -> tuple[str, list[dict]]:
    result = response['result']
    if result.get('_meta', {}).get('cutex.dev/roleCatalogV1') is not True:
        raise ValueError('authenticated Cutex role catalog unavailable')
    definitions = result['tools']
    revision = result.get('_meta', {}).get('cutex.dev/catalogRevision')
    if isinstance(revision, str) and len(revision) == 64:
        return revision, definitions
    signature = json.dumps(result, ensure_ascii=False, separators=(',', ':'), sort_keys=True)
    return hashlib.sha256(signature.encode()).hexdigest(), definitions


async def request_catalog(executable: str, binding_path: Path, thread_id: str, *, method='tools/list') -> dict:
    proc = None
    try:
        env = binding_environment(binding_path, thread_id)
        async with asyncio.timeout(6):
            proc = await asyncio.create_subprocess_exec(executable, env=env,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL)
            request = json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': method}).encode() + b'\n'
            output, _ = await proc.communicate(request)
        if proc.returncode or len(output) > 262144:
            raise ValueError('Cutex catalog request failed')
        response = json.loads(output)
        if response.get('id') != 1:
            raise ValueError('Cutex catalog response ID mismatch')
        return response
    finally:
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await proc.wait()


async def catalog_snapshot(executable: str, binding_path: Path, thread_id: str) -> tuple[int | None, frozenset[str]]:
    try:
        return read_catalog(await request_catalog(executable, binding_path, thread_id))
    except (OSError, TypeError, AttributeError, KeyError, ValueError, TimeoutError):
        return None, frozenset()


async def role_catalog_snapshot(executable: str, binding_path: Path, thread_id: str) -> tuple[str | None, list[dict]]:
    try:
        return read_role_catalog(await request_catalog(executable, binding_path, thread_id))
    except (OSError, TypeError, AttributeError, KeyError, ValueError, TimeoutError):
        return None, []


def read_role_revision(response: dict) -> str:
    revision = response['result']['catalogRevision']
    if not isinstance(revision, str) or len(revision) != 64:
        raise ValueError('authenticated Cutex catalog revision unavailable')
    return revision


async def role_revision(executable: str, binding_path: Path, thread_id: str) -> str | None:
    try:
        response = await request_catalog(executable, binding_path, thread_id, method='cutex/catalogRevision')
        if response.get('error', {}).get('code') == -32601:
            return (await role_catalog_snapshot(executable, binding_path, thread_id))[0]
        return read_role_revision(response)
    except (OSError, TypeError, AttributeError, KeyError, ValueError, TimeoutError):
        return None


async def live_names(executable: str, binding_path: Path, thread_id: str) -> frozenset[str]:
    return (await catalog_snapshot(executable, binding_path, thread_id))[1]


async def catalog_changes(executable: str, binding_path: Path, thread_id: str, *, roles=False):
    """Follow the authenticated façade tool-list notifications for one thread."""
    env = binding_environment(binding_path, thread_id)
    proc = await asyncio.create_subprocess_exec(executable, env=env,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL, limit=262144)
    try:
        request_id = 0
        revision_method = roles

        async def request(method):
            nonlocal request_id
            request_id += 1
            request = {'jsonrpc': '2.0', 'id': request_id, 'method': method}
            proc.stdin.write(json.dumps(request).encode() + b'\n')
            await proc.stdin.drain()
            async with asyncio.timeout(6):
                while line := await proc.stdout.readline():
                    response = json.loads(line)
                    if response.get('id') == request_id:
                        return response
                raise RuntimeError('Cutex tool catalog monitor closed')

        async def current_revision():
            nonlocal revision_method
            if revision_method:
                response = await request('cutex/catalogRevision')
                if response.get('error', {}).get('code') != -32601:
                    return read_role_revision(response)
                revision_method = False
            revision, _ = (read_role_catalog if roles else read_catalog)(await request('tools/list'))
            if revision is None:
                raise RuntimeError('authenticated Cutex catalog revision unavailable')
            return revision

        yield await current_revision()
        while line := await proc.stdout.readline():
            if json.loads(line).get('method') == 'notifications/tools/list_changed':
                yield await current_revision()
    finally:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
        await proc.wait()


def load(registry, descriptor: Path, *, engine=None) -> None:
    config = json.loads(descriptor.read_text())
    registry.parent_agent_name = config.get('parentName')
    executable = str(Path(config['executable']).resolve(strict=True))
    binding_path = descriptor.parent / 'cutex-mcp-binding.json'
    wait = approval_wait_secs(config)
    default_timeout = getattr(getattr(registry, 'settings', None), 'tool_timeout', None)
    subscription = getattr(registry.settings, 'backend', None) == 'subscription'
    if subscription and engine is not None and 'jobService' in config:
        from .job_service import configure
        configure(engine, config['jobService'], binding_path, approval_wait=wait)
    live = config.get('liveTools', []) if subscription else []
    roles = subscription and config.get('liveRoleCatalog') is True
    if live or roles:
        registry.live_tool_names = frozenset(tool['name'] for tool in live)
        registry.live_catalog = lambda thread: live_names(executable, binding_path, thread)
        registry.live_catalog_snapshot = lambda thread: catalog_snapshot(executable, binding_path, thread)
        registry.live_catalog_changes = lambda thread: catalog_changes(executable, binding_path, thread, roles=roles)
    if roles:
        registry.live_role_catalog = lambda thread: role_catalog_snapshot(executable, binding_path, thread)
        registry.live_role_revision = lambda thread: role_revision(executable, binding_path, thread)

    def register(tool):
        name = tool['name']
        existing = registry.tools.get(name)
        read_only = tool.get('annotations', {}).get('readOnlyHint') is True
        if existing is not None:
            if existing.mcp_server != 'cutex':
                raise ValueError('Cutex catalog tool conflicts with another registered tool')
            # The current role may expose a narrower schema for the same name.
            from jsonschema import Draft202012Validator
            Draft202012Validator.check_schema(tool['inputSchema'])
            existing.schema = tool['inputSchema']
            existing.description = tool['description']
            existing.read_only = read_only
            return existing

        async def invoke(arguments: dict, context: ToolContext, name=tool['name']):
            arguments = receipt_arguments(name, arguments, context)
            env = binding_environment(binding_path, context.thread_id)
            child_id = getattr(context, 'native_subagent_id', None)
            if child_id is not None:
                env['CUTEX_MCP_CHILD_ID'] = child_id
            if wait:
                # approval-wait: the façade may hold a gated call for the owner and
                # names this turn, so cutex stops holding when the turn ends.
                env['CUTEX_MCP_APPROVAL_WAIT_SECS'] = str(wait)
                turn = getattr(context, 'turn_id', None)
                if isinstance(turn, str) and turn:
                    env['CUTEX_MCP_TURN_ID'] = turn
            proc = await asyncio.create_subprocess_exec(executable, env=env,
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL)
            try:
                params = {'name': name, 'arguments': arguments}
                if name in BROWSER_TOOLS:
                    params['_meta'] = {'threadId': context.thread_id,
                                       'callId': getattr(context, 'call_id', None)}
                # Non-browser tools keep their pre-browser envelope. In particular,
                # adding callId here would change derive_action_id's RPC fallback.
                request = {'jsonrpc':'2.0','id':1,'method':'tools/call', 'params':params}
                proc.stdin.write((json.dumps(request) + '\n').encode())
                await proc.stdin.drain()
                proc.stdin.close()
                # The façade bounds frames. Bound consumption as well, before JSON parsing.
                output = bytearray()
                while chunk := await proc.stdout.read(8192):
                    output.extend(chunk)
                    if len(output) > (8 * 1024 * 1024 if name in BROWSER_TOOLS else 262144):
                        raise ValueError('MCP response exceeds transport budget')
                await proc.wait()
                if proc.returncode:
                    if name in RECEIPT_TOOLS:
                        return uncertain_result(name, arguments, 'mcp_process_failed')
                    return ToolResult('Cutex MCP unavailable; the action may be uncertain. Query its stable action/message ID before retrying.', False)
                response = json.loads(output)
                if response.get('id') != 1:
                    if name in RECEIPT_TOOLS:
                        return uncertain_result(name, arguments, 'mcp_response_mismatch')
                    return ToolResult('Cutex MCP response ID mismatch; outcome unknown. Inspect the action by its stable ID.', False)
                if 'error' in response:
                    if name in RECEIPT_TOOLS:
                        return uncertain_result(name, arguments, 'mcp_rpc_error')
                    error = response['error']
                    return ToolResult(f"Cutex MCP error {error.get('code', 'unknown')}: {str(error.get('message', 'Request failed'))[:2048]}", False)
                result = response['result']
                if name in BROWSER_TOOLS:
                    return ToolResult.from_mcp(result.get('content'), not result.get('isError', False))
                text = '\n'.join(block['text'] for block in result.get('content', []) if block.get('type') == 'text')
                return ToolResult(text, not result.get('isError', False))
            except (ValueError, KeyError, OSError):
                if name in RECEIPT_TOOLS:
                    return uncertain_result(name, arguments, 'mcp_response_unavailable')
                raise
            finally:
                if proc.returncode is None:
                    proc.kill()
                await proc.wait()
        registry.register(tool['name'], tool['description'], tool['inputSchema'], invoke, read_only=read_only)
        registry.tools[tool['name']].mcp_server = 'cutex'
        registry.tools[tool['name']].timeout = tool_timeout(tool['name'], wait, default_timeout)
        return registry.tools[tool['name']]

    if roles:
        registry.register_live_cutextool = register
    for tool in [*config['tools'], *live]:
        register(tool)
