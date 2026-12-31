"""Optional official Agent SDK backend. THIS BACKEND DEPENDS ON CLAUDE CODE.

The open adapter owns RPC, FIFO inbox and host tool execution. The unmodified
selected official runtime owns inference/authentication/native context. Local history
is an audit projection, never replayed as a native Claude transcript.

Public SDK API target: claude-agent-sdk 0.2.190. No credentials are extracted.
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
import dataclasses
import importlib
import json
import os
import re
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from .engine import Engine
from .account_tools import account_arguments, announced_name, current_name
from .errors import RpcError
from .provider import ProviderError
from .store import COMPACT_EVENT, Store, dump, identifier
from .turn_reasoning import TurnReasoning
from . import usage_totals
from .tools import ToolContext, ToolRegistry, ToolResult
from .browser_content import BROWSER_TOOLS, journal_result
from .subscription_auth import ApiAccount, resolve_config_dir
from .sdk_runtime import RuntimeOwner, TurnInterrupted, OutcomeUncertain, system_prompt_option, file_backed_system_prompt
from .external_images import AttachmentUnavailable
from .inputs import content_blocks, sdk_user_message
from .side_chats import BOUNDARY_BLOCKS as SIDE_BOUNDARY_BLOCKS
from .model_config import ModelConfig
from .live_settings import Compaction
from .model_observations import ModelObservations
from .mcp_recovery import RecoveringSdkClient, cancelled_host_tool_result

from .subagent_transcripts import NATIVE_AGENT_ID, SubagentTranscripts
from .subagent_policy import DENIED as CHILD_TOOL_DENIED, child_context, readonly_tool, agent_definitions
from .native_tools import (COMMAND_TOOLS, EDIT_TOOLS, OWNER_DECLINED, OWNER_STOPPED, UNANSWERED_PERMISSION, NativeTools,
                           PlanState, bypass_safety_denial, command_spec, exclusions, external_mcp_allowed,
                           external_mcp_tool, interrupted_item, preview)
from .safety_grants import BLOCKED_EVENT, SHELL_TOOLS, UPDATED_EVENT, completed_result, grant_key, shell_cwd
from . import permission_rules
from .approvals import is_allowed
from . import job_service
from .tool_gate import ENDED as GATE_ENDED, EXPIRED as GATE_EXPIRED, HOOK_TIMEOUT, STOPPED as GATE_STOPPED, stop_output

# Largest single message read from Claude Code (SDK `max_buffer_size`; its default is 1 MiB).
MAX_MESSAGE_BYTES = 64 * 1024 * 1024

SDK_TARGET = '0.2.190'
SERVER_NAME = 'cutex'
CALL_FIELD = '_cutex_invocation'


def cutex_tool_input_schema(tool) -> dict:
    # PreToolUse supplies the one-use invocation; permissions and tool journals
    # receive the ordinary original arguments.
    return {'type': 'object', 'properties': {
        'arguments': deepcopy(tool.schema),
        CALL_FIELD: {'type': 'string', 'description': 'Runtime-managed field; omit this field.'},
    }, 'required': ['arguments'], 'additionalProperties': False}


def install_role_catalog(server, sdk_tools, registry, thread_id, bridge) -> None:
    """Present only the schemas returned by the authenticated host listing."""
    from jsonschema import Draft202012Validator
    from mcp import types

    instance = server['instance']
    local = {tool.name: tool for tool in sdk_tools if registry.tools[tool.name].mcp_server != SERVER_NAME}
    announced = {}

    async def list_request(_context, _params):
        revision, definitions = await registry.live_role_catalog(thread_id)
        active = {}
        tools = [types.Tool(name=tool.name, description=tool.description, inputSchema=tool.input_schema)
                 for tool in local.values()]
        for definition in definitions:
            tool = registry.register_live_cutextool(definition)
            schema = cutex_tool_input_schema(tool)
            active[tool.name] = schema
            tools.append(types.Tool(name=tool.name, description=tool.description, inputSchema=schema,
                                    annotations=definition.get('annotations')))
        announced.clear()
        announced.update(active)
        bridge.observe_catalog_revision(revision)
        return types.ListToolsResult(tools=tools)

    async def call_request(_context, params):
        args = params.arguments or {}
        validation = args
        if params.name in local:
            awaitable = local[params.name].handler
            schema = local[params.name].input_schema
        else:
            name = announced_name(params.name, announced)
            schema = announced.get(name)
            if schema and 'arguments' in args:
                validation = {**args, 'arguments': account_arguments(
                    name, args['arguments'], schema['properties']['arguments'])}
            awaitable = None
        if schema is None:
            return types.CallToolResult(isError=True, content=[types.TextContent(
                type='text', text=dump({'ok': False, 'status': 'no_write', 'code': 'tool_unavailable',
                    'detail': 'This tool is unavailable under your current permissions. Refresh tools/list.'}))])
        if not Draft202012Validator(schema).is_valid(validation):
            return types.CallToolResult(isError=True, content=[types.TextContent(
                type='text', text='Invalid tool arguments: schema validation failed')])
        # The one-use grant and replay journal must match the original call exactly.
        result = await awaitable(args) if awaitable else await bridge.execute(params.name, args)
        return types.CallToolResult.model_validate({'content': result.get('content', []),
                                                   'isError': result.get('is_error', False)})

    instance.add_request_handler('tools/list', types.PaginatedRequestParams, list_request)
    instance.add_request_handler('tools/call', types.CallToolRequestParams, call_request)


def install_live_catalog(server, sdk_tools, registry, thread_id: str, observe_revision=None) -> None:
    """Replace the SDK helper's static listing before its first request."""
    from mcp import types

    async def list_tools():
        snapshot = getattr(registry, 'live_catalog_snapshot', None)
        if snapshot is None:
            names = await registry.live_catalog(thread_id)
        else:
            revision, names = await snapshot(thread_id)
            if observe_revision is not None:
                observe_revision(revision)
        return [types.Tool(name=tool.name, description=tool.description, inputSchema=tool.input_schema)
                for tool in sdk_tools if tool.name not in registry.live_tool_names or tool.name in names]

    instance = server['instance']
    if hasattr(instance, 'add_request_handler'):
        async def list_request(_context, _params):
            return types.ListToolsResult(tools=await list_tools())
        instance.add_request_handler('tools/list', types.PaginatedRequestParams, list_request)
    else:
        instance.list_tools()(list_tools)


# Tools a subagent may use in plan mode (besides MCP tools).
PLAN_SUBAGENT_TOOLS = frozenset({'Read', 'Grep', 'Glob', 'LS', 'WebSearch', 'WebFetch', 'AskUserQuestion',
                                 'Agent', 'Task', 'TodoWrite', 'TaskCreate', 'TaskUpdate', 'TaskList', 'TaskGet'})
# A main-agent tool call outside any cutex turn: Claude Code's own turn for a
# background task's notification. The message keeps the old prefix (logs, tests).
NO_TURN_TOOLS = ('No active turn accepts tools. This is Claude Code\'s own turn for a background task '
                 'notification: the user does not see it and it cannot use tools. Reply in one line and end '
                 'the turn; cutex sends you the result as a visible message, act on it there.')
# Background subagents (claude-r23): admitted by agent id after their turn ends.
MAX_BACKGROUND = 64
BACKGROUND_NO_HOST_TOOLS = ('cutex tools are not available to a background subagent. Finish without them and say '
                            'in your final reply what the main agent should do with them.')
BACKGROUND_NO_AGENTS = 'A background subagent cannot start subagents. Do the work yourself.'
RESUME_DENIED = 'SendMessage requires the exact ID of a completed direct subagent of this session.'
RESUME_REVERTED = 'Session history was rolled back. Start a new subagent with Agent to continue this work.'
RESUME_ARGUMENTS = {'to', 'message', 'summary', 'type', 'recipient', 'recipient_kind', 'content'}
BACKGROUND_NO_QUESTIONS = ('A background subagent cannot ask the user. Make a reasonable choice or stop, and say '
                           'in your final reply what needs the user.')
BACKGROUND_NEEDS_APPROVAL = ('This tool call needs approval, and a background subagent cannot ask for it. Do not '
                             'retry it or work around it: finish without it and say in your final reply which step '
                             'needs approval. The main agent can do it itself or use a foreground subagent '
                             '(run_in_background: false).')


def field(obj: Any, key: str, default: Any = None) -> Any:
    return obj.get(key, default) if isinstance(obj, dict) else getattr(obj, key, default)


def message_type(obj: Any) -> str:
    return obj.get('type', '') if isinstance(obj, dict) else type(obj).__name__


# Claude Code's own placeholder reply (model "<synthetic>"), written to the
# native transcript after "[Request interrupted by user]" when a session is
# resumed whose last message is the user's (r243 acceptance, claude-r17).
# Not something Claude said: never an agent message.
SYNTHETIC_PLACEHOLDERS = frozenset({'No response requested.'})


def synthetic_placeholder(message: Any) -> bool:
    if field(message, 'model') != '<synthetic>':
        return False
    blocks = field(message, 'content', None) or []
    if not isinstance(blocks, list) or not blocks:
        return False
    return all(message_type(block) in {'TextBlock', 'text'}
               and str(field(block, 'text', '')).strip() in SYNTHETIC_PLACEHOLDERS for block in blocks)


def api_error_subject(account: ApiAccount) -> str:
    # Launch configs currently carry an account id, not its display label.
    # Never expose URL userinfo, path/query, provider text, or the account key.
    account_id = re.sub(r'[^a-zA-Z0-9_-]', '_', account.account_id)[:80]
    try:
        host = urlsplit(account.base_url or 'https://api.anthropic.com').hostname or 'configured endpoint'
    except ValueError:
        host = 'configured endpoint'
    subject = f"Claude API account '{account_id}' ({host})"
    return account.redact(subject)


# Official CLI text (headless and interactive variants) when the OAuth refresh lock is held.
REFRESH_LOCK_TEXT = re.compile(r'another Claude Code process is refreshing', re.I)

# Waits before re-sending an input whose turn failed on the OAuth refresh lock
# before Claude produced anything (the lock is released, or goes stale after
# about 60 s). `CUTE_CLAUDE_REFRESH_RETRY_DELAYS` overrides them: comma-separated
# seconds, empty = never retry.
REFRESH_RETRY_DELAYS = (20.0, 45.0)


def permission_mode(engine: Any, tid: str) -> str | None:
    """The thread's Claude permission mode (not plan) for the prompt, if known."""
    permissions = getattr(engine, 'permissions', None)
    mode = getattr(permissions, 'mode', None)
    try:
        return mode(tid) if callable(mode) else None
    except Exception:
        return None


def refresh_retry_delays() -> tuple[float, ...]:
    raw = os.environ.get('CUTE_CLAUDE_REFRESH_RETRY_DELAYS')
    if raw is None:
        return REFRESH_RETRY_DELAYS
    try:
        delays = tuple(float(part) for part in raw.split(',') if part.strip())
    except ValueError:
        return REFRESH_RETRY_DELAYS
    return tuple(d for d in delays if 0 <= d <= 600)[:5]


HISTORY_SIGNATURE_REJECTION = ('The account rejected encrypted reasoning or a thinking signature in conversation history. '
    'The session history is preserved; nothing was stripped or deleted. Use an account that accepts this history, '
    'or start a new conversation.')


def history_signature_rejected(texts) -> bool:
    # Native error diagnostics only, bounded and never echoed: provider text may contain secrets.
    pattern = r'(?:thinking|redacted_thinking|reasoning).{0,100}signature|signature.{0,100}(?:thinking|reasoning)|encrypted.{0,80}(?:reasoning|content|decrypt)'
    return any(isinstance(text, str) and re.search(pattern, text[:8192], re.I | re.S) for text in texts)


class AutoModeUnchecked(ProviderError):
    codex_error_info = 'other'
    additional_details = '{"diagnosticCode":"auto_mode_unchecked"}'

    def __init__(self):
        super().__init__('Claude Code stopped the turn because its automatic permission check could not verify one or more '
                         'actions. The unchecked actions did not run. The failed input is not retried automatically.')

    @staticmethod
    def reported(errors):
        # Claude Code 2.1.337 puts the tag in ResultMessage.errors. The
        # intervening text may include tool arguments, so never forward it.
        return any(isinstance(text, str)
                   and text.startswith('Auto mode could not check some actions Claude tried, so they did not run:')
                   and text.endswith('[auto_mode_unchecked]') for text in errors)


class SdkResponseError(ProviderError):
    """A recognized SDK failure, with only adapter-authored diagnostic text."""
    transient_refresh = False

    def __init__(self, message: Any, account: ApiAccount | None):
        known = {'authentication_failed', 'billing_error', 'rate_limit', 'server_error', 'invalid_request'}
        code = field(message, 'error')
        code = code if isinstance(code, str) and code in known else 'unknown'
        self.native_code = code
        self.codex_error_info = {
            'authentication_failed': 'unauthorized', 'billing_error': 'usageLimitExceeded',
            'rate_limit': 'rateLimitExceeded' if account else 'usageLimitExceeded',
            'server_error': 'internalServerError', 'invalid_request': 'badRequest',
        }.get(code, 'other')
        texts = [field(block, 'text', '') for block in field(message, 'content', [])]
        from .error_diagnostics import diagnose
        self.diagnostic = diagnose(message, texts)
        details = self.diagnostic.details()
        status = self.diagnostic.http_status
        connection = code in {'server_error', 'unknown'} and self.diagnostic.category in {
            'ECONNRESET', 'ECONNREFUSED', 'ENOTFOUND', 'ETIMEDOUT',
        }
        if connection:
            details['diagnosticCode'] = 'unreachable'
        self.additional_details = json.dumps(details, separators=(',', ':'))
        if code in {'server_error', 'unknown'}:
            if connection:
                self.codex_error_info = {'httpConnectionFailed': {'httpStatusCode': None}}
            elif self.diagnostic.category == 'overloaded':
                self.codex_error_info = 'serverOverloaded'
            elif status is not None and status >= 500:
                self.codex_error_info = 'internalServerError'
            elif status in (401, 403):
                self.codex_error_info = 'unauthorized'
            elif status == 429:
                self.codex_error_info = 'rateLimitExceeded' if account else 'usageLimitExceeded'
            elif status is not None:
                self.codex_error_info = 'badRequest'
            else:
                self.codex_error_info = 'other'
        if code == 'invalid_request' and history_signature_rejected(texts):
            text = HISTORY_SIGNATURE_REJECTION
        elif connection:
            subject = api_error_subject(account) if account else 'Official Claude'
            text = f'{subject} connection failed ({self.diagnostic.category}). You may submit a fresh instruction.'
        elif account:
            hint = ' Check the API key and base URL.' if code == 'authentication_failed' else ''
            text = f'{api_error_subject(account)} rejected the request ({code}).{hint}'
        elif any(isinstance(text, str) and REFRESH_LOCK_TEXT.search(text) for text in texts):
            # The official CLI found the login's refresh lock held: another Claude Code process
            # on this config dir (or one that exited mid-refresh) was refreshing an expired
            # token. Not a login problem; transient (the lock is released or goes stale).
            # Seen on the first turn of a new chat on an account idle for hours (2026-10-11).
            self.codex_error_info = 'other'
            self.transient_refresh = True
            text = ('Official Claude could not refresh its login token: another Claude Code process using this '
                    'account was refreshing it (or exited mid-refresh). This is usually transient: send the '
                    'message again in a minute. The failed input is not automatically retried.')
        elif any(isinstance(text, str) and text.startswith('Failed to refresh OAuth token:') for text in texts):
            self.codex_error_info = 'unauthorized'
            text = 'Official Claude OAuth refresh failed. Check the official CLI login/refresh state.'
        else:
            # The prefix is what cutex's quota detection matches (quota_continue::quota_error_text).
            text = (f'Official Claude returned an error ({code}). You may submit a fresh instruction. This runtime '
                    'does not retry it itself; cutex may requeue delegations once the limit resets.')
            if code in {'server_error', 'unknown'} and (self.diagnostic.category == 'overloaded' or status is not None and status >= 500):
                text = (f'Official Claude returned an error ({code}). Limited retries apply only before any '
                        'output, tool activity or context receipt. You may submit a fresh instruction.')
        if status is not None:
            text += f' Upstream HTTP status: {status}.'
        super().__init__(text)


class OfficialSdkDriver:
    persistent = True

    def __init__(self, cli: Path, config_dir: Path | None = None, *,
                 connect_timeout: float = 90, control_timeout: float = 10,
                 interrupt_timeout: float = 15, api_account: ApiAccount | None = None):
        self.cli = cli
        self.config_dir = resolve_config_dir(config_dir)
        # API account (cutex claude_accounts): its key / base URL / settings go
        # only into the official runtime's env; no claude.ai login is checked.
        self.api_account = api_account
        self.connect_timeout = connect_timeout
        self.control_timeout = control_timeout
        self.interrupt_timeout = interrupt_timeout
        self.owners: dict[str, RuntimeOwner] = {}
        self.closing = False
        try:
            self.sdk = importlib.import_module('claude_agent_sdk')
        except ImportError:
            raise ValueError('Install the optional [subscription] extra; select an installed official CLI with --claude-cli.') from None
        expected = {'tools', 'strict_mcp_config', 'session_id', 'resume', 'setting_sources',
                    'include_partial_messages', 'stderr', 'env', 'effort', 'thinking', 'settings'}
        fields = {f.name for f in dataclasses.fields(self.sdk.ClaudeAgentOptions)}
        if not expected <= fields:
            raise ValueError(f'Official SDK lacks required options; use the documented API target {SDK_TARGET}.')

    def _owner(self, engine, tid: str, *, explicit: bool = False) -> RuntimeOwner:
        if self.closing:
            raise ProviderError('Adapter is closing; no new SDK connection was started.')
        owner = self.owners.get(tid)
        if owner and owner.task.done():
            if owner.lease is not None:
                raise ProviderError('Prior child exit is unverified; inspect runtime status before another writer is started.')
            if not explicit:
                raise ProviderError('SDK connection ended. Call claude/runtime/start explicitly; no automatic reconnect/replay.')
            owner = None
        if owner is None:
            owner = RuntimeOwner(self, engine, tid, engine.session(tid))
            self.owners[tid] = owner
        return owner

    async def start(self, engine, tid: str) -> dict:
        owner = self._owner(engine, tid, explicit=True)
        await asyncio.shield(owner.ready)
        return owner.snapshot()

    def status(self, tid: str) -> dict:
        owner = self.owners.get(tid)
        return owner.snapshot() if owner else {
            'threadId': tid, 'state': 'offline', 'processId': None,
            'processExitConfirmed': None, 'activeTurnId': None,
            'ownerTaskAlive': False, 'automaticReconnect': True}

    async def close_runtime(self, tid: str) -> dict:
        owner = self.owners.get(tid)
        return await owner.close() if owner else self.status(tid)

    async def close(self) -> None:
        self.closing = True
        await asyncio.gather(*(owner.close() for owner in self.owners.values()))

    async def interrupt(self, tid: str, turn_id: str) -> bool:
        owner = self.owners.get(tid)
        if not owner:
            return False
        await owner.interrupt(turn_id)
        return True

    async def control(self, engine, tid: str, kind: str, **arguments):
        owner = self.owners.get(tid)
        if owner is None:
            raise ProviderError('Start the Claude runtime before using native controls')
        return await owner.control(kind, **arguments)

    async def run(self, *, engine: 'SubscriptionEngine', tid: str, turn_id: str,
                  session_id: str, resume: bool, prompt: str, on_message, message: dict | None = None) -> None:
        owner = self._owner(engine, tid)
        if owner.session_id != session_id:
            raise ProviderError('Native session binding changed while the runtime was alive.')
        await owner.submit(turn_id, message if message is not None else prompt, on_message)

    def session_rules(self, name: str, args: dict):
        """`acceptForSession`: allow this tool (edits: all edit tools; Bash: this
        exact command) for the rest of the native session only. Never written
        to a settings file."""
        update = getattr(self.sdk, 'PermissionUpdate', None)
        rule = getattr(getattr(self.sdk, 'types', self.sdk), 'PermissionRuleValue', None)
        if update is None or rule is None:
            return None
        if name in EDIT_TOOLS:
            rules = [rule(tool_name=tool) for tool in sorted(EDIT_TOOLS)]
        elif name in SHELL_TOOLS:
            text = permission_rules.shell_rule(name, args)
            return self.project_rules([text]) if text is not None else None
        else:
            rules = [rule(tool_name=name)]
        return [update(type='addRules', rules=rules, behavior='allow', destination='session')]

    def project_rules(self, rules: list[str]):
        """"Always allow in this project": the chosen rules take effect in the
        live native session at once (destination session); cutex persists them
        per workspace and passes them as flag settings on every start."""
        update = getattr(self.sdk, 'PermissionUpdate', None)
        rule = getattr(getattr(self.sdk, 'types', self.sdk), 'PermissionRuleValue', None)
        if update is None or rule is None:
            return None
        values = []
        for text in rules:
            name, paren, rest = text.partition('(')
            values.append(rule(tool_name=name, rule_content=rest[:-1] if paren else None))
        return [update(type='addRules', rules=values, behavior='allow', destination='session')]

    async def make_client(self, engine, tid: str, session_id: str, resume: bool):
        # No pre-start `claude auth status` (subscription or API accounts). For a
        # subscription login that check is a second official CLI process on the
        # same config dir: when the access token has expired it races the SDK
        # process for Claude Code's OAuth refresh lock, and the loser fails the
        # first turn ("another Claude Code process is refreshing it"). The SDK
        # process refreshes the token itself; a missing or broken login fails the
        # first request with an authentication error (mapped by SdkResponseError).
        # The adapter never refreshes OAuth tokens. API accounts have no login:
        # the first request checks the key. Login status stays available through
        # `subscription_auth status` and cutex's account status check.
        bridge = SdkToolBridge(engine, tid, None, session_id)
        role_catalog = getattr(engine.tools, 'live_role_catalog', None) is not None
        initial_names = None
        if role_catalog:
            _, definitions = await engine.tools.live_role_catalog(tid)
            initial_names = {tool['name'] for tool in definitions}
        sdk_tools, job_tools = [], []
        for tool in engine.tools.tools.values():
            async def handler(args: dict, name=tool.name):
                return await bridge.execute(name, args)
            job = tool.mcp_server == job_service.SERVER
            exported = tool.name.removeprefix(job_service.INTERNAL) if job else tool.name
            (job_tools if job else sdk_tools).append(self.sdk.SdkMcpTool(name=exported, description=tool.description,
                input_schema=cutex_tool_input_schema(tool), handler=handler))
        server = self.sdk.create_sdk_mcp_server(name=SERVER_NAME, version='0.3.0', tools=sdk_tools)
        servers = {**engine.settings.mcp_servers, SERVER_NAME: server}
        if job_tools:
            servers[job_service.SERVER] = self.sdk.create_sdk_mcp_server(
                name=job_service.SERVER, version='1.0.0', tools=job_tools)
        if role_catalog:
            install_role_catalog(server, sdk_tools, engine.tools, tid, bridge)
        elif engine.tools.live_catalog is not None:
            install_live_catalog(server, sdk_tools, engine.tools, tid, bridge.observe_catalog_revision)
        async def background_permission(name, args, context, call_id, agent_id):
            """A background subagent's permission request: no turn can show an
            approval, so it is declined; under full access a safety block is
            recorded on the origin turn and may be granted once, as in a turn."""
            if name == 'AskUserQuestion':
                return self.sdk.PermissionResultDeny(message=BACKGROUND_NO_QUESTIONS)
            if name.startswith(f'mcp__{SERVER_NAME}__'):
                tool = name[len(f'mcp__{SERVER_NAME}__'):]
                if readonly_tool(engine, current_name(tool, engine.tools)) and bridge.child_grant_valid(args, agent_id, call_id):
                    return self.sdk.PermissionResultAllow(updated_input=args)
                return self.sdk.PermissionResultDeny(message=CHILD_TOOL_DENIED)
            if engine.permissions.effective_mode(tid) != 'bypassPermissions':
                owner = self.owners.get(tid)
                if owner is not None and owner.bridge is bridge:
                    await owner.tasks.approval_denied(agent_id)
                return self.sdk.PermissionResultDeny(message=BACKGROUND_NEEDS_APPROVAL)
            safety = getattr(engine, 'safety_grants', None)
            admitted = bridge.background_safety_inputs.get(call_id)
            cwd = (admitted[2] if admitted and isinstance(args, dict)
                   and grant_key(name, args, cwd=admitted[2]) == admitted[0] else None)
            used = safety.consume(tid, name, args, call_id, cwd=cwd) if safety is not None and call_id else None
            if used is not None:
                await engine.emit(tid, UPDATED_EVENT, {'threadId': tid, 'block': used})
                return self.sdk.PermissionResultAllow(updated_input=args)
            reason = getattr(context, 'title', None) or getattr(context, 'decision_reason', None)
            reason = reason if isinstance(reason, str) and reason.strip() else None
            message = bypass_safety_denial(reason)
            if safety is not None and call_id and isinstance(args, dict):
                origin = bridge.background.get(agent_id, (None, None))[0]
                command = (command_spec(name, args, engine.settings.workspace)[0] if name in COMMAND_TOOLS
                           else f"{name} {json.dumps(preview(args, 2048), ensure_ascii=False)}")
                block = await safety.record(tid, origin, call_id, name, args, command,
                                      reason or 'Claude Code asked for approval of this tool call.', cwd=cwd)
                await engine.emit(tid, BLOCKED_EVENT, {'threadId': tid, 'turnId': origin, 'itemId': call_id, 'block': block})
            return self.sdk.PermissionResultDeny(message=message)
        async def permission_request(name, args, context):
            call_id = field(context, 'tool_use_id')
            background = bridge.background_agent(call_id, field(context, 'agent_id'))
            if background is not None:
                decision = await background_permission(name, args, context, call_id, background)
                memory = getattr(engine, 'memory_writes', None)
                if memory is not None and field(decision, 'behavior') == 'deny':
                    await memory.reject(bridge, call_id)
                return decision
            # In-process MCP also has the one-use PreToolUse grant. Older SDK
            # callbacks can omit context.tool_use_id, without weakening this
            # correlation to the authenticated native call.
            if not call_id and name.startswith('mcp__') and isinstance(args, dict):
                grant = bridge.grants.get(args.get(CALL_FIELD, ''))
                call_id = grant[1]['id'] if grant else None
            if not bridge.permission_context_valid(call_id, field(context, 'agent_id')):
                return self.sdk.PermissionResultDeny(message='No matching live native tool context.')
            if name == 'AskUserQuestion':
                call_id = getattr(context, 'tool_use_id', None)
                native = bridge.native_questions.pop(call_id, None)
                if not native or not bridge.accepting or native != (bridge.binding, args):
                    return self.sdk.PermissionResultDeny(message='No matching active question.')
                # Turns started by another agent or a service do not block on a human.
                notice = await engine.permissions.decline_unattended(tid, bridge.binding[0], args, call_id)
                if notice is not None:
                    return self.sdk.PermissionResultDeny(message=notice)
                task = asyncio.create_task(engine.permissions.ask(tid, bridge.binding[0], args, call_id))
                bridge.host_tasks.add(task)
                try:
                    answers = await task
                finally:
                    bridge.host_tasks.discard(task)
                if answers is not None:
                    return self.sdk.PermissionResultAllow(updated_input={**args, 'answers': answers})
                return self.sdk.PermissionResultDeny(message='No user answer received. Do not invent an answer or repeat the question automatically.')
            # Claude Code's own tools and host-selected external MCP servers /
            # connectors: the frontend decides, like any native permission request.
            if not name.startswith('mcp__') or external_mcp_tool(engine.settings, name):
                decision = await bridge.native.approve(name, args, context)
                if decision['allow']:
                    selected = decision.get('rules') or decision.get('sessionRules')
                    rules = (self.project_rules(selected) if selected
                             else self.session_rules(name, args) if decision['session'] else None)
                    return self.sdk.PermissionResultAllow(updated_input=args, updated_permissions=rules)
                memory = getattr(engine, 'memory_writes', None)
                if memory is not None:
                    await memory.reject(bridge, call_id)
                return self.sdk.PermissionResultDeny(message=decision.get('message') or UNANSWERED_PERMISSION,
                                                     interrupt=decision['interrupt'])
            grant = bridge.grants.get(args.get(CALL_FIELD, '')) if isinstance(args,dict) else None
            if not grant or not bridge.accepting or grant[0] != bridge.binding:
                return self.sdk.PermissionResultDeny(message='No active adapter invocation.')
            binding, call = grant[:2]
            if name.startswith(job_service.PREFIX):
                # The mutation approval runs inside the bound handler, even
                # when SDK rules skip the permission callback.
                if (call['name'] != job_service.INTERNAL + name.removeprefix(job_service.PREFIX)
                        or grant[2] is not None or args.get('arguments') != call['input']):
                    return self.sdk.PermissionResultDeny(message='Job invocation mismatch.')
                return self.sdk.PermissionResultAllow(updated_input=args)
            if name != f'mcp__{SERVER_NAME}__{call["name"]}' or args.get('arguments') != call['input']:
                return self.sdk.PermissionResultDeny(message='Invocation parameters differ.')
            tool = current_name(call['name'], engine.tools)
            task = asyncio.create_task(engine.approve_tool(tid, binding[0], tool, call['input'], call['id']))
            bridge.host_tasks.add(task)
            try:
                approved = await task
            finally:
                bridge.host_tasks.discard(task)
            if is_allowed(approved):
                # "This session" keeps the tool allowed in the live native session
                # (never cutex's own exec: each command is reviewed).
                rules = (self.session_rules(name, args) if approved == 'acceptForSession'
                         and call['name'] not in {'exec', 'Bash'} else None)
                return self.sdk.PermissionResultAllow(updated_input=args, updated_permissions=rules)
            return self.sdk.PermissionResultDeny(
                message=(OWNER_STOPPED if approved == 'cancel' else OWNER_DECLINED if approved == 'decline'
                         else UNANSWERED_PERMISSION), interrupt=approved == 'cancel')
        async def post_tool(data, tool_use_id, context):
            binding = bridge.binding
            call_id = tool_use_id or data.get('tool_use_id')
            event = data.get('hook_event_name')
            child = bridge.background_agent(call_id, data.get('agent_id'))
            if (child is not None and data.get('session_id') == bridge.sid
                    and bridge.background_calls.get(call_id) == child
                    and event in {'PostToolUse', 'PostToolUseFailure'}):
                admitted = bridge.background_safety_inputs.pop(call_id, None)
                safety = getattr(engine, 'safety_grants', None)
                if admitted and safety is not None and event == 'PostToolUse':
                    key, shell, _ = admitted
                    if completed_result(data.get('tool_response'), shell=shell):
                        await safety.tool_succeeded(tid, key)
            # A claim needs the PreToolUse-admitted main-agent tool id:
            # callback_valid alone accepts a callback without any call id.
            authenticated = (event in {'PostToolUse', 'PostToolUseFailure'}
                             and isinstance(call_id, str) and call_id != ''
                             and bridge.callback_valid(data, call_id) and call_id not in bridge.context_hooks)
            if authenticated:
                bridge.context_hooks.add(call_id)
            result = await bridge.native.post(data, tool_use_id, context)
            memory = getattr(engine, 'memory_writes', None)
            if memory is not None and isinstance(call_id, str):
                await memory.finish(bridge, data, call_id)
            # A failed-tool callback is an input boundary only for the same
            # PreToolUse-admitted main-chain call, never an arbitrary failure.
            if event == 'PostToolUseFailure' and not authenticated:
                return result
            # Notes other agents left while this turn runs: read after the
            # main agent's tool call (never into a subagent's context).
            if data.get('agent_id') or data.get('parent_tool_use_id') or not bridge.binding or not bridge.accepting:
                return result
            if data.get('session_id') != bridge.sid or bridge.binding != binding:
                return result
            # Only a main-agent tool id admitted by PreToolUse may take wakes.
            notes = await engine.inject_notes(tid, binding[0]) if engine.store.pending_notes(tid) else ''
            if bridge.binding != binding or not bridge.accepting:
                # inject_notes already marked these notes injected and emitted
                # their items: return them as before (base behaviour), only
                # never claim busy inputs after the turn ended.
                if not notes:
                    return result
                return {'hookSpecificOutput': {'hookEventName': event, 'additionalContext': notes}}
            # This claim and the final hook return have no yielding operation
            # between them. A turn end before this point leaves the FIFO intact.
            busy = engine.busy_delivery.inject(tid, binding[0]) if authenticated else ''
            notes = '\n\n'.join(part for part in (busy, notes) if part)
            if not notes:
                return result
            if busy:
                engine.busy_delivery.offered(tid, binding[0], call_id=call_id, context=notes,
                    bridge=bridge, hook_name=f"{event}:{data.get('tool_name', '')}")
            return {'hookSpecificOutput': {'hookEventName': event, 'additionalContext': notes}}
        thread = engine.store.thread(tid)
        connectors = engine.settings.claude_ai_connectors and self.api_account is None
        system_prompt, bridge.prompt_digest = system_prompt_option(
            engine.store, tid, engine.settings.preset_append(thread['instructions'], permission_mode(engine, tid),
                job_hint=getattr(engine, 'job_hint', None)), resume)
        system_prompt, prompt_args = file_backed_system_prompt(
            system_prompt, engine.settings.state_dir / 'system-prompts', tid)
        options = self.sdk.ClaudeAgentOptions(
            cli_path=str(self.cli), cwd=str(engine.settings.workspace), model=thread['model'],
            effort=engine.thread_effort(tid), thinking=ModelConfig(engine.settings).thinking(),
            tools=[] if engine.settings.personal_assistant else {'type':'preset','preset':'claude_code'},
            disallowed_tools=exclusions(engine.settings), allowed_tools=[
                f'mcp__{SERVER_NAME}__{tool.name}' for tool in engine.tools.tools.values()
                if tool.read_only and tool.mcp_server != job_service.SERVER and tool.name not in engine.tools.live_tool_names
                and (initial_names is None or tool.mcp_server != SERVER_NAME or tool.name in initial_names)],
            permission_mode=engine.permissions.effective_mode(tid),
            extra_args={'allow-dangerously-skip-permissions': None, 'replay-user-messages': None,
                        'include-hook-events': None, **prompt_args},
            # One NDJSON message can carry a whole tool result: a screenshot or a large file read is easily
            # over the SDK's 1 MiB default, which ended the turn with CLIJSONDecodeError (2026-10-19).
            max_buffer_size=MAX_MESSAGE_BYTES,
            # Host-selected external servers (cutex's MCP layers) next to the in-process cutex server.
            # --strict-mcp-config keeps every other MCP source out; claude.ai connectors (subscription
            # logins only) are fetched by Claude Code only without it.
            mcp_servers=servers, strict_mcp_config=not connectors,
            agents={} if engine.settings.personal_assistant else agent_definitions(self.sdk, engine, initial_names),
            # The SDK warns that can_use_tool is never invoked under bypassPermissions; Claude Code still
            # calls it for AskUserQuestion and for its safety checks (NativeTools.approve declines those).
            # Settings sources are the profile's opt-in (project / user = the account home); plugins stay off.
            setting_sources=list(engine.settings.setting_sources), plugins=[], can_use_tool=permission_request,
            # A paused agent holds its next tool call in this hook (tool_gate.py): a long timeout, not the CLI's 600 s.
            # This hook owns tool admission and the paused-tool barrier. A
            # callback failure must be fail-closed, including in Code Mode.
            hooks={'PreToolUse': [self.sdk.HookMatcher(hooks=[bridge.pre_tool], timeout=HOOK_TIMEOUT,
                                                       on_failure='block')],
                   'PostToolUse': [self.sdk.HookMatcher(hooks=[post_tool])],
                   'PostToolUseFailure': [self.sdk.HookMatcher(hooks=[post_tool])],
                   'SubagentStart': [self.sdk.HookMatcher(hooks=[bridge.subagent_start])],
                   'SubagentStop': [self.sdk.HookMatcher(hooks=[bridge.subagent_stop])]},
            # Claude Code's own prompt (environment, date, tool guidance) plus
            # the host's text; CLAUDE.md / settings only with setting_sources.
            # `snapshot` off only when the recorded prompt is stale (system_prompt_option).
            system_prompt=system_prompt,
            include_partial_messages=True, max_turns=None,
            enable_file_checkpointing=engine.settings.file_checkpointing,
            # Subagent text and thinking reach subagent_transcripts (never the parent's reply).
            forward_subagent_text=True,
            session_id=None if resume else session_id, resume=session_id if resume else None,
            continue_conversation=False,
            # API accounts: the key comes from the apiKeyHelper flag setting, never
            # the env, which Bash / hooks / MCP stdio servers inherit.
            settings=engine.flag_settings(tid) if hasattr(engine, 'flag_settings') else (
                json.dumps(self.api_account.cli_settings()) if self.api_account else None),
            env={**(self.api_account.environment() if self.api_account else {}),
                 **({'ENABLE_TOOL_SEARCH': os.environ.get('ENABLE_TOOL_SEARCH', 'true')}
                    if role_catalog and (self.api_account is None or self.api_account.base_url is None) else {}),
                 'CLAUDE_CONFIG_DIR': str(self.config_dir), 'CLAUDE_CODE_MAX_RETRIES': '3' if self.api_account else '0',
                 'API_TIMEOUT_MS': str(int(engine.settings.api_timeout * 1000)),
                 # Cross-session messaging off (ListAgents / SendMessage / SendFile and the
                 # inbound peer socket); otherwise a server flag that defaults to on decides.
                 'CLAUDE_CODE_HARBOR_KITE': '0',
                 # Memory is cutex's (project memory in the append): Claude Code's own,
                 # account-local auto memory stays off for every Claude agent.
                 'CLAUDE_CODE_DISABLE_AUTO_MEMORY': '1',
                 # This model's auto-compaction when the profile sets it apart from the launch values.
                 **(engine.compaction.child_env(thread['model']) if hasattr(engine, 'compaction') else {})},
            stderr=lambda line: None,  # Do not inherit raw CLI diagnostics on public stderr.

        )
        from .retry_settings import hooks_configured
        bridge.settings_hooks_configured = hooks_configured(engine.settings.workspace, self.config_dir,
            engine.settings.setting_sources, engine.flag_settings_dict(tid))
        changes = getattr(engine.tools, 'live_catalog_changes', None)
        async def catalog_status(healthy):
            await engine.emit(tid, 'claude/mcp/catalogStatus', {
                'threadId': tid, 'server': SERVER_NAME, 'status': 'recovered' if healthy else 'degraded',
            })
        async def role_catalog_revision():
            read_revision = getattr(engine.tools, 'live_role_revision', None)
            if read_revision is not None:
                return await read_revision(tid)
            revision, _ = await engine.tools.live_role_catalog(tid)
            return revision

        return RecoveringSdkClient(
            self.sdk.ClaudeSDKClient(options=options),
            catalog_changes=(lambda: changes(tid)) if changes is not None else None,
            host_tools_busy=lambda: bool(bridge.binding or bridge.host_tasks or bridge.grants
                                         or bridge.background or bridge.background_spawns),
            catalog_revision=lambda: bridge.catalog_revision,
            catalog_status=catalog_status,
            catalog_lock=bridge.catalog_lock,
            role_catalog_revision=role_catalog_revision if role_catalog else None,
        ), bridge


class SdkToolBridge:
    """SDK's in-process MCP is private plumbing, not a separately deployed server."""
    def __init__(self, engine: 'SubscriptionEngine', tid: str, turn_id: str | None, sid: str):
        self.engine, self.tid, self.sid = engine, tid, sid
        self.binding: tuple[str, str] | None = None
        self.accepting = False
        # Digest of this process's system prompt `append` (system_prompt_option).
        self.prompt_digest: str | None = None
        self.native = NativeTools(self)
        self.native_questions: dict[str, tuple] = {}
        self.grants: dict[str, tuple[tuple[str, str], dict, str | None]] = {}
        self.host_tasks: set[asyncio.Task] = set()
        self.catalog_lock = asyncio.Lock()
        self.catalog_revision: int | str | None = None
        self.children: dict[str, tuple] = {}
        self.call_agents: dict[str, str | None] = {}
        # Background subagents (claude-r23): spawning Agent call id -> origin binding
        # until the task-start frame names the child, then child agent id -> origin
        # binding, and the child's tool-call ids. Unlike `children`, revoke() keeps
        # them: the child runs on after its turn ends, until its task ends.
        self.background_spawns: dict[str, tuple[str, str]] = {}
        self.background: dict[str, tuple[str, str]] = {}
        self.background_calls: dict[str, str] = {}
        self.background_safety_inputs: dict[str, tuple[str, bool, str | None]] = {}
        # A send reserves its target before native execution. Only its matching SDK
        # start can turn the reservation into a background tool binding.
        self.pending_resumes: dict[str, tuple] = {}
        self.context_hooks: set[str] = set()
        self.memory_calls: dict[str, tuple] = {}
        if turn_id is not None:
            self.begin_turn(turn_id)

    def observe_catalog_revision(self, revision: int | str | None) -> None:
        self.catalog_revision = revision

    def begin_turn(self, turn_id: str) -> None:
        if self.binding or self.host_tasks:
            raise OutcomeUncertain('Previous tool context is still live; refusing to change turn ownership.')
        self.binding = (turn_id, identifier())
        self.native.begin_turn()
        self.accepting = True

    def revoke(self) -> None:
        self.accepting = False
        if self.binding:
            self.engine.store.clear_browser_replay(self.tid, self.binding[0])
        self.grants = {token: grant for token, grant in self.grants.items()
                       if len(grant) > 2 and grant[2] in self.background}
        self.native_questions.clear()
        self.native.calls.clear()
        self.native.seen.clear()
        self.children.clear()
        self.call_agents.clear()
        self.context_hooks.clear()
        self.memory_calls = {call: writes for call, writes in self.memory_calls.items()
                             if self.background_calls.get(call) in self.background}

    async def cancel_tools(self) -> None:
        tasks = list(self.host_tasks)
        for task in tasks: task.cancel()
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=5)
            if pending:
                raise OutcomeUncertain('A host plugin did not stop after cancellation; do not start another writer.')
            await asyncio.gather(*tasks, return_exceptions=True)
        self.host_tasks.difference_update(tasks)

    async def end_turn(self) -> None:
        if self.binding is not None and getattr(self.engine, 'subagents', None) is not None:
            await self.engine.subagents.turn_ended(self.tid, self.binding[0])
            for target, pending in list(self.pending_resumes.items()):
                if pending[1] == self.binding:
                    self.engine.subagents.release_resume(self.tid, self.sid, target, pending[0])
                    del self.pending_resumes[target]
        self.revoke()
        if self.host_tasks:
            await self.cancel_tools()
            raise OutcomeUncertain('Native result arrived while a host tool was still live; inspect effects.')
        self.binding = None

    def reserve_resume(self, target, call_id, arguments, binding):
        if (target in self.pending_resumes or target in self.background or target in self.children
                or len(self.background) + len(self.pending_resumes) >= MAX_BACKGROUND):
            return False
        subagents = getattr(self.engine, 'subagents', None)
        if subagents is None:
            return False
        reservation = subagents.reserve_resume(self.tid, self.sid, target, call_id)
        if reservation is None:
            return False
        spawn, usage_baseline = reservation
        self.pending_resumes[target] = (call_id, binding, spawn, usage_baseline, arguments['message'])
        return True

    def adopt_resume(self, task_id, call_id):
        pending = self.pending_resumes.get(task_id)
        if (pending is None or pending[0] != call_id
                or not self.engine.subagents.resume_pending(pending[2], call_id)):
            return None
        self.pending_resumes.pop(task_id)
        self.background[task_id] = pending[1]
        return pending

    @staticmethod
    def denied(reason: str) -> dict:
        return {'hookSpecificOutput': {'hookEventName': 'PreToolUse',
                'permissionDecision': 'deny', 'permissionDecisionReason': reason}}

    def callback_valid(self, data: dict, call_id=None) -> bool:
        if not self.accepting or not self.binding or data.get('session_id') != self.sid:
            return False
        agent = data.get('agent_id')
        if agent and self.children.get(agent) != self.binding:
            return False
        # Official child hooks carry agent_id. A lone parent tool id is not
        # enough to authenticate an unregistered child callback.
        if data.get('parent_tool_use_id') and not agent:
            return False
        return call_id is None or (call_id in self.call_agents and self.call_agents[call_id] == agent)

    def adopt_background(self, agent_id: Any, call_id: Any, backgrounded: bool = True) -> tuple[str, str] | None:
        """The task-start frame ties a child agent to a background spawn of ours."""
        if not isinstance(agent_id, str) or not agent_id or len(agent_id) > 256:
            return None
        if agent_id in self.background:
            return self.background[agent_id]
        origin = self.background_spawns.pop(call_id, None) if isinstance(call_id, str) else None
        if origin is None or not backgrounded or len(self.background) >= MAX_BACKGROUND:
            return None
        self.background[agent_id] = origin
        self.children.pop(agent_id, None)
        return origin

    def resume_background(self, agent_id: str, origin: tuple[str, str] | None) -> bool:
        """Restore an original binding after a verified SDK task restart."""
        if not isinstance(origin, tuple) or len(origin) != 2 or not all(isinstance(v, str) and v for v in origin):
            return False
        if len(self.background) >= MAX_BACKGROUND:
            return False
        self.background[agent_id] = origin
        return True

    def background_agent(self, call_id: Any, agent_id: Any) -> str | None:
        """The background child a permission request belongs to, if any."""
        if isinstance(agent_id, str) and agent_id in self.background:
            owner = self.background_calls.get(call_id) if isinstance(call_id, str) else None
            return agent_id if owner in (None, agent_id) else None
        owner = self.background_calls.get(call_id) if isinstance(call_id, str) else None
        return owner if owner in self.background and not agent_id else None

    async def background_pre_tool(self, data: dict, tool_use_id: str | None) -> dict:
        """A background child's tool call: admitted by its agent id, with or without a turn."""
        agent_id = data['agent_id']
        if data.get('session_id') != self.sid:
            return self.denied('Native session or child context identity mismatch')
        name = data.get('tool_name', '')
        call_id = tool_use_id or data.get('tool_use_id')
        if not isinstance(call_id, str) or not call_id:
            return self.denied('Missing native tool-call ID')
        if name == 'SendMessage':
            return self.denied(RESUME_DENIED)
        owner = getattr(self.engine.driver, 'owners', {}).get(self.tid)
        task = owner.tasks.rows.get(agent_id) if owner else None
        if task and task.get('_resumeId'):
            cwd = data.get('cwd')
            if not isinstance(cwd, str) or Path(cwd).resolve() != self.engine.settings.workspace.resolve():
                return self.denied('The resumed subagent must use this session’s workspace.')
            if task['status'] not in {'running', 'pending'}:
                return self.denied('Native subagent context ended')
        if self.background_calls.get(call_id, agent_id) != agent_id or call_id in self.call_agents:
            return self.denied('Native tool-call identity belongs to another agent')
        if name in {'Agent', 'Task'}:
            return self.denied(BACKGROUND_NO_AGENTS)
        if name == 'AskUserQuestion':
            return self.denied(BACKGROUND_NO_QUESTIONS)
        if name.startswith(f'mcp__{SERVER_NAME}__'):
            tool = name[len(f'mcp__{SERVER_NAME}__'):]
            if tool.startswith(job_service.INTERNAL):
                return self.denied(CHILD_TOOL_DENIED)
            if not readonly_tool(self.engine, current_name(tool, self.engine.tools)):
                return self.denied(CHILD_TOOL_DENIED)
            held = await self.hold_at_gate(call_id, name, agent_id, None)
            if held is not None:
                return held
            origin = self.background.get(agent_id)
            if origin is None:
                return self.denied('Native subagent context ended')
            self.background_calls[call_id] = agent_id
            return self.grant_cutex_call(call_id, tool, data.get('tool_input', {}), origin, agent_id)
        if self.engine.permissions.planning(self.tid) and name not in PLAN_SUBAGENT_TOOLS and not name.startswith('mcp__'):
            return self.denied('Plan mode allows read-only subagent tools')
        external = external_mcp_tool(self.engine.settings, name)
        if name in exclusions(self.engine.settings) or (name.startswith('mcp__') and not external):
            return self.denied('Tool is not enabled by this runtime configuration')
        if external and not external_mcp_allowed(self.engine.settings, *external):
            return self.denied('This MCP tool is turned off for this agent')
        held = await self.hold_at_gate(call_id, name, agent_id, None)
        if held is not None:
            return held
        if agent_id not in self.background:
            return self.denied('Native subagent context ended')
        while len(self.background_calls) >= 4096:
            old = next(iter(self.background_calls))
            self.background_calls.pop(old)
            self.background_safety_inputs.pop(old, None)
        self.background_calls[call_id] = agent_id
        if isinstance(data.get('tool_input'), dict):
            cwd = shell_cwd(name, data.get('cwd'))
            self.background_safety_inputs[call_id] = (grant_key(name, data['tool_input'], cwd=cwd), name in SHELL_TOOLS, cwd)
        if getattr(self.engine, 'subagents', None) is not None:
            await self.engine.subagents.child_tool(agent_id, call_id)
        memory = getattr(self.engine, 'memory_writes', None)
        origin = self.background.get(agent_id)
        if memory is not None and origin:
            if not await memory.begin(self, data, call_id, origin[0]):
                self.memory_calls.pop(call_id, None)
                return self.denied('Project memory write admission is unavailable; wait for the rewind to finish and retry.')
            if self.background.get(agent_id) != origin:
                await memory.reject(self, call_id)
                return self.denied(GATE_ENDED)
        return {}

    async def hold_at_gate(self, call_id: str, name: str, agent_id: str | None, binding) -> dict | None:
        """Agent pause at the tool boundary (tool_gate.py); None lets the call go on."""
        gate = getattr(self.engine, 'tool_gate', None)
        if gate is None or not gate.closed(self.tid):
            return None
        outcome = await gate.wait(self.tid, call_id, name, agent_id, binding[0] if binding else None)
        if outcome == GATE_STOPPED:
            # Quota guard: the subagent ends here; its parent gets an empty Agent result.
            return stop_output()
        if not outcome:
            return self.denied(GATE_EXPIRED)
        if binding is not None and (not self.accepting or self.binding != binding):
            return self.denied(GATE_ENDED)
        return None

    def permission_context_valid(self, call_id, agent_id) -> bool:
        if not self.accepting or call_id not in self.call_agents:
            return False
        owner = self.call_agents[call_id]
        # Older SDK permission contexts omit agent_id; correlation still uses
        # the unforgeable native tool-use id admitted by our PreToolUse hook.
        return (not agent_id or agent_id == owner) and (not owner or self.children.get(owner) == self.binding)

    async def subagent_start(self, data, tool_use_id, context):
        agent_id = data.get('agent_id')
        parent = getattr(self.engine.tools, 'parent_agent_name', None) or self.engine.settings.external_owner_id or 'the parent agent'
        framing = {'hookSpecificOutput': {'hookEventName': 'SubagentStart', 'additionalContext': child_context(parent)}}
        if (data.get('session_id') == self.sid and isinstance(agent_id, str)
                and (agent_id in self.background or agent_id in self.pending_resumes)):
            return framing
        if (data.get('session_id') != self.sid or not self.accepting or not self.binding
                or not isinstance(agent_id, str) or not agent_id or len(agent_id) > 256 or agent_id in self.background):
            return {}
        self.children[agent_id] = self.binding
        owner = getattr(self.engine.driver, 'owners', {}).get(self.tid)
        if owner:
            await owner.tasks.child_started(agent_id, self.binding[0])
        return framing

    async def subagent_stop(self, data, tool_use_id, context):
        agent_id = data.get('agent_id')
        if isinstance(agent_id, str) and agent_id in self.background and data.get('session_id') == self.sid:
            # CLI 2.1.321 can stop the child's model loop while its task is
            # still running (e.g. a shell will wake it again). Its authenticated
            # in-flight inventory outweighs this hook; the task's terminal
            # event closes admission and sends the completion notice instead.
            work = data.get('background_tasks')
            if isinstance(work, list) and any(
                    isinstance(task, dict) and task.get('id') == agent_id
                    and task.get('status') in {'running', 'pending'} for task in work):
                return {}
            # Kept until its task ends: a late tool hook of the child stays admitted.
            owner = getattr(self.engine.driver, 'owners', {}).get(self.tid)
            if owner:
                await owner.tasks.child_stopped(agent_id)
            return {}
        if not self.callback_valid(data) or agent_id not in self.children:
            return {}
        self.children.pop(agent_id, None)
        owner = getattr(self.engine.driver, 'owners', {}).get(self.tid)
        if owner:
            await owner.tasks.child_stopped(agent_id)
        return {}

    async def pre_tool(self, data: dict, tool_use_id: str | None, context: Any) -> dict:
        if self.engine.settings.personal_assistant:
            prefix = f'mcp__{SERVER_NAME}__pa_'
            name = data.get('tool_name')
            if (data.get('agent_id') or not isinstance(name, str) or not name.startswith(prefix)
                    or current_name(name.removeprefix(f'mcp__{SERVER_NAME}__'), self.engine.tools) not in self.engine.tools.tools):
                return self.denied('This assistant can use its own cutex coordination tools only')
        if data.get('agent_id') and data.get('agent_id') in self.background:
            return await self.background_pre_tool(data, tool_use_id)
        binding = self.binding
        if binding is None or not self.accepting:
            # Claude Code's own notification turn (or a call after the turn ended):
            # no cutex turn owns it (docs/BUSY_DELIVERY.md, "Claude Code's notification turn").
            return self.denied(NO_TURN_TOOLS)
        if not self.callback_valid(data):
            return self.denied('Native session or child context identity mismatch')
        self.engine.retry_blocked.add(binding[0])
        full_name = data.get('tool_name', '')
        call_id = tool_use_id or data.get('tool_use_id')
        if not isinstance(call_id, str) or not call_id:
            return self.denied('Missing native tool-call ID')
        checkpoint = getattr(self.engine, 'checkpoints', {}).get(binding[0])
        if checkpoint is not None:
            if data.get('agent_id'):
                checkpoint.unsafe = True
            else:
                cached_mcp = (full_name.startswith('mcp__cutex__')
                    and current_name(full_name[len('mcp__cutex__'):], self.engine.tools) in self.engine.tools.tools
                    and not external_mcp_tool(self.engine.settings, full_name))
                if call_id in checkpoint.results and not cached_mcp:
                    return self.denied('This native tool ID already has a recorded result. '
                                       'The completed action was not executed again; inspect its existing result.')
                checkpoint.admit(call_id, full_name)
        agent_id = data.get('agent_id')
        if full_name == 'SendMessage' and agent_id:
            return self.denied(RESUME_DENIED)
        if call_id in self.call_agents and self.call_agents[call_id] != agent_id:
            return self.denied('Native tool-call identity belongs to another agent')
        self.call_agents[call_id] = agent_id
        if agent_id and getattr(self.engine, 'subagents', None) is not None:
            await self.engine.subagents.child_tool(agent_id, call_id)
        background = False
        if full_name in {'Agent', 'Task'}:
            arguments = data.get('tool_input', {})
            if not isinstance(arguments, dict):
                return self.denied('Invalid subagent arguments')
            if 'resume' in arguments:
                if self.engine.settings.can_resume_subagents:
                    return self.denied('Use SendMessage with the completed subagent ID to continue it.')
                return self.denied('Agent cannot resume a subagent in this configuration. Start a new subagent.')
            # Newer Claude Code runs a subagent in the background unless the call says otherwise, so
            # only an explicit `run_in_background: false` is a foreground subagent (claude-r23:
            # background ones run on after the turn; a subagent's own subagents stay foreground).
            background = arguments.get('run_in_background') is not False
            if background and agent_id:
                return self.denied('A subagent can only start foreground subagents: pass run_in_background: false.')
            if arguments.get('mode') not in (None, self.engine.permissions.effective_mode(self.tid)):
                return self.denied('Subagents must inherit the parent permission mode')
        if agent_id and self.engine.permissions.planning(self.tid) and full_name not in PLAN_SUBAGENT_TOOLS \
                and not full_name.startswith('mcp__'):
            return self.denied('Plan mode allows read-only subagent tools')
        # Identity checked, nothing started yet: a paused agent waits here (no item, no grant).
        held = await self.hold_at_gate(call_id, full_name, agent_id, binding)
        if held is not None:
            return held
        if full_name == 'SendMessage':
            if not self.engine.settings.can_resume_subagents:
                return self.denied('Tool is not enabled by this runtime configuration')
            arguments = data.get('tool_input', {})
            target = arguments.get('to') if isinstance(arguments, dict) else None
            if (not isinstance(target, str) or not NATIVE_AGENT_ID.fullmatch(target)
                    or not set(arguments) <= RESUME_ARGUMENTS
                    or not isinstance(arguments.get('message'), str) or not arguments['message'].strip()
                    or arguments.get('type') != 'message' or arguments.get('recipient_kind') != 'agent'
                    # The CLI clips the hook's content preview for longer messages.
                    or arguments.get('recipient') != target or not isinstance(arguments.get('content'), str)
                    or ('summary' in arguments and not isinstance(arguments['summary'], str))
                    or len(call_id) > 256 or self.engine.permissions.planning(self.tid)):
                return self.denied(RESUME_DENIED)
            if not self.reserve_resume(target, call_id, arguments, binding):
                if self.engine.subagents.resume_reverted(self.tid, target):
                    return self.denied(RESUME_REVERTED)
                return self.denied(RESUME_DENIED)
        if (self.engine.settings.personal_assistant_agent and not agent_id
                and full_name in {'Write', 'Edit', 'MultiEdit', 'NotebookEdit'}):
            import hashlib
            original = data.get('tool_input', {})
            paths = [original.get('file_path', original.get('path', original.get('notebook_path')))]
            paths += [edit.get('file_path') for edit in original.get('edits', []) if isinstance(edit, dict)]
            try:
                own = self.engine.settings.workspace.resolve()
                paths = sorted({path for path in paths if isinstance(path, str) and not (
                    (own / path).resolve().is_relative_to(own))})
            except (OSError, ValueError):
                return self.denied('Invalid Personal Assistant editor path')
            if paths:
                compact = {'_cutexExplicitWrite': {'paths': paths,
                    'sha256': hashlib.sha256(json.dumps(original, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()}}
                result = await self.engine.tools.execute('pa_file_write_check', {
                    'toolName': full_name, 'payload': compact,
                    'cwd': str(self.engine.settings.workspace),
                }, ToolContext(self.tid, binding[0], call_id, self.engine.settings.workspace))
                if not result.success:
                    return self.denied('The Personal Assistant project-write check could not be completed')
                try:
                    decision = json.loads(result.text)
                    if decision.get('ok') is True:
                        decision = decision['result']
                    hook = decision.get('hookSpecificOutput', {})
                    if hook.get('permissionDecision') == 'deny':
                        return decision
                    if decision != {}:
                        return self.denied('Invalid Personal Assistant project-write check result')
                except (ValueError, TypeError, KeyError, AttributeError):
                    return self.denied('Invalid Personal Assistant project-write check result')
        if full_name == 'AskUserQuestion':
            args = data.get('tool_input', {})
            call_id = tool_use_id or data.get('tool_use_id')
            if not isinstance(call_id, str) or not call_id or not isinstance(args, dict):
                return self.denied('Invalid native question')
            self.native_questions[call_id] = (binding, deepcopy(args))
            return {}  # Native requires-user-interaction dispatches can_use_tool even in bypass.

        if not full_name.startswith('mcp__') or external_mcp_tool(self.engine.settings, full_name):
            # Native tools and host-selected external MCP tools: observed, never run here.
            decision = await self.native.start(full_name, data.get('tool_input', {}),
                                               tool_use_id or data.get('tool_use_id'), cwd=data.get('cwd'))
            memory = getattr(self.engine, 'memory_writes', None)
            if decision == {} and memory is not None and self.binding == binding and self.accepting:
                if not await memory.begin(self, data, call_id, binding[0]):
                    self.memory_calls.pop(call_id, None)
                    return self.denied('Project memory write admission is unavailable; wait for the rewind to finish and retry.')
                if self.binding != binding or not self.accepting:
                    await memory.reject(self, call_id)
                    return self.denied(GATE_ENDED)
            if full_name in {'Agent', 'Task'} and not agent_id and decision == {}:
                if getattr(self.engine, 'subagents', None) is not None:
                    await self.engine.subagents.start(self.tid, self.sid, binding[0], call_id, data.get('tool_input', {}),
                                                      background=background)
                if background:
                    while len(self.background_spawns) >= MAX_BACKGROUND:
                        self.background_spawns.pop(next(iter(self.background_spawns)))
                    self.background_spawns[call_id] = binding
            return decision

        prefix = f'mcp__{SERVER_NAME}__'
        name = full_name[len(prefix):] if full_name.startswith(prefix) else ''
        if full_name.startswith(job_service.PREFIX):
            if agent_id:
                return self.denied(CHILD_TOOL_DENIED)
            name = job_service.INTERNAL + full_name.removeprefix(job_service.PREFIX)
            tool = self.engine.tools.tools.get(name)
            if not tool or tool.mcp_server != job_service.SERVER:
                return self.denied('Job operation unavailable')
        elif name.startswith(job_service.INTERNAL):
            return self.denied('Job calls require the dedicated cutex_job server')
        current = current_name(name, self.engine.tools)
        if current not in self.engine.tools.tools:
            return self.denied('Tool is not registered by this adapter')
        if agent_id and not readonly_tool(self.engine, current):
            return self.denied(CHILD_TOOL_DENIED)
        if self.engine.permissions.planning(self.tid) and not self.engine.tools.tools[current].read_only:
            return self.denied('Plan mode allows read-only tools. Switch to Default mode before executing changes.')
        return self.grant_cutex_call(call_id, name, data.get('tool_input', {}), binding, agent_id)

    def grant_cutex_call(self, call_id, name, args, binding, agent_id):
        if not isinstance(call_id, str) or not call_id or not isinstance(args, dict) or not isinstance(args.get('arguments'), dict):
            return self.denied('Missing native tool-call ID or arguments')
        original = args['arguments']
        call = {'id': call_id, 'name': name, 'input': original}
        old = self.engine.store.db.execute('SELECT * FROM tool_calls WHERE thread_id=? AND call_id=?', (self.tid, call_id)).fetchone()
        if old and (old['turn_id'] != binding[0] or old['arguments'] != dump(call) or old['state'] != 'completed'):
            return self.denied('Prior invocation differs or has uncertain effects; no automatic replay')
        token = identifier()
        if len(self.grants) >= 256:
            return self.denied('Too many pending tool callbacks; inspect the runtime')
        self.grants[token] = (binding, deepcopy(call), agent_id)
        return {'hookSpecificOutput': {'hookEventName': 'PreToolUse',
            'updatedInput': {'arguments': original, CALL_FIELD: token}}}

    def child_grant_valid(self, args, agent_id, call_id) -> bool:
        grant = self.grants.get(args.get(CALL_FIELD, '')) if isinstance(args, dict) else None
        return bool(grant and len(grant) > 2 and grant[2] == agent_id and grant[1]['id'] == call_id
                    and agent_id in self.background and self.background[agent_id] == grant[0])

    async def execute(self, name: str, args: dict) -> dict:
        grant = self.grants.pop(args.get(CALL_FIELD, ''), None)
        child_id = grant[2] if grant and len(grant) > 2 else None
        background = child_id is not None and self.background.get(child_id) == (grant[0] if grant else None)
        current = self.accepting and grant and grant[0] == self.binding
        if not grant or (not background and not current):
            return {'content': [{'type': 'text', 'text': 'Missing or expired invocation correlation; tool was not executed.'}], 'is_error': True}
        binding, call = grant[:2]
        if call['name'] != name or call['input'] != args.get('arguments'):
            return {'content': [{'type': 'text', 'text': 'Invocation parameters differ; tool was not executed.'}], 'is_error': True}
        if child_id is not None:
            name = current_name(name, self.engine.tools)
            if not readonly_tool(self.engine, name) or (not background and self.children.get(child_id) != binding):
                return {'content':[{'type':'text','text':CHILD_TOOL_DENIED}], 'is_error':True}
            if background:
                # A background child can outlive the parent's turn. Its read
                # belongs to the child transcript, never a new parent turn.
                result = await self.engine.tools.execute(name, call['input'],
                    ToolContext(self.tid, binding[0], call['id'], self.engine.settings.workspace, child_id))
                return {'content':result.mcp_content(), 'is_error':not result.success}
        # Freeze the turn ID before any await. Never read mutable current_turn
        # after executing host code; late callbacks cannot write a later turn.
        execution = (self._execute_bound(binding[0], name, call) if child_id is None
                     else self._execute_bound(binding[0], name, call, child_id))
        task = asyncio.create_task(execution)
        self.host_tasks.add(task)
        try:
            return await task
        except asyncio.CancelledError:
            # Cancelling the host child (stop/revoke/turn teardown) does not
            # cancel this MCP request task. Letting that child's cancellation
            # escape kills mcp 2.2's entire server task group, including sibling
            # tools, and SDK 0.2.166 then stays stopped until a new initialize.
            # Preserve cancellation aimed at this request/connection itself.
            if asyncio.current_task().cancelling():
                raise
            return cancelled_host_tool_result()
        finally:
            self.host_tasks.discard(task)

    async def _execute_bound(self, turn_id: str, name: str, call: dict, child_id: str | None = None) -> dict:
        name = current_name(name, self.engine.tools)
        call_id = call['id']
        store = self.engine.store
        # Recheck atomically immediately before effects, including concurrent
        # identical tool invocations and a second callback for the same ID.
        with store.transaction():
            old = store.db.execute('SELECT * FROM tool_calls WHERE thread_id=? AND call_id=?', (self.tid, call_id)).fetchone()
            if old:
                if old['turn_id'] == turn_id and old['state'] == 'completed' and old['arguments'] == dump(call):
                    result = json.loads(old['result'])
                    if result.get('browserImagesOmitted'):
                        return self._replay_browser_image(turn_id, name, result)
                    return {'content': result.get('mcpContent', [{'type': 'text', 'text': result['content']}]), 'is_error': result['is_error']}
                return {'content': [{'type': 'text', 'text': 'Invocation is in progress or uncertain; not re-executed.'}], 'is_error': True}
            store.db.execute("INSERT INTO tool_calls VALUES(?,?,?,'started',?,NULL)",
                (self.tid, call_id, turn_id, dump(call)))
        item = {'type': 'dynamicToolCall', 'id': identifier(), 'namespace': 'claude',
                'tool': name, 'arguments': call['input'], 'status': 'inProgress',
                'contentItems': None, 'success': None, 'durationMs': None}
        mcp_server = self.engine.tools.tools[name].mcp_server
        if mcp_server:
            exported = name.removeprefix(job_service.INTERNAL) if mcp_server == job_service.SERVER else name
            item = {'type':'mcpToolCall','id':item['id'],'server':mcp_server,'tool':exported,
                    'arguments':call['input'],'status':'inProgress','result':None,'error':None,
                    'appContext':None,'pluginId':None,'readOnlyHint':None,'durationMs':None}
        self.engine.open_tools.setdefault(turn_id, {})[item['id']] = item
        store.put_item(turn_id, item)
        await self.engine.emit(self.tid, 'item/started', {'threadId': self.tid, 'turnId': turn_id, 'item': item})
        started = time.monotonic()
        result = await self.engine.tools.execute(name, call['input'],
            ToolContext(self.tid, turn_id, call_id, self.engine.settings.workspace, child_id))
        stored = journal_result(name, {'content': result.text, 'mcpContent': result.mcp_content(), 'is_error': not result.success})
        if stored.get('browserImagesOmitted') and self.accepting and self.binding and self.binding[0] == turn_id:
            stored['browserReplayItemId'] = item['id']
        item.update(status='completed' if result.success else 'failed', success=result.success,
            contentItems=result.timeline_content(), durationMs=int((time.monotonic()-started)*1000))
        if mcp_server:
            item.pop('success', None)
            item.pop('contentItems', None)
            item['result'] = {'content':result.mcp_content(), 'structuredContent':None, '_meta':None}
            item['error'] = None if result.success else {'message':'Cutex tool returned an error'}
        with store.transaction():
            store.put_item(turn_id, item)
            store.db.execute("UPDATE tool_calls SET state='completed',result=? WHERE thread_id=? AND call_id=?", (dump(stored), self.tid, call_id))
        self.engine.open_tools[turn_id].pop(item['id'], None)
        await self.engine.emit(self.tid, 'item/completed', {'threadId': self.tid, 'turnId': turn_id, 'item': item})
        return {'content': result.mcp_content(), 'is_error': not result.success}

    def _replay_browser_image(self, turn_id: str, name: str, result: dict) -> dict:
        """Resolve only this active call's canonical item; never execute again.

        No persistent third image copy or long-lived in-memory image cache.
        Missing/expired/corrupt references fail explicitly instead of silently
        turning a successful screenshot into an image-free success.
        """
        unavailable = {'content': [{'type': 'text', 'text': 'Browser image replay is unavailable; tool was not re-executed.'}], 'is_error': True}
        if (name not in BROWSER_TOOLS or not self.accepting or not self.binding
                or self.binding[0] != turn_id or not isinstance(result.get('browserReplayItemId'), str)):
            return unavailable
        row = self.engine.store.db.execute('''SELECT i.payload FROM items i JOIN turns t ON t.id=i.turn_id
            WHERE i.id=? AND i.turn_id=? AND t.thread_id=? AND t.state='inProgress'
              AND length(CAST(i.payload AS BLOB))<=?''',
            (result['browserReplayItemId'], turn_id, self.tid, 8 * 1024 * 1024)).fetchone()
        if not row:
            return unavailable
        try:
            item = json.loads(row[0])
            if item.get('tool') != name:
                return unavailable
            if item.get('type') == 'mcpToolCall' and item.get('server') == 'cutex':
                blocks = item['result']['content']
            elif item.get('type') == 'dynamicToolCall' and item.get('namespace') == 'claude':
                blocks = []
                for block in item['contentItems']:
                    if block.get('type') == 'inputText':
                        blocks.append({'type': 'text', 'text': block['text']})
                    elif block.get('type') == 'inputImage':
                        mime, data = block['imageUrl'].removeprefix('data:').split(';base64,', 1)
                        blocks.append({'type': 'image', 'mimeType': mime, 'data': data})
                    else:
                        return unavailable
            else:
                return unavailable
            replay = ToolResult.from_mcp(blocks, not result['is_error'])
            return {'content': replay.mcp_content(), 'is_error': not replay.success}
        except (KeyError, TypeError, ValueError, AttributeError):
            return unavailable


class SubscriptionEngine(Engine):
    def __init__(self, settings, store: Store, driver, tools: ToolRegistry):
        store.bind_backend('subscription')
        super().__init__(settings, store, driver, tools)
        self.driver = driver
        self.open_tools: dict[str, dict[str, dict]] = {}
        self.queue_backoffs: dict[str, asyncio.Event] = {}
        self.tool_held_queues: set[str] = set()
        from .checkpoint_recovery import install
        install(store)
        self.checkpoints = {}
        self.retry_blocked: set[str] = set()
        self.queue_effects: set[str] = set()
        self.retry_turns: dict[str, str] = {}
        self.retry_waiting: set[str] = set()
        self.native_tool_inventory = {}
        self.offline_threads: set[str] = set()
        self.plan_state = PlanState(store)
        self.reset_launch_model = os.environ.get('CUTEX_CLAUDE_RESET_LAUNCH_MODEL') == '1'
        self.launch_models_applied: set[str] = set()
        self.model_observations = ModelObservations(store)
        # Auto-compaction per model (cutex's profile table and launch values; live_settings).
        self.compaction = Compaction()
        self.subagents = SubagentTranscripts(self)
        # Background subagent usage for turns still running (add_task_usage).
        self.pending_task_usage: dict[str, list[dict]] = {}
        store.db.execute('''CREATE TABLE IF NOT EXISTS sdk_sessions(
            thread_id TEXT PRIMARY KEY REFERENCES threads(id), session_id TEXT NOT NULL UNIQUE,
            attempted INTEGER NOT NULL DEFAULT 0, last_status TEXT NOT NULL DEFAULT 'allocated')''')
        store.db.execute('''CREATE TABLE IF NOT EXISTS thread_efforts(
            thread_id TEXT PRIMARY KEY REFERENCES threads(id), effort TEXT)''')
        store.db.execute('CREATE TABLE IF NOT EXISTS thread_launch_models(thread_id TEXT PRIMARY KEY REFERENCES threads(id), model TEXT NOT NULL)')
        # Claude Code fast mode per thread (a `fastMode` flag setting at connect).
        store.db.execute('CREATE TABLE IF NOT EXISTS thread_fast_mode(thread_id TEXT PRIMARY KEY REFERENCES threads(id), enabled INTEGER NOT NULL)')

    async def emit(self, tid: str, method: str, params: dict, *, durable: bool = True) -> None:
        turn_id = self.retry_turns.get(tid)
        # Sticky for the entire turn, including non-durable deltas and receipts.
        # A later native message cannot reset this evidence by reusing block indices.
        if turn_id and (method.startswith('item/') or method in {
                'claude/input/contextPersisted', 'thread/presentation/appended',
                'turn/plan/updated', 'turn/diff/updated'}):
            self.retry_blocked.add(turn_id)
        if turn_id and method.startswith('item/') and params.get('item', {}).get('type') not in {'userMessage', 'external_event', 'externalInput'}:
            self.queue_effects.add(turn_id)
        await super().emit(tid, method, params, durable=durable)

    def _loaded_settings_hooks(self, tid: str) -> bool:
        from .retry_settings import hooks_configured
        owner = getattr(self.driver, 'owners', {}).get(tid)
        bridge = getattr(owner, 'bridge', None)
        if getattr(bridge, 'settings_hooks_configured', False):
            return True
        config_dir = getattr(self.driver, 'config_dir', None)
        if config_dir is None and 'user' in self.settings.setting_sources:
            return True
        return hooks_configured(self.settings.workspace, Path(config_dir or self.settings.state_dir),
                                self.settings.setting_sources, self.flag_settings_dict(tid))

    def _check_retry_cancelled(self, tid: str, turn_id: str) -> None:
        owner = getattr(self.driver, 'owners', {}).get(tid)
        active = getattr(owner, 'active', None)
        if (self.closing or tid in self.offline_threads
                or turn_id in getattr(owner, 'cancelled_turns', ())
                or active is not None and active.turn_id == turn_id and active.interrupted):
            raise TurnInterrupted('Turn interrupted before retry submission.')

    async def add_task_usage(self, tid: str, turn_id: str, task_id: str, usage: dict, *, resume_id=None) -> None:
        """G9, best effort: a background subagent's model usage (its messages' usage,
        summed per API message) is added to its origin turn as a `modelRequests`
        entry of kind `background-task`. The thread's `total` then grows once, so
        cutex's usage ledger counts it under the session's profile. An origin turn
        still running takes it with its Result."""
        entry = {'kind': 'background-task', 'taskId': task_id[:256], 'outcome': 'received', 'usage': usage,
                 'billingScope': 'background-subagent-messages-estimate'}
        if resume_id is not None:
            entry['resumeId'] = resume_id
        row = self.store.db.execute('SELECT state FROM turns WHERE id=? AND thread_id=?', (turn_id, tid)).fetchone()
        if row is None:
            return
        if row[0] == 'inProgress':
            self._merge_task_usage(self.pending_task_usage.setdefault(turn_id, []), entry)
            return
        await self._append_turn_usage(tid, turn_id, [entry])

    async def _flush_task_usage(self, tid: str, turn_id: str) -> None:
        """A turn that ended without its Result keeps the background usage it was given."""
        pending = self.pending_task_usage.pop(turn_id, [])
        if pending:
            await self._append_turn_usage(tid, turn_id, pending)

    async def _append_turn_usage(self, tid: str, turn_id: str, entries: list[dict]) -> None:
        row = self.store.db.execute('SELECT usage FROM turns WHERE id=?', (turn_id,)).fetchone()
        record = json.loads(row[0]) if row and row[0] else {}
        calls = list(record.get('modelRequests') or [])
        for entry in entries:
            self._merge_task_usage(calls, entry)
        usage_totals.write_turn_usage(self.store, turn_id, {**record, 'modelRequests': calls})
        await self._emit_usage(tid, turn_id, calls, keep_last=True)

    @staticmethod
    def _merge_task_usage(calls: list[dict], entry: dict) -> None:
        # Each restarted phase reports cumulative per-message usage for one task.
        for old in calls:
            if (old.get('kind') == 'background-task' and old.get('taskId') == entry['taskId']
                    and old.get('resumeId') == entry.get('resumeId')):
                counts = old.get('usage') or {}
                old['usage'] = {**counts, **{k: max(v, counts.get(k, 0)) for k, v in entry['usage'].items()}}
                return
        calls.append(entry)

    def ensure_launch_thread(self, tid: str, model: str, cwd: str, instructions: str,
                             *, launch_selection: dict | None = None) -> bool:
        """Apply changed host launch defaults only while the native owner is offline.

        An unchanged launch descriptor preserves an interactive model override.
        Profile switches change the descriptor; they keep native identity and
        queued inputs, and never submit or replay an instruction.
        """
        row = self.store.db.execute('SELECT model FROM threads WHERE id=?', (tid,)).fetchone()
        with self.store.transaction():
            if row is None:
                created = self.store.ensure_thread(tid, model, cwd, instructions)
                if launch_selection is not None:
                    self._apply_launch_selection(tid, model, launch_selection['effort'])
                self.launch_models_applied.add(tid)
                return created
            original = self.store.db.execute('SELECT model FROM thread_launch_models WHERE thread_id=?', (tid,)).fetchone()
            launch_model = original[0] if original else row[0]
            self.store.ensure_thread(tid, launch_model, cwd, instructions)
            if launch_selection is not None or launch_model != model or (self.reset_launch_model and tid not in self.launch_models_applied):
                owner = getattr(self.driver, 'owners', {}).get(tid)
                if tid in self.workers or (owner is not None and (not owner.task.done() or owner.lease is not None)):
                    raise RpcError(-32009, 'Close the native runtime before changing its launch model')
                self.store.db.execute('UPDATE threads SET model=?,updated=? WHERE id=?', (model, time.time(), tid))
                self.store.db.execute('INSERT OR REPLACE INTO thread_launch_models VALUES(?,?)', (tid, model))
                if launch_selection is not None:
                    self._apply_launch_selection(tid, model, launch_selection['effort'])
        self.launch_models_applied.add(tid)
        return False

    def _apply_launch_selection(self, tid: str, model: str, effort: str | None) -> None:
        from .model_catalog import fast_mode_supported
        self.store.db.execute('INSERT OR REPLACE INTO thread_efforts VALUES(?,?)', (tid, effort))
        if self.thread_fast(tid) and not fast_mode_supported(model):
            self.store.db.execute('INSERT OR REPLACE INTO thread_fast_mode VALUES(?,?)', (tid, False))

    def save_model_effort(self, tid: str, model: str, effort, fast: bool | None = None) -> None:
        with self.store.transaction():
            self.store.db.execute('INSERT OR IGNORE INTO thread_launch_models SELECT id,model FROM threads WHERE id=?', (tid,))
            self.store.db.execute('UPDATE threads SET model=? WHERE id=?', (model, tid))
            self.store.db.execute('INSERT OR REPLACE INTO thread_efforts VALUES(?,?)', (tid, effort))
            if fast is not None:
                self.store.db.execute('INSERT OR REPLACE INTO thread_fast_mode VALUES(?,?)', (tid, int(fast)))

    def thread_fast(self, tid: str) -> bool:
        row = self.store.db.execute('SELECT enabled FROM thread_fast_mode WHERE thread_id=?', (tid,)).fetchone()
        return bool(row[0]) if row else False

    def flag_settings(self, tid: str) -> str | None:
        """`--settings` JSON for the SDK child: an API account's settings plus
        fast mode (Claude Code requires the flag-settings opt-in in SDK mode)
        plus cutex's persisted allow rules (``permissions.allow``) plus
        ``disableAllHooks`` while the profile's command execution is off."""
        settings = self.flag_settings_dict(tid)
        return json.dumps(settings) if settings else None

    def flag_settings_dict(self, tid: str, *, explicit_rules: bool = False) -> dict:
        settings = dict(self.driver.api_account.cli_settings()) if getattr(self.driver, 'api_account', None) else {}
        if self.thread_fast(tid):
            settings['fastMode'] = True
        if not self.settings.allow_exec:
            # Exec off: no settings hooks (project / user / local settings, skill and agent
            # frontmatter, plugins) and no statusLine run commands. Flag settings outrank those
            # sources. The adapter's SDK callback hooks (`hooks=`, registered by `initialize`)
            # still run: Claude Code (checked in 2.1.289) only drops configured hooks for it.
            settings['disableAllHooks'] = True
        return permission_rules.with_rules(settings, permission_rules.load(self.settings.state_dir), explicit=explicit_rules)

    def thread_effort(self, tid: str):
        row = self.store.db.execute('SELECT effort FROM thread_efforts WHERE thread_id=?', (tid,)).fetchone()
        return row[0] if row else self.settings.effort

    async def set_model_effort(self, tid: str, model: str, effort, fast: bool | None = None, *,
                               live: bool = False, defer_coupled: bool = False) -> str | None:
        """Apply or defer settings on live CLIs; older CLIs need an idle
        replacement for effort, fast mode, or a change in model compaction."""
        if fast is not None and fast == self.thread_fast(tid):
            fast = None
        owner = self.driver.owners.get(tid) if getattr(self.driver, 'persistent', False) else None
        if live and owner is not None and not owner.task.done():
            return await owner.set_model_effort(model, effort, fast, live=True, defer_coupled=defer_coupled)
        if effort == self.thread_effort(tid) and fast is None and not self.compaction.differs(self.store.thread(tid)['model'], model):
            await self.set_model(tid, model)
            return
        if owner is None or owner.task.done():
            if effort == self.thread_effort(tid) and model == self.store.thread(tid)['model']:
                # Fast mode alone, runtime offline: the next connect applies it.
                self.save_model_effort(tid, model, effort, fast)
                return
            raise RpcError(-32009, 'Start the Claude runtime before changing effort')
        if fast is None:
            await owner.set_model_effort(model, effort)
        else:
            await owner.set_model_effort(model, effort, fast)

    async def start_runtime(self, tid: str) -> dict:
        self.store.thread(tid)
        if not getattr(self.driver, 'persistent', False):
            raise RpcError(-32601, 'This driver does not implement persistent runtime lifecycle')
        status = await self.driver.start(self, tid)
        self.offline_threads.discard(tid)
        # Only a proved interrupted transport probe may resume prior work.
        # Normal Start remains connection-only.
        if tid in self.store.recovered_probes:
            self.__dict__.setdefault('_probe_runtime_started', set()).add(tid)
        return status

    async def restore_retained_probe(self, tid: str) -> None:
        turn_id = self.store.recovered_probes.get(tid)
        if (not turn_id or tid not in self.__dict__.get('_probe_runtime_started', set())
                or tid not in self.__dict__.get('_probe_gate_synced', set())):
            return
        owner = getattr(self.driver, 'owners', {}).get(tid)
        if owner is None or owner.active or owner.lease is None or self.tool_gate.closed(tid):
            return
        from .queue_recovery import restart_candidate, empty_history, empty_receipt, owner_stamp
        from .checkpoint_recovery import Checkpoint
        row = self.store.db.execute('SELECT value FROM meta WHERE key=?', ('claudeQueueRetry:' + turn_id,)).fetchone()
        expected = row[0] if row else None
        retry = json.loads(expected) if expected else {}
        old = retry.get('receipt') or {}
        stamp = owner_stamp(owner)
        def live():
            return (not self.closing and tid not in self.offline_threads and self.driver.owners.get(tid) is owner
                and owner.lease is not None and not owner.lease.file.closed and not owner.task.done()
                and owner.accepting and owner.active is None and turn_id not in owner.cancelled_turns
                and owner_stamp(owner) == stamp and owner.recovery_arrivals == owner.recovery_revision == 0
                and not Checkpoint(self, tid, turn_id, owner.session_id).live_effects(owner)
                and not self._loaded_settings_hooks(tid))
        safe = (restart_candidate(self.store, tid, turn_id, retry)
                and old.get('sessionId') == self.session(tid)['session_id'] and live())
        try:
            if safe and old.get('state') == 'terminal-empty':
                history = old['history']
                safe = await asyncio.to_thread(empty_history, owner, owner.session_id, old['errorUuid'], history['anchor']) == history
            # Stop/Resume/Close or a newly replayed explicit pause wins an I/O race.
            if (self.store.recovered_probes.get(tid) != turn_id or self.closing or tid in self.offline_threads
                    or self.tool_gate.closed(tid) or tid not in self.__dict__.get('_probe_gate_synced', set())):
                return
            safe = safe and live()
            if safe:
                renewed = empty_receipt(self, tid, turn_id, owner, terminal=old['state']=='terminal-empty', error_uuid=old.get('errorUuid'))
                renewed['history'] = old.get('history')
                with self.store.transaction():
                    current = self.store.db.execute('SELECT value FROM meta WHERE key=?', ('claudeQueueRetry:' + turn_id,)).fetchone()
                    queued = self.store.db.execute("SELECT 1 FROM inputs i JOIN turns t ON t.id=i.turn_id WHERE i.thread_id=? AND i.turn_id=? AND i.state='queued' AND t.state='inProgress'", (tid,turn_id)).fetchone()
                    safe = (live() and queued is not None and current is not None and current[0] == expected
                        and restart_candidate(self.store, tid, turn_id, retry))
                    if safe:
                        changed = self.store.db.execute('UPDATE meta SET value=? WHERE key=? AND value=?',
                            (json.dumps({**retry,'receipt':renewed}), 'claudeQueueRetry:' + turn_id, expected)).rowcount
                        safe = changed == 1
                        if safe:
                            self.store.db.execute('UPDATE threads SET halted=0 WHERE id=?', (tid,))
        except (OSError, ValueError, KeyError, TypeError):
            safe = False
        if self.store.recovered_probes.get(tid) != turn_id:
            return
        self.store.recovered_probes.pop(tid, None)
        if safe:
            self.wake(tid)
        else:
            await self.emit(tid, 'claude/queue/holdChanged', {'threadId':tid, 'turnId':turn_id, 'held':True, 'reason':'silentTransportGuard'})
            await self.emit(tid, 'error', {'threadId':tid, 'turnId':turn_id, 'willRetry':False, 'error':{
                'message':'The saved input needs inspection before Resume; its outcome is not proved empty.', 'codexErrorInfo':'other', 'additionalDetails':None}})

    async def runtime_control(self, tid: str, kind: str, **arguments):
        self.store.thread(tid)
        if not getattr(self.driver, 'persistent', False):
            raise RpcError(-32601, 'This driver does not implement native runtime controls')
        return await self.driver.control(self, tid, kind, **arguments)

    def runtime_status(self, tid: str) -> dict:
        self.store.thread(tid)
        result = self.driver.status(tid) if getattr(self.driver, 'persistent', False) else {'threadId': tid, 'state': 'notImplemented'}
        result['modelObservation'] = self.model_status(tid)
        return result

    def model_status(self, tid: str) -> dict:
        """Read stored evidence without starting a client or resolving an alias."""
        owner = self.driver.owners.get(tid) if getattr(self.driver, 'persistent', False) else None
        return self.model_observations.status(tid, owner, effort=self.thread_effort(tid))

    async def observe_model(self, tid: str, turn_id: str, message: Any) -> None:
        owner = self.driver.owners.get(tid) if getattr(self.driver, 'persistent', False) else None
        if (owner is None or owner.task.done() or owner.state != 'working' or
                not owner.active or owner.active.turn_id != turn_id or owner.active.interrupted or
                message_type(message) not in {'AssistantMessage', 'assistant'} or
                field(message, 'parent_tool_use_id') or field(message, 'agent_id') or
                field(message, 'error')):
            return
        sid = field(message, 'session_id')
        if sid is not None and sid != owner.session_id:
            return
        # SDK AssistantMessage has no required session_id. Its reader and active
        # Run bind it to the session; an explicit contradictory ID is rejected.
        if self.session(tid)['session_id'] != owner.session_id:
            return
        origin = field(message, 'origin')
        if origin is not None and (not isinstance(origin, dict) or origin.get('kind') != 'human'):
            return
        pending = owner.pending_model_effort
        requested = pending.prior_model if pending else self.store.thread(tid)['model']
        if self.model_observations.record(tid, turn_id, field(message, 'model'),
                requested_model=requested, connection_id=owner.connection_id,
                connection_generation=owner.native_connection_generation, selection_id=owner.model_selection_id):
            await self.emit(tid, 'claude/model/observed', self.model_status(tid))

    async def set_model(self, tid: str, model: str, *, live: bool = False) -> None:
        current = self.store.thread(tid)['model']
        if current == model:
            return
        owner = self.driver.owners.get(tid) if getattr(self.driver, 'persistent', False) else None
        if owner is None:
            raise RpcError(-32009, 'Start the Claude runtime before changing model')
        if live or self.compaction.differs(current, model):
            # Live: the model and its auto-compaction together. Otherwise a model whose auto-compaction
            # differs needs a new child (the environment is read at start).
            await owner.set_model_effort(model, self.thread_effort(tid), live=live)
            return
        await owner.set_model(model)

    async def _interrupt_before_close(self, tid: str) -> None:
        """Stop or restart while a turn runs: interrupt it first, as cutex does
        for a Codex runtime before stopping it, so the turn ends `interrupted`
        with its open tools closed. Only a confirmed interrupt claims that: if
        the native runtime does not drain it in time, Close ends the turn as
        before (failed, outcome uncertain)."""
        if tid not in self.driver.owners:
            return
        row = self.store.db.execute("SELECT id FROM turns WHERE thread_id=? AND reverted=0 AND state='inProgress'", (tid,)).fetchone()
        if not row:
            return
        limit = getattr(self.driver, 'interrupt_timeout', 15) + getattr(self.driver, 'control_timeout', 10) + 1
        try:
            async with asyncio.timeout(limit):
                await self.interrupt(tid, row[0])
        except (Exception, TimeoutError):
            pass  # Close below settles the turn either way.

    async def close_runtime(self, tid: str) -> dict:
        self.store.thread(tid)
        self.offline_threads.add(tid)
        self.tool_held_queues.discard(tid)
        if tid in self.queue_backoffs:
            self.queue_backoffs[tid].set()
        if not getattr(self.driver, 'persistent', False):
            raise RpcError(-32601, 'This driver does not implement persistent runtime lifecycle')
        await self._interrupt_before_close(tid)
        worker = self.workers.get(tid)
        # A worker not yet scheduled cannot own an SDK client. Cancelling that
        # waiter does not violate SDK task ownership.
        if worker and tid not in self.driver.owners:
            worker.cancel()
        status = await self.driver.close_runtime(tid)
        if worker:
            await asyncio.gather(worker, return_exceptions=True)
        # If Close raced the first scheduling of a worker, terminate the
        # local claimed turn too. Queued-but-unclaimed inputs remain queued.
        row = self.store.db.execute("SELECT id FROM turns WHERE thread_id=? AND reverted=0 AND state='inProgress'", (tid,)).fetchone()
        if row:
            await super().interrupt(tid, row[0])
        return status

    def wake(self, tid: str) -> None:
        from .queue_recovery import remaining
        if tid in self.queue_backoffs and remaining(self.store, tid) == 0:
            self.queue_backoffs[tid].set()
        if tid not in self.offline_threads:
            super().wake(tid)

    async def resume_after_tool_gate(self, tid: str) -> None:
        # Only rearm a worker that actually encountered the closed gate.
        # The temporary close/open on observer attach must not drain old inboxes.
        if not self.tool_gate.closed(tid) and tid in self.tool_held_queues:
            self.tool_held_queues.remove(tid)
            if self.store.pending(tid):
                self.wake(tid)
        await self.restore_retained_probe(tid)

    async def _worker(self, tid: str) -> None:
        try:
            while not self.closing and tid not in self.offline_threads:
                from .queue_recovery import remaining, wait_backoff
                delay = remaining(self.store, tid)
                if delay:
                    event = self.queue_backoffs[tid] = asyncio.Event()
                    try:
                        await wait_backoff(event, delay)
                    finally:
                        self.queue_backoffs.pop(tid, None)
                if self.closing or tid in self.offline_threads:
                    break
                if self.tool_gate.closed(tid):
                    if self.store.pending(tid):
                        self.tool_held_queues.add(tid)
                    break
                record = self.store.claim(tid)
                if record is None: break
                await self._run_turn(tid, record)
                if self.store.thread(tid)['halted'] or not self.store.pending(tid): break
        finally:
            if self.workers.get(tid) is asyncio.current_task():
                self.workers.pop(tid, None)

    async def interrupt(self, tid: str, turn_id: str) -> None:
        retained = self.store.db.execute("SELECT 1 FROM inputs WHERE thread_id=? AND turn_id=? AND state='queued' AND EXISTS(SELECT 1 FROM meta WHERE key=?)",
            (tid, turn_id, 'claudeQueueRetry:' + turn_id)).fetchone()
        if turn_id in self.retry_waiting or retained:
            # The native query already returned its explicit terminal result.
            # Interrupt the worker's cancellable backoff, not the idle CLI mailbox.
            return await super().interrupt(tid, turn_id)
        if not getattr(self.driver, 'persistent', False):
            return await super().interrupt(tid, turn_id)
        row = self.store.db.execute("SELECT id FROM turns WHERE thread_id=? AND reverted=0 AND state='inProgress'", (tid,)).fetchone()
        if not row or row[0] != turn_id:
            raise RpcError(-32009, 'turnId does not name the active turn')
        # The owner stops this turn: its unread steers are dropped now, not at the
        # terminal result. The client resends them (desktop interrupt & send), so
        # neither a PostToolUse before the abort lands nor a turn that completes
        # anyway (FIFO fallback) may deliver them a second time.
        with self.store.transaction():
            dropped = self.store.drop_unread_steers(tid)
        try:
            stopping = await self.driver.interrupt(tid, turn_id)
        except BaseException:
            with self.store.transaction():
                self.store.restore_steers(tid, dropped)
            raise
        if not stopping:
            return await super().interrupt(tid, turn_id)
        worker = self.workers.get(tid)
        if worker: await asyncio.shield(worker)

    async def close(self) -> None:
        if not getattr(self.driver, 'persistent', False):
            return await super().close()
        self.closing = True
        for event in self.queue_backoffs.values():
            event.set()
        await asyncio.gather(*(self._interrupt_before_close(tid) for tid in list(self.driver.owners)))
        # No raw owner cancellation: let official disconnect flush and reap.
        await self.driver.close()
        tasks = list(self.workers.values())
        await asyncio.gather(*tasks, return_exceptions=True)
        await self.tools.close()

    def session(self, tid: str) -> dict:
        self.store.thread(tid)
        row = self.store.db.execute('SELECT * FROM sdk_sessions WHERE thread_id=?', (tid,)).fetchone()
        if not row:
            sid = identifier()
            self.store.db.execute('INSERT INTO sdk_sessions(thread_id,session_id) VALUES(?,?)', (tid, sid))
            row = self.store.db.execute('SELECT * FROM sdk_sessions WHERE thread_id=?', (tid,)).fetchone()
        return dict(row)

    def inspect_session(self, tid: str) -> dict | None:
        row = self.store.db.execute('SELECT * FROM sdk_sessions WHERE thread_id=?', (tid,)).fetchone()
        return dict(row) if row else None

    async def _forwarded_message(self, tid, record, payload, note_payloads, prompt, message, leading, prefix):
        """Build one SDK user message while keeping each note beside its images."""
        mid = record['message_id']
        owner = payload['source']['kind'] == 'user'
        blocks = [{'type': 'text', 'text': text} for text in leading]

        async def add_external(event_id, event, *, passive):
            images = event.get('externalImages', [])
            try:
                attachments = await asyncio.to_thread(self.external_inputs.image_parts, tid, images, encode=True) if images else []
            except AttachmentUnavailable:
                self.external_inputs.attachment_failed(tid, event_id, passive=passive)
                if not passive:
                    raise
                await self.external_inputs.notify_change(tid, event_id)
                return
            frame = Store.project_input(event)[0]['text']
            content = content_blocks(frame, attachments)
            blocks.extend([{'type': 'text', 'text': content}] if isinstance(content, str) else content)

        order = payload.get('metadata', {}).get('automaticInputOrder', [])
        if order:
            by_id = dict(note_payloads)
            by_id[mid] = payload
            note_payloads = [(key, event) for key, event in note_payloads if key not in order]
            note_payloads.extend((key, by_id[key]) for key in order if key in by_id)
        elif not owner:
            note_payloads.append((mid, payload))
        for event_id, event in note_payloads:
            await add_external(event_id, event, passive=event_id != mid)
        if owner:
            for original in prefix:
                content = content_blocks(original['text'], original.get('attachments') or [])
                blocks.extend([{'type': 'text', 'text': content}] if isinstance(content, str) else content)
            content = content_blocks(prompt, payload.get('attachments') or [])
            blocks.extend([{'type': 'text', 'text': content}] if isinstance(content, str) else content)
            if not prompt:
                message['client_composed'] = True
        message['message']['content'] = blocks
        return message

    async def _run_turn(self, tid: str, record: dict) -> None:
        turn_id = record['turn_id']
        state, error = 'completed', None
        uncertain = False
        failure = None
        pending: dict[int, dict] = {}
        thinking = TurnReasoning(self.store, self.emit, tid, turn_id)
        last_item: dict | None = None
        session = self.session(tid)
        from .checkpoint_recovery import Checkpoint, attempts, reserve, candidate, CONTINUATION, delay as checkpoint_delay
        checkpoint = self.checkpoints[turn_id] = Checkpoint(self, tid, turn_id, session['session_id'])
        checkpoint.queue_retry = bool(record.get('queue_retry'))
        checkpoint.queue_receipt = record.get('retry_receipt')
        checkpoint.queue_authorized = bool(record.get('retry_authorized'))
        self.open_tools[turn_id] = {}
        got_result = False
        terminal_failure = None
        planning = self.permissions.planning(tid)
        usage_calls = list(json.loads(self.store.db.execute('SELECT usage FROM turns WHERE id=?', (turn_id,)).fetchone()[0]).get('modelRequests', [])) if record.get('queue_retry') else []
        usage_calls.append({'kind': 'sdk-turn', 'outcome': 'requested', 'usage': None})
        last_call: dict = {}

        async def begin_text(index: int) -> dict:
            old = pending.pop(index, None)
            if old is not None:
                await finish_text(old)
            item = {'type': 'agentMessage', 'id': identifier(), 'text': '', 'phase': 'commentary',
                    'memoryCitation': None, 'delivery': None, 'questions': None}
            pending[index] = item
            self.store.put_item(turn_id, item)
            await self.emit(tid, 'item/started', {'threadId': tid, 'turnId': turn_id, 'item': item})
            return item

        async def finish_text(item: dict) -> None:
            self.store.put_item(turn_id, item)
            await self.emit(tid, 'item/completed', {'threadId': tid, 'turnId': turn_id, 'item': item})

        async def on_message(message: Any) -> None:
            nonlocal got_result, last_item, terminal_failure, last_call
            typ = message_type(message)
            # A content block (even an empty thinking/tool block) is enough to
            # forbid replay. Error diagnostics themselves are not model output.
            if typ in {'AssistantMessage', 'assistant'} and not field(message, 'error') and field(message, 'content', []):
                self.retry_blocked.add(turn_id)
            if typ in {'StreamEvent', 'stream_event'} and field(message, 'event', {}).get('type') in {
                    'content_block_start', 'content_block_delta'}:
                self.retry_blocked.add(turn_id)
            if field(message, 'subtype') in {'hook_started', 'hook_response'}:
                self.retry_blocked.add(turn_id)
            sid = field(message, 'session_id')
            if typ in {'SystemMessage', 'system'}:
                data = field(message, 'data', {})
                sid = data.get('session_id', sid) if isinstance(data, dict) else sid
            if sid and sid != session['session_id']:
                raise ProviderError('Official SDK returned a different native session ID; refusing cross-session continuation.')
            if field(message, 'parent_tool_use_id'):
                return
            if typ in {'UserMessage', 'user', 'AssistantMessage', 'assistant'}:
                native_uuid = field(message, 'uuid')
                record_message = getattr(self.store, 'record_sdk_message', None)
                if isinstance(native_uuid, str) and native_uuid and record_message:
                    record_message(tid, turn_id, native_uuid,
                                   'user' if typ in {'UserMessage', 'user'} else 'assistant')
            if typ in {'SystemMessage', 'system'}:
                if field(message, 'subtype') == 'compact_boundary':
                    item = {'type': 'contextCompaction', 'id': identifier()}
                    self.store.put_item(turn_id, item)
                    await self.emit(tid, 'item/started', {'threadId': tid, 'turnId': turn_id, 'item': item})
                    await self.emit(tid, 'item/completed', {'threadId': tid, 'turnId': turn_id, 'item': item})
                return
            keepalive = getattr(self, 'cache_keepalive', None)
            if typ in {'StreamEvent', 'stream_event'}:
                event = field(message, 'event', {})
                main_request = isinstance(event, dict) and event.get('type') == 'message_start'
                if keepalive is not None and main_request:
                    # A main-loop model request starts (subagent frames returned above): it reads
                    # and refreshes the main prompt cache (cache_keepalive.py).
                    started = event.get('message') if isinstance(event.get('message'), dict) else {}
                    keepalive.observe_main_request(tid, started.get('id'), started.get('usage'))
                watch = getattr(self, 'five_hour_watch', None)
                if watch is not None and main_request:
                    # Independent of the keepalive: the 5-hour push follows every main request.
                    watch.note_main_request(tid)  # five_hour.py
                if planning:
                    return  # Publish complete blocks so plan markup never leaks into the transcript.
                kind, index = event.get('type'), event.get('index', 0)
                block_type = event.get('content_block', {}).get('type') if kind == 'content_block_start' else None
                delta_type = event.get('delta', {}).get('type') if kind == 'content_block_delta' else None
                if kind == 'message_start':
                    # A new native message may reuse every content-block index.
                    # Close any unconfirmed previous blocks before reusing them.
                    for item in list(pending.values()):
                        await finish_text(item)
                    pending.clear()
                    await thinking.message_start(field(event.get('message'), 'id'))
                elif block_type == 'text':
                    item = await begin_text(index)
                    initial = event['content_block'].get('text', '')
                    if isinstance(initial, str) and initial:
                        item['text'] = initial
                        await self.emit(tid, 'item/agentMessage/delta', {'threadId': tid, 'turnId': turn_id, 'itemId': item['id'], 'delta': initial}, durable=False)
                elif block_type in {'thinking', 'redacted_thinking'}:
                    await thinking.start(index, redacted=block_type == 'redacted_thinking')
                    await thinking.delta(index, event['content_block'].get('thinking', ''))
                elif delta_type == 'text_delta':
                    item = pending.get(index) or await begin_text(index)
                    chunk = event['delta']['text']
                    item['text'] += chunk
                    await self.emit(tid, 'item/agentMessage/delta', {'threadId': tid, 'turnId': turn_id, 'itemId': item['id'], 'delta': chunk}, durable=False)
                elif delta_type == 'thinking_delta':
                    await thinking.delta(index, event['delta'].get('thinking', ''))
                elif kind == 'content_block_stop':
                    await thinking.stop(index)
            elif typ in {'AssistantMessage', 'assistant'}:
                if field(message, 'error'):
                    terminal_failure = SdkResponseError(message, getattr(self.driver, 'api_account', None))
                    return
                if synthetic_placeholder(message):
                    return
                await self.observe_model(tid, turn_id, message)
                usage = field(message, 'usage')
                if keepalive is not None:
                    keepalive.observe_main_request(tid, field(message, 'message_id'), usage)
                if isinstance(usage, dict):
                    counts = usage_counts(usage)
                    if counts and counts != last_call:
                        # Context occupancy after each model request, while the
                        # turn runs (claude-r22): not only at its terminal result.
                        last_call = counts
                        await self._emit_usage(tid, turn_id, usage_calls, last=last_call)
                content = field(message, 'content', [])
                thinking_index = 0
                single_thought = sum(message_type(b) in {'ThinkingBlock', 'thinking'} for b in content) == 1
                for block in content:
                    if message_type(block) in {'ThinkingBlock', 'thinking'}:
                        thought = field(block, 'thinking', '')
                        await thinking.confirm(native_uuid, field(message, 'message_id'), thinking_index,
                                               thought if isinstance(thought, str) else '', single=single_thought)
                        thinking_index += 1
                    elif message_type(block) in {'TextBlock', 'text'}:
                        text = field(block, 'text', '')
                        if planning and '<proposed_plan>' in text and '</proposed_plan>' in text:
                            before, rest = text.split('<proposed_plan>', 1)
                            plan, after = rest.split('</proposed_plan>', 1)
                            for body, kind in [(before.strip(), 'agentMessage'), (plan.strip(), 'plan'), (after.strip(), 'agentMessage')]:
                                if not body:
                                    continue
                                item = {'type':kind, 'id':identifier(), 'text':body}
                                if kind == 'agentMessage':
                                    item.update(phase='commentary', memoryCitation=None, delivery=None, questions=None)
                                self.store.put_item(turn_id, item)
                                await self.emit(tid, 'item/started', {'threadId':tid,'turnId':turn_id,'item':item})
                                await self.emit(tid, 'item/completed', {'threadId':tid,'turnId':turn_id,'item':item})
                                last_item = item
                            continue
                        # Canonical text can differ from the streamed prefix.
                        # Match text blocks in their native arrival order, not
                        # by prose or absolute indices (the SDK drops redacted
                        # thinking blocks from its canonical content list).
                        matched = next(iter(pending), None)
                        item = pending.pop(matched) if matched is not None else await begin_text(-1)
                        if matched is None:
                            pending.pop(-1, None)
                        item['text'] = text
                        last_item = item
                        self.store.put_item(turn_id, item)
                        await self.emit(tid, 'item/completed', {'threadId': tid, 'turnId': turn_id, 'item': item})

            elif typ in {'ResultMessage', 'result'}:
                if got_result:
                    raise ProviderError('Unexpected second terminal result for one queued input')
                got_result = True
                if sid != session['session_id']:
                    raise ProviderError('Terminal result omitted the expected native session ID')
                counts = usage_counts(field(message, 'usage') or {})
                if counts.get('output_tokens', 0) or (field(message, 'num_turns') or 0) > 1:
                    self.retry_blocked.add(turn_id)
                    self.queue_effects.add(turn_id)
                usage_calls[-1].update(outcome='received', usage=counts,
                    sdkNumTurns=field(message, 'num_turns'), billingScope='sdk-main-loop-reported-not-an-invoice')
                # Background subagents of this turn that already ended (add_task_usage).
                usage_calls[0:0] = self.pending_task_usage.pop(turn_id, [])
                self._usage(turn_id, usage_calls)
                await self._emit_usage(tid, turn_id, usage_calls, last=last_call or None,
                                       window=context_window(field(message, 'model_usage')))
                terminal = field(message, 'terminal_reason')
                if field(message, 'is_error') or field(message, 'subtype') != 'success' or terminal not in (None, 'completed'):
                    subtype = field(message, 'subtype')
                    def safe_reason(value):
                        return value if isinstance(value, str) and len(value) <= 80 and value.replace('_', '').isalnum() and value.isascii() else 'unknown'
                    reason = f"subtype={safe_reason(subtype)}, terminal={safe_reason(terminal)}"
                    errors = field(message, 'errors') or []
                    if AutoModeUnchecked.reported(errors):
                        terminal_failure = AutoModeUnchecked()
                    elif history_signature_rejected(errors):
                        terminal_failure = terminal_failure or HISTORY_SIGNATURE_REJECTION
                    else:
                        terminal_failure = terminal_failure or f'Official runtime ended unsuccessfully ({reason}). You may submit a new instruction; the failed input is not automatically retried.'
                    return
                if last_item and last_item['type'] == 'agentMessage' and last_item.get('phase') != 'final_answer':
                    # Only the terminal result tells which text was the last one: it completed as
                    # commentary; live subscribers (desktop, delegation answers, activity) get the
                    # same item again as the final answer, like a reload of the saved snapshot.
                    last_item['phase'] = 'final_answer'
                    self.store.put_item(turn_id, last_item)
                    await self.emit(tid, 'item/completed', {'threadId': tid, 'turnId': turn_id, 'item': last_item})
                await self.busy_delivery.acknowledge(tid, turn_id)
                # Passive notes used to inherit a broad turn-wide ACK. Keep
                # their successful-terminal proof explicit now that each ACK
                # confirms only the named input, including early hook receipts.
                for note in self.store.db.execute("""SELECT message_id,payload FROM notes WHERE thread_id=? AND turn_id=? AND state='injected'
                    AND NOT EXISTS(SELECT 1 FROM external_inputs e WHERE e.thread_id=notes.thread_id
                        AND e.message_id=notes.message_id AND e.receipt IS NOT NULL)""", (tid, turn_id)).fetchall():
                    await self.emit(tid, 'claude/input/contextPersisted', {
                        'threadId': tid, 'turnId': turn_id, 'messageId': note['message_id'],
                        'clientId': json.loads(note['payload']).get('clientId')})
                await self.emit(tid, 'claude/input/contextPersisted', {
                    'threadId': tid, 'turnId': turn_id, 'messageId': record['message_id'],
                    'clientId': json.loads(record['payload']).get('clientId')})

        try:
            if not record.get('queue_retry'):
                await self.emit(tid, 'turn/started', {'threadId': tid, 'turn': self.store.turn(turn_id, include_items=False)})
            await self.emit(tid, 'thread/status/changed', {'threadId': tid, 'status': {'type': 'active', 'activeFlags': []}})
            if not record.get('queue_retry'):
                await self.emit_input_presentation(tid, record["message_id"])
            payload = json.loads(record['payload'])
            compact = payload.get('eventType') == COMPACT_EVENT
            quota_notes = self.busy_delivery.continue_quota_notes(tid, turn_id) if payload['source']['kind'] == 'user' and not compact else []
            for item in ([] if record.get('queue_retry') else self.store.items(turn_id)):
                await self.emit(tid, 'item/started', {'threadId': tid, 'turnId': turn_id, 'item': item})
                await self.emit(tid, 'item/completed', {'threadId': tid, 'turnId': turn_id, 'item': item})
            self._usage(turn_id, usage_calls)
            prompt = '/compact' if compact else (record.get('prompt') or Store.project_input(payload)[0]['text'])
            plan_instruction = ('[Frontend Plan mode: use read-only tools and AskUserQuestion as needed. '
                                'This frontend displays and stores your final plan; no plan-file writing or ExitPlanMode tool is available. '
                                'Return the final plan inside <proposed_plan>...</proposed_plan> and end the turn. '
                                'The user will approve through the frontend before implementation.]') if planning and not compact else None
            if plan_instruction:
                prompt = plan_instruction + '\n\n' + prompt
            # Other agents' and services' text is data: never expand its @paths or
            # run its slash commands. The user's own text keeps @path mentions, but
            # a leading "/" is literal; only thread/compact/start runs /compact.
            verbatim = payload['source']['kind'] != 'user' or (not compact and prompt.lstrip().startswith('/'))
            # Notes read in at an owner turn's start (Store.claim) go first, each its own
            # text block: Claude Code expands @path mentions only in the last text block
            # (the owner's text), never in these. An agent's turn has them in its prompt.
            note_payloads = [] if compact else self.store.turn_note_payloads(turn_id)
            has_forwarded_images = payload.get('externalImages') or any(note.get('externalImages') for _, note in note_payloads)
            notes = []
            if payload['source']['kind'] == 'user' and not compact and not has_forwarded_images:
                notes = [*quota_notes, *self.store.turn_note_frames(turn_id)]
            # A Side chat's first message follows its instructions and boundary (cute-codex /side).
            side = getattr(self, 'side_chats', None)
            side_boundary = side is not None and not compact and side.boundary_pending(tid)
            if side_boundary:
                notes = [*SIDE_BOUNDARY_BLOCKS, *notes]
            prefix = payload.get('metadata', {}).get('ownerInputs', [])
            message = sdk_user_message(prompt, payload.get('attachments') or [], verbatim=verbatim,
                                       preceding=[] if prefix and not compact else notes)
            if not record.get('retry_continuation') and has_forwarded_images:
                leading = [*(SIDE_BOUNDARY_BLOCKS if side_boundary else ()), *quota_notes]
                if plan_instruction and payload['source']['kind'] != 'user':
                    leading.append(plan_instruction)
                message = await self._forwarded_message(tid, record, payload, note_payloads, prompt, message, leading, prefix)
            elif prefix and not compact:
                # All blocks are owner user input, in source order. Preserve
                # images/parts rather than converting earlier inputs to notes.
                blocks = [{'type': 'text', 'text': note} for note in notes]
                for original in prefix:
                    content = sdk_user_message(original['text'], original.get('attachments') or [], verbatim=True)['message']['content']
                    blocks.extend([{'type': 'text', 'text': content}] if isinstance(content, str) else content)
                content = message['message']['content']
                message['message']['content'] = blocks + ([{'type': 'text', 'text': content}] if isinstance(content, str) else content)
                if not prompt:
                    # An image-only carrier has no typed text: the preceding
                    # owner's /paths and @mentions must stay literal input.
                    message['client_composed'] = True
            if record.get('retry_continuation'):
                from .transient_retry import RETRY_CONTINUATION
                prompt = RETRY_CONTINUATION
                message = sdk_user_message(prompt, [], verbatim=True)
            # Initial input presentation is not model output or a context receipt.
            # Start the sticky observation barrier before submitting to the CLI.
            self.retry_turns[tid] = turn_id
            if self._loaded_settings_hooks(tid):
                self.retry_blocked.add(turn_id)
            # A durably retained, proved empty transport probe has a separate
            # backoff policy. It spends no bounded checkpoint/effect-recovery
            # reservation; SDK admission still checks Stop, arrivals and effects.
            delays, attempt, transient_attempt = refresh_retry_delays(), 0, 0
            while True:
                self._check_retry_cancelled(tid, turn_id)
                await self.driver.run(engine=self, tid=tid, turn_id=turn_id,
                    session_id=session['session_id'], resume=bool(session['attempted']),
                    prompt=prompt, message=message, on_message=on_message)
                checkpoint.queue_retry = False  # Later effect-bearing continuations use their own checkpoint.
                self._check_retry_cancelled(tid, turn_id)
                silent = last_item is None and not pending and not thinking.live and not self.open_tools.get(turn_id)
                owner = getattr(self.driver, 'owners', {}).get(tid)
                if (got_result and candidate(terminal_failure) and not getattr(self.driver, 'api_account', None)
                        and attempts(self.store, turn_id) < 2 and not self._loaded_settings_hooks(tid)
                        and await checkpoint.verified(owner)):
                    ordinal = reserve(self.store, turn_id, 'checkpoint-connection', {
                        'sessionId': session['session_id'], 'errorUuid': checkpoint.error_uuid,
                        'toolResultUuids': sorted({v[0] for v in checkpoint.results.values()})})
                    if ordinal is None:
                        break
                    self.retry_waiting.add(turn_id)
                    try:
                        self._check_retry_cancelled(tid, turn_id)
                        await asyncio.sleep(checkpoint_delay(ordinal))
                        self._check_retry_cancelled(tid, turn_id)
                    finally:
                        self.retry_waiting.discard(turn_id)
                    if self._loaded_settings_hooks(tid) or not await checkpoint.verified(owner):
                        break
                    checkpoint.pending_note = ordinal
                    # Earlier commentary and file diffs stay visible, but an
                    # empty success must not promote an earlier reply to final.
                    last_item = None
                    prompt = CONTINUATION
                    message = sdk_user_message(prompt, [], verbatim=True)
                    terminal_failure, got_result = None, False
                    usage_calls.append({'kind': 'sdk-turn', 'outcome': 'requested', 'usage': None,
                                        'retry': ordinal, 'retryReason': 'checkpoint-connection'})
                    self._usage(turn_id, usage_calls)
                    continue
                from .transient_retry import RETRY_CONTINUATION, retry_delay
                delay = retry_delay(terminal_failure, transient_attempt) if (
                    not getattr(self.driver, 'api_account', None) and got_result and silent
                    and attempts(self.store, turn_id) < 2
                    and turn_id not in self.retry_blocked
                    and not self._loaded_settings_hooks(tid)
                    and not self.store.db.execute('SELECT 1 FROM tool_calls WHERE turn_id=? LIMIT 1', (turn_id,)).fetchone()
                ) else None
                from .queue_recovery import transport_failure
                if (got_result and silent and transport_failure(terminal_failure) and not checkpoint.calls
                        and not checkpoint.unsafe and not self._loaded_settings_hooks(tid)):
                    delay = None  # The durable input queue owns effect-free outage retries.
                if delay is not None:
                    reserve(self.store, turn_id, 'silent-transient')
                    transient_attempt += 1
                    self.retry_waiting.add(turn_id)
                    try:
                        await self.emit(tid, 'error', {'threadId': tid, 'turnId': turn_id, 'willRetry': True, 'error': {
                            'message': f'Claude connection/request failed before any output or tool activity; '
                                       f'retrying in {delay:.1f} s ({transient_attempt}/2).',
                            'codexErrorInfo': terminal_failure.codex_error_info,
                            'additionalDetails': terminal_failure.additional_details}}, durable=False)
                        self._check_retry_cancelled(tid, turn_id)
                        await asyncio.sleep(delay)
                        self._check_retry_cancelled(tid, turn_id)
                    finally:
                        self.retry_waiting.discard(turn_id)
                    # Receipt/output callbacks during the wait still veto another query.
                    if turn_id in self.retry_blocked or self._loaded_settings_hooks(tid):
                        break
                    # The CLI saved the failed user message in native history.
                    # Resending it duplicates text, notes, side blocks and images.
                    prompt = RETRY_CONTINUATION
                    message = sdk_user_message(prompt, [], verbatim=True)
                    terminal_failure, got_result = None, False
                    usage_calls.append({'kind': 'sdk-turn', 'outcome': 'requested', 'usage': None,
                                        'retry': transient_attempt, 'retryReason': 'silent-transient'})
                    self._usage(turn_id, usage_calls)
                    continue
                if not (isinstance(terminal_failure, SdkResponseError) and terminal_failure.transient_refresh
                        and got_result and silent and turn_id not in self.retry_blocked
                        and attempts(self.store, turn_id) < 2
                        and not self._loaded_settings_hooks(tid) and attempt < len(delays)):
                    break
                # The OAuth refresh lock was held (another Claude Code process on this
                # login was refreshing an expired token). Claude produced nothing, so
                # a fixed continuation is sent once the lock is free. The native
                # transcript already keeps the failed copy of the original input.
                delay = delays[attempt]
                reserve(self.store, turn_id, 'refresh-lock')
                attempt += 1
                self.retry_waiting.add(turn_id)
                try:
                    self._check_retry_cancelled(tid, turn_id)
                    await self.emit(tid, 'error', {'threadId': tid, 'turnId': turn_id, 'willRetry': True, 'error': {
                    'message': f'Claude is waiting for its login token refresh (another Claude Code process holds it); '
                               f'retrying in {delay:g} s ({attempt}/{len(delays)}).',
                        'codexErrorInfo': 'other', 'additionalDetails': None}}, durable=False)
                    self._check_retry_cancelled(tid, turn_id)
                    await asyncio.sleep(delay)
                    self._check_retry_cancelled(tid, turn_id)
                finally:
                    self.retry_waiting.discard(turn_id)
                if turn_id in self.retry_blocked or self._loaded_settings_hooks(tid):
                    break
                prompt = RETRY_CONTINUATION
                message = sdk_user_message(prompt, [], verbatim=True)
                terminal_failure, got_result = None, False
                usage_calls.append({'kind': 'sdk-turn', 'outcome': 'requested', 'usage': None, 'retry': attempt})
                self._usage(turn_id, usage_calls)
            if attempt and isinstance(terminal_failure, SdkResponseError) and terminal_failure.transient_refresh:
                terminal_failure.args = (
                    f'Official Claude could not refresh its login token: another Claude Code process using this account '
                    f'kept the refresh lock. A continuation was sent {attempt} time(s) without success; send a new instruction '
                    f'later or check the login (cutex human claude account status).',)
            if transient_attempt and isinstance(terminal_failure, SdkResponseError):
                terminal_failure.args = (f'{terminal_failure} Silent transient retries used: {transient_attempt}/2.',)
            if terminal_failure:
                raise terminal_failure if isinstance(terminal_failure, ProviderError) else ProviderError(terminal_failure)
            if not got_result:
                raise ProviderError('Official SDK stream ended without a terminal result; outcome uncertain, no replay.')
        except (asyncio.CancelledError, TurnInterrupted):
            state = 'interrupted'
        except Exception as exc:
            state = 'failed'
            failure = exc
            uncertain = isinstance(exc, OutcomeUncertain)
            account = getattr(self.driver, 'api_account', None)
            fallback = (f'{api_error_subject(account)} turn failed ({type(exc).__name__}). Check the API account configuration.'
                        if account else f'Subscription turn failed ({type(exc).__name__}). Inspect official login/seat access; no API fallback.')
            msg = str(exc) if isinstance(exc, (RpcError, ProviderError)) else fallback
            classified = isinstance(exc, (SdkResponseError, AutoModeUnchecked))
            error = {'message': msg, 'codexErrorInfo': exc.codex_error_info if classified else ({'httpConnectionFailed': {'httpStatusCode': None}} if getattr(exc, 'transport_failure', False) else 'other'),
                     'additionalDetails': exc.additional_details if classified else
                     ('attachmentUnavailable' if isinstance(exc, AttachmentUnavailable) else None)}
        finally:
            from .queue_recovery import plan, held_plan, QueueRetryHeld, owner_stamp
            in_flight = bool(self.open_tools.get(turn_id)) or self.store.db.execute(
                "SELECT 1 FROM tool_calls WHERE turn_id=? AND state IN ('started','uncertain') LIMIT 1", (turn_id,)).fetchone() is not None
            recovery = plan(self.store, tid, failure, tool_in_flight=in_flight or checkpoint.inflight_effects
                            or getattr(failure, 'tool_effects_uncertain', False)) if failure else None
            owner = getattr(self.driver, 'owners', {}).get(tid)
            empty = (last_item is None and not pending and not thinking.live and not checkpoint.fresh_content
                and not checkpoint.calls and not checkpoint.hooks and not checkpoint.inflight_effects
                and not checkpoint.unsafe and turn_id not in self.queue_effects and not locals().get('compact', False)
                and not in_flight and not getattr(failure, 'tool_effects_uncertain', False)
                and not self._loaded_settings_hooks(tid)
                and not self.store.db.execute('SELECT 1 FROM tool_calls WHERE turn_id=? LIMIT 1', (turn_id,)).fetchone()
                and (owner is None or not checkpoint.live_effects(owner)
                    and owner.recovery_arrivals == owner.recovery_revision
                    and (not got_result or getattr(checkpoint, 'empty_terminal_stamp', None) == owner_stamp(owner))))
            defer_input = bool(recovery and empty and (got_result and isinstance(failure, SdkResponseError) or getattr(failure, 'before_submission', False)))
            if defer_input:
                recovery = plan(self.store, tid, failure, tool_in_flight=False, empty=True)
            if recovery and not defer_input:
                progressed = bool(last_item or pending or thinking.live or checkpoint.fresh_content or checkpoint.calls
                    or turn_id in self.queue_effects or self.store.db.execute(
                        'SELECT 1 FROM tool_calls WHERE turn_id=? LIMIT 1', (turn_id,)).fetchone())
                recovery = recovery if progressed else None
            if isinstance(failure, QueueRetryHeld) and record.get('queue_retry') and not in_flight and not self.store.db.execute('SELECT 1 FROM tool_calls WHERE turn_id=? LIMIT 1', (turn_id,)).fetchone():
                recovery, defer_input = held_plan(self.store, tid), True
            if recovery and error:
                error['message'] += (' Queue held because repeated consumed failures or uncertain runtime activity require review; use Resume to continue untouched queued work.'
                    if recovery['held'] else ' Connection interrupted; retrying the same retained input after backoff.' if defer_input else ' Untouched queued work continues after backoff; this failed input is not replayed.')
            self.retry_turns.pop(tid, None)
            self.retry_waiting.discard(turn_id)
            self.retry_blocked.discard(turn_id)
            self.queue_effects.discard(turn_id)
            self.checkpoints.pop(turn_id, None)
            self.store.db.execute("UPDATE sdk_recovery_attempts SET state=? WHERE turn_id=? AND state IN ('reserved','submitted')",
                                  (state, turn_id))
            for item in list(pending.values()):
                self.store.put_item(turn_id, item)
                await self.emit(tid, 'item/completed', {'threadId': tid, 'turnId': turn_id, 'item': item})
            await thinking.close_open()
            for item in self.open_tools.pop(turn_id, {}).values():
                interrupted_item(item, 'Execution interrupted; inspect the execution outcome and any side effects.')
                self.store.put_item(turn_id, item)
                await self.emit(tid, 'item/completed', {'threadId': tid, 'turnId': turn_id, 'item': item})
            self.store.db.execute('UPDATE sdk_sessions SET last_status=? WHERE thread_id=?', ('queued' if defer_input else state, tid))
            if defer_input:
                from .queue_recovery import empty_receipt, empty_history, owner_stamp
                try:
                    receipt = empty_receipt(self, tid, turn_id, owner, terminal=bool(got_result), error_uuid=checkpoint.error_uuid)
                    previous = record.get('retry_receipt') or {}
                    if not got_result and record.get('retry_continuation') and previous.get('state') == 'terminal-empty':
                        receipt = dict(previous)  # Saved native context survives a probe that never submitted.
                    if got_result and owner is not None:
                        receipt['history'] = await asyncio.to_thread(empty_history, owner, session['session_id'], checkpoint.error_uuid, (previous.get('history') or {}).get('anchor'))
                        if owner_stamp(owner) != getattr(checkpoint, 'empty_terminal_stamp', None):
                            recovery = held_plan(self.store, tid)
                except OSError:
                    receipt, recovery = None, held_plan(self.store, tid)
                self.store.defer_silent_input(tid, turn_id, recovery, continuation=bool(record.get('retry_continuation') or got_result), error=error, receipt=receipt, dispatch='terminal-empty' if got_result else 'not-submitted')
            else:
                self.store.finish(tid, turn_id, state, error, queue_recovery=recovery)
                if getattr(owner, 'pending_model_effort', None):
                    await owner.model_effort_after_completion(turn_id)
            await self._flush_task_usage(tid, turn_id)
            if uncertain and not defer_input:
                self.store.db.execute("UPDATE inputs SET state='uncertain' WHERE turn_id=?", (turn_id,))
            if defer_input and recovery['held']:
                await self.emit(tid, 'claude/queue/holdChanged', {'threadId': tid, 'turnId': turn_id,
                    'held': True, 'reason': 'silentTransportGuard'})
            if defer_input:
                from .queue_recovery import remaining
                retry_seconds = int(remaining(self.store, tid))
                await self.emit(tid, 'error', {'threadId': tid, 'turnId': turn_id, 'willRetry': not recovery['held'],
                    'nextRetryAt': int(recovery['notBefore'] * 1000), 'retryableInput': not recovery['held'], 'error': {
                    'message': 'Connection unavailable; the original input remains queued. ' + (
                        'Ask the Director or owner to Resume after the connection recovers.' if recovery['held'] else
                        f'Connection interrupted; waiting for network; retrying in {retry_seconds // 60:02d}:{retry_seconds % 60:02d} without consuming the next input.'),
                    'codexErrorInfo': error['codexErrorInfo'] if error else 'other', 'additionalDetails': None}})
            else:
                await self.emit(tid, 'turn/completed', {'threadId': tid, 'turn': self.store.turn(turn_id)})
            await self.emit(tid, 'thread/status/changed', {'threadId': tid, 'status': {'type': 'idle'}})
            await self.emit(tid, 'claude/input/statusChanged', self.store.input_status(tid, record['message_id']))

        # Observational reads must not delay terminal events or change the saved
        # outcome. Keep this serialized with the worker rather than introducing
        # an untracked background read overlapping its next query.
        try:
            await self.metrics.refresh_context(tid, expected_turn_id=turn_id)
        except Exception:
            pass


def usage_counts(usage: dict) -> dict:
    counts = {k: max(0, v) for k, v in usage.items()
              if k in {'input_tokens', 'output_tokens', 'cache_creation_input_tokens', 'cache_read_input_tokens'} and type(v) is int}
    # Preserve actual cache policy evidence without adding these breakdowns to
    # token totals a second time. Unknown/zero creation never implies a TTL.
    creation = usage.get('cache_creation')
    if isinstance(creation, dict):
        for ttl in ('5m', '1h'):
            value = creation.get(f'ephemeral_{ttl}_input_tokens')
            if type(value) is int and value >= 0:
                counts[f'cache_creation_ephemeral_{ttl}_input_tokens'] = value
    return counts


def context_window(model_usage) -> int | None:
    """Largest context window the CLI reported for the models used in this turn."""
    if not isinstance(model_usage, dict):
        return None
    windows = [v.get('contextWindow') for v in model_usage.values() if isinstance(v, dict)]
    windows = [w for w in windows if type(w) is int and w > 0]
    return max(windows) if windows else None
