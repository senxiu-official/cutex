from dataclasses import replace

import pytest

from test_persistent import ph
from test_questions_plan import begin
from cute_claude.config import PA_ROLE_PROMPT
from cute_claude.tools import ToolResult


async def test_personal_assistant_receives_only_its_coordination_surface(ph):
    ph.engine.settings = replace(ph.settings, personal_assistant=True)
    _, _, bridge = await begin(ph)
    options = ph.sdk.clients[0].options
    assert options.tools == []
    assert 'SendMessage' in options.disallowed_tools
    assert options.agents == {}
    assert options.strict_mcp_config
    assert options.setting_sources == []
    assert set(options.mcp_servers) == {"cutex"}
    for name in ["Read", "Bash", "Write", "Agent", "mcp__cutex__agent_delegate",
                 "mcp__cutex__director_request_respond", "mcp__other__pa_self",
                 "mcp__cutex__pa_unknown"]:
        decision = await bridge.pre_tool(
            {"session_id": bridge.sid, "tool_name": name, "tool_input": {}}, "test-call", {})
        assert decision["hookSpecificOutput"]["permissionDecision"] == "deny", name


def test_personal_assistant_configuration_refuses_other_tool_sources(ph):
    for expanded in ({"allow_exec": True}, {"allow_write": True},
                     {"setting_sources": ("user",)}, {"claude_ai_connectors": True}):
        settings = replace(ph.settings, personal_assistant=True, **expanded)
        with pytest.raises(ValueError, match="scoped cutex tool surface"):
            settings.validate()


async def test_agent_role_keeps_normal_sdk_tools_and_exact_prompt(ph):
    ph.engine.settings = replace(ph.settings, personal_assistant_agent=True, allow_exec=True, allow_write=True)
    ph.engine.settings.validate()
    _, _, bridge = await begin(ph)
    options = ph.sdk.clients[0].options
    assert options.tools == {'type': 'preset', 'preset': 'claude_code'}
    assert 'SendMessage' in options.disallowed_tools
    assert 'SendMessage' not in ph.engine.settings.preset_append('')
    assert PA_ROLE_PROMPT in ph.engine.settings.preset_append('', 'auto')
    assert ph.engine.settings.preset_append(PA_ROLE_PROMPT, 'auto').count(PA_ROLE_PROMPT) == 1
    previous = PA_ROLE_PROMPT.replace('shared groups, provider accounts,', 'shared groups, profiles,')
    compatible = ph.engine.settings.preset_append(previous, 'auto')
    assert compatible.count('[personal_assistant_role]') == 1
    assert previous in compatible
    legacy = '# Personal Assistant\n\n你的职责是协调项目、跟进进展和提醒主人。'
    assert PA_ROLE_PROMPT not in ph.engine.settings.preset_append(legacy, 'auto')
    assert options.agents != {}
    # The legacy flag is independent and keeps its existing default.
    assert not ph.engine.settings.personal_assistant
    result = await bridge.pre_tool({'session_id': bridge.sid, 'tool_name': 'Read',
                                   'tool_input': {'file_path': str(ph.settings.workspace / 'hello.txt')}}, 'read-agent', {})
    assert result.get('hookSpecificOutput', {}).get('permissionDecision') != 'deny'


async def test_agent_file_check_uses_authenticated_host_tool_after_identity_validation(ph, monkeypatch):
    ph.engine.settings = replace(ph.settings, personal_assistant_agent=True, allow_write=True, allow_exec=True)
    _, _, bridge = await begin(ph)
    calls = []
    denial = {'hookSpecificOutput': {'hookEventName': 'PreToolUse', 'permissionDecision': 'deny',
                                   'permissionDecisionReason': 'Owner approval pending'}}
    async def execute(name, arguments, context):
        calls.append((name, arguments, context))
        import json
        return ToolResult(json.dumps({'ok': True, 'result': denial}))
    monkeypatch.setattr(ph.engine.tools, 'execute', execute)
    data = {'session_id': bridge.sid, 'tool_name': 'Write', 'tool_input': {'file_path': '/other/project/x', 'content': 'x'}}
    assert await bridge.pre_tool({**data, 'session_id': 'foreign'}, 'wrong', {}) != {}
    assert not calls
    assert await bridge.pre_tool(data, 'write-agent', {}) == denial
    assert calls[0][0] == 'pa_file_write_check'
    assert calls[0][1]['payload']['_cutexExplicitWrite']['paths'] == ['/other/project/x']
    assert len(calls[0][1]['payload']['_cutexExplicitWrite']['sha256']) == 64
    assert calls[0][2].native_subagent_id is None


def test_agent_and_legacy_flags_cannot_be_combined(ph):
    with pytest.raises(ValueError, match='distinct'):
        replace(ph.settings, personal_assistant=True, personal_assistant_agent=True).validate()


async def test_agent_file_check_rejects_invalid_or_failed_host_decisions(ph, monkeypatch):
    import json
    ph.engine.settings = replace(ph.settings, personal_assistant_agent=True, allow_write=True)
    _, _, bridge = await begin(ph)
    for index, reply in enumerate([{'ok': False}, {'ok': True, 'result': {'unexpected': True}}, [], 'invalid']):
        async def execute(*args):
            return ToolResult(json.dumps(reply))
        monkeypatch.setattr(ph.engine.tools, 'execute', execute)
        result = await bridge.pre_tool({'session_id': bridge.sid, 'tool_name': 'Write',
                                       'tool_input': {'file_path': str(ph.settings.workspace.parent / 'foreign-note.md'), 'content': 'x'}}, f'failed-{index}', {})
        assert result['hookSpecificOutput']['permissionDecision'] == 'deny'


async def test_notebook_edit_is_checked_and_large_own_edit_bypasses_coordination_limits(ph, monkeypatch):
    import json
    ph.engine.settings = replace(ph.settings, personal_assistant_agent=True, allow_write=True)
    _, _, bridge = await begin(ph)
    calls = []
    async def execute(name, arguments, context):
        calls.append((name, arguments))
        return ToolResult(json.dumps({'hookSpecificOutput': {'hookEventName': 'PreToolUse', 'permissionDecision': 'deny'}}))
    monkeypatch.setattr(ph.engine.tools, 'execute', execute)
    path = str(ph.settings.workspace.parent / 'foreign.ipynb')
    decision = await bridge.pre_tool({'session_id': bridge.sid, 'tool_name': 'NotebookEdit', 'tool_input': {'notebook_path': path, 'new_source': 'x'}}, 'notebook', {})
    assert decision['hookSpecificOutput']['permissionDecision'] == 'deny'
    assert calls[0][1]['payload']['_cutexExplicitWrite']['paths'] == [path]
    calls.clear()
    decision = await bridge.pre_tool({'session_id': bridge.sid, 'tool_name': 'Write', 'tool_input': {'file_path': str(ph.settings.workspace / 'own.md'), 'content': 'x' * 100_000}}, 'large-own', {})
    assert decision.get('hookSpecificOutput', {}).get('permissionDecision') != 'deny'
    assert not calls
