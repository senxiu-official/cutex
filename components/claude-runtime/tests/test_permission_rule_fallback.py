import pytest

from cute_claude.permission_rules import fallback
from cute_claude.subscription import OfficialSdkDriver


@pytest.mark.parametrize('command', ['printf *', 'printf ?', 'printf (test)', r'printf \*', 'printf :*'])
def test_bash_fallback_does_not_offer_a_pattern(command, tmp_path):
    assert fallback('Bash', {'command': command}, tmp_path) == []


def test_bash_fallback_offers_plain_command(tmp_path):
    assert fallback('Bash', {'command': 'git status'}, tmp_path) == ['Bash(git status)']


@pytest.mark.parametrize(('tool', 'command', 'expected'), [
    ('Bash', 'git status', ['Bash(git status)']),
    ('Bash', 'printf *', []),
    ('PowerShell', 'Get-Location', []),
    ('PowerShell', 'Get-ChildItem *.txt', []),
])
def test_shell_session_and_no_suggestion_project_rules_agree(tool, command, expected, tmp_path):
    from types import SimpleNamespace

    driver = SimpleNamespace(sdk=SimpleNamespace(PermissionUpdate=dict, PermissionRuleValue=dict))
    driver.project_rules = lambda rules: OfficialSdkDriver.project_rules(driver, rules)
    args = {'command': command}
    assert fallback(tool, args, tmp_path) == expected
    updates = OfficialSdkDriver.session_rules(driver, tool, args)
    if expected:
        assert updates == [{'type': 'addRules', 'rules': [{'tool_name': tool, 'rule_content': command}],
                            'behavior': 'allow', 'destination': 'session'}]
    else:
        assert updates is None
