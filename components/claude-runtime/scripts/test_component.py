"""Run the Claude component release gates with the candidate's pinned CLI."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import claude_agent_sdk


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--claude-cli', type=Path, help='candidate Claude Code executable (default: SDK bundle)')
    parser.add_argument('--temp-root', type=Path, help='existing private directory for pytest fixtures')
    args = parser.parse_args()

    bundled_name = 'claude.exe' if os.name == 'nt' else 'claude'
    bundled_cli = Path(claude_agent_sdk.__file__).parent / '_bundled' / bundled_name
    cli = (args.claude_cli or bundled_cli).resolve()
    if not cli.is_file():
        parser.error(f'candidate CLI not found: {cli}')
    component = Path(__file__).resolve().parents[1]
    env = {key: value for key, value in os.environ.items() if key != 'CUTEX_TEST_CLAUDE_CLI'}
    pytest = [sys.executable, '-m', 'pytest', '-q', '--tb=short']
    with tempfile.TemporaryDirectory(prefix='claude-release-test-', dir=args.temp_root) as directory:
        root = Path(directory)
        subprocess.run([*pytest, '--basetemp', str(root / 'full')], cwd=component, env=env, check=True)
        env['CUTEX_TEST_CLAUDE_CLI'] = str(cli)
        subprocess.run([*pytest, '--basetemp', str(root / 'native'),
                        'tests/test_subagent_resume_native.py', 'tests/test_live_settings_native.py',
                        'tests/test_safety_grant_native.py'],
                       cwd=component, env=env, check=True)


if __name__ == '__main__':
    main()
