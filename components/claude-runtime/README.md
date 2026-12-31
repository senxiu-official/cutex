# claude-runtime: Claude agents in cutex

`claude-runtime` is the optional cutex component that runs **Claude agents**. It is a small Python
app-server: cutex starts one adapter process per Claude agent and talks to it with the same
app-server protocol subset it uses for Codex agents. The adapter drives the official
**Claude Code** CLI through the official **Claude Agent SDK** (`claude-agent-sdk` on PyPI), with
your own Claude login or an Anthropic-compatible API key.

It is not an Anthropic product and does not replace or modify Claude Code. You need it only for
Claude accounts and Claude agents; Codex agents work without it.

## What the component contains

| | |
|---|---|
| Adapter | `cute-claude-app-server` 0.8.30 (`src/cute_claude`) |
| Claude Agent SDK | 0.2.201, with its unmodified bundled Claude Code 2.1.354 |
| Python | a standalone CPython 3.13.17 (python-build-standalone), unpacked on the host at install |
| Dependencies | that platform's wheels and a hash-locked `requirements.lock`; nothing is downloaded at install |
| Platforms | signed release archives for Linux x64 and Windows x64 |

The features the adapter supports are listed in `src/cute_claude/features.json`, which cutex reads
before it starts or talks to the adapter. They describe the adapter, not what your account or
plan may use.

You also need:

- **A Codex runtime** selected on the host (`cutex human install-runtime`, see the install guide).
  Its `codex` binary is the optional foreground terminal UI (`cutex human claude attach`).
- **A Claude account**: a Claude subscription login or an API key (see "Log in").

## Install

On a managed cutex install:

```sh
cutex component install claude-runtime
cutex component status claude-runtime
```

In the desktop, open **Settings › Agent programs** and use **Install** for Claude Code; the
desktop also offers it where a Claude account or agent needs the runtime.

cutex takes `component-claude-runtime-<version>-<platform>.tar.gz` named by the signed manifest
of the cutex release it runs, checks its SHA-256 and unpacks it to
`<install base>/components/claude-runtime/<version>/` (Linux `~/.local/share/cutex`, Windows
`%LOCALAPPDATA%\cutex`). The unpacked files never change afterwards; `receipt.json` lists every
file's SHA-256. Then it:

1. checks every file against `receipt.json`;
2. unpacks the bundled Python into `prepared/python/`, or uses `CUTEX_CLAUDE_PYTHON=<python>`
   when that is set for the cutex service;
3. creates `prepared/venv/` from that interpreter and installs `requirements.lock` from the
   bundled `wheels/` (`pip install --no-index --require-hashes`; log in `prepared/install.log`);
4. imports the adapter and the SDK once with the new venv;
5. chooses the Claude Code CLI (bundled by default, see below), finds the `codex` TUI binary and
   the login home of the default Claude account, writes `prepared/deployment.json` and selects it
   for **new** Claude agents.

The component reports that it needs you when a step only you can do is missing: no Codex
runtime selected, no usable Claude Code CLI for the chosen source, or no Claude account logged in.

On a managed install of a cutex you built from source, take the adapter from your checkout
instead (the path must be absolute):

```sh
cutex component install claude-runtime --from-source <absolute cutex checkout>
```

`--from-source` needs a bootstrap Python 3.11 or later on the host and network access: it
downloads the pinned standalone Python from GitHub and the pinned wheels from PyPI. It vendors the
SDK without the bundled CLI, so it uses a separately installed Claude Code CLI (next section).

Versions are kept side by side. Existing Claude agents keep the version they were created with; a
new version is selected for new agents only. `cutex component remove claude-runtime` only stops new
agents from using it; `cutex component prune claude-runtime` deletes versions that no agent uses.
`cutex human claude repin` moves existing agents to another version.

## Bundled or system Claude Code

Release archives carry Anthropic's official platform SDK wheel with its unmodified bundled Claude
Code CLI, so no second download is needed. The SDK's MIT license does not cover the Claude Code
binary, which stays under Anthropic's own terms; you use your own Claude credentials and plan.

To use a separately installed CLI instead, set the global Management setting `claudeCli` to
`system` (the desktop's Claude Code setup offers this choice):

```json
{"claudeCli":"system"}
```

Install that CLI from Anthropic, for example:

```sh
# Linux (native installer, puts `claude` in ~/.local/bin)
curl -fsSL https://claude.ai/install.sh | bash
```

```powershell
# Windows (native installer, puts claude.exe in %USERPROFILE%\.local\bin)
irm https://claude.ai/install.ps1 | iex
```

Check it with `claude --version`. cutex looks for `claude` on PATH and in the installers' default
places: `~/.local/bin`, `~/.claude/local`, `~/.npm-global/bin`, `/usr/local/bin` and `/usr/bin` on
Linux; `%USERPROFILE%\.local\bin` and `%APPDATA%\npm` on Windows.
`CUTEX_CLAUDE_CLI=<path>` for the cutex service always wins over the setting. Changing `claudeCli`
affects new agents only; existing agents keep their deployment. Component status reports the
selected source and the detected versions.

## Log in

Each Claude agent uses a Claude account: a subscription login or an API key. The default account's
login home is `~/.cutex/claude-home` (Windows `%USERPROFILE%\.cutex\claude-home`) and is kept
when the component is updated. Claude Code keeps its login there (its `CLAUDE_CONFIG_DIR`).

```sh
cutex human claude account list
cutex human claude account login default     # runs the official `claude auth login` for that home
```

Or add an API account (the key is read from stdin, never passed as an argument):

```sh
cutex human claude account add work --api --api-key-stdin [--base-url https://example.com/anthropic]
```

Then create a Claude account in the desktop (Settings › Accounts) and a Claude agent with it.
Your use of Claude through Claude Code stays subject to Anthropic's terms for your plan.

## `deployment.json`

The selected runtime is `~/.cutex/runtime/claude/deployment.json`. The component install writes it
for you. To point cutex at a runtime you assembled yourself, write the same five absolute paths into
a file and select it with `cutex human claude install <file>`:

```json
{
  "python": "<install base>/components/claude-runtime/<version>/prepared/venv/bin/python",
  "adapter_source": "<install base>/components/claude-runtime/<version>",
  "claude_cli": "<install base>/components/claude-runtime/<version>/prepared/venv/lib/python3.13/site-packages/claude_agent_sdk/_bundled/claude",
  "claude_home": "<home>/.cutex/claude-home",
  "tui_binary": "<path to the selected Codex runtime's codex>"
}
```

| Key | Must be |
|---|---|
| `python` | an existing Python whose environment has the runtime dependencies (Windows: `prepared\venv\Scripts\python.exe`) |
| `adapter_source` | a directory with `src/cute_claude/__main__.py` and `scripts/connect_tui.py` (this directory, or an unpacked release archive) |
| `claude_cli` | the official Claude Code executable |
| `claude_home` | an existing absolute directory (in an independent instance, inside its cutex home): Claude Code's config directory of the default account |
| `tui_binary` | the `codex` binary; only `cutex human claude attach` runs it, but the file must exist |

No other keys are accepted. Every Claude agent keeps the deployment it was created with.

## Foreground TUI

`cutex human claude attach <agent>` opens the Codex terminal UI on a running Claude agent through
`scripts/connect_tui.py`. The desktop does not need it.

## Behaviour worth knowing

- Claude Code's built-in auto memory is off for every Claude agent
  (`CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`).
- When the account does not allow command execution, the adapter's settings carry
  `disableAllHooks: true`, so hooks and status-line commands from settings files, skills, agents
  and plugins do not run. The adapter's own SDK hooks keep running.
- cutex's instructions reach Claude Code through a private append-system-prompt file
  (`--append-system-prompt-file`), not the command line, so the 64 KiB instruction budget also
  works on Windows.

## Linux Job Service tools

On a Linux host with the [Job Service](../job-service/README.md) installed, Claude agents get the
`cutex_job` tools (`submit`, `query`, `cancel`, `read_output`) through a separate in-process MCP
server. No Job Service credentials are passed to Claude Code; the adapter supplies the agent's
thread and sandbox settings, and the Job Service verifies them. A read-only agent cannot submit.
Personal Assistants have no Job tools.

## Development

```sh
cd components/claude-runtime
python3 -m venv .venv && . .venv/bin/activate
python -m pip install -r requirements-tested.txt
python -m pytest -q
```

The tests use a fake SDK and fixture processes; they never call a model or read a login. The
offline mock backend needs no Claude at all:

```sh
PYTHONPATH=src python -m cute_claude --mock --workspace "$PWD/demo-workspace" --state-dir "$PWD/.state" --listen stdio://
```

`python scripts/test_component.py` (with the SDK and test dependencies installed) runs the full
test suite and then the opt-in suites against the SDK's bundled Claude Code
(`CUTEX_TEST_CLAUDE_CLI`), using a loopback fake model and no credentials; pass
`--claude-cli <path>` to test another executable.

## Build the archive

```sh
bash components/claude-runtime/build.sh <linux-x64|windows-x64> <version> <out-dir>
```

`<version>` must equal `version` in `component.json` and `release` in
`src/cute_claude/features.json`; the build fails otherwise. Build from a clean checkout. It needs
Git, GNU tar, gzip, sha256sum, a bootstrap Python 3.11 or later (`PYTHON`, default `python3`) and
access to PyPI and GitHub; `CUTEX_PBS_CACHE` can name an already downloaded standalone-Python
asset or its directory. Every downloaded payload has a pinned SHA-256 (standalone Python in
`python-build-standalone-assets.json`, the SDK in `scripts/vendor_wheels.py`, the other wheels in
the generated lock).

The archive bundles the Claude Code CLI by default (`CUTEX_CLAUDE_BUNDLE_CLI=1`); set
`CUTEX_CLAUDE_BUNDLE_CLI=0` for an archive without it, which then needs a system CLI. The output
is `component-claude-runtime-<version>-<platform>.tar.gz` (adapter source, standalone Python,
`wheels/`, `requirements.lock` and license notices; no prepared venv and no test dependencies),
`SHA256SUMS-component-claude-runtime-<platform>` and
`BUILD-INFO-component-claude-runtime-<platform>.json`. A published version never changes: change
the version whenever a shipped file or a pin in `requirements-runtime.txt` changes.

Protocol notes: [docs/BUSY_DELIVERY.md](docs/BUSY_DELIVERY.md) (busy wakes and delegation results).

## License

MIT, see [LICENSE](LICENSE). The vendored wheels are third-party packages under their own licenses
(each wheel carries its license in its `.dist-info`; `THIRD_PARTY_NOTICES.md` in the archive lists
them). The default release build carries the official platform SDK wheel and its unmodified Claude
Code binary, which is subject to Anthropic's separate terms. `CUTEX_CLAUDE_BUNDLE_CLI=0` builds the
MIT SDK from source without the bundled CLI.
