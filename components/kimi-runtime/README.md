# kimi-runtime: Kimi Code agents in cutex

`kimi-runtime` is an optional cutex component that runs agents on
[Kimi Code](https://www.npmjs.com/package/@moonshot-ai/kimi-code) (`kimi acp`). The
component is a small adapter written in JavaScript. It does not contain Node.js, Kimi Code,
node-pty or ripgrep: you install those yourself on the host that runs cutex, and cutex checks
them before it uses the adapter. Release archives exist for Linux x64 and Windows x64.

## What ships

The archive contains only the adapter's `src/*.mjs`, `component.json`,
`external-runtime.json`, a minimal `package.json` (no dependencies), `LICENSE` and `NOTICE`.
This README, tests and development dependencies are not in the archive.

`external-runtime.json` tells cutex what the adapter needs: an npm prefix with the exact
package versions below, the Kimi Code entry file inside that prefix, the Node.js range and the
extra Kimi checks (ripgrep and node-pty). cutex passes the prefix to the adapter as
`KIMI_INSTALL_ROOT` and starts Kimi's JavaScript entry with an absolute Node executable, never
through an npm shim or a shell command line.

## Prerequisites

On the host that runs cutex, for the same OS user:

- **Node.js 24.9.0 or later in the 24 series** (`>=24.9.0 <25`; 24.21.0 is the recommended and
  tested version). Node must provide `node:sqlite`, which standard Node 24 builds do.
- **Kimi Code 2.3.3 and ws 8.22.0** installed together in one npm prefix
  (`@moonshot-ai/kimi-code@2.3.3`, `ws@8.22.0`). The prefix must contain
  `node_modules/@moonshot-ai/kimi-code/dist/main.mjs`.
- **node-pty** loadable from that Kimi Code installation with the Node you configure.
- **ripgrep**, as an executable named `rg` (Linux) or `rg.exe` (Windows). Kimi looks up `rg`
  by name on its PATH, so a link to it must keep that name.
- A way to sign in: a Kimi account (device-code login in the desktop) or an account with a
  Kimi / Moonshot API key.

Use a new prefix for each Kimi Code version. Existing agents keep the prefix, Node and ripgrep
they were started with and check them again at every start, so do not upgrade a prefix in
place. Removing the component never deletes your npm prefix. cutex never runs npm, package
install scripts, a Kimi login or a model request while installing or checking the component.

## Linux x64 setup

Install Node.js 24 first. Then, as the user that runs cutex:

```sh
sudo apt-get install build-essential python3 ripgrep     # Debian / Ubuntu
prefix="$HOME/.local/share/cutex-external/kimi/2.3.3"
npm install --prefix "$prefix" @moonshot-ai/kimi-code@2.3.3 ws@8.22.0
cutex component configure kimi-runtime --external-root "$prefix" --node "$(command -v node)" --rg "$(command -v rg)"
```

Do not pass `--ignore-scripts`: node-pty's install step tries a prebuilt binary and otherwise
compiles it with node-gyp (which needs the compiler and Python above). npm can finish even when
that native build failed, so check that node-pty loads:

```sh
node -e 'const p=require(process.argv[1]); if(typeof p.spawn!=="function") throw Error("node-pty unavailable")' "$prefix/node_modules/node-pty"
rg --version
# If node-pty did not load, fix the compiler/Python prerequisites, then:
npm rebuild --prefix "$prefix" node-pty
```

This check only loads the module; it does not start a terminal or Kimi.

## Windows x64 setup (PowerShell)

Install Node.js 24 and ripgrep first (`Get-Command rg.exe` must find it). Then, as the user that
runs cutex:

```powershell
$prefix = Join-Path $env:LOCALAPPDATA 'cutex-external/kimi/2.3.3'
npm install --prefix $prefix '@moonshot-ai/kimi-code@2.3.3' 'ws@8.22.0'
cutex component configure kimi-runtime --external-root $prefix --node (Get-Command node.exe).Source --rg (Get-Command rg.exe).Source
```

Pass the real `node.exe`, not a `node.cmd` shim. Windows normally uses node-pty's prebuilt
binary. If it does not load, use the recommended Node version and follow node-pty's Build Tools
instructions. Check it with:

```powershell
node -e 'const p=require(process.argv[1]); if(typeof p.spawn!=="function") throw Error("node-pty unavailable")' "$prefix/node_modules/node-pty"
rg --version
```

## Install the component

On a managed cutex install:

```sh
cutex component install kimi-runtime
cutex component status kimi-runtime
```

On a managed install of a cutex you built from source, take the adapter from your checkout
instead (the path must be absolute):

```sh
cutex component install kimi-runtime --from-source <absolute cutex checkout>
```

In the desktop, open **Settings › Agent programs** and use **Install** for Kimi.
When dependencies are missing, the component card shows what is missing and lets you enter the
npm prefix, Node and ripgrep paths.

Installing selects the adapter for new Kimi agents only when every check passes; otherwise it
reports that it needs you, with the expected and actual versions and paths. Fix the problem,
then run `cutex component configure kimi-runtime ...` (to change paths) or
`cutex component check kimi-runtime` (to check again), and install again. `configure` and
`check` never select the adapter themselves.

Without explicit paths, cutex looks for the prefix in `CUTEX_KIMI_INSTALL_ROOT`, then
`KIMI_INSTALL_ROOT`; for Node in `CUTEX_KIMI_NODE`, then the PATH of the cutex service; for
ripgrep in `CUTEX_KIMI_RG`, then that PATH. A service often has a different PATH from your
interactive shell, so explicit paths are more reliable. `--clear-external-root`,
`--clear-node` and `--clear-rg` remove a configured path.

With a desktop connected to a remote host, every path and command above refers to that host.
Installing the component does not sign in to Kimi and does not change account credentials.

## What each agent gets

Each Kimi agent has its own private `KIMI_CODE_HOME`, `HOME`, XDG directories
(`XDG_CONFIG_HOME`, `XDG_DATA_HOME`, `XDG_CACHE_HOME`, `XDG_STATE_HOME`) and temporary directory
under its cutex state directory. cutex rewrites `config.toml` in that home at every start of the
agent. It contains:

- the provider: the account's API key (stored in cutex, or an environment variable of the cutex
  service) or the Kimi account's provider, and the models;
- `default_permission_mode = "manual"`, `telemetry = false`, `auto_session_title = false` and
  `[watch] enabled = false`;
- `[tools] disabled = ["CronCreate", "CronList", "CronDelete", "AskUserQuestion"]` (cutex alarms
  are the scheduler, and cutex agents do not stop a turn to ask a question);
- `[[permission.rules]]` (Kimi Code 2.3.3 reads but does not apply them);
- for a read-only agent: `[tools].enabled` with the read-only tool set and a `PreToolUse` hook
  that refuses every other tool. The adapter tests the hook command before it starts Kimi; if
  that self-check fails, the agent does not start.

Every Kimi process also gets `KIMI_CODE_WATCH=0`, `KIMI_DISABLE_TELEMETRY=1`,
`KIMI_DISABLE_CRON=1`, `KIMI_CODE_NO_AUTO_UPDATE=1` and `KIMI_CODE_REGION_MARKER=off`.

cutex writes its instructions to `AGENTS.md` in the agent's `KIMI_CODE_HOME`: the `# Cutex`
section (when enabled), your user AGENTS.md, file reference rules and, for project members,
project memory (at most 64 KiB). Kimi reads the project's own `AGENTS.md` / `agents.md` and
`.kimi-code/AGENTS.md` itself, so cutex does not add them again.

## Permissions

Kimi Code has no OS sandbox. The adapter starts every session in Kimi's `default` mode and
answers Kimi's permission requests according to the agent's cutex settings:

| cutex sandbox / approval | Result |
|---|---|
| workspace-write (default), approval asks | Kimi runs workspace reads and edits; other actions ask the owner |
| workspace-write, approval `never` | file edits verified to be inside the workspace are approved; other requests are refused without a prompt |
| read-only | only the read-only tool set runs; anything else is refused before it runs, never asked |
| full access, approval asks | same as workspace-write: Kimi runs workspace reads and edits; other actions ask the owner |
| full access, approval `never` | every request is approved |

A request for a cutex tool is approved without asking only when its exact name is in the
catalog of the `cutex` MCP server that cutex injected for this agent. Plan reviews reach the
owner as an approval ("Kimi asks to carry out its plan").

## Project root

Kimi treats the nearest ancestor folder that contains `.git` as the project root and reads
instruction, skill and MCP files on every level from there down to the agent's folder. If that
root is above the agent's folder and its `.git` is not a repository (for example an empty `.git`
in a home directory), cutex refuses to start the agent. Make the agent's folder a git
repository (`git init`) or remove the stray `.git`. For folders that cutex creates for an agent
(agents without a folder, quick chats and other workspaces cutex allocates), cutex adds an empty `.git` in that
case, so Kimi's root stays in the agent's folder.

## What works

Supported: streaming turns, approvals, interruption, model and effort changes, image input (for
models that accept images), fork, revert, delete, context usage and billing usage. Messages that
arrive while a turn runs are delivered in the next turn (no steering). Not available: plan mode,
compaction, goals, review, side chats and thread search.

## Build the archive

From a clean, committed checkout with Git and Python 3.9 or later (no Node or npm needed):

```sh
bash components/kimi-runtime/build.sh linux-x64 <version> <out-dir>
```

```powershell
./components/kimi-runtime/build.ps1 windows-x64 <version> <out-dir>
```

`<version>` must equal `version` in `component.json`. `build.ps1` needs PowerShell 7 and uses
`$env:PYTHON`, `py -3` or `python3`; `build.sh` uses `$PYTHON` or `python3`. Both platforms get
identical bytes: sorted USTAR entries, owner 0:0, mode 0644, a fixed mtime, committed LF bytes
and a gzip stream without name or timestamp. The output is
`component-kimi-runtime-<version>-<platform>.tar.gz`,
`SHA256SUMS-component-kimi-runtime-<platform>` and
`BUILD-INFO-component-kimi-runtime-<platform>.json`; existing files are never overwritten.

## Tests

The tests drive a real Kimi Code 2.3.3 installation against a scripted offline mock provider
(`test/mock-llm.mjs`). They use private temporary homes and need no API key or network.

```sh
cd components/kimi-runtime
npm ci
KIMI_PRODUCT_INSTALL=/absolute/path/to/kimi-prefix node --test test/*.test.mjs
```

`KIMI_PRODUCT_INSTALL` is an npm prefix containing `@moonshot-ai/kimi-code@2.3.3`.
