# dsh-runtime: DeepSeek Harness agents in cutex

`dsh-runtime` is an optional cutex component that runs agents on DeepSeek Harness (DSH,
`@deepseek-ai/dsh`). The component is a small adapter written in JavaScript. It does not contain
Node.js or DSH: you install those yourself on the host that runs cutex, and cutex checks them
before it uses the adapter. Release archives exist for Linux x64 and Windows x64.

## What ships

The archive contains only the adapter's `src/` files (`*.mjs` and `acp-images.yml`),
`component.json`, `external-runtime.json`, a minimal `package.json` (no dependencies),
`LICENSE` and `NOTICE`. This README, tests and development dependencies are not in the archive.

`external-runtime.json` tells cutex what the adapter needs: an npm prefix with the exact
package versions below, the DSH and session-format catalog entry files inside that prefix, and
the Node.js range. cutex passes the prefix to the adapter as `DSH_INSTALL_ROOT` and starts DSH's
JavaScript entry with an absolute Node executable, never through an npm shim or a shell command
line.

## Prerequisites

On the host that runs cutex, for the same OS user:

- **Node.js 24.9.0 or later in the 24 series** (`>=24.9.0 <25`; 24.21.0 is the recommended and
  tested version). Node must provide `node:sqlite`, which standard Node 24 builds do.
- **DeepSeek Harness 0.2.1-rc.3**, the matching **session-format catalog 0.2.1-rc.3** and
  **ws 8.22.0**, installed together in one npm prefix (`@deepseek-ai/dsh@0.2.1-rc.3`,
  `@deepseek-ai/dsh-session-format-catalog@0.2.1-rc.3`, `ws@8.22.0`). The prefix must contain
  `node_modules/@deepseek-ai/dsh/lib/bin.js`.
- On Windows, a PowerShell that is not the Microsoft Store version: PowerShell 7 in
  `Program Files\PowerShell\7`, a `pwsh.exe` on PATH, or the built-in Windows PowerShell
  (`System32\WindowsPowerShell\v1.0\powershell.exe`). DSH runs commands through it.
- A DeepSeek API key for the agent's account: stored in cutex, or an environment variable of
  the cutex service (default name `DEEPSEEK_API_KEY`). DSH has no separate login.

Use a new prefix for each DSH version. Existing agents keep the prefix and Node they were started
with and check them again at every start, so do not upgrade a prefix in place. Removing the
component never deletes your npm prefix. cutex never runs npm, package install scripts or a model
request while installing or checking the component.

## Linux x64 setup

Install Node.js 24 first. Then, as the user that runs cutex:

```sh
prefix="$HOME/.local/share/cutex-external/dsh/0.2.1-rc.3"
npm install --prefix "$prefix" @deepseek-ai/dsh@0.2.1-rc.3 @deepseek-ai/dsh-session-format-catalog@0.2.1-rc.3 ws@8.22.0
cutex component configure dsh-runtime --external-root "$prefix" --node "$(command -v node)"
```

## Windows x64 setup (PowerShell)

Install Node.js 24 first. Then, as the user that runs cutex:

```powershell
$prefix = Join-Path $env:LOCALAPPDATA 'cutex-external/dsh/0.2.1-rc.3'
npm install --prefix $prefix '@deepseek-ai/dsh@0.2.1-rc.3' '@deepseek-ai/dsh-session-format-catalog@0.2.1-rc.3' 'ws@8.22.0'
cutex component configure dsh-runtime --external-root $prefix --node (Get-Command node.exe).Source
```

Pass the real `node.exe`, not a `node.cmd` shim.

## Install the component

On a managed cutex install:

```sh
cutex component install dsh-runtime
cutex component status dsh-runtime
```

On a managed install of a cutex you built from source, take the adapter from your checkout
instead (the path must be absolute):

```sh
cutex component install dsh-runtime --from-source <absolute cutex checkout>
```

In the desktop, open **Settings › Agent programs** and use **Install** for
DeepSeek Harness. When dependencies are missing, the component card shows what is missing and
lets you enter the npm prefix and Node paths.

Installing selects the adapter for new DSH agents only when every check passes; otherwise it
reports that it needs you, with the expected and actual versions and paths (missing or invalid
prefix, wrong DSH, catalog or ws version, missing or unsupported Node). Fix the problem, then run
`cutex component configure dsh-runtime ...` (to change paths) or
`cutex component check dsh-runtime` (to check again), and install again. `configure` and `check`
never select the adapter themselves.

Without explicit paths, cutex looks for the prefix in `CUTEX_DSH_INSTALL_ROOT`, then
`DSH_INSTALL_ROOT`, and for Node in `CUTEX_DSH_NODE`, then the PATH of the cutex service. A
service often has a different PATH from your interactive shell, so explicit paths are more
reliable. `--clear-external-root` and `--clear-node` remove a configured path.

With a desktop connected to a remote host, every path and command above refers to that host.
Installing the component does not change account credentials.

## What each agent gets

Each DSH agent runs with a private `HOME` (and `DSH_HOME`, temporary and app-data directories)
under its cutex state directory, and with `DSH_TELEMETRY_DISABLED=1`. The API key reaches only
the adapter process and DSH (as `DEEPSEEK_API_KEY`); it is never written to the launch files.

cutex writes the agent's DSH configuration at every start: the model, DSH's sandbox mode for the
agent's folder, the approval setting, and a `cutex-agent` permission preset that holds the agent's
current settings. DSH's `session-log-deepseek` plugin is turned off. A small
cutex plugin applies the `cutex-agent` preset to the session at every start, including a resumed
session, and confirms it to the adapter; without that confirmation the agent does not start.

The same plugin adds cutex's instructions as one system-prompt section: the `# Cutex` section
(when enabled), your user AGENTS.md, file reference rules and, for project members, project
memory (at most 64 KiB). DSH reads the project's own `AGENTS.md`, `CLAUDE.md` and their `.local`
variants itself, so cutex does not add them again.

## Permissions

DSH enforces the agent's cutex sandbox (`read-only`, `workspace-write` (default) or
`danger-full-access`) with its own sandbox for the agent's folder. The adapter answers DSH's
permission requests according to the agent's approval policy:

| cutex approval | Result |
|---|---|
| asks (default) | DSH's permission requests ask the owner |
| `never`, full access | every request is approved |
| `never`, workspace-write | file edits verified to be inside the workspace are approved; other requests are refused without a prompt |
| `never`, read-only | requests are refused without a prompt |

A request for a cutex tool is approved without asking only when its exact name is in the
catalog of the `cutex` MCP server that cutex injected for this agent.

## What works

The adapter keeps each agent's timeline in its own SQLite database, built from DSH's native
session logs. Supported: streaming turns, approvals, interruption, model changes, image input,
fork, revert, delete, context usage and billing usage. Messages that arrive while a turn runs are
delivered in the next turn (no steering). Not available: plan mode, compaction, goals, review,
side chats and thread search.

## Build the archive

From a clean, committed checkout with Git and Python 3.9 or later (no Node or npm needed):

```sh
bash components/dsh-runtime/build.sh linux-x64 <version> <out-dir>
```

```powershell
./components/dsh-runtime/build.ps1 windows-x64 <version> <out-dir>
```

`<version>` must equal `version` in `component.json`. The DSH adapter shares its permission
module with the Kimi adapter; the build copies `components/kimi-runtime/src/toolPermissions.mjs`
into the archive. `build.ps1` needs PowerShell 7 and uses `$env:PYTHON`, `py -3` or `python3`;
`build.sh` uses `$PYTHON` or `python3`. Both platforms get identical bytes: sorted USTAR entries,
owner 0:0, mode 0644, a fixed mtime, committed LF bytes and a gzip stream without name or
timestamp. The output is `component-dsh-runtime-<version>-<platform>.tar.gz`,
`SHA256SUMS-component-dsh-runtime-<platform>` and
`BUILD-INFO-component-dsh-runtime-<platform>.json`; existing files are never overwritten.
