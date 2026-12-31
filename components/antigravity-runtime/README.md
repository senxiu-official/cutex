# antigravity-runtime: Google Antigravity agents in cutex

`antigravity-runtime` is an optional cutex component that runs agents on the official Google
Antigravity CLI (`agy`) over ACP. The component contains only cutex adapter code (JavaScript).
You install the Antigravity CLI, Node.js and the `ws` package yourself, for the same OS user that
runs cutex. Supported hosts: Windows x64 and Linux x64.

## Prerequisites

- **Google Antigravity CLI 1.5.20 or 1.6.1** for the host's x64 platform. Install it with
  [Google's CLI setup instructions](https://antigravity.google/docs/cli/tutorial/). cutex accepts
  only executables whose SHA-256 matches a Google release it knows; on Windows it also requires
  a valid Authenticode signature from Google LLC. It then checks that `agy` starts as an ACP v1
  server that reports the expected version and supports session resume.
- **Node.js 24.9.0 or later** in the 24 series.
- **ws 8.22.0** in an npm prefix: a directory containing `node_modules/ws/package.json` for
  `ws@8.22.0`, for example `npm install --prefix <dir> ws@8.22.0`.
- **Sign in** with the CLI itself, in a terminal as the same user:
  `agy acp --login`, following
  [Google's terminal authentication instructions](https://antigravity.google/docs/acp/) and
  completing verification if asked. cutex never signs in for you, and the component and agent
  launch files contain no Google credentials. Google API key and Application Default Credentials
  variables are removed from the agent's environment, so agents always use this login.

On Linux, if you download the CLI archive yourself, verify it against Google's SHA-512 manifest
([1.5.20](https://storage.googleapis.com/antigravity-public/antigravity-cli/1.5.20-6722198040346624/linux-x64/manifest.json),
[1.6.1](https://storage.googleapis.com/antigravity-public/antigravity-cli/1.6.1-5833254750781440/linux-x64/manifest.json))
before extracting the single file `antigravity`. The cutex service and your login terminal must
use the same running, unlocked Secret Service. cutex passes an explicit
`DBUS_SESSION_BUS_ADDRESS` through; a service without that variable uses its own user's standard
`/run/user/<uid>/bus` socket when it exists.

## Finding the dependencies

cutex looks for each dependency in this order:

| Dependency | Order |
|---|---|
| CLI | path entered in the desktop, else `CUTEX_ANTIGRAVITY_CLI`; the currently selected one; Google's default location (`%LOCALAPPDATA%\agy\bin\agy.exe` on Windows, `~/.local/bin/agy` on Linux); `agy` on PATH |
| Node | path entered in the desktop, else `CUTEX_ANTIGRAVITY_NODE`; the currently selected one; `node` on PATH |
| npm prefix with ws | path entered in the desktop, else `CUTEX_ANTIGRAVITY_NODE_ROOT`; the currently selected one; the Node executable's directory or its `../lib` when it contains `node_modules/ws` |

All configured paths must be absolute. Set the environment variables for the cutex service, not
only in your shell.

## Install the component

On a managed cutex install:

```sh
cutex component install antigravity-runtime
cutex component status antigravity-runtime
```

On a managed install of a cutex you built from source, take the adapter from your checkout
instead (the path must be absolute):

```sh
cutex component install antigravity-runtime --from-source <absolute cutex checkout>
```

In the desktop, open **Settings › Agent programs**. The Antigravity card detects the
CLI, Node and ws, lets you enter their paths, and offers **Install**. Installing selects the
component for new Antigravity agents only when all three dependencies pass; otherwise it reports
what is missing. After changing a dependency, install again to apply it.

When it selects a CLI, cutex keeps a verified copy of that executable on the host (one per
SHA-256). Agents run that copy, so a later CLI self-update at the original path cannot change an
existing agent. Antigravity runs with automatic updates disabled (`AGY_CLI_DISABLE_AUTO_UPDATE`)
and with `--disable-telemetry`. Each agent gets a private home and Antigravity data directory
under its cutex state directory. Existing agents keep the files they started with.

## Permissions

By default cutex is the approval authority: Antigravity runs in its native Default mode and the
adapter answers its ACP permission requests according to the agent's cutex approval policy (with
approval `never`, workspace-write approves only file edits verified to be inside the workspace).
An agent's approval settings can instead hand approvals to Antigravity, using one of its native
modes. Antigravity provides no workspace sandbox for cutex.

## What works

Supported: streaming turns, approvals, interruption, model changes, image input and context
usage. Not available: steering, fork, revert, delete, billing usage, plan mode,
compaction, goals, review and side chats.

## Build the archive

```sh
bash components/antigravity-runtime/build.sh <platform> <version> <out-dir>
```

`<platform>` is `windows-x64` or `linux-x64`; `<version>` must equal `version` in
`component.json`. The build packs `component.json`, `LICENSE`, `NOTICE`, `src/server.mjs`,
`src/probe.mjs` and the shared modules from `components/kimi-runtime/src` (as `src/shared/`)
with LF line endings, and writes `component-antigravity-runtime-<version>-<platform>.tar.gz`,
`SHA256SUMS-component-antigravity-runtime-<platform>` and
`BUILD-INFO-component-antigravity-runtime-<platform>.json`. Run it in a Git checkout (the build
info records the commit); it uses `$PYTHON` or `python3`.
