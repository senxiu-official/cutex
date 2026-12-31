<p align="center"><img src="./docs/assets/tethys-une-wordmark.png" width="360" alt="TethysUNE"></p>

<h1 align="center">TethysUNE Core</h1>

<p align="center"><b>English</b> · <a href="README.zh-CN.md">简体中文</a></p>

[Releases](https://github.com/senxiu-official/tethys-une-core/releases) · [Changelog](CHANGELOG.md) · [Optional components](components/README.md) · [Known issues](docs/KNOWN-ISSUES.md)

> **Linux sandbox:** Native 0.177.3-r86 does not include bubblewrap. Codex agents on Linux need the
> system `bwrap` and a host policy that lets it create user namespaces; see
> [known issues](docs/KNOWN-ISSUES.md).
>
> Agent programs other than Codex are optional components: `claude-runtime` (Claude Code),
> `kimi-runtime` (Kimi Code), `dsh-runtime` (DeepSeek Harness) and `antigravity-runtime` (Google
> Antigravity). Long-running jobs (Linux) need the `job-service` component. Install them with
> `tethys-une-core component install <name>` on a managed install, or from the desktop: Settings ›
> Agent programs, or the **Install** button where a feature needs a component
> ([components/README.md](components/README.md)).

TethysUNE Core is the daemon that runs coding agents on your own machines. Each agent runs on an
agent program: Codex ([cute-codex](https://github.com/senxiu-official/cute-codex), a fork of OpenAI
Codex), Claude Code (through the adapter in [`components/claude-runtime/`](components/claude-runtime/)),
or Kimi Code, DeepSeek Harness or Google Antigravity through their adapter components. The daemon
stores your state: agents, projects, queues, delegations, accounts and usage.

Clients talk to it through the Management v2 HTTP / SSE API. The main client is the
[TethysUNE desktop app](https://github.com/senxiu-official/tethys-une). There is also a command line
(`tethys-une-core …`) and a session TUI (`tethys-une-core` with no arguments).

The backend supports Linux x64 and Windows x64 hosts. On macOS, the TethysUNE desktop connects to a
TethysUNE Core host running on Windows or Linux. The optional Job Service (long-running jobs and NCI remote jobs)
runs only on Linux hosts.

This README belongs to the 0.3.1 "Everflow" release set (TethysUNE desktop 0.3.1, TethysUNE Core
0.3.1). Version 0.3.0 was prepared but never released, for the desktop or for TethysUNE Core; 0.3.1
replaces it.

## Commands in 0.3.1

Use `tethys-une-core` after installation. Existing `cutex` scripts continue to work
without deprecation warnings. Both names use one installation, with the same arguments, working
directory, exit codes and interrupt handling. Check the installer output for the
optional short command. The installer skips it if taken. If the full name is occupied,
resolve the reported conflict before using it. The installer leaves unrelated commands
and their PATH priority alone.

```sh
tethys-une-core instance show --json
```

This should select the same instance as `cutex instance show --json`. When upgrading,
keep the existing service group and data in place. See [Independent instances](docs/INSTANCES.md) if the paths disagree.

Clients keep using the 71 `cutex/` methods at `POST /v2/sessions/{cutexSessionId}/cutex/requests`,
the existing events, `cutex.<uuid>` session IDs, `cutex:` links and MCP keys `cutex` and
`cutex_job`. See the [changelog](CHANGELOG.md) for earlier releases.

## Features

**Agents working together**
- Agent Bus: agents list each other and send messages (`agent_list`, `agent_tell`). Each agent
  authenticates with its own credential.
- Delegations: an agent hands a task to another agent (`agent_delegate`), waits for the result or
  keeps working, reads progress, and answers the other agent's questions (`question_answer`).
  The owner sees every delegation and can stop it. Individual agents can be paused.
- Long messages and results are stored as documents that the receiver reads on demand. Closed
  delegations and messages go to a searchable archive.
- Projects group agents around a workspace folder. A project may have a Director; the Director
  and its Deputies create, start, stop and replace members. Agents in different
  projects cannot see each other unless the owner links the projects or grants a specific agent.
- Project memory is added to each member's instructions at launch. Project agendas: the owner,
  the Director and its Deputies can attach delegations to the project's agendas (`agenda`).
- Personal assistants: agents the owner sets up to arrange work across chosen projects, on this
  host or on paired hosts. An assistant drafts requests for each project's Director, which by
  default go out only after the owner confirms them; it keeps reminders and can write briefs.
- Alarms: an agent schedules a message to itself or another agent for later. The owner can list
  and cancel them.
- Owner notifications: an agent can message the owner (`owner_notify`) and ask for a reply.
  Notification levels decide which events reach you and how; the notification worker forwards them
  to a webhook (it runs inside the Management API of a `tethys-une-core service install` install;
  elsewhere run `tethys-une-core notify run` as its own service).
- Owner approvals: actions beyond an agent's own permissions, such as using an account marked
  "needs approval", wait until the owner approves or denies them.
- Workflows: an approved script starts one-shot step agents and collects their results.
- Notes and side chats: owner-private notes (never shown to agents), and temporary side
  conversations next to a Codex agent or a Claude agent whose runtime supports them.
- Cross-host peers: pair two TethysUNE Core daemons, then agents delegate to and message `name@host`.
  Off until you pair.
- Users and devices: the API listens on loopback and, if you enable it, on a tailnet address.
  Devices pair with a one-time code and get their own tokens. Other users can be given access to
  specific projects and agents, and manage their own devices.

**Agent tools**
- The `cutex` MCP server gives each agent the bus, delegation, alarm and project tools above,
  filtered by its role. Agent-facing tools and fields say `account` (for example `account_list`).
- Services: agents register the web services they run (`service_register`, `service_list`, …);
  the owner opens them through an authenticated proxy.
- Artifacts: agents publish results for the owner and other agents (`artifact_publish`,
  `artifact_list`, `artifact_read`).
- Browser: agents use in-app browser tabs that the owner lends from the desktop (`browser_*`).
- Web search through the agent's own provider (`web_search`), a per-account switch for Codex
  API-key accounts, off by default.

**Accounts and usage**
- Accounts (formerly Profiles) for ChatGPT sign-in, Claude subscriptions or API keys, Kimi
  subscriptions, Google Antigravity sign-in and OpenAI-compatible API keys, with provider presets
  (for example DeepSeek, Kimi, GLM and MiniMax) and model lists. Named model configurations of one
  model. Accounts can be imported from CC Switch.
- Each agent uses one account and can switch to another of the same provider family.
- Quota and plan where the provider reports them. A Claude turn stopped by a usage limit can
  continue on its own when the limit resets.
- Token usage per agent, account, model and day, with cost estimates from a price list, in
  USD, AUD or CNY. Usage of Claude Code, Codex and ZCode runs outside TethysUNE Core can be imported.
  The ledger stores counts and ids only, never prompts or responses.

**Sessions**
- One agent is one durable session and one native thread. Sessions outlive client windows and
  daemon restarts; after a reboot the daemon offers to bring the previous runtimes back.
- Queue, steer or stop a turn. Input for an offline agent can start it.
- Fork an agent, revert it to an earlier turn, or revert only the files a turn changed.
  Archive or delete it.
- Files, git status and diffs, terminals and image attachments go through the API, so a client
  on another machine works the same way.

**Host**
- Capability discovery (`GET /v2/capabilities`) and JSON Schemas of the API
  (`tethys-une-core management schema export --out <dir>`).
- Health check of the host (`GET /v2/health`).
- `tethys-une-core service install` installs the daemon as user services (systemd user units on Linux, a
  logon task on Windows): the Agent Bus and the Management API, which also runs the notification
  worker (webhooks, notification states).
- Signed backend updates of a managed install, from the desktop (Settings › Updates › Host backend
  updates) or with `tethys-une-core upgrade …`: download and verify, then update once every agent is
  idle, with rollback and history. The **Maintenance upgrade** card appears only on a host that has
  been prepared with a verified build plan; this release does not include the tool that prepares
  plans.
- Optional components, installed, updated and removed on demand (`tethys-une-core component`,
  `/v2/components`): the agent programs `claude-runtime`, `kimi-runtime`, `dsh-runtime` and
  `antigravity-runtime` (Linux and Windows), and `job-service` (long-running agent jobs, Linux).
  The desktop's Settings › Agent programs installs and removes agent programs from the signed
  component list. See [components/README.md](components/README.md).
- `tethys-une-core uninstall --dry-run` previews removing a managed install; `--apply` removes it
  (`--remove-data` also removes the data).
- Independent instances in separate data directories (`TETHYS_UNE_HOME`).

## Install

Install from the release binaries or build from source. The full guide covers both, for TethysUNE
Core, cute-codex, the optional components and the desktop. The guide includes complete commands for
manual or agent-assisted installation:

**[AGENT-INSTALL.md](https://github.com/senxiu-official/tethys-une/blob/release/docs/install/AGENT-INSTALL.md)**
(in the tethys-une repository)

**Signed bootstrap installer (fresh installs).** When the release `cutex-0.3.1` carries
`cutex-bootstrap-windows-x64.exe` and `cutex-bootstrap-linux-x64` (each with a `.minisig`), you can
use it on Windows, or on Linux with systemd user services. On a host without backend data it sets up
a managed TethysUNE Core and starts its services; it does not install the desktop or the Codex
runtime. It refuses a host that already has backend data and is not a managed install, so a
hand-deployed host keeps its own upgrade path. On an older managed install that uses the `release`
channel it upgrades the backend to its release instead, but only when that upgrade can be rolled back:
it refuses a one-way upgrade before changing anything, and every upgrade from 0.2.x to 0.3.1 is
one-way. Update such a host in the desktop's Settings › Updates › Host backend updates, where you type
the release name to confirm, or with `cutex upgrade apply --confirm-one-way 0.3.1` on the host. An
upgrade by the installer is a full upgrade (the new Codex runtime becomes the default for new sessions
and installed components move with it), except that existing agents stay on their current runtime. Verify the `.minisig` before you run it (below), and run it on
the host itself with the account that will own the installation (guide, section B.2a).

**Release binaries.** Each [backend release](https://github.com/senxiu-official/tethys-une-core/releases)
carries `cutex` + `cutex-mcp` (both with `.exe` on Windows) for Linux x64 and Windows x64, built by
GitHub Actions from the tagged commit, and a signed `manifest.json` that names every archive with its
size and SHA-256. Every file is signed with minisign (`<file>.minisig`); verify it with the release
key, the same key TethysUNE Core trusts for backend updates (`src/upgrade/keys.rs`, which also holds
an offline spare key for rotation):

```sh
minisign -Vm <file> -P RWRH9INhAb2gACJAg/h5EBjbudos2LXj6K+5hRBEGeVLDKaKzE+FICmS
```

On Linux and Windows, section B of the guide sets up a managed install with updates through
`tethys-une-core upgrade` or the desktop's Settings › Updates › Host backend updates. This release
set: TethysUNE Core 0.3.1 with cute-codex Native 0.177.3-r86; optional components Claude runtime
claude-r83 and Job Service 0.1.5. The desktop apps for Windows and macOS are not code-signed with a
paid certificate, so Windows SmartScreen and macOS Gatekeeper warn on the first start (the guide says
what to click); the command-line binaries here are not affected.

**From source.** TethysUNE Core has no toolchain file of its own; use the Rust toolchain that
cute-codex's `codex-rs/rust-toolchain.toml` names (guide, section 4):

```sh
git clone --branch v0.3.1 https://github.com/senxiu-official/tethys-une-core.git cutex
cd cutex
cargo +<toolchain> build --locked --release --bin cutex --bin cutex-mcp
./target/release/cutex --version
```

The Cargo targets and physical files keep their names in 0.3.1. Run the built file directly
until you install the command. Keep both binaries from the same release together.
`cutex` is the daemon, CLI and TUI. `cutex-mcp` is the MCP server agents use. The guide continues
with the data directory, `tethys-une-core service install`, and the cute-codex build or other agent
program that agents run on.

**Optional components.** On managed installations, run
`tethys-une-core component install claude-runtime` for Claude agents or
`tethys-une-core component install job-service` for long-running jobs on Linux.
You can also use **Install** in the desktop app.

**Desktop downloads.** TethysUNE 0.3.1 still ships as `cutex-desktop-0.3.1-*`.
The desktop executable can also be named `cutex` or `cutex.exe` (`Cutex.app` on
macOS). Verify the installation path before running commands.

## Runtime model

| Component | Role |
|---|---|
| cute-codex (Native) | Codex agents: the native app-server, model calls and tools |
| `components/claude-runtime/` | Claude agents: an app-server adapter over the Claude Agent SDK and Claude Code |
| `components/kimi-runtime/`, `dsh-runtime/`, `antigravity-runtime/` | Adapters for Kimi Code, DeepSeek Harness and Google Antigravity; each needs Node.js 24 on the host (see its README for the rest) |
| Accounts | Credentials and settings of one provider account, kept apart per account |
| Session store | Durable agent identity, native thread id, cwd, project, account and lifecycle |
| Managed runtime | The long-lived native process of one agent; it keeps running when no client is attached |
| Management host | The HTTP / SSE API, runtime recovery, events and owner actions |
| Agent Bus | Discovery and authenticated message delivery between agents |

`online`, `offline` and `close` apply to the managed runtime; closing a terminal or the desktop does
not stop it. Archiving a session keeps its native history.

## Documentation

- [docs/management/human-cli.md](docs/management/human-cli.md): `tethys-une-core human`, the owner's
  command line
- [docs/management/human-configuration.md](docs/management/human-configuration.md): per-agent
  configuration
- [docs/management/user-input-delivery.md](docs/management/user-input-delivery.md): how user
  input is queued and delivered
- [docs/PEERS.md](docs/PEERS.md): pairing daemons and cross-host delegations
- [docs/SERVICES.md](docs/SERVICES.md): agent services and the proxy
- [docs/NOTES.md](docs/NOTES.md) and [docs/SIDE-CHATS.md](docs/SIDE-CHATS.md): notes and side
  chats
- [docs/NOTIFICATION-LEVELS.md](docs/NOTIFICATION-LEVELS.md): notification levels
- [docs/agent-tool-security.md](docs/agent-tool-security.md): agent credentials, project
  boundaries, roles and approvals
- [docs/agent-management-provider.md](docs/agent-management-provider.md): projects, Directors
  and Deputies
- [docs/settings-defaults.md](docs/settings-defaults.md): defaults for new sessions
- [docs/usage-pricing.md](docs/usage-pricing.md): usage and cost estimates
- [docs/profile-model-configurations.md](docs/profile-model-configurations.md): named model
  configurations
- [docs/FILES-REVERT.md](docs/FILES-REVERT.md): reverting the files of a turn
- [docs/health-check.md](docs/health-check.md): host health check
- [docs/backend-upgrade.md](docs/backend-upgrade.md): managed installs, `tethys-une-core service install`
  and signed backend updates (`tethys-une-core upgrade`)
- [components/README.md](components/README.md): optional components (`tethys-une-core component`)
- [docs/INSTANCES.md](docs/INSTANCES.md): independent instances (`TETHYS_UNE_HOME`)
- [docs/agent-bus-operations.md](docs/agent-bus-operations.md): Agent Bus token, audit log and
  stuck messages
- [docs/PROFILE-SEARCH-TOOL.md](docs/PROFILE-SEARCH-TOOL.md): the `web_search` tool
- [docs/SESSION-FAST-MODE.md](docs/SESSION-FAST-MODE.md): fast mode per session

## Status

0.3.1 "Everflow" is a beta. Its author uses it every day, but few others do yet.

- **Remote access assumes your own network.** The API listens on loopback by default. Reach
  another machine over SSH or a private tailnet that you trust; do not expose the Management or
  Agent Bus ports to the internet.
- **Users are a convenience.** User identities make it easy to share a host with people you know;
  they are not a security boundary against strangers.
- **Upgrades.** A managed install (`tethys-une-core service install`, or the signed bootstrap
  installer when the release carries it) applies signed releases from the desktop's Settings ›
  Updates › Host backend updates or with `tethys-une-core upgrade` (see
  [docs/backend-upgrade.md](docs/backend-upgrade.md)); installed optional components move with
  it. When that update can't be used or fails on an older managed install and the new release
  carries the signed bootstrap installer, the installer can run the same full upgrade, except that
  existing agents stay on their current runtime. It refuses a one-way upgrade, which includes every
  upgrade from 0.2.x to 0.3.1; for those, use the desktop's update, where you type the release name
  to confirm, or `cutex upgrade apply --confirm-one-way 0.3.1`. If the switch to 0.3.2 is
  interrupted, read the [recovery steps](docs/backend-upgrade.md#interrupted-switch-from-031-to-032)
  before retrying. Recovery can roll back a running service to 0.3.1. A hand-deployed host keeps its own upgrade
  path; a source build can also be updated from source.
- **Third-party agent programs.** TethysUNE Core cannot verify the telemetry of Claude Code, Kimi
  Code, Google Antigravity and other third-party agent programs, so it does not report it as off.
  See [known issues](docs/KNOWN-ISSUES.md).
- On Linux, agents can use the Job Service for long-running commands, an optional component
  ([components/job-service/](components/job-service/)).

### Local data

Upgrades keep `~/.cutex` (Windows `%USERPROFILE%\.cutex`). Fresh installs prefer
`~/.tethys-une` (Windows `%USERPROFILE%\.tethys-une`) and can use the old location
for compatibility. Check `tethys-une-core instance show --json` before looking for files.
`TETHYS_UNE_HOME` selects a data directory. `CUTEX_HOME` is the fallback only when
the new key is unset. An empty new value selects the default.

The data directory contains `config.json` (settings and tokens), `accounts.json` and `profiles/`
(accounts and their credentials), sign-in folders such as `claude-accounts/` and `kimi-accounts/`,
`cutex-sessions.sqlite3` (the session store), `codex-home/` and `runtime/` (runtime state, logs,
stores). These files hold credentials, private paths and records of your work. Do not publish the
directory or copy it into a release.

API keys and tokens stay in the daemon. Agents get their own bus credential, not the root token,
and shell tools started by a Codex agent do not see the provider key.

## Build from source (development)

```sh
cargo fmt --check
cargo clippy --all-targets --locked
python3 -B scripts/verify-wire-contract.py
cargo build --release --locked
```

The Python check requires the full source checkout and Python 3.9+. It reads the
method registry, schemas, events and selected wire identifiers without starting a server.

Run Rust tests in an isolated development environment
with private `CARGO_HOME` and `RUSTUP_HOME` paths and no access to the host service manager. On Linux, isolate
`systemctl` and `systemd-run` too. Keep tests away from both real data directories.
Debug builds and test processes require a private test home
(`.cargo/config.toml` sets `CUTEX_TEST_FORBID_REAL_HOME=1`). To run a debug daemon or the tests
against a home of their own, create a directory containing an empty marker file
`.cutex-test-private-home` and point both variables at it:

```sh
(
  set -eu
  unset TETHYS_UNE_HOME CUTEX_HOME TETHYS_UNE_INSTALL_BASE CUTEX_INSTALL_BASE
  unset TETHYS_UNE_MANAGEMENT_URL CUTEX_MANAGEMENT_URL
  HOME="$(mktemp -d "$HOME/core-test.XXXXXXXX")"
  export HOME
  export CUTEX_TEST_PRIVATE_HOME="$HOME"
  touch "$HOME/.cutex-test-private-home"
  cargo test --locked -- --test-threads=1
)
```

A release build accepts `CUTEX_TEST_PRIVATE_HOME` only when `HOME` is the same absolute, marked
directory; otherwise it finds no home. Run a debug `./target/debug/cutex management serve` on its own
port (`--port`) so it never meets an installed daemon. The same processes also refuse the default
ports (24270, 24260, 24670, 24660, 24250): a test home without a bus port of its own gets a free one,
kept in its `config.json`.

### Host and session-store locks

While holding a host authority or session-store lock, keep the work to validation and short writes.
Run network calls, process or runtime lifecycle operations, directory scans, bulk deletion, SQLite
maintenance and retry waits after releasing the lock. Revalidate the decision before committing if
the lock was released in between.

`platform::lock_accounting` tracks held locks on the current thread. Use `check_slow_operation` at a
shared slow entry point or `checked_operation!` at a direct call. Use the existing operation table
when adding a new call site. Debug and test builds panic with the operation and the lock's acquisition
site. Release builds report a rate-limited `cutex-lock-accounting` event and continue. Short SQLite
writes and small file operations keep their normal paths.

The Claude adapter is a Python package with its own tests in `components/claude-runtime/`. The
Kimi Code, DeepSeek Harness and Antigravity adapters are written for Node.js and keep their tests
in their component directories.

Bug reports are welcome as GitHub issues. If TethysUNE Core is useful to you, a star on GitHub helps others
find it.

## Acknowledgements

Built with Codex, Claude, DeepSeek, GLM and Kimi. Product names are trademarks of their
owners; naming them implies no affiliation or endorsement.

Codex agents run on cute-codex, a fork of [OpenAI Codex](https://github.com/openai/codex)
(Apache-2.0). TethysUNE Core uses the Codex 0.154.0 default model instructions unmodified; see
[NOTICE](NOTICE).

## License

Apache License 2.0: see [LICENSE](LICENSE) and [NOTICE](NOTICE). `components/claude-runtime/` is under
the MIT License ([components/claude-runtime/LICENSE](components/claude-runtime/LICENSE)).
