# claude-runtime: the Claude runtime of cutex

`claude-runtime` is the optional cutex component that runs **Claude agents**. It is a small Python
app-server: cutex starts one adapter process per Claude agent and talks to it with the same
app-server protocol subset it uses for Codex agents. The adapter in turn drives the official
**Claude Code** CLI through the official **Claude Agent SDK** (`claude-agent-sdk` on PyPI), with your
own Claude login or an Anthropic-compatible API key.

It is not an Anthropic product and does not replace or modify Claude Code. You need it only if you
want Claude Profiles / Claude agents; Codex-based agents work without it.

## What you need

The SDK 0.2.190 candidate pairs the adapter with its official bundled Claude
Code 2.1.337. The tool-admission PreToolUse hook explicitly blocks
on callback failure. Permission approvals use the SDK's rule type from
`claude_agent_sdk.types` so both native session and workspace approvals can emit
session-scoped rule updates.

If Claude Code reports an unchecked action, the adapter reports a failed turn
with diagnostic code `auto_mode_unchecked`. This can occur in Auto and Plan
mode. The adapter leaves the failed input for the caller to review.

Claude r65 supports forwarded owner images when the host passes
`--external-input-images-sidecar` with a private snapshot binding for the
current thread and generation. The runtime advertises the connected
`externalInputImagesV1` capability once that binding is valid. The controller
can replace the sidecar with `imageSidecarPath` on an authenticated rebind. An older host
can still run this adapter with the existing ExternalInput v1 and v2 protocol.

Private r52 carries r51 plus percent-only per-model compaction settings.
It retains SDK 0.2.180 and bundled CLI 2.1.321.

Private r51 adds one scoped delegation ANSWER turn after an owner Stop, while the
owner's other queued inputs remain held. Scoped or internal interruptions do not
authorize that turn. Task-stop receipts also retain the native stop outcome.

Private r50 adds native subagent scope to the r49 line. A native child completes its assigned
subtask and returns to its parent; it has no independent Cutex session or Director authority.
Foreground and background children can use `agent_list`, `agent_name_history`, `artifact_list`,
`artifact_read`, `service_list`, `delegation_read` (the parent's own delegations), and `owner_pins`
read within their parent's visible scope. The companion backend verifies their live runtime
identity. Every other Cutex call is refused before an execution grant, including communication,
member management, publication, alarms, workflows and service changes.

SubagentStart supplies the child boundary for every role. The general-purpose definition also
hides management tools. Explore, Plan and user-defined prompts remain intact and may still show
those tools: **catalog hiding is best-effort; execution-time refusal is the guarantee.** Parent
Director tools are retained. Passive identity verification creates no model turn or completion
notice. A child from a previous adapter lifetime has no authority after restart.

The SDK, bundled CLI and dependency pins are unchanged; no native Codex rebuild is required.

**claude-r43**: the r42 adapter **0.8.14**, including unread carry-return fixes,
with Agent SDK **0.2.180** and its unmodified bundled Claude Code **2.1.321**.
The standalone CPython and other dependency pins are unchanged. SDK hook
`on_failure` is optional; this adapter retains its existing hook decisions.
An intermediate SubagentStop hook no longer retires a background child that
the hook's own task inventory still reports as running; its terminal task event
closes the child instead. Older hooks without that inventory retain their grace fallback.
Installing/selecting this component applies to new agents; existing sessions
keep their runtime pins.


**claude-r41**: adapter **0.8.13**, Agent SDK **0.2.175**, bundled Claude Code
**2.1.314**. The preset append now goes through `--append-system-prompt-file`
instead of putting its text on the Windows command line. Feature
`systemAppendFile` lets the matching cutex use the same 64 KiB instruction
budget as DSH/Kimi; older component pins retain their previous budget. A normal
200-line / 25 KiB memory index fits, with full AGENTS.md when the combined text
fits. This release combines r38's append-file change with the browser command
and browser script features. Existing sessions keep their pins until explicitly repinned.

With matching cutex, warm runtime relaunches retain the captured MEMORY.md index
for 70 minutes after conversation activity, preserving its system-prefix bytes.
Cold relaunches refresh it; runtime restarts do not extend the idle window.
See [memory relaunch policy](../../docs/MEMORY-RELAUNCH-INDEX.md).

The UTF-8 file is private, written atomically once per thread and replaced at
each runtime start, and stays available until the native process and its children
exit. Explicit thread deletion (including discarded Side chats) removes it.
The Claude preset, prompt digest, resume snapshot and compaction behavior are
unchanged. Foreground native Agent children retain Claude Code's own independent
system prompt, as with the original inline flag; this change does not inject
the parent's append into children. Real CLI tests compare both transports.

Visible-only history item pages remain included
([storage and compatibility](docs/HISTORY_ORDER.md)).

**Browser command surface** (cutex design 059, branch `feat/browser-repl`, needs a fresh
component ID when integrated): `BROWSER_TOOLS` also covers `browser_visit` and the one-tool
`browser`, so their image results keep the browser path; `features.browserCommand` tells cutex
this adapter can be offered the one-tool surface (older pins keep the legacy tools).

**claude-r37** (r276): adapter **0.8.10**, r36 plus the tool gate, same SDK and CLI. A paused
agent (cutex `claude/toolGate/set`) holds its next tool call in the PreToolUse
hook and continues the same turn on resume (`tool_gate.py`, docs/agent-pause.md
in cutex).

The r275 component is **claude-r36**: adapter **0.8.9**, the r35 code plus committed
usage totals (design 058 S2, `docs/USAGE_TOTALS.md`): `thread/tokenUsage/updated` reads
per-thread totals kept by difference instead of re-summing every turn, and adds
`totalRevision`. Existing sessions stay on their pin; only new or explicitly repinned
sessions get r36. The additive tables `usage_turn_totals`, `usage_thread_totals`,
`usage_totals_stale` are coupled to three triggers on `turns`: drop the triggers
together with the tables, or writes by an earlier component fail. r36 also holds the
next input after a turn (`heldByNotification`, up to 10 s) only for a background
task's notification that Claude Code did not fold into that turn: a foreground
task's notification (Claude Code 2.1.314 notifies a foreground Bash command that ran
2 s or more) and a background notification followed by a tool round and a model
request of the same turn no longer arm it (`docs/BUSY_DELIVERY.md`, "Autonomous turns").

The r274.2 component is **claude-r35**: adapter **0.8.8**, Agent SDK **0.2.175**,
and its unmodified bundled Claude Code **2.1.314**. Standalone Python and the
bundled/system CLI selection keep their existing behavior. Installing this new
component does not change any existing session's runtime pin. Compared with r34,
r35 confirms offered input as soon as its exact native context attachment is
read from the bound session transcript, without waiting for the terminal result;
publishes a busy `soon` input's timeline item (wake, notice, delegation result)
when its hook claims it instead of at turn end; and counts background subagent
output from the subagent's own transcript (`tokenUsage.backgroundTotal`).
SDK/CLI dependency pins are unchanged. Build r35 under its new immutable identity.

| | |
|---|---|
| Python | none for a release install: the archive carries CPython 3.13.17. `CUTEX_CLAUDE_PYTHON` remains an explicit override; a source build needs a bootstrap Python 3.11+. |
| Network | none for a release install: the archive carries Python and its hash-locked dependencies |
| Claude Code | claude-r30 release archives bundle the SDK-matched CLI; set `CUTEX_CLAUDE_BUNDLE_CLI=0` only for a CLI-free release build |
| A Codex runtime | selected with `cutex human install-runtime` (install guide). Its `codex` binary is the optional foreground TUI. |
| Disk | about 350 MB per installed version (mostly the Python dependencies) |

### Bundled or system Claude Code

The SDK wheel's MIT metadata does not declare the separately licensed Claude Code binary as MIT.
Anthropic's legal/compliance documentation permits preinstalling the unmodified binary in products
subject to its Commercial Terms and conditions (including keeping built-in authentication available
and having users use their own credentials and pay Anthropic directly). The release owner confirmed
those conditions for claude-r28 / r259 on 2026-10-25; claude-r29 / r260 and claude-r30 / r263 keep the same unmodified,
SDK-matched packaging policy. Consequently the release build defaults
`CUTEX_CLAUDE_BUNDLE_CLI` to `1`: it carries Anthropic's unmodified platform wheel, marks the bundled
executable and needs no second download from claude.ai. Set the flag explicitly to `0` to make a
CLI-free archive; that build requires a system CLI.

Set the global Management setting `claudeCli` to `system` if you prefer a separately installed CLI:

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

Other methods are documented by Anthropic (<https://docs.anthropic.com/en/docs/claude-code/setup>).
Check with `claude --version`. cutex looks for `claude` on PATH and in the installers' default
places (`~/.local/bin`, `~/.claude/local`, `/usr/local/bin`, `%USERPROFILE%\.local\bin`,
`%APPDATA%\npm`). `CUTEX_CLAUDE_CLI=<path>` for the cutex services always wins over the setting.
Changing `claudeCli` reselects the deployment for new agents; existing agents keep their pinned
deployment. Component status reports the selected source and both detected versions.

## Install

From a release install of cutex (managed install, section B of the install guide):

```sh
cutex component install claude-runtime
cutex component status claude-runtime
```

The desktop offers the same as **Install** where a Claude Profile or agent needs the runtime.
cutex takes `component-claude-runtime-<rN>-<platform>.tar.gz` named by the signed manifest of the
cutex release it runs, checks its sha256, unpacks it to
`<install base>/components/claude-runtime/<rN>/` (never changed afterwards; `receipt.json` lists
every file's sha256), and then:

1. checks every unpacked file against `receipt.json`;
2. uses `CUTEX_CLAUDE_PYTHON=<python>` when set, otherwise safely materialises the bundled
   `python-runtime.tar.gz` into `prepared/python/`; archives older
   than claude-r28 keep their host-Python fallback;
3. creates `prepared/venv/` with copies from that interpreter and installs `requirements.lock` from the bundled `wheels/`
   (`pip install --no-index --require-hashes`; output in `prepared/install.log`);
4. imports the adapter and the SDK once with the new venv;
5. probes the bundled CLI and any system CLI, chooses `bundled` by default (`system` when selected),
   finds the TUI binary, picks the Claude login home, writes
   `prepared/deployment.json` (below) and selects it for **new** Claude agents.

If the archive is CLI-free, or `claudeCli` is `system`, and step 5 cannot find that CLI, the setting
update/install reports the missing system CLI. A marked bundled build has no separate CLI installation step. The component also shows
**needs you** when no Claude account is logged in yet (next section).

From a source checkout (install guide, path A), which downloads the pinned standalone Python from
GitHub and vendors the wheels from PyPI first (this build path needs a bootstrap Python 3.11+):

```sh
cutex component install claude-runtime --from-source ~/src/cutex
```

Install base: Linux `~/.local/share/cutex`, Windows `%LOCALAPPDATA%\cutex`.

Versions are kept side by side. Existing Claude agents keep the version they were created with
(as Codex agents keep their natives); a backend update that brings a new `claude-rN` installs it next
to the old one and selects it for new agents only. `cutex component remove claude-runtime` only stops
new agents from using it; `cutex component prune claude-runtime` deletes versions no agent uses.

## Log in

Each Claude agent uses a Claude account: a subscription login or an API key. The default account's
login home is `~/.cutex/claude-home` (Windows `%USERPROFILE%\.cutex\claude-home`); it is kept when
the adapter is updated.

```sh
cutex human claude account list
cutex human claude account login default     # runs the official `claude auth login` for that home
```

Or add an API account (key read from stdin, never as an argument):

```sh
cutex human claude account add work --api --api-key-stdin [--base-url https://…/anthropic]
```

Then create a Claude Profile in the desktop (Settings → Profiles → New profile, kind Claude) and a
Claude agent with it. An agent whose account is not logged in still starts; its first message fails
with an authentication error.

The adapter never reads, copies or refreshes your Claude credentials itself; Claude Code does that in
its own config directory. Your use of Claude through Claude Code stays subject to Anthropic's terms
for your plan.

## `deployment.json`

The selected runtime is `~/.cutex/runtime/claude/deployment.json`. The component install writes it
for you; to point cutex at a runtime you assembled yourself, write the same five absolute paths into
a file and select it with `cutex human claude install <file>`:

```json
{
  "python": "/home/me/.local/share/cutex/components/claude-runtime/claude-r30/prepared/venv/bin/python",
  "adapter_source": "/home/me/.local/share/cutex/components/claude-runtime/claude-r30",
  "claude_cli": "/home/me/.local/share/cutex/components/claude-runtime/claude-r30/prepared/venv/lib/python3.13/site-packages/claude_agent_sdk/_bundled/claude",
  "claude_home": "/home/me/.cutex/claude-home",
  "tui_binary": "/home/me/.local/share/cutex/natives/0.160.0-r52.2/codex"
}
```

| Key | Must be |
|---|---|
| `python` | an existing Python whose environment has the runtime dependencies installed (Windows: `…\venv\Scripts\python.exe`) |
| `adapter_source` | a directory with `src/cute_claude/__main__.py` and `scripts/connect_tui.py` (this directory, or an unpacked release archive) |
| `claude_cli` | the official Claude Code executable |
| `claude_home` | an existing directory: Claude Code's config dir (`CLAUDE_CONFIG_DIR`) of the default account; inside the cutex home for an independent instance |
| `tui_binary` | the cute-codex `codex` binary. Only `cutex human claude attach` (foreground TUI) runs it, never headless agents or the desktop, but the file must exist |

No other keys are accepted. Every Claude agent keeps a copy of the deployment it was created with.

## Foreground TUI

`cutex human claude attach <agent>` opens the cute-codex TUI on a running Claude agent through
`scripts/connect_tui.py` (authenticated loopback WebSocket; no unauthenticated fallback). The desktop
does not need it.

## Development

```sh
cd components/claude-runtime
python3 -m venv .venv && . .venv/bin/activate
python -m pip install -r requirements-tested.txt
python -m pytest -q
```

The tests use a fake SDK and fixture processes; they never call a model or read a login. The offline
mock backend needs no Claude at all:

```sh
python -m cute_claude --mock --workspace "$PWD/demo-workspace" --state-dir "$PWD/.state" --listen stdio://
```

### Component release gate

On each target platform, run `python scripts/test_component.py` from this directory
with the candidate SDK and test dependencies installed. The script runs the full
adapter pytest suite first. It then sets `CUTEX_TEST_CLAUDE_CLI` to the candidate's
bundled binary and requires `tests/test_subagent_resume_native.py` to pass. Pass
`--claude-cli /path/to/candidate/claude` if the release uses a separate executable.
The native test uses two private sessions and a loopback fake model. It checks
peer rejection, same-session continuation, continuation after restart and usage
attribution. It needs no credentials.

### Native subagent continuation

The subscription adapter enables continuation of completed direct subagents by
default. Set `CUTEX_CLAUDE_SUBAGENT_RESUME=disabled` in its launch environment and
restart the adapter to hide `SendMessage` and restore the r70 tool guidance.
`--subagent-resume enabled|disabled` takes precedence over the environment.
Personal Assistant sessions and Personal Assistant agents always exclude
`SendMessage`. After a history rollback, start a new subagent with `Agent`.

Release archive: `bash components/claude-runtime/build.sh <linux-x64|windows-x64|darwin-arm64> <rN> <out-dir>`.
It defaults to the self-contained Python+CLI variant (`CUTEX_CLAUDE_BUNDLE_CLI=1`). Prefix the
command with `CUTEX_CLAUDE_BUNDLE_CLI=0` only when a CLI-free archive is required. The command
writes `component-claude-runtime-<rN>-<platform>.tar.gz` (the shipped source, pinned
python-build-standalone `install_only_stripped` payload (safely extracted on the target), licence notices, `wheels/` and
`requirements.lock`), `SHA256SUMS-component-claude-runtime-<platform>`
and `BUILD-INFO-component-claude-runtime-<platform>.json`. The component version is `version` in
`component.json` and must equal `release` in `src/cute_claude/features.json` (the build fails
otherwise). A version is published once and never changes: bump both whenever a shipped file or a
pin in `requirements-runtime.txt` changes. A new `claude-agent-sdk` pin also needs every platform
wheel's sha256 and the CLI-free sdist's sha256 in `scripts/vendor_wheels.py`. Standalone-Python assets, byte sizes and sha256 values are pinned in
`python-build-standalone-assets.json`; `CUTEX_PBS_CACHE` can name a verified asset or cache directory.

Release builds (`Build binaries`) package linux-x64 and windows-x64 only: there is no darwin cutex
release whose signed manifest could name a darwin-arm64 archive. On macOS (Apple silicon) build and
install it from a checkout: `cutex component install claude-runtime --from-source <checkout>`. A
signed release without a package for the host's platform answers `component_no_platform_package`.

Protocol notes: [docs/BUSY_DELIVERY.md](docs/BUSY_DELIVERY.md) (busy wakes and delegation results).

### Model, effort and fast mode while a turn runs (features `liveModelEffort`, `compactionModels`, claude-r24)

On Claude Code 2.1.295 or newer (`claude --version`, the model catalog's probe), `thread/settings/update`
changes model, effort and fast mode on the running Claude Code, also while a turn runs. The adapter sends
`set_model` and the `apply_flag_settings` control request (`effortLevel`, `fastMode`). On 2.1.330,
2.1.331, and 2.1.337, a request that changes both model and effort during a turn saves the pair and
returns `appliesOn: "nextTurn"`. The running turn keeps its current pair. On its successful or
interrupted terminal result, the adapter submits the new pair to the same connection. If the turn
fails, the adapter waits until any same-turn recovery has finished. Any later adapter input waits
for the native acknowledgment. Claude Code can start a background-task wake
independently before it acknowledges that control request. The adapter cannot change the settings
of a wake that already started. If the control fails, the adapter tries to replace the child using
the saved pair. A resumed connection also starts with the saved pair.

`claude/model/status` and the `modelObservation` in runtime status expose `requestedModel` and
`requestedEffort` for the saved choice, `effectiveModel` and `effectiveEffort` for the connected
child, and `appliesToNextTurn` while a switch is pending. Effective values are null while the
runtime is offline. A null effort on a connected runtime means Claude Code chooses the default.

On an older or unknown CLI, or while `CLAUDE_CODE_EFFORT_LEVEL` pins the effort, an effort or fast
mode change replaces the idle child and is refused while busy (-32009).

Auto-compaction per model: cutex passes the profile's table (`claude-compaction-models.json`) in
`CUTEX_CLAUDE_COMPACTION_MODELS` = `{"<model id>": {"window", "percent"}}`. A model's entry is set
when Claude Code starts (`CLAUDE_CODE_AUTO_COMPACT_WINDOW` / `CLAUDE_AUTOCOMPACT_PCT_OVERRIDE`) and on
every model switch: through `apply_flag_settings` `env` on a live CLI, or by replacing the idle
child. Models without an entry use the profile-wide values; with none, Claude Code decides.

Behaviour checked against the real CLIs and the evidence: `src/cute_claude/live_settings.py`, and
`tests/test_live_settings_native.py` (opt-in, `CUTEX_TEST_CLAUDE_CLI`, fake loopback API).

### Cutex tools that hold for the owner (feature `approvalWait`, claude-r16)

cutex writes `approvalWaitSecs` into the cutex MCP descriptor for an adapter declaring
`features.approvalWait`. The adapter then runs each cutex façade call with
`CUTEX_MCP_APPROVAL_WAIT_SECS` and `CUTEX_MCP_TURN_ID` (the calling turn), so a gated
`service_register` / `service_update` / `agent_create` / `member_replace` holds on the Agent Bus for
the owner's decision, and gives those tools `approvalWaitSecs + 30` seconds instead of `--tool-timeout`.
`delegation_wait` always gets 150 s. Without `approvalWaitSecs` nothing is set and the façade answers
`approval_required` at once (cutex `docs/agent-tool-security.md` §7.1).

### Background subagents (feature `backgroundSubagents`, claude-r23)

`Agent` / `Task` with `run_in_background: true` (or without the argument) now runs in the background
past its turn, so the main agent stays free to read the owner's messages. The child's tools are
admitted by its agent id. Since r50, the explicit read-only cutex tool set is allowed within the
parent's visible scope; other cutex tools, nested background subagents, questions to the user and
approvals are refused in it (under full access a safety check becomes a safety block on the origin turn). Its
transcript stays open until the task ends; `claude/tasks/stop` stops it. A finished, failed, stopped
or lost one (and a main-agent background shell command, at most one notice a minute) adds
`notifyParent` to `claude/task/updated`, which cutex delivers as one "Claude Task" message to the
agent. Its usage is added to the origin turn. Claude Code's own invisible notification turn stays
without tools. Details: docs/BUSY_DELIVERY.md, "Background subagents" and "Claude Code's
notification turn".

### Context usage while a turn runs (claude-r22)

`thread/tokenUsage/updated` follows each assistant message that brings new usage, not only the turn's
terminal result, so the context ring moves during long turns. Claude Code reports the context window
only with the result (`model_usage`) or the idle context read, so the mid-turn updates carry the
thread's last known `modelContextWindow` instead of null (none before the thread's first report since
the adapter started).

### Side chats and busy forks (features `sideChat`, `forkWhileBusy`, claude-r21)

A Side chat (cute-codex `/side`; cutex `docs/SIDE-CHATS.md` "Claude agents") is a temporary
conversation that sees the agent's context through a finished turn but never writes into it.
`claude/side/open {threadId, anchorTurnId?, lastTurnId?, model?}` copies the agent's native transcript
through that turn with the official SDK's `fork_session(up_to_message_id)` (read-only on the source:
no session lease, the running runtime is neither closed nor interrupted, a running turn is left out)
and binds the copy to a hidden thread (property `side`, not in `thread/list`) with the agent's model,
effort, permission mode and instructions. Its turns run like any thread's, in their own Claude Code
process. The Side inherits the agent's system prompt record (see "A changed system prompt reaches
resumed sessions" below), so it sends the agent's system prompt (and shares its prompt cache); the Side instructions and boundary are two text
blocks before the first Side message, not shown in the Side timeline. `claude/side/list|read|send|
interrupt|respond|close {threadId, chatId, ...}` answer cutex's Side snapshot (`events`,
`pendingRequests`, `revision`, long-poll `afterRevision` + `waitMs` up to 25 s); refusals carry the
cutex code in `error.data.code`. The Side's notifications and approval requests go to a private
in-process peer: never to the agent's subscribers, cutex's observer or `/v2/approvals`. `close`
deletes the hidden thread and its native copy; `claude/runtime/close` of the agent and
`claude/server/shutdown` close its Side chats first. State is in memory: a restart loses it and the
next Side request deletes leftover hidden threads.

`thread/fork` / `claude/thread/fork` of a busy thread (a running turn, queued inputs or notes) used to
fail with "interrupt the active turn …" / "finish or explicitly clear queued inputs …". It is now made
from the live transcript the same way (no close, no lease; the running turn and the queue are left
out; `lastTurnId` of a running turn is refused with `data.code: turn_in_progress`), and the receipt has
`sourceRuntime: null, sourceRuntimeUntouched: true`. An idle thread is forked as before (its runtime
is closed and restarted around the copy). Both wait up to 3 s for the kept turn's last message to
reach the transcript and refuse with `data.code: native_transcript_behind` (retry) rather than guess
where a just-started turn begins. Opt-in real-CLI check against a loopback model:
`CUTEX_SIDE_FORK_NATIVE_SMOKE=1 python -m pytest -q -s tests/test_side_fork_native.py`.

### A changed system prompt reaches resumed sessions (claude-r21)

Claude Code records a session's system prompt on its first request and sends that record on every
later request and resume, even when a later launch passes another `--append-system-prompt`, until a
compaction (`systemPromptSnapshot`, SDK `system_prompt.snapshot`, on by default; bundled CLI 2.1.299).
So a new `# Cutex` harness, AGENTS.md / memory text, runtime-limits note, no-exec note, auto-mode note
or thread instructions never reached an agent whose session had started before the change. The adapter
now keeps the SHA-256 of the `append` the session recorded (thread property `systemPromptRecord`; set
when a new session starts and after each compaction, which re-records the launch prompt). A resume
with the same `append` keeps the snapshot (same prompt-cache prefix); a resume with another `append`,
or of a session started before this change (no record), runs with `snapshot: false`: Claude Code
renders the prompt fresh on every request, as before snapshots existed. The first request after a
change therefore misses the prompt cache once; such a session stays without a snapshot until its next
compaction (or until the text is back to the recorded one). Forks, reverts and Side chats copy the
record with the thread properties. Opt-in real-CLI check against a loopback model:
`CUTEX_SYSTEM_PROMPT_NATIVE_SMOKE=1 python -m pytest -q -s tests/test_system_prompt_native.py`.

### Foreground subagents only (claude-r21; replaced in claude-r23)

Every Agent / Task call had to pass `run_in_background: false`; leaving it out was refused too, because newer
Claude Code runs a subagent in the background by default. A background subagent's later turns had no
adapter input, so they could not use tools once the parent turn ended. claude-r23 admits them (above).

### Inputs wait for a turn Claude Code started by itself (claude-r21)

When a background command finishes, Claude Code starts a turn by itself. A cutex input that arrived
while that turn was still streaming used to be submitted at once and was then credited with the rest
of that turn and its result (wrong reply, early completion). It now waits until that turn ends: its
result, 3 s without a frame of it, or at most 120 s (docs/BUSY_DELIVERY.md, "Autonomous turns").
Interrupting or closing does not wait.

### Large tool results (claude-r20)

A single message from Claude Code may be up to 64 MiB (the SDK's `max_buffer_size`; its default is 1 MiB). Before,
a tool result over 1 MiB, typically a screenshot or a large file read, ended the turn with
`SDK receive failed (CLIJSONDecodeError)`.

### Auto mode and cutex approvals (claude-r19)

When a thread's Claude permission mode is `auto` (desktop 「自动」) as its Claude Code session starts,
the runtime-limits note in the preset system prompt append also says that this mode only covers Claude
Code's own tool permissions: cutex approvals (managed and persistent services, delegation reviews,
browser grants, other cutex tool approvals) still go to the owner, and such a call may wait for the
decision. The note follows the mode the session started with; a switch while it runs changes Claude
Code's permission mode at once but not the prompt until the session's next start.

### Steers after an interrupt, runtime limits note (claude-r18)

An owner `turn/interrupt` drops the running turn's unread steers when it is requested, not only when
the turn ends `interrupted` / `failed` (claude-r17): the client resends them (desktop interrupt &
send), so a PostToolUse before the abort lands, or a turn that completes anyway, never delivers them
a second time. A failed interrupt request puts them back. Steers with images are dropped the same way.
The preset system prompt append now ends the host text with a short runtime-limits note: background
subagents are refused (use foreground ones), and a turn Claude Code starts by itself when a background
shell command finishes cannot use tools and is not shown (docs/BUSY_DELIVERY.md, "Autonomous turns").

### Hooks and auto memory (claude-r17)

With the profile's command execution off (`--allow-exec` not given) the adapter's flag settings
(`--settings`, also the live `apply_flag_settings`) carry `disableAllHooks: true`, so hooks from the
project / user settings sources, skill or agent frontmatter and plugins, and a statusLine command,
never run; with exec on hooks behave as before. The adapter's own hooks are SDK callbacks registered
through `initialize` and keep running (verified against Claude Code 2.1.289). Claude Code's built-in
auto memory is off for every Claude agent (`CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`), not only when a
settings source is on.

### Turns cut off by a stop or restart (claude-r16)

`claude/runtime/close` (cutex Offline / Restart runtime / profile switch / archive) interrupts a running
turn first, like cutex's `turn/interrupt` before a Codex runtime stops: the turn ends `interrupted`,
its open tool calls closed, and the terminal events reach subscribers before the close returns. Only an
interrupt Claude Code confirms within `interrupt_timeout` claims that; otherwise the turn ends `failed`
(outcome uncertain) as before. A turn the previous adapter process left running (killed, crashed) is
settled on the next start: `interrupted`, every open item closed (`failed`), its input `uncertain`, the
queue paused; the settling `item/completed` / `turn/completed` / `thread/status/changed` events are sent
to each peer that resumes the thread (`thread/resume`) until the thread's next turn starts.

### Protocol: safety checks under full access (feature `safetyGrants`)

Under full access (`bypassPermissions`) Claude Code still calls the permission callback for safety
checks no rule can skip (an `rm` on a possibly empty variable, an `rm` inside an unparsable `sh -c`).
The adapter never sends these to a human and never waits:

1. It declines the call with Claude Code's reason and a hint (rewrite with a literal path or
   `${VAR:?}`, no `rm` inside `sh -c`; if the exact command is truly necessary, do not retry or work
   around it: stop, explain it to the owner and end the turn). The tool row ends `declined`.
2. It records a *safety block* and emits `thread/safetyCheck/blocked {threadId, turnId, itemId, block}`.
3. A grant (`thread/safetyCheck/grant`) allows the next call with the same tool and significant input on
   that thread within 30 minutes, once (`Bash`: the `command`; other tools: the input minus
   `description`); the block then turns `used` (`thread/safetyCheck/updated`). Anything else is declined
   as in step 1.

| method | params | result |
|---|---|---|
| `thread/safetyCheck/list` | `{threadId, state?}` | `{data: [block]}` |
| `thread/safetyCheck/grant` | `{threadId, blockId, decidedBy: {kind: "owner", id?}}` | `{block}` |
| `thread/safetyCheck/dismiss` | `{threadId, blockId, decidedBy: {kind: "owner", id?}}` | `{block}` |

`block` = `{blockId, threadId, turnId, itemId, toolName, toolInput, command, reason, source, state
(blocked | granted | used | dismissed | expired), blockedAt, decidedAt, decidedBy, expiresAt, usedAt,
grantSeconds}`. Only a connection that declared `claudeInteractiveApprovals` may grant or dismiss, and
only with `decidedBy.kind == "owner"` (else `data.code` `owner_required`); a decided block answers
`safety_block_closed`, an unknown one `safety_block_not_found`. Blocks and grants are stored in the
state database (`safety_blocks`), so a grant survives an adapter restart and is still used only once.
cutex exposes the decision to the owner only (capability `claude-safety-grants`, cutex
`docs/SAFETY-GRANTS.md`).

## License

MIT, see [LICENSE](LICENSE). The vendored wheels are third-party packages under their own licenses
(each wheel carries its license in its `.dist-info`). The default release build
(`CUTEX_CLAUDE_BUNDLE_CLI=1`) carries the official platform SDK wheel and its unmodified Claude Code
binary subject to Anthropic's separate Commercial Terms and documented product-preinstallation
conditions. `CUTEX_CLAUDE_BUNDLE_CLI=0` instead builds the MIT SDK source without the bundled CLI.

## claude-r45

This component combines r43's SDK 0.2.180 and unmodified bundled CLI 2.1.321, CPython 3.13.17, and background TaskStarted identity/usage fixes with the r282 safetyGrantReadWindow and owner-carry receipt fixes. A safety grant notice starts its 30-minute window at the first persisted read, bounded by two hours from approval. Registered/offered stages are not read receipts. The new capability is explicit; existing pinned sessions keep their selected runtime.

## Transient failures (claude-r47)

Adapter 0.8.15 retains r45's UTF-8 stdio framing and uses the same pinned SDK and
unmodified CLI. A CLI `server_error` alone does not establish HTTP 500. Recognized
connection failures carry `httpConnectionFailed` with a null HTTP status; verified
HTTP statuses and overload errors have separate classifications. Error details retain
only an allowlisted category, verified status and strictly validated request ID.
Provider prose, credentials, URLs and request content are not retained in diagnostics.

Subscription mode keeps native `CLAUDE_CODE_MAX_RETRIES=0`. The adapter can retry
an explicitly failed, silent input at most twice, after a one-second then two-second
floor with positive jitter. Eligible failures are ECONNRESET, ENOTFOUND, ETIMEDOUT,
verified 5xx and explicit overload. A terminal native result is required. Any model
content, tool attempt, context receipt, hook activity, uncertain outcome or configured
hooks in loaded user/project settings prevents this fallback. Merely loading project
settings without hooks does not disable it. These barriers remain set for
the entire turn, including the wait. Cancel interrupts the wait. A provided
Retry-After is respected; if it exceeds the bounded wait, no retry is made. The SDK
normally omits HTTP headers, so the fixed floor applies when Retry-After is absent.

The CLI has already saved the failed input, so each retry sends only a fixed short
continuation, with no attachments or prepended notes/Side blocks. The original prompt
and images remain once in native history, including during refresh-lock recovery.
A silent turn may still incur up to three complete request charges: absence of output
does not imply absence of billing, and image/history input can be charged each time.

This is a guarded same-turn fallback, not a native HTTP retry. It does not replay a
turn after output or tool execution. Authentication, bad requests, 429 and subscription
usage-window failures do not trigger it. API accounts retain the CLI's existing retry
budget of three with no adapter retry layered on top. The unmodified CLI can perform
its own recovery inside one query (including generic HTTP 400 recovery with its
retry budget at zero); the adapter cannot suppress those internal requests.


## Queue preservation (claude-r49)

Adapter 0.8.16 supersedes r47's silent retry policy above. A proved pure transport
failure with no output or tool effects retains the same input ID, FIFO position,
payload and logical turn. Probes wait 10/30/60 seconds, then 120–300 seconds with
jitter; after one hour of continuous outage they slow to 15–30 minutes. Longer
Retry-After is respected. Empty failures never close the gate or
consume the three-failure guard budget. When connectivity returns the same input
continues automatically before later queued inputs. Consumed failures have a
separate guard; uncertain effects and auth/configuration errors keep their holds.

The original text, images, notes and Side blocks enter native history once.
Proved terminal failures use a fixed continuation without attachments or notes;
only a proved pre-submission failure can send the original input for the first
time. Pure probes do not spend the two-query tool-checkpoint recovery budget.
Current-writer receipts bind the input/turn/session, owner/process generation,
SDK arrival revision, terminal error UUID and native history tip metadata. They
are checked before activation and again before stdin; processed new activity
cannot silently refresh old proof. Dispatch state is durable before native query.

The first retained input lazily promotes the private adapter database writer
schema to 3. Older adapters reject it because they cannot interpret an existing
logical turn with a queued input. Normal startup leaves schema 2 unchanged; r49
reads schemas 1, 2 and 3. When no retained-input retry rows remain, finishing a
turn or opening the store lowers the schema back to 2, so an older adapter can
open it again. A retained turn keeps schema 3 until resolved. No manual database
changes are needed. Restart preserves
the queued input and resumes its probe after the new native owner holds the lease,
the prior child is confirmed gone, the exact empty native parent chain is verified,
and the daemon explicitly replays an open tool gate. Ordinary reads do not activate
work. Stop, a replayed pause or changed dispatch wins the verification race. A
boolean or an uncertain query alone never authorizes replay.

The matching desktop shows a yellow network retry notice and next-at countdown,
with owner Retry now and Stop actions. Director Resume-now also reaches the native
backoff while preserving explicit owner/project pauses. Stop ends this input and
pauses the queue; discarding only one item and continuing the next is a follow-up.
No failed row or fake completion is emitted during automatic retry, and earlier
request usage remains recorded.

Checkpoint accounting guards known pending effects, but cannot prove that every
background subagent or `run_in_background` process has stopped. It does not provide
semantic deduplication for similar actions submitted under fresh tool IDs.
