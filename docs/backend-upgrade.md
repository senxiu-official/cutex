# TethysUNE Core upgrades (capability `backend-upgrade`)

How a TethysUNE Core installed from a signed release updates itself: `tethys-une-core upgrade …` on
the host, or the desktop's **Settings › Updates › Host backend updates** tab (the other tab,
**Desktop updates & diagnostics**, updates the desktop app itself). Existing `cutex upgrade` scripts
still work. The short command shown at installation is optional and skipped on name conflicts.
Code: `src/upgrade/`, `src/management/v2/upgrade_api.rs`; schema export `upgrade`
(`src/management/v2/schema/export/upgrade.json`).

**Only managed installs are changed.** Everything that changes something requires a *managed
install* (`<base>/install.json`, written by `tethys-une-core service install` or, when the release
carries it, the bootstrap installer) that the running executable belongs to
(`<base>/releases/<r>/cutex`, `<base>/current/cutex`, `<base>/bin/cutex.exe`, or a verified
`TETHYS_UNE_INSTALL_BASE`). A hand-deployed daemon is `managed: false`; every mutation answers
`409 upgrade_blocked {reason: "unmanaged_install"}` and the scheduler never runs. An unmanaged
daemon reads no layout at all (status and settings are built in memory; there is no stand-in base
such as a temp dir, which another local user could seed with an `install.json`).

**Release file records.** A signed manifest only names each platform archive's sha256. Right after
unpacking a verified archive, the stager writes `upgrade/release-files/<release>.json` (private):
the sha256 of the unpacked `cutex` / `cutex-mcp`, the manifest's sha256 and the archive's sha256
(`tethys-une-core service install` records the release it installs the same way). Before any
release executable is started (the preflight probes, the apply / rollback runner, and the release a
rollback switches to) the executable must match its record, the record must match the release
dir's `manifest.json`, and for a staged release that manifest's signature must verify and name the
recorded archive. Otherwise the preflight check `integrity` fails, or the run fails with
`release_unverified`. A release dir without a record is re-checked against the signed archive by
`tethys-une-core upgrade stage <release>`.

## 1. Install layout and services

Upgrades keep the verified base, including legacy `cutex` directories, and the existing
[data directory](INSTANCES.md). On fresh installs the program base is
`$XDG_DATA_HOME/tethys-une-core` for an absolute XDG data home, otherwise
`~/.local/share/tethys-une-core` on Unix, or `%LOCALAPPDATA%\tethys-une-core` on Windows. An
explicit `--base` takes precedence over `TETHYS_UNE_INSTALL_BASE`. Only an unset new key falls back
to `CUTEX_INSTALL_BASE`. Empty means no override. Use absolute paths. Invalid paths and conflicting
installations need investigation before proceeding.

The full and legacy commands share one program pair and one service group. Use
`tethys-une-core service status` to identify it. Keep both executables from the same release. Do
not rename them, identify a service by filename alone, or enable a second group when upgrading. A
conflicting registration needs review before any changes.

```text
<base>/
  install.json
  releases/<release>/cutex[.exe], cutex-mcp[.exe], manifest.json(+.minisig), manifests/default.json
  natives/<version>/codex-app-server, codex-code-mode-host, codex, schema json
  components/<name>/<version>/        optional components (components/README.md)
  current -> releases/<release>       Linux (units run current/cutex)
  bin/cutex.exe, bin/cutex-mcp.exe    Windows (rename-swapped copies; the old ones kept as *.old-<release>)
  run/                                Windows: supervisor.json, supervisor-control.json, supervisor.lock, cutex-supervisor.xml
  staging/                            downloads and unpacking
  upgrade/settings.json, state.json, history.jsonl, upgrade.lock, cache/, release-files/<release>.json, runs/<runId>/{run.json, runner.log, backup/, displaced/}
```

`tethys-une-core service install [--base DIR] [--unit-dir DIR] [--channel release|main] [--no-start] [--dry-run] [--force]`
copies the running `cutex` + `cutex-mcp` into `releases/<label>/` (label = build release, else
`dev-<commit7>`), points the services at it and writes `install.json`. `--channel` defaults to the
build's channel. `tethys-une-core service uninstall [--dry-run]` removes units / task only (never
releases, state or the data directory; `install.json` is renamed to
`install.json.uninstalled-<UTC time>`). `tethys-une-core service status` prints the record and
unit / supervisor state.

- **Linux**: new installations use the systemd user units `tethys-une-agent-bus.service` and
  `tethys-une-management-api.service`; existing installations may keep `cutex-agent-bus.service`
  and `cutex-management-api.service`. Managed units carry a marker comment on the first line (a
  unit without the marker is refused unless `--force`), `Restart=on-failure`,
  `Environment=CUTEX_SERVICE_MANAGER=systemd` and the install base. Both units set
  `KillMode=process` and `TimeoutStopSec=30`, so the agent runtimes the daemons started (Codex
  app-servers, Claude adapters with Claude Code and their tools, which live in that unit's cgroup)
  survive a daemon restart. Older units set this on the Management API only, so stopping the bus
  killed the runtimes it had started: the upgrade runner's stop and
  `tethys-une-core human service stop|restart` of the bus first add `KillMode=process`
  (+ `TimeoutStopSec=30`) to a bus unit that carries the marker and sets no `KillMode`, then run
  `systemctl --user daemon-reload`, so that very stop already keeps them;
  `tethys-une-core service install` writes the new text. With `--unit-dir` the units are only
  written (no `systemctl` at all). A hint to run `loginctl enable-linger <user>` is printed when
  `Linger=no` (without it the services stop at logout). The default service clears both
  `TETHYS_UNE_HOME` and `CUTEX_HOME` while keeping the OS home.
- **macOS** does not support fresh managed backend installations of 0.3.2 or later: these need the
  official bootstrap installer to verify the release archive, and it is available only for Linux
  x64 and Windows x64. The experimental launchd templates still start `current/cutex` and use the
  labels `dev.tethysune.agent-bus` and `dev.tethysune.management-api`; existing labels include
  `dev.cutex.agent-bus` and `dev.cutex.management-api`.
- Unit / task names are recorded in `install.json` (`busUnit`, `managementUnit`, `taskName`); the
  runner, `status` and `uninstall` use the recorded names.
- **Windows**: new installations use a per-user Task Scheduler task `\TethysUNE\tethys-une-supervisor`
  (existing installations may keep `\Cutex\cutex-supervisor`; LogonTrigger for the user,
  InteractiveToken, LeastPrivilege, no time limit, restart on failure) running
  `bin\cutex.exe service run`: a small supervisor inside the backend that starts / restarts the bus
  and management (with `CUTEX_SERVICE_MANAGER=cutex-supervisor`), is controlled through
  `run/supervisor-control.json` (`{seq, desired: running|stopped|exit}`) and reports
  `run/supervisor.json` (children, PIDs, creation times, `ackSeq` once the desired state is
  reached). Stopping kills only the two daemon PIDs, so native children survive. A restarted
  supervisor adopts running daemons by PID + creation time. The task principal is the user's SID
  (`whoami /user`). `tethys-une-core service install` refuses a host where a `runtime-host`
  endpoint is published for the user (another supervisor runs the daemons) unless `--force`. The
  desktop may start the task (`schtasks /Run /TN <recorded-task-name>`) when management is down.
  `tethys-une-core human service` (TUI services page) on Windows uses, in order: a published
  runtime-host, an explicit `windows_service_controller` in `config.json`, then the supervisor of
  the managed install (Start = `schtasks /Run` when no supervisor runs, then `desired: running`;
  Stop / Restart act on both daemons). On Linux it controls the unit names recorded in
  `install.json`.
- **Notifications** (cutex 0.1.1+): neither manager starts a separate `tethys-une-core notify run`.
  `management serve` of a managed install (`TETHYS_UNE_INSTALL_BASE` or the executable's layout has
  `install.json`) embeds the notification worker: the state collector behind
  `/v2/notifications/states` and the webhook outbox. It takes the same worker lock as
  `tethys-une-core notify run` (`<home>/notifications/outbound.lock`), retrying every 30 s, so a
  host that also runs `tethys-une-core notify run` delivers each notification once (whoever holds
  the lock delivers). `TETHYS_UNE_NOTIFY_WORKER=embedded|off` (legacy `CUTEX_NOTIFY_WORKER`) forces
  it on or off for any `management serve`. Hand-deployed hosts (no `install.json`) keep their own
  `tethys-une-core notify run` service. An existing managed install gets the worker with the next
  backend update (same units / task, new binary). `tethys-une-core service status` reports
  `notificationWorker`.

`/v2/host` carries `serviceManager: {kind: systemd|launchd|cutex-supervisor|runtime-host|none, unit, managedInstall}`
and `runtimes` (owner only, else null):
`{native: {selected, latest, inUse: [{release, version, agents, selected, missing}]}, claude: {selected, inUse}, unpinnedAgents}`.
`cutexBuild.channel` is `release` or `main` (`stable` → `release`, `dev` → `main`).

### Bootstrap installer (when the release carries it)

When a release carries a signed bootstrap installer (`cutex-bootstrap-windows-x64.exe` /
`cutex-bootstrap-linux-x64`), it sets up a managed TethysUNE Core on a host that has no backend
data, and upgrades the backend on an older managed install that uses the `release` channel when that
upgrade can be rolled back. It refuses a one-way upgrade before changing anything, and every upgrade
from 0.2.x to 0.3.1 is one-way: update such a host in the desktop (type the release name to confirm)
or with `cutex upgrade apply --confirm-one-way 0.3.1`. It runs on Windows x64 and on Linux x64
with systemd user services. A fresh install does not include the Codex runtime or the optional
components. It refuses a host that has backend data but is not a managed install.

## 2. Release source and signatures

```text
<source>/channel-<channel>/channel.json(+.minisig)  {schema: "cutex/channel/v1", channel, sequence, release, tag?, manifestSha256, publishedAt?}
<source>/cutex-<release>/manifest.json(+.minisig)   {schema: "cutex/release-manifest/v1", channel, sequence, publishedAt, notes{en,zh-CN},
                                                     cutex{release, commit, capabilities{added,removed}, migrations[{id,class,since,notes,newStores}],
                                                           upgradeFloor?, artifacts{linux-x64|windows-x64: {tag?, name, sha256, size}}},
                                                     native?{version, commit, nativePatchCommit?, artifacts{…}}, components?{<name>: {version, artifacts{…}}},
                                                     desktop{minCommit?, branch?}, mode: reload|full, packageRunRecommended}
<source>/<tag>/<name>.tar.gz                         cutex archive: cutex[.exe] + cutex-mcp[.exe] at the root
                                                     (+ LICENSE, NOTICE, THIRD_PARTY_NOTICES.md)
```

The stager unpacks every regular file of an archive and requires only the executables it names
(cutex: `cutex` + `cutex-mcp`; native: app server, code-mode host, schema), so files next to them,
such as the license files, land in `releases/<release>/` / `natives/<version>/`.

From 0.3.0 the official source is `https://github.com/senxiu-official/tethys-une-core/releases/download`
(GitHub release assets). Older clients reach 0.3.1 through the legacy release channel. Signed tags,
asset names (including `cutex-0.3.1-<platform>.tar.gz`), schemas and verification keys keep their
original identities. Explicit custom sources stay selected. A signature failure stops the update. Do
not switch repositories to bypass verification.

`tethys-une-core upgrade config --source` accepts an https URL, a loopback `http://` URL
(`127.0.0.1`, `localhost`, `::1`) or an absolute directory (for mirrors and tests). Archives are
`.tar.gz`. Only regular files and directories are unpacked; absolute paths, `..`, drive prefixes,
links and device entries are refused; sha256 + size are checked before unpacking.

**Signatures**: minisign (Ed25519; legacy `Ed` and prehashed `ED` with BLAKE2b-512; trusted comment
verified). Public keys are compiled in: `src/upgrade/keys.rs` `EMBEDDED_PUBLIC_KEYS` (the release
key and an offline spare for rotation), plus `CUTEX_RELEASE_PUBKEYS` (`;`-separated) at build time,
for a fork that signs its own releases with
`minisign -S -s <key> -m manifest.json -t "cutex <release>"` (the same for `channel.json`). A build
with no key at all fails closed on check / stage (`503 no_trusted_keys`) and reports an empty
`trustedKeys`.

## 3. Classification

Migrations of the target manifest with `installed < since <= target`; the class is the maximum
(`reload-safe < rollback-safe < one-way`). Mode is `full` when any migration is not reload-safe,
when the release brings a native version this host does not select, or when the manifest says
`full`; otherwise `reload`. `upgradeFloor` above the installed release →
`409 upgrade_blocked {reason: below_floor}`. A one-way apply needs `confirmOneWay = <release>`
(else `409 one_way_unconfirmed {migrations}`) and is never rolled back automatically.

## 4. Apply run

`check` → `stage` (download, verify, unpack into `releases/<r>/` and `natives/<v>/`, preflight
checks `integrity`, `version` (`--version` must show release + commit), `selftest`
(`upgrade selftest --json` of the NEW binary must answer `{"ok": true}`: read-only checks of
`config.json`, `accounts.json`, the session store), `native` files, `disk` space,
`rollbackTarget` present) → `apply`. `upgrade selftest`, `upgrade run`, `upgrade status`,
`upgrade history` and `service status` skip the one-time startup migrations, so a staged binary
never migrates the live home before it is activated; the new daemon migrates when it starts.

`apply` validates everything first (nothing changes on a refusal), records the run (`queued`) and
starts the TARGET release's binary detached as `tethys-une-core upgrade run <runId>` (Linux with
systemd: `systemd-run --user --unit=cutex-upgrade-<runId>`, otherwise a new session / detached
process),
which holds `upgrade.lock` and drives:

| phase | what happens |
|---|---|
| `waiting-idle` | polls `/v2/sessions?includeHidden=true` (+ an active runtime-package run) every 5 s; `run.waitingFor` lists what is busy (`activeTurn`, `threadActive`, `packageRun`). **Never interrupts a turn.** Not idle within `maxWaitSecs` → `deferred` (nothing changed). Cancel possible. |
| `quiescing` | only `full` + `packageRun: during`: online runtimes go offline one by one, re-checking idleness before each; a turn that starts brings them back and waiting resumes |
| `stopping` | services stop (systemd units / supervisor `stopped`; native processes stay) |
| `backing-up` | `runs/<id>/backup/home/…` + `home-manifest.json`: the daemon's state files / dirs, SQLite via the backup API (a consistent snapshot), others sha256-verified. Disposable Kimi login homes (`kimi-accounts/.login`) are excluded; installed account credentials are included. |
| `swapping` | Linux `current` link / Windows rename swap; `install.json` `previousRelease`; full mode: `releases/<r>/manifests/default.json` (runtime bundle with the new native / facade) selected for NEW agents (`runtime/light/deployment.json`), native registered; installed optional components switched to the versions the release names |
| `starting`, `waiting-ready` | services start; `/v2/host` answers |
| `package-run`, `restoring-online` | only `during`: `POST /v2/runtime-packages/runs {all:true}` while offline, then the offlined runtimes back online |
| `verifying` | `cutexBuild.release` / `commit` match the manifest; no capability lost except `capabilities.removed`; every `capabilities.added` present; no NEW error-level `/v2/health` code; runtimes online before are online again (waits 60 s + 6 s per runtime, at least 180 s and at most 15 min). **Commit point.** |
| `committed` | `state.installed` / `previous` updated, staged / available cleared, older backups pruned (3 kept). `packageRun: after` (default): a follow-up moves idle outdated agents in batches of `packageRunBatch` (default 5) every minute until none is left (`followUp`) |

Failure before the commit point → `rolling-back`: revert a package run of this upgrade, the
rollback preparation (hazards → `needs-owner`), stop, switch back, restore the selection files
from the backup (full mode), move the interval's `newStores` aside into `runs/<id>/displaced/`
(never deleted), start, wait ready → `rolled-back`. Session data are never restored. A failed
rollback step or a one-way upgrade that fails after the swap requires owner intervention
(`needs-owner`, with `needsOwner.commands`). If the runner exits unexpectedly, check the original
run before taking action.

### Interrupted switch from 0.3.1 to 0.3.2

**Recovery can roll back a running 0.3.2 service.** If the upgrade runner
exits during a reversible program-name switch in `swapping`, `starting` or
`waiting-ready`, recovery checks the original run and the active installation.
Once it confirms the switch and the rollback evidence, it returns the service
to 0.3.1, even if 0.3.2 has already accepted requests. A responding service
does not mean the upgrade has reached `committed`.

1. If bootstrap is still following the upgrade, let it finish. When the lock
   is free, bootstrap automatically attempts recovery for the matching pending
   run. The `switch_interrupted` message may say “manual rollback” even
   when bootstrap initiated recovery. Do not start a second upgrade alongside it.
2. For manual recovery, use the **0.3.2** executable from the same installation.
   The legacy `cutex` entry may point elsewhere or be dangling during the
   switch. Check `tethys-une-core --version` for the 0.3.2 release label and
   `tethys-une-core upgrade status --json` for the original `runId`, `kind`
   (`apply`), `fromRelease`, `toRelease` and `phase`. If the runner and bootstrap
   have exited and that switch is still pending, keep the original source
   and channel and run the same target once.

   ```sh
   tethys-une-core upgrade apply 0.3.2
   ```

3. Check the same run in `tethys-une-core upgrade history --json` or its
   `run.json`. A successful recovery here ends in `rolled-back`. The CLI
   reports a nonzero exit because the upgrade did not commit. Repeating
   `apply` after rollback can start a new upgrade. If the executable or run
   cannot be verified, recovery is refused, or the phase is `needs-owner`,
   stop and preserve the run records for review. Do not force a second rollback.

Check `run.displaced` and `<base>/upgrade/runs/<runId>/displaced/` before
resuming work. Rollback preserves data it moves aside, including writes made
after the switch to newly introduced stores and any displaced runtime selection
files. Those writes may no longer be visible in 0.3.1. Keep the directory and
backup private for review. Rollback does not rewind the entire session store
or automatically merge displaced data into the old release.

**Optional components** (cutex 0.1.1+) move with the release: `tethys-une-core upgrade stage` downloads and
verifies the new versions of installed, signed components that the release manifest names, and
the swap selects them; a rollback selects the previous versions again. A component failure never
fails or rolls back the backend update (the previous version stays selected, `degraded`). Components
installed from source, or selected from a component index or an offline kit, are left as they
are. See [components/README.md](../components/README.md).

## 5. Rollback (owner)

`tethys-une-core upgrade rollback [--to R] [--dry-run]` / `POST /v2/upgrade/rollback`: target =
`install.json` `previousRelease` (or `to`, any installed release that is not newer: a target whose
manifest sequence is higher than the installed one is
`409 no_rollback_target {reason: newer_than_installed}`; apply it instead). Refused across a
one-way migration (`409 upgrade_blocked {reason: one_way}`). After a committed rollback
`from → to`, `previousRelease` becomes `to`'s own predecessor (the `from` of the committed apply
that installed `to`, if still installed and not newer) or is cleared, so a second default
rollback never goes forward to `from`.

Run by the running (newer) binary: wait-idle, check that the current state can be handed to the
target (a refusal ends the run `failed` with `rollback_hazard` before anything changes; for
example, owner messages received but not yet delivered, or unresolved owner delegation controls),
stop, backup, rewrite the records the target release cannot parse or would read with more rights
than they carry (each changed record copied to `displaced/older-stores/` first; the same step runs
when a failed apply rolls back), switch, restore the selection files saved by the apply that went
`to → from` (if its backup is still there; then mode `full`), move new stores aside, start, check
`cutexBuild.release` → `committed`.

Which records are rewritten depends on the target release: each step runs only when the target is
older than the release that introduced its records. Rollback targets are public `N.N.N` releases;
a target before 0.2.0 also gets JSON exports of the stores those releases kept as JSON. The steps
for the oldest targets:

| since | record | rewrite for an older target |
|---|---|---|
| 0.1.4 | approvals of kind `static_root` | removed (asked again) |
| 0.1.4 | pending Claude `initial_permission_mode` | cleared (account default mode) |
| 0.1.5 | client / device token with a scope other than `full` | held, so an older release (no scopes) refuses the token instead of granting full rights; 0.1.5+ read it back with its scope (no re-pairing) |
| 0.1.5 | pending cross-host wake (`cutex.peer.tell.v2`) not yet handed to a runtime | turned into the cross-host note it would have been without the wake (read at the recipient's next turn) |
| 0.1.5 | unacknowledged `newOwnerDevices` in `users-v1.json` | copied aside only (an older release drops them) |

The preview lists `migrations`, `movedAside`, `selectionBackup` and `sessionDataRestored: false`.

## 6. CLI

```sh
tethys-une-core upgrade status [--json]
tethys-une-core upgrade check
tethys-une-core upgrade stage [RELEASE]
tethys-une-core upgrade apply [RELEASE] [--mode reload|full] [--max-wait SECS] [--confirm-one-way RELEASE]
                    [--package-run after|during|none] [--no-follow]
tethys-une-core upgrade cancel
tethys-une-core upgrade rollback [--to RELEASE] [--dry-run] [--max-wait SECS] [--no-follow]
tethys-une-core upgrade history [--limit N] [--json]
tethys-une-core upgrade config [--channel release|main] [--source URL|DIR] [--clear-source] [--check-interval-hours N]
                     [--auto-stage BOOL] [--auto-apply BOOL] [--package-run …] [--package-run-batch N] [--max-wait SECS]
tethys-une-core upgrade selftest [--json]          # read-only; preflight runs it with the new binary
tethys-une-core service install|uninstall|status   # see §1
```

`apply` / `rollback` follow the run's timeline until it is terminal (exit 1 unless `committed`).
`--mode` only raises the computed mode. `history --limit` defaults to 20. `stage` exits 1 when the
preflight fails.

Installers and upgrade scripts can identify skipped CLI entries and PATH updates by their stable
stderr codes. Display unknown codes and their details verbatim.

## 7. HTTP API (owner only; access.rs `/v2/upgrade`)

All bodies JSON; unknown fields → `400 invalid_request`. Errors use the v2 error envelope
(`error.code`, `error.details`).

| route | answer |
|---|---|
| `GET /v2/upgrade` | `200` status: `{managed, base, serviceManager, build, installed, previousRelease, installedReleases, lastCheckAt, lastCheckError, available, staged, staging, run, followUp, settings, trustedKeys}` (`$defs/upgradeStatus`); `installed` = `{release, sequence, commit, manifestSha256, notes, publishedAt}` (`notes` / `publishedAt` from the installed release's `releases/<release>/manifest.json`, capability `upgrade-installed-notes`; null when there is none) |
| `POST /v2/upgrade/check` | `200` status after reading the channel |
| `POST /v2/upgrade/stage` `{release?}` | `202 {staging: {release, state: "running"}}`; progress / failure in status `staging` (`state: failed`, `error`) and events |
| `POST /v2/upgrade/apply` `{release?, mode?, maxWaitSecs?, confirmOneWay?, packageRun?}` | `202 {run}` |
| `POST /v2/upgrade/cancel` | `200 {run}` (`cancelRequested`; a queued run without a runner is cancelled at once) |
| `POST /v2/upgrade/rollback` `{to?, maxWaitSecs?, dryRun?}` | dry run `200 {preview}`; else `202 {run, preview}` |
| `GET /v2/upgrade/runs?limit=` | `200 {runs}` (current non-terminal run first, then history newest first; limit ≤ 200, default 20) |
| `GET /v2/upgrade/runs/{runId}` | `200 {run}` / `404 run_not_found` |
| `GET /v2/upgrade/settings` | `200 {settings}` |
| `PATCH /v2/upgrade/settings` `{channel?, checkIntervalHours?, autoStage?, autoApply?, packageRun?, packageRunBatch?, maxWaitSecs?}` | `200 {settings}`; `source` → `400 source_not_editable` (host CLI only) |

Settings defaults: `checkIntervalHours` 6 (0 = off, at most 168), `autoStage` true, `autoApply`
false, `packageRun` `after`, `packageRunBatch` 5 (1–50), `maxWaitSecs` 3600 (at most 86400).

Error codes: `upgrade_blocked` (409, `details.reason`: `unmanaged_install`, `run_in_progress`
(+`runId`), `stage_in_progress`, `preflight_failed`, `below_floor`, `one_way`,
`installed_manifest_unverified`, `private_kit_install`), `one_way_unconfirmed` (409), `not_staged`
(409), `nothing_available` (409), `downgrade_refused` (409), `no_rollback_target` (409), `no_run`
(409), `not_cancellable` (409), `release_unverified` (409), `invalid_request` (400),
`source_not_editable` (400), `run_not_found` (404), `no_trusted_keys` (503), `signature_invalid`
(502), `upgrade_unavailable` (503, other failures).

Run object (`$defs/upgradeRun`): `runId` (`upg-<12 hex>`), `kind` (`apply|rollback`),
`fromRelease`, `toRelease`, `mode`, `class`, `phase`, `createdAt`, `finishedAt`, `maxWaitSecs`,
`packageRun`, `confirmOneWay`, `requestedBy`, `waitingFor[{reason, cutexSessionId, name, detail}]`,
`cancelRequested`, `timeline[{phase, at, detail?}]`, `downtimeMs`, `backupDir`, `packageRunId`,
`error{code, message}`, `needsOwner{reason, commands[]}`, `runnerPid`, `displaced[]`, and
(capability `upgrade-run-native`, recorded when the run is prepared, null on older records)
`nativeVersion` (the native the target release carries: apply = the staged manifest's
`native.version`, rollback = the target release's installed manifest), `previousNativeVersion`
(apply: the native selected for new agents then; rollback: the running release's) and
`runtimeChange`: `native` (full mode, a different native: a new native runtime for new agents),
`package` (full mode, same native: only the runtime package for new agents changes), `none`
(reload mode: selection untouched). Terminal phases: `committed`, `rolled-back`, `needs-owner`,
`deferred`, `cancelled`, `failed`.

**Event** `cutex/upgrade/updated` (host event, `$defs/upgradeEvent`):
`{reason: startup|state, hostId, run: {runId, kind, phase, fromRelease, toRelease, servicesDown} | null, available, staged, staging}`;
published by a management watcher of `upgrade/state.json` (every 2 s), so also the runner's writes
and, after the restart, the run's state as seen by the new daemon (`reason: startup`). While
`servicesDown` the desktop should expect the connection to drop and reconnect; after `committed`
it re-reads `/v2/capabilities` (new build) and `GET /v2/upgrade`.

**Scheduler** (managed installs with a trusted key only): every `checkIntervalHours` check;
`autoStage` stages a new release; `autoApply` applies a staged non-one-way release (still waiting
for idle agents). Neither touches a release that a committed owner rollback left (until the owner
applies it by hand), nor one whose apply rolled back, went to `needs-owner` or failed for a
non-transient reason. Transient failures where nothing changed (`management_unreachable`,
`runner_lost`, `runner_start_failed`) are retried at the next due check, at most 3 failures per
release.

## 8. Maintenance upgrade (capability `host-maintenance-v1`)

A maintenance upgrade is a separate, host-wide procedure: it pauses every agent, holds their
input, switches to a verified backend build and brings the agents back. The desktop shows it as
the **Maintenance upgrade** card on Settings › Updates › Host backend updates, for the owner only.

The card appears only on a host that has been prepared with a verified build plan. This release
does not include the tool that prepares plans. For reference: an authenticated owner sees
`host-maintenance-v1` in `/v2/capabilities` `featureList` (and `features.hostMaintenanceV1: true`)
only when the daemon has a configured maintenance root. The owner-only routes are:

| Method and path | Request | Response |
|---|---|---|
| `GET /v2/host/maintenance` | none | `200` snapshot: `hostId`, `health` (`available`, `recovering`, `unavailable`), `currentBackend`, `revision`, `plans`, `operation`, `grants` |
| `POST /v2/host/maintenance/operations` | `{requestId, planId, expectedBackend, mode, deadline?}` | `202` receipt `{requestId, operationId, revision, phase}` |
| `POST /v2/host/maintenance/operations/{operationId}/commands` | `{requestId, expectedRevision, action: extendWait\|interruptAgent\|cancel, deadline?, target?}` | `202` receipt |
| `POST /v2/host/maintenance/operations/{operationId}/abort`, `…/force-release` | none | `202 {operationId, emergencyRelease}` |
| `PUT /v2/host/maintenance/grants/{sessionId}` | `{expectedRevision, permissions}` (empty `permissions` revokes) | `200` grant |

## 9. Not done yet

- Rollback preparation hooks per migration: the runner treats only one-way migrations as hazards.
- Busy reasons beyond running turns, active threads and package runs are not waited for.
