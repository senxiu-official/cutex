# Optional components

TethysUNE Core installs, updates and removes optional components on managed
installations (`tethys-une-core service install`). Existing `cutex component`
commands still work. Use the full command in scripts because the short name shown by the installer is optional.

| Name | What it is | Platforms |
|---|---|---|
| `claude-runtime` | Claude agent runtime: a Python adapter that drives the official Claude Code CLI through the Claude Agent SDK. Release archives bundle a standalone CPython, the hash-locked dependencies and the unmodified SDK-matched Claude Code CLI; needs your Claude login or an Anthropic-compatible API key ([README](claude-runtime/README.md)) | linux-x64, windows-x64 |
| `kimi-runtime` | Kimi Code adapter (adapter code only). Needs a separately installed Kimi Code CLI and `ws` in one npm prefix, Node `>=24.9.0 <25`, a loadable node-pty and ripgrep ([README](kimi-runtime/README.md)) | linux-x64, windows-x64 |
| `dsh-runtime` | DeepSeek Harness adapter (adapter code only). Needs a separately installed DeepSeek Harness, its session format catalog and `ws` in one npm prefix, and Node `>=24.9.0 <25` ([README](dsh-runtime/README.md)) | linux-x64, windows-x64 |
| `antigravity-runtime` | Google Antigravity adapter (adapter code only). Runs the official Antigravity CLI you install and log in to; needs Node 24 (24.9.0 or later) and `ws` 8.22.0 in a private npm prefix ([README](antigravity-runtime/README.md)) | linux-x64, windows-x64 |
| `job-service` | Job Service: long-running agent jobs, the desktop's Jobs page ([README](job-service/README.md)) | linux-x64 |

The user-facing install steps are in the install guide
([AGENT-INSTALL.md](https://github.com/senxiu-official/tethys-une/blob/release/docs/install/AGENT-INSTALL.md)
§6.1 for the Claude runtime and §6.2 for the Job Service; the other agent programs are described
in §6 too).

```sh
tethys-une-core component list [--json]
tethys-une-core component status [<name>]
tethys-une-core component install <name> [--version <version>] [--dry-run]
tethys-une-core component install <name> --from-source <checkout>
tethys-une-core component remove <name> [--force] [--dry-run]
tethys-une-core component prune <name> [--dry-run]
tethys-une-core component check <name>
tethys-une-core component configure <name> [--external-root DIR | --clear-external-root]
                                 [--node FILE | --clear-node] [--rg FILE | --clear-rg]
```

`install` takes the version the running backend release names; `--version` selects an explicit
version from the configured component offer source (see [Component index](#component-index)).
`--from-source` builds, so it has no `--dry-run` and cannot be combined with `--version`.
`check` re-checks the external dependencies of an adapter without installing anything;
`configure` sets or clears their paths and re-checks, without changing the selection. `check` and
`configure` apply to `kimi-runtime` and `dsh-runtime`. All paths refer to the host that runs TethysUNE Core.

The desktop shows the same state and offers an **Install** button where a feature needs a
component. Management API (owner only, capability `components`):

- `GET /v2/components` → `{managed, installFrom: "release"|"source-only"|"none", components,
  operation, indexOperation}`. Each component: `name`, `supported`, `platforms`, `state`
  (`missing`, `installing`, `ready`, `degraded`, `needsUser`, `external`, `restartPending`,
  `notInManifest`), `selected`, `available`, `origin` (`signed`|`source`), `versions` (`version`,
  `pinnedBy`, `sizeBytes`; adapters also `activeAgentCount`, `archivedAgentCount`), `detail`,
  `error: string|null`, and `steps: string[]` (short things the user must do) when the state is
  `needsUser`. On a managed install each component also carries `index` and `selectionSource`;
  `kimi-runtime` and `dsh-runtime` carry `external` (configured paths, required packages, Node
  range and `issues`). `claude-runtime` also reports
  `claudeCli: {selected: "bundled"|"system", bundled: {version: string|null},
  system: {version: string|null}|null}`.
- `POST /v2/components/<name>/install`: empty body, `{}` or `{"version": "<version>"}`.
  `…/remove` and `…/check`: empty body or `{}`. `…/configure`:
  `{"externalRoot"?, "node"?, "rg"?}` (an absent field is unchanged, `null` clears it; paths must
  be absolute). Any other field → 400 `invalid_request`. The answer is 202
  `{"operation": {"id": "cop-…", "name", "action", "state": "running"|"done"|"failed", "step",
  "error", "startedAt"}}`; `action` is `install`, `remove`, `check` or `configure` (runtime setup
  also uses `detect` and `uninstall`), `step` is one of `repair`, `download`, `unpack`, `prepare`,
  `select`, `stop` (runtime setup also `detect`, `uninstall`) or null, and a finished operation
  adds `finishedAt` and `result` or `errorCode`.
  Refusals use the normal error envelope, for example `unmanaged_install`, `component_unknown`
  (404), `component_unsupported_platform`, `component_external`, `component_not_in_release`,
  `component_no_platform_package` (the release ships the component, but not for this platform;
  `details: {name, version, platform, packaged}`; use `--from-source`), `component_source_only`,
  `component_version_required`, `component_not_installed`, `component_external_unavailable`,
  `upgrade_blocked` (`reason: run_in_progress`), `component_pinned`, `jobs_running`. Source
  installs and forced removal are CLI-only.
- `POST /v2/components/index/check` (empty body or `{}`): 202 `{operation}`; verifies and caches
  the signed component index.
- The desktop's runtime setup uses `GET /v2/components/runtime-setup` and
  `POST /v2/components/runtime-setup/{refresh,install,detect,uninstall}`.
- Event `cutex/components/updated`: `{name, reason: "operation"|"state"|"startup", state,
  operation: <operation>|null}`, on every operation step, at its end and on state changes.

## Rules

1. **Versions are immutable and kept side by side** in `<install base>/components/<name>/<version>/`
   with a `receipt.json` (sha256 of every unpacked file). Install = unpack + select for new agents.
   A version dir in the way that is incomplete (no `receipt.json`, or a required or receipted file
   missing) is moved aside to `<version>.incomplete-<UTC timestamp>` (kept, never listed or pruned)
   and the version is downloaded and unpacked again (install result `repaired: {movedAside,
   reason}`); a complete dir from another archive is still refused.
   Existing agents keep the version they were launched with; a version something pins is never
   deleted (`prune` removes only unpinned versions that neither the running nor the previous backend
   release names).
2. **Running jobs are never killed.** A service restarts only when its version or configuration
   changed and nothing would be interrupted; otherwise the new version is selected and the status
   shows `restartPending` until the restart is harmless.
3. **Capabilities normally describe the build; the adapter capabilities depend on installation.**
   On a managed install, `dsh-runtime` / `features.dshRuntime` and `kimi-runtime` /
   `features.kimiRuntime` appear only while the component is installed, and
   `antigravity-runtime` / `features.antigravityRuntime` only while it is usable. Installed
   components needing repair expose their component status (`needsUser` / `degraded`); a
   capability is not a Node health assertion. Clients refresh capabilities after
   `cutex/components/updated`. A component failure never fails or rolls back a backend update; the
   previous version stays (`degraded`).
4. **Hand-made hosts are left alone.** An unmanaged host (no `install.json` and no imported trusted
   component kit) gets `409 unmanaged_install`; a service TethysUNE Core did not install is reported
   `external` and never replaced (`409 component_external`).
5. **A component's version is its own identity** and changes only when its bytes change.

## Layout

```text
components/<name>/
  component.json   {"schema": "cutex/component/v1", "name", "version", "platforms"}
  README.md        what it is, who needs it, what the user must do
  build.sh         <platform> <version> <out-dir>
```

`build.sh` writes `component-<name>-<version>-<platform>.tar.gz` (ustar, regular files and
directories only, owner 0:0, one mtime, gzip without name or timestamp),
`SHA256SUMS-component-<name>-<platform>` and `BUILD-INFO-component-<name>-<platform>.json`. The
archive carries its license files; like any other file, a change to them changes the archive and
needs a new version (rule 5).

## Releases

Each component version is published once under its own tag `component-<name>-<version>`. The signed
backend release manifest lists the tested version of each component:

```json
"components": {
  "job-service": { "version": "<version>", "artifacts": { "linux-x64": {
    "tag": "component-job-service-<version>", "name": "component-job-service-<version>-linux-x64.tar.gz",
    "sha256": "…", "size": 0 } } }
}
```

`tethys-une-core component install` downloads that archive from the configured release source, checks size
and sha256 against the verified manifest, and unpacks it. `tethys-une-core upgrade` stages the new versions
of installed signed components with the backend release and selects them during the swap; a rollback
selects the previous versions again. Releases without a `components` section, or without an entry
for an installed component (`notInManifest`), leave it as it is. `--from-source` (CLI only) builds
from a checkout instead (`origin: source`); source installs do not move with backend updates.

The adapters (`kimi-runtime`, `dsh-runtime`, `antigravity-runtime`) contain only TethysUNE Core adapter
code. A backend update does not install their upstream programs or Node. Follow each adapter's
README for its prerequisites. Existing sessions keep the adapter version they were started with;
removing or updating an adapter does not delete accounts, histories or pinned versions.

## Component index

Besides the release manifest, a component can be offered by a signed component index
(`<source>/channel-components/index.json` + `.minisig`, verified with the release keys) or by an
imported offline kit:

```sh
tethys-une-core component index status
tethys-une-core component index check
tethys-une-core component index config --policy releaseManifest|componentIndex|privateKit [--channel public-stable] [--source URL|DIR]
tethys-une-core component index freeze-kit <destination> --asset NAME@VERSION:PLATFORM [--asset …]
tethys-une-core component index verify-kit <root>
tethys-une-core component index import-kit <root>
```

`config` changes only the offer policy (the default policy is `releaseManifest`, channel
`public-stable`); it never changes selected versions or existing session pins. `--source` is an
HTTPS release source or an absolute local directory; `privateKit` requires a local directory. `verify-kit`
checks an offline kit without changing anything; `import-kit` verifies and imports it and freezes
this host's offer source, without selecting anything. A component selected from an index or a kit
stays on its version across backend updates; changing such a selection needs an explicit
`tethys-une-core component install <name> --version <version>` (else `component_version_required`).
