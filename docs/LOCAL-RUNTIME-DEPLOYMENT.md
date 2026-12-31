# Local runtime deployment

The native (Codex) runtime that new and adopted agents use is selected in
`~/.cutex/runtime/light/deployment.json`:

```json
{
  "native_home": "/absolute/source/codex-home",
  "bundle_manifest": "/absolute/install/bundle.json",
  "job_mcp": null
}
```

Unknown fields are refused. Select a runtime with:

```sh
cutex human install-runtime <BUNDLE_MANIFEST> [--source-home DIR] [--job-descriptor FILE]
```

The bundle manifest lists the runtime files by path and sha256: the app-server, the optional CLI,
the code-mode host, the facade (`cutex-mcp`), the protocol schema and the shared config. The
command resolves both paths, verifies every file against the manifest, refuses a bundle that does
not support the light runtime protocol this cutex needs, copies the runtime executables and schema
into managed storage (`~/.cutex/runtime/native/`; the shared config and the native home are not
copied) and writes the selection privately. `--source-home` defaults to this
cutex home's shared native home (created when missing). Without `--job-descriptor` the previous
selection's `job_mcp` is kept. Existing agent bindings are not rewritten.
`cutex human manage-native-runtime` copies the currently selected files into managed storage and
selects the managed copy for new agents (existing pins are unchanged); `--check` only verifies them
and shows the current paths. In an independent instance
(`CUTEX_HOME`), `native_home` and the `job_mcp` endpoint and credential files must be inside that
instance's home.

Adopting a saved session uses this selection for newly managed local records. The saved thread
must have no runtime owner (stop it first) and its rollout must not be open for writing. Adopt
keeps the native UUID and durable identity, copies the stopped rollout into
`runtime/light/agents/<native UUID>`, writes the source provenance (`adoption.json`) and copies the
selected home's `config.toml` into that home. The source history stays where it was, for recovery;
the managed runtime uses the new copy. Skills, memories and plugins stay shared links. The adopted
home's bundle and launch contract use version 4. `cutex human new <NAME> [--cwd DIR]` creates and
persists an empty native thread and adopts it the same way; it does not send a model prompt.

Selecting a new deployment does not convert existing managed records. Without a selection, Adopt
keeps its earlier behavior (no isolated copy). A malformed selection produces an actionable error
instead of silently choosing a different backend.

When a runtime start has no explicit Job MCP descriptor and the agent has no earlier one, the
deployment's `job_mcp` is used; a saved descriptor with the same endpoint and credential files is
refreshed from the deployment. Each start binds the descriptor to the currently running Job daemon.
With a version 4 bundle the Job daemon must allow the descriptor's launcher (path and sha256) in
its allowed launchers (`--allow-launcher`); this check is Unix only. Existing agents keep their
pinned package until they are upgraded as described below.

## Upgrading pinned agents from Management v2

Explicit-launch agents keep their pinned bundle when a new deployment is selected. The daemon
re-pins them on request (owner only; capability `runtime-package-upgrade`):

- `GET /v2/runtime-packages` → `{hostId, selected, selectedError, agents, activeRun, lastRun,
  revertable}`: the selected bundle and every enabled, persistent, local, host-backend
  explicit-launch agent whose pinned bundle differs from it, with runtime status and busy state,
  plus the active and last run and `revertable` (`{runId, agentIds}` of the newest upgrade run
  while it has agents left to move back, else null). With `?includeArchived=true` (capability
  `runtime-upgrade-archived-v1`) archived, not permanently retired agents are listed too, with
  `archived: true`.
- `POST /v2/runtime-packages/runs` with `{"agentIds": [...]}` or `{"all": true}` starts a run
  (202 `{run}`; 409 `run_in_progress`, `nothing_to_upgrade` or `selected_unavailable`).
  `{"all": true, "includeArchived": true}` also moves archived agents, and `agentIds` may name
  them; plain `{"all": true}` stays active-only. Archived agents are only moved offline and their
  items keep no undo record. One whose history was moved to the archive location
  (`historyArchived: true` on its row) is skipped with code `historyArchived` until it is
  restored. There is one run at a time, upgrade or revert. A daemon thread processes the agents
  one by one. Busy agents (running turn or non-idle thread) are skipped. An online idle agent goes
  offline (`cutex/runtime/offline`), is reviewed and applied (target checked against the bundle
  selected at run start) and comes back online. An offline agent is only re-pinned. An offline
  agent whose record still carries a runtime claim (binding, pid, runtime agent or launch claim of
  a runtime that exited) is reconciled first (step `reconcile`), as a start would: only proven
  process absence clears it, nothing is stopped or killed; a running (possibly reused) PID fails
  the item with code `staleClaim`.
- An agent whose pinned package files were deleted (an old release directory removed) but whose
  manifest, native home and thread still validate is upgraded as a **repair** (`repair: true` on
  the agent row and the run item): the review records the missing files, and the item is never
  revertable (there is no package to go back to). Any other defect of the current package still
  refuses the upgrade.
- `GET /v2/runtime-packages/runs[?limit=N]` (default 20, at most 100) and
  `GET /v2/runtime-packages/runs/{runId}` (404 `run_not_found`) read run records. They are stored
  in `~/.cutex/runtime/package-upgrade-runs/` (private) and rewritten after every change. A record
  left `running` by a daemon that stopped becomes `interrupted` when it is next read.
- `POST /v2/runtime-packages/runs/{runId}/revert` (`{}` or `{"agentIds": [...]}`) puts the moved
  agents of an upgrade run back on their previous contract (202 `{run}`, kind `revert`). Agents an
  earlier revert of the same run already moved back are left out, so a second revert retries only
  the rest; when nothing is left the answer is 409 `already_reverted` and no run starts (409
  `nothing_to_revert` when the run has no matching moved agent). An agent whose launch contract
  changed since the upgrade is skipped (`contractChanged`). The revert runs in the daemon under the
  same locks as apply, including the cross-process session-store lock, so **no service has to be
  stopped**. The previous package must still load and validate.

Every change is published as `cutex/runtimePackages/runUpdated` on the host event stream
(`cutexSessionId` `cutex.host`) with the run header (`runId`, `kind`, `status`, `revertOf`,
`startedAt`, `finishedAt`, `currentAgentId`, `counts`) and only the changed `item`. Clients read
the full run with `GET /v2/runtime-packages/runs/{runId}` on start, finish or a gap. The newest 20
records are kept, plus older upgrade runs that can still be reverted (moved agents not yet moved
back) for up to 90 days.
