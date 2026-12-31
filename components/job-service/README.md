# job-service: long-running jobs for agents

`job-service` is an optional cutex component for Linux x64 hosts. It is a small daemon
(`cutex-job-service`) that runs long noninteractive commands for agents after their turn ends,
keeps each job's record and output, and tells the agent when the job finishes. It can also track
jobs that an agent submitted to the NCI Gadi PBS scheduler (the desktop's NCI settings page sets
up the notification mailbox for this).

You need it only if you want agents to start long-running jobs (the desktop's **Jobs** page).
Everyone else can skip it.

## Install

In the desktop, open **Jobs** and click **Install** on the Job Service card. From a shell on the
host:

```sh
cutex component install job-service                                           # signed release archive
cutex component install job-service --from-source <absolute cutex checkout>   # builds this crate from your checkout
cutex component status job-service
cutex component remove job-service                                            # stop it; job records and output are kept
```

The first form takes the archive `component-job-service-<version>-linux-x64.tar.gz` named in
the signed release manifest of the running cutex release, checks its SHA-256 and unpacks it to
`<install base>/components/job-service/<version>/` (`~/.local/share/cutex` is the default install
base). `--from-source` (also on a managed install only) uses an already built `target/release/cutex-job-service` in the crate, or
runs `cargo build --release --locked --bin cutex-job-service` there, so it needs a Rust toolchain.

cutex runs the service as the systemd user unit `cutex-job-service.service`. New agents then get
the `cutex_job` tools: `submit`, `query`, `cancel` and `read_output`, plus `prepare_remote` and
`register_remote` for remote scheduler jobs. When a backend update brings a new version, cutex
restarts the service only when no job is running or starting; until then the component reports
`restartPending` and the new version takes over once the jobs have finished.

`cutex component remove job-service` refuses while jobs run or while agents use the Job Service
tools; `--force` removes it anyway. Removing stops and disables the unit and stops new agents from
getting the tools. `cutex component prune job-service` deletes versions that nothing uses.

## Files

The service's state, its private socket `job-service.sock` and its two credentials (`api.token`,
`grant.key`) are in `~/.cutex/runtime/job-service/v1/`, as owner-only files that cutex never
shows or prints. For NCI jobs the service reads the notification address cutex writes to
`~/.cutex/runtime/inbound-mail/notify-address-v1.json`; until inbound mail is set up, agents are
told that NCI mail is not configured.

## Ending follow-up of a job

The owner can stop tracking a job without touching it (the desktop's Jobs page offers this; the
Management API route is `POST /v2/job-service/close-follow-up` with
`{jobId, expectedRevision, reason}`, owner only). Agents have no tool for it.

- The reason must be non-empty, at most 2048 UTF-8 bytes, without control characters.
- The job becomes terminal `unconfirmed` with `terminalReason: followUpEnded`, and its revision
  increases. Repeating the same revision and reason returns the same result, also after a
  restart; other stale requests conflict. A job that already has a terminal outcome keeps it.
- No signal is sent and no external job is cancelled. A local process keeps running until it
  exits; late results do not reopen the job or start a completion turn for the agent.
- Job lists show `processAlive` separately, so a job whose follow-up ended but whose process
  still runs still counts as running for idle-stop and restarts.

## Build

```sh
bash components/job-service/build.sh linux-x64 <version> <out-dir>
```

`<version>` must equal the version in both `component.json` and `Cargo.toml`. Build from a clean
checkout of the public repository: the script also needs the repository's `LICENSE`, `NOTICE` and
`.github/ci/third_party_notices.py`, Python 3 and `rustup` (it uses `RUST_TOOLCHAIN`, default
1.95.0). It builds the release binary from an LF `git archive` export and writes
`component-job-service-<version>-linux-x64.tar.gz` (`cutex-job-service`, `LICENSE`, `NOTICE` and
`THIRD_PARTY_NOTICES.md` at the archive root), `SHA256SUMS-component-job-service-linux-x64` and
`BUILD-INFO-component-job-service-linux-x64.json`. Other options: `BUILD_ROOT`, `CARGO_HOME` and
`LEAK_POLICY` (`fail` by default; the build fails if a build path appears in the binary).

Tests:

```sh
cd components/job-service
cargo test --features test-harness
```

Some tests need a Codex CLI as the job launcher: set `CUTEX_JOB_TEST_LAUNCHER` to its path
(otherwise `cute-codex` on PATH is used).
