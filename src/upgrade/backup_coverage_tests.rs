//! Exercise the real selection and snapshot code against the store manifest.
//! Exceptions are per store, including detached roots that share a basename.
use super::{backup, is_sqlite, tests};
use crate::store::{Canonical, MANIFEST};
use std::collections::BTreeMap;
use std::path::Path;

const EXCLUDED: &[(&str, &str)] = &[
    (
        "instance-reservations",
        "A first-use reservation is bound to the physical data root in the user registry. Replaying it could republish a consumed identity.",
    ),
    (
        "upgrade-aliases",
        "The installation owns CLI entry and PATH receipts. Alias rollback needs the live operation's evidence of entry ownership.",
    ),
    (
        "upgrade-previous",
        "The installation's rollback target is checked against the current run's discovery receipt, not an older home snapshot.",
    ),
    (
        "upgrade-terminal",
        "The installation keeps the terminal run matching the external decision digest so interrupted settlement can resume.",
    ),
    (
        "upgrade-service-startup",
        "The installation must retain the current service group's pre-stop settings and latest restart checkpoint across rollback.",
    ),
    (
        "upgrade-signed-manifests",
        "The installation caches signed releases by source and channel. The loader verifies the binding and signature or fetches on a miss.",
    ),
    (
        "continuation-command-receipts",
        "Keep live execution claims and exit receipts in place. Restoring older claims can replay an external side effect.",
    ),
    (
        "browser-script-kernel",
        "Regenerated from the running binary after checking the content digest.",
    ),
    (
        "maintenance-operation",
        "The detached maintenance root must keep the current operation across replacement.",
    ),
    (
        "maintenance-supervisor",
        "The detached supervisor records its own live process identity.",
    ),
    (
        "maintenance-inbox",
        "Held events remain live under the detached supervisor during replacement.",
    ),
    (
        "session-delete-recovery",
        "Deletion recovery retains displaced session data in place with its live transaction.",
    ),
    (
        "file-transfer-index",
        "Transfer leases and offsets stay with the unbacked staged parts and attachment blobs.",
    ),
    (
        "file-transfer-parts",
        "Large resumable upload bytes remain under the transfer service.",
    ),
    (
        "artifacts",
        "The index stays with the large artifact bodies excluded by the upgrade contract.",
    ),
    (
        "busy-wake-capabilities",
        "Renegotiated with each runtime generation.",
    ),
    (
        "management-timing",
        "Rotating per-installation latency diagnostics remain in service-logs alongside management-errors.",
    ),
    (
        "management-errors",
        "Rotating diagnostics stay with the installation that emitted them.",
    ),
    (
        "owner-images",
        "Image bytes and live forwarding authorizations stay together in the local database across kit rollback.",
    ),
    (
        "owner-image-recipients",
        "Forwarded attachment copies have an independent recipient deletion lifetime and stay in place.",
    ),
    (
        "antigravity-deployment",
        "The local component selection names installed executables outside the home snapshot.",
    ),
    (
        "antigravity-observations",
        "Current CLI status and quota observations are refreshed by local probes.",
    ),
    (
        "attachments",
        "Large local attachment bodies are retained in place along with their transfer index.",
    ),
    (
        "fork-preview",
        "A disposable preview derived from the source session.",
    ),
    (
        "downgrade-drill",
        "Scratch copies used for upgrade rehearsals must not recursively enter a backup.",
    ),
    (
        "agent-bus-audit",
        "Rotating operational audit segments retain their original chronology in place.",
    ),
    (
        "deprecated-tool-alias-counters",
        "Diagnostic counters have no effect on alias routing.",
    ),
    (
        "archived-workspace-cache",
        "Recomputed from archived workspace metadata.",
    ),
    (
        "relay-identity",
        "Relay authentication must keep the current host identity.",
    ),
    (
        "relay-certificates",
        "Trust and revocations must not be rewound by a state restore.",
    ),
    (
        "relay-pairing-key",
        "Pairing recovery secrets remain in the dedicated trust store.",
    ),
    (
        "relay-pairing-journal",
        "Pairing recovery must follow the currently installed trust state.",
    ),
    (
        "relay-audit",
        "The trust audit trail remains with the live relay trust store.",
    ),
    (
        "worktree-reservations",
        "Reservations and locks stay with the live checkouts.",
    ),
    (
        "external-worktree-bindings",
        "Bindings stay with their external working copies.",
    ),
    (
        "managed-checkouts",
        "Whole Git working copies are outside the upgrade snapshot.",
    ),
    (
        "history-reverts",
        "Displaced native history belongs with the original native store, outside this snapshot.",
    ),
    (
        "app-server-journal",
        "Transport diagnostics are tied to the originating runtime and may contain large payloads.",
    ),
    (
        "action-recovery",
        "In-flight process and filesystem recovery must not replay against a different live state.",
    ),
    (
        "components-index",
        "The component installer owns the installed selection and binary rollback.",
    ),
    (
        "codex-thread-history",
        "The native Codex home has its own history lifecycle.",
    ),
    (
        "dsh-timeline",
        "The DSH adapter owns this external runtime history.",
    ),
];

#[test]
fn manifest_stores_have_snapshot_coverage_or_an_explicit_exception() {
    let mut exceptions = BTreeMap::from_iter(EXCLUDED.iter().copied());
    assert_eq!(exceptions.len(), EXCLUDED.len());
    let home = tests::temp("coverage");
    let dest = tests::temp("coverage-copy");
    let mut expected = BTreeMap::new();
    for spec in MANIFEST {
        if let Some(reason) = exceptions.remove(spec.id) {
            assert!(
                !reason.trim().is_empty(),
                "unexplained exclusion: {}",
                spec.id
            );
            continue;
        }
        let (path, sqlite, dir) = match spec.canonical {
            Canonical::Sqlite { file, .. } => (file, true, false),
            Canonical::HotStore { .. } => (spec.domain.path, true, false),
            Canonical::Json { path } | Canonical::File { path } | Canonical::Jsonl { path } => {
                (path, false, false)
            }
            Canonical::JsonDir { path } => (path, false, !path.ends_with(".json")),
            Canonical::Dir { path } => (path, false, true),
            Canonical::Markdown { path } => (path, false, true),
            Canonical::External { path, .. } => (path, is_sqlite(Path::new(path)), false),
        };
        for template in path.split(", ") {
            let mut relative = template
                .replace("<key>", "probe-0123456789ab")
                .replace("<operation>", "9d7bc353-071d-45ea-b1b2-f84dc4c80377")
                .replace("<session>", "cutex.probe");
            if dir {
                relative.push_str(if matches!(spec.canonical, Canonical::Markdown { .. }) {
                    "/topic.md"
                } else {
                    "/probe.json"
                });
            }
            assert!(
                super::super::manifest::safe_relative(&relative) && !relative.contains('<'),
                "unresolved {}: {relative}",
                spec.id
            );
            let source = home.join(&relative);
            std::fs::create_dir_all(source.parent().unwrap()).unwrap();
            if sqlite {
                rusqlite::Connection::open(&source)
                    .unwrap()
                    .execute_batch("PRAGMA user_version=42")
                    .unwrap();
            } else {
                std::fs::write(source, b"probe").unwrap();
            }
            expected.insert(relative, (spec.id, sqlite));
        }
    }
    assert!(exceptions.is_empty(), "obsolete exclusions: {exceptions:?}");
    let manifest = backup(&home, &dest).unwrap();
    for (path, (id, sqlite)) in expected {
        let matches = manifest
            .files
            .iter()
            .filter(|f| f.path == path && f.sqlite == sqlite)
            .count();
        assert_eq!(
            matches, 1,
            "{id}: expected one backup of {path} (sqlite={sqlite})"
        );
    }
    std::fs::remove_dir_all(home).unwrap();
    std::fs::remove_dir_all(dest).unwrap();
}

#[test]
fn rollback_snapshots_the_instance_id_but_keeps_live_installation_evidence() -> anyhow::Result<()> {
    use crate::config::identity;
    use crate::upgrade::layout::Layout;
    use std::fs;

    let root = tests::temp("detached");
    let home = root.join("data");
    let layout = Layout::at(root.join("install"));
    let run = layout.run_dir("probe");
    let dest = run.join("backup");
    let selection = "runtime/light/deployment.json";
    fs::create_dir_all(home.join("runtime/light"))?;
    fs::write(home.join(selection), b"before")?;
    let id = format!("ci-{}", uuid::Uuid::new_v4().simple());
    identity::publish_instance_id(&identity::Root::open(&home)?, &id)?;

    // Pin the exact locations behind these exceptions. A store moving into
    // the data root must be reviewed again, even if it keeps the same ID.
    let detached = [
        (
            "instance-reservations",
            "<registry>/first-<file-id>.json",
            identity::registry_root(&root).join("first-a-b.json"),
        ),
        (
            "upgrade-aliases",
            "<install>/upgrade/aliases-<run-hash|short|path>.json",
            layout.upgrade_dir().join("aliases-short.json"),
        ),
        (
            "upgrade-previous",
            "<install>/upgrade/runs/<run>/previous.json",
            run.join("previous.json"),
        ),
        (
            "upgrade-terminal",
            "<install>/upgrade/runs/<run>/terminal.json",
            run.join("terminal.json"),
        ),
        (
            "upgrade-service-startup",
            "<install>/upgrade/runs/<run>/service-startup.json",
            run.join("service-startup.json"),
        ),
        (
            "upgrade-signed-manifests",
            "<install>/upgrade/cache/<release>/<channel>/<source-hash>/signed-manifest.json",
            layout.upgrade_dir().join("cache/0.3.1/release/probe/signed-manifest.json"),
        ),
    ];
    for &(store, template, ref file) in &detached {
        assert!(matches!(crate::store::spec(store).canonical,
            Canonical::JsonDir { path } if path == template), "{store}");
        fs::create_dir_all(file.parent().unwrap())?;
        fs::write(file, b"before")?;
    }

    let saved = super::backup_for_stopped_rollback_export(&home, &dest, || Ok(()))?;
    assert_eq!(saved.files.len(), 2);
    assert_eq!(identity::read_instance_id(&dest.join("home"))?, Some(id.clone()));
    assert!(!super::SELECTION_ITEMS.contains(&"instance-id"));
    fs::write(home.join(selection), b"after")?;
    for (_, _, file) in &detached {
        fs::write(file, b"after")?;
    }
    super::verify_selection(&dest, &home)?;
    let restored = super::restore_selection(&dest, &home, &run.join("displaced"))?;
    assert_eq!(restored, [selection]);
    assert_eq!(fs::read(home.join(selection))?, b"before");
    assert_eq!(identity::read_instance_id(&home)?, Some(id));
    for (store, _, file) in detached {
        assert_eq!(fs::read(file)?, b"after", "{store}");
    }
    fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn policy_wal_memory_and_instructions_are_included_without_workspace_or_credentials() {
    let home = tests::temp("policy");
    let dest = tests::temp("policy-copy");
    let stores = [
        "runtime/work-modes/policy.sqlite3",
        "runtime/memory-history/topics.sqlite3",
        "runtime/mention-grants/mention-grants-v1.sqlite3",
    ];
    let mut writers = Vec::new();
    for file in stores {
        let path = home.join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let db = rusqlite::Connection::open(path).unwrap();
        db.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
            CREATE TABLE receipts (value TEXT); INSERT INTO receipts VALUES ('committed');",
        )
        .unwrap();
        assert!(home.join(format!("{file}-wal")).is_file());
        writers.push(db);
    }
    let included = [
        "codex-home/AGENTS.md",
        "codex-home/AGENTS.override.md",
        "projects/p/memory/MEMORY.md",
        "projects/p/memory/_areas.json",
        "projects/p/memory/.memory-index-v2.json",
        "projects/p/memory/_index-header.md",
        "projects/q/memory/topic.md",
        "runtime/antigravity/setup-paths.json",
        "runtime/antigravity/source-observation.json",
        "runtime/antigravity/cutex.probe/antigravity-approval.json",
    ];
    let omitted = [
        "codex-home/auth.json",
        "management-relay/pairing-recovery-key.json",
        "projects/p/checkout/private.md",
        "projects/q/memory/.memory.lock",
        "projects/p/memory/.revert-0123456789abcdef0123456789abcdef/topic.md",
        "runtime/antigravity/cutex.probe/auth.json",
        "runtime/antigravity/verified-cli/fixture/agy",
        "runtime/antigravity/deployment.json",
        "runtime/antigravity/status.json",
        "runtime/antigravity/usage.json",
        "runtime/owner-image-forward/images.sqlite3",
        "runtime/owner-image-forward/recipients/probe/image.gif",
    ];
    for file in included.iter().chain(&omitted) {
        let path = home.join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"fixture").unwrap();
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(home.join("projects/p"), home.join("projects/link")).unwrap();
        std::os::unix::fs::symlink(
            home.join("codex-home/auth.json"),
            home.join("projects/q/memory/link.md"),
        )
        .unwrap();
    }
    let manifest = backup(&home, &dest).unwrap();
    assert_eq!(manifest.files.len(), stores.len() + included.len());
    let snapshot = dest.join("home");
    for file in included {
        assert_eq!(std::fs::read(snapshot.join(file)).unwrap(), b"fixture");
    }
    for file in omitted {
        assert!(!snapshot.join(file).exists(), "unexpected {file}");
    }
    for file in stores {
        assert!(manifest
            .files
            .iter()
            .any(|row| row.path == file && row.sqlite));
        for suffix in ["-wal", "-shm", "-journal"] {
            assert!(!snapshot.join(format!("{file}{suffix}")).exists());
        }
        let copy = rusqlite::Connection::open(snapshot.join(file)).unwrap();
        let row: String = copy
            .query_row("SELECT value FROM receipts", [], |row| row.get(0))
            .unwrap();
        assert_eq!(row, "committed");
    }
    drop(writers);
    std::fs::remove_dir_all(home).unwrap();
    std::fs::remove_dir_all(dest).unwrap();
}
