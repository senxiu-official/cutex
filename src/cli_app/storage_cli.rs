//! Explicit offline exports for rolling durable storage back to an older cutex.

use std::path::Path;

use anyhow::Context;
use cutex::cli::args::StorageCommand;

pub(super) fn run(command: StorageCommand) -> anyhow::Result<()> {
    match command {
        StorageCommand::NotificationStore {rollback,daemon_stopped} => {
            anyhow::ensure!(daemon_stopped,"stop every TethysUNE Core writer, then repeat with --daemon-stopped");
            let store=cutex::owner_notify::store::OwnerNotifyStore::open_default()?;
            if rollback {store.prepare_rollback()?;}
            let mut report=store.migrate()?;report["rollbackPrepared"]=serde_json::json!(rollback);
            println!("{}",serde_json::to_string(&report)?);
            Ok(())
        },
        StorageCommand::ApprovalStore {rollback,daemon_stopped} => {
            anyhow::ensure!(daemon_stopped,"stop every TethysUNE Core writer, then repeat with --daemon-stopped");
            let store=cutex::approvals::ApprovalStore::open_default()?;
            if rollback {store.prepare_rollback()?;}
            let mut report=store.migrate()?;report["rollbackPrepared"]=serde_json::json!(rollback);
            println!("{}",serde_json::to_string(&report)?);
            Ok(())
        },
        StorageCommand::SessionRowsImport {store,daemon_stopped} => {
            anyhow::ensure!(daemon_stopped,"stop every TethysUNE Core writer, then repeat with --daemon-stopped");
            let started=std::time::Instant::now();
            cutex::management::v2::activity::import_session_rows(&store)?;
            println!("{}",serde_json::json!({"store":store,"ready":true,"elapsedMs":started.elapsed().as_millis()}));
            Ok(())
        },
        StorageCommand::AsksArchive {before,daemon_stopped} => {
            anyhow::ensure!(daemon_stopped,"stop every TethysUNE Core writer, then repeat with --daemon-stopped");
            let now=chrono::Utc::now();
            let requested=before.as_deref().map(|value|cutex::asks::archive::activation_cutoff(now,Some(value))).transpose()?;
            let store=cutex::asks::store::AskStore::open_default()?;
            if let Some(cutoff)=requested {store.configure_archive_cutoff(cutoff,true)?;}
            let report=store.archive_before(None,now)?;
            println!("{}",serde_json::to_string_pretty(&report)?);
            Ok(())
        },
        StorageCommand::AsksArchiveRestore {target,daemon_stopped} => {
            anyhow::ensure!(daemon_stopped,"stop every TethysUNE Core writer, then repeat with --daemon-stopped");
            anyhow::ensure!(matches!(target.as_str(),"r259"|"r260"|"r261"),"asks archive restore supports only the preceding kit target r259/r260/r261");
            if target=="r259" {
                cutex::upgrade::older_stores::preflight_asks_archive_restore(&cutex::config::paths::config_dir()?,&target)?;
            }
            let report=cutex::asks::store::AskStore::open_default()?.restore_archived_for_rollback(true)?;
            println!("{}",serde_json::to_string_pretty(&serde_json::json!({"target":target,"restored":report,"daemonStopped":true}))?);
            Ok(())
        },
        StorageCommand::ArtifactNoticeRollback { daemon_stopped } => {
            anyhow::ensure!(daemon_stopped, "stop every TethysUNE Core writer and runtime observer, then repeat with --daemon-stopped");
            // app's offline command guard already owns Management's instance lock.
            let _bus_guard = super::agent_bus_server::acquire_agent_bus_host_lock(
                &cutex::agent_bus::service_identity::service_root()?,
            ).context("stop the independent Agent Bus before cleaning up artifact notices")?;
            let root = cutex::config::paths::runtime_dir()?.join("management-v2");
            let bus = cutex::management::v2::agent_bus_state::AgentBusMessageRepository::open(root)?;
            let removed = bus.cleanup_artifact_notices_for_rollback()?;
            println!("{}", serde_json::json!({"removedUndelivered": removed}));
            Ok(())
        }
        StorageCommand::RollbackExport {
            target,
            daemon_stopped,
        } => rollback_export(&target, daemon_stopped),
        StorageCommand::UsageIndex { verify } => usage_index(verify),
        StorageCommand::RosterStatus => {
            let status = cutex::agent_management::roster_status(&roster_root()?)?;
            println!("{}", serde_json::to_string_pretty(&status)?);
            Ok(())
        }
        StorageCommand::RosterImport { daemon_stopped } => {
            anyhow::ensure!(daemon_stopped, "stop every TethysUNE Core writer, then repeat with --daemon-stopped");
            let store = cutex::agent_management::AgentManagementStore::open(roster_root()?)?;
            println!("{}", serde_json::to_string_pretty(&store.import_now()?)?);
            Ok(())
        }
        StorageCommand::OwnerInputImport { daemon_stopped } => {
            anyhow::ensure!(daemon_stopped, "stop every TethysUNE Core writer, then repeat with --daemon-stopped");
            let root = cutex::config::paths::runtime_dir()?.join("management-v2");
            let repository = cutex::management::v2::user_input::UserInputRepository::open(root)?;
            println!("{}", serde_json::to_string_pretty(&repository.migration_report()?)?);
            Ok(())
        }
        StorageCommand::RewriteTemplatesImport { daemon_stopped } => {
            anyhow::ensure!(daemon_stopped, "stop every TethysUNE Core writer, then repeat with --daemon-stopped");
            let migrated = cutex::management::v2::text_rewrite::import_r297_templates()?;
            println!("{}", serde_json::json!({"migrated":migrated}));
            Ok(())
        }
        StorageCommand::RosterExport { daemon_stopped } => {
            anyhow::ensure!(daemon_stopped, "stop every TethysUNE Core writer, then repeat with --daemon-stopped");
            let store = cutex::agent_management::AgentManagementStore::open(roster_root()?)?;
            println!("{}", serde_json::to_string_pretty(&store.export_previous_now()?)?);
            Ok(())
        }
    }
}

fn usage_index(verify: bool) -> anyhow::Result<()> {
    use cutex::management::v2::usage;
    let started = std::time::Instant::now();
    let sync = usage::sync_usage_index()?;
    let sync_ms = started.elapsed().as_millis() as u64;
    let verification = if verify { Some(usage::verify_usage_index()?) } else { None };
    let path = usage::usage_index_path()?;
    let bytes = |suffix: &str| {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        std::fs::metadata(std::path::PathBuf::from(name)).map_or(0, |meta| meta.len())
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "sync": sync,
            "syncMs": sync_ms,
            "verification": verification,
            "totalMs": started.elapsed().as_millis() as u64,
            "indexBytes": bytes(""),
            "walBytes": bytes("-wal"),
        }))?
    );
    Ok(())
}

fn roster_root() -> anyhow::Result<std::path::PathBuf> {
    Ok(cutex::config::paths::runtime_dir()?.join("agent-management").join("v1"))
}

fn rollback_export(target: &str, daemon_stopped: bool) -> anyhow::Result<()> {
    anyhow::ensure!(daemon_stopped, "stop TethysUNE Core services, then repeat with --daemon-stopped");
    let home = cutex::config::paths::config_dir()?;
    let result = rollback_export_at(&home, target, daemon_stopped)?;
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}

fn rollback_export_at(home: &Path, target: &str, daemon_stopped: bool) -> anyhow::Result<serde_json::Value> {
    anyhow::ensure!(
        daemon_stopped,
        "stop TethysUNE Core services, then repeat with --daemon-stopped"
    );
    // Refuse known blockers before creating the rollback tree or backup.
    // The stopped-writer prepare/export path repeats this read-only pass.
    let preflight = || cutex::upgrade::older_stores::preflight(home, target);
    if matches!(target, "r262" | "r263" | "r264") {
        preflight()?;
        // These predecessors read the hot/cold contracts. Do not
        // export legacy JSON, restore cold asks, or create a downgrade tree.
        // This format-only result does not waive kit archive/pending/retry
        // guards, stopped-writer fencing or consistent backups.
        return Ok(serde_json::json!({"target":target,"daemonStopped":true,
            "exports":[],"displaced":null,"backup":null,"hotStoresPreserved":true}));
    }
    let rollback_dir = home
        .join("rollback-export")
        .join(uuid::Uuid::new_v4().to_string());
    let displaced = rollback_dir.join("displaced");
    let backup = (target != "r256").then(|| rollback_dir.join("backup"));
    let recovered_sqlite_journals = if let Some(backup) = &backup {
        cutex::upgrade::backup::backup_for_stopped_rollback_export(home, backup, preflight)?
            .recovered_sqlite_journals
    } else {
        preflight()?;
        Vec::new()
    };
    let notes = if target == "r256" {
        cutex::upgrade::older_stores::export_hot_stores(home, target, true)?
    } else {
        cutex::upgrade::older_stores::prepare(home, &displaced, target).with_context(|| {
            format!(
                "rollback export failed; services must remain stopped; restore or reconcile from {}",
                backup.as_ref().expect("older target backup").display()
            )
        })?
    };

    Ok(serde_json::json!({
        "target": target,
        "daemonStopped": true,
        "exports": notes,
        "displaced": displaced,
        "backup": backup,
        "recoveredSqliteJournals": recovered_sqlite_journals,
    }))
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    include!("rollback_r263_tests.rs");

    #[test]
    fn r299_rollback_export_preserves_authoritative_sqlite_roster() {
        let fixture = R263Fixture::new();
        let roster = fixture.0.join("runtime/agent-management/v1");
        let store = cutex::agent_management::AgentManagementStore::open(&roster).unwrap();
        store.import_now().unwrap();
        drop(store);
        let status = || cutex::agent_management::roster_status(&roster).unwrap();
        assert_eq!(status()["authority"], "sqlite");
        let database = roster.join("roster.sqlite3");
        let original = std::fs::read(&database).unwrap();

        let older = super::rollback_export_at(&fixture.0, "r263", true).unwrap_err();
        assert!(older.to_string().contains("R1 roster export"));
        assert!(!fixture.0.join("rollback-export").exists());

        let exported = super::rollback_export_at(&fixture.0, "r299", true).unwrap();
        assert_eq!(exported["target"], "r299");
        assert_eq!(exported["daemonStopped"], true);
        assert_eq!(exported["exports"], json!([]));
        assert_eq!(status()["authority"], "sqlite");
        assert_eq!(std::fs::read(database).unwrap(), original);

        let backup = std::path::PathBuf::from(exported["backup"].as_str().unwrap());
        let copied_roster = backup.join("home/runtime/agent-management/v1");
        assert_eq!(cutex::agent_management::roster_status(&copied_roster).unwrap()["authority"], "sqlite");
    }

    #[test]
    fn r264_cli_preserves_empty_and_real_archive_contract_without_conversion() {
        let f = R263Fixture::new();
        check_r264(&f, true);
        let mut receipt = old_archive_receipt();
        receipt["request"]["review"]["operation"] = json!("permanent_retire");
        receipt["stage"] = json!("permanent_retirement_committed");
        receipt["archiveKind"] = json!("permanent");
        receipt["restorable"] = json!(false);
        let marker = json!({"minimum_reader_release":"r264","binary_only_rollback_blocked_to":["r263"],
            "reason":"archive_receipt_fields_and_permanent_enum_variants"});
        f.write(
            "cutex-sessions.json",
            &json!({"sessions":{},
            "archive_storage_contract_v1":marker,"agent_archive_receipts":{"fixture":receipt}}),
        );
        check_r264(&f, true);
        f.check(false); // r263 still cannot read this archive contract.
        let before = f.tree();
        assert!(super::rollback_export_at(&f.0, "r264", false).is_err());
        assert_eq!(f.tree(), before);
        receipt["stage"] = json!("future");
        f.write(
            "cutex-sessions.json",
            &json!({"sessions":{},"agent_archive_receipts":{"fixture":receipt}}),
        );
        check_r264(&f, false);
    }

    fn check_r264(f: &R263Fixture, allowed: bool) {
        let before = f.tree();
        let preflight = cutex::upgrade::older_stores::preflight(&f.0, "r264");
        assert_eq!(preflight.is_ok(), allowed, "{preflight:?}");
        let result = super::rollback_export_at(&f.0, "r264", true);
        assert_eq!(result.is_ok(), allowed, "{result:?}");
        if allowed {
            assert_eq!(
                result.unwrap(),
                json!({"target":"r264","daemonStopped":true,
            "exports":[],"displaced":null,"backup":null,"hotStoresPreserved":true})
            );
        }
        assert_eq!(
            f.tree(),
            before,
            "r264 CLI/preflight changed source tree/bytes/identity"
        );
    }

    #[test]
    fn predecessor_cli_checks_required_session_revision_including_wal() {
        let f = R263Fixture::new();
        let db = rusqlite::Connection::open(f.0.join("cutex-sessions.sqlite3")).unwrap();
        db.execute_batch("PRAGMA user_version=1;
            CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
            INSERT INTO meta VALUES('store_revision','1');
            CREATE TABLE sessions(key TEXT PRIMARY KEY,cutex_session_id TEXT NOT NULL,codex_session_id TEXT,formal_agent_name TEXT,archive_state TEXT NOT NULL,rev INTEGER NOT NULL,record_json TEXT NOT NULL);
            CREATE TABLE receipts(map TEXT NOT NULL,key TEXT NOT NULL,rev INTEGER NOT NULL,json TEXT NOT NULL,PRIMARY KEY(map,key));
            PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;").unwrap();
        db.execute("INSERT INTO receipts VALUES('agent_archive','fixture',1,?1)",
            [old_archive_receipt().to_string()]).unwrap();
        f.check(true); check_r264(&f, true);
        for revision in ["bad", "-1", "18446744073709551616"] {
            db.execute("UPDATE meta SET value=?1 WHERE key='store_revision'", [revision]).unwrap();
            f.check(false); check_r264(&f, false);
        }
        db.execute_batch("DELETE FROM meta").unwrap();
        f.check(false); check_r264(&f, false);
        db.execute_batch("INSERT INTO meta VALUES('store_revision','1'); UPDATE receipts SET rev=-1").unwrap();
        f.check(false); check_r264(&f, false);
        db.execute_batch("UPDATE receipts SET rev=1").unwrap();
        f.check(true); check_r264(&f, true);
    }

    #[test]
    fn predecessor_cli_retains_historical_digests_and_refuses_future_markers() {
        let f = R263Fixture::new();
        let mut receipt = old_archive_receipt();
        for key in ["durable_sha256", "authority_sha256"] {
            receipt["request"]["review"][key] = json!("b".repeat(64));
            f.write("cutex-sessions.json", &json!({"sessions":{},"agent_archive_receipts":{"fixture":receipt}}));
            f.check(true); check_r264(&f, true);
        }
        f.write("cutex-sessions.json", &json!({"sessions":{},"archive_storage_contract_v2":{
            "minimum_reader_release":"r265"},"agent_archive_receipts":{"fixture":receipt}}));
        f.check(false); check_r264(&f, false);
    }

    #[test]
    fn r264_cli_keeps_original_retry_settlement_and_pending_stop_gates() {
        let f = R263Fixture::new();
        f.write(RETRY_GUARD, &inert_retry());
        check_r264(&f, true);
        // Existing retry obligations are unrelated to the removed bus feature.
        for field in ["plan", "settlement"] {
            let mut retry = inert_retry();
            retry["sessions"]["cutex.fixture"][field] = json!({"phase":"uncertain"});
            f.write(RETRY_GUARD, &retry);
            check_r264(&f, false);
        }
        f.write(RETRY_GUARD, &inert_retry());
        let path = f.0.join(PENDING_GUARD);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch(PENDING_SCHEMA).unwrap();
        check_r264(&f, true);
        db.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
            INSERT INTO pending_stop VALUES(1,'s','9','r','h','Offline',0,0)",
        )
        .unwrap();
        check_r264(&f, false);
        db.execute_batch("DELETE FROM pending_stop").unwrap();
        check_r264(&f, true);
        drop(db);
    }

    #[cfg(windows)]
    #[test]
    fn r264_cli_denied_and_oversize_inputs_are_not_absence() {
        use std::os::windows::fs::OpenOptionsExt;
        let f = R263Fixture::new();
        f.write(RETRY_GUARD, &inert_retry());
        let held = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(f.0.join(RETRY_GUARD))
            .unwrap();
        assert!(super::rollback_export_at(&f.0, "r264", true).is_err());
        drop(held);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(f.0.join(RETRY_GUARD))
            .unwrap();
        file.set_len(64 * 1024 * 1024 + 1).unwrap();
        drop(file);
        check_r264(&f, false);
        f.write(RETRY_GUARD, &inert_retry());
        let original = f.0.join("runtime/model-overload-retry");
        let private_target = f.0.join("private-target");
        std::fs::rename(&original, &private_target).unwrap();
        let created = std::process::Command::new("cmd.exe")
            .args(["/d", "/c", "mklink", "/J"])
            .arg(original.to_string_lossy().replace('/', "\\"))
            .arg(private_target.to_string_lossy().replace('/', "\\"))
            .output()
            .unwrap();
        assert!(created.status.success(), "private junction fixture failed");
        let saved = std::fs::read(private_target.join("state-v1.json")).unwrap();
        let refused = super::rollback_export_at(&f.0, "r264", true).is_err();
        // Remove only the private fixture junction before recursive RAII cleanup.
        std::fs::remove_dir(&original).unwrap();
        assert!(refused);
        assert_eq!(
            std::fs::read(private_target.join("state-v1.json")).unwrap(),
            saved
        );
        assert!(!f.0.join("rollback-export").exists());
    }

    #[test]
    fn r264_cli_v7_success_unknown_version_and_orphan_sidecar_refusal() {
        let f = R263Fixture::new();
        let bus = "runtime/management-v2/agent-bus-message-state.json";
        f.write(bus, &json!({"version":7,"messages":{}}));
        check_r264(&f, true);
        for version in [json!(8), json!(99), json!("bad")] {
            f.write(bus, &json!({"version":version,"messages":{}}));
            check_r264(&f, false);
        }
        f.write(bus, &json!({"version":7,"messages":{}}));
        f.raw(
            "runtime/management-v2/management-state.sqlite3-wal",
            b"orphan",
        );
        check_r264(&f, false);
    }

    #[test]
    fn archive_commands_refuse_before_resolving_a_home_without_offline_confirmation() {
        use cutex::cli::args::StorageCommand;
        for command in [StorageCommand::AsksArchive {before:None,daemon_stopped:false},
            StorageCommand::AsksArchiveRestore {target:"r261".into(),daemon_stopped:false},
            StorageCommand::OwnerInputImport {daemon_stopped:false}] {
            assert!(super::run(command).unwrap_err().to_string().contains("--daemon-stopped"));
        }
    }

    #[test]
    fn rollback_export_requires_an_explicit_offline_confirmation() {
        let error = super::rollback_export("r256", false).unwrap_err();
        assert!(error.to_string().contains("--daemon-stopped"));
    }

    #[test]
    fn rollback_export_recovers_hot_pending_stops_journal() {
        const CHILD_HOME: &str = "CUTEX_TEST_ROLLBACK_HOT_JOURNAL_HOME";
        const DATABASE: &str = "runtime/management-v2/pending-stops.sqlite";
        const MARKER: &str = ".hot-journal-test-home";
        const FIXTURE: &str = "rollback-export hot pending stops journal";
        if let Some(home) = std::env::var_os(CHILD_HOME) {
            let home = std::path::PathBuf::from(home);
            assert_eq!(std::fs::read_to_string(home.join(MARKER)).unwrap(), FIXTURE);
            let writer = rusqlite::Connection::open(home.join(DATABASE)).unwrap();
            // Match the interrupted shutdown: a stopped process has left a
            // rollback journal with pages already written to the database.
            writer.execute_batch("PRAGMA cache_size=4; PRAGMA cache_spill=ON;
                BEGIN IMMEDIATE; UPDATE pending_stop SET message='uncommitted' WHERE id=1;
                WITH RECURSIVE rows(n) AS (VALUES(2) UNION ALL SELECT n+1 FROM rows WHERE n<64)
                INSERT INTO pending_stop SELECT n, 'session', CAST(n AS TEXT), '', '', zeroblob(4096), 0, 0 FROM rows;").unwrap();
            std::process::exit(0);
        }

        let fixture = R263Fixture::new();
        let home = &fixture.0;
        std::fs::write(home.join(MARKER), FIXTURE).unwrap();
        let database = home.join(DATABASE);
        std::fs::create_dir_all(database.parent().unwrap()).unwrap();
        {
            let writer = rusqlite::Connection::open(&database).unwrap();
            writer.execute_batch("PRAGMA page_size=512; PRAGMA journal_mode=DELETE;
                PRAGMA synchronous=FULL;").unwrap();
            writer.execute_batch(PENDING_SCHEMA).unwrap();
            writer.execute_batch("INSERT INTO pending_stop VALUES (1, 'session', '1', '', '', 'committed', 0, 0);").unwrap();
        }
        let child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "cli_app::storage_cli::tests::rollback_export_recovers_hot_pending_stops_journal"])
            .env(CHILD_HOME, home)
            .output().unwrap();
        assert!(child.status.success(), "{}", String::from_utf8_lossy(&child.stderr));
        {
            let reader = rusqlite::Connection::open_with_flags(&database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            let error = reader.query_row("PRAGMA schema_version", [], |row| row.get::<_, i64>(0)).unwrap_err();
            assert!(matches!(&error, rusqlite::Error::SqliteFailure(error, _)
                if error.extended_code == rusqlite::ffi::SQLITE_READONLY_ROLLBACK), "{error}");
        }

        let tree = fixture.tree();
        assert!(super::rollback_export_at(home, "r298", false).is_err());
        assert_eq!(fixture.tree(), tree);
        let result = super::rollback_export_at(home, "r298", true).unwrap();
        assert_eq!(result["recoveredSqliteJournals"], json!([DATABASE]));
        let backup = std::path::Path::new(result["backup"].as_str().unwrap());
        let manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(backup.join("home-manifest.json")).unwrap()).unwrap();
        assert_eq!(manifest["recoveredSqliteJournals"], json!([DATABASE]));
        let snapshot = rusqlite::Connection::open_with_flags(backup.join("home").join(DATABASE),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let row = snapshot.query_row("SELECT count(*), max(message) FROM pending_stop", [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))).unwrap();
        assert_eq!(row, (1, "committed".into()));
        snapshot.close().unwrap();
        let second = super::rollback_export_at(home, "r298", true).unwrap();
        assert_eq!(second["recoveredSqliteJournals"], json!([]));
    }

    #[test]
    fn immediate_r262_export_validates_without_creating_a_downgrade_tree() {
        let home = std::env::temp_dir().join(format!("cutex-r262-noop-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&home).unwrap();
        let result = super::rollback_export_at(&home, "r262", true).unwrap();
        assert_eq!(result["hotStoresPreserved"], true);
        assert_eq!(result["exports"], json!([]));
        assert_eq!(std::fs::read_dir(&home).unwrap().count(), 0);
        let r263 = super::rollback_export_at(&home, "r263", true).unwrap();
        assert_eq!(r263, json!({"target":"r263","daemonStopped":true,
            "exports":[],"displaced":null,"backup":null,"hotStoresPreserved":true}));
        assert_eq!(super::rollback_export_at(&home, "r264", true).unwrap(),
            json!({"target":"r264","daemonStopped":true,"exports":[],
                "displaced":null,"backup":null,"hotStoresPreserved":true}));
        assert_eq!(std::fs::read_dir(&home).unwrap().count(), 0);
        std::fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn r263_cli_corruption_refuses_without_backup_or_migration() {
        let home = std::env::temp_dir().join(format!("cutex-cli-r263-{}", uuid::Uuid::new_v4()));
        let path = home.join("runtime/asks/asks-v1.json");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, b"corrupt").unwrap();
        assert!(super::rollback_export_at(&home, "r263", true).is_err());
        assert!(!home.join("rollback-export").exists());
        assert!(!home.join("runtime/management-v2").exists());
        assert_eq!(std::fs::read(path).unwrap(), b"corrupt");
        std::fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn blocking_preflight_writes_no_backup_or_rollback_tree() {
        let home = std::env::temp_dir().join(format!("cutex-storage-cli-preflight-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&home).unwrap();
        let state = json!({
            "version": 1,
            "revision": 1,
            "alarmRoles": {
                "alarm-1": {"owner": "cutex.owner", "projectId": "project", "rawDigest": "digest", "target": "cutex.director"}
            }
        });
        cutex::config::atomic::write_private_pretty_json_atomic(
            &home.join("runtime/director-address/ownership-v1.json"), &state, "Director downgrade preflight fixture",
        ).unwrap();

        let error = super::rollback_export_at(&home, "r252", true).unwrap_err();
        assert!(error.to_string().contains("director_targeted_alarm_role"), "{error:#}");
        assert!(!home.join("rollback-export").exists(), "preflight refusal must not create backup output");
        std::fs::remove_dir_all(home).unwrap();
    }
}
