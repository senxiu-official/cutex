use super::*;
use crate::management::v2::{storage_cleanup as engine, storage_cleanup_state as state};

const NATIVE: &str = "11111111-1111-4111-8111-111111111111";
struct Fixture {
    root: PathBuf,
    session: String,
    native: PathBuf,
}
impl Fixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("manual-cleanup-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let root = dir.canonicalize().unwrap();
        let session = format!("cutex.{}", uuid::Uuid::new_v4());
        let native = root.join(PREFIX).join(NATIVE);
        fs::create_dir_all(&native).unwrap();
        let f = Self {
            root,
            session,
            native,
        };
        f.save(false);
        f
    }
    fn save(&self, active: bool) {
        let mut record = CutexSessionRecord::new(
            self.session.clone(),
            Some(NATIVE.into()),
            crate::platform::host::current_host_name(),
            self.root.to_string_lossy().into(),
            None,
        )
        .unwrap();
        record.formal_agent_name = Some("Offline agent".into());
        record.explicit_launch = Some(crate::agent_management::ExplicitLaunchContract {
            version: 4,
            migration_action_id: None,
            native_id: NATIVE.into(),
            native_home: self.native.clone(),
            bundle_manifest: self.native.join("bundle.json"),
            bundle_sha256: crate::role_revision::sha256_bytes(b"fixture"),
        });
        if active {
            record.runtime_pid = Some(std::process::id());
        }
        let path = self.root.join("cutex-sessions.json");
        crate::session::store::with_locked_session_store(&path, |state| {
            state.sessions.insert(self.session.clone(), record);
            crate::session::store::save_locked_session_store(&path, state)
        })
        .unwrap()
    }
    fn preview(&self, request: Value) -> Value {
        let plan = engine::preview(&self.root, request, actor()).unwrap();
        crate::management::v2::schema_export::assert_valid("storage-cleanup", "preview", &plan);
        plan
    }
    fn clean(&self, plan: &Value, index: usize) -> Value {
        let body = json!({"previewId":plan["previewId"],"items":[plan["items"][index]["id"]],
            "requestId":uuid::Uuid::new_v4().to_string(),"confirmed":true,"confirmText":"删除"});
        let received = engine::execute(&self.root, body, actor()).unwrap();
        let id = received["runId"].as_str().unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let run = state::run(&self.root, id).unwrap().unwrap();
            if run["state"] != "running" {
                let result = engine::public_run(run);
                crate::management::v2::schema_export::assert_valid(
                    "storage-cleanup",
                    "run",
                    &result,
                );
                return result;
            }
            assert!(Instant::now() < deadline, "worker did not finish");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    fn recovery(&self, days: u64, status: &str) -> PathBuf {
        let action = format!("revert-{}", uuid::Uuid::new_v4());
        let dir = self.root.join(REVERTS).join(&action);
        fs::create_dir_all(&dir).unwrap();
        let backup = dir.join("before.jsonl");
        let ancestor = dir.join("ancestor-1.jsonl");
        let receipt = dir.join("receipt.json");
        fs::write(&backup, b"previous history").unwrap();
        fs::write(&ancestor, b"previous ancestor").unwrap();
        fs::write(
            &receipt,
            json!({"actionId":action,"threadId":NATIVE,"status":status,
            "beforeTurnId":"turn-1","removedTurnIds":["turn-1","turn-2"],"backup":backup,
            "sources":[{"backup":backup},{"backup":ancestor}]})
            .to_string(),
        )
        .unwrap();
        for file in [backup, ancestor, receipt] {
            fs::File::options()
                .write(true)
                .open(file)
                .unwrap()
                .set_times(
                    fs::FileTimes::new()
                        .set_modified(SystemTime::now() - Duration::from_secs(days * 86400)),
                )
                .unwrap();
        }
        dir
    }
}
fn actor() -> Value {
    json!({"principal":"owner","clientName":"desktop","deviceId":null})
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[test]
fn manual_cache_is_bound_to_explicit_offline_home_and_selection() {
    let f = Fixture::new();
    for path in [
        "cache/tmp",
        "sessions/history",
        "generated_images/keep.png",
        "artifacts/keep",
        "archived_sessions/old",
        ".tmp/temporary",
    ] {
        let file = f.native.join(path);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, b"sample").unwrap();
    }
    let plan = f.preview(json!({"action":"native-cache"}));
    assert_eq!(plan["items"].as_array().unwrap().len(), 2, "{plan}");
    assert_eq!(plan["freeableBytes"], 12, "{plan}");
    assert!(plan["items"][0].get("categoryEvidence").is_none());
    assert_eq!(plan["items"][0]["sessionId"], f.session);
    assert!(engine::execute(&f.root,json!({"requestId":uuid::Uuid::new_v4().to_string(),"previewId":plan["previewId"],"confirmed":true,"confirmText":"删除"}),actor()).is_err());
    let run = f.clean(&plan, 0);
    assert_eq!(run["freedBytes"], 6, "{run}");
    assert!(!f.native.join(".tmp").exists());
    for path in [
        "cache/tmp",
        "sessions/history",
        "generated_images/keep.png",
        "artifacts/keep",
        "archived_sessions/old",
    ] {
        assert_eq!(fs::read(f.native.join(path)).unwrap(), b"sample");
    }
}
fn assert_changed(run: &Value) {
    assert_eq!(run["state"], "completed", "{run}");
    assert_eq!(run["freedBytes"], 0);
    let item = &run["items"][0];
    assert_eq!(item["outcome"], "skipped");
    assert_eq!(item["code"], "changed");
    assert!(item["reason"].as_str().unwrap().contains("Preview again"));
}

#[test]
fn running_replaced_busy_or_protected_cache_never_moves() {
    let f = Fixture::new();
    let path = f.native.join("cache");
    fs::create_dir(&path).unwrap();
    let file = path.join("entry");
    fs::write(&file, b"x").unwrap();
    let ask = json!({"action":"native-cache"});
    let plan = f.preview(ask.clone());
    f.save(true);
    assert_eq!(f.preview(ask.clone())["items"][0]["eligible"], false);
    assert_changed(&f.clean(&plan, 0));
    f.save(false);
    let plan = f.preview(ask.clone());
    fs::write(&file, b"new data").unwrap();
    assert_eq!(f.clean(&plan, 0)["freedBytes"], 0);
    let plan = f.preview(ask.clone());
    let lane = crate::management::v2::session_coordination::session_lane(&f.session).unwrap();
    let guard = lane.try_lock().unwrap();
    assert_eq!(f.clean(&plan, 0)["freedBytes"], 0);
    drop(guard);
    assert_eq!(fs::read(&file).unwrap(), b"new data");
    fs::write(path.join("keep.png"), b"image").unwrap();
    assert_eq!(f.preview(ask)["items"][0]["code"], "protected_content");
}
#[test]
fn installed_markets_and_share_metadata_are_never_cache() {
    let f = Fixture::new();
    let tmp = f.native.join(".tmp");
    fs::create_dir_all(tmp.join("plugins/images")).unwrap();
    fs::write(tmp.join("plugins/images/logo.svg"), b"icon").unwrap();
    let ask = json!({"action":"native-cache"});
    let before = f.preview(ask.clone());
    assert_eq!(before["items"][0]["eligible"], true, "{before}");
    fs::create_dir_all(tmp.join("marketplaces/team")).unwrap();
    let installed = tmp.join("marketplaces/team/config");
    fs::write(&installed, b"local settings").unwrap();
    assert_eq!(
        f.preview(ask.clone())["items"][0]["code"],
        "protected_content"
    );
    assert_eq!(f.clean(&before, 0)["freedBytes"], 0);
    assert_eq!(fs::read(&installed).unwrap(), b"local settings");
    fs::remove_file(&installed).unwrap();
    fs::remove_dir(tmp.join("marketplaces/team")).unwrap();
    fs::remove_dir(tmp.join("marketplaces")).unwrap();
    fs::write(tmp.join("plugin-share-local-paths-v1.json"), b"{}").unwrap();
    assert_eq!(f.preview(ask)["items"][0]["code"], "protected_content");
}

#[test]
fn temporary_build_assets_are_allowed_but_generated_images_are_preserved() {
    let f = Fixture::new();
    let path = Path::new("runtime/stock-tmp/occurrences/fixture/shell");
    let shell = f.root.join(path);
    fs::create_dir_all(shell.join("images")).unwrap();
    fs::write(shell.join("images/logo.svg"), b"svg").unwrap();
    fs::hard_link(shell.join("images/logo.svg"), shell.join("copy.svg")).unwrap();
    let allowed = || {
        allowed_payload(
            "stock-tmp",
            path,
            &files::fingerprint(&f.root, path).unwrap(),
        )
    };
    assert!(allowed());
    fs::create_dir(shell.join("generated_images")).unwrap();
    fs::write(shell.join("generated_images/keep.png"), b"image").unwrap();
    assert!(!allowed());
}

#[test]
fn recovery_age_receipt_and_turn_boundary_are_required() {
    let f = Fixture::new();
    let dir = f.recovery(40, "complete");
    for days in [7, 15, 31] {
        assert!(engine::preview(
            &f.root,
            json!({"action":"history-reverts","olderThanDays":days}),
            actor()
        )
        .is_err())
    }
    assert_eq!(
        f.preview(json!({"action":"history-reverts","olderThanDays":90}))["freeableBytes"],
        0
    );
    let ask = json!({"action":"history-reverts","olderThanDays":30});
    let plan = f.preview(ask.clone());
    assert_eq!(plan["items"].as_array().unwrap().len(), 2);
    assert_eq!(plan["items"][1]["beforeTurnId"], "turn-1");
    assert_eq!(plan["items"][1]["removedTurns"], 2);
    let run = f.clean(&plan, 1);
    assert_eq!(run["items"][0]["outcome"], "deleted", "{run}");
    assert!(!dir.join("before.jsonl").exists());
    assert!(dir.join("receipt.json").is_file() && dir.join("ancestor-1.jsonl").is_file());
    let plan = f.preview(ask.clone());
    fs::write(dir.join("receipt.json"), b"{}").unwrap();
    assert_eq!(f.clean(&plan, 0)["freedBytes"], 0);
    assert!(dir.join("ancestor-1.jsonl").is_file());
    f.recovery(100, "prepared");
    f.recovery(100, "outcome_unknown");
    assert_eq!(f.preview(ask)["freeableBytes"], 0);
}

#[test]
fn native_config_diagnostics_are_redacted_and_count_only_returned_directories() {
    let f = Fixture::new();
    for leaf in ["cache", ".tmp"] {
        let dir = f.native.join(leaf);
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("entry"), b"keep").unwrap();
    }
    let config = f.native.join("config.toml");
    let ask = json!({"action":"native-cache"});
    let before = f.preview(ask.clone());
    fs::write(&config, "sentinel_key = 'sentinel_value").unwrap();
    let first =
        engine::preview_with_limits(&f.root, ask.clone(), actor(), Duration::from_secs(20), 1)
            .unwrap();
    let next = f.preview(json!({"action":"native-cache","cursor":first["nextCursor"]}));
    for page in [first, next] {
        assert_eq!(page["items"][0]["code"], "native_config_unverified");
        assert_eq!(page["items"][0]["configIssue"], "unknown_value");
        assert_eq!(
            page["configIssueCounts"],
            json!({
                "path_list":0,"named_pipe":0,"invalid_path":0,"unknown_value":1
            })
        );
        assert!(!page.to_string().contains("sentinel"));
    }
    let run = f.clean(&before, 0);
    assert_changed(&run);
    assert!(!run.to_string().contains("sentinel"));
    fs::write(&config, r#"sentinel_key = "/sentinel_path\u0000""#).unwrap();
    let plan = f.preview(ask);
    assert_eq!(plan["items"][0]["configIssue"], "invalid_path");
    assert_eq!(plan["configIssueCounts"]["invalid_path"], 2);
    assert!(!plan.to_string().contains("sentinel"));
}

#[test]
#[cfg(windows)]
fn native_cache_windows_mcp_paths_allow_only_verified_offline_owners() {
    let f = Fixture::new();
    let cache = f.native.join("cache");
    let tmp = f.native.join(".tmp");
    for dir in [&cache, &tmp] {
        fs::create_dir(dir).unwrap();
        fs::write(dir.join("data"), b"cache").unwrap();
    }
    let ask = json!({"action":"native-cache"});
    let config = f.native.join("config.toml");
    let disk = |path: &Path| {
        path.to_string_lossy()
            .trim_start_matches(r"\\?\")
            .to_owned()
    };
    let node = |second: &Path| {
        format!(
            "[mcp_servers.tools.env]\nNODE_REPL_TRUSTED_CODE_PATHS = '{};{}'\n",
            disk(&f.root.join("outside")),
            disk(second)
        )
    };
    let pipe = "SKY_CUA_NATIVE_PIPE_DIRECTORY = '\\\\.\\pipe\\tools'\n";
    fs::write(&config, node(&f.root.join("also-outside")) + pipe).unwrap();
    let plan = f.preview(ask.clone());
    assert_eq!(plan["freeableBytes"], 10, "{plan}");
    assert_eq!(
        plan["configIssueCounts"],
        json!({
            "path_list":0,"named_pipe":0,"invalid_path":0,"unknown_value":0
        })
    );
    assert!(plan["items"][0].get("configIssue").is_none());
    let unrelated =
        node(&f.root.join("other")).replace("NODE_REPL_TRUSTED_CODE_PATHS", "CUSTOM_PATH");
    fs::write(&config, unrelated).unwrap();
    let other = f.preview(ask.clone());
    assert_eq!(other["items"][0]["code"], "native_config_unverified");
    assert_eq!(other["configIssueCounts"]["path_list"], 2);
    fs::write(
        &config,
        "[mcp_servers.tools.env]\nNODE_REPL_TRUSTED_CODE_PATHS = 'cache;unresolved'",
    )
    .unwrap();
    let list = f.preview(ask.clone());
    assert_eq!(list["freeableBytes"], 0);
    assert_eq!(list["items"][0]["configIssue"], "path_list");
    assert_eq!(list["configIssueCounts"]["path_list"], 2);
    fs::write(
        &config,
        r"[mcp_servers.tools.env]
SKY_CUA_NATIVE_PIPE_DIRECTORY = '\\.\pipe\sentinel\child'",
    )
    .unwrap();
    let blocked = f.preview(ask.clone());
    assert_eq!(blocked["items"][0]["configIssue"], "named_pipe");
    assert_eq!(blocked["configIssueCounts"]["named_pipe"], 2);
    assert!(!blocked.to_string().contains("sentinel"));
    fs::write(&config, node(&tmp.join("data")) + pipe).unwrap();
    assert_eq!(
        f.preview(ask.clone())["items"][0]["code"],
        "session_reference"
    );
    assert_changed(&f.clean(&plan, 0));
    assert!(tmp.join("data").exists());
    fs::write(&config, node(&f.root.join("also-outside")) + pipe).unwrap();
    f.save(true);
    assert_eq!(f.preview(ask.clone())["freeableBytes"], 0);
    f.save(false);
    // Other homes' provenance must still be inspected before the bounded
    // session gate on hosts with hundreds of active and archived homes.
    for n in 0..864 {
        fs::create_dir(f.root.join(PREFIX).join(format!("other-{n}"))).unwrap();
    }
    assert_eq!(f.clean(&f.preview(ask), 1)["freedBytes"], 5);
    assert!(!cache.exists());
    assert!(tmp.exists());
}

#[test]
fn native_cache_retired_owner_and_unregistered_home_are_distinct() {
    let f = Fixture::new();
    let path = f.root.join("cutex-sessions.json");
    crate::session::store::with_locked_session_store(&path, |store| {
        let r = store.sessions.get_mut(&f.session).unwrap();
        r.archive_state = crate::session::model::CutexSessionArchiveState::Retired;
        crate::session::store::save_locked_session_store(&path, store)
    })
    .unwrap();
    let orphan = f
        .root
        .join(PREFIX)
        .join("22222222-2222-4222-8222-222222222222");
    for home in [&f.native, &orphan] {
        fs::create_dir_all(home.join("cache")).unwrap();
        fs::write(home.join("cache/data"), b"sample").unwrap();
    }
    let plan = f.preview(json!({"action":"native-cache"}));
    assert_eq!(plan["freeableBytes"], 6, "{plan}");
    assert_eq!(plan["items"][1]["code"], "native_owner_missing");
    assert_eq!(plan["items"][1]["eligible"], false);
    assert_eq!(f.clean(&plan, 0)["freedBytes"], 6);
    assert!(!f.native.join("cache").exists());
    assert!(orphan.join("cache/data").exists());
}

#[test]
fn references_after_preview_prevent_cache_cleanup() {
    let f = Fixture::new();
    let cache = f.native.join("cache");
    fs::create_dir(&cache).unwrap();
    let data = cache.join("dependency");
    fs::write(&data, b"keep").unwrap();
    let ask = json!({"action":"native-cache"});
    let before = f.preview(ask.clone());
    assert_eq!(before["freeableBytes"], 4);
    let adopter = f.root.join(PREFIX).join("pending-home");
    fs::create_dir(&adopter).unwrap();
    let adoption = adopter.join("adoption.json");
    fs::write(
        &adoption,
        json!({"native_id":"pending","dependencies":[{"path":data}]}).to_string(),
    )
    .unwrap();
    assert_eq!(
        f.preview(ask.clone())["items"][0]["code"],
        "session_reference"
    );
    assert_changed(&f.clean(&before, 0));
    fs::remove_file(adoption).unwrap();
    let before = f.preview(ask.clone());
    fs::write(
        f.native.join("config.toml"),
        "custom_path = 'cache/dependency'",
    )
    .unwrap();
    assert_eq!(f.preview(ask)["items"][0]["code"], "session_reference");
    assert_changed(&f.clean(&before, 0));
    assert_eq!(fs::read(data).unwrap(), b"keep");
}

#[test]
fn cache_pages_are_distinct_and_links_are_preserved() {
    let f = Fixture::new();
    for leaf in ["cache", ".tmp"] {
        let dir = f.native.join(leaf);
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("data"), b"a").unwrap();
    }
    fs::hard_link(f.native.join("cache/data"), f.native.join("outside")).unwrap();
    let first = engine::preview_with_limits(
        &f.root,
        json!({"action":"native-cache"}),
        actor(),
        Duration::from_secs(20),
        1,
    )
    .unwrap();
    assert_eq!(first["items"].as_array().unwrap().len(), 1);
    let cursor = first["nextCursor"].as_str().unwrap();
    let second = f.preview(json!({"action":"native-cache","cursor":cursor}));
    assert_eq!(second["items"].as_array().unwrap().len(), 1);
    assert_ne!(second["items"][0]["path"], first["items"][0]["path"]);
    assert_eq!(second["items"][0]["eligible"], false, "{second}");
    assert!(second.get("nextCursor").is_none());
    // Linking a file elsewhere after preview doesn't change the source
    // directory's mtime. The new link must still invalidate the fingerprint.
    fs::hard_link(f.native.join(".tmp/data"), f.native.join("after-preview")).unwrap();
    let run = f.clean(&first, 0);
    assert_eq!(run["freedBytes"], 0, "{run}");
    assert!(f.native.join(".tmp/data").is_file());
    assert!(engine::execute(&f.root,json!({"requestId":uuid::Uuid::new_v4().to_string(),"previewId":second["previewId"],"items":[second["items"][0]["id"]],"confirmed":true,"confirmText":"删除"}),actor()).is_err());
    assert_eq!(fs::read(f.native.join("outside")).unwrap(), b"a");
}
