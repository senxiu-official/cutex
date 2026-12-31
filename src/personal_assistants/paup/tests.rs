use super::*;
use crate::upgrade::manifest::{MigrationClass, Mode};
use crate::upgrade::stage::fixtures::installed_layout;
use crate::upgrade::state::{Busy, NeedsOwner, PackageRun, Phase, Run, RunError, RunKind, State};
use std::fs;

#[test]
fn operation_schema_and_parser_accept_only_local_reads() {
    let tool = &definitions()[0];
    assert_eq!(tool["name"], NAME);
    let validator = jsonschema::validator_for(&tool["inputSchema"]).unwrap();
    for args in [
        json!({"op": "status"}),
        json!({"op": "history"}),
        json!({"op": "history", "limit": 200}),
        json!({"op": "run", "runId": "upg-0123456789ab"}),
        json!({"op": "settings"}),
    ] {
        assert!(validator.is_valid(&args), "{args}");
        assert!(operation(&args).is_ok(), "{args}");
    }
    assert!(matches!(operation(&json!({"op": "history"})).unwrap(), Operation::History { limit: 20 }));

    for args in [
        Value::Null,
        json!({}),
        json!({"op": "check"}),
        json!({"op": "stage"}),
        json!({"op": "apply"}),
        json!({"op": "cancel"}),
        json!({"op": "rollback"}),
        json!({"op": "status", "actor": "owner"}),
        json!({"op": "status", "instanceId": "remote"}),
        json!({"op": "settings", "source": "mirror"}),
        json!({"op": "status", "limit": 1}),
        json!({"op": "history", "limit": 201}),
        json!({"op": "history", "limit": 0}),
        json!({"op": "history", "limit": null}),
        json!({"op": "history", "runId": "upg-abc"}),
        json!({"op": "run"}),
        json!({"op": "run", "runId": "../private"}),
        json!({"op": "run", "runId": ".."}),
        json!({"op": "run", "runId": "upg-abc", "limit": 1}),
    ] {
        assert!(!validator.is_valid(&args), "{args}");
        assert!(operation(&args).is_err(), "{args}");
    }
}

#[test]
fn unmanaged_reads_have_no_run_and_return_default_settings() {
    let status = read_local(None, Operation::Status {}).unwrap();
    assert_eq!(status["managed"], false);
    assert!(status["run"].is_null());
    assert_eq!(read_local(None, Operation::History { limit: 20 }).unwrap(), json!({"runs": []}));
    let settings = read_local(None, Operation::Settings {}).unwrap();
    assert_eq!(settings["settings"], status["settings"]);
    assert!(settings["settings"].get("source").is_none());
    let error = read_local(None, Operation::Run { run_id: "upg-missing".into() }).unwrap_err();
    assert_eq!(error.to_string(), "run_not_found");
}

#[test]
fn managed_reads_reuse_records_and_return_only_allowlisted_fields() {
    let layout = installed_layout("r239", 40);
    let local = Some(&layout);
    let sentinel = "fixture-private-value";
    let mut settings = Settings {
        source: Some(format!("https://example.invalid/{sentinel}")),
        check_interval_hours: 12,
        auto_stage: false,
        ..Settings::default()
    };
    settings.extra.insert("futureSetting".into(), json!(sentinel));
    settings.save(&layout).unwrap();

    let mut failed = Run::new(RunKind::Apply, "r239", "r240", Mode::Full, MigrationClass::RollbackSafe, 3600, PackageRun::After);
    failed.fail(Phase::NeedsOwner, "verify_failed", sentinel);
    failed.backup_dir = Some(format!("/{sentinel}/backup"));
    failed.displaced.push(format!("/{sentinel}/displaced"));
    failed.needs_owner = Some(NeedsOwner { reason: sentinel.into(), commands: vec![sentinel.into()] });
    failed.extra.insert("futureRunField".into(), json!({"token": sentinel}));
    state::record_run(&layout, &failed).unwrap();

    let mut active = Run::new(RunKind::Rollback, "r240", "r239", Mode::Full, MigrationClass::RollbackSafe, 3600, PackageRun::None);
    active.enter(Phase::WaitingIdle, Some(sentinel.into()));
    active.waiting_for.push(Busy {
        reason: "activeTurn".into(), cutex_session_id: Some(sentinel.into()), name: Some(sentinel.into()), detail: Some(sentinel.into()),
    });
    state::record_run(&layout, &active).unwrap();
    State::update(&layout, |state| {
        state.last_check_error = Some(RunError { code: "check_failed".into(), message: sentinel.into() });
        state.extra.insert("staging".into(), json!({
            "state": "failed", "release": "r241", "error": {"code": "stage_failed", "message": sentinel},
            "futureStageField": sentinel
        }));
    }).unwrap();

    let paths = [layout.state_path(), layout.history_path(), layout.settings_path(), layout.run_dir(&failed.run_id).join("run.json")];
    let before = paths.each_ref().map(|path| fs::read(path).unwrap());
    assert!(!layout.lock_path().exists());

    let status = read_local(local, Operation::Status {}).unwrap();
    assert_eq!(status["installed"]["release"], "r239");
    assert_eq!(status["lastCheckError"], json!({"code": "check_failed"}));
    assert_eq!(status["staging"]["error"], json!({"code": "stage_failed"}));
    assert_eq!(status["run"]["waitingCount"], 1);
    assert_eq!(status["run"]["timeline"][1]["phase"], "waiting-idle");
    assert!(status.get("base").is_none());
    assert!(status.get("trustedKeys").is_none());

    let history = read_local(local, Operation::History { limit: 2 }).unwrap();
    assert_eq!(history["runs"][0], status["run"]);
    let limited = read_local(local, Operation::History { limit: 1 }).unwrap();
    assert_eq!(limited, json!({"runs": [status["run"]]}));
    let detail = read_local(local, Operation::Run { run_id: failed.run_id.clone() }).unwrap();
    assert_eq!(detail["run"], history["runs"][1]);
    assert_eq!(detail["run"]["phase"], "needs-owner");
    assert_eq!(detail["run"]["needsOwner"], true);
    assert_eq!(detail["run"]["error"], json!({"code": "verify_failed"}));
    let settings = read_local(local, Operation::Settings {}).unwrap();
    assert_eq!(settings["settings"], status["settings"]);
    assert_eq!(settings["settings"]["checkIntervalHours"], 12);
    assert!(settings["settings"].get("source").is_none());
    for view in [status, history, detail, settings] {
        assert!(!view.to_string().contains(sentinel));
    }

    let error = read_local(local, Operation::Run { run_id: "upg-missing".into() }).unwrap_err();
    assert_eq!(error.to_string(), "run_not_found");
    assert_eq!(before, paths.each_ref().map(|path| fs::read(path).unwrap()));
    assert!(!layout.lock_path().exists());
    fs::remove_dir_all(layout.base).unwrap();
}
