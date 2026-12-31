//! Saved owner consent for initial ordinary approval rules. Never a PA grant.
use super::{require, Store};
use crate::{
    approvals::{ApprovalKind, ApprovalStore},
    management::control_plane::HumanManagementPrincipal,
};
use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::json;
use std::collections::BTreeMap;

pub type Choices = BTreeMap<ApprovalKind, bool>;

pub(super) fn initial_roles() -> super::phase1::RuleSet {
    super::phase1::RuleSet {
        revision: 1,
        rules: vec![super::phase1::Rule {
            id: "pa-creation-default".into(),
            scope: super::phase1::Scope::All,
            role: super::phase1::Role::Coordinate,
            note: Some("PA creation default".into()),
        }],
    }
}

pub fn defaults() -> Choices {
    use ApprovalKind::*;
    [
        (BrowserOpen, true),
        (AskDelivery, true),
        (ManagedService, true),
        (ServiceLifetime, true),
        (WorkflowRun, false),
        (BrowserClaim, false),
        (StaticRoot, false),
    ]
    .into_iter()
    .collect()
}

pub fn resolved(overrides: Option<&Choices>) -> Result<Choices> {
    let mut choices = defaults();
    if let Some(overrides) = overrides {
        require(
            overrides.keys().all(|kind| choices.contains_key(kind)),
            "invalid_arguments",
        )?;
        choices.extend(overrides.iter().map(|(kind, on)| (*kind, *on)));
    }
    Ok(choices)
}

pub fn options() -> serde_json::Value {
    json!({"defaults":defaults(),"expiry":{"mode":"revoked"},
        "onlyCurrentProject":false,"includeHighRiskVariants":false})
}

pub(super) fn save_plan(db: &Connection, assistant: &str, choices: &Choices) -> Result<()> {
    install_schema(db)?;
    db.execute(
        "INSERT INTO pa_creation_approval_rules(assistant,choices) VALUES(?1,?2)",
        params![assistant, serde_json::to_string(choices)?],
    )?;
    Ok(())
}

fn install_schema(db: &Connection) -> Result<()> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS pa_creation_approval_rules(
        assistant TEXT PRIMARY KEY,choices TEXT NOT NULL,sweep_pending INTEGER NOT NULL DEFAULT 1);")?;
    let mut query = db.prepare("PRAGMA table_info(pa_creation_approval_rules)")?;
    let columns = query
        .query_map([], |r| r.get::<_, String>(1))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(query);
    if !columns.iter().any(|name| name == "sweep_pending") {
        db.execute("ALTER TABLE pa_creation_approval_rules ADD COLUMN sweep_pending INTEGER NOT NULL DEFAULT 1",[])?;
    }
    db.execute_batch("CREATE INDEX IF NOT EXISTS pa_creation_approval_rules_pending ON pa_creation_approval_rules(assistant) WHERE sweep_pending=1;")?;
    Ok(())
}

pub(super) fn forget_plan(db: &Connection, assistant: &str) -> Result<()> {
    let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pa_creation_approval_rules')",[],|r|r.get(0))?;
    if exists {
        db.execute(
            "DELETE FROM pa_creation_approval_rules WHERE assistant=?1",
            [assistant],
        )?;
    }
    Ok(())
}

fn plan(db: &Connection, assistant: &str) -> Result<Option<Choices>> {
    let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pa_creation_approval_rules')",[],|r|r.get(0))?;
    if !exists {
        return Ok(None);
    }
    let value: Option<String> = db
        .query_row(
            "SELECT choices FROM pa_creation_approval_rules WHERE assistant=?1",
            [assistant],
            |r| r.get(0),
        )
        .optional()?;
    value
        .map(|s| serde_json::from_str(&s).map_err(Into::into))
        .transpose()
}

/// Startup/periodic compensation for a creation interrupted before bind. The
/// same provisioning lock protects live creation; owner-modified/deleted rules
/// are never undone or made eligible for automatic recreation.
pub(super) fn cleanup_unbound(store: &Store) -> Result<()> {
    let db = store.connection()?;
    let exists:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pa_creation_approval_rules')",[],|r|r.get(0))?;
    if !exists {
        return Ok(());
    }
    install_schema(&db)?;
    let mut after = String::new();
    loop {
        let mut query=db.prepare("SELECT assistant,choices FROM pa_creation_approval_rules WHERE sweep_pending=1 AND assistant>?1 ORDER BY assistant LIMIT 100")?;
        let page = query
            .query_map([&after], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if page.is_empty() {
            break;
        }
        for (assistant, raw) in page {
            after = assistant.clone();
            let result = (|| -> Result<()> {
                require(
                    assistant
                        .strip_prefix("pa-")
                        .is_some_and(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit())),
                    "invalid_arguments",
                )?;
                let _lock = store.provisioning_lock(&assistant)?;
                match store.get(&assistant) {
                    Ok(row) if row.session_id.is_some() => return forget_plan(&db, &assistant),
                    Ok(_) => {}
                    Err(e)
                        if matches!(
                            e.downcast_ref::<super::Fault>(),
                            Some(super::Fault("assistant_not_found"))
                        ) => {}
                    Err(e) => return Err(e),
                }
                let choices: Choices = serde_json::from_str(&raw)?;
                require(resolved(Some(&choices))? == choices, "invalid_arguments")?;
                ApprovalStore::open_default()?.cleanup_pa_creation_defaults(
                    &format!("personal-assistant-{assistant}"),
                    &choices
                        .iter()
                        .filter_map(|(kind, on)| on.then_some(*kind))
                        .collect(),
                    json!(choices),
                    chrono::Utc::now(),
                )?;
                db.execute(
                    "UPDATE pa_creation_approval_rules SET sweep_pending=0 WHERE assistant=?1",
                    [&assistant],
                )?;
                Ok(())
            })();
            if let Err(error) = result {
                if !matches!(
                    error.downcast_ref::<super::Fault>(),
                    Some(super::Fault("provisioning_in_progress"))
                ) {
                    eprintln!(
                        "Personal Assistant {assistant} creation-rule cleanup deferred: {error:#}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// Creation uses start=false and does not publish a session binding until the
/// rules and their once-only receipt have committed together in ApprovalStore.
/// A bound or historical PA has no work here, including on restart/upgrade.
pub(super) fn apply(
    store: &Store,
    assistant: &str,
    session: &str,
    owner: &HumanManagementPrincipal,
) -> Result<()> {
    let row = store.get(assistant)?;
    if row.session_id.is_some() {
        return Ok(());
    }
    let Some(choices) = plan(&store.connection()?, assistant)? else {
        return Ok(());
    };
    require(resolved(Some(&choices))? == choices, "invalid_arguments")?;
    let db = store.connection()?;
    install_schema(&db)?;
    db.execute(
        "UPDATE pa_creation_approval_rules SET sweep_pending=1 WHERE assistant=?1",
        [assistant],
    )?;
    let creation = format!("personal-assistant-{assistant}");
    let bound = format!("human-agent:{creation}");
    let record = crate::session::store::shared_session_row(session)?
        .ok_or_else(|| super::fault("creation_binding_incomplete"))?;
    require(
        record.creation_action.as_deref() == Some(bound.as_str())
            && record.is_active()
            && record.retired_at.is_none(),
        "creation_binding_incomplete",
    )?;
    ApprovalStore::open_default()?.create_pa_defaults(
        owner,
        &creation,
        session,
        &row.config.name,
        choices
            .iter()
            .filter_map(|(kind, on)| on.then_some(*kind))
            .collect(),
        json!(choices),
        chrono::Utc::now(),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::personal_assistants::Config;
    use crate::session::{model::CutexSessionRecord, store as sessions};

    fn config(name: &str) -> Config {
        Config {
            name: name.into(),
            profile: "private-fixture".into(),
            home_instance_id: "private-host".into(),
            project_ids: ["project".into()].into_iter().collect(),
        }
    }

    fn session(assistant: &str, id: &str) {
        let mut record = CutexSessionRecord::new(
            id.into(),
            Some(format!("thread-{id}")),
            "private".into(),
            ".".into(),
            Some("private-fixture".into()),
        )
        .unwrap();
        record.creation_action = Some(format!("human-agent:personal-assistant-{assistant}"));
        sessions::with_locked_session_rows(&sessions::cutex_sessions_path().unwrap(), |rows| {
            rows.insert_session(id, record);
            rows.commit()?;
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn owner_creation_rules_are_atomic_once_only_and_compatible_with_rollback() {
        const CASE:&str="personal_assistants::creation_rules::tests::owner_creation_rules_are_atomic_once_only_and_compatible_with_rollback";
        const CHILD: &str = "CUTEX_PA_CREATION_RULES_CHILD";
        if crate::config::env::var_os(CHILD).is_none() {
            let _lock = crate::config::paths::test_home_env_lock();
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", CASE, "--test-threads=1"])
                .env_remove(crate::config::env::current_name(CHILD).as_ref())
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                child.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
            assert!(String::from_utf8_lossy(&child.stdout).contains("1 passed"));
            return;
        }
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let pa = Store::open_default().unwrap();
        assert!(!pa.connection().unwrap().query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='pa_creation_approval_rules_pending')",[],|r|r.get::<_,bool>(0)).unwrap());
        let owner = HumanManagementPrincipal::authenticated();
        let approvals = ApprovalStore::open_default().unwrap();
        let old = pa
            .begin("owner", "old", config("Existing PA"), |_| Ok(()))
            .unwrap();
        assert_eq!(
            super::super::phase1::role(&old, "project"),
            super::super::phase1::Role::Coordinate
        );
        let replay = pa
            .begin_agent("owner", "old", config("Existing PA"), None, |_| {
                panic!("old receipt must not migrate")
            })
            .unwrap();
        assert_eq!(replay, old);
        apply(&pa, &old.id, "cutex.old-unbound", &owner).unwrap();
        assert!(approvals.rule_list_snapshot().unwrap().rules.is_empty());

        let created = pa
            .begin_agent("owner", "new", config("New PA"), None, |_| Ok(()))
            .unwrap();
        assert!(pa.connection().unwrap().query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='pa_creation_approval_rules_pending')",[],|r|r.get::<_,bool>(0)).unwrap());
        assert_eq!(
            super::super::phase1::role(&created, "project"),
            super::super::phase1::Role::Coordinate
        );
        assert!(!created.grants.full_owner);
        assert_eq!(
            created
                .runtime_policy
                .as_ref()
                .unwrap()
                .initial_permission_mode,
            super::super::runtime_policy::PermissionMode::Auto
        );
        let native = created.runtime_policy.as_ref().unwrap().launch(false);
        assert_eq!(native.network_access, Some(true));
        assert_eq!(native.sandbox.as_deref(), Some("workspace-write"));
        assert_eq!(
            plan(&pa.connection().unwrap(), &created.id).unwrap(),
            Some(defaults())
        );
        session(&created.id, "cutex.creation-new");
        let db = approvals.database().unwrap();
        db.write(|tx| {tx.sql().execute_batch("CREATE TRIGGER fail_pa_creation BEFORE INSERT ON approval_audit BEGIN SELECT RAISE(ABORT,'injected creation failure'); END;")?;Ok(())}).unwrap();
        assert!(apply(&pa, &created.id, "cutex.creation-new", &owner).is_err());
        assert!(pa.get(&created.id).unwrap().session_id.is_none());
        let failed = approvals.rule_list_snapshot().unwrap();
        assert_eq!(failed.revision, 0);
        assert!(failed.rules.is_empty());
        db.read(|tx| {
            assert_eq!(
                tx.sql().query_row(
                    "SELECT COUNT(*) FROM approval_pa_creation_receipts",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            Ok(())
        })
        .unwrap();
        db.write(|tx| {
            tx.sql().execute_batch("DROP TRIGGER fail_pa_creation;")?;
            Ok(())
        })
        .unwrap();
        apply(&pa, &created.id, "cutex.creation-new", &owner).unwrap();
        let snapshot = approvals.rule_list_snapshot().unwrap();
        assert_eq!(snapshot.rules.len(), 1);
        assert_eq!(snapshot.revision, 1);
        let rule = &snapshot.rules[0];
        let reply = approvals.subject_rule_view("cutex.creation-new").unwrap();
        assert_eq!(reply["revision"], snapshot.revision);
        assert_eq!(reply["rules"], json!([rule]));
        assert_eq!(
            approvals.subject_rule_view("cutex.uncovered").unwrap()["rules"],
            json!([])
        );
        assert_eq!(rule.subject.cutex_session_id, "cutex.creation-new");
        assert_eq!(
            rule.kinds,
            [
                ApprovalKind::BrowserOpen,
                ApprovalKind::AskDelivery,
                ApprovalKind::ManagedService,
                ApprovalKind::ServiceLifetime
            ]
            .into_iter()
            .collect()
        );
        assert_eq!(
            rule.high_risk_kinds_explicit,
            [ApprovalKind::ManagedService].into_iter().collect()
        );
        assert!(rule.project_id.is_none());
        assert!(rule.expiry.expires_at.is_none());
        assert_eq!(rule.expiry.mode, crate::approval_rules::ExpiryMode::Revoked);
        let state = approvals.export_state().unwrap();
        assert_eq!(state.approval_rule_audit.len(), 1);
        assert_eq!(
            state.approval_rule_audit[0].details["label"],
            "PA creation default"
        );
        apply(&pa, &created.id, "cutex.creation-new", &owner).unwrap();
        assert_eq!(approvals.export_state().unwrap(), state);

        // Even before PA bind, retries cannot restore a grant the owner removed.
        approvals
            .delete_rule(&rule.rule_id, snapshot.revision, chrono::Utc::now())
            .unwrap();
        apply(&pa, &created.id, "cutex.creation-new", &owner).unwrap();
        assert!(approvals.rule_list_snapshot().unwrap().rules.is_empty());
        // R1 export/import leaves the creation receipt intact. The old JSON
        // reader only sees existing kinds and the ordinary rule wire schema.
        approvals.prepare_rollback().unwrap();
        let old_json = std::fs::read(crate::approvals::store_path().unwrap()).unwrap();
        let _: crate::approvals::StoreFile = serde_json::from_slice(&old_json).unwrap();
        let reopened = ApprovalStore::at(crate::approvals::store_path().unwrap());
        assert!(reopened.rule_list_snapshot().unwrap().rules.is_empty());
        apply(&pa, &created.id, "cutex.creation-new", &owner).unwrap();
        assert!(approvals.rule_list_snapshot().unwrap().rules.is_empty());
        pa.bind(&created.id, "cutex.creation-new").unwrap();
        assert!(plan(&pa.connection().unwrap(), &created.id)
            .unwrap()
            .is_none());
        apply(&pa, &created.id, "cutex.creation-new", &owner).unwrap();
        assert!(approvals.rule_list_snapshot().unwrap().rules.is_empty());

        let seat = super::super::Seat {
            session_id: Some("cutex.director".into()),
            epoch: 1,
        };
        let mut draft = super::super::inbox::Draft {
            start_director: None,
            needs_owner: Some(false),
            project_id: "project".into(),
            outcome: "Check current progress".into(),
            constraints: String::new(),
            acceptance_criteria: None,
            evidence_to_return: None,
            source_ref: "owner-request".into(),
            due_at: None,
        };
        assert_eq!(
            pa.prepare("cutex.creation-new", "default-request", &draft, &seat)
                .unwrap()
                .state,
            super::super::RequestState::AwaitingOwner
        );
        draft.needs_owner = Some(true);
        assert_eq!(
            pa.prepare(
                "cutex.creation-new",
                "explicit-owner-request",
                &draft,
                &seat
            )
            .unwrap()
            .state,
            super::super::RequestState::AwaitingOwner
        );
        draft.project_id = "uncovered".into();
        draft.needs_owner = Some(false);
        assert_eq!(
            pa.prepare("cutex.creation-new", "outside-scope", &draft, &seat)
                .unwrap_err()
                .to_string(),
            "project_outside_scope"
        );
        let bound = pa.get(&created.id).unwrap();
        let mut roles = bound.scope_rules.as_ref().unwrap().rules.clone();
        roles.push(super::super::phase1::Rule {
            id: "owner-project-override".into(),
            scope: super::super::phase1::Scope::Project {
                r#ref: bound.config.project_ref("project"),
            },
            role: super::super::phase1::Role::ConfirmForYou,
            note: None,
        });
        pa.save_scope_rules(&created.id, "owner-role-override", 1, &roles)
            .unwrap();
        draft.project_id = "project".into();
        assert_eq!(
            pa.prepare("cutex.creation-new", "owner-opted-in-request", &draft, &seat)
                .unwrap()
                .state,
            super::super::RequestState::Queued
        );

        let overrides = [
            (ApprovalKind::ManagedService, false),
            (ApprovalKind::WorkflowRun, true),
        ]
        .into_iter()
        .collect();
        let next = pa
            .begin_agent_with_rules(
                "owner",
                "override",
                config("Custom PA"),
                None,
                Some(overrides),
                |_| Ok(()),
            )
            .unwrap();
        session(&next.id, "cutex.creation-custom");
        apply(&pa, &next.id, "cutex.creation-custom", &owner).unwrap();
        let snapshot = approvals.rule_list_snapshot().unwrap();
        let rule = snapshot
            .rules
            .iter()
            .find(|r| r.subject.cutex_session_id == "cutex.creation-custom")
            .unwrap();
        assert!(!rule.kinds.contains(&ApprovalKind::ManagedService));
        assert!(rule.kinds.contains(&ApprovalKind::WorkflowRun));
        assert_eq!(
            rule.high_risk_kinds_explicit,
            [ApprovalKind::WorkflowRun].into_iter().collect()
        );
        let all_off = defaults().into_keys().map(|kind| (kind, false)).collect();
        let none = pa
            .begin_agent_with_rules(
                "owner",
                "all-off",
                config("Ask PA"),
                None,
                Some(all_off),
                |_| Ok(()),
            )
            .unwrap();
        session(&none.id, "cutex.creation-ask");
        apply(&pa, &none.id, "cutex.creation-ask", &owner).unwrap();
        assert_eq!(
            approvals.rule_list_snapshot().unwrap().rules,
            snapshot.rules
        );
        let illegal = [(ApprovalKind::PersonalAssistantSelfExpansion, true)]
            .into_iter()
            .collect();
        assert!(pa
            .begin_agent_with_rules(
                "owner",
                "illegal",
                config("Bad PA"),
                None,
                Some(illegal),
                |_| Ok(())
            )
            .is_err());
        assert_eq!(pa.list("", 100).unwrap().len(), 4);
        // A startup sweep cannot race active provisioning. It compensates an
        // untouched interrupted creation, allowing its explicit retry, while
        // keeping an owner's deletion/disable permanent across that retry.
        pa.bind(&next.id, "cutex.creation-custom").unwrap();
        let interrupted = pa
            .begin_agent(
                "owner",
                "interrupted",
                config("Interrupted PA"),
                None,
                |_| Ok(()),
            )
            .unwrap();
        session(&interrupted.id, "cutex.creation-interrupted");
        apply(&pa, &interrupted.id, "cutex.creation-interrupted", &owner).unwrap();
        let lock = pa.provisioning_lock(&interrupted.id).unwrap();
        cleanup_unbound(&pa).unwrap();
        assert_eq!(
            approvals
                .subject_rule_view("cutex.creation-interrupted")
                .unwrap()["rules"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        drop(lock);
        cleanup_unbound(&pa).unwrap();
        assert_eq!(
            pa.connection()
                .unwrap()
                .query_row(
                    "SELECT count(*) FROM pa_creation_approval_rules WHERE sweep_pending=1",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
        assert_eq!(
            approvals
                .subject_rule_view("cutex.creation-interrupted")
                .unwrap()["rules"],
            json!([])
        );
        apply(&pa, &interrupted.id, "cutex.creation-interrupted", &owner).unwrap();
        let restored = approvals.rule_list_snapshot().unwrap();
        let rule = restored
            .rules
            .iter()
            .find(|r| r.subject.cutex_session_id == "cutex.creation-interrupted")
            .unwrap();
        approvals
            .delete_rule(&rule.rule_id, restored.revision, chrono::Utc::now())
            .unwrap();
        cleanup_unbound(&pa).unwrap();
        apply(&pa, &interrupted.id, "cutex.creation-interrupted", &owner).unwrap();
        assert_eq!(
            approvals
                .subject_rule_view("cutex.creation-interrupted")
                .unwrap()["rules"],
            json!([])
        );
        let touched = pa
            .begin_agent("owner", "touched", config("Owner paused PA"), None, |_| {
                Ok(())
            })
            .unwrap();
        session(&touched.id, "cutex.creation-touched");
        apply(&pa, &touched.id, "cutex.creation-touched", &owner).unwrap();
        let current = approvals.rule_list_snapshot().unwrap();
        let rule = current
            .rules
            .iter()
            .find(|r| r.subject.cutex_session_id == "cutex.creation-touched")
            .unwrap();
        let mut paused = rule.draft();
        paused.enabled = false;
        approvals
            .replace_rule(
                &rule.rule_id,
                current.revision,
                paused,
                None,
                chrono::Utc::now(),
            )
            .unwrap();
        cleanup_unbound(&pa).unwrap();
        apply(&pa, &touched.id, "cutex.creation-touched", &owner).unwrap();
        assert_eq!(
            approvals
                .subject_rule_view("cutex.creation-touched")
                .unwrap()["rules"][0]["enabled"],
            false
        );

        let capacity = pa
            .begin_agent("owner", "capacity", config("Capacity PA"), None, |_| Ok(()))
            .unwrap();
        session(&capacity.id, "cutex.creation-capacity");
        let seed = approvals.rule_list_snapshot().unwrap().rules[0].clone();
        approvals
            .with_store(|state| {
                let needed = 500 - state.approval_rules.len();
                for index in 0..needed {
                    let mut rule = seed.clone();
                    rule.rule_id = format!("aar-capacity-{index}");
                    rule.subject.cutex_session_id = "cutex.other".into();
                    state.approval_rules.push(rule);
                }
            })
            .unwrap();
        let error = apply(&pa, &capacity.id, "cutex.creation-capacity", &owner).unwrap_err();
        assert_eq!(
            super::super::error_status(&error),
            (409, "approval_rules_full")
        );
        assert!(pa.get(&capacity.id).unwrap().session_id.is_none());
        assert_eq!(
            approvals
                .subject_rule_view("cutex.creation-capacity")
                .unwrap()["rules"],
            json!([])
        );
    }
}
