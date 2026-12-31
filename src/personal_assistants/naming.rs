//! Names and a durable two-store rename intent for a bound Personal Assistant.

use std::path::Path;

use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::{fault, require, Assistant};
use crate::agent_names::{normalized_name, validate_new_name, NameError, NameScope, RenameRequest};
use crate::session::model::CutexSessionRecord;

const PROJECT_NAME_LIMIT: usize = 80;
const JOURNAL: &str = "CREATE TABLE IF NOT EXISTS pa_pending_renames (
    assistant_id TEXT PRIMARY KEY,
    body TEXT NOT NULL
);";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Names {
    pub session_name: String,
    pub project_display_name: String,
}

fn display_name(name: &str) -> Result<&str> {
    if name.chars().count() > PROJECT_NAME_LIMIT || name.chars().any(char::is_control) {
        return Err(NameError::new(
            "agent_name_invalid",
            "Personal Assistant names must be at most 80 characters and contain no control characters.",
        ).into());
    }
    let name = name.trim();
    validate_new_name(name).map_err(|reason| NameError::new("agent_name_invalid", reason))?;
    Ok(name)
}

/// Use one validated name for the PA, session, and coordination project.
/// The creator/rename transaction must still recheck availability on commit.
pub fn derive_names(name: &str, check_session: impl FnOnce(&str) -> Result<()>) -> Result<Names> {
    let display = display_name(name)?;
    check_session(display)?;
    Ok(Names {
        session_name: display.into(),
        project_display_name: display.into(),
    })
}

pub(super) fn check_new_name_profile_collision(candidate: &str) -> Result<()> {
    crate::agent_names::check_profile_collision_with_limit(
        candidate, PROJECT_NAME_LIMIT, crate::session::store::formal_names,
    )
}

fn name_collision<'a>(
    name: &str,
    holders: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> anyhow::Error {
    let mut holders = holders.into_iter().collect::<Vec<_>>();
    holders.sort_unstable();
    holders.dedup();
    let mut failure = NameError::new(
        "assistant_name_collision",
        format!("The name ‘{name}’ is already held by another agent."),
    );
    failure.details = json!({
        "name": name,
        "holders": holders.iter().map(|(id, name)| json!({"cutexSessionId":id, "name":name})).collect::<Vec<_>>(),
        "holderSessionIds": holders.iter().map(|(id, _)| id).collect::<Vec<_>>(),
    });
    failure.into()
}

/// Match the formal-name ledger: host-wide active names and historical claims
/// in the target scope. The snapshot may also include archived claim holders.
pub fn check_session_name_available<'a>(
    sessions_path: &Path,
    scope: &NameScope,
    own_session: Option<&str>,
    sessions: impl IntoIterator<Item = &'a CutexSessionRecord>,
    candidate: &str,
) -> Result<()> {
    let sessions = sessions.into_iter().collect::<Vec<_>>();
    let normalized = normalized_name(candidate);
    let owns_name = sessions.iter().any(|record| {
        own_session == Some(record.cutex_session_id.as_str())
            && record.formal_agent_name.as_deref().is_some_and(|name| normalized_name(name) == normalized)
    });
    if !owns_name {
        check_new_name_profile_collision(candidate)?;
    }
    let active = sessions
        .iter()
        .filter_map(|record| {
            let name = record.formal_agent_name.as_deref()?;
            (record.is_active()
                && own_session != Some(record.cutex_session_id.as_str())
                && normalized_name(name) == normalized)
                .then_some((record.cutex_session_id.as_str(), name))
        })
        .collect::<Vec<_>>();
    if !active.is_empty() {
        return Err(name_collision(candidate, active));
    }
    match crate::session::store::assert_formal_name_available_at(
        sessions_path,
        scope,
        candidate,
        own_session,
    ) {
        Ok(()) => Ok(()),
        Err(error) => Err(collision_from_ledger(error, candidate, sessions)),
    }
}

/// Normalize a definitive late ledger collision for the PA route. Keep
/// other delivery, persistence and revision errors unchanged.
pub fn collision_from_ledger<'a>(
    error: anyhow::Error,
    candidate: &str,
    sessions: impl IntoIterator<Item = &'a CutexSessionRecord>,
) -> anyhow::Error {
    let Some(collision) = error
        .downcast_ref::<NameError>()
        .filter(|error| matches!(error.code, "agent_name_reserved" | "agent_name_conflict"))
    else {
        return error;
    };
    let Some(ids) = collision.details["holderSessionIds"].as_array() else {
        return error;
    };
    let sessions = sessions.into_iter().collect::<Vec<_>>();
    let holders = ids.iter().filter_map(serde_json::Value::as_str).map(|id| {
        let name = sessions
            .iter()
            .find(|record| record.cutex_session_id == id)
            .and_then(|record| record.formal_agent_name.as_deref())
            .unwrap_or(candidate);
        (id, name)
    });
    name_collision(candidate, holders)
}

/// Guard the generic owner rename route. The PA recovery worker calls the
/// normal ledger provider directly, with the authenticated owner principal.
pub fn require_external_rename_allowed(
    session_id: &str,
    record: Option<&CutexSessionRecord>,
) -> Result<()> {
    if super::host::assistant_session(session_id, record) {
        return Err(NameError::new(
            "personal_assistant_name_managed",
            "Rename this Personal Assistant from Personal Assistant settings.",
        )
        .into());
    }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RenameIntent {
    pub assistant_id: String,
    pub session_id: String,
    pub project_id: String,
    display_name: String,
    action: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    legacy_migration: bool,
    before: Names,
    after: Names,
}

pub struct RenameStep<'a> {
    pub id: &'a str,
    pub previous: &'a str,
    pub desired: &'a str,
    action: &'a str,
    kind: &'static str,
}

impl RenameStep<'_> {
    /// Replay after a committed step is a no-op. An intervening name change
    /// must be reconciled before applying the pending intent.
    pub fn should_write(&self, current: &str) -> Result<bool> {
        if current == self.desired {
            return Ok(false);
        }
        require(current == self.previous, "assistant_names_changed")?;
        Ok(true)
    }

    /// Read the current row under the normal rename fence, then use its
    /// durable revision. The same revision yields the same ledger request.
    pub fn session_request(&self, revision: u64) -> RenameRequest {
        let bytes = serde_json::to_vec(&(self.kind, self.id, self.action, revision, self.desired))
            .expect("rename request identity is JSON");
        RenameRequest {
            request_id: format!("pa-name-{}", crate::asks::sha256_hex(&bytes)),
            expected_revision: revision,
            name: self.desired.into(),
        }
    }
}

impl RenameIntent {
    pub(crate) fn action(&self)->&str {&self.action}
    /// Plan from the original PA row before changing config.name. Persist the
    /// intent and the PA settings in the same transaction.
    pub fn plan(
        row: &Assistant,
        new_display_name: &str,
        action: &str,
        before: Names,
        after: Names,
    ) -> Result<Option<Self>> {
        let display = display_name(new_display_name)?.to_owned();
        require(!action.trim().is_empty(), "invalid_action_id")?;
        let session_id = row
            .session_id
            .clone()
            .ok_or_else(|| fault("creation_binding_incomplete"))?;
        require(
            after.session_name == display && after.project_display_name == display,
            "invalid_name",
        )?;
        Ok(
            (before != after || row.config.name.trim() != display).then(|| Self {
                assistant_id: row.id.clone(),
                session_id,
                project_id: row.coordination_project_id.clone(),
                display_name: display,
                action: action.into(),
                legacy_migration: false,
                before,
                after,
            }),
        )
    }

    /// Only the exact legacy id-as-name binding is eligible. A committed
    /// pending intent must be drained before evaluating this predicate again.
    pub fn legacy_needs_rename(row: &Assistant, record: &CutexSessionRecord) -> bool {
        row.session_id.as_deref() == Some(record.cutex_session_id.as_str())
            && record.is_active()
            && record.retired_at.is_none()
            && record.formal_agent_name.as_deref() == Some(row.id.as_str())
            && record.display_name_override.is_none()
    }

    pub fn plan_legacy(
        row: &Assistant,
        record: &CutexSessionRecord,
        current_project_name: &str,
        after: Names,
    ) -> Result<Option<Self>> {
        if !Self::legacy_needs_rename(row, record) {
            return Ok(None);
        }
        let before = Names {
            session_name: row.id.clone(),
            project_display_name: current_project_name.into(),
        };
        let plan = Self::plan(row, &row.config.name, "legacy-id-as-name", before, after)?;
        Ok(plan.map(|mut intent| {
            intent.legacy_migration = true;
            intent
        }))
    }

    pub(super) fn is_legacy_migration(&self) -> bool {
        self.legacy_migration
    }

    /// Called with the PA provisioning lock, without holding the SQLite
    /// transaction or roster mutation lock. Each adapter reads its current
    /// name, calls should_write and applies the change with the native CAS.
    pub fn apply(
        &self,
        row: &Assistant,
        session: impl FnOnce(RenameStep<'_>) -> Result<()>,
        project: impl FnOnce(RenameStep<'_>) -> Result<()>,
    ) -> Result<()> {
        require(
            row.id == self.assistant_id
                && row.session_id.as_deref() == Some(self.session_id.as_str())
                && row.coordination_project_id == self.project_id
                && row.config.name.trim() == self.display_name,
            "assistant_rename_stale",
        )?;
        session(RenameStep {
            id: &self.session_id,
            previous: &self.before.session_name,
            desired: &self.after.session_name,
            action: &self.action,
            kind: "session",
        })?;
        project(RenameStep {
            id: &self.project_id,
            previous: &self.before.project_display_name,
            desired: &self.after.project_display_name,
            action: &self.action,
            kind: "project",
        })
    }
}

/// Additive to the existing PA database. Its user_version stays unchanged.
pub fn pending(db: &Connection, assistant_id: &str) -> Result<Option<RenameIntent>> {
    let exists: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pa_pending_renames')",
        [], |row| row.get(0),
    )?;
    if !exists {
        return Ok(None);
    }
    let body: Option<String> = db
        .query_row(
            "SELECT body FROM pa_pending_renames WHERE assistant_id=?1",
            [assistant_id],
            |row| row.get(0),
        )
        .optional()?;
    body.map(|body| serde_json::from_str(&body).map_err(Into::into))
        .transpose()
}

pub fn save_pending(tx: &Transaction<'_>, intent: &RenameIntent) -> Result<()> {
    tx.execute_batch(JOURNAL)?;
    let changed = tx.execute(
        "INSERT OR IGNORE INTO pa_pending_renames(assistant_id,body) VALUES(?1,?2)",
        params![intent.assistant_id, serde_json::to_string(intent)?],
    )?;
    require(
        changed == 1 || pending(tx, &intent.assistant_id)?.as_ref() == Some(intent),
        "assistant_rename_pending",
    )
}

/// Remove only the exact intent the caller completed under the PA lock.
pub fn finish_pending(db: &Connection, intent: &RenameIntent) -> Result<bool> {
    Ok(db.execute(
        "DELETE FROM pa_pending_renames WHERE assistant_id=?1 AND body=?2",
        params![intent.assistant_id, serde_json::to_string(intent)?],
    )? == 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::personal_assistants::{Config, Store};

    fn names(session_name: &str, project_display_name: &str) -> Names {
        Names {
            session_name: session_name.into(),
            project_display_name: project_display_name.into(),
        }
    }

    fn available(_: &str) -> Result<()> {
        Ok(())
    }

    fn bound_assistant() -> (std::path::PathBuf, Store, Assistant, CutexSessionRecord) {
        let dir = std::env::temp_dir().join(format!("pa-naming-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::open(&dir).unwrap();
        let row = store
            .begin(
                "owner",
                "create",
                Config {
                    name: "小爱".into(),
                    profile: "test-profile".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let session = format!("cutex.{}", uuid::Uuid::new_v4());
        let row = store.bind(&row.id, &session).unwrap();
        let mut record = CutexSessionRecord::new(
            session,
            Some(uuid::Uuid::new_v4().to_string()),
            "fixture".into(),
            dir.to_string_lossy().into(),
            None,
        )
        .unwrap();
        record.formal_agent_name = Some(row.id.clone());
        (dir, store, row, record)
    }

    fn apply_name(step: RenameStep<'_>, current: &mut String) -> Result<()> {
        if step.should_write(current)? {
            *current = step.desired.into();
        }
        Ok(())
    }

    #[test]
    fn chinese_and_emoji_use_the_display_name() {
        for (input, expected) in [(" 小爱 ", "小爱"), ("🧑‍💻", "🧑‍💻"), ("夜班 🌙", "夜班 🌙")]
        {
            assert_eq!(
                derive_names(input, available).unwrap(),
                names(expected, expected)
            );
        }
    }

    #[test]
    fn reserved_or_invalid_names_are_refused_before_occupancy_checks() {
        for input in [
            "Director",
            "cutex.example",
            "小爱@EVA",
            "2951a707-e862-4df7-b25c-b9c765652dd2",
            "",
            "  ",
            "小爱\n新名",
        ] {
            let error = derive_names(input, |_| {
                panic!("invalid names should never reach the ledger")
            })
            .unwrap_err();
            assert_eq!(
                error.downcast_ref::<NameError>().unwrap().code,
                "agent_name_invalid"
            );
        }
        let long = "爱".repeat(79) + "🌙";
        assert_eq!(derive_names(&long, available).unwrap(), names(&long, &long));
    }

    #[test]
    fn active_names_across_projects_are_refused_with_holder_and_no_suffix() {
        let (dir, _, row, mut other_session) = bound_assistant();
        other_session.formal_agent_name = Some("Helper".into());
        let path = dir.join("cutex-sessions.json");
        let own = NameScope::for_project(Some(&row.coordination_project_id));
        let error = derive_names("helper", |candidate| {
            check_session_name_available(&path, &own, None, [&other_session], candidate)
        })
        .unwrap_err();
        let error = error.downcast_ref::<NameError>().unwrap();
        assert_eq!(error.code, "assistant_name_collision");
        assert_eq!(error.details["name"], "helper");
        assert_eq!(
            error.details["holders"][0],
            json!({"name":"Helper","cutexSessionId":other_session.cutex_session_id})
        );
        assert_eq!(
            derive_names("helper", |candidate| check_session_name_available(
                &path,
                &own,
                Some(&other_session.cutex_session_id),
                [&other_session],
                candidate
            ))
            .unwrap(),
            names("helper", "helper")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn late_ledger_collision_keeps_holder_details_and_other_errors_keep_their_code() {
        let (dir, _, _, mut record) = bound_assistant();
        record.formal_agent_name = Some("自己的新名".into());
        let mut error = NameError::new("agent_name_reserved", "old label still held");
        error.details = json!({"holderSessionIds":[record.cutex_session_id]});
        let failure = collision_from_ledger(error.into(), "旧名", [&record]);
        let failure = failure.downcast_ref::<NameError>().unwrap();
        assert_eq!(failure.code, "assistant_name_collision");
        assert_eq!(
            failure.details["holders"][0],
            json!({"name":"自己的新名","cutexSessionId":record.cutex_session_id})
        );
        let not_a_collision = collision_from_ledger(
            NameError::new("stale_session_revision", "changed").into(),
            "旧名",
            [&record],
        );
        assert_eq!(
            not_a_collision.downcast_ref::<NameError>().unwrap().code,
            "stale_session_revision"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn committed_intent_survives_partial_rename_and_preserves_r300_schema_version() {
        let (dir, store, old, record) = bound_assistant();
        let mut wanted = old.clone();
        wanted.config.name = "小青 🐦".into();
        wanted.revision += 1;
        let intent = RenameIntent::plan(
            &old,
            &wanted.config.name,
            "rename-1",
            names(&old.id, "小爱"),
            names("小青 🐦", "小青 🐦"),
        )
        .unwrap()
        .unwrap();
        let mut db = store.connection().unwrap();
        let version: i64 = db
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert!(pending(&db, &old.id).unwrap().is_none());
        {
            let tx = db.transaction().unwrap();
            save_pending(&tx, &intent).unwrap();
            Store::save(&tx, &wanted).unwrap();
        }
        assert!(pending(&db, &old.id).unwrap().is_none());
        assert_eq!(store.get(&old.id).unwrap(), old);
        let tx = db.transaction().unwrap();
        save_pending(&tx, &intent).unwrap();
        save_pending(&tx, &intent).unwrap();
        Store::save(&tx, &wanted).unwrap();
        tx.commit().unwrap();
        assert_eq!(
            db.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                .unwrap(),
            version
        );
        drop(db);
        drop(store);

        let store = Store::open(&dir).unwrap();
        let row = store.get(&old.id).unwrap();
        let db = store.connection().unwrap();
        assert_eq!(pending(&db, &old.id).unwrap(), Some(intent.clone()));
        let mut session = record.formal_agent_name.clone().unwrap();
        let mut project = old.config.name.clone();
        assert!(intent
            .apply(
                &row,
                |step| {
                    let req = step.session_request(4);
                    req.validate().unwrap();
                    assert_eq!(step.session_request(4).request_id, req.request_id);
                    apply_name(step, &mut session)
                },
                |_| Err(anyhow::anyhow!("project writer unavailable"))
            )
            .is_err());
        assert_eq!(session, wanted.config.name);
        assert_eq!(project, old.config.name);
        assert_eq!(pending(&db, &old.id).unwrap(), Some(intent.clone()));
        intent
            .apply(
                &row,
                |step| {
                    assert!(!step.should_write(&session)?);
                    assert!(step.should_write("intervening owner name").is_err());
                    Ok(())
                },
                |step| apply_name(step, &mut project),
            )
            .unwrap();
        assert_eq!(project, wanted.config.name);
        assert_eq!(row.session_id, old.session_id);
        assert_eq!(row.coordination_project_id, old.coordination_project_id);
        assert!(finish_pending(&db, &intent).unwrap());
        assert!(pending(&db, &old.id).unwrap().is_none());
        drop(db);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn legacy_migration_converges_and_respects_owner_alias() {
        let (dir, store, row, mut record) = bound_assistant();
        assert!(RenameIntent::legacy_needs_rename(&row, &record));
        record.display_name_override = Some("主人自己的称呼".into());
        assert!(!RenameIntent::legacy_needs_rename(&row, &record));
        assert!(
            RenameIntent::plan_legacy(&row, &record, "小爱", names("小爱", "小爱"))
                .unwrap()
                .is_none()
        );
        record.display_name_override = None;
        let mut project = String::from("旧项目名");
        let intent = RenameIntent::plan_legacy(&row, &record, &project, names("小爱", "小爱"))
            .unwrap()
            .unwrap();
        let original = record.clone();
        intent
            .apply(
                &row,
                |step| {
                    assert_eq!(step.id, record.cutex_session_id);
                    apply_name(step, record.formal_agent_name.as_mut().unwrap())
                },
                |step| apply_name(step, &mut project),
            )
            .unwrap();
        assert_eq!(project, "小爱");
        assert!(
            RenameIntent::plan_legacy(&row, &record, &project, names("小爱", "小爱"))
                .unwrap()
                .is_none()
        );
        assert_eq!(record.cutex_session_id, original.cutex_session_id);
        assert_eq!(record.codex_session_id, original.codex_session_id);
        assert_eq!(record.cwd, original.cwd);
        assert_eq!(store.get(&row.id).unwrap(), row);
        let _ = std::fs::remove_dir_all(dir);
    }
}
