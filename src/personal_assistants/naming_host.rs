//! Owner configuration and startup recovery for Personal Assistant names.

use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::naming::{self, Names, RenameIntent};
use super::{fault, host, Assistant, Fault, Store};
use crate::agent_management::{
    current_project_id, effective_authority_epoch, effective_presentation, project_entry,
    AgentManagementProvider, EffectiveProjectPresentation, ProjectId, ProjectLifecycle,
    ProjectPresentationInput,
};
use crate::agent_names::{NameError, NameScope};
use crate::management::control_plane::{
    HumanManagementPresentationSchema, HumanManagementPresentationUpdateRequest,
    HumanManagementPrincipal,
};
use crate::management::server::ManagementRequestContext;
use crate::role_revision::CutexSessionId;
use crate::session::{model::CutexSessionRecord, store as sessions};

const SYNC_SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_name_sync (
    assistant_id TEXT PRIMARY KEY,
    body TEXT NOT NULL
);";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NameSyncState {
    Pending,
    Conflict,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NameSync {
    pub state: NameSyncState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

impl NameSync {
    fn pending() -> Self {
        Self {
            state: NameSyncState::Pending,
            code: None,
            message: None,
            details: None,
        }
    }

    fn conflict(error: &NameError) -> Self {
        Self {
            state: NameSyncState::Conflict,
            code: Some(error.code.into()),
            message: Some(error.message.clone()),
            details: (!error.details.is_null()).then(|| error.details.clone()),
        }
    }
}

fn sync_table_exists(db: &Connection) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='pa_name_sync')",
        [],
        |row| row.get(0),
    )?)
}

fn read_sync(db: &Connection, id: &str) -> Result<Option<NameSync>> {
    if !sync_table_exists(db)? {
        return Ok(None);
    }
    let body: Option<String> = db
        .query_row(
            "SELECT body FROM pa_name_sync WHERE assistant_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()?;
    body.map(|body| serde_json::from_str(&body).map_err(Into::into))
        .transpose()
}

fn write_sync(tx: &Transaction<'_>, id: &str, sync: Option<&NameSync>) -> Result<bool> {
    let changed = if let Some(sync) = sync {
        tx.execute_batch(SYNC_SCHEMA)?;
        tx.execute(
            "INSERT INTO pa_name_sync(assistant_id,body) VALUES (?1,?2)
             ON CONFLICT(assistant_id) DO UPDATE SET body=excluded.body
             WHERE pa_name_sync.body<>excluded.body",
            params![id, serde_json::to_string(sync)?],
        )?
    } else if sync_table_exists(tx)? {
        tx.execute("DELETE FROM pa_name_sync WHERE assistant_id=?1", [id])?
    } else {
        0
    };
    Ok(changed != 0)
}

pub(super) fn publish_sync(store: &Store, id: &str) {
    if store.publish_events() {
        crate::management::v2::documents::publish_host_event(
            super::CHANGED_EVENT,
            json!({"assistantId": id, "areas": ["assistant", "nameSync"]}),
        );
    }
}

pub(super) fn finish_self_name_conflict(
    tx: &Transaction<'_>,
    intent: &RenameIntent,
    error: &NameError,
) -> Result<()> {
    super::require(naming::finish_pending(tx, intent)?, "assistant_rename_stale")?;
    write_sync(tx, &intent.assistant_id, Some(&NameSync::conflict(error)))?;
    Ok(())
}

/// A PA view can project a reason after an interrupted request or restart.
pub fn status(store: &Store, id: &str) -> Result<Option<NameSync>> {
    let mut db = store.connection()?;
    let read = db.transaction()?;
    if let Some(sync) = read_sync(&read, id)? {
        return Ok(Some(sync));
    }
    Ok(naming::pending(&read, id)?.map(|_| NameSync::pending()))
}

fn binding_conflict() -> NameError {
    NameError::new(
        "binding_conflict",
        "The Personal Assistant session is no longer bound to its coordination project.",
    )
}

pub(super) fn project(
    project_id: &ProjectId,
    session_id: &str,
) -> Result<(EffectiveProjectPresentation, u64)> {
    let session_id = CutexSessionId::new(session_id.to_owned()).map_err(|_| binding_conflict())?;
    host::with_directory(|roster| {
        let agent = roster
            .agents
            .get(&session_id)
            .ok_or_else(binding_conflict)?;
        if agent.retired_at.is_some()
            || current_project_id(roster, agent).as_ref() != Some(project_id)
        {
            return Err(binding_conflict().into());
        }
        let (authority, state) = project_entry(roster, project_id).ok_or_else(binding_conflict)?;
        if state.lifecycle != ProjectLifecycle::Active {
            return Err(binding_conflict().into());
        }
        Ok((
            effective_presentation(project_id, roster.project_presentations.get(project_id)),
            effective_authority_epoch(roster, project_id, authority),
        ))
    })
}

fn owns_session(row: &Assistant, record: &CutexSessionRecord) -> bool {
    row.session_id.as_deref() == Some(record.cutex_session_id.as_str())
        && record.is_active()
        && record.retired_at.is_none()
        && record.creation_action.as_deref()
            == Some(format!("human-agent:personal-assistant-{}", row.id).as_str())
}

pub(super) fn derive(name: &str, project: &str, own: Option<&str>) -> Result<Names> {
    naming::derive_names(name, |candidate| {
        let path = sessions::cutex_sessions_path()?;
        let active = sessions::session_catalog(false)?;
        let retired = sessions::session_catalog(true)?;
        naming::check_session_name_available(
            &path,
            &NameScope::for_project(Some(project)),
            own,
            active.sessions.values().chain(retired.sessions.values()),
            candidate,
        )
    })
}

/// Only call before a new session side effect, under the provisioning lock.
/// Provisioning retries with a bound creation action use that existing session.
pub fn preflight_create_locked(row: &Assistant) -> Result<Names> {
    derive(&row.config.name, &row.coordination_project_id, None)
}

/// The caller holds the provisioning lock through preparation, the revision
/// checked PA settings transaction, and reconciliation.
pub fn prepare_locked(
    store: &Store,
    id: &str,
    new_name: &str,
    action: &str,
) -> Result<Option<RenameIntent>> {
    let row = store.get(id)?;
    let db = store.connection()?;
    super::lifecycle::ensure_configurable(&db, id)?;
    if row.config.name.trim() == new_name.trim() {
        return Ok(None);
    }
    if naming::pending(&db, id)?.is_some() && !confirmed_collision(&db, id)? {
        return Err(fault("assistant_rename_pending"));
    }
    let session_id = row.session_id.as_deref().ok_or_else(binding_conflict)?;
    let record = sessions::shared_session_row(session_id)?.ok_or_else(binding_conflict)?;
    if !owns_session(&row, &record) {
        return Err(binding_conflict().into());
    }
    let project_id = ProjectId::new(row.coordination_project_id.clone())?;
    let (presentation, _) = project(&project_id, session_id)?;
    let before = Names {
        session_name: record
            .formal_agent_name
            .clone()
            .ok_or_else(binding_conflict)?,
        project_display_name: presentation.display_name,
    };
    let after = derive(new_name, project_id.as_str(), Some(session_id))?;
    RenameIntent::plan(&row, new_name, action, before, after)
}

fn confirmed_collision(db: &Connection, id: &str) -> Result<bool> {
    Ok(read_sync(db, id)?.is_some_and(|sync| {
        sync.state == NameSyncState::Conflict
            && sync.code.as_deref() == Some("assistant_name_collision")
    }))
}

/// Save with the PA settings in the same transaction. Only a definitive
/// pre-session-write collision permits a newly requested name to supersede
/// an unfinished intent.
pub fn save_prepared(tx: &Transaction<'_>, intent: &RenameIntent) -> Result<()> {
    let id = &intent.assistant_id;
    if let Some(previous) = naming::pending(tx, id)? {
        if previous == *intent {
            return Ok(());
        }
        if confirmed_collision(tx, id)? {
            super::require(
                naming::finish_pending(tx, &previous)?,
                "assistant_rename_stale",
            )?;
        }
    }
    naming::save_pending(tx, intent)?;
    write_sync(tx, id, None)?;
    Ok(())
}

fn rename_session(
    principal: &HumanManagementPrincipal,
    step: naming::RenameStep<'_>,
    record: &CutexSessionRecord,
    project_id: &ProjectId,
) -> Result<()> {
    let current = record
        .formal_agent_name
        .as_deref()
        .ok_or_else(binding_conflict)?;
    if !step.should_write(current)? {
        return Ok(());
    }
    let provider = AgentManagementProvider::open_default()?;
    let request = step.session_request(record.durable_revision());
    if let Err(error) = provider
        .rename_formal_name_for_management_in_project(principal, step.id, &request, project_id)
    {
        if error.downcast_ref::<NameError>().is_some_and(|error| {
            matches!(error.code, "agent_name_reserved" | "agent_name_conflict")
        }) {
            let active = sessions::session_catalog(false).unwrap_or_default();
            let retired = sessions::session_catalog(true).unwrap_or_default();
            return Err(naming::collision_from_ledger(
                error,
                step.desired,
                active.sessions.values().chain(retired.sessions.values()),
            ));
        }
        return Err(error);
    }
    Ok(())
}

fn settle(
    store: &Store,
    intent: &RenameIntent,
    finish: bool,
    sync: Option<&NameSync>,
) -> Result<()> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let previous = read_sync(&tx, &intent.assistant_id)?.unwrap_or_else(NameSync::pending);
    if finish {
        super::require(
            naming::finish_pending(&tx, intent)?,
            "assistant_rename_stale",
        )?;
    }
    write_sync(&tx, &intent.assistant_id, sync)?;
    tx.commit()?;
    let current = sync.cloned().or_else(|| (!finish).then(NameSync::pending));
    if Some(previous) != current {
        publish_sync(store, &intent.assistant_id);
    }
    Ok(())
}

fn apply(
    row: &Assistant,
    intent: &RenameIntent,
    principal: &HumanManagementPrincipal,
    context: &ManagementRequestContext,
) -> Result<()> {
    let project_id = ProjectId::new(intent.project_id.clone())?;
    intent.apply(
        row,
        |step| {
            project(&project_id, step.id)?;
            let record = sessions::shared_session_row(step.id)?.ok_or_else(binding_conflict)?;
            if !owns_session(row, &record) {
                return Err(binding_conflict().into());
            }
            if intent.is_legacy_migration()
                && record.formal_agent_name.as_deref() != Some(step.desired)
                && !RenameIntent::legacy_needs_rename(row, &record)
            {
                return Err(fault("legacy_name_migration_obsolete"));
            }
            rename_session(principal, step, &record, &project_id)
        },
        |step| {
            let (presentation, epoch) = project(&project_id, &intent.session_id)?;
            if step.should_write(&presentation.display_name)? {
                (context.update_management_project_presentation)(
                    principal,
                    &HumanManagementPresentationUpdateRequest {
                        schema: HumanManagementPresentationSchema::V1,
                        project_id: project_id.clone(),
                        expected_authority_epoch: Some(epoch),
                        expected_presentation_revision: Some(presentation.revision),
                        presentation: ProjectPresentationInput {
                            display_name: step.desired.into(),
                            badge_label: presentation.badge_label,
                            color: presentation.color,
                            icon: None,
                        },
                    },
                )?;
            }
            Ok(())
        },
    )
}

/// Replay a committed settings or migration intent under the provisioning lock.
pub fn reconcile_locked(
    store: &Store,
    id: &str,
    principal: &HumanManagementPrincipal,
    context: &ManagementRequestContext,
) -> Result<()> {
    let db = store.connection()?;
    let Some(intent) = naming::pending(&db, id)? else {
        return Ok(());
    };
    super::require(!super::self_actions::owns_core_action(store,id,intent.action())?, "self_action_owner_settlement_required")?;
    super::self_settlement::ensure_owner_name_step_in(&db,id,intent.action())?;
    super::lifecycle::ensure_configurable(&db, id)?;
    drop(db);
    let row = store.get(id)?;
    let Err(error) = apply(&row, &intent, principal, context) else {
        return settle(store, &intent, true, None);
    };
    if error
        .downcast_ref::<Fault>()
        .is_some_and(|e| e.0 == "legacy_name_migration_obsolete")
    {
        return settle(store, &intent, true, None);
    }
    if let Some(reason) = error
        .downcast_ref::<NameError>()
        .filter(|reason| matches!(reason.code, "assistant_name_collision" | "binding_conflict" | "name_is_profile"))
    {
        let upgrade_collision =
            intent.is_legacy_migration() && matches!(reason.code, "assistant_name_collision" | "name_is_profile");
        settle(
            store,
            &intent,
            upgrade_collision || reason.code == "name_is_profile",
            Some(&NameSync::conflict(reason)),
        )?;
        if upgrade_collision {
            return Ok(());
        }
    }
    Err(error)
}

fn set_migration_status(store: &Store, id: &str, sync: Option<&NameSync>) -> Result<()> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let changed = write_sync(&tx, id, sync)?;
    tx.commit()?;
    if changed {
        publish_sync(store, id);
    }
    Ok(())
}

fn migrate_locked(
    store: &Store,
    id: &str,
    principal: &HumanManagementPrincipal,
    context: &ManagementRequestContext,
) -> Result<()> {
    let row = store.get(id)?;
    let Some(session_id) = row.session_id.as_deref() else {
        return Ok(());
    };
    let Some(record) = sessions::shared_session_row(session_id)? else {
        return Ok(());
    };
    if !RenameIntent::legacy_needs_rename(&row, &record) {
        let has_status = read_sync(&store.connection()?, id)?.is_some();
        if has_status {
            set_migration_status(store, id, None)?;
        }
        return Ok(());
    }
    let project_id = ProjectId::new(row.coordination_project_id.clone())?;
    let prepare = || {
        if !owns_session(&row, &record) {
            return Err(binding_conflict().into());
        }
        let (presentation, _) = project(&project_id, session_id)?;
        let after = derive(&row.config.name, project_id.as_str(), Some(session_id))?;
        RenameIntent::plan_legacy(&row, &record, &presentation.display_name, after)
    };
    match prepare() {
        Ok(Some(intent)) => {
            let mut db = store.connection()?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            save_prepared(&tx, &intent)?;
            tx.commit()?;
            reconcile_locked(store, id, principal, context)
        }
        Ok(None) => Ok(()),
        Err(error) => match error.downcast_ref::<NameError>() {
            Some(reason) => set_migration_status(store, id, Some(&NameSync::conflict(reason))),
            None => Err(error),
        },
    }
}

/// Drain interrupted writes before considering legacy rows. One failed PA
/// does not prevent the next one from being reconciled.
pub fn reconcile_all(
    store: &Store,
    principal: &HumanManagementPrincipal,
    context: &ManagementRequestContext,
) -> Result<()> {
    let mut after = String::new();
    let mut first_error = None;
    loop {
        let page = store.list(&after, 100)?;
        if page.is_empty() {
            break;
        }
        for row in page {
            after = row.id;
            let result: Result<()> = (|| {
                let _lock = store.provisioning_lock(&after)?;
                if super::lifecycle::status(store, &after)? != super::lifecycle::State::Active {
                    return Ok(());
                }
                if let Some(intent)=naming::pending(&store.connection()?,&after)? {
                    if super::self_actions::owns_core_action(store,&after,intent.action())? {return Ok(());}
                }
                reconcile_locked(store, &after, principal, context)?;
                migrate_locked(store, &after, principal, context)
            })();
            if let Err(error) = result {
                let busy = error
                    .downcast_ref::<Fault>()
                    .is_some_and(|e| e.0 == "provisioning_in_progress");
                if !busy && first_error.is_none() {
                    first_error =
                        Some(error.context(format!("reconcile Personal Assistant {after}")));
                }
            }
        }
    }
    first_error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::personal_assistants::Config;
    use serde_json::json;

    fn fixture() -> (std::path::PathBuf, Store, Assistant, RenameIntent) {
        let root =
            std::env::temp_dir().join(format!("pa-name-sync-{}", uuid::Uuid::new_v4().simple()));
        let store = Store::open(&root).unwrap();
        let row = store
            .begin(
                "owner",
                "create",
                Config {
                    name: "上一个名字".into(),
                    profile: "test-profile".into(),
                    home_instance_id: crate::management::instance::instance_id(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let row = store
            .bind(&row.id, &format!("cutex.{}", uuid::Uuid::new_v4()))
            .unwrap();
        let intent = RenameIntent::plan(
            &row,
            "小爱",
            "rename",
            Names {
                session_name: row.id.clone(),
                project_display_name: row.config.name.clone(),
            },
            naming::derive_names("小爱", |_| Ok(())).unwrap(),
        )
        .unwrap()
        .unwrap();
        (root, store, row, intent)
    }

    #[test]
    fn only_the_action_correlated_session_is_the_pa_binding() {
        let (root, _, row, _) = fixture();
        let mut record = CutexSessionRecord::new(
            row.session_id.clone().unwrap(),
            Some(uuid::Uuid::new_v4().to_string()),
            "fixture".into(),
            root.to_string_lossy().into(),
            None,
        )
        .unwrap();
        assert!(!owns_session(&row, &record));
        record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
        assert!(owns_session(&row, &record));
        record.cutex_session_id = format!("cutex.{}", uuid::Uuid::new_v4());
        assert!(!owns_session(&row, &record));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn upgrade_conflict_persists_after_restart_and_clears_after_success() {
        let (root, store, row, intent) = fixture();
        assert_eq!(status(&store, &row.id).unwrap(), None);
        let mut error = NameError::new("assistant_name_collision", "小爱 is in use");
        error.details = json!({"holders":[{"cutexSessionId":"cutex.other","name":"小爱"}]});
        let conflict = NameSync::conflict(&error);
        set_migration_status(&store, &row.id, Some(&conflict)).unwrap();
        drop(store);

        let store = Store::open(&root).unwrap();
        assert_eq!(status(&store, &row.id).unwrap(), Some(conflict));
        assert_eq!(store.get(&row.id).unwrap(), row);
        let mut db = store.connection().unwrap();
        let tx = db.transaction().unwrap();
        save_prepared(&tx, &intent).unwrap();
        tx.commit().unwrap();
        assert_eq!(status(&store, &row.id).unwrap(), Some(NameSync::pending()));
        settle(&store, &intent, true, None).unwrap();
        assert_eq!(status(&store, &row.id).unwrap(), None);
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn only_a_confirmed_collision_allows_an_atomic_intent_replacement() {
        let (root, store, row, initial) = fixture();
        let alternate = RenameIntent::plan(
            &row,
            "新名字 🌙",
            "rename-again",
            Names {
                session_name: row.id.clone(),
                project_display_name: row.config.name.clone(),
            },
            naming::derive_names("新名字 🌙", |_| Ok(())).unwrap(),
        )
        .unwrap()
        .unwrap();
        let mut db = store.connection().unwrap();
        let tx = db.transaction().unwrap();
        save_prepared(&tx, &initial).unwrap();
        tx.commit().unwrap();
        let tx = db.transaction().unwrap();
        assert!(save_prepared(&tx, &alternate).is_err());
        drop(tx);
        assert_eq!(
            naming::pending(&db, &row.id).unwrap(),
            Some(initial.clone())
        );
        let conflict = NameSync::conflict(&NameError::new("assistant_name_collision", "in use"));
        settle(&store, &initial, false, Some(&conflict)).unwrap();
        {
            let tx = db.transaction().unwrap();
            save_prepared(&tx, &alternate).unwrap();
        }
        assert_eq!(status(&store, &row.id).unwrap(), Some(conflict));
        assert_eq!(naming::pending(&db, &row.id).unwrap(), Some(initial));
        let tx = db.transaction().unwrap();
        save_prepared(&tx, &alternate).unwrap();
        tx.commit().unwrap();
        assert_eq!(status(&store, &row.id).unwrap(), Some(NameSync::pending()));
        assert_eq!(naming::pending(&db, &row.id).unwrap(), Some(alternate));
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }
}
