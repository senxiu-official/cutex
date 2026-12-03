//! Stopped rollback fence for PA self actions that older owner paths can resume.
use super::{
    lifecycle::{Operation as LifecycleOperation, Receipt, Request, State},
    self_actions::{EffectIntent, Operation, SelfActionOutcome},
    store::DB,
    Assistant, Store,
};
use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::json;
use std::path::Path;

const SELF_ACTION_PREFIX: &str = "pa-self-";

#[derive(Clone, Copy)]
enum Effect {
    Rename,
    Archive,
    Runtime,
}

impl Effect {
    fn name(self) -> &'static str {
        match self {
            Self::Rename => "rename",
            Self::Archive => "archive",
            Self::Runtime => "runtime",
        }
    }

    fn matches(self, operation: Operation) -> bool {
        matches!(
            (self, operation),
            (Self::Rename, Operation::Rename { .. })
                | (Self::Archive, Operation::Archive)
                | (Self::Runtime, Operation::Runtime { .. })
        )
    }
}

pub(crate) fn preflight(home: &Path) -> Result<()> {
    let path = home.join("runtime/personal-assistants").join(DB);
    // Even a physically closed read-only SQLite connection can leave new
    // WAL/SHM sidecars beside a WAL-mode source. Inspect the same private copy
    // used by the older-reader compatibility probes instead.
    crate::upgrade::older_stores::inspect_rollback_database(&path, |snapshot| {
        check_renames(snapshot)?;
        check_lifecycle(snapshot)?;
        check_runtime(snapshot)
    })
}

fn has_table(db: &Connection, name: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [name],
        |row| row.get(0),
    )?)
}

fn check_renames(db: &Connection) -> Result<()> {
    if !has_table(db, "pa_pending_renames")? {
        return Ok(());
    }
    let candidate: Option<(String, String)> = db
        .query_row(
            "SELECT assistant_id,json_extract(body,'$.action') FROM pa_pending_renames WHERE json_extract(body,'$.action') GLOB 'pa-self-*'
                OR json_extract(body,'$.action') GLOB 'pa-owner-settlement-*' ORDER BY assistant_id LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((assistant, action)) = candidate {
        let row = Store::read(db, &assistant)?;
        let intent = if action.starts_with(super::self_settlement::OWNER_STEP_PREFIX) {
            super::self_settlement::owner_rename_intent(db, &assistant, &action)?
        } else {
            accepted(db, &row, &action, Effect::Rename)?
        };
        return pending(Effect::Rename, &assistant, &action, intent.as_ref());
    }
    Ok(())
}

#[derive(Deserialize)]
struct LifecycleJournal {
    request: Request,
    session: String,
    gated_revision: u64,
}

fn check_lifecycle(db: &Connection) -> Result<()> {
    if !has_table(db, "pa_lifecycle")? {
        return Ok(());
    }
    let has_actions = has_table(db, "pa_lifecycle_actions")?;
    let mut query = db.prepare(
        "SELECT assistant,body FROM pa_lifecycle WHERE json_extract(body,'$.state') IN ('archiving','restoring')
            AND json_extract(body,'$.request.actionId') GLOB 'pa-self-*'
         ORDER BY assistant",
    )?;
    let mut rows = query.query([])?;
    while let Some(found) = rows.next()? {
        let assistant: String = found.get(0)?;
        let body: String = found.get(1)?;
        let journal: LifecycleJournal = serde_json::from_str(&body)?;
        // r301 returns an exact terminal receipt before touching runtime,
        // project, schedules or alarms, even if its journal was left visible.
        if has_actions && lifecycle_receipt_complete(db, &assistant, &journal)? {
            continue;
        }
        let row = Store::read(db, &assistant)?;
        let intent = accepted(db, &row, &journal.request.action_id, Effect::Archive)?;
        return pending(
            Effect::Archive,
            &assistant,
            &journal.request.action_id,
            intent.as_ref(),
        );
    }
    Ok(())
}

fn lifecycle_receipt_complete(
    db: &Connection,
    id: &str,
    journal: &LifecycleJournal,
) -> Result<bool> {
    let saved: Option<(String, String, String)> = db
        .query_row(
            "SELECT assistant,request,receipt FROM pa_lifecycle_actions WHERE action=?1 AND receipt IS NOT NULL",
            [&journal.request.action_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((assistant, request, receipt)) = saved else {
        return Ok(false);
    };
    let saved_request: Request = serde_json::from_str(&request)?;
    let receipt: Receipt = serde_json::from_str(&receipt)?;
    let (state, revision) = match journal.request.operation {
        LifecycleOperation::Archive => (State::Archived, Some(journal.gated_revision)),
        LifecycleOperation::Restore => (State::Active, journal.gated_revision.checked_add(1)),
    };
    Ok(assistant == id
        && saved_request == journal.request
        && receipt.assistant_id == id
        && receipt.action_id == journal.request.action_id
        && receipt.session_id == journal.session
        && receipt.state == state
        && Some(receipt.revision) == revision)
}

#[derive(Deserialize)]
struct RuntimeStop {
    generation: u64,
    claim: Option<String>,
    offline: bool,
}

fn check_runtime(db: &Connection) -> Result<()> {
    if !has_table(db, "pa_assistants")? {
        // Older schema/version probes may have no registry yet. There is no
        // legacy runtime transition for that reader to continue in this case.
        return Ok(());
    }
    let has_stops = has_table(db, "pa_self_runtime_stops")?;
    let mut query = db.prepare(
        "SELECT id,session,body FROM pa_assistants WHERE json_extract(body,'$.runtimeTransition.action') IS NOT NULL ORDER BY id",
    )?;
    let mut rows = query.query([])?;
    while let Some(found) = rows.next()? {
        let id: String = found.get(0)?;
        let stored_session: Option<String> = found.get(1)?;
        let body: String = found.get(2)?;
        let row: Assistant = serde_json::from_str(&body)?;
        let transition = row
            .runtime_transition
            .as_ref()
            .context("runtime transition missing")?;
        let action = &transition.action;
        let stop: Option<(String, String)> = if has_stops {
            db.query_row(
                "SELECT digest,body FROM pa_self_runtime_stops WHERE action=?1",
                [action],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?
        } else {
            None
        };
        // A stop-only journal or a session receipt with no legacy transition
        // is harmless to this reader: it has no old runtime writer to resume.
        if stop.is_none() && !action.starts_with(SELF_ACTION_PREFIX) {
            continue;
        }
        let intent = if id == row.id && stored_session == row.session_id {
            accepted(db, &row, action, Effect::Runtime)?
        } else {
            None
        };
        let proof = match (intent.as_ref(), stop) {
            (Some(intent), Some((digest, body))) if intent.digest() == digest => {
                let stop: RuntimeStop = serde_json::from_str(&body)?;
                stop.offline && (stop.generation > 0 || stop.claim.is_none())
            }
            _ => false,
        };
        return pending(
            Effect::Runtime,
            &id,
            action,
            intent.as_ref().filter(|_| proof),
        );
    }
    Ok(())
}

fn accepted(
    db: &Connection,
    row: &Assistant,
    core: &str,
    effect: Effect,
) -> Result<Option<EffectIntent>> {
    let Some(session) = row.session_id.as_deref() else {
        return Ok(None);
    };
    if !has_table(db, "pa_self_actions")? {
        return Ok(None);
    }
    let stored: Option<(String, String, String)> = db
        .query_row(
            "SELECT action,digest,body FROM pa_self_actions WHERE actor=?1 AND state='accepted'
         AND json_extract(body,'$.intent.effectActionId')=?2",
            params![session, core],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((action, digest, body)) = stored else {
        return Ok(None);
    };
    let SelfActionOutcome::Accepted { intent } = serde_json::from_str(&body)? else {
        return Ok(None);
    };
    let target = intent.target();
    let derived = format!(
        "{SELF_ACTION_PREFIX}{}",
        crate::approvals::request_digest(&json!([session, action]))
    );
    Ok((intent.effect_action_id() == core
        && derived == core
        && intent.action_id() == action
        && intent.digest() == digest
        && target.assistant_id() == row.id
        && target.instance_id() == row.config.home_instance_id
        && target.session_id() == session
        && target.actor_session() == session
        && intent.source().session_id() == session
        && effect.matches(intent.operation()?))
    .then_some(intent))
}

fn pending(
    effect: Effect,
    assistant: &str,
    core: &str,
    intent: Option<&EffectIntent>,
) -> Result<()> {
    let action = intent.map_or(core, EffectIntent::action_id);
    let status = if intent.is_some() {
        "pending"
    } else {
        "missing or inconsistent self-action evidence"
    };
    bail!(
        "assistant_self_action_pending_rollback: {} for assistant {assistant}, action {action} ({status}). Start r302 and have the owner resolve the original action at POST /v2/personal-assistants/{assistant}/self-actions/settle. Keep the pending journal and canonical receipts.",
        effect.name(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::personal_assistants::{
        naming::{self, Names, RenameIntent},
        runtime_policy::{AgentRuntime, PermissionMode, RuntimeTransition},
        Config,
    };
    use serde_json::Value;

    fn fixture(home: &Path) -> (Store, Assistant) {
        let store = Store::open(&home.join("runtime/personal-assistants")).unwrap();
        let row = store
            .begin(
                "owner",
                "create-rollback-pa",
                Config {
                    name: "Fixture name".into(),
                    profile: "fixture".into(),
                    home_instance_id: "private-cold".into(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let row = store.bind(&row.id, "cutex.self-rollback-fixture").unwrap();
        (store, row)
    }

    fn seed_accepted(
        db: &Connection,
        row: &Assistant,
        action: &str,
        operation: Value,
    ) -> EffectIntent {
        let session = row.session_id.as_deref().unwrap();
        let core = format!(
            "pa-self-{}",
            crate::approvals::request_digest(&json!([session, action]))
        );
        let digest = crate::approvals::request_digest(&operation);
        let intent = json!({
            "target":{"assistantId":row.id,"sessionId":session,"actorSession":session,
                "instanceId":row.config.home_instance_id,"nativeThreadId":"fixture-thread"},
            "actionId":action, "effectActionId":core,"digest":digest,"expectedAssistantRevision":row.revision,
            "source":{"origin":"ownerInstruction","sessionId":session,"inputId":"fixture-input",
                "turnId":null,"timelineItemId":null,"runtimeGeneration":3},
            "operation":operation,
        });
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS pa_self_actions(
          actor TEXT NOT NULL, action TEXT NOT NULL, digest TEXT NOT NULL,
          state TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(actor,action));",
        )
        .unwrap();
        db.execute(
            "INSERT INTO pa_self_actions VALUES(?1,?2,?3,'accepted',?4)",
            params![
                session,
                action,
                digest,
                json!({"state":"accepted","intent":intent}).to_string()
            ],
        )
        .unwrap();
        serde_json::from_value(intent).unwrap()
    }

    fn rename_plan(row: &Assistant, action: &str) -> RenameIntent {
        RenameIntent::plan(
            row,
            "Changed name",
            action,
            Names {
                session_name: "Fixture name".into(),
                project_display_name: "Fixture name".into(),
            },
            Names {
                session_name: "Changed name".into(),
                project_display_name: "Changed name".into(),
            },
        )
        .unwrap()
        .unwrap()
    }

    #[test]
    fn a_pending_name_blocks_only_after_the_legacy_journal_exists() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        preflight(home.root()).unwrap();
        let (store, row) = fixture(home.root());
        let mut db = store.connection().unwrap();
        let intent = seed_accepted(
            &db,
            &row,
            "rename-request",
            json!({"kind":"rename","name":"Changed name"}),
        );
        preflight(home.root()).unwrap();

        let owner_plan = rename_plan(&row, "ordinary-owner-action");
        let tx = db.transaction().unwrap();
        naming::save_pending(&tx, &owner_plan).unwrap();
        tx.commit().unwrap();
        preflight(home.root()).unwrap();
        assert!(naming::finish_pending(&db, &owner_plan).unwrap());

        let pending = rename_plan(&row, intent.effect_action_id());
        let tx = db.transaction().unwrap();
        naming::save_pending(&tx, &pending).unwrap();
        tx.commit().unwrap();
        let error = preflight(home.root()).unwrap_err().to_string();
        assert!(
            error.contains("rename-request") && error.contains("(pending)"),
            "{error}"
        );
        assert_eq!(
            naming::pending(&db, &row.id).unwrap(),
            Some(pending.clone())
        );

        // Without the r302 binding the same pending row is still visible to
        // the old name worker, so missing provenance cannot make it safe.
        db.execute("DELETE FROM pa_self_actions", []).unwrap();
        let error = preflight(home.root()).unwrap_err().to_string();
        assert!(
            error.contains("inconsistent self-action evidence"),
            "{error}"
        );
        assert!(naming::finish_pending(&db, &pending).unwrap());
        preflight(home.root()).unwrap();
    }

    #[test]
    fn archiving_requires_a_real_exact_terminal_lifecycle_receipt() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let (store, row) = fixture(home.root());
        let db = store.connection().unwrap();
        let intent = seed_accepted(&db, &row, "archive-request", json!({"kind":"archive"}));
        db.execute_batch("CREATE TABLE IF NOT EXISTS pa_lifecycle(assistant TEXT PRIMARY KEY,body TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS pa_lifecycle_actions(action TEXT PRIMARY KEY,assistant TEXT NOT NULL,request TEXT NOT NULL,receipt TEXT);").unwrap();
        let request = Request {
            action_id: intent.effect_action_id().into(),
            expected_revision: row.revision,
            operation: LifecycleOperation::Archive,
        };
        let session = row.session_id.as_deref().unwrap();
        let mut journal = json!({"state":"archiving","request":request,"session":session,
            "project":row.coordination_project_id,"gated_revision":row.revision+1,"was_enabled":true,
            "held_requests":[],"schedules":[]});
        db.execute(
            "INSERT INTO pa_lifecycle(assistant,body) VALUES(?1,?2)",
            params![row.id, journal.to_string()],
        )
        .unwrap();
        db.execute("INSERT INTO pa_lifecycle_actions(action,assistant,request,receipt) VALUES(?1,?2,?3,NULL)",
            params![intent.effect_action_id(),row.id,serde_json::to_string(&request).unwrap()]).unwrap();
        assert!(preflight(home.root())
            .unwrap_err()
            .to_string()
            .contains("archive-request"));

        let mut finished = Receipt {
            assistant_id: row.id.clone(),
            session_id: "cutex.unrelated".into(),
            action_id: intent.effect_action_id().into(),
            state: State::Archived,
            revision: row.revision + 1,
            default_invalidation_reason: Some("assistantArchived".into()),
        };
        let set_receipt = |value: &Receipt| {
            db.execute(
                "UPDATE pa_lifecycle_actions SET receipt=?2 WHERE action=?1",
                params![
                    intent.effect_action_id(),
                    serde_json::to_string(value).unwrap()
                ],
            )
            .unwrap()
        };
        set_receipt(&finished);
        assert!(preflight(home.root()).is_err());
        finished.session_id = session.into();
        set_receipt(&finished);
        preflight(home.root()).unwrap();

        journal["state"] = json!("archived");
        db.execute(
            "UPDATE pa_lifecycle SET body=?2 WHERE assistant=?1",
            params![row.id, journal.to_string()],
        )
        .unwrap();
        preflight(home.root()).unwrap();
    }

    #[test]
    fn only_the_active_runtime_transition_can_resume_in_r301() {
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let (store, mut row) = fixture(home.root());
        let mut db = store.connection().unwrap();
        let policy = AgentRuntime::new(PermissionMode::Auto);
        let intent = seed_accepted(
            &db,
            &row,
            "runtime-request",
            json!({"kind":"runtime","policy":policy,"expectedSessionRevision":3}),
        );
        db.execute_batch("CREATE TABLE pa_self_runtime_stops(action TEXT PRIMARY KEY,digest TEXT NOT NULL,body TEXT NOT NULL) WITHOUT ROWID").unwrap();
        let planned = json!({"generation":3,"claim":"fixture-claim","offline":false});
        db.execute(
            "INSERT INTO pa_self_runtime_stops VALUES(?1,?2,?3)",
            params![
                intent.effect_action_id(),
                intent.digest(),
                planned.to_string()
            ],
        )
        .unwrap();
        preflight(home.root()).unwrap();

        row.runtime_policy = Some(policy);
        row.revision += 1;
        row.runtime_transition = Some(RuntimeTransition {
            action: intent.effect_action_id().into(),
            from_legacy: false,
        });
        let tx = db.transaction().unwrap();
        Store::save(&tx, &row).unwrap();
        tx.commit().unwrap();
        let error = preflight(home.root()).unwrap_err().to_string();
        assert!(
            error.contains("inconsistent self-action evidence"),
            "{error}"
        );

        let offline = json!({"generation":3,"claim":"fixture-claim","offline":true});
        db.execute(
            "UPDATE pa_self_runtime_stops SET body=?2 WHERE action=?1",
            params![intent.effect_action_id(), offline.to_string()],
        )
        .unwrap();
        let error = preflight(home.root()).unwrap_err().to_string();
        assert!(
            error.contains("runtime-request") && error.contains("(pending)"),
            "{error}"
        );
        db.execute("UPDATE pa_self_runtime_stops SET digest='mismatch'", [])
            .unwrap();
        assert!(preflight(home.root())
            .unwrap_err()
            .to_string()
            .contains("inconsistent self-action evidence"));
        db.execute("DELETE FROM pa_self_runtime_stops", []).unwrap();
        assert!(preflight(home.root()).is_err());

        row.runtime_transition = None;
        let tx = db.transaction().unwrap();
        Store::save(&tx, &row).unwrap();
        tx.commit().unwrap();
        preflight(home.root()).unwrap();
    }
}
