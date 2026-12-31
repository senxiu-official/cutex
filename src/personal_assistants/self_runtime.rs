//! Runtime changes from an accepted, target-bound PA self action.
use super::{
    fault, require,
    runtime_policy::{self, AgentRuntime},
    self_actions::{self, EffectIntent, Operation, SelfActionOutcome},
    Assistant, Store, Update,
};
use crate::session::{model::CutexSessionRecord, pa_self_effects, store::shared_session_row};
use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_self_runtime_stops (
    action TEXT PRIMARY KEY, digest TEXT NOT NULL, body TEXT NOT NULL
) WITHOUT ROWID";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Stop {
    generation: u64,
    claim: Option<String>,
    offline: bool,
}

/// Constructed after checking the accepted intent and exact PA poststate in
/// the PA completion transaction. Its lifetime keeps that write fence held.
pub(crate) struct RuntimeWrite<'a> {
    _transaction: &'a Transaction<'a>,
    intent: &'a EffectIntent,
    row: &'a Assistant,
    generation: u64,
}

impl<'a> RuntimeWrite<'a> {
    pub(crate) fn parts(&self) -> (&EffectIntent, &Assistant, u64) {
        (self.intent, self.row, self.generation)
    }
}

impl Stop {
    fn capture(record: &CutexSessionRecord) -> Result<Self> {
        let claim = runtime_claim(record);
        require(
            claim.is_none() || record.runtime_generation > 0,
            "stale_runtime_generation",
        )?;
        Ok(Self {
            generation: record.runtime_generation,
            offline: claim.is_none(),
            claim,
        })
    }

    fn matches(&self, record: &CutexSessionRecord) -> Result<()> {
        require(
            record.runtime_generation == self.generation,
            "stale_runtime_generation",
        )?;
        if let Some(current) = runtime_claim(record) {
            require(
                !self.offline && self.claim.as_ref() == Some(&current),
                "stale_runtime_generation",
            )?;
        }
        Ok(())
    }
}

pub(crate) fn has_runtime_claim(record: &CutexSessionRecord) -> bool {
    record.runtime_pid.is_some()
        || record.alden_pid.is_some()
        || record.current_runtime_agent_id.is_some()
        || record.app_server_runtime.is_some()
        || record.pending_launch_id.is_some()
        || record.app_server_launch_claim_id.is_some()
}

fn runtime_claim(record: &CutexSessionRecord) -> Option<String> {
    has_runtime_claim(record).then(|| {
        crate::approvals::request_digest(&json!([
            record.runtime_backend,
            record.runtime_pid,
            record.alden_pid,
            record.current_runtime_agent_id,
            record.app_server_runtime,
            record.pending_launch_id,
            record.app_server_launch_claim_id,
        ]))
    })
}

fn stop_table_exists(db: &Connection) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name='pa_self_runtime_stops' AND type='table')",
        [], |row| row.get(0),
    )?)
}

pub(super) fn owns_transition(db: &Connection, action: &str) -> Result<bool> {
    Ok(stop_table_exists(db)?
        && db.query_row(
            "SELECT EXISTS (SELECT 1 FROM pa_self_runtime_stops WHERE action=?1)",
            [action],
            |row| row.get(0),
        )?)
}

fn read_stop(db: &Connection, intent: &EffectIntent) -> Result<Option<Stop>> {
    if !stop_table_exists(db)? {
        return Ok(None);
    }
    let found: Option<(String, String)> = db
        .query_row(
            "SELECT digest,body FROM pa_self_runtime_stops WHERE action=?1",
            [intent.effect_action_id()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    found
        .map(|(digest, body)| {
            require(digest == intent.digest(), "action_conflict")?;
            Ok(serde_json::from_str(&body)?)
        })
        .transpose()
}

fn record_for(intent: &EffectIntent, expected: u64) -> Result<std::sync::Arc<CutexSessionRecord>> {
    let record = shared_session_row(intent.target().session_id())?
        .ok_or_else(|| fault("assistant_required"))?;
    pa_self_effects::verify_bound_target(intent, &record)?;
    require(record.durable_revision() == expected, "revision_conflict")?;
    Ok(record)
}

fn require_accepted(db: &Connection, intent: &EffectIntent) -> Result<()> {
    require_unclaimed(db, intent)?;
    require(
        matches!(
            self_actions::prior(db, intent.target().actor_session(), intent.action_id(), intent.digest())?,
            Some(SelfActionOutcome::Accepted { intent: recorded }) if recorded == *intent
        ),
        "action_conflict",
    )
}

fn require_unclaimed(db: &Connection, intent: &EffectIntent) -> Result<()> {
    require(
        !super::self_settlement::claimed_in(db, intent)?,
        "self_action_owner_settlement_required",
    )
}

fn prepare_stop(store: &Store, intent: &EffectIntent, expected: u64) -> Result<Stop> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    self_actions::verify_effect_in(&tx, intent)?;
    let record = record_for(intent, expected)?;
    require(
        runtime_policy::pin_supported(&record),
        "assistant_runtime_agent_upgrade_required",
    )?;
    let stop = Stop::capture(&record)?;
    tx.execute_batch(SCHEMA)?;
    tx.execute(
        "INSERT INTO pa_self_runtime_stops(action,digest,body) VALUES (?1,?2,?3)",
        params![
            intent.effect_action_id(),
            intent.digest(),
            serde_json::to_string(&stop)?
        ],
    )?;
    tx.commit()?;
    Ok(stop)
}

fn prove_offline(
    store: &Store,
    intent: &EffectIntent,
    expected: u64,
    mut planned: Stop,
    stop: impl FnOnce(&str, u64) -> Result<Value>,
) -> Result<()> {
    let record = record_for(intent, expected)?;
    planned.matches(&record)?;
    if planned.offline {
        return Ok(());
    }
    self_actions::verify_effect(store, intent)?;
    if has_runtime_claim(&record) {
        let result = stop(intent.target().session_id(), planned.generation)?;
        require(
            result["status"] == "offline",
            "assistant_runtime_stop_required",
        )?;
    }
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    self_actions::verify_effect_in(&tx, intent)?;
    require(
        read_stop(&tx, intent)?.as_ref() == Some(&planned),
        "action_conflict",
    )?;
    let record = record_for(intent, expected)?;
    planned.matches(&record)?;
    require(
        !has_runtime_claim(&record),
        "assistant_runtime_stop_required",
    )?;
    planned.offline = true;
    tx.execute(
        "UPDATE pa_self_runtime_stops SET body=?2 WHERE action=?1",
        params![intent.effect_action_id(), serde_json::to_string(&planned)?],
    )?;
    tx.commit()?;
    Ok(())
}

fn same_mode(row: &Assistant, record: &CutexSessionRecord, policy: &AgentRuntime) -> bool {
    row.runtime_policy.is_some()
        && runtime_policy::view(row, Some(record))["permissionMode"]
            == json!(policy.initial_permission_mode)
}

pub fn execute(
    store: &Store,
    intent: &EffectIntent,
    stop: impl FnOnce(&str, u64) -> Result<Value>,
) -> Result<Value> {
    let Operation::Runtime {
        policy,
        expected_session_revision: expected,
    } = intent.operation()?
    else {
        return Err(fault("invalid_arguments"));
    };
    let target = intent.target();
    let assistant = target.assistant_id();
    let session = target.session_id();
    let actor = target.actor_session();
    let action = intent.effect_action_id();
    require(
        actor == session
            && intent.source().session_id() == session
            && assistant.strip_prefix("pa-").is_some_and(|suffix| {
                suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
            && target
                .native_thread_id()
                .is_some_and(|thread| !thread.is_empty()),
        "owner_instruction_required",
    )?;
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    let _provisioning = store.provisioning_lock(assistant)?;
    require_unclaimed(&store.connection()?, intent)?;
    let lane = crate::management::v2::user_input::session_input_lock(session)?;
    let _reservation = lane.reserve()?;
    if let Some(SelfActionOutcome::Applied { receipt }) = self_actions::prior(
        &store.connection()?,
        actor,
        intent.action_id(),
        intent.digest(),
    )? {
        require(
            receipt.target == *target && receipt.source == *intent.source(),
            "action_conflict",
        )?;
        return Ok(json!(SelfActionOutcome::Applied { receipt }));
    }
    if pa_self_effects::lookup_runtime(intent)?.is_none() {
        let planned = match read_stop(&store.connection()?, intent)? {
            Some(planned) => planned,
            None => {
                let row = self_actions::verify_effect(store, intent)?;
                let record = record_for(intent, expected)?;
                if same_mode(&row, &record, &policy) {
                    let result = self_actions::apply_accepted(store, intent, |tx, row| {
                        let record = record_for(intent, expected)?;
                        require(same_mode(row, &record, &policy), "confirmation_stale")?;
                        let mut row = row.clone();
                        row.runtime_policy = Some(policy.clone());
                        row.revision = row
                            .revision
                            .checked_add(1)
                            .filter(|revision| {
                                *revision <= crate::role_revision::MAX_JSON_SAFE_INTEGER
                            })
                            .ok_or_else(|| fault("revision_conflict"))?;
                        Store::save(tx, &row)?;
                        Ok(
                            json!({"cutexSessionId":session,"revision":record.durable_revision(),
                            "assistantRevision":row.revision,"permissionMode":policy.initial_permission_mode}),
                        )
                    })?;
                    return Ok(json!(result));
                }
                prepare_stop(store, intent, expected)?
            }
        };
        prove_offline(store, intent, expected, planned, stop)?;
    }
    let change = Update::Runtime {
        policy: policy.clone(),
    };
    let prepared = store.prepare_configuration(
        actor,
        assistant,
        action,
        intent.expected_assistant_revision(),
        &change,
        None,
        |_| Ok(()),
        |tx| {
            self_actions::verify_effect_in(tx, intent)?;
            require(
                read_stop(tx, intent)?.is_some_and(|stop| stop.offline),
                "assistant_runtime_stop_required",
            )
        },
    )?;
    require(
        prepared
            .runtime_transition
            .as_ref()
            .is_some_and(|transition| transition.action == action),
        "assistant_runtime_migration_pending",
    )?;
    let completed =
        store.complete_runtime_with_tx(actor, assistant, action, &policy, |tx, row, _| {
            require_accepted(tx, intent)?;
            require(row == &prepared, "confirmation_stale")?;
            row.require_active()?;
            let stop = read_stop(tx, intent)?.ok_or_else(|| fault("action_conflict"))?;
            require(stop.offline, "assistant_runtime_stop_required")?;
            pa_self_effects::execute_runtime(RuntimeWrite {
                _transaction: tx,
                intent,
                row,
                generation: stop.generation,
            })?;
            Ok(())
        })?;
    let mut result =
        pa_self_effects::lookup_runtime(intent)?.ok_or_else(|| fault("action_conflict"))?;
    result["assistantRevision"] = json!(completed.revision);
    Ok(json!(self_actions::finish_effect(store, intent, result)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        agent_bus::model::AgentRegistrationClass,
        personal_assistants::{runtime_policy::PermissionMode, Config},
        session::{model::CutexSessionRuntimeBackend, store as sessions},
    };

    #[test]
    fn runtime_receipt_recovers_the_prepared_pa_without_replaying_over_owner_preferences() {
        const CASE: &str = "personal_assistants::self_runtime::tests::runtime_receipt_recovers_the_prepared_pa_without_replaying_over_owner_preferences";
        const CHILD: &str = "CUTEX_PA_SELF_RUNTIME_TEST_CHILD";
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
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::open(&home.root().join("pa")).unwrap();
        let row = store
            .begin_agent(
                "owner",
                "create",
                Config {
                    name: "Runtime fixture".into(),
                    profile: "fixture".into(),
                    home_instance_id: "fixture".into(),
                    project_ids: Default::default(),
                },
                Some(PermissionMode::FullAccess),
                |_| Ok(()),
            )
            .unwrap();
        let session = "cutex.runtime-fixture";
        let row = store.bind(&row.id, session).unwrap();
        let fixture = crate::config::paths::config_dir()
            .unwrap()
            .join("fixture-claude");
        std::fs::create_dir_all(fixture.join("src/cute_claude")).unwrap();
        std::fs::create_dir_all(fixture.join("scripts")).unwrap();
        for name in [
            "src/cute_claude/__main__.py",
            "scripts/connect_tui.py",
            "executable",
        ] {
            std::fs::write(fixture.join(name), b"fixture").unwrap();
        }
        std::fs::write(
            fixture.join("src/cute_claude/features.json"),
            b"{\"features\":{\"personalAssistantAgent\":true}}",
        )
        .unwrap();
        let mut record = CutexSessionRecord::new(
            session.into(),
            None,
            "private".into(),
            ".".into(),
            Some("fixture".into()),
        )
        .unwrap();
        record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
        record.registration_class = AgentRegistrationClass::Persistent;
        record.agent_enabled = true;
        record.runtime_generation = 4;
        record.memory_injection = false;
        record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        record.claude_session = Some(
            serde_json::from_value(json!({
                "deployment": {"python":fixture.join("executable"),"adapter_source":fixture,
                    "claude_cli":fixture.join("executable"),"claude_home":fixture,
                    "tui_binary":fixture.join("executable")},
                "thread_id":"exact-thread","state_dir":fixture,"model":"fixture",
                "initial_permission_mode":"bypassPermissions",
            }))
            .unwrap(),
        );
        assert!(runtime_policy::pin_supported(&record));
        let expected = record.durable_revision();
        let path = sessions::cutex_sessions_path().unwrap();
        sessions::with_locked_session_rows(&path, |rows| {
            rows.insert_session(session, record);
            rows.commit()?;
            Ok(())
        })
        .unwrap();
        let policy = AgentRuntime::new(PermissionMode::Auto);
        let intent: EffectIntent = serde_json::from_value(json!({
            "target":{"assistantId":row.id,"sessionId":session,"instanceId":"fixture",
                "actorSession":session,"nativeThreadId":"exact-thread"},
            "actionId":"runtime","effectActionId":"pa-self-runtime-fixture","digest":"exact",
            "expectedAssistantRevision":row.revision,
            "source":{"origin":"ownerInstruction","sessionId":session,"inputId":"owner-input",
                "turnId":"owner-turn"},
            "operation":{"kind":"runtime","policy":policy,"expectedSessionRevision":expected},
        }))
        .unwrap();
        let mut db = store.connection().unwrap();
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS pa_self_actions (
            actor TEXT NOT NULL, action TEXT NOT NULL, digest TEXT NOT NULL,
            state TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(actor,action));",
        )
        .unwrap();
        db.execute(
            "INSERT INTO pa_self_actions VALUES (?1,?2,?3,'accepted',?4)",
            params![
                session,
                intent.action_id(),
                intent.digest(),
                serde_json::to_string(&SelfActionOutcome::Accepted {
                    intent: intent.clone()
                })
                .unwrap()
            ],
        )
        .unwrap();
        prepare_stop(&store, &intent, expected).unwrap();
        let staged = store
            .prepare_configuration(
                session,
                &row.id,
                intent.effect_action_id(),
                row.revision,
                &Update::Runtime { policy },
                None,
                |_| Ok(()),
                |tx| self_actions::verify_effect_in(tx, &intent).map(drop),
            )
            .unwrap();
        let error = store
            .complete_runtime_with(
                "owner",
                &row.id,
                intent.effect_action_id(),
                staged.runtime_policy.as_ref().unwrap(),
                |_, _| panic!("owner recovery took a PA transition"),
            )
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("assistant_runtime_migration_pending"));
        // The worker passed the host's precheck, then Owner claimed Cancel
        // before the worker acquired the provisioning lock. The prepared
        // runtime was already offline, so retry needs its own owner fence.
        db.execute_batch("CREATE TABLE IF NOT EXISTS pa_self_settlements (
            seq INTEGER PRIMARY KEY, assistant TEXT NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL,
            digest TEXT NOT NULL, step TEXT NOT NULL, body TEXT NOT NULL, receipt TEXT);").unwrap();
        let claim = || {
            store.connection().unwrap().execute(
                "INSERT INTO pa_self_settlements(assistant,actor,action,digest,step,body) VALUES(?1,?2,?3,'review','owner-step',?4)",
                params![row.id, session, intent.action_id(), json!({
                    "intent":intent,"request":{"choice":{"kind":"cancel"},
                        "expectedAssistantRevision":staged.revision,"expectedSessionRevision":expected,
                        "expectedRuntimeGeneration":4},
                    "step":"owner-step","nativeThread":"exact-thread","startedAt":"fixture",
                }).to_string()],
            ).unwrap();
        };
        let unclaim = || {
            store
                .connection()
                .unwrap()
                .execute("DELETE FROM pa_self_settlements", [])
                .unwrap();
        };
        let blocked = |_: &str, _: u64| panic!("an owner claim must skip the runtime stop");
        claim();
        assert_eq!(
            execute(&store, &intent, blocked).unwrap_err().to_string(),
            "self_action_owner_settlement_required"
        );
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        assert_eq!(
            require_accepted(&tx, &intent).unwrap_err().to_string(),
            "self_action_owner_settlement_required"
        );
        tx.rollback().unwrap();
        assert!(pa_self_effects::lookup_runtime(&intent).unwrap().is_none());
        assert_eq!(store.get(&row.id).unwrap(), staged);
        unclaim();

        // Inject a crash after the session commit, before the PA completion.
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let result = pa_self_effects::execute_runtime(RuntimeWrite {
            _transaction: &tx,
            intent: &intent,
            row: &staged,
            generation: 4,
        })
        .unwrap();
        tx.rollback().unwrap();
        let applied = shared_session_row(session).unwrap().unwrap();
        assert!(!applied.memory_injection);
        assert_eq!(
            applied
                .claude_session
                .as_ref()
                .unwrap()
                .initial_permission_mode
                .as_deref(),
            Some("auto")
        );
        sessions::update_session_row(&path, session, |owner_edit| {
            owner_edit
                .claude_session
                .as_mut()
                .unwrap()
                .initial_permission_mode = Some("plan".into());
            owner_edit.bump_durable_revision()?;
            Ok(())
        })
        .unwrap();
        claim();
        assert_eq!(
            execute(&store, &intent, blocked).unwrap_err().to_string(),
            "self_action_owner_settlement_required"
        );
        assert_eq!(
            pa_self_effects::lookup_runtime(&intent).unwrap(),
            Some(result.clone())
        );
        assert_eq!(store.get(&row.id).unwrap(), staged);
        unclaim();
        let receipt = execute(&store, &intent, |_, _| panic!("must not stop on replay")).unwrap();
        assert_eq!(receipt["receipt"]["result"]["revision"], result["revision"]);
        assert!(store.get(&row.id).unwrap().runtime_transition.is_none());
        let after = shared_session_row(session).unwrap().unwrap();
        assert_eq!(
            after
                .claude_session
                .as_ref()
                .unwrap()
                .initial_permission_mode
                .as_deref(),
            Some("plan")
        );
        assert_eq!(
            execute(&store, &intent, |_, _| panic!("completed replay")).unwrap(),
            receipt
        );
        sessions::close_session_store(&path);
    }
}
