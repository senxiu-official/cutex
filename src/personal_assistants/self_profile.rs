//! Approved PA Profile changes. The session store owns the Profile effect.
use super::{
    fault, lifecycle, require,
    self_actions::{self, EffectIntent, Operation, SelfActionOutcome},
    Store,
};
use crate::session::{
    model::{CutexSessionRecord, CutexSessionStore},
    pa_self_effects,
};
use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS pa_self_profile_stops (
    action TEXT PRIMARY KEY, digest TEXT NOT NULL, body TEXT NOT NULL
) WITHOUT ROWID";

#[derive(Debug)]
pub struct Refusal {
    pub code: String,
    pub message: String,
    pub details: Value,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for Refusal {}

/// Apply the normal session Profile core, then settle its PA configuration and
/// the self action together. The session receipt makes the two stores replayable.
pub fn execute(
    store: &Store,
    intent: &EffectIntent,
    apply: impl FnOnce(&Store, &EffectIntent) -> Result<Value>,
) -> Result<Value> {
    let (expected, _) = change(intent)?;
    let receipt = pa_self_effects::lookup_profile(intent)?;
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    let _provisioning = store.provisioning_lock(intent.target().assistant_id())?;
    let lane = crate::management::v2::user_input::session_input_lock(intent.target().session_id())?;
    let _reservation = lane.reserve()?;
    let receipt = match receipt {
        Some(receipt) => receipt,
        None => {
            if let Some(receipt) = pa_self_effects::lookup_profile(intent)? {
                receipt
            } else {
                if let Some(SelfActionOutcome::Applied { receipt }) = self_actions::prior(
                    &store.connection()?,
                    intent.target().actor_session(),
                    intent.action_id(),
                    intent.digest(),
                )? {
                    require(
                        receipt.target == *intent.target() && receipt.source == *intent.source(),
                        "action_conflict",
                    )?;
                    return Ok(json!(SelfActionOutcome::Applied { receipt }));
                }
                self_actions::verify_effect(store, intent)?;
                let effect = apply(store, intent);
                if let Some(receipt) = pa_self_effects::lookup_profile(intent)? {
                    receipt
                } else if let Err(error) = effect {
                    if let Some(refusal) = error.downcast_ref::<Refusal>() {
                        let result = json!({"outcome":"refused","code":refusal.code,
                            "message":refusal.message,"details":refusal.details});
                        return Ok(json!(self_actions::apply_accepted(
                            store,
                            intent,
                            |_, _| Ok(result)
                        )?));
                    }
                    return Err(error);
                } else {
                    return Err(fault("profile_receipt_missing"));
                }
            }
        }
    };
    let (committed_revision, configured) = committed_profile(intent, expected, &receipt)?;
    let configured = configured.to_owned();
    Ok(json!(self_actions::finish_effect_with(
        store,
        intent,
        receipt,
        |tx| {
            let target = intent.target();
            let row = Store::read(tx, target.assistant_id())?;
            require(
                row.revision == intent.expected_assistant_revision()
                    && row.config.home_instance_id == target.instance_id()
                    && row.session_id.as_deref() == Some(target.session_id()),
                "confirmation_stale",
            )?;
            row.require_active()?;
            lifecycle::ensure_configurable(tx, &row.id)?;
            // Only the interrupted two-store commit reaches this callback. An
            // ordinary owner edit after the session effect keeps the newer value.
            let current = crate::session::store::shared_session_row(target.session_id())?
                .ok_or_else(|| fault("assistant_required"))?;
            pa_self_effects::verify_bound_target(intent, &current)?;
            require(
                current.durable_revision() == committed_revision
                    && current.profile.as_deref() == Some(configured.as_str()),
                "confirmation_stale",
            )?;
            save_configured_profile(tx, row, &configured).map(drop)
        }
    )?))
}

pub(super) fn committed_profile<'a>(
    intent: &EffectIntent,
    expected: u64,
    receipt: &'a Value,
) -> Result<(u64, &'a str)> {
    let committed_revision = receipt["revision"]
        .as_u64()
        .ok_or_else(|| fault("action_conflict"))?;
    require(
        Some(committed_revision) == expected.checked_add(1)
            && receipt["cutexSessionId"].as_str() == Some(intent.target().session_id()),
        "action_conflict",
    )?;
    let profile = receipt["configuredProfile"]
        .as_str()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| fault("action_conflict"))?;
    Ok((committed_revision, profile))
}

pub(super) fn save_configured_profile(
    db: &rusqlite::Transaction<'_>,
    mut row: super::Assistant,
    profile: &str,
) -> Result<u64> {
    if row.config.profile != profile {
        row.config.profile = profile.into();
        row.revision = row
            .revision
            .checked_add(1)
            .filter(|revision| *revision <= crate::role_revision::MAX_JSON_SAFE_INTEGER)
            .ok_or_else(|| fault("revision_conflict"))?;
        Store::save(db, &row)?;
    }
    Ok(row.revision)
}

pub fn change(intent: &EffectIntent) -> Result<(u64, String)> {
    let Operation::Profile {
        expected_session_revision,
        profile,
    } = intent.operation()?
    else {
        return Err(fault("invalid_arguments"));
    };
    let target = intent.target();
    require(
        target.actor_session() == target.session_id()
            && intent.source().session_id() == target.session_id()
            && target
                .assistant_id()
                .strip_prefix("pa-")
                .is_some_and(|suffix| {
                    suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
                })
            && target
                .native_thread_id()
                .is_some_and(|thread| !thread.is_empty()),
        "owner_instruction_required",
    )?;
    Ok((expected_session_revision, profile))
}

/// An exact occurrence prepared before the first stop. Native and Claude stop
/// advance the store CAS and clear runtime evidence, preserving the durable
/// session revision. A newer durable revision always belongs to another edit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StopWitness {
    generation: u64,
    runtime_claim: String,
    was_online: bool,
    offline_proven: bool,
}

impl StopWitness {
    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn verify(
        &self,
        intent: &EffectIntent,
        record: &CutexSessionRecord,
        online: bool,
    ) -> Result<()> {
        let (expected, _) = change(intent)?;
        pa_self_effects::verify_bound_target(intent, record)?;
        require(record.durable_revision() == expected, "revision_conflict")?;
        require(
            record.runtime_generation == self.generation,
            "stale_runtime_generation",
        )?;
        if online {
            require(
                self.was_online
                    && !self.offline_proven
                    && self.runtime_claim == runtime_claim(record),
                "stale_runtime_generation",
            )?;
        }
        Ok(())
    }
}

fn runtime_claim(row: &CutexSessionRecord) -> String {
    crate::approvals::request_digest(&json!([
        row.runtime_backend,
        row.current_runtime_agent_id,
        row.runtime_pid,
        row.alden_pid,
        row.alden_session_name,
        row.app_server_runtime,
        row.pending_launch_id,
        row.app_server_launch_claim_id,
    ]))
}

fn saved_stop(db: &Connection, intent: &EffectIntent) -> Result<Option<StopWitness>> {
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT digest,body FROM pa_self_profile_stops WHERE action=?1",
            [intent.effect_action_id()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    row.map(|(digest, body)| {
        require(digest == intent.digest(), "action_conflict")?;
        Ok(serde_json::from_str(&body)?)
    })
    .transpose()
}

pub fn prepare_stop(
    store: &Store,
    intent: &EffectIntent,
    record: &CutexSessionRecord,
    online: bool,
) -> Result<StopWitness> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    self_actions::verify_effect_in(&tx, intent)?;
    tx.execute_batch(SCHEMA)?;
    if let Some(saved) = saved_stop(&tx, intent)? {
        saved.verify(intent, record, online)?;
        return Ok(saved);
    }
    require(
        !online || record.runtime_generation > 0,
        "stale_runtime_generation",
    )?;
    let witness = StopWitness {
        generation: record.runtime_generation,
        runtime_claim: runtime_claim(record),
        was_online: online,
        offline_proven: false,
    };
    witness.verify(intent, record, online)?;
    tx.execute(
        "INSERT INTO pa_self_profile_stops(action,digest,body) VALUES (?1,?2,?3)",
        params![
            intent.effect_action_id(),
            intent.digest(),
            serde_json::to_string(&witness)?
        ],
    )?;
    tx.commit()?;
    Ok(witness)
}

/// Called only after the host adapter proved the same occurrence is offline.
pub fn record_offline(
    store: &Store,
    intent: &EffectIntent,
    record: &CutexSessionRecord,
) -> Result<StopWitness> {
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    self_actions::verify_effect_in(&tx, intent)?;
    let mut witness = saved_stop(&tx, intent)?.ok_or_else(|| fault("action_conflict"))?;
    witness.verify(intent, record, false)?;
    if !witness.offline_proven {
        witness.offline_proven = true;
        tx.execute(
            "UPDATE pa_self_profile_stops SET body=?2 WHERE action=?1",
            params![intent.effect_action_id(), serde_json::to_string(&witness)?],
        )?;
        tx.commit()?;
    }
    Ok(witness)
}

/// Commit the normal Profile candidate under both the approved PA revision and
/// the session store CAS. A crash after session COMMIT is recovered by execute.
pub fn persist_candidate(
    store: &Store,
    intent: &EffectIntent,
    witness: &StopWitness,
    candidate: &CutexSessionStore,
    key: &str,
) -> Result<()> {
    let (expected, _) = change(intent)?;
    let record = candidate
        .sessions
        .get(key)
        .ok_or_else(|| fault("assistant_required"))?;
    pa_self_effects::verify_bound_target(intent, record)?;
    let profile = record
        .profile
        .as_deref()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| fault("action_conflict"))?;
    require(
        witness.offline_proven
            && Some(record.durable_revision()) == expected.checked_add(1)
            && record.runtime_generation == witness.generation
            && record.runtime_pid.is_none()
            && record.app_server_runtime.is_none()
            && record.alden_pid.is_none()
            && record.pending_launch_id.is_none()
            && record.app_server_launch_claim_id.is_none()
            && record.current_runtime_agent_id.is_none(),
        "confirmation_stale",
    )?;
    let result = json!({
        "cutexSessionId": record.cutex_session_id, "revision": record.durable_revision(),
        "configuredProfile": profile,
        "model": record.claude_session.as_ref().map(|session| &session.model),
        "reasoningEffort": Value::Null,
    });
    self_actions::apply_accepted(store, intent, |tx, row| {
        require(
            saved_stop(tx, intent)?.as_ref() == Some(witness),
            "action_conflict",
        )?;
        save_configured_profile(tx, row.clone(), profile)?;
        pa_self_effects::save_profile_candidate(candidate, key, intent, &result)?;
        Ok(result)
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_bus::model::AgentRegistrationClass;

    fn intent(record: &CutexSessionRecord, assistant: &str) -> EffectIntent {
        serde_json::from_value(json!({
            "target":{"assistantId":assistant,"sessionId":record.cutex_session_id,
                "instanceId":"fixture","actorSession":record.cutex_session_id,
                "nativeThreadId":record.app_server_thread_id()},
            "actionId":"profile","effectActionId":"pa-self-profile-fixture","digest":"exact",
            "expectedAssistantRevision":2,
            "source":{"origin":"ownerInstruction","sessionId":record.cutex_session_id,
                "inputId":"owner-input","turnId":"owner-turn"},
            "operation":{"kind":"profile","profile":"new-profile",
                "expectedSessionRevision":record.durable_revision()},
        }))
        .unwrap()
    }

    #[test]
    fn prepared_stop_replays_for_the_same_occurrence_and_fences_owner_edits() {
        let assistant = "pa-0123456789abcdef0123456789abcdef";
        let mut record = CutexSessionRecord::new(
            "cutex.profile-fixture".into(),
            Some("thread".into()),
            "private".into(),
            ".".into(),
            Some("old-profile".into()),
        )
        .unwrap();
        record.creation_action = Some(format!("human-agent:personal-assistant-{assistant}"));
        record.registration_class = AgentRegistrationClass::Persistent;
        record.agent_enabled = true;
        record.runtime_generation = 4;
        record.runtime_pid = Some(23);
        record.current_runtime_agent_id = Some("exact-runtime".into());
        let intent = intent(&record, assistant);
        let witness = StopWitness {
            generation: 4,
            runtime_claim: runtime_claim(&record),
            was_online: true,
            offline_proven: false,
        };
        witness.verify(&intent, &record, true).unwrap();
        let mut new_claim = record.clone();
        new_claim.runtime_pid = Some(24);
        assert!(witness.verify(&intent, &new_claim, true).is_err());
        crate::session::runtime_reconciliation::clear_runtime_fields(&mut record, false);
        witness.verify(&intent, &record, false).unwrap();
        assert!(witness.verify(&intent, &record, true).is_err());
        let mut relaunched = record.clone();
        relaunched.runtime_generation += 1;
        assert!(witness.verify(&intent, &relaunched, false).is_err());
        record.profile = Some("owner-edit".into());
        record.bump_durable_revision().unwrap();
        assert!(witness.verify(&intent, &record, false).is_err());
    }

    #[test]
    fn session_receipt_recovers_the_pa_commit_without_reapplying_profile() {
        const CASE: &str = "personal_assistants::self_profile::tests::session_receipt_recovers_the_pa_commit_without_reapplying_profile";
        const CHILD: &str = "CUTEX_PA_PROFILE_TEST_CHILD";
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

        use super::super::self_profile_settlement::{cancel_as_owner, complete_as_owner};
        use crate::{
            management::control_plane::HumanManagementPrincipal, personal_assistants::Config,
            session::store as sessions,
        };
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let pa = Store::open(&home.root().join("pa")).unwrap();
        let row = pa
            .begin(
                "owner",
                "fixture-pa",
                Config {
                    name: "Profile fixture".into(),
                    profile: "old-profile".into(),
                    home_instance_id: "fixture".into(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let session = "cutex.profile-recovery";
        let row = pa.bind(&row.id, session).unwrap();
        let db = pa.connection().unwrap();
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS pa_self_actions (
            actor TEXT NOT NULL, action TEXT NOT NULL, digest TEXT NOT NULL,
            state TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(actor,action));",
        )
        .unwrap();
        let mut record = CutexSessionRecord::new(
            session.into(),
            Some("thread".into()),
            "private".into(),
            ".".into(),
            Some("old-profile".into()),
        )
        .unwrap();
        record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
        record.registration_class = AgentRegistrationClass::Persistent;
        record.agent_enabled = true;
        record.runtime_generation = 4;
        let path = sessions::cutex_sessions_path().unwrap();
        sessions::with_locked_session_rows(&path, |rows| {
            rows.insert_session(session, record.clone());
            rows.commit()?;
            Ok(())
        })
        .unwrap();
        let action = intent(&record, &row.id);
        let accept = |action: &EffectIntent| {
            let outcome = SelfActionOutcome::Accepted {
                intent: action.clone(),
            };
            db.execute(
                "INSERT INTO pa_self_actions VALUES (?1,?2,?3,'accepted',?4)",
                params![
                    action.target().actor_session(),
                    action.action_id(),
                    action.digest(),
                    serde_json::to_string(&outcome).unwrap()
                ],
            )
            .unwrap();
        };
        let stop_and_commit = |action: &EffectIntent,
                               before: &CutexSessionRecord,
                               profile: &str| {
            prepare_stop(&pa, action, before, false).unwrap();
            record_offline(&pa, action, before).unwrap();
            let mut candidate = sessions::load_cutex_session_store().unwrap();
            let candidate_row = candidate.sessions.get_mut(session).unwrap();
            candidate_row.profile = Some(profile.into());
            candidate_row.bump_durable_revision().unwrap();
            let result = json!({
                "cutexSessionId":session, "revision":candidate_row.durable_revision(),
                "configuredProfile":profile,
            });
            // Inject the crash window between the session and PA commits.
            pa_self_effects::save_profile_candidate(&candidate, session, action, &result).unwrap();
        };
        accept(&action);
        stop_and_commit(&action, &record, "new-profile");
        assert_eq!(pa.get(&row.id).unwrap().config.profile, "old-profile");
        let applied = execute(&pa, &action, |_, _| {
            panic!("an exact receipt must skip the host")
        })
        .unwrap();
        assert_eq!(
            applied["receipt"]["result"]["configuredProfile"],
            "new-profile"
        );
        assert_eq!(pa.get(&row.id).unwrap().config.profile, "new-profile");

        let current = sessions::shared_session_row(session).unwrap().unwrap();
        let mut stale = serde_json::to_value(intent(&current, &row.id)).unwrap();
        stale["actionId"] = json!("profile-next");
        stale["effectActionId"] = json!("pa-self-profile-next");
        stale["digest"] = json!("next-digest");
        stale["operation"]["profile"] = json!("another-profile");
        stale["expectedAssistantRevision"] = json!(pa.get(&row.id).unwrap().revision);
        let stale: EffectIntent = serde_json::from_value(stale).unwrap();
        accept(&stale);
        stop_and_commit(&stale, &current, "another-profile");
        sessions::update_session_row(&path, session, |record| {
            record.profile = Some("owner-edit".into());
            record.codex_session_id = Some("replacement-thread".into());
            record.runtime_generation = 5;
            record.runtime_pid = Some(4242);
            record.bump_durable_revision()?;
            Ok(())
        })
        .unwrap();
        let mut edit_db = pa.connection().unwrap();
        let tx = edit_db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        let mut owner_pa = Store::read(&tx, &row.id).unwrap();
        owner_pa.config.name = "Owner edited PA".into();
        owner_pa.revision += 1;
        Store::save(&tx, &owner_pa).unwrap();
        tx.commit().unwrap();
        assert!(execute(&pa, &stale, |_, _| panic!("stale receipt cannot reapply")).is_err());
        assert_eq!(pa.get(&row.id).unwrap().config.profile, "new-profile");
        assert_eq!(
            sessions::shared_session_row(session)
                .unwrap()
                .unwrap()
                .profile
                .as_deref(),
            Some("owner-edit")
        );
        let owner_session = sessions::shared_session_row(session).unwrap().unwrap();
        let owner = HumanManagementPrincipal::authenticated();
        let owner_review = |action: &EffectIntent,
                            cancel,
                            pa_revision,
                            session_revision,
                            generation,
                            thread: Option<&str>| {
            let run = if cancel {
                cancel_as_owner
            } else {
                complete_as_owner
            };
            run(
                &pa,
                action,
                &owner,
                pa_revision,
                session_revision,
                generation,
                thread,
            )
        };
        let session_revision = owner_session.durable_revision();
        let thread = owner_session.app_server_thread_id();
        assert_eq!(
            owner_review(&stale, true, owner_pa.revision, session_revision, 5, thread)
                .unwrap_err()
                .to_string(),
            "assistant_profile_effect_applied"
        );

        db.execute_batch("CREATE TABLE IF NOT EXISTS pa_self_settlements (
            seq INTEGER PRIMARY KEY, assistant TEXT NOT NULL, actor TEXT NOT NULL, action TEXT NOT NULL,
            digest TEXT NOT NULL, step TEXT NOT NULL, body TEXT NOT NULL, receipt TEXT);").unwrap();
        for (step, choice, generation, thread) in [
            ("old-review", "complete", 4, "thread"),
            ("new-review", "complete", 5, "replacement-thread"),
        ] {
            db.execute("INSERT INTO pa_self_settlements(assistant,actor,action,digest,step,body) VALUES(?1,?2,?3,?4,?4,?5)",
                params![row.id, session, stale.action_id(), step, json!({
                    "intent":stale,"request":{"choice":{"kind":choice},"expectedAssistantRevision":owner_pa.revision,
                        "expectedSessionRevision":session_revision,"expectedRuntimeGeneration":generation},
                    "step":step,"nativeThread":thread,"startedAt":"fixture",
                }).to_string()]).unwrap();
        }
        assert_eq!(
            owner_review(
                &stale,
                false,
                owner_pa.revision,
                session_revision,
                4,
                Some("thread")
            )
            .unwrap_err()
            .to_string(),
            "owner_settlement_stale"
        );
        let original_receipt = pa_self_effects::lookup_profile(&stale).unwrap().unwrap();
        let completed = owner_review(
            &stale,
            false,
            owner_pa.revision,
            session_revision,
            5,
            thread,
        )
        .unwrap();
        let result = serde_json::to_value(&completed).unwrap()["receipt"]["result"].clone();
        assert_eq!(result["outcome"], "completed");
        assert_eq!(result["configuredProfile"], "owner-edit");
        assert_eq!(result["originalConfiguredProfile"], "another-profile");
        assert_eq!(
            pa_self_effects::lookup_profile(&stale).unwrap(),
            Some(original_receipt)
        );
        let synced_pa = pa.get(&row.id).unwrap();
        assert_eq!(synced_pa.config.profile, "owner-edit");
        assert_eq!(synced_pa.config.name, owner_pa.config.name);
        assert_eq!(synced_pa.revision, owner_pa.revision + 1);
        assert_eq!(
            sessions::shared_session_row(session).unwrap().unwrap(),
            owner_session
        );

        let mut next = serde_json::to_value(intent(&owner_session, &row.id)).unwrap();
        next["actionId"] = json!("profile-cancel");
        next["effectActionId"] = json!("pa-self-profile-cancel");
        next["digest"] = json!("cancel-digest");
        next["expectedAssistantRevision"] = json!(synced_pa.revision);
        let next: EffectIntent = serde_json::from_value(next).unwrap();
        accept(&next);
        prepare_stop(&pa, &next, &owner_session, true).unwrap();
        sessions::update_session_row(&path, session, |record| {
            crate::session::runtime_reconciliation::clear_runtime_fields(record, false);
            Ok(())
        })
        .unwrap();
        let offline = sessions::shared_session_row(session).unwrap().unwrap();
        record_offline(&pa, &next, &offline).unwrap();
        sessions::update_session_row(&path, session, |record| {
            record.profile = Some("owner-newer".into());
            record.codex_session_id = Some("another-thread".into());
            record.runtime_generation = 6;
            record.runtime_pid = Some(4343);
            record.bump_durable_revision()?;
            Ok(())
        })
        .unwrap();
        let current = sessions::shared_session_row(session).unwrap().unwrap();
        let fresh = current.durable_revision();
        let thread = current.app_server_thread_id();
        assert_eq!(
            owner_review(&next, false, synced_pa.revision, fresh, 6, thread)
                .unwrap_err()
                .to_string(),
            "assistant_profile_effect_missing"
        );
        let cancelled = owner_review(&next, true, synced_pa.revision, fresh, 6, thread).unwrap();
        assert_eq!(
            serde_json::to_value(&cancelled).unwrap()["receipt"]["result"]["outcome"],
            "cancelled"
        );
        assert_eq!(
            owner_review(&next, true, synced_pa.revision, fresh, 6, thread).unwrap(),
            cancelled
        );
        assert!(pa_self_effects::lookup_profile(&next).unwrap().is_none());
        assert_eq!(pa.get(&row.id).unwrap(), synced_pa);
        assert_eq!(
            sessions::shared_session_row(session).unwrap().unwrap(),
            current
        );
        assert_eq!(
            execute(&pa, &action, |_, _| panic!("completed receipt is exact")).unwrap(),
            applied
        );
        sessions::close_session_store(&path);
    }
}
