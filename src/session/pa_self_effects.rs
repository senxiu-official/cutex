//! Session-owned Personal Assistant effects and their atomic replay receipts.
use super::{
    metadata::{
        apply_session_metadata_patch, metadata_patch_fence_holds, note_session_metadata_changes,
    },
    model::{CutexSessionRecord, CutexSessionStore},
    store::{self, PaSelfEffectReceipts},
};
use crate::agent_bus::model::AgentRegistrationClass;
use crate::personal_assistants::{
    self_actions::{self, EffectIntent, Operation},
    Fault, Store,
};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaSelfEffectReceipt {
    intent: EffectIntent,
    result: Value,
}

impl PaSelfEffectReceipt {
    fn replay(&self, intent: &EffectIntent) -> Result<Value> {
        ensure!(&self.intent == intent, Fault("action_conflict"));
        let mut result = self.result.clone();
        if let Some(object) = result.as_object_mut() { object.remove("note"); }
        Ok(result)
    }
}

enum SessionEffect {
    Avatar { expected: u64, patch: Value },
    MemoryInjection { expected: u64, enabled: bool },
}

impl SessionEffect {
    fn from_intent(intent: &EffectIntent) -> Result<Self> {
        Ok(match intent.operation()? {
            Operation::Avatar {
                expected_session_revision: expected,
                avatar,
                mode,
            } => {
                let mut patch = json!({"expectedRevision": expected, "avatar": avatar});
                if let Some(mode) = mode {
                    patch["avatarMode"] = json!(mode);
                }
                Self::Avatar { expected, patch }
            }
            Operation::MemoryInjection {
                expected_session_revision: expected,
                enabled,
            } => Self::MemoryInjection { expected, enabled },
            _ => return Err(Fault("invalid_arguments").into()),
        })
    }

    fn apply(self, record: &mut CutexSessionRecord) -> Result<Value> {
        match self {
            Self::Avatar { expected, patch } => {
                ensure!(
                    metadata_patch_fence_holds(record, expected, &patch),
                    Fault("revision_conflict")
                );
                let before = record.clone();
                apply_session_metadata_patch(record, &patch)
                    .map_err(|_| Fault("invalid_arguments"))?;
                record.bump_durable_revision()?;
                note_session_metadata_changes(&before, record);
                Ok(json!({
                    "cutexSessionId": record.cutex_session_id,
                    "displayName": super::metadata::cutex_session_presented_name(record),
                    "displayNameOverride": record.display_name_override,
                    "avatar": record.avatar,
                    "avatarPicture": crate::session::model::session_avatar_picture(record),
                    "avatarMode": record.avatar_mode,
                    "badge": record.badge,
                    "revision": record.durable_revision(),
                }))
            }
            Self::MemoryInjection { expected, enabled } => {
                ensure!(
                    record.durable_revision() == expected,
                    Fault("revision_conflict")
                );
                record.memory_injection = enabled;
                record.bump_durable_revision()?;
                Ok(json!({
                    "cutexSessionId": record.cutex_session_id,
                    "memoryInjection": record.memory_injection,
                    "revision": record.durable_revision(),
                }))
            }
        }
    }
}

/// Read only the exact session receipt. The caller owns PA action settlement.
pub fn lookup(intent: &EffectIntent) -> Result<Option<Value>> {
    SessionEffect::from_intent(intent)?;
    lookup_at(&store::cutex_sessions_path()?, intent)
}

pub fn lookup_profile(intent: &EffectIntent) -> Result<Option<Value>> {
    crate::personal_assistants::self_profile::change(intent)?;
    lookup_at(&store::cutex_sessions_path()?, intent)
}

pub(crate) fn lookup_runtime(intent: &EffectIntent) -> Result<Option<Value>> {
    ensure!(
        matches!(intent.operation()?, Operation::Runtime { .. }),
        Fault("invalid_arguments")
    );
    lookup_at(&store::cutex_sessions_path()?, intent)
}

/// The PA configuration transaction holds the exact prepared transition and
/// accepted effect through this call. Keep the session effect and receipt atomic.
pub(crate) fn execute_runtime(
    proof: crate::personal_assistants::self_runtime::RuntimeWrite<'_>,
) -> Result<Value> {
    use crate::personal_assistants::runtime_policy;
    let (intent, row, expected_generation) = proof.parts();
    let Operation::Runtime {
        policy,
        expected_session_revision,
    } = intent.operation()?
    else {
        return Err(Fault("invalid_arguments").into());
    };
    let path = store::cutex_sessions_path()?;
    if let Some(result) = lookup_at(&path, intent)? {
        return Ok(result);
    }
    let session = intent.target().session_id();
    let (session_key, observed) =
        store::load_session_row(&path, session)?.ok_or(Fault("assistant_required"))?;
    check_runtime_write(
        intent,
        &observed,
        expected_session_revision,
        expected_generation,
    )?;
    let enable_memory = runtime_policy::migrate_owner_runtime_memory(row)?;
    store::with_locked_session_rows(&path, |rows| {
        let key = intent.effect_action_id();
        if let Some(receipt) = rows.receipt::<PaSelfEffectReceipts>(key) {
            return receipt.replay(intent);
        }
        let record = rows
            .session_mut(&session_key)
            .ok_or(Fault("assistant_required"))?;
        check_runtime_write(
            intent,
            record,
            expected_session_revision,
            expected_generation,
        )?;
        runtime_policy::apply_session_policy(record, &policy, enable_memory)?;
        record.updated_at = chrono::Utc::now().to_rfc3339();
        let result = json!({
            "cutexSessionId": session,
            "revision": record.durable_revision(),
            "permissionMode": policy.initial_permission_mode,
        });
        rows.preserve_unmodified_json(&session_key);
        rows.insert_receipt::<PaSelfEffectReceipts>(
            key,
            PaSelfEffectReceipt {
                intent: intent.clone(),
                result: result.clone(),
            },
        );
        rows.commit()?;
        Ok(result)
    })
}

fn check_runtime_write(
    intent: &EffectIntent,
    record: &CutexSessionRecord,
    revision: u64,
    generation: u64,
) -> Result<()> {
    verify_bound_target(intent, record)?;
    ensure!(
        record.durable_revision() == revision,
        Fault("revision_conflict")
    );
    ensure!(
        record.runtime_generation == generation,
        Fault("stale_runtime_generation")
    );
    ensure!(
        !crate::personal_assistants::self_runtime::has_runtime_claim(record),
        Fault("assistant_runtime_stop_required")
    );
    ensure!(
        crate::personal_assistants::runtime_policy::pin_supported(record),
        Fault("assistant_runtime_agent_upgrade_required")
    );
    Ok(())
}

/// Persist a candidate already produced by the normal Profile mutation core.
/// The caller holds the PA write fence and the session's input lane.
pub(crate) fn save_profile_candidate(
    candidate: &CutexSessionStore,
    key: &str,
    intent: &EffectIntent,
    result: &Value,
) -> Result<()> {
    let mut candidate = candidate.clone();
    ensure!(
        !candidate
            .pa_self_effect_receipts
            .contains_key(intent.effect_action_id()),
        Fault("action_conflict")
    );
    candidate.pa_self_effect_receipts.insert(
        intent.effect_action_id().into(),
        PaSelfEffectReceipt {
            intent: intent.clone(),
            result: result.clone(),
        },
    );
    store::save_cutex_session_store(&candidate)?;
    // Session and receipt are already durable. A mirror failure can be repaired
    // by the normal IM reconciliation without replaying the Profile effect.
    if let Err(error) = super::im_bridge::persist_cutex_session_im_record(&candidate, key) {
        eprintln!(
            "PA Profile IM projection for {}: {error:#}",
            intent.target().session_id()
        );
    }
    Ok(())
}

fn lookup_at(path: &Path, intent: &EffectIntent) -> Result<Option<Value>> {
    store::pa_self_effect_receipt_at(path, intent.effect_action_id())?
        .map(|receipt| receipt.replay(intent))
        .transpose()
}

/// Apply the accepted, frozen action or recover its exact terminal session result.
pub fn execute(pa: &Store, intent: &EffectIntent) -> Result<Value> {
    execute_at(&store::cutex_sessions_path()?, pa, intent)
}

fn execute_at(path: &Path, pa: &Store, intent: &EffectIntent) -> Result<Value> {
    let effect = SessionEffect::from_intent(intent)?;
    let target = intent.target();
    let session = target.session_id();
    let receipt_key = intent.effect_action_id();
    if let Some(replayed) = lookup_at(path, intent)? {
        return Ok(replayed);
    }
    ensure!(
        target.actor_session() == session && intent.source().session_id() == session,
        Fault("owner_instruction_required")
    );
    let id = target.assistant_id();
    ensure!(
        id.strip_prefix("pa-").is_some_and(
            |suffix| suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
        ),
        Fault("assistant_required")
    );
    let _provisioning = pa.provisioning_lock(id)?;
    if let Some(replayed) = lookup_at(path, intent)? {
        return Ok(replayed);
    }
    // Runtime reconfiguration holds the same PA write fence before taking
    // the global session store lock. Keep that order across assistants.
    self_actions::with_verified_effect(pa, intent, |_| {
        store::with_locked_session_rows(path, |rows| {
            if let Some(receipt) = rows.receipt::<PaSelfEffectReceipts>(receipt_key) {
                return receipt.replay(intent);
            }
            let key = if rows.session(session).is_some() {
                session.to_string()
            } else {
                store::load_session_row(path, session)?
                    .map(|(key, _)| key)
                    .ok_or(Fault("assistant_required"))?
            };
            let record = rows.session_mut(&key).ok_or(Fault("assistant_required"))?;
            verify_bound_target(intent, record)?;
            let result = effect.apply(record)?;
            record.updated_at = chrono::Utc::now().to_rfc3339();
            rows.preserve_unmodified_json(&key);
            rows.insert_receipt::<PaSelfEffectReceipts>(
                receipt_key,
                PaSelfEffectReceipt {
                    intent: intent.clone(),
                    result: result.clone(),
                },
            );
            rows.commit()?;
            Ok(result)
        })
    })
}

pub(crate) fn verify_bound_target(
    intent: &EffectIntent,
    record: &CutexSessionRecord,
) -> Result<()> {
    let target = intent.target();
    ensure!(
        record.cutex_session_id == target.session_id()
            && record.is_active()
            && record.retired_at.is_none()
            && record.agent_enabled
            && record.registration_class == AgentRegistrationClass::Persistent
            && record
                .creation_action
                .as_deref()
                .and_then(|action| action.strip_prefix("human-agent:personal-assistant-"))
                == Some(target.assistant_id())
            && target.native_thread_id().is_some()
            && target.native_thread_id() == record.app_server_thread_id(),
        Fault("confirmation_stale")
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::personal_assistants::{Assistant, Config};
    use rusqlite::{params, Connection};

    const SESSION: &str = "cutex.pa-self-effect";
    const THREAD: &str = "native-self-effect";

    fn intent(row: &Assistant, action: &str, operation: Value) -> Value {
        json!({
            "target": {
                "assistantId": row.id,
                "sessionId": SESSION,
                "instanceId": row.config.home_instance_id,
                "actorSession": SESSION,
                "nativeThreadId": THREAD,
            },
            "actionId": action,
            "effectActionId": format!("pa-self-{action}"),
            "digest": format!("digest-{action}"),
            "expectedAssistantRevision": row.revision,
            "source": {
                "origin": "ownerInstruction", "sessionId": SESSION,
                "inputId": "original", "turnId": "owner-turn", "runtimeGeneration": 2,
            },
            "operation": operation,
        })
    }

    fn accept(db: &Connection, input: Value) -> EffectIntent {
        let intent: EffectIntent = serde_json::from_value(input).unwrap();
        let frozen = self_actions::SelfActionOutcome::Accepted {
            intent: intent.clone(),
        };
        db.execute(
            "INSERT INTO pa_self_actions(actor,action,digest,state,body)
             VALUES (?1,?2,?3,'accepted',?4)",
            params![
                intent.target().actor_session(),
                intent.action_id(),
                intent.digest(),
                serde_json::to_string(&frozen).unwrap(),
            ],
        )
        .unwrap();
        intent
    }

    fn refusal(result: Result<Value>) -> &'static str {
        result.unwrap_err().downcast_ref::<Fault>().unwrap().0
    }

    #[test]
    fn session_effects_replay_after_crash_and_respect_owner_edits_and_binding() {
        let home = std::env::temp_dir().join(format!("cutex-pa-effect-{}", uuid::Uuid::new_v4()));
        let pa_root = home.join("pa");
        let pa = Store::open(&pa_root).unwrap();
        let row = pa
            .begin(
                "owner",
                "create",
                Config {
                    name: "Effect fixture".into(),
                    profile: "fixture".into(),
                    home_instance_id: "fixture".into(),
                    project_ids: Default::default(),
                },
                |_| Ok(()),
            )
            .unwrap();
        let row = pa.bind(&row.id, SESSION).unwrap();
        let pa_db = Connection::open(pa_root.join("assistants-v1.sqlite3")).unwrap();
        pa_db
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS pa_self_actions (
             actor TEXT NOT NULL, action TEXT NOT NULL, digest TEXT NOT NULL,
             state TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(actor,action))",
            )
            .unwrap();

        let path = home.join("cutex-sessions.json");
        let mut record = CutexSessionRecord::new(
            SESSION.into(),
            Some(THREAD.into()),
            "fixture".into(),
            ".".into(),
            None,
        )
        .unwrap();
        record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
        record.agent_enabled = true;
        record.runtime_generation = 4;
        record.registration_class = AgentRegistrationClass::Persistent;
        let before = record.durable_revision();
        record.metadata_changes = Some(crate::session::model::CutexSessionMetadataChanges::since(
            before,
        ));
        store::with_locked_session_rows(&path, |rows| {
            rows.insert_session(SESSION, record);
            rows.commit()?;
            Ok(())
        })
        .unwrap();
        let snapshot = || store::load_session_row(&path, SESSION).unwrap().unwrap().1;
        let avatar_intent = |action, expected| {
            intent(
                &row,
                action,
                json!({
                    "kind": "avatar", "expectedSessionRevision": expected, "mode": "fixed",
                    "avatar": { "kind": "emoji", "value": "👋", "color": "#40C057" },
                }),
            )
        };
        let memory_intent = |action, expected| {
            intent(
                &row,
                action,
                json!({
                    "kind": "memoryInjection", "expectedSessionRevision": expected, "enabled": false,
                }),
            )
        };

        // Unrelated owner metadata may advance the session before the avatar write.
        store::update_session_row(&path, SESSION, |record| {
            let original = record.clone();
            record.note = Some("owner note".into());
            record.bump_durable_revision()?;
            note_session_metadata_changes(&original, record);
            Ok(())
        })
        .unwrap();
        let avatar = accept(&pa_db, avatar_intent("avatar", before));
        let original_avatar = execute_at(&path, &pa, &avatar).unwrap();
        assert_eq!(original_avatar["avatar"]["color"], "#40c057");
        assert_eq!(snapshot().note.as_deref(), Some("owner note"));
        assert_eq!(snapshot().runtime_generation, 4);

        let stale = accept(&pa_db, avatar_intent("stale-avatar", before));
        assert_eq!(refusal(execute_at(&path, &pa, &stale)), "revision_conflict");
        assert!(
            store::pa_self_effect_receipt_at(&path, stale.effect_action_id())
                .unwrap()
                .is_none()
        );

        let stale_memory = accept(&pa_db, memory_intent("stale-memory", before));
        assert_eq!(
            refusal(execute_at(&path, &pa, &stale_memory)),
            "revision_conflict"
        );
        assert!(snapshot().memory_injection);
        let memory = accept(
            &pa_db,
            memory_intent("memory", snapshot().durable_revision()),
        );
        let original_memory = execute_at(&path, &pa, &memory).unwrap();
        assert!(!snapshot().memory_injection);
        assert_eq!(snapshot().runtime_generation, 4);
        let mut unrelated = memory_intent("foreign", snapshot().durable_revision());
        unrelated["source"]["sessionId"] = json!("cutex.foreign");
        let foreign = accept(&pa_db, unrelated);
        assert_eq!(
            refusal(execute_at(&path, &pa, &foreign)),
            "owner_instruction_required"
        );
        let mut other_actor = memory_intent("other-actor", snapshot().durable_revision());
        other_actor["target"]["actorSession"] = json!("cutex.foreign");
        let other_actor = accept(&pa_db, other_actor);
        assert_eq!(
            refusal(execute_at(&path, &pa, &other_actor)),
            "owner_instruction_required"
        );
        let mut wrong_thread = memory_intent("wrong-thread", snapshot().durable_revision());
        wrong_thread["target"]["nativeThreadId"] = json!("different thread");
        let wrong_thread = accept(&pa_db, wrong_thread);
        assert_eq!(
            refusal(execute_at(&path, &pa, &wrong_thread)),
            "confirmation_stale"
        );
        let mut stale_pa = memory_intent("stale-pa", snapshot().durable_revision());
        stale_pa["expectedAssistantRevision"] = json!(row.revision + 1);
        let stale_pa = accept(&pa_db, stale_pa);
        assert_eq!(
            refusal(execute_at(&path, &pa, &stale_pa)),
            "confirmation_stale"
        );
        let profile = accept(
            &pa_db,
            intent(
                &row,
                "profile",
                json!({
                    "kind":"profile", "expectedSessionRevision":snapshot().durable_revision(),
                    "profile":"other",
                }),
            ),
        );
        assert_eq!(
            refusal(execute_at(&path, &pa, &profile)),
            "invalid_arguments"
        );

        // Simulate the crash window with the PA journal still Accepted. A
        // subsequent owner edit must win and the exact effect must still replay.
        store::update_session_row(&path, SESSION, |record| {
            let original = record.clone();
            apply_session_metadata_patch(record, &json!({"avatar": null}))?;
            record.memory_injection = true;
            record.bump_durable_revision()?;
            note_session_metadata_changes(&original, record);
            Ok(())
        })
        .unwrap();
        store::close_session_store(&path);
        let after_owner_edit = snapshot();
        assert_eq!(execute_at(&path, &pa, &avatar).unwrap(), original_avatar);
        assert_eq!(execute_at(&path, &pa, &memory).unwrap(), original_memory);
        let mut changed = memory_intent("memory", after_owner_edit.durable_revision());
        changed["source"]["inputId"] = json!("different");
        let changed: EffectIntent = serde_json::from_value(changed).unwrap();
        assert_eq!(refusal(execute_at(&path, &pa, &changed)), "action_conflict");
        assert_eq!(snapshot(), after_owner_edit);
        assert!(after_owner_edit.avatar.is_none() && after_owner_edit.memory_injection);
        drop(pa_db);
        store::close_session_store(&path);
        std::fs::remove_dir_all(home).unwrap();
    }
}
