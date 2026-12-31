//! Owner settlement of a prepared PA runtime change without a session write.
use super::{
    fault, require,
    self_actions::{self, ActionTarget, EffectIntent, Operation, SelfActionOutcome},
    Assistant, Store,
};
use crate::{
    agent_bus::model::AgentRegistrationClass,
    management::{control_plane::HumanManagementPrincipal, v2::user_input::session_input_lock},
    session::{pa_self_effects, service::cutex_session_key_for_user_id, store as sessions},
};
use anyhow::Result;
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde_json::json;

fn matches_target(row: &Assistant, target: &ActionTarget) -> bool {
    row.id == target.assistant_id()
        && row.session_id.as_deref() == Some(target.session_id())
        && row.config.home_instance_id == target.instance_id()
}

pub(crate) fn cancel_as_owner(
    store: &Store,
    intent: &EffectIntent,
    owner: &HumanManagementPrincipal,
    expected_assistant_revision: u64,
    expected_session_revision: u64,
    expected_runtime_generation: u64,
    expected_native_thread_id: Option<&str>,
) -> Result<SelfActionOutcome> {
    let Operation::Runtime { policy, .. } = intent.operation()? else {
        return Err(fault("invalid_arguments"));
    };
    let target = intent.target();
    let actor = target.actor_session();
    let assistant = target.assistant_id();
    let action = intent.action_id();
    let effect = intent.effect_action_id();
    require(
        actor == target.session_id()
            && intent.source().session_id() == target.session_id()
            && assistant.strip_prefix("pa-").is_some_and(|suffix| {
                suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
            }),
        "action_conflict",
    )?;
    let settlement_digest = crate::approvals::request_digest(&json!([
        "ownerRuntimeCancellation",
        intent,
        expected_assistant_revision,
        expected_session_revision,
        expected_runtime_generation,
        expected_native_thread_id,
    ]));
    let _provisioning = store.provisioning_lock(assistant)?;
    let lane = session_input_lock(target.session_id())?;
    let _reservation = lane.reserve()?;
    let mut db = store.connection()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    super::self_settlement::ensure_runtime_cancel_plan(
        &tx,
        intent,
        expected_assistant_revision,
        expected_session_revision,
        expected_runtime_generation,
        expected_native_thread_id,
    )?;
    match self_actions::prior(&tx, actor, action, intent.digest())? {
        Some(SelfActionOutcome::Accepted { intent: stored }) if &stored == intent => {}
        Some(SelfActionOutcome::Applied { receipt })
            if &receipt.target == target && &receipt.source == intent.source() =>
        {
            require(
                receipt.result["outcome"] == "cancelled",
                "assistant_runtime_effect_applied",
            )?;
            require(
                receipt.result["settlementDigest"] == settlement_digest,
                "action_conflict",
            )?;
            return Ok(SelfActionOutcome::Applied { receipt });
        }
        _ => return Err(fault("action_conflict")),
    }
    let path = sessions::cutex_sessions_path()?;
    let outcome = sessions::with_locked_session_rows(&path, |rows| {
        // Once the exact session effect has committed, the saved intent can
        // finish it. Cancellation is only for an uncommitted session effect.
        require(
            pa_self_effects::lookup_runtime(intent)?.is_none(),
            "assistant_runtime_effect_applied",
        )?;
        let key = cutex_session_key_for_user_id(rows.committed(), target.session_id())
            .ok_or_else(|| fault("assistant_required"))?;
        let record = rows
            .session(&key)
            .ok_or_else(|| fault("assistant_required"))?;
        // The old thread remains part of the original intent and its receipt.
        // This cancellation only changes PA metadata, so fence the current
        // occurrence of the same durable Agent even after a thread change.
        require(
            record.cutex_session_id == target.session_id()
                && record.is_active()
                && record.retired_at.is_none()
                && record.agent_enabled
                && record.registration_class == AgentRegistrationClass::Persistent
                && record
                    .creation_action
                    .as_deref()
                    .and_then(|action| action.strip_prefix("human-agent:personal-assistant-"))
                    == Some(assistant),
            "binding_conflict",
        )?;
        require(
            record.durable_revision() == expected_session_revision,
            "revision_conflict",
        )?;
        require(
            record.runtime_generation == expected_runtime_generation,
            "stale_runtime_generation",
        )?;
        require(
            record.app_server_thread_id() == expected_native_thread_id,
            "confirmation_stale",
        )?;

        let mut row = Store::read(&tx, assistant)?;
        require(matches_target(&row, target), "binding_conflict")?;
        require(
            row.revision == expected_assistant_revision,
            "revision_conflict",
        )?;
        require(
            row.runtime_transition
                .as_ref()
                .is_some_and(|claim| claim.action == effect),
            "assistant_runtime_migration_pending",
        )?;
        let journal_digest: Option<String> = tx
            .query_row(
                "SELECT digest FROM pa_self_runtime_stops WHERE action=?1",
                [effect],
                |row| row.get(0),
            )
            .optional()?;
        require(
            journal_digest.as_deref() == Some(intent.digest()),
            "action_conflict",
        )?;
        let original_revision = intent.expected_assistant_revision();
        let (before, prepared) = Store::runtime_configuration_audit(
            &tx,
            assistant,
            actor,
            effect,
            original_revision,
            &policy,
        )?;
        require(
            matches_target(&before, target)
                && matches_target(&prepared, target)
                && before.revision == original_revision
                && before.runtime_transition.is_none()
                && original_revision.checked_add(1) == Some(prepared.revision)
                && prepared.revision <= row.revision
                && prepared.runtime_policy.as_ref() == Some(&policy)
                && row.runtime_policy == prepared.runtime_policy
                && row.runtime_transition == prepared.runtime_transition
                && prepared
                    .runtime_transition
                    .as_ref()
                    .is_some_and(|claim| claim.from_legacy == before.runtime_policy.is_none()),
            "action_conflict",
        )?;

        row.runtime_policy = before.runtime_policy;
        row.runtime_transition = None;
        row.revision = row
            .revision
            .checked_add(1)
            .filter(|revision| *revision <= crate::role_revision::MAX_JSON_SAFE_INTEGER)
            .ok_or_else(|| fault("revision_conflict"))?;
        Store::save(&tx, &row)?;
        Store::audit_owner_runtime_cancellation(
            &tx,
            assistant,
            &format!("runtime-cancel-{settlement_digest}"),
            &json!({"operation":"runtime","actionId":action,"effectActionId":effect,"digest":intent.digest(),
                "outcome":"cancelled","cutexSessionId":target.session_id(),
                "assistantRevision":row.revision,"sessionRevision":expected_session_revision,
                "runtimeGeneration":expected_runtime_generation,"nativeThreadId":expected_native_thread_id}),
        )?;
        let outcome = self_actions::finish_effect_as_owner_in(
            &tx,
            intent,
            json!({
                "outcome":"cancelled","settledBy":"owner","settlementDigest":settlement_digest,
                "cutexSessionId":target.session_id(),"assistantRevision":row.revision,
                "revision":expected_session_revision,
            }),
            owner,
        )?;
        // Keep the session version and absence of its receipt fenced until
        // both the restored PA row and the terminal action are durable.
        tx.commit()?;
        Ok(outcome)
    })?;
    self_actions::publish(store, assistant);
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        personal_assistants::{
            runtime_policy::{AgentRuntime, PermissionMode},
            Config, Update,
        },
        session::{
            model::{CutexSessionRecord, CutexSessionRuntimeBackend},
            store::PaSelfEffectReceipts,
        },
    };
    use serde_json::Value;
    use std::path::Path;

    fn prepared(
        store: &Store,
        path: &Path,
        session: &str,
        fixture: &Path,
    ) -> (Assistant, Assistant, EffectIntent, u64) {
        let before = store
            .begin_agent(
                "owner",
                session,
                Config {
                    name: format!("Runtime cancel {session}"),
                    profile: "fixture".into(),
                    home_instance_id: "fixture".into(),
                    project_ids: Default::default(),
                },
                Some(PermissionMode::FullAccess),
                |_| Ok(()),
            )
            .unwrap();
        let before = store.bind(&before.id, session).unwrap();
        let mut record = CutexSessionRecord::new(
            session.into(),
            None,
            "private".into(),
            ".".into(),
            Some("fixture".into()),
        )
        .unwrap();
        record.creation_action = Some(format!("human-agent:personal-assistant-{}", before.id));
        record.registration_class = AgentRegistrationClass::Persistent;
        record.agent_enabled = true;
        record.runtime_generation = 4;
        record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        record.claude_session = Some(serde_json::from_value(json!({
            "deployment":{"python":fixture.join("executable"),"adapter_source":fixture,
                "claude_cli":fixture.join("executable"),"claude_home":fixture,"tui_binary":fixture.join("executable")},
            "thread_id":"exact-thread","state_dir":fixture,"model":"fixture",
            "initial_permission_mode":"bypassPermissions",
        })).unwrap());
        let revision = record.durable_revision();
        sessions::with_locked_session_rows(path, |rows| {
            rows.insert_session(session, record);
            rows.commit()?;
            Ok(())
        })
        .unwrap();
        let policy = AgentRuntime::new(PermissionMode::Auto);
        let intent: EffectIntent = serde_json::from_value(json!({
            "target":{"assistantId":before.id,"sessionId":session,"instanceId":"fixture",
                "actorSession":session,"nativeThreadId":"exact-thread"},
            "actionId":"runtime","effectActionId":format!("pa-self-runtime-{session}"),"digest":"exact",
            "expectedAssistantRevision":before.revision,
            "source":{"origin":"ownerInstruction","sessionId":session,"inputId":"input","turnId":"turn"},
            "operation":{"kind":"runtime","policy":policy,"expectedSessionRevision":revision},
        })).unwrap();
        let db = store.connection().unwrap();
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS pa_self_actions (
            actor TEXT NOT NULL, action TEXT NOT NULL, digest TEXT NOT NULL,
            state TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY(actor,action));
            CREATE TABLE IF NOT EXISTS pa_self_runtime_stops (
            action TEXT PRIMARY KEY, digest TEXT NOT NULL, body TEXT NOT NULL) WITHOUT ROWID;",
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
                .unwrap(),
            ],
        )
        .unwrap();
        db.execute(
            "INSERT INTO pa_self_runtime_stops VALUES(?1,?2,?3)",
            params![
                intent.effect_action_id(),
                intent.digest(),
                json!({"generation":4,"claim":null,"offline":true}).to_string(),
            ],
        )
        .unwrap();
        let staged = store
            .prepare_configuration(
                session,
                &before.id,
                intent.effect_action_id(),
                before.revision,
                &Update::Runtime { policy },
                None,
                |_| Ok(()),
                |tx| self_actions::verify_effect_in(tx, &intent).map(drop),
            )
            .unwrap();
        (before, staged, intent, revision)
    }

    #[test]
    fn owner_cancels_only_the_exact_uncommitted_runtime_change() {
        const CASE: &str = "personal_assistants::self_runtime_settlement::tests::owner_cancels_only_the_exact_uncommitted_runtime_change";
        const CHILD: &str = "CUTEX_PA_RUNTIME_CANCEL_TEST_CHILD";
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
        let path = sessions::cutex_sessions_path().unwrap();
        let owner = HumanManagementPrincipal::authenticated();
        let cancel = |intent: &EffectIntent,
                      assistant_revision,
                      session_revision,
                      generation,
                      thread: Option<&str>| {
            cancel_as_owner(
                &store,
                intent,
                &owner,
                assistant_revision,
                session_revision,
                generation,
                thread,
            )
        };
        let session = "cutex.runtime-cancel";
        let (before, staged, intent, revision) = prepared(&store, &path, session, &fixture);
        let thread = Some("replacement-thread");
        let current_revision = sessions::update_session_row(&path, session, |record| {
            let claude = record.claude_session.as_mut().unwrap();
            claude.thread_id = "replacement-thread".into();
            claude.initial_permission_mode = Some("plan".into());
            record.runtime_generation = 5;
            record.runtime_pid = Some(4242);
            record.memory_injection = false;
            record.bump_durable_revision()?;
            Ok(record.durable_revision())
        })
        .unwrap()
        .unwrap();
        let current = sessions::load_session_row(&path, session)
            .unwrap()
            .unwrap()
            .1;
        assert_eq!(
            cancel(&intent, staged.revision, revision, 5, thread)
                .unwrap_err()
                .to_string(),
            "revision_conflict"
        );
        assert_eq!(
            cancel(&intent, before.revision, current_revision, 5, thread)
                .unwrap_err()
                .to_string(),
            "revision_conflict"
        );
        assert_eq!(
            cancel(&intent, staged.revision, current_revision, 4, thread)
                .unwrap_err()
                .to_string(),
            "stale_runtime_generation"
        );
        assert_eq!(
            cancel(
                &intent,
                staged.revision,
                current_revision,
                5,
                Some("exact-thread")
            )
            .unwrap_err()
            .to_string(),
            "confirmation_stale"
        );
        for (path, value) in [
            ("/target/nativeThreadId", "wrong-thread"),
            ("/actionId", "wrong-action"),
            ("/digest", "wrong-digest"),
        ] {
            let mut wrong = serde_json::to_value(&intent).unwrap();
            *wrong.pointer_mut(path).unwrap() = json!(value);
            let forged = serde_json::from_value(wrong).unwrap();
            assert_eq!(
                cancel(&forged, staged.revision, current_revision, 5, thread)
                    .unwrap_err()
                    .to_string(),
                "action_conflict"
            );
        }
        let result = cancel(&intent, staged.revision, current_revision, 5, thread).unwrap();
        assert_eq!(
            result,
            cancel(&intent, staged.revision, current_revision, 5, thread).unwrap()
        );
        let replay: SelfActionOutcome = serde_json::from_value(
            super::super::self_runtime::execute(&store, &intent, |_, _| {
                panic!("cancelled effect stopped a runtime")
            })
            .unwrap(),
        )
        .unwrap();
        assert_eq!(result, replay);
        let SelfActionOutcome::Applied { receipt } = result else {
            panic!("cancellation must be terminal")
        };
        assert_eq!(receipt.result["outcome"], "cancelled");
        assert_eq!(receipt.result["settledBy"], "owner");
        let after = store.get(&staged.id).unwrap();
        assert_eq!(after.runtime_policy, before.runtime_policy);
        assert!(after.runtime_transition.is_none());
        assert_eq!(after.revision, staged.revision + 1);
        assert!(pa_self_effects::lookup_runtime(&intent).unwrap().is_none());
        assert_eq!(
            sessions::load_session_row(&path, session)
                .unwrap()
                .unwrap()
                .1,
            current
        );
        let db = store.connection().unwrap();
        let detail: String = db.query_row("SELECT detail FROM pa_audit WHERE assistant=?1 AND actor='owner' AND verb='cancel'",
            [&staged.id], |row| row.get(0)).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&detail).unwrap()["effectActionId"],
            intent.effect_action_id()
        );

        let session = "cutex.runtime-already-written";
        let (_, staged, intent, _) = prepared(&store, &path, session, &fixture);
        let now = sessions::with_locked_session_rows(&path, |rows| {
            let record = rows.session_mut(session).unwrap();
            record
                .claude_session
                .as_mut()
                .unwrap()
                .initial_permission_mode = Some("auto".into());
            record.bump_durable_revision()?;
            let revision = record.durable_revision();
            rows.insert_receipt::<PaSelfEffectReceipts>(
                intent.effect_action_id(),
                serde_json::from_value(json!({
                    "intent":intent,"result":{"revision":revision,"permissionMode":"auto"},
                }))?,
            );
            rows.commit()?;
            Ok(revision)
        })
        .unwrap();
        assert_eq!(
            cancel(&intent, staged.revision, now, 4, Some("exact-thread"))
                .unwrap_err()
                .to_string(),
            "assistant_runtime_effect_applied"
        );
        assert_eq!(store.get(&staged.id).unwrap(), staged);
        assert!(matches!(
            self_actions::prior(&db, session, intent.action_id(), intent.digest()).unwrap(),
            Some(SelfActionOutcome::Accepted { .. })
        ));
        sessions::close_session_store(&path);
    }
}
