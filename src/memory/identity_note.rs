//! Current agent identity is captured on the next model-input boundary.
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use crate::app_server::client::{
    AppServerClientError, AppServerEvent, AppServerHandle, RequestHook,
};
use crate::app_server::external_input::{Delivery, DeliveryState, Envelope, Message, MessageKey, Response, Source, SourceKind};
use crate::app_server::pre_turn_notes::triggers_turn;
use crate::app_server::protocol::RpcResponse;
use crate::launch::stock::ExternalInputBinding;
use crate::store::{ApplyBatch, Expect, KeyedStore, KvStore, Scope, StoreDb, Versioned};

const STORE: &str = "agent-identity-note";
const SOURCE: &str = "cutex-agent-identity";
const KEY: &str = "current";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Capture {
    thread: String,
    generation: u64,
    digest: String,
    message_id: String,
    accepted: bool,
    #[serde(default)]
    fork_revision: Option<uuid::Uuid>,
    #[serde(default)]
    message_key: Option<MessageKey>,
}

impl Capture {
    fn matches(&self, binding: &ExternalInputBinding, digest: &str, fork_revision: Option<uuid::Uuid>) -> bool {
        self.thread == binding.thread_id
            && self.generation == binding.runtime_generation
            && self.digest == digest
            && self.fork_revision == fork_revision
    }
}

struct Hook {
    binding: ExternalInputBinding,
    rows: KvStore<String, Capture>,
    submit: Arc<Mutex<()>>,
}

impl Hook {
    fn envelope(&self, id: String, text: String) -> Envelope {
        let mut envelope = Envelope {
            version: 1,
            owner_id: self.binding.owner_id.clone(),
            thread_id: self.binding.thread_id.clone(),
            runtime_generation: self.binding.runtime_generation,
            message: Message {
                images: Vec::new(),
                id,
                source: Source { kind: SourceKind::Service, id: SOURCE.into() },
                event_type: "agent_identity".into(),
                delivery: Delivery::Passive,
                text,
            },
            view: None,
            semantic_sha256: String::new(),
        };
        envelope.semantic_sha256 = envelope.digest();
        envelope
    }

    fn status(&self, handle: &AppServerHandle, key: &MessageKey) -> Result<DeliveryState> {
        let mut params = crate::app_server::external_input::automatic_batch::capacity_params(&self.binding);
        params["messages"] = serde_json::json!([key]);
        let response: Response = serde_json::from_value(handle.request_with_timeout(
            "thread/externalInput/status", params, std::time::Duration::from_secs(2),
        )?)?;
        response.validate(&self.binding, std::slice::from_ref(key))?;
        Ok(response.statuses[0].delivery_state.clone())
    }

    fn scope(&self) -> Scope {
        Scope::Session(self.binding.owner_id.clone())
    }

    fn replace(&self, row: Option<&Versioned<String, Capture>>, next: Capture) -> Result<()> {
        let expect = row.map_or(Expect::Absent, |row| Expect::Revision(row.revision));
        self.rows
            .apply(ApplyBatch::new(self.scope()).put(KEY.to_owned(), next, expect))?;
        Ok(())
    }

    fn accept(&self, row: &Versioned<String, Capture>) -> Result<()> {
        // Persist the count first. If the process stops before marking the
        // capture accepted, status or re-submit can safely finish the same ID.
        if let Some(revision) = row.value.fork_revision {
            crate::session::fork::reminder::record_delivery(
                &self.binding.owner_id, revision, &row.value.message_id,
            )?;
        }
        self.replace(Some(row), Capture {
            generation: self.binding.runtime_generation,
            accepted: true,
            ..row.value.clone()
        })
    }

    fn before_turn(&self, handle: &AppServerHandle) -> Result<()> {
        let _dispatch = self
            .submit
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let Some(record) = crate::session::store::shared_session_row(&self.binding.owner_id)?
        else {
            return Ok(());
        };
        if record.app_server_thread_id() != Some(self.binding.thread_id.as_str())
            || record.runtime_generation != self.binding.runtime_generation
            || !super::harness::uses_identity_notes(&record)
        {
            return Ok(());
        }
        let key = KEY.to_owned();
        let mut row = self.rows.get(&self.scope(), &key)?;
        let (mut text, mut fork_revision) = super::harness::current_identity(&record)?;
        let mut digest = super::content_revision(text.as_bytes());
        if let Some(previous) = row.as_ref().filter(|row| row.value.thread == self.binding.thread_id) {
            let same_content = previous.value.digest == digest;
            let same_identity = same_content && previous.value.fork_revision == fork_revision;
            let recover = if previous.value.accepted {
                same_identity && previous.value.generation < self.binding.runtime_generation
            } else {
                !previous.value.matches(&self.binding, &digest, fork_revision)
            };
            if recover {
                let message_key = previous.value.message_key.clone().or_else(|| {
                    same_content.then(|| self.envelope(previous.value.message_id.clone(), text.clone()).key())
                });
                if let Some(message_key) = message_key {
                    match self.status(handle, &message_key)? {
                        DeliveryState::Pending | DeliveryState::ContextPersisted => {
                            self.accept(previous)?;
                            if previous.value.accepted {
                                return Ok(());
                            }
                            row = self.rows.get(&self.scope(), &key)?;
                            (text, fork_revision) = super::harness::current_identity(&record)?;
                            digest = super::content_revision(text.as_bytes());
                        }
                        // A validated status for this exact key confirms the runtime
                        // has no usable copy. A failed or conflicting lookup cannot.
                        DeliveryState::Unknown => {}
                        state @ (DeliveryState::Conflict | DeliveryState::RetryableError) => {
                            anyhow::bail!("identity note recovery is unconfirmed: {state:?}");
                        }
                    }
                }
            }
        }
        if row
            .as_ref()
            .is_none_or(|row| !row.value.matches(&self.binding, &digest, fork_revision))
        {
            // Allocate a new ID even if the agent returns to an earlier name or
            // role. Replays of this capture keep its original ID and content.
            let message_id = format!("agent-identity-{}", uuid::Uuid::new_v4());
            let message_key = self.envelope(message_id.clone(), text.clone()).key();
            let capture = Capture {
                thread: self.binding.thread_id.clone(),
                generation: self.binding.runtime_generation,
                digest,
                message_id,
                accepted: false,
                fork_revision,
                message_key: Some(message_key),
            };
            self.replace(row.as_ref(), capture.clone())?;
            row = self.rows.get(&self.scope(), &key)?;
            if row
                .as_ref()
                .is_none_or(|row| row.value.message_id != capture.message_id)
            {
                return Ok(());
            }
        }
        let Some(row) = row.filter(|row| !row.value.accepted) else {
            return Ok(());
        };
        let current = crate::session::store::shared_session_row(&self.binding.owner_id)?;
        if current.is_none_or(|record| {
            record.runtime_generation != self.binding.runtime_generation
                || record.app_server_thread_id() != Some(self.binding.thread_id.as_str())
        }) {
            return Ok(());
        }
        let envelope = self.envelope(row.value.message_id.clone(), text);
        envelope.validate()?;
        let reply = handle.request("thread/externalInput/submit", serde_json::to_value(&envelope)?)?;
        let response: Response = serde_json::from_value(reply)?;
        response.validate(&self.binding, &[envelope.key()])?;
        anyhow::ensure!(matches!(response.statuses[0].delivery_state,
            DeliveryState::Pending | DeliveryState::ContextPersisted), "identity note submission unconfirmed");
        self.accept(&row)
    }

    fn clear_at_rebuild(&self) -> Result<()> {
        let key = KEY.to_owned();
        if let Some(row) = self.rows.get(&self.scope(), &key)? {
            if row.value.accepted && row.value.thread == self.binding.thread_id
                && row.value.generation <= self.binding.runtime_generation
            {
                self.rows.apply(
                    ApplyBatch::new(self.scope()).delete(key, Expect::Revision(row.revision)),
                )?;
            }
        }
        Ok(())
    }
}

impl RequestHook for Hook {
    fn before(&self, handle: &AppServerHandle, message: &serde_json::Value) {
        if triggers_turn(message, &self.binding.thread_id) {
            report(&self.binding.owner_id, self.before_turn(handle));
        }
    }

    fn after(
        &self,
        _: &AppServerHandle,
        _: &str,
        _: &std::result::Result<RpcResponse, AppServerClientError>,
    ) {
    }

    fn observe(&self, _: &AppServerHandle, event: &AppServerEvent) {
        let AppServerEvent::Notification(notification) = event else {
            return;
        };
        let Some(params) = &notification.params else {
            return;
        };
        if params["threadId"] != self.binding.thread_id {
            return;
        }
        if matches!(
            notification.method.as_str(),
            "thread/reverted" | "thread/compacted"
        ) || (notification.method == "item/completed"
            && params["item"]["type"] == "contextCompaction")
        {
            report(&self.binding.owner_id, self.clear_at_rebuild());
        }
    }
}

fn report(session: &str, result: Result<()>) {
    if let Err(error) = result {
        eprintln!("agent identity note unavailable for {session}: {error:#}");
    }
}

fn recipient_dispatch(owner: &str) -> Arc<Mutex<()>> {
    static RECIPIENTS: OnceLock<Mutex<HashMap<String, Weak<Mutex<()>>>>> = OnceLock::new();
    let mut recipients = RECIPIENTS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    recipients.retain(|_, lock| lock.strong_count() > 0);
    if let Some(lock) = recipients.get(owner).and_then(Weak::upgrade) {
        return lock;
    }
    let lock = Arc::new(Mutex::new(()));
    recipients.insert(owner.into(), Arc::downgrade(&lock));
    lock
}

pub(super) fn install(handle: &AppServerHandle, owner: &str, thread: &str, generation: u64) {
    report(
        owner,
        (|| {
            let Some(record) = crate::session::store::shared_session_row(owner)? else {
                return Ok(());
            };
            if !super::harness::uses_identity_notes(&record) {
                return Ok(());
            }
            if !handle
                    .initialize_response()
                    .is_some_and(|response| response["externalInputVersion"] == 1)
            {
                return Ok(());
            }
            let db = StoreDb::open(
                &crate::store::domain::SESSION_ACTIVITY,
                &crate::config::paths::config_dir()?,
            )?;
            handle.install_identity_hook(Arc::new(Hook {
                binding: ExternalInputBinding {
                    version: 1,
                    owner_id: owner.into(),
                    thread_id: thread.into(),
                    runtime_generation: generation,
                    canonical_byte_limit: Default::default(),
                },
                rows: KvStore::open(db, crate::store::spec(STORE), &[])?,
                submit: recipient_dispatch(owner),
            }));
            Ok(())
        })(),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_server::client::{AppServerClient, AppServerClientOptions, AppServerEndpoint};
    use crate::app_server::external_input::Envelope;
    use crate::app_server::external_input::automatic_batch::{SUBMIT_METHOD, test_batch_params};
    use crate::session::model::{CutexSessionRecord, CutexSessionRuntimeBackend, CutexSessionStore};
    use serde_json::{json, Value};

    struct TestRoot(std::path::PathBuf);

    impl Drop for TestRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn claude_batch_turns_admit_current_identity_before_delegations_and_results() {
        let home =
            TestRoot(std::env::temp_dir().join(format!("identity-note-{}", uuid::Uuid::new_v4())));
        std::fs::create_dir(&home.0).unwrap();
        let _selection = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(home.0.clone()),
        );
        let owner = format!("cutex.{}", uuid::Uuid::new_v4());
        let thread = uuid::Uuid::new_v4().to_string();
        let mut record = CutexSessionRecord::new(
            owner.clone(),
            None,
            crate::platform::host::current_host_name(),
            home.0.display().to_string(),
            None,
        )
        .unwrap();
        record.agent_enabled = true;
        record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        record.codex_session_id = Some(thread.clone());
        record.runtime_generation = 1;
        record.formal_agent_name = Some("Fork initial name".into());
        let mut records = CutexSessionStore::default();
        records.sessions.insert(owner.clone(), record);
        crate::session::store::save_cutex_session_store(&records).unwrap();
        let project = crate::agent_management::ProjectId::new("identity-fixture").unwrap();
        let management = crate::agent_management::AgentManagementStore::open_default().unwrap();
        let set_director = |director: &str, epoch: u64| {
            management.with_state(true, |mut state| {
                state.projects.insert(project.clone(), serde_json::from_value(json!({
                    "project_id":project,"authorized_director_session":director,"authority_epoch":epoch,
                    "updated_at":"2026-12-01T00:00:00Z",
                })).unwrap());
                state.agents.insert(crate::role_revision::CutexSessionId::new(owner.as_str()).unwrap(), serde_json::from_value(json!({
                    "project_id":project,"cutex_session_id":owner,"native_session_id":thread,
                    "created_at":"2026-12-01T00:00:00Z","spec":{"name":"Fixture member","cwd":home.0,
                    "profile":"fixture","runtime_backend":"claude_subscription","model":"fixture",
                    "reasoning":"medium","permissions":"full-access","approval_policy":"never",
                    "sandbox_mode":"danger-full-access","groups":["default"]},
                })).unwrap());
                Ok((state, (), true))
            }).unwrap();
        };
        set_director("cutex.original-director", 1);
        crate::session::fork::save(
            &owner,
            &crate::session::fork::ForkOrigin {
                source_session_id: "cutex.parent-fixture".into(),
                source_profile: None,
                target_profile: None,
                history_bytes: 0,
                cold_cache: false,
            },
        )
        .unwrap();

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let recipient = owner.clone();
        let bound_thread = thread.clone();
        let peer = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(std::time::Duration::from_secs(10)))
                .unwrap();
            let mut socket = tungstenite::accept(socket).unwrap();
            let mut notes = Vec::new();
            let mut note_ids = Vec::new();
            let mut turns = Vec::new();
            let mut status_checks = Vec::new();
            let mut generation_three_checks = 0;
            let mut generation_four_checks = 0;
            let mut persisted: Option<crate::app_server::external_input::Receipt> = None;
            while let Ok(frame) = socket.read() {
                if frame.is_close() {
                    break;
                }
                let Ok(frame) = frame.into_text() else {
                    continue;
                };
                let request: Value = serde_json::from_str(&frame).unwrap();
                let Some(id) = request.get("id") else {
                    continue;
                };
                let result = match request["method"].as_str().unwrap() {
                    "initialize" => {
                        json!({"userAgent":"identity-fixture","externalInputVersion":1})
                    }
                    "thread/externalInput/submit" => {
                        let note: Envelope =
                            serde_json::from_value(request["params"].clone()).unwrap();
                        note.validate().unwrap();
                        assert_eq!(note.owner_id, recipient);
                        assert_eq!(note.thread_id, bound_thread);
                        assert_eq!(note.message.source.kind, SourceKind::Service);
                        assert_eq!(note.message.source.id, SOURCE);
                        assert_eq!(note.message.event_type, "agent_identity");
                        assert_eq!(note.message.delivery, Delivery::Passive);
                        let mut receipt = crate::app_server::external_input::Receipt {
                            schema: "codex.external-input-receipt.v1".into(),
                            receipt_id: String::new(), owner_id: recipient.clone(), thread_id: bound_thread.clone(),
                            message_id: note.message.id.clone(), response_item_id: note.message.id.clone(),
                            semantic_sha256: note.semantic_sha256.clone(), turn_id: "turn-1".into(), ordinal: 1,
                        };
                        receipt.receipt_id = receipt.digest_id();
                        persisted = Some(receipt);
                        note_ids.push(note.message.id.clone());
                        if note.runtime_generation == 2 && note.message.text.contains("This is a NEW fork") {
                            notes.push(note.message.text);
                            socket.send(tungstenite::Message::text(json!({
                                "id":id,"error":{"code":-32000,"message":"submit reply lost after acceptance"},
                            }).to_string())).unwrap();
                            continue;
                        }
                        let result = json!({
                            "version":1,"ownerId":recipient,"threadId":bound_thread,"runtimeGeneration":note.runtime_generation,
                            "statuses":[{"messageId":note.message.id,"semanticSha256":note.semantic_sha256,
                                "deliveryState":"pending","receipt":null,
                                "processing":{"state":"none","attemptId":null,"reason":null}}]
                        });
                        notes.push(note.message.text);
                        result
                    }
                    "thread/externalInput/status" => {
                        let receipt = persisted.as_ref().unwrap();
                        let key = &request["params"]["messages"][0];
                        assert_eq!(key["semanticSha256"], receipt.semantic_sha256);
                        assert_eq!(key["messageId"], receipt.message_id);
                        let generation = request["params"]["runtimeGeneration"].as_u64().unwrap();
                        status_checks.push((generation, receipt.message_id.clone()));
                        let state = match generation {
                            3 => {
                                generation_three_checks += 1;
                                match generation_three_checks {
                                    1 => "retryable_error",
                                    2 => "conflict",
                                    3 => continue, // Let the status request time out.
                                    _ => "context_persisted",
                                }
                            }
                            4 => {
                                generation_four_checks += 1;
                                if generation_four_checks == 1 {
                                    socket.send(tungstenite::Message::text(json!({
                                        "id":id,"error":{"code":-32000,"message":"temporary status failure"},
                                    }).to_string())).unwrap();
                                    continue;
                                }
                                "context_persisted"
                            }
                            6 => "unknown",
                            _ => "context_persisted",
                        };
                        json!({"version":1,"ownerId":recipient,"threadId":bound_thread,
                            "runtimeGeneration":generation,
                            "statuses":[{"messageId":receipt.message_id,"semanticSha256":receipt.semantic_sha256,
                                "deliveryState":state,"receipt":(state == "context_persisted").then_some(receipt),
                                "processing":{"state":"none","attemptId":null,"reason":null}}]})
                    }
                    SUBMIT_METHOD => {
                        let params = &request["params"];
                        let trigger: Envelope = serde_json::from_value(params["messages"][0].clone()).unwrap();
                        trigger.validate().unwrap();
                        if params["triggerId"].is_null() {
                            assert_eq!(trigger.message.delivery, Delivery::Passive);
                            assert!(notes.is_empty(), "a notes-only batch must not admit identity");
                            json!({"statuses":[]})
                        } else {
                            assert_eq!(params["triggerId"], trigger.message.id);
                            assert_eq!(trigger.message.delivery, Delivery::AfterTurn);
                            turns.push((trigger.message.event_type, notes.len()));
                            json!({"turnId": format!("turn-{}", turns.len())})
                        }
                    }
                    "turn/start" => {
                        turns.push(("turn/start".into(), notes.len()));
                        json!({"turnId": format!("turn-{}", turns.len())})
                    }
                    other => panic!("unexpected {other}"),
                };
                socket
                    .send(tungstenite::Message::text(
                        json!({"id":id,"result":result}).to_string(),
                    ))
                    .unwrap();
            }
            (notes, note_ids, turns, status_checks)
        });
        let connection = AppServerClient::connect(AppServerClientOptions::new(
            AppServerEndpoint::LoopbackWebSocket {
                url: format!("ws://127.0.0.1:{port}/"),
                bearer_token: None,
            },
        ))
        .unwrap();
        let handle = connection.handle();
        install(&handle, &owner, &thread, 1);
        for name in ["Temporary rename", "Current agent"] {
            let record = records.sessions.get_mut(&owner).unwrap();
            record.formal_agent_name = Some(name.into());
            record.profile = Some("Example account".into());
            record.provider_family = Some(crate::profiles::providers::FAMILY_ANTHROPIC.into());
            record.model_defaults = Some("claude-opus-5-5".into());
            record.bump_durable_revision().unwrap();
            crate::session::store::save_cutex_session_store(&records).unwrap();
        }
        handle.request(SUBMIT_METHOD, test_batch_params(&owner, &thread, 1, "notes-only",
            "agent_message", Delivery::Passive)).unwrap();
        handle.request(SUBMIT_METHOD, test_batch_params(&owner, &thread, 1, "first-delegation",
            "delegation", Delivery::AfterTurn)).unwrap();
        set_director(&owner, 2);
        handle.request(SUBMIT_METHOD, test_batch_params(&owner, &thread, 1, "first-result",
            "delegation_result", Delivery::AfterTurn)).unwrap();
        let turn = || handle.request("turn/start", json!({"threadId":thread})).unwrap();
        use crate::session::fork::reminder::{Outcome, Policy, read, set};
        let reminder = |action: &str, dismissed: bool| {
            assert!(matches!(set(&owner, action, Policy::from_dismissed(dismissed), "owner", true).unwrap(), Outcome::Saved(_)));
        };
        reminder("dismiss", true);
        turn();
        turn();
        reminder("restore", false);
        turn();
        turn();
        assert_eq!(read(&owner).unwrap().delivered_count, 1);
        let advance_generation = |records: &mut CutexSessionStore, generation| {
            let record = records.sessions.get_mut(&owner).unwrap();
            record.runtime_generation = generation;
            record.bump_durable_revision().unwrap();
            crate::session::store::save_cutex_session_store(records).unwrap();
        };
        advance_generation(&mut records, 2);
        let hook = |runtime_generation| Hook {
            binding: ExternalInputBinding { version: 1, owner_id: owner.clone(), thread_id: thread.clone(),
                runtime_generation, canonical_byte_limit: Default::default() },
            rows: KvStore::open(StoreDb::open(&crate::store::domain::SESSION_ACTIVITY,
                &crate::config::paths::config_dir().unwrap()).unwrap(), crate::store::spec(STORE), &[]).unwrap(),
            submit: recipient_dispatch(&owner),
        };
        let restarted = hook(2);
        restarted.before_turn(&handle).unwrap();
        let saved = restarted.rows.get(&restarted.scope(), &KEY.to_owned()).unwrap().unwrap();
        assert_eq!(saved.value.generation, 2);
        assert!(saved.value.accepted);
        assert_eq!(read(&owner).unwrap().delivered_count, 1);
        handle.request("turn/start", json!({"threadId":thread})).unwrap();

        set(&owner, "first", Policy::First {}, "owner", true).unwrap();
        assert!(restarted.before_turn(&handle).is_err());
        let pending = restarted.rows.get(&restarted.scope(), &KEY.to_owned()).unwrap().unwrap().value;
        assert!(!pending.accepted);
        assert_eq!(read(&owner).unwrap().remaining(), Some(1));
        advance_generation(&mut records, 3);
        let recovered = hook(3);
        for _ in 0..3 {
            assert!(recovered.before_turn(&handle).is_err());
            let unchanged = recovered.rows.get(&recovered.scope(), &KEY.to_owned()).unwrap().unwrap();
            assert_eq!(unchanged.value, pending);
            assert_eq!(read(&owner).unwrap().remaining(), Some(1));
        }
        recovered.before_turn(&handle).unwrap();
        recovered.before_turn(&handle).unwrap();
        assert_eq!(read(&owner).unwrap().delivered_count, 1);
        assert_eq!(read(&owner).unwrap().remaining(), Some(0));

        let policy = Policy::FirstN { limit: std::num::NonZeroU32::new(2).unwrap() };
        set(&owner, "first-two", policy, "owner", true).unwrap();
        recovered.before_turn(&handle).unwrap();
        let counted = recovered.rows.get(&recovered.scope(), &KEY.to_owned()).unwrap().unwrap().value;
        assert!(counted.accepted);
        assert_eq!(read(&owner).unwrap().remaining(), Some(1));
        advance_generation(&mut records, 4);
        let lookup_failed = hook(4);
        assert!(lookup_failed.before_turn(&handle).is_err());
        let unchanged = lookup_failed.rows.get(&lookup_failed.scope(), &KEY.to_owned()).unwrap().unwrap();
        assert_eq!(unchanged.value, counted);
        assert_eq!(read(&owner).unwrap().remaining(), Some(1));
        lookup_failed.before_turn(&handle).unwrap();
        let accepted = lookup_failed.rows.get(&lookup_failed.scope(), &KEY.to_owned()).unwrap().unwrap();
        assert_eq!(accepted.value.message_id, counted.message_id);
        // Replay a crash between the count transaction and writing accepted.
        lookup_failed.replace(Some(&accepted), Capture { accepted: false, ..accepted.value.clone() }).unwrap();
        advance_generation(&mut records, 5);
        hook(5).before_turn(&handle).unwrap();
        assert_eq!(read(&owner).unwrap().remaining(), Some(1));
        // Definite absence allows a fresh delivery and uses the remaining slot.
        advance_generation(&mut records, 6);
        hook(6).before_turn(&handle).unwrap();
        assert_eq!(read(&owner).unwrap().remaining(), Some(0));
        handle.shutdown().unwrap();
        let (notes, note_ids, turns, status_checks) = peer.join().unwrap();
        assert_eq!(turns, [("delegation".into(), 1), ("delegation_result".into(), 2),
            ("turn/start".into(), 3), ("turn/start".into(), 3), ("turn/start".into(), 4),
            ("turn/start".into(), 4), ("turn/start".into(), 4)]);
        assert!(notes[0].contains("Current agent"));
        assert!(notes[0].contains("- Account: Example account (Anthropic (Claude) · claude-opus-5-5)"));
        assert!(notes[0].contains("\"account\":{\"defaultModel\":\"claude-opus-5-5\""));
        assert!(!notes[0].contains("\"profile\":"));
        assert!(notes[0].contains("cutex.parent-fixture"));
        assert!(!notes[0].contains("Temporary rename") && !notes[0].contains("Fork initial name"));
        let guidance = crate::agent_management::member_scope::ROUTING_GUIDANCE;
        assert!(notes[0].contains("\"role\":\"member\"") && !notes[0].contains(guidance));
        assert!(notes[1].contains("Director of project") && notes[1].contains(guidance));
        assert!(!notes[2].contains("This is a NEW fork"));
        assert!(notes[2].contains(guidance));
        assert_ne!(super::super::content_revision(notes[1].as_bytes()),
            super::super::content_revision(notes[2].as_bytes()));
        assert_eq!(notes[3], notes[1]);
        assert_eq!(notes[4], notes[1]);
        assert_eq!(notes[5], notes[2]);
        assert_eq!(notes[6], notes[1]);
        assert_eq!(notes[7], notes[1]);
        assert_eq!(notes.len(), 8);
        assert_eq!(note_ids[4], pending.message_id);
        assert_eq!(note_ids[6], counted.message_id);
        assert_ne!(note_ids[7], counted.message_id);
        assert_eq!(status_checks, [
            (2, note_ids[3].clone()),
            (3, pending.message_id.clone()), (3, pending.message_id.clone()),
            (3, pending.message_id.clone()), (3, pending.message_id.clone()),
            (4, counted.message_id.clone()), (4, counted.message_id.clone()),
            (5, counted.message_id.clone()), (6, counted.message_id.clone()),
        ]);
    }
}
