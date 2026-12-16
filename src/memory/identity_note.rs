//! Current agent identity is captured on the next model-input boundary.
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use crate::app_server::client::{
    AppServerClientError, AppServerEvent, AppServerHandle, RequestHook,
};
use crate::app_server::external_input::{Delivery, DeliveryState, Envelope, Message, Response, Source, SourceKind};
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
}

impl Capture {
    fn matches(&self, binding: &ExternalInputBinding, digest: &str) -> bool {
        self.thread == binding.thread_id
            && self.generation == binding.runtime_generation
            && self.digest == digest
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

    fn survives_restart(&self, handle: &AppServerHandle, envelope: &Envelope) -> bool {
        let status = || -> Result<bool> {
            let key = envelope.key();
            let mut params = crate::app_server::external_input::automatic_batch::capacity_params(&self.binding);
            params["messages"] = serde_json::json!([&key]);
            let response: Response = serde_json::from_value(handle.request_with_timeout(
                "thread/externalInput/status", params, std::time::Duration::from_secs(2),
            )?)?;
            response.validate(&self.binding, &[key])?;
            Ok(response.statuses[0].delivery_state == DeliveryState::ContextPersisted)
        };
        status().unwrap_or(false)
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
        let text = super::harness::current_identity(&record)?;
        let digest = super::content_revision(text.as_bytes());
        let key = KEY.to_owned();
        let mut row = self.rows.get(&self.scope(), &key)?;
        if let Some(previous) = row.as_ref().filter(|row| {
            row.value.thread == self.binding.thread_id
                && row.value.generation < self.binding.runtime_generation
                && row.value.digest == digest
        }) {
            let envelope = self.envelope(previous.value.message_id.clone(), text.clone());
            if self.survives_restart(handle, &envelope) {
                return self.replace(Some(previous), Capture {
                    generation: self.binding.runtime_generation,
                    accepted: true,
                    ..previous.value.clone()
                });
            }
        }
        if row
            .as_ref()
            .is_none_or(|row| !row.value.matches(&self.binding, &digest))
        {
            // Allocate a new ID even if the agent returns to an earlier name or
            // role. Replays of this capture keep its original ID and content.
            let capture = Capture {
                thread: self.binding.thread_id.clone(),
                generation: self.binding.runtime_generation,
                digest,
                message_id: format!("agent-identity-{}", uuid::Uuid::new_v4()),
                accepted: false,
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
        self.replace(
            Some(&row),
            Capture {
                accepted: true,
                ..row.value.clone()
            },
        )
    }

    fn clear_at_rebuild(&self) -> Result<()> {
        let key = KEY.to_owned();
        if let Some(row) = self.rows.get(&self.scope(), &key)? {
            if row.value.thread == self.binding.thread_id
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
            let mut turns = Vec::new();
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
                        let result = json!({
                            "version":1,"ownerId":recipient,"threadId":bound_thread,"runtimeGeneration":1,
                            "statuses":[{"messageId":note.message.id,"semanticSha256":note.semantic_sha256,
                                "deliveryState":"pending","receipt":null,
                                "processing":{"state":"none","attemptId":null,"reason":null}}]
                        });
                        notes.push(note.message.text);
                        result
                    }
                    "thread/externalInput/status" => {
                        let receipt = persisted.as_ref().unwrap();
                        assert_eq!(request["params"]["runtimeGeneration"], 2);
                        assert_eq!(request["params"]["messages"][0]["semanticSha256"], receipt.semantic_sha256);
                        json!({"version":1,"ownerId":recipient,"threadId":bound_thread,"runtimeGeneration":2,
                            "statuses":[{"messageId":receipt.message_id,"semanticSha256":receipt.semantic_sha256,
                                "deliveryState":"context_persisted","receipt":receipt,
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
            (notes, turns)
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
        let record = records.sessions.get_mut(&owner).unwrap();
        record.runtime_generation = 2;
        record.bump_durable_revision().unwrap();
        crate::session::store::save_cutex_session_store(&records).unwrap();
        let restarted = Hook {
            binding: ExternalInputBinding { version: 1, owner_id: owner.clone(), thread_id: thread.clone(),
                runtime_generation: 2, canonical_byte_limit: Default::default() },
            rows: KvStore::open(StoreDb::open(&crate::store::domain::SESSION_ACTIVITY,
                &crate::config::paths::config_dir().unwrap()).unwrap(), crate::store::spec(STORE), &[]).unwrap(),
            submit: recipient_dispatch(&owner),
        };
        restarted.before_turn(&handle).unwrap();
        let saved = restarted.rows.get(&restarted.scope(), &KEY.to_owned()).unwrap().unwrap();
        assert_eq!(saved.value.generation, 2);
        assert!(saved.value.accepted);
        handle.request("turn/start", json!({"threadId":thread})).unwrap();
        handle.shutdown().unwrap();
        let (notes, turns) = peer.join().unwrap();
        assert_eq!(turns, [("delegation".into(), 1), ("delegation_result".into(), 2), ("turn/start".into(), 2)]);
        assert!(notes[0].contains("Current agent"));
        assert!(notes[0].contains("- Account: Example account (Anthropic (Claude) · claude-opus-5-5)"));
        assert!(notes[0].contains("\"profile\":{\"defaultModel\":\"claude-opus-5-5\""));
        assert!(notes[0].contains("cutex.parent-fixture"));
        assert!(!notes[0].contains("Temporary rename") && !notes[0].contains("Fork initial name"));
        let guidance = crate::agent_management::member_scope::ROUTING_GUIDANCE;
        assert!(notes[0].contains("\"role\":\"member\"") && !notes[0].contains(guidance));
        assert!(notes[1].contains("Director of project") && notes[1].contains(guidance));
    }
}
