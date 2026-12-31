//! Explicit owner reminders, held in the variable transaction until a real input.
use super::{Entry, Scope, State};
use crate::app_server::client::{AppServerClientError, AppServerHandle, RequestHook};
use crate::app_server::protocol::RpcResponse;
use crate::app_server::pre_turn_notes::triggers_turn;
use crate::session::model::{CutexSessionRuntimeBackend, CutexSessionStore};
use anyhow::{ensure, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

const SOURCE: &str = "cutex-owner-variables";
const EVENT: &str = "owner_variable_set";

#[derive(Serialize, Deserialize)]
pub(super) struct Notice {
    pub(super) id: String,
    pub(super) session_id: String,
    key: String,
    scope: Scope,
    at: DateTime<Utc>,
}

impl Notice {
    pub(super) fn timeline(&self) -> Value {
        json!({"id": self.id, "sessionId": self.session_id, "key": self.key, "at": self.at, "text": self.text()})
    }

    fn text(&self) -> String {
        format!(
            "Owner variable `{}` was set. Read it with owner_variable before relying on it.",
            self.key
        )
    }
}

pub(super) fn recipients(
    state: &State,
    entry: &Entry,
    roster: &crate::agent_management::AgentManagementSnapshot,
    sessions: &CutexSessionStore,
) -> Vec<Notice> {
    sessions
        .sessions
        .values()
        .filter(|record| super::is_agent(record))
        .filter_map(|record| {
            let session = &record.cutex_session_id;
            let project = super::project_for(roster, session);
            if !state.enabled_for(project.as_deref())
                || !entry.scope.matches(session, project.as_deref())
            {
                return None;
            }
            Some(Notice {
                id: format!("owner-variable-{}", uuid::Uuid::new_v4()),
                session_id: session.clone(),
                key: entry.key.clone(),
                scope: entry.scope.clone(),
                at: entry.updated_at,
            })
        })
        .collect()
}

struct Hook {
    session: String,
    thread: String,
    generation: u64,
    legacy: bool,
    serial: Mutex<()>,
}

impl Hook {
    fn submit(&self, handle: &AppServerHandle, notice: &Notice) -> Result<()> {
        if self.legacy {
            let p = crate::app_server::commands::ThreadInterAgentMessageParams {
                thread_id: self.thread.clone(),
                message_id: notice.id.clone(),
                author: SOURCE.into(),
                author_metadata: None,
                recipient: self.session.clone(),
                recipient_metadata: None,
                other_recipients: vec![],
                content: notice.text(),
                delivery_mode: crate::agent_bus::delivery::AgentDeliveryMode::Passive,
            };
            let digest = crate::app_server::bus_bridge::inter_agent_semantic_sha256(&p);
            let receipt =
                handle.request("thread/inter_agent_message", serde_json::to_value(&p)?)?;
            ensure!(
                receipt["submissionId"]
                    .as_str()
                    .is_some_and(|id| !id.is_empty()),
                "missing passive submission ID"
            );
            let status = handle.request("thread/inter_agent_message/status", json!({
                "threadId": self.thread, "messages": [{"messageId":p.message_id,"semanticSha256":digest}]
            }))?;
            let rows = status["statuses"].as_array().filter(|rows| rows.len() == 1);
            ensure!(
                status["schema"] == "cutex/inter-agent-delivery-status/v1"
                    && status["threadId"] == self.thread
                    && rows.is_some_and(|rows| {
                        let row = &rows[0];
                        row["messageId"] == notice.id
                            && row["semanticSha256"] == digest
                            && (row["state"] == "pending"
                                || (row["state"] == "context_persisted"
                                    && row["receipt"]["messageId"] == notice.id
                                    && row["receipt"]["threadId"] == self.thread))
                    }),
                "passive submission not confirmed"
            );
            return Ok(());
        }
        use crate::app_server::external_input::{
            Delivery, DeliveryState, Envelope, Message, Response, Source, SourceKind,
        };
        let binding = crate::launch::stock::ExternalInputBinding {
            version: 1,
            owner_id: self.session.clone(),
            thread_id: self.thread.clone(),
            runtime_generation: self.generation,
            canonical_byte_limit: Default::default(),
        };
        let mut envelope = Envelope {
            version: 1,
            owner_id: binding.owner_id.clone(),
            thread_id: binding.thread_id.clone(),
            runtime_generation: binding.runtime_generation,
            message: Message {
                id: notice.id.clone(),
                source: Source {
                    kind: SourceKind::Service,
                    id: SOURCE.into(),
                },
                event_type: EVENT.into(),
                delivery: Delivery::Passive,
                text: notice.text(),
                images: vec![],
            },
            view: None,
            semantic_sha256: String::new(),
        };
        envelope.semantic_sha256 = envelope.digest();
        let receipt: Response = serde_json::from_value(handle.request(
            "thread/externalInput/submit",
            serde_json::to_value(&envelope)?,
        )?)?;
        receipt.validate(&binding, &[envelope.key()])?;
        ensure!(
            matches!(
                receipt.statuses[0].delivery_state,
                DeliveryState::Pending | DeliveryState::ContextPersisted
            ),
            "passive submission not confirmed"
        );
        Ok(())
    }

    fn flush(&self, handle: &AppServerHandle) -> Result<()> {
        let _serial = self
            .serial
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let pending = super::store::pending(&self.session)?;
        if pending.is_empty() {
            return Ok(());
        }
        let state = super::store::read()?;
        let Some(project) = super::agent_project(&self.session)? else {
            return Ok(());
        };
        for notice in pending {
            if state.enabled_for(project.as_deref())
                && state.definitions.contains_key(&notice.key)
                && notice.scope.matches(&self.session, project.as_deref())
                && crate::agent_bus::tool_policy::owner_variables_allowed(&self.session)
            {
                self.submit(handle, &notice)?;
                super::store::finish(&notice.id, "submitted")?;
            } else {
                super::store::finish(&notice.id, "suppressed")?;
            }
        }
        Ok(())
    }
}

impl RequestHook for Hook {
    fn before(&self, handle: &AppServerHandle, message: &Value) {
        if triggers_turn(message, &self.thread) {
            if let Err(error) = self.flush(handle) {
                eprintln!("Owner variable reminder unavailable: {error:#}");
            }
        }
    }

    fn after(
        &self,
        _: &AppServerHandle,
        _: &str,
        _: &std::result::Result<RpcResponse, AppServerClientError>,
    ) {
    }
}

pub(crate) fn install(handle: &AppServerHandle, session: &str, thread: &str, generation: u64) {
    let Ok(Some(record)) = crate::session::store::shared_session_row(session) else {
        return;
    };
    if !super::is_agent(&record) {
        return;
    }
    let legacy = matches!(
        record.runtime_backend,
        CutexSessionRuntimeBackend::Dsh
            | CutexSessionRuntimeBackend::Kimi
            | CutexSessionRuntimeBackend::Antigravity
    );
    if legacy
        || handle
            .initialize_response()
            .is_some_and(|init| init["externalInputVersion"] == 1)
    {
        handle.install_owner_variables_hook(Arc::new(Hook {
            session: session.into(),
            thread: thread.into(),
            generation,
            legacy,
            serial: Mutex::default(),
        }));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_server::client::{AppServerClient, AppServerClientOptions, AppServerEndpoint};
    use crate::app_server::external_input::{Delivery, Envelope};
    use crate::app_server::external_input::automatic_batch::{SUBMIT_METHOD, test_batch_params};

    #[test]
    fn triggered_batch_flushes_one_owner_reminder_after_a_passive_batch() {
        use crate::owner_variables::{Definition, Kind, store};

        let root = crate::owner_pins::test_root("owner-variable-batch");
        let selection = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(root.clone()),
        );
        let session = "cutex.owner-variable-batch";
        let thread = "owner-variable-batch-thread";
        let mut record = crate::session::model::CutexSessionRecord::new(
            session.into(), None, crate::platform::host::current_host_name(),
            root.display().to_string(), None,
        ).unwrap();
        record.agent_enabled = true;
        record.runtime_backend = CutexSessionRuntimeBackend::ClaudeSubscription;
        record.codex_session_id = Some(thread.into());
        record.runtime_generation = 1;
        let mut sessions = CutexSessionStore::default();
        sessions.sessions.insert(session.into(), record);
        crate::session::store::save_cutex_session_store(&sessions).unwrap();
        store::edit(&store::path().unwrap(), 0, |state, now| {
            state.enabled = true;
            let definition = Definition {
                key: "extra_checks".into(), name: "Extra checks".into(), description: String::new(),
                kind: Kind::Boolean, options: Vec::new(),
            };
            state.definitions.insert(definition.key.clone(), definition);
            Ok(("settings", Value::Null, Value::Null, store::NoticeEffect::Queue(vec![Notice {
                id: "owner-variable-fixture".into(), session_id: session.into(), key: "extra_checks".into(),
                scope: Scope::Global, at: now,
            }])))
        }).unwrap();

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let peer = std::thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(std::time::Duration::from_secs(10))).unwrap();
            let mut socket = tungstenite::accept(socket).unwrap();
            let mut submitted = 0;
            let mut batches = Vec::new();
            while let Ok(frame) = socket.read() {
                if frame.is_close() { break; }
                let Ok(frame) = frame.into_text() else { continue; };
                let request: Value = serde_json::from_str(&frame).unwrap();
                let Some(id) = request.get("id") else { continue; };
                let result = match request["method"].as_str().unwrap() {
                    "initialize" => json!({"userAgent":"owner-variable-fixture","externalInputVersion":1}),
                    "thread/externalInput/submit" => {
                        let note: Envelope = serde_json::from_value(request["params"].clone()).unwrap();
                        note.validate().unwrap();
                        assert_eq!(note.message.source.id, SOURCE);
                        assert_eq!(note.message.event_type, EVENT);
                        assert_eq!(note.message.delivery, Delivery::Passive);
                        assert!(note.message.text.contains("extra_checks"));
                        submitted += 1;
                        json!({"version":1,"ownerId":session,"threadId":thread,"runtimeGeneration":1,
                            "statuses":[{"messageId":note.message.id,"semanticSha256":note.semantic_sha256,
                                "deliveryState":"pending","receipt":null,
                                "processing":{"state":"none","attemptId":null,"reason":null}}]})
                    }
                    SUBMIT_METHOD => {
                        batches.push((request["params"]["triggerId"].is_null(), submitted));
                        json!({"statuses":[]})
                    }
                    other => panic!("unexpected {other}"),
                };
                socket.send(tungstenite::Message::text(json!({"id":id,"result":result}).to_string())).unwrap();
            }
            batches
        });
        let connection = AppServerClient::connect(AppServerClientOptions::new(AppServerEndpoint::LoopbackWebSocket {
            url: format!("ws://{address}/"), bearer_token: None,
        })).unwrap();
        let handle = connection.handle();
        install(&handle, session, thread, 1);
        for (id, delivery) in [("passive", Delivery::Passive), ("active", Delivery::AfterTurn),
            ("another-turn", Delivery::Soon)] {
            handle.request(SUBMIT_METHOD, test_batch_params(session, thread, 1, id, "agent_message", delivery)).unwrap();
        }
        assert!(store::pending(session).unwrap().is_empty());
        handle.shutdown().unwrap();
        assert_eq!(peer.join().unwrap(), [(true, 0), (false, 1), (false, 1)]);
        drop(selection);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn reminder_flush_needs_real_input_for_the_bound_thread() {
        for method in [
            "turn/start",
            "dsh/input/submit",
            "kimi/input/submit",
            "claude/input/submit",
        ] {
            assert!(triggers_turn(
                &json!({"method":method,"params":{"threadId":"thread"}}),
                "thread"
            ));
            assert!(!triggers_turn(
                &json!({"method":method,"params":{"threadId":"other"}}),
                "thread"
            ));
        }
        assert!(!triggers_turn(
            &json!({"method":"thread/turns/list","params":{"threadId":"thread"}}),
            "thread"
        ));
        assert!(!triggers_turn(
            &json!({"method":"thread/externalInput/submit","params":{"threadId":"thread","message":{"delivery":"passive"}}}),
            "thread"
        ));
        assert!(!triggers_turn(
            &json!({"method":"claude/input/submit","params":{"threadId":"thread","metadata":{"deliveryMode":"passive"}}}),
            "thread"
        ));
    }
}
