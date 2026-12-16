use super::*;
use crate::app_server::client::{
    AppServerClientError, AppServerEvent, AppServerHandle, RequestHook,
};
use crate::app_server::external_input::size::{service_source, Budget, ReceiverLimit};
use crate::app_server::external_input::{Delivery, Envelope, Message, Source, SourceKind};
use crate::app_server::protocol::RpcResponse;
use crate::app_server::pre_turn_notes::triggers_turn;
use crate::session::model::CutexSessionRuntimeBackend;
use std::sync::{Arc, Condvar, Mutex};

#[derive(Default)]
struct Epoch {
    boundary: String,
    turn: Option<String>,
    item: Option<String>,
    delivered: Option<String>,
}
impl Epoch {
    fn compacted(&mut self, turn: Option<&str>, item: Option<&str>) {
        // New adapters report an item, older ones also emit thread/compacted.
        // Collapse those two reports, including when the legacy event wins the race.
        if turn.is_some()
            && self.turn.as_deref() == turn
            && (self.item.is_none() || item.is_none() || self.item.as_deref() == item)
        {
            if self.item.is_none() {
                self.item = item.map(str::to_string);
            }
            return;
        }
        let Some(key) = item.or(turn) else {
            return;
        };
        self.turn = turn.map(str::to_string);
        self.item = item.map(str::to_string);
        self.boundary = format!("compaction/{key}");
        self.delivered = None;
    }
}

struct Hook {
    session: String,
    thread: String,
    generation: u64,
    legacy: bool,
    dispatch: Mutex<bool>,
    available: Condvar,
    epoch: Mutex<Epoch>,
}

// Only one startup packet is submitted at a time. Scope reads and adapter I/O
// run without holding the mutex; notifications can advance the epoch meanwhile.
struct Dispatch<'a>(&'a Hook);
impl Drop for Dispatch<'_> {
    fn drop(&mut self) {
        *self.0.dispatch.lock().unwrap_or_else(|e| e.into_inner()) = false;
        self.0.available.notify_one();
    }
}

fn blocks(id: &str, lines: &[String], budget: Budget) -> Result<Vec<(String, String)>> {
    pack(id, lines, budget, "")
}

pub(super) fn pack(
    id: &str,
    lines: &[String],
    budget: Budget,
    suffix: &str,
) -> Result<Vec<(String, String)>> {
    let source = service_source("cutex-agendas");
    let mut blocks = Vec::new();
    let mut rest = lines;
    while !rest.is_empty() {
        let key = format!("{id}-{}", blocks.len());
        let render = |n: usize| {
            format!(
                "<project-agendas>\n{}\n</project-agendas>{suffix}",
                rest[..n].join("\n")
            )
        };
        let fits = |n| budget.fits_text(&key, &source, "project_agendas", &render(n));
        ensure!(fits(1), "agenda_context_line_over_budget");
        let mut take = 1;
        while take < rest.len() {
            let next = take.saturating_mul(2).min(rest.len());
            if !fits(next) {
                let mut end = next;
                while end - take > 1 {
                    let middle = take + (end - take) / 2;
                    if fits(middle) {
                        take = middle;
                    } else {
                        end = middle;
                    }
                }
                break;
            }
            take = next;
        }
        blocks.push((key, render(take)));
        rest = &rest[take..];
    }
    Ok(blocks)
}

impl Hook {
    fn submit(
        &self, handle: &AppServerHandle, id: String, text: String,
        view: Option<crate::app_server::external_input::view::StructuredView>,
    ) -> Result<()> {
        if self.legacy {
            let p = crate::app_server::commands::ThreadInterAgentMessageParams {
                thread_id: self.thread.clone(),
                message_id: id,
                author: "cutex-agendas".into(),
                author_metadata: None,
                recipient: self.session.clone(),
                recipient_metadata: None,
                other_recipients: Vec::new(),
                content: text,
                delivery_mode: crate::agent_bus::delivery::AgentDeliveryMode::Passive,
            };
            let digest = crate::app_server::bus_bridge::inter_agent_semantic_sha256(&p);
            let reply = handle.request("thread/inter_agent_message", serde_json::to_value(&p)?)?;
            ensure!(
                reply["submissionId"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty()),
                "agenda_context_unconfirmed"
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
                        row["messageId"] == p.message_id
                            && row["semanticSha256"] == digest
                            && (row["state"] == "pending"
                                || (row["state"] == "context_persisted"
                                    && row["receipt"]["messageId"] == p.message_id
                                    && row["receipt"]["threadId"] == self.thread))
                    }),
                "agenda_context_unconfirmed"
            );
        } else {
            let mut envelope = Envelope {
                version: if view.is_some() { 2 } else { 1 },
                owner_id: self.session.clone(),
                thread_id: self.thread.clone(),
                runtime_generation: self.generation,
                message: Message {
                    images: Vec::new(),
                    id,
                    source: Source {
                        kind: SourceKind::Service,
                        id: "cutex-agendas".into(),
                    },
                    event_type: "project_agendas".into(),
                    delivery: Delivery::Passive,
                    text,
                },
                view,
                semantic_sha256: String::new(),
            };
            envelope.semantic_sha256 = envelope.digest();
            let reply = handle.request(
                "thread/externalInput/submit",
                serde_json::to_value(&envelope)?,
            )?;
            let receipt: crate::app_server::external_input::Response =
                serde_json::from_value(reply)?;
            receipt.validate(
                &crate::launch::stock::ExternalInputBinding {
                    version: 1,
                    owner_id: self.session.clone(),
                    thread_id: self.thread.clone(),
                    runtime_generation: self.generation,
                    canonical_byte_limit: Default::default(),
                },
                &[envelope.key()],
            )?;
            ensure!(
                matches!(
                    receipt.statuses[0].delivery_state,
                    crate::app_server::external_input::DeliveryState::Pending
                        | crate::app_server::external_input::DeliveryState::ContextPersisted
                ),
                "agenda_context_unconfirmed"
            );
        }
        Ok(())
    }
    fn before_turn(&self, handle: &AppServerHandle) -> Result<()> {
        let scopes = tools::context_scopes(&self.session)?;
        if scopes.is_empty() {
            self.epoch
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .delivered = None;
            return Ok(());
        }
        // Model inputs wait for their passive preamble. Notifications must still
        // be able to advance the epoch while the adapter replies to a request.
        let (boundary, delivered) = {
            let epoch = self.epoch.lock().unwrap_or_else(|e| e.into_inner());
            (epoch.boundary.clone(), epoch.delivered.clone())
        };
        let id = format!(
            "agenda-context-{}",
            crate::approvals::request_digest(&json!([
                self.session,
                self.thread,
                self.generation,
                boundary,
                scopes
            ]))
        );
        let startup = delivered.as_ref() != Some(&id);
        let store = Store::for_host()?;
        let mut pending = Vec::new();
        for (project, term) in &scopes {
            if store.has_member_results(project, term.0)? {
                pending.push((project, term));
            }
        }
        if !startup && pending.is_empty() {
            return Ok(());
        }
        let current = crate::session::store::shared_session_row(&self.session)?;
        let Some(record) = current.filter(|r| {
            r.runtime_generation == self.generation
                && r.app_server_thread_id() == Some(self.thread.as_str())
        }) else {
            return Ok(());
        };
        let projects = scopes.keys().cloned().collect::<Vec<_>>();
        let snapshot = startup.then(|| super::context::open_snapshot(&self.session, &projects)).transpose()?;
        let limit = if (snapshot.as_ref().is_none_or(|value| value.lines.is_empty()) && pending.is_empty())
            || self.legacy
            || record.runtime_backend == CutexSessionRuntimeBackend::ClaudeSubscription
        {
            ReceiverLimit::Off
        } else {
            let policy = crate::app_server::external_input::size::canonical_policy(
                &self.session,
                &record,
                self.generation,
            )?;
            ReceiverLimit::from_policy(&policy)
        };
        if let Some(snapshot) = snapshot {
            let packet = blocks(&id, &snapshot.lines, limit.budget(0))?;
            let view = if packet.len() == 1 && !self.legacy && handle.initialize_response()
                .is_some_and(crate::app_server::external_input::structured_view_supported) {
                snapshot.revisions.map(|objects| crate::app_server::external_input::view::StructuredView {
                    schema: "cutex.state-snapshot.v1".into(),
                    data: json!({
                        "kind": "agenda",
                        "scope": crate::approvals::request_digest(&json!(scopes)),
                        "objects": objects,
                        "protected": snapshot.protected,
                    }),
                })
            } else {
                None
            };
            let busy = self.dispatch.lock().unwrap_or_else(|e| e.into_inner());
            let mut busy = self
                .available
                .wait_while(busy, |busy| *busy)
                .unwrap_or_else(|e| e.into_inner());
            *busy = true;
            drop(busy);
            let _dispatch = Dispatch(self);
            let needed = {
                let epoch = self.epoch.lock().unwrap_or_else(|e| e.into_inner());
                epoch.boundary == boundary && epoch.delivered.as_ref() != Some(&id)
            };
            if needed {
                for (key, text) in packet {
                    if tools::context_scopes(&self.session)? != scopes
                        || self
                            .epoch
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .boundary
                            != boundary
                    {
                        return Ok(());
                    }
                    self.submit(handle, key, text, view.clone())?;
                }
                let mut epoch = self.epoch.lock().unwrap_or_else(|e| e.into_inner());
                if epoch.boundary == boundary {
                    epoch.delivered = Some(id);
                }
            }
        }
        for (project, term) in pending {
            let current_director = || -> Result<bool> {
                Ok(
                    tools::context_scopes(&self.session)?.get(project) == Some(term)
                        && matches!(
                            tools::rights(&self.session)?.get(project),
                            Some(Role::Director)
                        ),
                )
            };
            if !current_director()? {
                continue;
            }
            let scope = crate::approvals::request_digest(&json!([
                self.session,
                self.thread,
                self.generation,
                term
            ]));
            if let Some(batch) =
                store.member_batch(project, term.0, &scope, &self.session, limit.budget(0))?
            {
                for (key, text) in batch.blocks {
                    if !current_director()? {
                        return Ok(());
                    }
                    self.submit(handle, key, text, None)?;
                }
                store.finish_member_batch(project, term.0, &batch.id, &self.session)?;
            }
        }
        Ok(())
    }
}
impl RequestHook for Hook {
    fn before(&self, handle: &AppServerHandle, message: &Value) {
        if triggers_turn(message, &self.thread) {
            if let Err(e) = self.before_turn(handle) {
                eprintln!(
                    "project agenda context unavailable for {}: {e:#}",
                    self.session
                );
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
    fn observe(&self, _: &AppServerHandle, event: &AppServerEvent) {
        let AppServerEvent::Notification(n) = event else {
            return;
        };
        let Some(p) = &n.params else {
            return;
        };
        if p["threadId"].as_str().is_some_and(|id| id != self.thread) {
            return;
        }
        if n.method == "thread/compacted"
            || (n.method == "item/completed" && p["item"]["type"] == "contextCompaction")
        {
            self.epoch
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .compacted(p["turnId"].as_str(), p["item"]["id"].as_str());
        }
    }
}
pub(crate) fn install(handle: &AppServerHandle, session: &str, thread: &str, generation: u64) {
    let Ok(Some(record)) = crate::session::store::shared_session_row(session) else {
        return;
    };
    let legacy = matches!(
        record.runtime_backend,
        CutexSessionRuntimeBackend::Dsh
            | CutexSessionRuntimeBackend::Kimi
            | CutexSessionRuntimeBackend::Antigravity
    );
    if !legacy
        && !handle
            .initialize_response()
            .is_some_and(|i| i["externalInputVersion"] == 1)
    {
        return;
    }
    handle.install_agenda_hook(Arc::new(Hook {
        session: session.into(),
        thread: thread.into(),
        generation,
        legacy,
        dispatch: Mutex::new(false),
        available: Condvar::new(),
        epoch: Mutex::default(),
    }));
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn project_agendas_large_summary_packs_whole_lines_with_canonical_escaping() {
        let lines: Vec<_> = (0..120)
            .map(|n| format!("{n} {}", "\\\"研究".repeat(16)))
            .collect();
        for limit in [ReceiverLimit::Item(900), ReceiverLimit::RawText(500)] {
            let budget = limit.budget(0);
            let output = blocks("context", &lines, budget).unwrap();
            assert!(output.len() > 1);
            let mut actual = Vec::new();
            for (id, text) in &output {
                assert!(budget.fits_text(
                    id,
                    &service_source("cutex-agendas"),
                    "project_agendas",
                    text
                ));
                actual.extend(
                    text.strip_prefix("<project-agendas>\n")
                        .unwrap()
                        .strip_suffix("\n</project-agendas>")
                        .unwrap()
                        .lines(),
                );
            }
            assert_eq!(actual, lines);
        }
        assert!(blocks("context", &[], ReceiverLimit::Off.budget(0))
            .unwrap()
            .is_empty());
    }
    #[test]
    fn project_agendas_compaction_pair_is_one_boundary_and_the_next_item_is_distinct() {
        let mut epoch = Epoch::default();
        epoch.compacted(Some("turn"), None);
        epoch.delivered = Some("one".into());
        epoch.compacted(Some("turn"), Some("item1"));
        assert!(epoch.delivered.is_some());
        epoch.compacted(Some("turn"), Some("item2"));
        assert!(epoch.delivered.is_none());
        epoch.delivered = Some("two".into());
        epoch.compacted(Some("turn"), None);
        assert_eq!(epoch.delivered.as_deref(), Some("two"));
    }
}
