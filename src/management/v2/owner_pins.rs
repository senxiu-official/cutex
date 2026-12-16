//! 备忘 for the owner (capability `owner-pins`): `GET /v2/owner-pins
//! ?state=open|all&agentId=&limit=` (every open pin, plus up to `limit`
//! resolved ones newest first with `all`), `PATCH /v2/owner-pins/{id}`
//! `{state: open|done|dropped, expectedRevision?}` and `DELETE
//! /v2/owner-pins/{id}`. Root only (incl. device / client tokens), like
//! owner notifications. Changes publish host event `cutex/ownerPin/changed`
//! `{pin}` or `{pinId, deleted: true}`. Persistence: crate::owner_pins.
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::owner_pins::{publish_deleted, publish_pin, text, OwnerPinsStore, PinError, State, RESOLVED_PAGE, MAX_ANSWER_TEXT, MAX_NOTE_CHARS, store::AnswerInput};
use serde::Deserialize;
use serde_json::{json, Value};
use std::net::TcpStream;
use crate::management::server::ManagementRequestContext;
use crate::owner_pins::store::{PendingReply, reply_lane};
use super::server::ValidatedCutexRequest;
use super::user_input::{InputDelivery, UserInputExecutionError, UserInputRepository};

pub const PATH: &str = "/v2/owner-pins";
const MAX_REQUEST_BYTES: usize = 4096;

pub fn is_path(path: &str) -> bool {
    let path = path.split('?').next().unwrap_or(path);
    path == PATH || answer_id(path).is_some() || path.strip_prefix("/v2/owner-pins/").is_some_and(|id| !id.is_empty() && !id.contains('/'))
}

fn answer_id(path: &str) -> Option<&str> {
    path.strip_prefix("/v2/owner-pins/")?.strip_suffix("/answer").filter(|id| valid_id(id))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Patch {
    state: String,
    #[serde(default)]
    expected_revision: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AnswerRequest {
    expected_revision: u64,
    option_index: Option<usize>,
    text: Option<String>,
    note: Option<String>,
}

impl AnswerRequest {
    fn into_input(self) -> Result<AnswerInput, PinError> {
        let note = self.note.as_deref().filter(|note| !note.trim().is_empty())
            .map(|note| text(note, "note", MAX_NOTE_CHARS, true)).transpose()?;
        match (self.option_index, self.text.as_deref()) {
            (Some(index), None) => Ok(AnswerInput::Option { index, note }),
            (None, Some(answer)) => Ok(AnswerInput::Custom { text: text(answer, "text", MAX_ANSWER_TEXT, true)?, note }),
            _ => Err(bad("give exactly one of optionIndex and text")),
        }
    }
}

fn valid_id(id: &str) -> bool {
    id.len() <= 80 && id.strip_prefix("pin-").is_some_and(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'))
}

fn bad(message: impl Into<String>) -> PinError {
    PinError::Invalid(message.into())
}

fn execute(request: &SimpleHttpRequest, reply_authorized: bool) -> Result<Value, PinError> {
    let path = request.path.split('?').next().unwrap_or(&request.path);
    if path == PATH {
        if request.method=="POST" {
            #[derive(Deserialize)] #[serde(rename_all="camelCase",deny_unknown_fields)]
            struct Create {action_id:String,kind:String,title:String,detail:Option<String>,agent_id:Option<String>}
            if request.body.len()>16*1024 {return Err(bad("request body is too large"))}
            let a:Create=serde_json::from_slice(&request.body).map_err(|_|bad("invalid request"))?;
            if a.kind!="note" {return Err(bad("owner creation supports kind note"))}
            let pin=OwnerPinsStore::open_default()?.owner_create_note(&a.action_id,&a.title,a.detail.as_deref(),a.agent_id.as_deref(),chrono::Utc::now())?;
            publish_pin(&pin);return Ok(json!(pin));
        }
        let q = |key| crate::http::query::query_value(&request.path, key).filter(|v| !v.is_empty());
        let all = match q("state").as_deref() {
            None | Some("open") => false,
            Some("all") => true,
            Some(_) => return Err(bad("state must be open or all")),
        };
        let agent = q("agentId");
        if agent.as_deref().is_some_and(|a| a.len() > 200 || !a.bytes().all(|b| b.is_ascii_alphanumeric() || b".-_:".contains(&b))) {
            return Err(bad("agentId: a cutex session id"));
        }
        let limit = match q("limit") {
            None => RESOLVED_PAGE,
            Some(v) => v.parse::<usize>().ok().filter(|n| (1..=RESOLVED_PAGE).contains(n)).ok_or_else(|| bad(format!("limit must be 1..{RESOLVED_PAGE}")))?,
        };
        let list = OwnerPinsStore::open_default()?.owner_list(all, agent.as_deref(), limit)?;
        return Ok(json!({"hostId": crate::platform::host::current_host_name(), "pins": list.pins, "openCount": list.open_count}));
    }
    if request.path.contains('?') {
        return Err(bad("pin-by-id operations do not accept query parameters"));
    }
    if let Some(id) = answer_id(path) {
        if request.body.len() > 32 * 1024 { return Err(bad("request body is too large")); }
        let answer: AnswerRequest = serde_json::from_slice(&request.body).map_err(|_| bad("invalid answer request"))?;
        let revision = answer.expected_revision;
        let pin = OwnerPinsStore::open_default()?.owner_answer(id, revision, answer.into_input()?, chrono::Utc::now())?;
        publish_pin(&pin);
        return Ok(json!({"pin": pin}));
    }
    let id = path.strip_prefix("/v2/owner-pins/").unwrap_or_default();
    if !valid_id(id) {
        return Err(bad("a pin id is required"));
    }
    let store = OwnerPinsStore::open_default()?;
    if request.method == "DELETE" {
        store.owner_delete(id)?;
        publish_deleted(id);
        return Ok(json!({"deleted": true, "pinId": id}));
    }
    if request.body.len() > MAX_REQUEST_BYTES {
        return Err(bad("request body is too large"));
    }
    let patch: Patch = serde_json::from_slice(&request.body).map_err(|error| bad(format!("invalid request: {error}")))?;
    let state = State::parse(&patch.state).ok_or_else(|| bad("state must be open, done or dropped"))?;
    let pin = store.set_state_for_client(id, state, patch.expected_revision, chrono::Utc::now(), reply_authorized)?;
    publish_pin(&pin);
    Ok(json!({"pin": pin}))
}

pub fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest, reply_authorized: bool) -> anyhow::Result<()> {
    let path = request.path.split('?').next().unwrap_or(&request.path);
    let allowed = if path == PATH { request.method == "GET" || request.method=="POST" }
        else if answer_id(path).is_some() { request.method == "POST" }
        else { request.method == "PATCH" || request.method == "DELETE" };
    if !allowed {
        return super::server::write_v2_error(stream, 405, "Method Not Allowed", "method_not_allowed",
            "use GET or POST for /v2/owner-pins, PATCH or DELETE for a pin, and POST to answer", false, json!({}));
    }
    match execute(request, reply_authorized) {
        Ok(value) => write_json_response(stream, 200, "OK", &value),
        Err(error) => {
            let (status, reason) = match &error {
                PinError::Invalid(_) | PinError::NotDecision | PinError::CustomDisabled | PinError::OptionsRequireDecision => (400, "Bad Request"),
                PinError::NotFound => (404, "Not Found"),
                PinError::RevisionConflict(_) | PinError::NotOpen | PinError::IdempotencyConflict | PinError::AnswerConflict => (409, "Conflict"),
                PinError::TooManyOpen(_) | PinError::HostFull | PinError::RateLimited => (429, "Too Many Requests"),
                PinError::Storage(_) => (503, "Service Unavailable"),
            };
            let (code, message) = error.code();
            let code = match code {
                "invalid_arguments" => "invalid_request",
                "persistence_unavailable" => "owner_pins_unavailable",
                other => other,
            };
            let details = match error {
                PinError::RevisionConflict(current) => json!({"currentRevision": current}),
                _ => json!({}),
            };
            super::server::write_v2_error(stream, status, reason, code, &message, matches!(status, 503), details)
        }
    }
}

/// The host daemon owns delivery. Persisting the answer and its outbox entry
/// is one transaction, so a desktop disconnect cannot lose the reply.
pub fn spawn_replies(context: ManagementRequestContext) -> anyhow::Result<()> {
    std::thread::Builder::new().name("owner-pin-replies".into()).spawn(move || loop {
        if let Err(error) = flush_replies(context) {
            eprintln!("owner pin replies: {error:#}");
        }
        crate::checked_operation!(RetrySleep, std::thread::sleep(std::time::Duration::from_secs(2)));
    })?;
    Ok(())
}

fn flush_replies(context: ManagementRequestContext) -> anyhow::Result<()> {
    let Some(store) = OwnerPinsStore::existing().map_err(|e| anyhow::anyhow!(e.code().1))? else { return Ok(()); };
    flush_pending(&store, chrono::Utc::now(), |reply| submit_reply(context, reply))
}

enum ReplyOutcome {
    Delivered,
    Retry(&'static str),
    Terminal(&'static str),
}

fn flush_pending(store: &OwnerPinsStore, now: chrono::DateTime<chrono::Utc>, submit: impl Fn(&PendingReply) -> anyhow::Result<ReplyOutcome>) -> anyhow::Result<()> {
    for reply in store.pending_replies(now).map_err(|e| anyhow::anyhow!(e.code().1))? {
        let _guard = reply_lane(&reply.pin_id).lock().map_err(|_| anyhow::anyhow!("owner pin reply lane poisoned"))?;
        if !store.reply_is_pending(&reply).map_err(|e| anyhow::anyhow!(e.code().1))? { continue; }
        let outcome = match submit(&reply).unwrap_or(ReplyOutcome::Retry("delivery_unavailable")) {
            ReplyOutcome::Delivered => store.finish_reply(&reply),
            ReplyOutcome::Retry(reason) => {
                if reply.attempts == 0 || (reply.attempts + 1).is_power_of_two() {
                    eprintln!("warning: owner pin reply {} deferred for {} ({reason}; attempt {})",
                        reply.message_id, reply.agent_id, reply.attempts + 1);
                }
                store.postpone_reply(&reply, now)
            }
            ReplyOutcome::Terminal(reason) => {
                store.terminate_reply(&reply, reason).map_err(|e| anyhow::anyhow!(e.code().1))?;
                eprintln!("warning: owner pin reply {} ended without delivery to {} ({reason})", reply.message_id, reply.agent_id);
                Ok(())
            }
        };
        outcome.map_err(|e| anyhow::anyhow!(e.code().1))?;
    }
    Ok(())
}

fn reply_request(reply: &PendingReply) -> ValidatedCutexRequest {
    ValidatedCutexRequest {
        request_id: reply.message_id.clone(),
        method: "cutex/userInput/submit".into(),
        params: json!({"clientUserMessageId": reply.message_id, "origin": {"kind": "other", "clientId": "owner-pin"},
            "strategy": "auto", "input": [{"type": "text", "text": reply.text, "text_elements": []}], "startIfOffline": true}),
    }
}

fn submit_reply(context: ManagementRequestContext, reply: &PendingReply) -> anyhow::Result<ReplyOutcome> {
    let session_id = &reply.agent_id;
    let lane = super::server::cutex_request_lock(session_id)?;
    let _operation = lane.lock().map_err(|_| anyhow::anyhow!("session input lock poisoned"))?;
    let recipient_deleted = |registry: &crate::im::registry::ImRegistry| -> anyhow::Result<bool> {
        Ok(crate::session::store::shared_session_row(session_id)?.is_none() && !registry.sessions.contains_key(session_id))
    };
    deliver_reply(reply, super::user_input::user_input_repository()?,
        || recipient_deleted(&(context.load_registry)()?), |request| {
        let events = super::repository::management_v2_repository()?;
        let registry = (context.load_registry)()?;
        let Some(session) = super::server::owner_session_resource(session_id, &registry, context.load_runtime_status, events, true)? else {
            return Ok(if recipient_deleted(&registry)? {
                ReplyOutcome::Terminal("recipient_deleted")
            } else {
                ReplyOutcome::Retry("recipient_unavailable")
            });
        };
        // This outbox only accepts answers from owner-authenticated paths.
        let _owner = crate::management::users::authenticated_owner_request(true);
        let result = super::offline_submit::dispatch_owner_submit(events, context,
            Some(crate::management::control_plane::HumanManagementPrincipal::authenticated()), session_id, &session, request);
        if let Ok(value) = &result {
            if super::server::owner_message_landed(value) {
                if let Some(disposition) = value["disposition"].as_str() {
                    crate::asks::control::owner_message_release_pause(session_id, disposition);
                }
            }
        }
        Ok(submission_outcome(result))
    })
}

fn deliver_reply(reply: &PendingReply, queue: &UserInputRepository, recipient_deleted: impl FnOnce() -> anyhow::Result<bool>,
    submit: impl FnOnce(&ValidatedCutexRequest) -> anyhow::Result<ReplyOutcome>) -> anyhow::Result<ReplyOutcome> {
    let receipt = queue.delivery(&reply.agent_id, &reply.message_id)?;
    // The user-input store retains the proof if the daemon stopped after
    // sending. A recorded uncertain delivery waits for native settlement.
    if matches!(receipt, Some(InputDelivery::Accepted { .. })) { return Ok(ReplyOutcome::Delivered); }
    if super::input_disposal::requested(&reply.agent_id, &reply.message_id)? {
        return Ok(ReplyOutcome::Terminal("input_disposed"));
    }
    if receipt.is_some() {
        return Ok(if recipient_deleted()? { ReplyOutcome::Terminal("recipient_deleted") }
            else { ReplyOutcome::Retry("awaiting_native_settlement") });
    }
    submit(&reply_request(reply))
}

fn submission_outcome(result: Result<Value, UserInputExecutionError>) -> ReplyOutcome {
    match result {
        Ok(value) if super::server::owner_message_landed(&value) => ReplyOutcome::Delivered,
        Err(error) if error.code == "input_disposed" => ReplyOutcome::Terminal("input_disposed"),
        Err(error) if error.outcome_unknown => ReplyOutcome::Retry("awaiting_native_settlement"),
        _ => ReplyOutcome::Retry("submit_unavailable"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::user_input::{QueueEnqueueDecision, UserInputDisposition, UserInputStrategy, UserInputSubmitCommand, UserInputSubmitExecution, user_input_repository};

    #[test]
    fn paths() {
        assert!(is_path("/v2/owner-pins") && is_path("/v2/owner-pins?state=all") && is_path("/v2/owner-pins/pin-1"));
        assert!(is_path("/v2/owner-pins/pin-1/answer"));
        assert!(!is_path("/v2/owner-pinsx") && !is_path("/v2/owner-pins/a/b") && !is_path("/v2/owner-pins/"));
        assert!(valid_id("pin-0a1b-2c") && !valid_id("pin-") && !valid_id("pin-../x") && !valid_id("note-1"));
    }

    #[test]
    fn owner_pin_reply_uses_stable_owner_submission_and_requests_offline_start() {
        let reply = PendingReply { pin_id: "pin-ab".into(), message_id: "owner-pin-reply-pin-ab-r3".into(), agent_id: "cutex.recipient".into(), text: "Owner reply to your owner_pin pin-ab".into(), attempts: 0 };
        let first = reply_request(&reply);
        assert_eq!(first, reply_request(&reply));
        assert_eq!(first.method, "cutex/userInput/submit");
        assert_eq!(first.params["clientUserMessageId"], "owner-pin-reply-pin-ab-r3");
        assert_eq!(first.params["strategy"], "auto");
        assert_eq!(first.params["startIfOffline"], true);
        assert_eq!(first.params["input"][0]["text"], reply.text);
    }

    fn fixture_session_submit(command: UserInputSubmitCommand) -> Result<UserInputSubmitExecution, UserInputExecutionError> {
        let queue = user_input_repository().unwrap();
        let id = &command.params.client_user_message_id;
        let session = &command.cutex_session_id;
        let mut result = UserInputSubmitExecution {
            join_refusal: None, queued_reason: None, disposition: UserInputDisposition::Started,
            app_server_accepted: true, native_request_id: Some(json!(1)), native_method: Some("turn/start".into()),
            turn_id: Some("turn-fixture".into()), queue: None, queue_paused: false, passive_notes: None,
        };
        if command.params.strategy == UserInputStrategy::Queue {
            let queued = queue.enqueue(session, &command.thread_id, &command.management_request_id, &command.params).unwrap();
            let QueueEnqueueDecision::Queued(item) = queued else { panic!("expected first offline enqueue") };
            result.disposition = UserInputDisposition::Queued;
            result.app_server_accepted = false;
            result.native_request_id = None;
            result.native_method = None;
            result.turn_id = None;
            result.queue = Some(item);
        } else {
            queue.register_identity(session, &command.params).unwrap();
            assert!(queue.set_delivery(session, id, None, Some(InputDelivery::Accepted {
                thread_id: command.thread_id, turn_id: result.turn_id.clone(), accepted_at: chrono::Utc::now().to_rfc3339(),
            })).unwrap());
        }
        Ok(result)
    }

    #[test]
    fn owner_pin_reply_delivery_recovers_after_acceptance_and_starts_an_offline_session() {
        use crate::owner_pins::{store::AgentCaller, tool};
        let _home = crate::config::paths::test_home_env_lock();
        let root = crate::owner_pins::test_root("pin-reply-delivery");
        let store = OwnerPinsStore::open(root.join("pins")).unwrap();
        let events = super::super::repository::EventRepository::open(&root.join("events"), crate::platform::host::current_host_name()).unwrap();
        let queue = user_input_repository().unwrap();
        let caller = AgentCaller { agent_id: format!("cutex.{}", uuid::Uuid::new_v4()), agent_name: None, turn_id: None };
        let session = &caller.agent_id;
        let now = chrono::Utc::now();
        let pin = store.agent_write(&caller, tool::request(json!({"kind":"decide","title":"Release date?"})).unwrap(),
            "create", "digest", now).unwrap().1.unwrap();
        let answer = |text: &str| AnswerInput::Custom { text: text.into(), note: None };
        store.owner_answer(&pin.pin_id, 1, answer("Thursday"), now).unwrap();
        let reply = store.pending_replies(now).unwrap().pop().unwrap();
        let view = |connected| json!({"native":{"threadId":"thread-fixture"},
            "runtime":{"backend":"host","status":"idle","appServerConnected":connected,"runtimeGeneration":1}});
        let first = deliver_reply(&reply, queue, || Ok(false), |request| {
            let submitted = super::super::offline_submit::dispatch_with(&events, fixture_session_submit, session,
                &view(true), request, |_| panic!("connected session must not start twice"))
                .expect("the online reply reached the session input pipeline");
            Ok(submission_outcome(Ok(submitted)))
        }).unwrap();
        assert!(matches!(first, ReplyOutcome::Delivered));
        assert!(store.reply_is_pending(&reply).unwrap(), "worker has not acknowledged the accepted reply yet");
        drop(store);
        let store = OwnerPinsStore::open(root.join("pins")).unwrap();
        flush_pending(&store, now, |reply| deliver_reply(reply, queue, || Ok(false), |_| panic!("accepted reply must not be sent twice"))).unwrap();
        assert!(store.pending_replies(now).unwrap().is_empty());
        assert!(matches!(queue.delivery(session, &reply.message_id).unwrap(), Some(InputDelivery::Accepted { .. })));

        let reopened = store.owner_set_state(&pin.pin_id, State::Open, Some(2), now).unwrap();
        store.owner_answer(&pin.pin_id, reopened.revision, answer("Friday"), now).unwrap();
        let plans = std::cell::RefCell::new(Vec::new());
        flush_pending(&store, now, |reply| deliver_reply(reply, queue, || Ok(false), |request| {
            let submitted = super::super::offline_submit::dispatch_with(&events, fixture_session_submit, session,
                &view(false), request, |plan| plans.borrow_mut().push(plan))
                .expect("the offline reply reached the durable queue");
            Ok(submission_outcome(Ok(submitted)))
        })).unwrap();
        let plans = plans.into_inner();
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].cutex_session_id, *session);
        assert!(store.pending_replies(now).unwrap().is_empty());
        let (_, queued) = queue.list(session).unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].client_user_message_id, plans[0].submit_request_id);
        assert_ne!(queued[0].client_user_message_id, reply.message_id);
        assert!(serde_json::to_string(&queued[0].input).unwrap().contains("revision 4):\\nAnswer: Friday"));
        drop(events);
        std::fs::remove_dir_all(root).unwrap();
    }
}
