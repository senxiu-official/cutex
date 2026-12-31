//! 备忘 for the owner (capability `owner-pins`): `GET /v2/owner-pins
//! ?state=open|all&agentId=&limit=` (every open pin, plus up to `limit`
//! resolved ones newest first with `all`), `PATCH /v2/owner-pins/{id}`
//! `{state: open|done|dropped, expectedRevision?}` and `DELETE
//! /v2/owner-pins/{id}`. Root only (incl. device / client tokens), like
//! owner notifications. Changes publish host event `cutex/ownerPin/changed`
//! `{pin}` or `{pinId, deleted: true}`. Persistence: crate::owner_pins.
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::owner_pins::{publish_deleted, publish_pin, valid_id, OwnerPinsStore, PinError, State, RESOLVED_PAGE, store::AnswerInput};
use serde::Deserialize;
use serde_json::{json, Value};
use std::net::TcpStream;
use crate::management::server::ManagementRequestContext;
use crate::owner_pins::store::{PendingReply, RevokedReply};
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
        AnswerInput::from_fields(self.option_index, self.text.as_deref(), self.note.as_deref())
    }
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
    let (pin, revoked) = store.set_state_for_client(id, state, patch.expected_revision, chrono::Utc::now(), reply_authorized)?;
    if let Some(revoked) = revoked { dispose_revoked_reply(&store, &revoked, request_disposal); }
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
                PinError::OwnerNoteImmutable | PinError::NotAuthor => (403, "Forbidden"),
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
    // Walk every bounded page each round, so revocations whose disposal keeps
    // failing never starve the ones after them.
    let mut after = None;
    loop {
        let page = store.pending_revocations(after.as_ref()).map_err(|e| anyhow::anyhow!(e.code().1))?;
        for revoked in &page { dispose_revoked_reply(&store, revoked, request_disposal); }
        if page.len() < crate::owner_pins::store::REVOCATION_PAGE { break; }
        after = page.last().cloned();
    }
    flush_pending(&store, chrono::Utc::now(), |reply| submit_reply(context, reply))
}

#[derive(Clone, Copy)]
enum ReplyOutcome {
    Delivered,
    Retry(&'static str),
    Terminal(&'static str),
}

fn flush_pending(store: &OwnerPinsStore, now: chrono::DateTime<chrono::Utc>, submit: impl Fn(&PendingReply) -> anyhow::Result<ReplyOutcome>) -> anyhow::Result<()> {
    for reply in store.pending_replies(now).map_err(|e| anyhow::anyhow!(e.code().1))? {
        // Claim, hand off and record the result without any process lock. The
        // claim is exclusive (a second worker skips the reply) and each result
        // is a single statement on this claim, so a reopen that deleted the
        // entry, or a re-answer that replaced it, makes the result a no-op.
        let Some(claim) = store.claim_reply(&reply, now).map_err(|e| anyhow::anyhow!(e.code().1))? else { continue; };
        let outcome = submit(&reply).unwrap_or(ReplyOutcome::Retry("delivery_unavailable"));
        match outcome {
            ReplyOutcome::Delivered => claim.finish(),
            ReplyOutcome::Retry(_) => claim.postpone(now),
            ReplyOutcome::Terminal(reason) => claim.terminate(reason),
        }.map_err(|e| anyhow::anyhow!(e.code().1))?;
        match outcome {
            ReplyOutcome::Retry(reason) if reply.attempts == 0 || (reply.attempts + 1).is_power_of_two() =>
                eprintln!("warning: owner pin reply {} deferred for {} ({reason}; attempt {})",
                    reply.message_id, reply.agent_id, reply.attempts + 1),
            ReplyOutcome::Terminal(reason) =>
                eprintln!("warning: owner pin reply {} ended without delivery to {} ({reason})", reply.message_id, reply.agent_id),
            _ => {}
        }
    }
    Ok(())
}

fn request_disposal(revoked: &RevokedReply) -> anyhow::Result<()> {
    super::input_disposal::request(&revoked.agent_id, &revoked.message_id).map(|_| ())
}

/// After a reopen committed (and again from the worker for revocations a
/// crash left behind): a reply already handed to delivery is disposed of in
/// the input pipeline, which is checked before native dispatch. The durable
/// revocation is forgotten only once the disposal request is durable. The
/// request is idempotent, so the caller and the worker may race. No lock.
fn dispose_revoked_reply(store: &OwnerPinsStore, revoked: &RevokedReply, dispose: impl FnOnce(&RevokedReply) -> anyhow::Result<()>) {
    let result = dispose(revoked).and_then(|()| store.forget_revocation(revoked).map_err(|e| anyhow::anyhow!(e.code().1)));
    if let Err(error) = result {
        eprintln!("warning: owner pin reply {} revoked by a reopen is not yet disposed for {}: {error:#}",
            revoked.message_id, revoked.agent_id);
    }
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

    /// A reopen while the worker is handing the reply off neither waits for
    /// the handoff nor lets the worker resend or acknowledge afterwards: the
    /// worker holds no lock across `submit`, the reopen deletes the claimed
    /// entry and records it for disposal, and the worker's result is a no-op,
    /// also when the owner has already answered again (a new generation).
    #[test]
    fn a_reopen_during_handoff_revokes_the_claimed_reply_without_a_resend() {
        use crate::owner_pins::{store::AgentCaller, tool};
        let root = crate::owner_pins::test_root("pin-reply-reopen-race");
        let store = OwnerPinsStore::open(root.join("pins")).unwrap();
        let caller = AgentCaller { agent_id: "cutex.reopen-race".into(), agent_name: None, turn_id: None };
        let now = chrono::Utc::now();
        let answer = |text: &str| AnswerInput::Custom { text: text.into(), note: None };
        for (round, outcome) in [ReplyOutcome::Delivered, ReplyOutcome::Retry("submit_unavailable"), ReplyOutcome::Terminal("input_disposed")].into_iter().enumerate() {
            let pin = store.agent_write(&caller, tool::request(json!({"kind":"decide","title":format!("Ship {round}?")})).unwrap(),
                &format!("create-{}", uuid::Uuid::new_v4()), "digest", now).unwrap().1.unwrap();
            store.owner_answer(&pin.pin_id, 1, answer("Yes"), now).unwrap();
            let revoked = std::cell::RefCell::new(None);
            let calls = std::cell::Cell::new(0);
            flush_pending(&store, now, |reply| {
                calls.set(calls.get() + 1);
                // The owner reopens while this reply is being handed off and answers again.
                let (reopened, revoke) = store.set_state_for_client(&pin.pin_id, State::Open, None, now, true).unwrap();
                assert_eq!(reopened.state, State::Open);
                assert_eq!(revoke.as_ref().map(|r| r.message_id.as_str()), Some(reply.message_id.as_str()), "a claimed reply is reported");
                store.owner_answer(&pin.pin_id, reopened.revision, answer("No"), now).unwrap();
                *revoked.borrow_mut() = revoke;
                Ok(outcome)
            }).unwrap();
            assert_eq!(calls.get(), 1);
            let revoked = revoked.into_inner().unwrap();
            assert_eq!(revoked.agent_id, caller.agent_id);
            // The old worker's result touched neither the revocation nor the new generation.
            assert_eq!(store.pending_revocations(None).unwrap(), vec![revoked.clone()]);
            let disposed = std::cell::RefCell::new(Vec::new());
            dispose_revoked_reply(&store, &revoked, |r| { disposed.borrow_mut().push(r.message_id.clone()); Ok(()) });
            assert_eq!(disposed.into_inner(), vec![revoked.message_id.clone()]);
            assert!(store.pending_revocations(None).unwrap().is_empty());
            let fresh = store.pending_replies(now + chrono::Duration::days(1)).unwrap();
            assert_eq!(fresh.len(), 1, "the new answer is still due");
            assert_ne!(fresh[0].message_id, revoked.message_id);
            let delivered = std::cell::RefCell::new(Vec::new());
            flush_pending(&store, now + chrono::Duration::days(1), |reply| {
                assert_ne!(reply.message_id, revoked.message_id, "a revoked reply is never resent");
                delivered.borrow_mut().push(reply.message_id.clone());
                Ok(ReplyOutcome::Delivered)
            }).unwrap();
            assert_eq!(delivered.into_inner(), vec![fresh[0].message_id.clone()]);
            flush_pending(&store, now + chrono::Duration::days(2), |_| panic!("a delivered reply is never resent")).unwrap();
        }
        // A reopen before the claim: nothing was handed off, nothing to dispose of.
        let pin = store.agent_write(&caller, tool::request(json!({"kind":"decide","title":"Later?"})).unwrap(),
            "create-late", "digest", now).unwrap().1.unwrap();
        store.owner_answer(&pin.pin_id, 1, answer("No"), now).unwrap();
        let listed = store.pending_replies(now).unwrap();
        let (_, revoke) = store.set_state_for_client(&pin.pin_id, State::Open, None, now, true).unwrap();
        assert_eq!(revoke, None);
        assert!(store.pending_revocations(None).unwrap().is_empty());
        assert!(store.claim_reply(&listed[0], now).unwrap().is_none(), "a listed but reopened reply cannot be claimed");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Two workers flushing the same due reply at once: the second is held at
    /// a barrier until the first is inside `submit`, then runs a whole flush.
    /// It cannot claim the reply, so the reply is handed off exactly once.
    #[test]
    fn concurrent_flushes_hand_a_reply_off_once() {
        use crate::owner_pins::{store::AgentCaller, tool};
        let root = crate::owner_pins::test_root("pin-reply-concurrent");
        let store = OwnerPinsStore::open(root.join("pins")).unwrap();
        let caller = AgentCaller { agent_id: "cutex.concurrent".into(), agent_name: None, turn_id: None };
        let now = chrono::Utc::now();
        let pin = store.agent_write(&caller, tool::request(json!({"kind":"decide","title":"Twice?"})).unwrap(),
            "create", "digest", now).unwrap().1.unwrap();
        store.owner_answer(&pin.pin_id, 1, AnswerInput::Custom { text: "Once".into(), note: None }, now).unwrap();
        let submitted = std::sync::atomic::AtomicUsize::new(0);
        let (entered, in_submit) = std::sync::mpsc::channel();
        let (finished, second_done) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let (store_ref, submitted_ref) = (&store, &submitted);
            let first = scope.spawn(move || flush_pending(store_ref, now, |_| {
                submitted_ref.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                entered.send(()).unwrap();
                second_done.recv_timeout(std::time::Duration::from_secs(30)).expect("second worker finished");
                Ok(ReplyOutcome::Delivered)
            }));
            in_submit.recv_timeout(std::time::Duration::from_secs(30)).expect("first worker is handing off");
            assert_eq!(store.pending_replies(now).unwrap().len(), 1, "the reply is still listed while in flight");
            flush_pending(&store, now, |_| {
                submitted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(ReplyOutcome::Delivered)
            }).unwrap();
            finished.send(()).unwrap();
            first.join().unwrap().unwrap();
        });
        assert_eq!(submitted.into_inner(), 1);
        assert!(store.pending_replies(now).unwrap().is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }
}