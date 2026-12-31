use super::*;
use crate::memory::store::history::plan as memory_plan;
use crate::asks::{agent_pause, store::AskStore};
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::management::server::ManagementRequestContext;
use crate::management::v2::{history_revert, repository::management_v2_repository, server, session};
use crate::management::v2::user_input::UserInputExecutionError;
use std::net::TcpStream;

pub fn session_id(path: &str) -> Option<String> {
    let encoded = path.strip_prefix("/v2/sessions/")?.strip_suffix("/incoming-review")?;
    server::decode_session_id(encoded)
}

pub fn command(method: &str) -> bool {
    matches!(method, PREPARE_METHOD | CONFIRM_METHOD | CLOSE_METHOD | ITEM_METHOD | RULE_METHOD)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    request_id: String,
    method: String,
    params: Value,
}

#[derive(Default)]
struct Page {
    review_id: Option<String>,
    after: i64,
    historic_after: usize,
    memory_after: usize,
    outbound_after: usize,
    limit: usize,
    status: String,
}

impl Page {
    fn parse(path: &str) -> anyhow::Result<Self> {
        let mut page = Self { limit: 50, status: "waiting".into(), ..Self::default() };
        let query = path.split_once('?').map_or("", |(_, query)| query);
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            let invalid = || refusal("invalid_params", json!({"field": key}));
            match key.as_ref() {
                "revertReviewId" if valid_id(&value) => page.review_id = Some(value.into_owned()),
                "cursor" => page.after = value.parse::<i64>().ok().filter(|value| *value >= 0).ok_or_else(invalid)?,
                "limit" => page.limit = value.parse::<usize>().ok().filter(|value| (1..=100).contains(value)).ok_or_else(invalid)?,
                "historicalCursor" => page.historic_after = value.parse().map_err(|_| invalid())?,
                "memoryCursor" => page.memory_after = value.parse().map_err(|_| invalid())?,
                "outboundCursor" => page.outbound_after = value.parse().map_err(|_| invalid())?,
                "status" if matches!(value.as_ref(), "waiting" | "all" | "pending" | "possiblyRead" | "released" | "abandoned")
                    => page.status = value.into_owned(),
                _ => return Err(invalid()),
            }
        }
        Ok(page)
    }
}

fn authorize(request: &SimpleHttpRequest, owner: bool, session_id: &str) -> anyhow::Result<(NoteAuthor, Option<String>)> {
    if owner {
        return Ok((NoteAuthor { kind: "owner".into(), display_name: "Owner".into() }, None));
    }
    use crate::agent_bus::alarms::retire::{self, Actor};
    let denied = || refusal("cutex_method_denied", json!({}));
    let Ok(Actor::Director(actor)) = retire::director_actor(&request.headers) else {
        return Err(denied());
    };
    if actor == session_id {
        return Err(denied());
    }
    let roster = crate::agent_management::AgentManagementStore::open_default()?;
    let snapshot = roster.directory_snapshot_shared()?;
    validate_director(&snapshot, &actor, session_id)?;
    let display_name = snapshot.agents.values().find(|entry| entry.cutex_session_id.as_str() == actor)
        .map(|entry| entry.spec.name.clone()).unwrap_or_else(|| actor.clone());
    Ok((NoteAuthor { kind: "director".into(), display_name }, Some(actor)))
}

fn validate_director(snapshot: &crate::agent_management::AgentManagementSnapshot, actor: &str, session_id: &str) -> anyhow::Result<()> {
    let denied = || refusal("cutex_method_denied", json!({}));
    let project = crate::memory::project_for_session(&snapshot, session_id).ok_or_else(denied)?;
    let (Some(authority), lifecycle) = crate::agent_management::project_entry(&snapshot, &project).ok_or_else(denied)?
    else { return Err(denied()) };
    if lifecycle.lifecycle != crate::agent_management::ProjectLifecycle::Active
        || authority.authorized_director_session.as_str() != actor
    {
        return Err(denied());
    }
    Ok(())
}

fn under_authority<T>(actor: Option<&str>, session_id: &str, operation: impl FnOnce() -> anyhow::Result<T>) -> anyhow::Result<T> {
    let Some(actor) = actor else { return operation() };
    use crate::asks::pause_admission::{try_with_authority, Admission};
    match try_with_authority(|snapshot| {
        validate_director(snapshot, actor, session_id)?;
        operation()
    })? {
        Admission::Ready(result) => Ok(result),
        Admission::Deferred => Err(refusal("admission_busy", json!({"reasonCode":"hostBusy"}))),
    }
}

pub fn handle_get(
    stream: &mut TcpStream, request: &SimpleHttpRequest, context: ManagementRequestContext,
    session_id: &str, owner: bool,
) -> anyhow::Result<()> {
    let run = || -> anyhow::Result<Value> {
        let (actor, _) = authorize(request, owner, session_id)?;
        let page = Page::parse(&request.path)?;
        let store = Store::open_default()?;
        let session = resource(context, session_id)?;
        super::transport::refresh_source_inbox(&store, session_id)?;
        let hold = store.hold(session_id)?;
        let (items, next) = store.page_with_status(session_id, page.after, page.limit, &page.status)?;
        let review = if let Some(review) = store.read_review(session_id, page.review_id.as_deref())? {
            // A daemon interruption can leave prepare persisted without its
            // pause. Keep it recoverable on the next authoritative read.
            let lock = server::cutex_request_lock(session_id)?;
            let _lane = lock.reserve()?;
            let (actor, actor_session) = authorize(request, owner, session_id)?;
            let (review, pause, preview_error) = refresh(context, &store, session_id, &session, review, &actor, actor_session.as_deref())?;
            let memory=if owner && review.phase==Phase::Ready {
                review.preview.as_ref().and_then(|p|memory_plan::preview(session_id,p,page.memory_after,page.limit)
                    .unwrap_or_else(|_|Some(json!({"coverage":"unavailable","items":[],"nextCursor":null,"planDigest":"",
                        "memberCount":0,"projectId":"","rewindFilesBlockedReason":"memory_rewind_overlap"}))))
            }else{None};
            let mut view=review_view(review, pause, preview_error, &page);
            if let Some(memory)=memory{view["preview"]["memory"]=memory;}
            if !owner {if let Some(obj)=view["receipt"].as_object_mut(){obj.remove("memory");}}
            Some(view)
        } else {
            None
        };
        Ok(json!({
            "items": items, "nextCursor": next.map(|next| next.to_string()), "hold": hold,
            "pendingCount": store.pending_count(session_id)?,
            "localSenderHostId": crate::asks::routing_policy::integration::local_host_id(),
            "review": review, "permissions": {"manage": true, "noteAuthor": actor}
        }))
    };
    match run() {
        Ok(value) => write_json_response(stream, 200, "OK", &value),
        Err(error) => write_error(stream, None, error),
    }
}

pub fn handle_command(
    stream: &mut TcpStream, request: &SimpleHttpRequest, context: ManagementRequestContext,
    session_id: &str, owner: bool,
) -> anyhow::Result<()> {
    let args: Request = match serde_json::from_slice(&request.body) {
        Ok(args) => args,
        Err(error) => return write_error(stream, None, refusal("invalid_params", json!({"diagnostic": error.to_string()}))),
    };
    if !valid_id(&args.request_id) {
        return write_error(stream, None, refusal("invalid_params", json!({"field": "requestId"})));
    }
    let contract = json!({"requestId": args.request_id, "method": args.method, "params": args.params});
    if let Err(error) = crate::management::v2::contract_validation::validate_cutex_request(&contract) {
        return write_error(stream, Some(&args.request_id), refusal("invalid_params", json!({"diagnostic": error})));
    }
    let run = || -> anyhow::Result<Value> {
        let lock = server::cutex_request_lock(session_id)?;
        let _lane = lock.reserve()?;
        let (actor, actor_session) = authorize(request, owner, session_id)?;
        // A committed confirmation still belongs to the same local, active
        // session even if its runtime is migrating or no longer supports revert.
        let session = if args.method == CONFIRM_METHOD {
            session::read_route_resource(session_id, &(context.load_registry)()?, false)?
                .ok_or_else(|| refusal("session_not_found", json!({})))?
        } else {
            resource(context, session_id)?
        };
        let store = Store::open_default()?;
        let result = match args.method.as_str() {
            RULE_METHOD => under_authority(actor_session.as_deref(), session_id,
                || store.set_hold(session_id, &parse(&args.params)?))?,
            ITEM_METHOD => {
                let item = parse(&args.params)?;
                let answer = store.resolve_decision_answer(session_id, &item)?;
                under_authority(actor_session.as_deref(), session_id,
                    || store.decide_with_answer(session_id, &item, &actor, answer))?
            }
            PREPARE_METHOD => {
                check_revert_available(session_id, &session)?;
                let params: PrepareRequest = parse(&args.params)?;
                let (review, pause) = under_authority(actor_session.as_deref(), session_id, || {
                    let review = store.start_review(session_id, &params, session["revision"].as_u64().unwrap_or_default())?;
                    install_pause(&store, session_id, review, &actor, actor_session.as_deref())
                })?;
                let (review,pause)=finish_pause(&store,session_id,review,pause,actor_session.as_deref())?;
                json!({"revertReviewId": review.revert_review_id, "phase": review.phase,
                    "agentPause": pause, "ownsPause": review.owns_pause})
            }
            CLOSE_METHOD => {
                let args: CloseRequest = parse(&args.params)?;
                under_authority(actor_session.as_deref(), session_id, || {
                    let review = store.close_review(session_id, &args)?;
                    close_pause(&store, session_id, review)
                })?
            }
            CONFIRM_METHOD => {
                let mut raw=args.params.clone();
                let selection=take_memory_selection(&mut raw,owner)?;
                let params: ConfirmRequest = parse(&raw)?;
                confirm_or_replay(&store, session_id, &params, actor_session.as_deref(), selection,
                    |review,selection| {
                        let live=resource(context,session_id)?;
                        confirm(context, &store, session_id, &live, &args.request_id, &params,
                            actor_session.as_deref(),selection,review)
                    })?
            }
            _ => return Err(refusal("cutex_method_denied", json!({}))),
        };
        let change = match args.method.as_str() {
            RULE_METHOD => json!({"change":"hold"}),
            ITEM_METHOD => json!({"change":"item", "inputId":result["item"]["inputId"]}),
            _ => json!({"change":"review", "revertReviewId":result["revertReviewId"]}),
        };
        publish_change(session_id, change);
        Ok(result)
    };
    match run() {
        Ok(result) => write_json_response(stream, 200, "OK", &json!({"contractVersion": 2,
            "requestId": args.request_id, "cutexSessionId": session_id, "cutex": {"method": args.method, "result": result}})),
        Err(error) => write_error(stream, Some(&args.request_id), error),
    }
}

pub(super) fn close_pause(store: &Store, session_id: &str, review: Review) -> anyhow::Result<Value> {
    if let Some(receipt) = review.close_receipt {
        return Ok(receipt);
    }
    let pause = agent_pause::resume_review_pause_in_store(
        &AskStore::open_default()?, session_id, &review.requested_pause_id,
    ).map_err(|error| refusal(error.code, json!({"detail": error.detail})))?;
    Ok(store.finish_close(session_id, &review.revert_review_id, pause)?
        .close_receipt.expect("closed review has a pause receipt"))
}
fn parse<T: serde::de::DeserializeOwned>(params: &Value) -> anyhow::Result<T> {
    serde_json::from_value(params.clone()).map_err(|error| refusal("invalid_params", json!({"diagnostic": error.to_string()})))
}

fn resource(context: ManagementRequestContext, session_id: &str) -> anyhow::Result<Value> {
    let registry = (context.load_registry)()?;
    session::session_resource_including_hidden(session_id, &registry, context.load_runtime_status,
        management_v2_repository()?)?.ok_or_else(|| refusal("session_not_found", json!({})))
}

fn install_pause(
    store: &Store, session_id: &str, review: Review, actor: &NoteAuthor, actor_session: Option<&str>,
) -> anyhow::Result<(Review, Value)> {
    let asks = AskStore::open_default()?;
    let pause = if review.phase == Phase::Pausing && review.actual_pause_id.is_none() {
        agent_pause::pause_intent(&asks, session_id, &actor.kind, actor_session, chrono::Utc::now(),
            Some(&review.requested_pause_id))
            .map_err(|error| refusal(error.code, json!({"detail": error.detail})))?["agentPause"].clone()
    } else {
        let state = asks.overview_session(session_id)?;
        agent_pause::view(state.presence.get(session_id).and_then(|presence| presence.agent_pause.as_ref()))
    };
    let review = store.observe_pause(session_id, &review.revert_review_id,
        pause["pauseId"].as_str(), pause["phase"] == "paused")?;
    Ok((review, pause))
}

// Only the durable mutation runs under Director authority. The same pause
// can become ready during the bounded, lock-free wait for Native.
fn finish_pause(store:&Store,id:&str,review:Review,pause:Value,actor:Option<&str>)->anyhow::Result<(Review,Value)> {
    if pause["automaticTurnGate"]!="pending" {return Ok((review,pause));}
    let mut result=json!({"agentPause":pause});
    crate::asks::automatic_gate::finish_agent(&AskStore::open_default()?,id,&mut result);
    let pause=result["agentPause"].take();
    let review=under_authority(actor,id,||store.observe_pause(id,&review.revert_review_id,
        pause["pauseId"].as_str(),pause["phase"]=="paused"))?;
    Ok((review,pause))
}

fn refresh(
    context: ManagementRequestContext, store: &Store, session_id: &str, session: &Value,
    review: Review, actor: &NoteAuthor, actor_session: Option<&str>,
) -> anyhow::Result<(Review, Value, Option<Value>)> {
    let review = if review.phase == Phase::Committing {
        // Receipt access can fail independently of the review database. Keep
        // the authoritative revision visible so the operator can still close.
        match super::recovery::recover(store, session_id, review.clone()) {
            Ok(recovered) => recovered,
            Err(error) => {
                eprintln!("cutex incoming review recovery for {session_id}: {error:#}");
                store.read_review(session_id, Some(&review.revert_review_id))?.unwrap_or(review)
            }
        }
    } else {
        review
    };
    let (review, pause) = under_authority(actor_session, session_id,
        || install_pause(store, session_id, review, actor, actor_session))?;
    let (mut review,pause)=finish_pause(store,session_id,review,pause,actor_session)?;
    let mut preview_error = None;
    if review.phase == Phase::Ready {
        match super::preview::build(context, session_id, session, &review.before_turn_id) {
            Ok(preview) => review = store.set_preview(session_id, &review.revert_review_id, preview)?,
            Err(error) => {
                let code = error.downcast_ref::<ReviewError>().map_or("revert_review_history_unavailable", |error| error.code);
                preview_error = Some(json!({"code": code}));
                review = store.invalidate_preview(session_id, &review.revert_review_id)?;
            }
        }
    }
    Ok((review, pause, preview_error))
}

fn review_view(review: Review, pause: Value, preview_error: Option<Value>, page: &Page) -> Value {
    let preview = review.preview.map(|preview| {
        let context = preview.historical_inputs.iter().skip(page.historic_after).take(page.limit).map(|source| {
            let item = Item {
                source: source.clone(), revision: review.revision.clone(), origin: Origin::RevertedHistory,
                status: Status::Pending, released_input_id: None,
            };
            let mut view = item.view();
            view["actions"]["retain"] = action(None);
            view
        }).collect::<Vec<_>>();
        let outbound = preview.outbound_history.iter().skip(page.outbound_after).take(page.limit).collect::<Vec<_>>();
        let next = |start: usize, count: usize| {
            let next = start.saturating_add(page.limit);
            (next < count).then(|| next.to_string())
        };
        json!({"removedTurnIds":preview.removed_turn_ids, "historicalInputs":context, "outboundHistory":outbound,
            "nextHistoricalCursor":next(page.historic_after, preview.historical_inputs.len()),
            "nextOutboundCursor":next(page.outbound_after, preview.outbound_history.len())})
    });
    json!({"revertReviewId": review.revert_review_id, "revision": review.revision, "phase": review.phase,
        "beforeTurnId": review.before_turn_id, "agentPause": pause, "ownsPause": review.owns_pause,
        "preview": preview, "previewError": preview_error, "receipt": review.receipt})
}

fn check_revert_available(session_id: &str, session: &Value) -> anyhow::Result<()> {
    if session.pointer("/native/schema/capabilities/features/threadRevert").and_then(Value::as_bool) == Some(false) {
        return Err(refusal("history_revert_unsupported", json!({})));
    }
    let row = crate::session::store::shared_session_row(session_id)?
        .ok_or_else(|| refusal("session_not_found", json!({})))?;
    if row.workspace_migration_id.is_some()
        || row.dsh_session.as_ref().is_some_and(|s| s.flavor == crate::runtime::dsh::AcpFlavor::Antigravity)
    {
        return Err(refusal("history_revert_unsupported", json!({})));
    }
    Ok(())
}

fn take_memory_selection(params:&mut Value,owner:bool)->anyhow::Result<Option<memory_plan::Selection>>{
    let Some(raw)=params.as_object_mut() else{return Ok(None)};
    let fields=(raw.remove("memoryPlanDigest"),raw.remove("restoreMemoryIds"));
    match fields {
        (None,None)=>Ok(None),
        _ if !owner=>Err(refusal("memory_owner_required",json!({}))),
        (Some(Value::String(digest)),Some(ids))=>Ok(Some(memory_plan::Selection{digest,ids:parse(&ids)?})),
        _=>Err(refusal("invalid_params",json!({"field":"restoreMemoryIds"})))
    }
}

pub(super) fn confirm_or_replay(store:&Store, session_id:&str, request:&ConfirmRequest,
    actor_session:Option<&str>, selection:Option<memory_plan::Selection>,
    fresh:impl FnOnce(Review,Option<memory_plan::Selection>)->anyhow::Result<Value>) -> anyhow::Result<Value> {
    let review = store.read_review(session_id, Some(&request.revert_review_id))?
        .ok_or_else(|| refusal("incoming_review_not_found", json!({})))?;
    if review.receipt.is_some() || review.phase == Phase::Committing {
        if review.memory_plan.as_ref().map(|p|&p.selection)!=selection.as_ref()
            || (actor_session.is_some() && (review.memory_plan.is_some()
                || review.receipt.as_ref().is_some_and(|r| r.get("memory").is_some()))) {
            return Err(refusal("incoming_review_action_id_conflict",json!({})));
        }
        // Validate the original serialized request before any recovery work.
        let (prior, _) = under_authority(actor_session, session_id, ||
            store.reserve_memory(session_id, request,review.memory_plan.clone()))?;
        let prior = super::recovery::recover(store, session_id, prior)?;
        let saved = store.resume_memory(session_id,prior)?;
        if let Some(receipt)=saved.receipt {
            if receipt["memory"]["status"]!="pending" {return Ok(receipt)}
            return Err(refusal("memory_history_unavailable",json!({"outcomeUnknown":true})));
        }
        return Err(refusal("revert_review_outcome_unknown", json!({"outcomeUnknown": true})));
    }
    fresh(review,selection)
}

fn confirm(context: ManagementRequestContext, store: &Store, session_id: &str, session: &Value,
    request_id: &str, request: &ConfirmRequest, actor_session: Option<&str>, selection:Option<memory_plan::Selection>,
    review:Review) -> anyhow::Result<Value> {
    check_revert_available(session_id, session)?;
    if review.phase != Phase::Ready {
        return Err(refusal("revert_review_not_ready", json!({"phase": review.phase})));
    }
    let asks = AskStore::open_default()?;
    let state = asks.overview_session(session_id)?;
    let current = agent_pause::view(state.presence.get(session_id).and_then(|presence| presence.agent_pause.as_ref()));
    if current["phase"] != "paused" || current["pauseId"].as_str() != review.actual_pause_id.as_deref() {
        return Err(refusal("revert_review_not_ready", json!({})));
    }
    let preview = super::preview::build(context, session_id, session, &review.before_turn_id)?;
    if request.rewind_files && super::preview::rewind_blocked(session_id,&preview).unwrap_or(true) {
        return Err(refusal("memory_rewind_overlap",json!({})));
    }
    let plan=selection.map(|s|memory_plan::prepare(session_id,&preview,s)
        .map_err(|err|refusal(if err.to_string()=="memory_not_selectable"{"memory_not_selectable"}else{"memory_plan_changed"},json!({})))).transpose()?;
    store.set_preview(session_id, &review.revert_review_id, preview)?;
    let _maintenance = crate::maintenance::reserve_recipient_dispatch(session_id)?;
    let (review, fresh) = under_authority(actor_session, session_id, || store.reserve_memory(session_id, request,plan))?;
    if !fresh {
        return Err(refusal("revert_review_not_ready", json!({"phase": review.phase})));
    }
    let repo = management_v2_repository()?;
    let result = history_revert::in_review(&review.revert_review_id, ||
        history_revert::execute(repo, context.revert_session_history, session_id, request_id,
            &review.before_turn_id, request.rewind_files));
    match result {
        Ok(mut result) => {
            memory_plan::complete(session_id,&review,&mut result);
            let retained = review.confirmed_sources.iter().filter(|source| {
                result["removedTurnIds"].as_array().is_some_and(|turns| turns.contains(&source.source["turnId"]))
            }).cloned().collect();
            Ok(store.finish_confirm(session_id, &review.revert_review_id, &request.action_id, result, retained)?
                .receipt.expect("finish persists receipt"))
        }
        Err(error) => {
            store.record_confirm_refusal(session_id, &review.revert_review_id, &request.action_id, &error)?;
            Err(anyhow::anyhow!(error))
        }
    }
}

pub(super) fn publish_change(session_id: &str, change: Value) {
    let result = management_v2_repository().and_then(|repo| server::append_cutex_event(
        repo, session_id, Default::default(), EVENT, change,
    ));
    if let Err(error) = result {
        eprintln!("cutex incoming review event: {error:#}");
    }
}

#[cfg(test)]
pub(super) fn queue_item_change(_: &str, _: &str) {}

#[cfg(not(test))]
pub(super) fn queue_item_change(session: &str, input_id: &str) {
    // Source selection can run under the AskStore or Bus writer. Stream
    // publication has an independent lock and must not run in those lanes.
    static SEND: std::sync::OnceLock<Option<std::sync::mpsc::SyncSender<(String, String)>>> = std::sync::OnceLock::new();
    let sender = SEND.get_or_init(|| {
        let (send, recv) = std::sync::mpsc::sync_channel::<(String, String)>(256);
        std::thread::Builder::new().name("cutex-incoming-review-events".into()).spawn(move || {
            for (session, input_id) in recv {
                publish_change(&session, json!({"change": "item", "inputId": input_id}));
            }
        }).ok().map(|_| send)
    });
    if let Some(sender) = sender {
        let _ = sender.try_send((session.into(), input_id.into()));
    }
}

fn write_error(stream: &mut TcpStream, request_id: Option<&str>, error: anyhow::Error) -> anyhow::Result<()> {
    let (code, message, retryable, details) = if let Some(known) = error.downcast_ref::<ReviewError>() {
        (known.code, known.to_string(), matches!(known.code, "revert_review_not_ready" | "admission_busy" | "memory_history_unavailable" | "revert_review_outcome_unknown"), known.details.clone())
    } else if let Some(runtime) = error.downcast_ref::<UserInputExecutionError>() {
        let mut details = runtime.details.clone();
        details["outcomeUnknown"] = json!(runtime.outcome_unknown);
        (runtime.code.as_str(), runtime.message.clone(), runtime.retryable, details)
    } else {
        ("persistence_unavailable", "incoming review state unavailable".into(), true, json!({}))
    };
    let (status, reason) = match code {
        "invalid_params" => (400, "Bad Request"),
        "cutex_method_denied" => (403, "Forbidden"),
        "session_not_found" | "incoming_review_not_found" => (404, "Not Found"),
        "persistence_unavailable" | "memory_history_unavailable" | "revert_review_outcome_unknown" => (503, "Service Unavailable"),
        _ => (409, "Conflict"),
    };
    server::write_v2_request_error(stream, status, reason, request_id, code, &message, retryable, details)
}

#[cfg(test)]
#[test]
fn memory_choice_is_owner_only_and_requires_both_fields(){
    let fields=json!({"restoreMemoryIds":["one"],"memoryPlanDigest":"current","actionId":"retry"});
    assert!(take_memory_selection(&mut fields.clone(),false).is_err());
    assert!(take_memory_selection(&mut json!({"memoryPlanDigest":"x"}),true).is_err());
    assert!(take_memory_selection(&mut json!({"restoreMemoryIds":["one"]}),true).is_err());
    let mut params=fields;
    assert_eq!(take_memory_selection(&mut params,true).unwrap().unwrap().ids,["one"]);
    assert_eq!(params,json!({"actionId":"retry"}));
    assert!(take_memory_selection(&mut params,false).unwrap().is_none());
}
