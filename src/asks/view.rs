//! JSON views of asks for Management v2 and the agent tools.

use serde_json::{json, Value};

use super::model::*;
use super::store::{queue_position, AskState};

/// Keyset page for cleanup collection reads. Rows borrow an owned read-only
/// snapshot; load receipt projections only after that snapshot is returned.
pub struct CleanupPage<'a> {
    pub asks: Vec<&'a AskRecord>,
    pub has_more: bool,
    pub next_cursor: Option<String>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CleanupCursor {
    version: u8,
    updated_at: String,
    ask_id: String,
    scope: Value,
}

fn cleanup_time(value: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    // Require ISO date/time spelling and an explicit zone, never local dates
    // or chrono's permissive space/lowercase separator extensions.
    let bytes = value.as_bytes();
    if bytes.len() < 20 || bytes.get(10) != Some(&b'T')
        || !(value.ends_with('Z') || (bytes.len() >= 25
            && matches!(bytes[bytes.len() - 6], b'+' | b'-')
            && bytes[bytes.len() - 3] == b':')) {
        return None;
    }
    super::parse_time(value)
}

pub(crate) struct CleanupBounds {
    scope: Value,
    cutoff: Option<chrono::DateTime<chrono::Utc>>,
    after: Option<(chrono::DateTime<chrono::Utc>, String)>,
}

impl CleanupBounds {
    pub(crate) fn parse(
        filter: &super::store::AskFilter, peer: Option<&str>, updated_before: Option<&str>,
        cursor: Option<&str>, limit: usize,
    ) -> Result<Self, super::store::AskError> {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        use super::store::AskError;
        let invalid = |detail| AskError::new("invalid_request", detail);
        if !(1..=1000).contains(&limit) {
            return Err(invalid("limit must be 1..=1000"));
        }
        let cutoff = updated_before.map(|value| cleanup_time(value)
            .ok_or_else(|| invalid("updatedBefore must be an RFC3339 timestamp"))).transpose()?;
        let scope = json!({
            "project": filter.project, "requester": filter.requester,
            "target": filter.target, "state": filter.state, "involving": filter.involving,
            "peer": peer, "updatedBefore": cutoff.map(|at| at.to_rfc3339()),
        });
        let after = cursor.map(|encoded| {
            if encoded.is_empty() || encoded.len() > 8192 {
                return Err(invalid("invalid asks cursor"));
            }
            let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| invalid("invalid asks cursor"))?;
            let decoded: CleanupCursor = serde_json::from_slice(&bytes)
                .map_err(|_| invalid("invalid asks cursor"))?;
            if decoded.version != 1 || decoded.scope != scope || decoded.ask_id.is_empty()
                || decoded.ask_id.len() > 256 || decoded.ask_id.chars().any(char::is_control)
            {
                return Err(invalid("asks cursor does not match this query"));
            }
            let at = cleanup_time(&decoded.updated_at).ok_or_else(|| invalid("invalid asks cursor timestamp"))?;
            if cutoff.is_some_and(|cutoff| at > cutoff) {
                return Err(invalid("asks cursor exceeds updatedBefore"));
            }
            Ok((at, decoded.ask_id))
        }).transpose()?;
        Ok(Self { scope, cutoff, after })
    }

    pub(crate) fn includes(&self, at: chrono::DateTime<chrono::Utc>, id: &str) -> bool {
        self.cutoff.is_none_or(|cutoff| at <= cutoff)
            && self.after.as_ref().is_none_or(|(time, key)| (at, id) > (*time, key.as_str()))
    }

    pub(crate) fn encode(&self, at: chrono::DateTime<chrono::Utc>, id: &str) -> String {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        let payload = CleanupCursor {
            version: 1, updated_at: at.to_rfc3339(), ask_id: id.to_owned(), scope: self.scope.clone(),
        };
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&payload).expect("cursor contains only JSON values"))
    }
}

/// Oldest update first, ties by ask ID ascending. `updated_before` is an
/// inclusive RFC3339 instant (desktop age >= minAge). All predicates and the
/// exclusive cursor boundary apply BEFORE limit. A cursor carries its key,
/// not a row index, and remains usable after its anchor is deleted or changed.
/// Keep the same filters/cutoff across pages; limit may change. This is a live
/// view, not a frozen snapshot: later updates can move rows past the cursor.
pub fn cleanup_page<'a>(
    state: &'a AskState,
    filter: &super::store::AskFilter,
    peer: Option<&str>,
    updated_before: Option<&str>,
    cursor: Option<&str>,
    limit: usize,
) -> Result<CleanupPage<'a>, super::store::AskError> {
    use super::store::AskError;
    let bounds = CleanupBounds::parse(filter, peer, updated_before, cursor, limit)?;
    let mut rows = Vec::new();
    for ask in state.asks.values().filter(|ask| filter.matches(ask)) {
        if peer.is_some_and(|id| !ask.remote.as_ref().is_some_and(|remote| remote.peer_id == id)
            && !matches!(&ask.requester, Requester::Peer { peer_id, .. } if peer_id == id)) {
            continue;
        }
        let Some(at) = super::parse_time(&ask.updated_at) else {
            // A malformed stored timestamp cannot satisfy an age filter.
            // Without an age filter report the bad row rather than omitting it.
            if bounds.cutoff.is_some() { continue; }
            return Err(AskError::new("asks_unavailable", "ask has an invalid updatedAt timestamp"));
        };
        if !bounds.includes(at, &ask.ask_id) {
            continue;
        }
        rows.push((at, ask));
    }
    rows.sort_by(|(a_time, a), (b_time, b)| (a_time, &a.ask_id).cmp(&(b_time, &b.ask_id)));
    let has_more = rows.len() > limit;
    rows.truncate(limit);
    let next_cursor = if has_more {
        let (at, ask) = rows.last().expect("positive page limit");
        Some(bounds.encode(*at, &ask.ask_id))
    } else { None };
    Ok(CleanupPage { asks: rows.into_iter().map(|(_, ask)| &**ask).collect(), has_more, next_cursor })
}

#[cfg(test)]
mod cleanup_tests {
    use super::*;
    use crate::asks::store::{tests::new_ask, AskFilter};

    fn fixture() -> AskState {
        let mut state = AskState::default();
        let (template, _) = state.create_ask(new_ask("cleanup", "cleanup"), chrono::Utc::now()).unwrap();
        state.asks.clear();
        // Lexically different RFC3339 offsets represent the SAME instant.
        for (id, updated, seq) in [
            ("ask-b", "2026-10-29T10:00:00+10:00", 90),
            ("ask-a", "2026-10-29T00:00:00Z", 91),
            ("ask-c", "2026-10-30T00:00:00Z", 1),
            ("ask-new", "2026-10-31T00:00:00Z", 100),
        ] {
            let mut ask = template.clone();
            ask.ask_id = id.into();
            ask.updated_at = updated.into();
            ask.seq = seq;
            state.asks.insert(id.into(), ask.into());
        }
        state
    }

    #[test]
    fn attention_summary_keeps_the_public_need_and_link_fields() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let state = fixture();
        let mut ask = (**state.asks.values().next().unwrap()).clone();
        for execution in [ExecutionState::PendingReview, ExecutionState::Failed, ExecutionState::Answered] {
            ask.execution = execution;
            let public = summary(&state, &ask);
            let internal = attention_summary(&state, &ask);
            for key in ["askId", "requester", "target", "execution", "closed", "attempt", "attempts",
                "ownerQuestions", "holdSince", "title", "createdAt", "review", "projectId", "activityLink"] {
                assert_eq!(internal.get(key), public.get(key), "{key}");
            }
            assert_eq!(crate::management::v2::summary::ask_events(&public),
                crate::management::v2::summary::ask_events(&internal));
        }
    }

    #[test]
    fn cleanup_filters_before_limit_and_uses_instant_then_id() {
        let mut state = fixture();
        state.asks.get_mut("ask-a").unwrap().project_id = Some("hidden".into());
        let filter = AskFilter { project: Some("alpha".into()), ..Default::default() };
        let before = state.clone();
        let page = cleanup_page(&state, &filter, None, Some("2026-10-30T00:00:00Z"), None, 1).unwrap();
        assert_eq!(page.asks[0].ask_id, "ask-b");
        assert!(page.has_more);
        let next = cleanup_page(&state, &filter, None, Some("2026-10-30T00:00:00Z"), page.next_cursor.as_deref(), 5).unwrap();
        assert_eq!(next.asks.iter().map(|ask| ask.ask_id.as_str()).collect::<Vec<_>>(), ["ask-c"]);
        assert!(!next.has_more);
        assert!(next.next_cursor.is_none());
        assert_eq!(state, before);
    }

    #[test]
    fn cleanup_cursor_survives_anchor_deletion_and_insertion_before_it() {
        let mut state = fixture();
        let filter = AskFilter::default();
        let first = cleanup_page(&state, &filter, None, Some("2026-10-30T00:00:00Z"), None, 1).unwrap();
        assert_eq!(first.asks[0].ask_id, "ask-a");
        let cursor = first.next_cursor.unwrap();
        state.asks.remove("ask-a");
        let mut earlier = state.asks["ask-b"].clone();
        earlier.ask_id = "ask-0".into();
        state.asks.insert(earlier.ask_id.clone(), earlier);
        let page = cleanup_page(&state, &filter, None, Some("2026-10-30T00:00:00Z"), Some(&cursor), 10).unwrap();
        assert_eq!(page.asks.iter().map(|ask| ask.ask_id.as_str()).collect::<Vec<_>>(), ["ask-b", "ask-c"]);
    }

    #[test]
    fn cleanup_rejects_bad_inputs_and_cross_query_cursors() {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        let state = fixture();
        let filter = AskFilter::default();
        let cutoff = Some("2026-10-30T00:00:00Z");
        let cursor = cleanup_page(&state, &filter, None, cutoff, None, 1).unwrap().next_cursor.unwrap();
        for bad in ["", "%%%", "e30", "bnVsbA"] {
            assert!(cleanup_page(&state, &filter, None, cutoff, Some(bad), 1).is_err());
        }
        let payload: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(&cursor).unwrap()).unwrap();
        for (field, value) in [("version", json!(2)), ("updatedAt", json!("bad")),
            ("updatedAt", json!("2026-10-31T00:00:00Z")), ("askId", json!("")),
            ("askId", json!("bad\nkey")), ("unexpected", json!(true))] {
            let mut invalid = payload.clone();
            invalid[field] = value;
            let encoded = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&invalid).unwrap());
            assert!(cleanup_page(&state, &filter, None, cutoff, Some(&encoded), 1).is_err(), "{field}");
        }
        assert!(cleanup_page(&state, &filter, None, cutoff, Some(&"A".repeat(8193)), 1).is_err());
        for bad in ["2026-10-30", "2026-10-30T00:00:00", "2026-10-30 00:00:00Z", "2026-02-30T00:00:00Z"] {
            assert!(cleanup_page(&state, &filter, None, Some(bad), None, 1).is_err());
        }
        for changed in [AskFilter { involving: Some("other".into()), ..Default::default() },
            AskFilter { state: Some("open".into()), ..Default::default() }] {
            assert!(cleanup_page(&state, &changed, None, cutoff, Some(&cursor), 1).is_err());
        }
        assert!(cleanup_page(&state, &filter, Some("peer-other"), cutoff, Some(&cursor), 1).is_err());
        assert!(cleanup_page(&state, &filter, None, Some("2026-10-31T00:00:00Z"), Some(&cursor), 1).is_err());
        // Equivalent time-zone spellings retain the same cursor scope.
        assert!(cleanup_page(&state, &filter, None, Some("2026-10-30T10:00:00+10:00"), Some(&cursor), 1).is_ok());
        assert!(cleanup_page(&state, &filter, None, cutoff, None, 0).is_err());
    }

    #[test]
    fn cleanup_involving_and_peer_never_bypass_filter() {
        let state = fixture();
        let filter = AskFilter { involving: Some("unrelated".into()), ..Default::default() };
        assert!(cleanup_page(&state, &filter, None, Some("2026-11-01T00:00:00Z"), None, 1).unwrap().asks.is_empty());
        assert!(cleanup_page(&state, &AskFilter::default(), Some("unrelated"), Some("2026-11-01T00:00:00Z"), None, 1).unwrap().asks.is_empty());
    }
}

/// The stored requester shape (`cutex_session_id`, kept one release) plus
/// `cutexSessionId` (r208).
pub fn requester_value(requester: &Requester) -> Value {
    if matches!(requester, Requester::Peer { .. }) { return super::views::requester_json(requester); }
    let mut value = serde_json::to_value(requester).unwrap_or(Value::Null);
    if let (Some(object), Some(session)) = (value.as_object_mut(), requester.session()) {
        object.insert("cutexSessionId".into(), json!(session));
    }
    value
}

/// Who controls the ask when a handover moved it (design 044 §4.2): the
/// original requester stays `requester`; `controller` is who decides now.
/// `None` while the original requester controls it (the r253 shape), and
/// `controller: null` when the handover state is unknown (fail closed).
pub fn control_value(ask: &AskRecord) -> Option<Value> {
    if !ask.is_open(){
        if let Ok(Some(controller))=crate::director_address::Store::open_default().and_then(|store|store.closed_controller(ask)){
            return Some(json!({"originallyRequestedBy":ask.requester.session(),"controller":controller,"controlHistorical":true}));
        }
    }
    match ask.controller() {
        Ok(controller) if controller.as_deref() == ask.requester.session() => None,
        Ok(controller) => Some(json!({"originallyRequestedBy": ask.requester.session(), "controller": controller})),
        Err(error) => Some(json!({"originallyRequestedBy": ask.requester.session(), "controller": null, "controlError": error.code})),
    }
}

fn insert_control(value: &mut Value, ask: &AskRecord, snake: bool) {
    insert_control_value(value, control_value(ask), snake);
}

fn insert_control_value(value: &mut Value, control: Option<Value>, snake: bool) {
    let (Some(object), Some(control)) = (value.as_object_mut(), control) else { return };
    for (key, field) in control.as_object().into_iter().flatten() {
        let key = if snake {
            match key.as_str() {
                "originallyRequestedBy" => "originally_requested_by",
                "controlError" => "control_error",
                "controlHistorical" => "control_historical",
                other => other,
            }
        } else {
            key.as_str()
        };
        object.insert(key.to_string(), field.clone());
    }
}

/// The current attempt for clients (`AskSummary.attempt`, r208).
pub fn attempt_summary(attempt: &AttemptRecord) -> Value {
    let mut value = json!({
        "n": attempt.n,
        "state": attempt.state,
        "turnId": attempt.turn_id,
        "startedAt": attempt.started_at,
        "endedAt": attempt.ended_at,
        "profile": attempt.profile,
        "model": attempt.model,
        "activity": attempt.activity,
        "interruptReason": attempt.interrupt_reason,
        "lastError": attempt.last_error,
        // r290 P7
        "handlerFailure": matches!(attempt.state, AttemptState::Failed | AttemptState::Interrupted).then_some(attempt.handler_failure.as_ref()).flatten(),
        "progress": attempt.progress,
        // r290 P6
        "steps": attempt.progress.iter().rev().find_map(|note|note.steps.as_ref()),
        "lastProgressAt": attempt.progress.last().map(|note|&note.at),
        "continuation": attempt.continuation,
        "stageNote": attempt.stage_note,
        "stopRequested": attempt.stop_requested,
        "stopDeadline": attempt.stop_deadline,
        "stopUnconfirmed": attempt.stop_unconfirmed,
    });
    if attempt.started_at.is_some() && attempt.started_at_inferred {
        value["startedAtInferred"] = json!(true);
    }
    value
}


/// Job bindings for clients: id, state, ok, cancel state (delegation
/// await §7).
pub fn jobs_summary(ask: &AskRecord) -> Value {
    json!(ask
        .jobs
        .iter()
        .map(|job| json!({
            "jobId": job.job_id,
            "source": job.source,
            "status": job.terminal.as_ref().map(|terminal| terminal.status.clone()).unwrap_or_else(|| "running".into()),
            "exitCode": job.terminal.as_ref().and_then(|terminal| terminal.exit_code),
            "ok": job.terminal.as_ref().map(|terminal| terminal.ok),
            "cancel": job.cancel.as_ref().map(|cancel| cancel.state),
        }))
        .collect::<Vec<_>>())
}

/// Revisions for lists (no text).
pub fn revisions_summary(ask: &AskRecord) -> Value {
    revisions_summary_with_receipts(ask, &Default::default())
}

pub fn revisions_summary_with_receipts(
    ask: &AskRecord,
    receipts: &super::receipt_uncertainty::read_views::ReceiptReadContext,
) -> Value {
    json!(ask.revisions.iter().map(|revision|
        super::revisions::read_summary_with_context(revision, receipts)).collect::<Vec<_>>())
}

/// Decorate an OWNED response only. Keeps full-detail revisions, original
/// levels, receipt fields, ack timestamps and text byte-for-byte unchanged.
/// The caller prepares `receipts` after its AskStore snapshot guard closes.
pub fn with_receipt_projections(
    mut value: Value,
    ask: &AskRecord,
    receipts: &super::receipt_uncertainty::read_views::ReceiptReadContext,
) -> Value {
    if let Some(revisions) = value.get_mut("revisions").and_then(Value::as_array_mut) {
        for revision in revisions {
            if let Some(record) = revision.get("id").and_then(Value::as_str)
                .and_then(|id| ask.revisions.iter().find(|record| record.id == id))
            {
                revision["receiptProjection"] = super::receipt_uncertainty::read_views::revision_projection(record, receipts);
            }
        }
    }
    value
}

pub fn summary_with_receipts(
    state: &AskState, ask: &AskRecord, position: Option<u64>,
    receipts: &super::receipt_uncertainty::read_views::ReceiptReadContext,
) -> Value {
    with_receipt_projections(summary_at_position(state, ask, position), ask, receipts)
}

pub fn owner_view_with_receipts(
    state: &AskState, ask: &AskRecord, position: Option<u64>,
    receipts: &super::receipt_uncertainty::read_views::ReceiptReadContext,
) -> Value {
    with_receipt_projections(owner_view_at_position(state, ask, position), ask, receipts)
}

pub fn requester_view_with_receipts(
    state: &AskState, ask: &AskRecord,
    receipts: &super::receipt_uncertainty::read_views::ReceiptReadContext,
) -> Value {
    with_receipt_projections(requester_view(state, ask), ask, receipts)
}

/// The wait for clients (`{jobs, until, resume, since, timeoutAt, note}`).
pub fn await_summary(ask: &AskRecord) -> Value {
    match &ask.awaiting {
        Some(wait) => json!({"jobs": wait.jobs, "until": wait.until, "resume": wait.resume, "since": wait.since,
            "timeoutAt": wait.timeout_at, "note": wait.note, "attempt": wait.attempt,
            "canResume": ask.remote.is_none() && ask.is_waiting()}),
        None => Value::Null,
    }
}
/// Questions of `ask` routed to the owner and not answered yet.
pub fn owner_questions(state: &AskState, ask: &AskRecord) -> usize {
    state
        .questions
        .values()
        .filter(|question| {
            question.ask_id == ask.ask_id
                && question.state == QuestionState::Open
                && (question.route == QuestionRoute::Owner || question.routed_to_owner_at.is_some())
        })
        .count()
}

/// Full owner view (`GET /v2/asks/{id}`): the record plus queue position,
/// answer metadata, questions and attempt ids.
pub fn peer_remote(ask: &AskRecord) -> Value {
    ask.remote.as_ref().map(|r|{
        let mut value=json!({"peerId":r.peer_id,"label":crate::peers::wire::sanitize_name(&r.label),"targetName":crate::peers::wire::sanitize_name(&r.target_name),"syncState":r.sync.state,"lastError":r.sync.last_error.as_deref().map(crate::peers::model::sanitize_diagnostic),"interruptReason":r.sync.interrupt_reason,"remoteState":r.remote_state});
        if let Some(limit)=crate::peers::receipt::rate_limit(ask) { value["rateLimit"]=limit; }
        value
    }).unwrap_or(Value::Null)
}
pub fn ask_requester(ask: &AskRecord) -> Value {
    let mut v=requester_value(&ask.requester);
    if let Some(i)=&ask.peer_inbound { v["claimedCaps"]=json!(i.request.requester.caps); }
    v
}

/// Routing review and capability escalation use independent approval stores.
/// Keep the old capability-only approval_id and expose typed references so
/// clients can load and decide the correct resource without guessing.
fn insert_review_refs(value: &mut Value, state: &AskState, ask: &AskRecord) {
    let mut refs = Vec::new();
    let routing = ask.routing_approval_id.as_ref().and_then(|id| state.routing.approvals.get(id));
    if let Some(approval) = routing {
        refs.push(json!({"kind":"routing", "approvalId":approval.id, "projectId":approval.project_id}));
    }
    if let Some(id) = ask.gate.as_ref().and_then(|gate| gate.approval_id.as_deref()) {
        refs.push(json!({"kind":"capability", "approvalId":id, "projectId":ask.project_id}));
    }
    value["reviewRef"] = refs.first().cloned().unwrap_or(Value::Null);
    value["reviewRefs"] = json!(refs);
    value["reviewDenialReason"] = routing
        .filter(|approval| approval.state == super::routing_policy::ApprovalState::Denied)
        .map(|approval| json!(approval.decision_note.as_deref().filter(|note| !note.trim().is_empty())
            .unwrap_or("Project delegation routing review was denied")))
        .unwrap_or(Value::Null);
}

/// Navigation and current state for activity rows. These references convey no
/// action authority; the destination applies its existing access checks.
fn activity_link(state: &AskState, ask: &AskRecord, summary: &Value) -> Value {
    let delegation = json!({"kind": "delegation", "askId": ask.ask_id});
    let (blocker, next) = if !ask.is_open() {
        (None, "none")
    } else if ask.execution == ExecutionState::PendingReview || ask.hold == Some(Hold::WaitingForApproval) {
        (Some("approval"), "openApproval")
    } else if summary["ownerQuestions"].as_u64().unwrap_or(0) > 0 {
        (Some("question"), "openDelegation")
    } else if summary["continuationWait"]["state"] == "paused" {
        (Some("paused"), "openDelegation")
    } else if ask.execution == ExecutionState::Interrupted
        && ask.current_attempt().and_then(|a| a.interrupt_reason) == Some(InterruptReason::OutcomeUnknown)
    {
        (Some("outcomeUnknown"), "openDelegation")
    } else if ask.review == Some(ReviewState::AwaitingAcceptance) {
        (Some("acceptance"), "openResult")
    } else if ask.execution == ExecutionState::Failed {
        (Some("failed"), "openDelegation")
    } else {
        match &ask.hold {
            Some(Hold::Blocked { by: BlockedReason::Quota }) => (Some("quota"), "openDelegation"),
            Some(Hold::Blocked { by: BlockedReason::Login }) => (Some("login"), "openDelegation"),
            Some(Hold::Paused { .. }) => (Some("paused"), "openDelegation"),
            Some(Hold::WaitingForEvent { .. }) => (Some("waitingForEvent"), "openDelegation"),
            Some(Hold::TargetBusy { .. }) => (Some("targetBusy"), "wait"),
            Some(_) => (Some("held"), "openDelegation"),
            None => (None, "none"),
        }
    };
    let approval = if blocker == Some("approval") {
        let routing_pending = ask.routing_approval_id.as_ref()
            .and_then(|id| state.routing.approvals.get(id))
            .is_some_and(|approval| approval.state == super::routing_policy::ApprovalState::Pending);
        let kind = if routing_pending { "routing" } else { "capability" };
        summary["reviewRefs"].as_array()
            .and_then(|refs| refs.iter().find(|reference| reference["kind"] == kind))
            .cloned()
    } else {
        None
    };
    let result = ask.answer_id.as_ref().map(|id| json!({"kind": "delegationResult", "askId": ask.ask_id, "answerId": id}));
    let next = match next {
        "openApproval" if approval.is_none() => "openDelegation",
        "openResult" if result.is_none() => "openDelegation",
        _ => next,
    };
    json!({"delegation": delegation, "approval": approval, "result": result, "blocker": blocker, "next": next})
}
// r290 P14: one privacy-safe wait projection for owner, phone and agent lists.
// No child IDs, declaration text, proofs or action receipts belong in a list.
pub fn continuation_wait(ask: &AskRecord) -> Value {
    use super::continuation::Phase;
    if !ask.is_open() || ask.follow_up_ended {
        return Value::Null;
    }
    let yielded = ask.current_attempt().is_some_and(|a| a.state == AttemptState::Yielded);
    let data = &ask.bounded_continuation;
    let approved_submission = super::continuation::runtime::is_approved_wake(data)
        && data.current.as_ref().and_then(|record| record.wake.as_ref()).is_some_and(|wake| {
            ask.current_attempt().is_some_and(|attempt| {
                matches!(attempt.state, AttemptState::Refused | AttemptState::Submitting)
                    && attempt.continuation.as_ref().and_then(|c| c.bounded_wake_id.as_deref()) == Some(wake.id.as_str())
            })
        });
    if !yielded && !approved_submission {
        return Value::Null;
    }
    if let Some(record) = ask.bounded_continuation.current.as_ref().filter(|r|
        matches!(r.state, Phase::Waiting | Phase::Ready | Phase::Resuming | Phase::Limited | Phase::Paused)) {
        let state = match record.state {
            Phase::Waiting => "waiting",
            Phase::Ready | Phase::Resuming => "ready",
            Phase::Limited => "limited",
            Phase::Paused => "paused",
            _ => return Value::Null,
        };
        let kind = super::continuation::view::wait_kind(record);
        let mut wait = json!({"state":state,"kind":kind,"since":record.declaration.yielded_at,
            "nextWakeAt":if matches!(kind,"after"|"interrupted") && !matches!(state,"limited"|"paused") {json!(record.next_wake_at)} else {Value::Null}});
        if let Some(deadline) = super::continuation::view::deadline(record) {
            wait["deadlineAt"] = json!(deadline);
        }
        if record.state == Phase::Paused {
            wait["pauseReason"] = json!(record.limit_reason);
        }
        if let Some(reason) = super::continuation::runtime::waiting_blocker(ask) {
            wait["blockedReason"] = json!(reason);
        }
        return wait;
    }
    if let Some(wait) = &ask.awaiting {
        return json!({"state":if ask.resume.is_some(){"ready"}else{"waiting"},
            "kind":"jobs","since":wait.since,"nextWakeAt":Value::Null});
    }
    if ask.resume.is_some() {
        return json!({"state":"ready","kind":"jobs","since":ask.current_attempt().and_then(|a|a.ended_at.clone()),
            "nextWakeAt":Value::Null});
    }
    Value::Null
}

pub fn owner_view(state: &AskState, ask: &AskRecord) -> Value {
    owner_view_at_position(state, ask, queue_position(state, ask).map(|position| position as u64))
}

pub(crate) fn owner_view_at_position(state: &AskState, ask: &AskRecord, position: Option<u64>) -> Value {
    let mut value = serde_json::to_value(ask).unwrap_or(Value::Null);
    if let Some(object) = value.as_object_mut() {
        object.insert("continuation".into(), json!(super::continuation::view::summary(state, ask)));
        if let Some(data) = object.get_mut("boundedContinuation").and_then(Value::as_object_mut) {
            // Preserve the legacy child-wait reader, never expose internal
            // receipts, unscoped decision material or raw wake parameters.
            data.retain(|key, _| matches!(key.as_str(),
                "current" | "stages" | "childFacts" | "budgetResets" | "legacyLimitMigratedAt"));
            if let Some(current) = data.get_mut("current").and_then(Value::as_object_mut) {
                current.retain(|key, _| matches!(key.as_str(),
                    "state" | "revision" | "budgetEpoch" | "roundNumber" | "startedAt" | "deadlineAt"
                    | "emptyWakes" | "lastProgressAt" | "pausedAt" | "declaration" | "runningAttempt"
                    | "nextWakeAt" | "blockedReason" | "wake" | "limitReason" | "limitNotice"
                    | "cancelReason" | "reconciling"));
                if let Some(record) = ask.bounded_continuation.current.as_ref() {
                    current.insert("state".into(), json!(record.state));
                }
                if let (Some(declaration), Some(record)) = (
                    current.get_mut("declaration").and_then(Value::as_object_mut),
                    ask.bounded_continuation.current.as_ref(),
                ) {
                    declaration.retain(|key, _| matches!(key.as_str(), "source" | "note" | "revision" | "yieldedAt"));
                    declaration.insert("wake".into(), super::continuation::view::waiting_for(record, true));
                }
            }
            if let Some(stages) = data.get_mut("stages").and_then(Value::as_array_mut) {
                for row in stages.iter_mut().filter_map(Value::as_object_mut) {
                    row.remove("backgroundNotice");
                }
            }
        }
        object.insert("queuePosition".into(), json!(position));
        object.insert("continuationWait".into(), continuation_wait(ask)); // r290 P14
        if ask.project_id.is_none() {
            if let Some(card) = super::continuation::approval::action_card(ask, None) {
                object.insert("continuationApproval".into(), card);
            }
        }
        object.insert("requester".into(), ask_requester(ask));
        object.remove("peerInbound");
        object.insert("lateAnswer".into(), json!(ask.remote.as_ref().and_then(|r|r.late_answer.as_ref())));
        object.insert("resultUndeliverable".into(), json!(ask.peer_inbound.as_ref().is_some_and(|i|i.result_undeliverable)));
        object.insert("remote".into(), peer_remote(ask));
        if let Some(attempts) = object.get_mut("attempts").and_then(Value::as_array_mut) {
            for (attempt, record) in attempts.iter_mut().zip(&ask.attempts) {
                if let Some(attempt) = attempt.as_object_mut() {
                    attempt.insert("attemptId".into(), json!(record.attempt_id(&ask.ask_id)));
                }
            }
        }
        object.insert(
            "answer".into(),
            ask.answer_id
                .as_deref()
                .and_then(|id| state.answers.get(id))
                .map(|answer| json!(answer))
                .unwrap_or(Value::Null),
        );
        let questions: Vec<&QuestionRecord> = state
            .questions
            .values()
            .filter(|question| question.ask_id == ask.ask_id)
            .collect();
        object.insert("questions".into(), json!(questions));
    }
    insert_review_refs(&mut value, state, ask);
    insert_control(&mut value, ask, false);
    crate::peers::receipt::insert(&mut value, crate::peers::receipt::delegation(ask));
    value
}

/// Compact list row (`GET /v2/asks`, `agent_list`).
pub fn summary(state: &AskState, ask: &AskRecord) -> Value {
    summary_at_position(state, ask, queue_position(state, ask).map(|position| position as u64))
}

fn summary_at_position(state: &AskState, ask: &AskRecord, position: Option<u64>) -> Value {
    let mut value = summary_fields(state, ask, position);
    insert_control(&mut value, ask, false);
    crate::peers::receipt::insert(&mut value, crate::peers::receipt::delegation(ask));
    value
}

/// Internal input to host attention only. It needs the review references
/// and activity link, but never displays queue positions, handover controls
/// or peer receipts. In particular do not open the Director store per ask.
pub(crate) fn attention_summary(state: &AskState, ask: &AskRecord) -> Value {
    summary_fields(state, ask, None)
}

fn summary_fields(state: &AskState, ask: &AskRecord, position: Option<u64>) -> Value {
    let mut value = json!({
        "continuationWait": continuation_wait(ask), // r290 P14
        "askId": ask.ask_id,
        "hops": ask.hops,
        "lateAnswer": ask.remote.as_ref().and_then(|r|r.late_answer.as_ref()),
        "resultUndeliverable": ask.peer_inbound.as_ref().is_some_and(|i|i.result_undeliverable),
        "title": ask.title,
        "requester": ask_requester(ask),
        "target": ask.target_cutex_session_id,
        "targetName": ask.target_name,
        "remote": peer_remote(ask),
        "projectId": ask.project_id,
        "execution": ask.execution,
        "hold": ask.hold,
        "holdSince": ask.hold_since,
        "review": ask.review,
        "closed": ask.closed,
        "followUpEnded": ask.follow_up_ended,
        "queuePosition": position,
        "attempts": ask.attempts.len(),
        "answerId": ask.answer_id,
        "openQuestions": state
            .questions
            .values()
            .filter(|question| question.ask_id == ask.ask_id && question.state == QuestionState::Open)
            .count(),
        "attempt": ask.current_attempt().map(attempt_summary),
        "closedAt": ask.closed_at,
        "followUpOf": ask.follow_up_of,
        "ownerQuestions": owner_questions(state, ask),
        "answerPreview": ask.answer_id.as_deref().and_then(|id| state.answers.get(id)).and_then(|answer| answer.preview.clone()),
        "createdAt": ask.created_at,
        "updatedAt": ask.updated_at,
        "revision": ask.revision,
        "await": await_summary(ask),
        "resume": ask.resume.as_ref().map(|resume| json!({"reason": resume.reason, "since": resume.since, "by": resume.by})),
        "jobs": jobs_summary(ask),
        "revisions": revisions_summary(ask),
        "supersededBy": ask.superseded_by,
    });
    if let Some(code) = &ask.admission_failure {
        value["admissionFailure"] = json!(code);
    }
    insert_review_refs(&mut value, state, ask);
    value["activityLink"] = activity_link(state, ask, &value);
    value
}

/// The requester's view in tool results: state, hold, the activity of the
/// current attempt only (§5.5), never other turns.
pub fn requester_view(state: &AskState, ask: &AskRecord) -> Value {
    requester_view_with_control(state, ask, control_value(ask))
}

/// List rendering uses the same checked controller as its visibility filter,
/// without reopening ownership/authority stores while materializing each row.
pub(crate) fn requester_view_with_control(state: &AskState, ask: &AskRecord, control: Option<Value>) -> Value {
    let attempt = ask.current_attempt();
    let mut value = json!({
        "continuationWait": continuation_wait(ask), // r290 P14
        "ask_id": ask.ask_id,
        "action_id": ask.action_id,
        "target": ask.target_name.clone().unwrap_or_else(|| ask.target_cutex_session_id.clone()),
        "target_id": ask.target_cutex_session_id,
        "title": ask.title,
        "state": ask.execution,
        "hold": ask.hold,
        "hold_since": ask.hold_since,
        "queue_position": queue_position(state, ask),
        "review": ask.review,
        "attempt": attempt.map(|attempt| attempt.n),
        "activity": attempt.map(|attempt| &attempt.activity),
        // r290 P7
        "handlerFailure": attempt.filter(|r|matches!(r.state, AttemptState::Failed | AttemptState::Interrupted)).and_then(|attempt| attempt.handler_failure.as_ref()),
        "interrupt_reason": attempt.and_then(|attempt| attempt.interrupt_reason).or_else(||ask.remote.as_ref().and_then(|r|r.sync.interrupt_reason)),
        "remote": peer_remote(ask),
        "target_reverted": ask.target_reverted,
        "closed": ask.closed,
        "followUpEnded": ask.follow_up_ended,
        "approval_id": ask.gate.as_ref().and_then(|gate| gate.approval_id.clone()),
        "waiting": ask.awaiting.as_ref().filter(|_| ask.is_waiting()).map(|wait| json!({
            "jobs": wait.jobs, "since": wait.since, "timeout_at": wait.timeout_at, "note": wait.note,
            "can_resume": true,
            "resume_action": {"tool":"delegation_resume", "arguments":{"delegation":ask.ask_id}},
            "detail": "delegation_resume ends this wait and schedules the handler to continue. A wake or revision alone does not end it."
        })),
        "resuming": ask.resume_pending(),
        "jobs": jobs_summary(ask),
        "revisions": revisions_summary(ask),
        "superseded_by": ask.superseded_by,
    });
    insert_review_refs(&mut value, state, ask);
    insert_control_value(&mut value, control, true);
    crate::peers::receipt::insert(&mut value, crate::peers::receipt::delegation(ask));
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::store::tests::new_ask;

    #[test]
    fn inferred_start_is_optional_in_summary_and_owner_detail() {
        let mut state = AskState::default();
        let now = chrono::Utc::now();
        let id = state.create_ask(new_ask("inferred-start-api", "work"), now).unwrap().0.ask_id;
        let mut record = AttemptRecord::submitting(1, "native".into(), 1, super::super::now_rfc3339(now));
        record.started_at = Some(super::super::now_rfc3339(now));
        // Old records and ordinary observed starts keep their old shape.
        let old = serde_json::to_value(&record).unwrap();
        assert!(old.get("startedAtInferred").is_none());
        let legacy: AttemptRecord = serde_json::from_value(old).unwrap();
        assert!(!legacy.started_at_inferred);
        assert!(attempt_summary(&legacy).get("startedAtInferred").is_none());
        record.started_at_inferred = true;
        state.update_ask(&id, now, |ask| ask.attempts.push(record));
        let ask = &state.asks[&id];
        let row = summary(&state, ask);
        assert_eq!(row["attempt"]["startedAtInferred"], true);
        assert_eq!(owner_view(&state, ask)["attempts"][0]["startedAtInferred"], true);
        crate::management::v2::schema_export::assert_valid("asks", "askList",
            &json!({"hostId":"fixture","asks":[row],"hasMore":false}));
    }

    #[test]
    fn views_carry_queue_position_and_attempt_ids() {
        let mut state = AskState::default();
        let now = chrono::Utc::now();
        let (ask, _) = state.create_ask(new_ask("v", "Review"), now).unwrap();
        state.update_ask(&ask.ask_id, now, |ask| {
            ask.attempts.push(AttemptRecord::submitting(1, "m".into(), 3, "t".into()));
        });
        let ask = state.asks[&ask.ask_id].clone();
        let owner = owner_view(&state, &ask);
        assert_eq!(owner["queuePosition"], 1);
        assert_eq!(owner["attempts"][0]["attemptId"], format!("{}#1", ask.ask_id));
        assert_eq!(summary(&state, &ask)["title"], "Review");
        // List rows show a pending stop.
        assert_eq!(summary(&state, &ask)["attempt"]["stopRequested"], false);
        state.update_ask(&ask.ask_id, now, |ask| ask.attempts[0].stop_requested = true);
        let ask = state.asks[&ask.ask_id].clone();
        assert_eq!(summary(&state, &ask)["attempt"]["stopRequested"], true);
        crate::management::v2::schema_export::assert_valid(
            "asks",
            "askList",
            &serde_json::json!({"hostId": "h", "asks": [summary(&state, &ask)], "hasMore": false}),
        );
        assert_eq!(requester_view(&state, &ask)["attempt"], 1);
    }
}
