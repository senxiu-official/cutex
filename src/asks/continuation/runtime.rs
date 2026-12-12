//! AskState/observer/scheduler wiring for bounded continuation. Runtime IO and
//! actual attempt/lease ownership stay in the existing asks scheduler.
use super::*;
use crate::asks::model::{
    self, AskRecord, AttemptState, ExecutionState, LeaseHolder, QuestionState, ResumeReason,
    ResumeRecord,
};
use crate::asks::scheduler::{AskRuntime, SchedulerWorld, TargetStatus};
use crate::asks::store::{AskError, AskState, AskStore};
use serde_json::{json, Value};

// These describe the authenticated bridges implemented by this daemon.
// Native child presentation events do not yet prove immutable terminal facts.
pub const WAKE_KINDS: &[&str] = &["after", "children"];
pub const CHILD_KINDS: &[&str] = &["delegation"];

pub fn ask_error(error: Error) -> AskError {
    AskError::new(
        error.code(),
        format!("bounded continuation: {}", error.code()),
    )
}

fn declaration_error(error: Error, current_revision: Option<u64>) -> AskError {
    match error {
        Error::RevisionConflict => {
            let detail = match current_revision {
                Some(revision) => format!("The current continuation revision is {revision}. To replace the declaration, set continuation.expectedRevision to {revision} and use a new action_id."),
                None => "There is no continuation revision for this declaration. Omit continuation.expectedRevision and use a new action_id.".into(),
            };
            AskError::new(error.code(), detail).with(json!({"expectedRevision": current_revision}))
        }
        Error::UnverifiedChild => AskError::new(error.code(),
            "A listed child could not be verified as a delegation created in this attempt. Use the delegation IDs returned by agent_delegate in the current attempt, or choose a timed wake."),
        Error::ConditionUnsupported => AskError::new(error.code(),
            "Child wake conditions support cutex delegations. Use kind=delegation for a child created in this attempt, or choose a timed wake."),
        _ => ask_error(error),
    }
}

pub fn current_director(ask: &AskRecord) -> Option<String> {
    let snapshot = crate::asks::directory::Directory::director_snapshot_shared().ok()?;
    let project = crate::agent_management::ProjectId::new(ask.project_id.clone()?).ok()?;
    snapshot
        .projects
        .get(&project)
        .map(|authority| authority.authorized_director_session.as_str().to_owned())
}

pub fn attempt_identity(ask: &AskRecord, attempt: u32) -> Option<AttemptIdentity> {
    let record = ask.attempts.iter().find(|record| record.n == attempt)?;
    Some(AttemptIdentity {
        delegation_id: ask.ask_id.clone(),
        attempt_id: format!("{}#{}", ask.ask_id, attempt),
        owner_session_id: ask.target_cutex_session_id.clone(),
        runtime_generation: record.runtime_generation,
        parent_turn_id: record.turn_id.clone()?,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaudeTaskWake {
    Ordinary,
    Held,
    Captured,
    Passive,
}

fn waiting_after(ask: &AskRecord) -> Option<&ContinuationRecord> {
    let record = ask.bounded_continuation.current.as_ref()?;
    let attempt = ask.current_attempt()?;
    (ask.is_open()
        && ask.execution == ExecutionState::Running
        && !ask.follow_up_ended
        && ask.awaiting.is_none()
        && attempt.state == AttemptState::Yielded
        && !attempt.stop_requested
        && !record.reconciling
        && matches!(record.state, Phase::Waiting | Phase::Ready)
        && matches!(record.declaration.wake, Some(WakeCondition::After { .. }))
        && record.declaration.source.attempt_id == attempt.attempt_id(&ask.ask_id)
        && record.wake.as_ref().is_some_and(|wake| matches!(wake.submission, Submission::Unclaimed)))
        .then_some(record)
}

fn expedite_after(record: &mut ContinuationRecord, now: DateTime<Utc>) {
    record.next_wake_at = Some(record.next_wake_at.unwrap_or(now).min(now));
    record.revision += 1;
}

pub(in crate::asks) fn request_after_resume(
    state: &mut AskState, id: &str, by: model::ResumeBy, note: Option<&str>, now: DateTime<Utc>,
) -> Result<bool, AskError> {
    let Some(ask) = state.asks.get(id) else { return Ok(false) };
    if waiting_after(ask).is_none() || ancestor_stopped(state, ask) {
        return Ok(false);
    }
    let note = crate::asks::awaits::note_of(note)?;
    state.update_ask(id, now, |ask| {
        let attempt = ask.current_attempt().expect("checked yielded attempt").n;
        let record = ask.bounded_continuation.current.as_mut().expect("checked after wait");
        expedite_after(record, now);
        ask.resume = Some(ResumeRecord {
            reason: ResumeReason::Resumed, since: crate::asks::now_rfc3339(now),
            from_attempt: attempt, jobs: Vec::new(), by: Some(by),
            note: note.or_else(|| Some(record.declaration.note.clone())),
        });
    });
    notify_continuation_changed(state, id);
    Ok(true)
}

fn task_source<'a>(
    ask: &'a AskRecord, session: &str, generation: u64, turn: &str,
) -> Option<(usize, &'a StageNote)> {
    if ask.remote.is_some() || ask.target_cutex_session_id != session {
        return None;
    }
    ask.bounded_continuation.stages.iter().enumerate().find(|(_, stage)| {
        stage.source.owner_session_id == session
            && stage.source.runtime_generation == generation
            && stage.source.parent_turn_id == turn
    })
}

fn background_disposition(ask: &AskRecord, notice: &BackgroundNotice) -> ClaudeTaskWake {
    if ask.attempts.iter().any(|attempt| attempt.started_at.is_some() && attempt.continuation
        .as_ref().and_then(|next| next.bounded_wake_id.as_deref()) == Some(notice.wake_id.as_str()))
    {
        return ClaudeTaskWake::Captured;
    }
    if ask.is_open() && ask.bounded_continuation.current.as_ref().is_some_and(|record|
        record.state != Phase::Cancelled && record.wake.as_ref().is_some_and(|wake| wake.id == notice.wake_id))
    {
        ClaudeTaskWake::Held
    } else {
        // Cancelled before a turn took the content. The canonical Bus row
        // still owns delivery and must go through the ordinary pause gates.
        ClaudeTaskWake::Ordinary
    }
}

pub fn capture_claude_task(
    store: &AskStore, session: &str, generation: u64,
    message: &crate::agent_bus::model::AgentBusMessage, now: DateTime<Utc>,
) -> anyhow::Result<ClaudeTaskWake> {
    use ClaudeTaskWake::*;
    let (notice, text) = crate::agent_bus::claude_task::model_text(message)?;
    let Some(turn) = notice.origin_turn_id.as_deref() else { return Ok(Ordinary) };
    // r64 gives a batch the last task's origin, with no per-task origin.
    if notice.tasks.is_some() || notice.status == "lost"
    {
        return Ok(Ordinary);
    }
    let snapshot = store.shared()?;
    // Recover a committed AskStore capture if the process exited before
    // the Bus receipt, including when the runtime generation changed.
    if let Some((ask, entry)) = snapshot.asks.values().filter(|ask| ask.target_cutex_session_id == session)
        .find_map(|ask| ask.bounded_continuation.stages.iter().filter_map(|stage| stage.background_notice.as_ref())
            .find(|entry| entry.message_id == message.id).map(|entry| (ask, entry)))
    {
        return Ok(background_disposition(ask, entry));
    }
    if crate::personal_assistants::boundaries::delegation_handler(session).is_err() {
        return Ok(Ordinary);
    }
    let mut matching = snapshot.asks.values().filter(|ask| task_source(ask, session, generation, turn).is_some());
    let Some(candidate) = matching.next() else { return Ok(Ordinary) };
    if matching.next().is_some() {
        return Ok(Ordinary);
    }
    let id = candidate.ask_id.clone();
    store.edit_background_notice(&id, session, |state| {
        let Some(ask) = state.asks.get(&id) else { return Ordinary };
        let Some((index, stage)) = task_source(ask, session, generation, turn) else { return Ordinary };
        if let Some(previous) = &stage.background_notice {
            let disposition = background_disposition(ask, previous);
            return if previous.message_id == message.id || disposition == Ordinary {
                disposition
            } else {
                Passive
            };
        }
        let source = &stage.source;
        if let Some(record) = ask.bounded_continuation.current.as_ref().filter(|record|
            &record.declaration.source == source && matches!(record.declaration.wake, Some(WakeCondition::After { .. })))
        {
            if record.state == Phase::Resuming {
                return Passive;
            }
        }
        if waiting_after(ask).is_none_or(|record| &record.declaration.source != source)
            || ancestor_stopped(state, ask) || state.owner_offline.contains(session)
            || crate::asks::control::stop_held(state, session)
        {
            return Ordinary;
        }
        state.update_ask(&id, now, |ask| {
            let data = &mut ask.bounded_continuation;
            let record = data.current.as_mut().expect("checked after wait");
            data.stages[index].background_notice = Some(BackgroundNotice {
                message_id: message.id.clone(),
                wake_id: record.wake.as_ref().expect("checked after wake").id.clone(),
                text,
            });
            expedite_after(record, now);
        });
        notify_continuation_changed(state, &id);
        Held
    })
}

pub(in crate::asks) fn private_task_text(ask: &AskRecord, from_attempt: u32) -> Option<&str> {
    let source = attempt_identity(ask, from_attempt)?;
    let wake = bounded_wake(ask)?;
    ask.bounded_continuation.stages.iter().find(|stage| stage.source == source)?
        .background_notice.as_ref().filter(|notice| notice.wake_id == wake)
        .map(|notice| notice.text.as_str())
}

fn matches_bound_lease(state: &AskState, context: &AttemptIdentity) -> bool {
    state.leases.get(&context.owner_session_id).is_some_and(|lease| {
        lease.runtime_generation == context.runtime_generation && lease.turn_id.as_deref() == Some(&context.parent_turn_id)
            && matches!(&lease.holder, LeaseHolder::Ask { ask_id, attempt }
                if ask_id == &context.delegation_id && format!("{ask_id}#{attempt}") == context.attempt_id)
    })
}

pub fn projection(data: &ContinuationData) -> Value {
    let Some(record) = &data.current else {
        return Value::Null;
    };
    json!({"state": record.state, "roundNumber": record.round_number,
        "budgetEpoch": record.budget_epoch, "startedAt": record.started_at,
        "emptyWakes": record.empty_wakes, "stallThreshold": STALL_WAKES,
        "waitingFor": record.declaration.wake,
        "nextWakeAt": (record.state != Phase::Paused).then_some(record.next_wake_at).flatten(),
        "sourceAttemptId": record.declaration.source.attempt_id,
        "revision": record.revision, "limitReason": record.limit_reason, "blockedReason": record.blocked_reason,
        "legacyLimitMigratedAt": data.legacy_limit_migrated_at})
}

/// Tool/HTTP entry. Caller and guards are authenticated server values; caller
/// cannot name another handler or supply a context/generation/turn in JSON.
/// Existing progress text/ack path calls this only when continuation is present.
pub fn declare_current(
    state: &mut AskState,
    caller: &str,
    ask_id: &str,
    request: &DeclareRequest,
    mut guards: Guards,
    now: DateTime<Utc>,
    current_director: Option<&str>,
) -> Result<Value, AskError> {
    let ask = state
        .asks
        .get(ask_id)
        .ok_or_else(|| AskError::new("ask_not_found", "no such delegation"))?;
    if ask.remote.is_some() || ask.target_cutex_session_id != caller {
        return Err(ask_error(Error::NotCurrentHandler));
    }
    // Lost-response replay may arrive after the original turn ended. It may
    // return only its own immutable receipt, never mutate the new occurrence.
    let actor = Actor::Agent {
        session_id: caller.into(),
    };
    let action = ActionRequest::Declare {
        request: request.clone(),
    };
    if let Some(receipt) = ask
        .bounded_continuation
        .replay(&actor, &request.action_id, &action)
        .map_err(ask_error)?
    {
        return Ok(
            json!({"accepted": true, "continuation": projection_record(&receipt.continuation), "replayed": true}),
        );
    }
    if !ask.is_open() {
        return Err(ask_error(Error::NotCurrentHandler));
    }
    let context = ask
        .current_attempt()
        .and_then(|attempt| {
            matches!(
                attempt.state,
                AttemptState::Admitted | AttemptState::Running
            )
            .then(|| attempt_identity(ask, attempt.n))
            .flatten()
        })
        .ok_or_else(|| ask_error(Error::NotCurrentHandler))?;
    let live_generation_matches = state.presence.get(caller).and_then(|presence| presence.runtime_generation)
        .is_none_or(|generation| generation == context.runtime_generation);
    if !live_generation_matches || !matches_bound_lease(state, &context) || request.expected_attempt_id != context.attempt_id {
        return Err(ask_error(Error::NotCurrentHandler));
    }
    guards.stopped |= ask
        .current_attempt()
        .is_some_and(|attempt| attempt.stop_requested)
        || ancestor_stopped(state, ask);
    guards.running_turn = true;
    let awaiting = ask
        .awaiting
        .as_ref()
        .is_some_and(|wait| ask.current_attempt().is_some_and(|a| a.n == wait.attempt));
    if let Some(detail) = request.argument_issue() {
        return Err(AskError::new(Error::InvalidArguments.code(), detail));
    }
    let child_facts=super::delegation_children::collect(state,&context,request.wake.as_ref())
        .map_err(|error| declaration_error(error, None))?;
    let receipt = state
        .update_ask(ask_id, now, |ask| {
            let mut data=ask.bounded_continuation.clone();
            super::delegation_children::apply(&mut data,child_facts).map_err(ask_error)?;
            let result=data.declare(
                &actor,
                &context,
                request,
                awaiting,
                guards,
                ConditionSupport{native_children:false,delegation_children:true},
                now,
            ).map_err(|error| declaration_error(error, data.current.as_ref().map(|plan| plan.revision)))?;
            ask.bounded_continuation=data;
            Ok::<_, AskError>(result)
        })
        .ok_or_else(|| ask_error(Error::NotCurrentHandler))??;
    changed_and_notice(state, ask_id, current_director, now);
    Ok(
        json!({"accepted": true, "continuation": projection_record(&receipt.continuation), "replayed": receipt.replayed}),
    )
}

pub(super) fn projection_record(record: &ContinuationRecord) -> Value {
    projection(&ContinuationData {
        current: Some(record.clone()),
        ..ContinuationData::default()
    })
}

/// Parent authenticates actor/current Director and supplies its authority fence.
pub fn resume_limited(
    state: &mut AskState,
    ask_id: &str,
    authority: Authority<'_>,
    request: &ResetRequest,
    mut guards: Guards,
    now: DateTime<Utc>,
) -> Result<Value, AskError> {
    let ask = state
        .asks
        .get(ask_id)
        .ok_or_else(|| AskError::new("ask_not_found", "no such delegation"))?;
    guards.stopped |= !ask.is_open()
        || ancestor_stopped(state, ask)
        || ask.current_attempt().is_some_and(|a| a.stop_requested);
    guards.paused |= state.pauses.contains_key(&ask.target_cutex_session_id)
        || crate::asks::agent_pause::is_paused(state, &ask.target_cutex_session_id);
    guards.running_turn |= state.leases.contains_key(&ask.target_cutex_session_id);
    let director = authority.current_director.map(str::to_owned);
    let receipt = state
        .update_ask(ask_id, now, |ask| {
            ask.bounded_continuation.reset_budget(authority, request, guards, now)
        })
        .ok_or_else(|| ask_error(Error::NotLimited))?
        .map_err(ask_error)?;
    changed_and_notice(state, ask_id, director.as_deref(), now);
    Ok(
        json!({"accepted": true, "continuation": projection_record(&receipt.continuation), "replayed": receipt.replayed}),
    )
}

pub fn has_active_plan(ask: &AskRecord, attempt: u32) -> bool {
    ask.remote.is_none() && ask.bounded_continuation.current.as_ref().is_some_and(|r| {
        r.state != Phase::Cancelled && r.running_attempt.as_ref()
            .is_some_and(|running| running.attempt_id == format!("{}#{attempt}", ask.ask_id))
    })
}

const PROGRESS_HISTORY: usize = 4;
const TOOL_DIGEST_LIMIT: usize = 64;

fn normalize_poll_output(text: &str) -> String {
    const UNITS: &[&str] = &[
        "ns", "us", "ms", "s", "sec", "secs", "second", "seconds", "m", "min", "mins",
        "minute", "minutes", "h", "hr", "hrs", "hour", "hours", "d", "day", "days",
        "w", "week", "weeks", "month", "months", "year", "years",
    ];
    let trim_spacing = |ch| matches!(ch, ' ' | '\t');
    let mut output = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find(|ch: char| ch.is_ascii_digit()) {
        let (mut prefix, number) = rest.split_at(start);
        let bytes = number.as_bytes();
        let timestamp = bytes.get(4) == Some(&b'-') && bytes.get(7) == Some(&b'-');
        if timestamp {
            let end = number.find(|ch: char| {
                !ch.is_ascii_digit() && !matches!(ch, '-' | '+' | ':' | '.' | 'T' | 't' | 'Z' | 'z')
            }).unwrap_or(number.len());
            if DateTime::parse_from_rfc3339(&number[..end]).is_ok() {
                output.push_str(prefix);
                output.push_str("<n>");
                rest = &number[end..];
                continue;
            }
        }
        let mut end = 1;
        while bytes.get(end).is_some_and(|byte| byte.is_ascii_digit()
            || (matches!(*byte, b'.' | b':' | b'-' | b'/')
                && bytes.get(end + 1).is_some_and(u8::is_ascii_digit)))
        {
            end += 1;
        }
        rest = &number[end..];
        let unit = rest.trim_start_matches(trim_spacing);
        let unit_end = unit.find(|ch: char| !ch.is_ascii_alphabetic()).unwrap_or(unit.len());
        if UNITS.contains(&&unit[..unit_end]) {
            rest = &unit[unit_end..];
            let after_unit = rest.trim_start_matches(trim_spacing);
            if after_unit.len() < rest.len() {
                if let Some(after_ago) = after_unit.strip_prefix("ago").filter(|tail|
                    !tail.starts_with(|ch: char| ch.is_alphanumeric() || ch == '_')) {
                    rest = after_ago;
                    if let Some(before_about) = prefix.strip_suffix("about ").filter(|before|
                        !before.ends_with(|ch: char| ch.is_alphanumeric() || ch == '_')) {
                        prefix = before_about;
                    }
                }
            }
        }
        output.push_str(prefix);
        output.push_str("<n>");
    }
    output.push_str(rest);
    output
}

fn normalize_poll_blocks(blocks: &[Value]) -> Vec<Value> {
    blocks.iter().cloned().map(|mut block| {
        if let Some(text) = block.get_mut("text") {
            if let Some(output) = text.as_str() {
                *text = json!(normalize_poll_output(output));
            }
        }
        block
    }).collect()
}

pub fn observe_tool_progress(activity: &mut model::Activity, item: &Value) {
    let text = |value: &Value| value.as_str().is_some_and(|text| !text.trim().is_empty());
    let evidence = match item["type"].as_str() {
        Some("commandExecution") if item["status"] == "completed"
            && item["exitCode"].as_i64().is_none_or(|code| code == 0)
            && text(&item["aggregatedOutput"]) =>
                json!(["commandExecution", item["command"],
                    normalize_poll_output(item["aggregatedOutput"].as_str().unwrap())]),
        Some("fileChange") if item["status"] == "completed"
            && item["changes"].as_array().is_some_and(|changes| !changes.is_empty()) => {
            activity.continuation_tool_effect = true;
            return;
        }
        Some("mcpToolCall") if item["status"] == "completed" && item["error"].is_null()
            && item["result"]["isError"] != true => {
            let server = item["server"].as_str().unwrap_or_default();
            if server == "cutex" && item["tool"] == "artifact_publish" {
                let Some(output) = super::super::awaits::structured_result(&item["result"]) else { return };
                if output["new_version"] != true || !text(&output["artifact_id"]) || !output["version"].is_u64() {
                    return;
                }
                json!(["artifact", output["artifact_id"], output["version"]])
            } else {
                // Coordination tools can return a fresh receipt on every poll.
                let Some(blocks) = item["result"]["content"].as_array() else { return };
                if matches!(server, "cutex" | "cutex_job") || !blocks.iter().any(|block|
                    if block["type"] == "text" { text(&block["text"]) } else { !block.is_null() }) {
                    return;
                }
                json!(["mcpToolCall", server, item["tool"], normalize_poll_blocks(blocks)])
            }
        }
        Some("dynamicToolCall") if item["status"] == "completed" && item["success"] == true
            && item["contentItems"].as_array().is_some_and(|blocks| blocks.iter()
                .any(|block| text(&block["text"]) || text(&block["imageUrl"]))) =>
                json!(["dynamicToolCall", item["tool"],
                    normalize_poll_blocks(item["contentItems"].as_array().unwrap())]),
        _ => return,
    };
    let bytes = serde_json::to_vec(&evidence).expect("tool evidence is JSON");
    activity.continuation_tool_digests.insert(crate::asks::sha256_hex(&bytes));
    cap_tool_digests(activity);
}

pub(crate) fn merge_tool_progress(activity: &mut model::Activity, observation: model::Activity) {
    activity.continuation_tool_effect |= observation.continuation_tool_effect;
    activity.continuation_tool_digests.extend(observation.continuation_tool_digests);
    cap_tool_digests(activity);
}

fn cap_tool_digests(activity: &mut model::Activity) {
    if activity.continuation_tool_digests.len() > TOOL_DIGEST_LIMIT {
        activity.continuation_tool_digests.pop_last();
    }
}

fn wake_progressed(state: &AskState, ask: &AskRecord, attempt: &model::AttemptRecord, activity: &model::Activity) -> bool {
    let previous = || ask.attempts.iter().rev().filter(|a| a.n < attempt.n).take(PROGRESS_HISTORY);
    if attempt.progress.iter().any(|note| {
        (!note.text.trim().is_empty() || note.steps.is_some())
            && !previous().flat_map(|a| &a.progress)
                .any(|old| old.text.trim() == note.text.trim() && old.steps == note.steps)
    }) || activity.continuation_tool_effect
        || activity.continuation_tool_digests.iter().any(|digest|
            !previous().any(|a| a.activity.continuation_tool_digests.contains(digest)))
        || attempt.native_diff_artifact.as_ref().is_some_and(|artifact|
            !previous().any(|a| a.native_diff_artifact.as_ref() == Some(artifact))) {
        return true;
    }
    let since = ask.bounded_continuation.stages.last().map(|stage| stage.ended_at);
    let new = |at: &str| crate::asks::parse_time(at).is_some_and(|at| since.is_none_or(|since| at > since));
    ask.jobs.iter().any(|job| job.attempt == attempt.n || job.terminal.as_ref().is_some_and(|done| new(&done.at)))
        || state.questions.values().any(|question| question.ask_id == ask.ask_id && question.attempt == attempt.n)
        || state.answers.values().any(|answer| answer.ask_id == ask.ask_id && answer.attempt == attempt.n)
        || state.asks.values().any(|child| {
            child.parent_ask.as_deref() == Some(ask.ask_id.as_str())
                && child.source_lineage.as_ref().is_some_and(|proof| proof.owner_session_id == ask.target_cutex_session_id)
                && (new(&child.created_at) || child.closed_at.as_deref().is_some_and(new)
                    || child.current_attempt().is_some_and(|a| a.state == AttemptState::Answered
                        && a.ended_at.as_deref().is_some_and(new)))
        })
}

/// Called only after observe's exact occurrence recheck under the write lock.
/// Returns true if the existing answer finalizer must stop (stage/no-op).
pub fn finish_turn(
    state: &mut AskState,
    context: &AttemptIdentity,
    end: EndKind,
    artifact: Option<String>,
    preview: Option<String>,
    now: DateTime<Utc>,
    director: Option<&str>,
    items: &[Value],
) -> bool {
    let Some(ask) = state.asks.get(&context.delegation_id) else {
        return false;
    };
    if ask.bounded_continuation.current.is_none() {
        return false;
    }
    // A completion proves the exact leased occurrence, even if the runtime
    // has since reported a new generation. New declarations require live authority.
    if !matches_bound_lease(state, context)
        || ask
            .current_attempt()
            .is_none_or(|attempt| format!("{}#{}", ask.ask_id, attempt.n) != context.attempt_id)
    {
        return false;
    }
    let stopped = !ask.is_open()
        || ancestor_stopped(state, ask)
        || ask.current_attempt().is_some_and(|a| a.stop_requested);
    let guards = Guards {
        stopped,
        occurrence_valid: true,
        ..Guards::default()
    };
    let quota = end == EndKind::Quota;
    if quota && stopped {
        return false;
    }
    let attempt = ask.current_attempt().expect("current attempt was fenced");
    let woke = attempt.continuation.as_ref().is_some_and(|c| c.bounded_wake_id.is_some());
    let mut activity = attempt.activity.clone();
    for item in items {
        observe_tool_progress(&mut activity, item);
    }
    let progressed = woke && wake_progressed(state, ask, attempt, &activity);
    let disposition = state
        .update_ask(&context.delegation_id, now, |ask| {
            let data = &mut ask.bounded_continuation;
            if quota && !data.has_declaration_for(context) {
                return if data.pause_failed_wake(context, director) {
                    EndDisposition::StageNote
                } else {
                    EndDisposition::DefaultAnswer
                };
            }
            let disposition = data.end_turn(context, if quota { EndKind::Normal } else { end },
                artifact.clone(), guards, now, director);
            if disposition == EndDisposition::StageNote {
                if quota {
                    data.pause(LimitReason::Quota, director);
                } else if woke {
                    data.record_wake_progress(progressed, director);
                }
            }
            disposition
        })
        .unwrap_or(EndDisposition::DefaultAnswer);
    if disposition == EndDisposition::StageNote {
        state.update_ask(&context.delegation_id, now, |ask| {
            if let Some(attempt) = ask.current_attempt_mut() {
                attempt.activity = activity;
                attempt.state = AttemptState::Yielded;
                attempt.ended_at = Some(crate::asks::now_rfc3339(now));
                attempt.stage_note = preview;
                attempt.compaction_reminder_pending = false;
                if artifact.is_some() {
                    attempt.last_message_artifact = artifact;
                }
            }
            ask.execution = ExecutionState::Running;
            ask.hold = None;
            ask.awaiting = None;
            ask.resume = None;
        });
        for question in state
            .questions
            .values_mut()
            .filter(|q| q.ask_id == context.delegation_id && q.state == QuestionState::Open)
        {
            if format!("{}#{}", question.ask_id, question.attempt) == context.attempt_id {
                question.state = QuestionState::Stale;
            }
        }
        // The bound lease was checked in this transaction; never release another
        // delegation's new lease in response to this old turn.
        state.leases.remove(&context.owner_session_id);
    }
    changed_and_notice(state, &context.delegation_id, director, now);
    matches!(
        disposition,
        EndDisposition::StageNote | EndDisposition::AlreadyStaged
    )
}

pub fn ancestor_stopped(state: &AskState, ask: &AskRecord) -> bool {
    if crate::asks::lineage::check_admission(state,&crate::asks::routing_policy::integration::local_host_id(),&ask.ask_id).is_err(){return true;}
    let mut parent = ask.parent_ask.as_deref();
    let mut seen = std::collections::BTreeSet::new();
    while let Some(id) = parent {
        if !seen.insert(id) {
            return true;
        }
        let Some(record) = state.asks.get(id) else {
            return true;
        };
        if record.closed == Some(model::CloseOutcome::Stopped)
            || record.current_attempt().is_some_and(|a| a.stop_requested)
        {
            return true;
        }
        parent = record.parent_ask.as_deref();
    }
    false
}

pub fn guards_for(
    state: &AskState,
    ask: &AskRecord,
    status: &TargetStatus,
    archived: bool,
    permitted: bool,
) -> Guards {
    let first_approved_wake = is_approved_wake(&ask.bounded_continuation);
    // Generation is a dispatch fence. A newer observed binding supersedes
    // the status sample, but the yielded attempt can predate that binding.
    let observed_generation = state.presence.get(&ask.target_cutex_session_id)
        .and_then(|presence| presence.runtime_generation);
    Guards {
        stopped: !ask.is_open()
            || ask.current_attempt().is_some_and(|a| a.stop_requested)
            || ancestor_stopped(state, ask),
        archived,
        paused: state.pauses.contains_key(&ask.target_cutex_session_id)
            || crate::asks::agent_pause::is_paused(state, &ask.target_cutex_session_id)
            || status.plan_mode
            || status.profile_switch_pending
            || status.blocked.is_some()
            || !status.exclusive_admission,
        online: status.online && !(first_approved_wake && state.owner_offline.contains(&ask.target_cutex_session_id)),
        permission_valid: permitted,
        occurrence_valid: ask.current_attempt().is_some_and(|attempt|
            !first_approved_wake || (attempt.runtime_generation <= status.runtime_generation
                && observed_generation.is_none_or(|generation| generation <= status.runtime_generation))),
        running_turn: status.active_turn_id.is_some()
            || state.leases.contains_key(&ask.target_cutex_session_id),
        submission_unknown: ask
            .current_attempt()
            .is_some_and(|a| a.state == AttemptState::Submitting),
        restarting: !status.online && status.reconnectable,
    }
}

pub(in crate::asks) fn is_approved_wake(data: &ContinuationData) -> bool {
    data.approval.as_ref().is_some_and(|approval| {
        approval.decision == Some(crate::asks::routing_policy::RoutingDecision::Approve)
            && data.current.as_ref().is_some_and(|record| {
                approval.budget_epoch.checked_add(1) == Some(record.budget_epoch)
                    && record.wake.as_ref().is_some_and(|wake| wake.id.ends_with(":reset"))
            })
    })
}

pub(in crate::asks) fn waiting_blocker(ask: &AskRecord) -> Option<WakeBlocker> {
    let data = &ask.bounded_continuation;
    let record = data.current.as_ref()?;
    if !matches!(record.state, Phase::Waiting | Phase::Ready | Phase::Resuming) {
        return None;
    }
    // AskStore may have a queue or adapter hold before the next bounded tick.
    record.blocked_reason.or_else(|| {
        if !is_approved_wake(data) { return None; }
        match ask.hold.as_ref() {
            Some(model::Hold::TargetBusy { .. }) => Some(WakeBlocker::TargetBusy),
            Some(model::Hold::Paused { .. }) => Some(WakeBlocker::Paused),
            Some(model::Hold::RuntimeUnsupported { .. }) => Some(WakeBlocker::RuntimeUnsupported),
            Some(model::Hold::ProfileSwitchPending) => Some(WakeBlocker::ProfileSwitchPending),
            Some(model::Hold::Blocked { by }) => Some(status_blocker(by)),
            Some(model::Hold::WaitingForApproval) => Some(WakeBlocker::Routing),
            Some(model::Hold::HeldByRuntime { .. }) => Some(WakeBlocker::Admission),
            _ if record.reconciling => Some(WakeBlocker::Reconciling),
            _ => None,
        }
    })
}

fn status_blocker(reason: &model::BlockedReason) -> WakeBlocker {
    match reason {
        model::BlockedReason::Login => WakeBlocker::Login,
        model::BlockedReason::Quota => WakeBlocker::Quota,
        model::BlockedReason::RuntimeDown => WakeBlocker::RuntimeDown,
        model::BlockedReason::Budget => WakeBlocker::Budget,
    }
}

fn held_reason(state: &AskState, ask: &AskRecord, status: &TargetStatus, guards: Guards) -> Option<WakeBlocker> {
    let target = &ask.target_cutex_session_id;
    if state.pauses.contains_key(target) || crate::asks::agent_pause::is_paused(state, target) {
        return Some(WakeBlocker::Paused);
    }
    if !guards.online {
        return Some(WakeBlocker::RuntimeOffline);
    }
    if let Some(reason) = status.blocked.as_ref() {
        return Some(status_blocker(reason));
    }
    if status.plan_mode {
        Some(WakeBlocker::PlanMode)
    } else if status.profile_switch_pending {
        Some(WakeBlocker::ProfileSwitchPending)
    } else if !guards.permission_valid || !guards.occurrence_valid {
        Some(WakeBlocker::Admission)
    } else if guards.running_turn {
        Some(WakeBlocker::TargetBusy)
    } else if !status.exclusive_admission {
        Some(WakeBlocker::RuntimeUnsupported)
    } else {
        None
    }
}

/// Run before the existing target queue scan. Ready continuations enter the
/// existing ResumeRecord lane; they never launch an offline runtime.
fn tick_projection(
    state:&AskState,ask:&AskRecord,status:&TargetStatus,archived:bool,permitted:bool,quota_low:bool,
    now:DateTime<Utc>,director:Option<&str>,
)->Option<(ContinuationData,Option<ResumeRecord>,Option<model::Hold>,bool)> {
    let guards=guards_for(state,ask,status,archived,permitted);
    let mut data=ask.bounded_continuation.clone();
    let job_lane = ask.awaiting.is_some() || ask.resume.as_ref().is_some_and(|resume|
        !resume.jobs.is_empty() || matches!(resume.reason, ResumeReason::Jobs | ResumeReason::JobFailed | ResumeReason::Timeout));
    let migrated = ask.is_open() && !ask.follow_up_ended && !guards.cancelled()
        && data.migrate_legacy_limit(now,
            ask.current_attempt().is_some_and(|attempt| matches!(attempt.state, AttemptState::Yielded | AttemptState::Refused)),
            job_lane);
    if let Some(record)=data.current.as_ref() {
        if let Ok(facts)=super::delegation_children::collect(state,&record.declaration.source,record.declaration.wake.as_ref()) {
            // An unavailable later child read cannot erase authenticated facts.
            let mut next=data.clone();
            if super::delegation_children::apply(&mut next,facts).is_ok(){data=next;}
        }
    }
    let mut eligibility=data.evaluate(guards,now,director);
    let approved_wake = is_approved_wake(&data);
    if matches!(eligibility, Eligibility::Ready | Eligibility::Held)
        && !approved_wake
        && (quota_low || status.blocked == Some(model::BlockedReason::Quota))
        && data.pause(LimitReason::Quota, director)
    {
        eligibility = Eligibility::Limited;
    }
    if let Some(record) = data.current.as_mut() {
        let reason = match eligibility {
            Eligibility::Held => held_reason(state, ask, status, guards),
            Eligibility::Waiting if approved_wake => {
                held_reason(state, ask, status, guards)
            },
            Eligibility::Reconciling
                if matches!(record.state, Phase::Ready | Phase::Resuming)
                    || !matches!(record.declaration.wake, Some(WakeCondition::Children { .. }))
                        && record.next_wake_at.is_some_and(|at| now >= at) =>
            {
                Some(if guards.restarting { WakeBlocker::Reconnecting } else { WakeBlocker::Reconciling })
            }
            Eligibility::Ready if record.blocked_reason == Some(WakeBlocker::Routing) => {
                // Only the final authority-fenced routing check can clear this.
                Some(WakeBlocker::Routing)
            }
            _ => None,
        };
        record.blocked_reason = reason;
    }
    let mut resume=ask.resume.clone();let mut hold=ask.hold.clone();
    match eligibility {
        Eligibility::Ready if resume.is_none()=>{
            let source=&data.current.as_ref().expect("ready record").declaration;
            if let Some(from_attempt)=ask.attempts.iter().find(|a|format!("{}#{}",ask.ask_id,a.n)==source.source.attempt_id).map(|a|a.n){
                resume=Some(ResumeRecord{reason:ResumeReason::Resumed,since:crate::asks::now_rfc3339(now),from_attempt,jobs:vec![],by:None,note:Some(source.note.clone())});hold=None;
            }
        },
        Eligibility::Limited|Eligibility::Cancelled=>resume=None,
        _=>{},
    }
    (data!=ask.bounded_continuation||resume!=ask.resume||hold!=ask.hold).then_some((data,resume,hold,migrated))
}

const LOW_QUOTA_PERCENT: f64 = 5.0;

fn quota_gauge_applies(gauge: &crate::profiles::quota::Gauge, model: Option<&str>) -> bool {
    use crate::management::v2::profile_quota_native::{GAUGE_PRIMARY, GAUGE_SECONDARY};
    match gauge.source {
        Some("native") => matches!(gauge.id.as_str(), GAUGE_PRIMARY | GAUGE_SECONDARY),
        Some("claude") => match gauge.window_label.as_deref() {
            Some("5h" | "7d") => true,
            Some("Opus 7d") => model.is_some_and(|model| model.contains("opus")),
            Some("Sonnet 7d") => model.is_some_and(|model| model.contains("sonnet")),
            _ => false,
        },
        // Custom display gauges lack a model/usage-scope binding. Hard
        // runtime holds still apply to these profiles.
        _ => false,
    }
}

fn profile_quota_low(profile: &str, model: Option<&str>, now: DateTime<Utc>) -> bool {
    crate::profiles::store::account_by_key(profile).ok().flatten()
        .and_then(|account| crate::management::v2::profile_quota::cached_gauges(&account).ok())
        .is_some_and(|report| report.gauges.iter().any(|gauge|
            quota_gauge_applies(gauge, model) && !gauge.stale
                && gauge.error.is_none() && !gauge.past_unobserved_reset(now.timestamp())
                && gauge.remaining_percent.is_some_and(|percent| (0.0..=LOW_QUOTA_PERCENT).contains(&percent))))
}

pub fn tick_due(
    world: &dyn SchedulerWorld,
    runtime: &dyn AskRuntime,
    store: &AskStore,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let snapshot=store.shared()?;
    let candidates: Vec<_> = snapshot
            .asks
            .values()
            .filter(|ask| {
                ask.remote.is_none()
                    && ask
                        .bounded_continuation
                        .current
                        .as_ref()
                        .is_some_and(|r| r.state != Phase::Cancelled)
            })
            .collect();
    if candidates.is_empty() {
        return Ok(());
    }
    let directory = world.directory().ok();
    let mut changed=Vec::new();
    let mut quota = std::collections::HashMap::new();
    for ask in candidates {
        let status = runtime.target_status(&ask.target_cutex_session_id);
        let director = world.continuation_director(ask);
        let archived = directory.as_ref().is_some_and(|d| {
            d.get(&ask.target_cutex_session_id)
                .is_none_or(|a| a.archived)
        });
        let permitted = admission_permission(world, directory.as_ref(), ask);
        // Read the daemon's local quota cache only for a wake approaching
        // admission. No profile IO is done under the AskStore transaction.
        let due = ask.bounded_continuation.current.as_ref().is_some_and(|r|
            matches!(r.state, Phase::Waiting | Phase::Ready | Phase::Limited)
                && r.next_wake_at.is_some_and(|at| now >= at));
        let quota_low = due && !status.profile_switch_pending && !is_approved_wake(&ask.bounded_continuation)
            && directory.as_ref().and_then(|directory| directory.get(&ask.target_cutex_session_id))
                .is_some_and(|target| target.profile.as_deref().is_some_and(|profile| {
                    let model = target.model.as_deref();
                    *quota.entry((profile, model)).or_insert_with(|| profile_quota_low(profile, model, now))
                }));
        if tick_projection(&snapshot,ask,&status,archived,permitted,quota_low,now,director.as_deref()).is_some(){
            changed.push((ask.ask_id.clone(),ask.revision,status,director,archived,permitted,quota_low));
        }
    }
    if changed.is_empty(){return Ok(());}
    // One transaction for the dirty batch, never one whole-store draft for
    // every merely waiting continuation. Recheck all mutable guards/facts.
    store.with_state(|state| {
        for (id,revision,status,director,archived,permitted,quota_low) in changed {
            let Some(ask)=state.asks.get(&id).filter(|ask|ask.revision==revision) else{continue};
            let Some((data,resume,hold,migrated))=tick_projection(state,ask,&status,archived,permitted,quota_low,now,director.as_deref()) else{continue};
            let continuation_changed=data!=ask.bounded_continuation;
            let old_card = ask.bounded_continuation.approval.clone().filter(|card| migrated && card.decision.is_none());
            state.update_ask(&id,now,|ask|{ask.bounded_continuation=data;ask.resume=resume;ask.hold=hold;});
            super::super::stop_settlement::close_cancelled_continuation(state, &id, now);
            if continuation_changed {changed_and_notice(state,&id,director.as_deref(),now);}
            if migrated {
                let ask = state.asks[&id].clone();
                if let Some(mut card) = old_card {
                    card.revision += 1;
                    approval::approval_event(state, &ask, &card);
                }
                for delivery in state.deliveries.values_mut().filter(|delivery|
                    delivery.ask_id == id && delivery.ref_id.starts_with("continuationExpired@")
                        && delivery.state == model::DeliveryState::Pending
                        && delivery.unsubmitted && delivery.event_id.is_none())
                {
                    delivery.state = model::DeliveryState::Acknowledged;
                    delivery.settled_by = Some("superseded".into());
                    delivery.updated_at = crate::asks::now_rfc3339(now);
                }
                if let Some(delivery_id) = super::super::delivery::record_state_delivery(state, &ask, "continuationMigrated", now) {
                    if ask.options.notify == model::Notify::Turn {
                        state.deliveries.get_mut(&delivery_id).unwrap().passive = false;
                    }
                }
            }
        }
    })?;
    Ok(())
}

/// Continuations recheck the same boundary and capability snapshot as normal
/// admission. An earlier approval covers only the unchanged snapshot.
pub fn admission_permission(
    world: &dyn SchedulerWorld,
    directory: Option<&crate::asks::directory::Directory>,
    ask: &AskRecord,
) -> bool {
    let Some(directory) = directory else {
        return false;
    };
    let Ok(controller) = ask.controller() else {
        return false;
    };
    if controller
        .as_deref()
        .is_some_and(|caller| !directory.may_delegate(caller, &ask.target_cutex_session_id))
    {
        return false;
    }
    let Ok(inputs) = crate::peers::asks::gate_inputs(world, ask) else {
        return false;
    };
    let evaluated = crate::asks::gate::evaluate(&crate::asks::gate::ask_facts(ask), &inputs);
    !evaluated.required
        || ask.gate.as_ref().is_some_and(|old| {
            old.admitted_with_approval && old.snapshot_sha256 == evaluated.snapshot_sha256
        })
}

pub(crate) fn record_routing_wait(state: &mut AskState, ask_id: &str, wake_id: &str, now: DateTime<Utc>) {
    let Some(record) = state.asks.get(ask_id).and_then(|ask| ask.bounded_continuation.current.as_ref()) else {
        return;
    };
    if record.state != Phase::Ready || record.blocked_reason == Some(WakeBlocker::Routing)
        || !record.wake.as_ref().is_some_and(|wake| wake.id == wake_id) {
        return;
    }
    state.update_ask(ask_id, now, |ask| {
        if let Some(record) = ask.bounded_continuation.current.as_mut() {
            record.blocked_reason = Some(WakeBlocker::Routing);
        }
    });
    notify_continuation_changed(state, ask_id);
}

pub fn bounded_wake(ask: &AskRecord) -> Option<String> {
    let current = ask.bounded_continuation.current.as_ref()?;
    (current.state == Phase::Ready)
        .then(|| current.wake.as_ref().map(|w| w.id.clone()))
        .flatten()
}

pub fn accepted(ask: &mut AskRecord, attempt_n: u32, turn_id: &str) {
    let Some(record) = ask.attempts.iter().find(|a| a.n == attempt_n) else {
        return;
    };
    let Some(wake_id) = record
        .continuation
        .as_ref()
        .and_then(|c| c.bounded_wake_id.clone())
    else {
        return;
    };
    let message = record.native_message_id.clone();
    let generation = record.runtime_generation;
    let context = AttemptIdentity {
        delegation_id: ask.ask_id.clone(),
        attempt_id: format!("{}#{attempt_n}", ask.ask_id),
        owner_session_id: ask.target_cutex_session_id.clone(),
        runtime_generation: generation,
        parent_turn_id: turn_id.into(),
    };
    let _ = ask
        .bounded_continuation
        .admission_accepted(&wake_id, &context, &message);
}

pub fn refused(ask: &mut AskRecord, attempt_n: u32) {
    let Some(record) = ask.attempts.iter().find(|a| a.n == attempt_n) else {
        return;
    };
    let Some(wake_id) = record
        .continuation
        .as_ref()
        .and_then(|c| c.bounded_wake_id.clone())
    else {
        return;
    };
    let message = record.native_message_id.clone();
    let _ = ask
        .bounded_continuation
        .admission_definitely_refused(&wake_id, &message);
}

pub fn unknown(ask: &mut AskRecord) {
    if let Some(wake) = ask
        .bounded_continuation
        .current
        .as_ref()
        .and_then(|r| r.wake.as_ref())
        .map(|w| w.id.clone())
    {
        let _ = ask.bounded_continuation.submission_unknown(&wake);
    }
}

fn notify_continuation_changed(state: &mut AskState, ask_id: &str) {
    let Some(ask) = state.asks.get(ask_id) else { return };
    let mut recipients = AskState::ask_sessions(ask);
    recipients.push(crate::management::v2::services::HOST_EVENT_SESSION_ID.into());
    state.notice(
        "cutex/delegation/continuationChanged",
        recipients,
        json!({"projectId": ask.project_id, "resourceId": ask_id, "revision": ask.revision}),
    );
}

pub fn changed_and_notice(
    state: &mut AskState,
    ask_id: &str,
    _director: Option<&str>,
    now: DateTime<Utc>,
) {
    let notice = state
        .update_ask(ask_id, now, |ask| {
            ask.bounded_continuation.enqueue_limit_notice()
        })
        .flatten();
    super::super::stop_settlement::close_cancelled_continuation(state, ask_id, now);
    notify_continuation_changed(state, ask_id);
    if let Some((notice, ask)) = notice.zip(state.asks.get(ask_id)) {
        let mut sessions = vec![crate::management::v2::services::HOST_EVENT_SESSION_ID.to_string()];
        if let Some(director) = &notice.director_session_id {
            if !sessions.contains(director) {
                sessions.push(director.clone());
            }
        }
        // A notification is an invalidation, not a tree read. Child identities
        // require the recipient-specific visibility projection on a later GET.
        let mut summary=projection(&ask.bounded_continuation);
        summary["waitingFor"]=Value::Null;
        state.notice("cutex/delegation/continuationPaused", sessions,
            json!({"noticeId": notice.id, "projectId": ask.project_id, "resourceId": ask_id,
                "budgetEpoch": notice.budget_epoch, "reason": notice.reason, "continuation": summary}));
    }
}

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
