use anyhow::Result;
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use std::time::{Duration, Instant};

use super::{fault, parity, project_admin::VerifiedCaller, require, tool_arguments, Store};
use crate::owner_pins::{
    self, store::{AgentCaller, AnswerInput, MemoChange, MemoWrite, MemoWriter, WRITE_BUSY_TIMEOUT}, AnswerActor, OwnerPinsStore, PinError, State,
};
use crate::role_revision::MAX_JSON_SAFE_INTEGER;

pub(super) const NAME: &str = "pa_memos";

pub(super) fn definitions() -> Vec<Value> {
    let owner_pin = owner_pins::tool::definitions().into_iter()
        .find(|tool| tool["name"] == owner_pins::tool::OWNER_PIN).expect("owner_pin schema");
    let mut memo = owner_pin["inputSchema"]["properties"].clone();
    let fields = memo.as_object_mut().expect("owner_pin properties");
    fields.retain(|name, _| MEMO_FIELDS.contains(&name.as_str()));
    fields.get_mut("kind").expect("memo kind")["description"] = json!("Type of memo.");
    vec![json!({
        "name":NAME,
        "description":"List, read, create, update, resolve or answer memos on this host under the owner's memo settings. Delete requests an exact owner confirmation. Update only memos you wrote. Your answers are stored on the memo with your Personal Assistant identity and session ID. They carry no owner approval and do not wake the author. Reuse the same actionId and arguments after an uncertain result.",
        "inputSchema":{
            "type":"object","required":["op"],"additionalProperties":false,
            "properties":{
                "op":{"type":"string","enum":["list","read","create","update","resolve","answer","delete"]},
                "pinId":{"type":"string","pattern":"^pin-[a-zA-Z0-9-]+$","maxLength":80,
                    "description":"Required for read, update, resolve, answer and delete."},
                "expectedRevision":{"type":"integer","minimum":1,"maximum":MAX_JSON_SAFE_INTEGER,
                    "description":"Current memo revision. Required for update, resolve, answer and delete."},
                "actionId":{"type":"string","minLength":1,"maxLength":128,"description":"Required for writes."},
                "state":{"type":"string","enum":["open","all","done","dropped"],
                    "description":"List accepts open or all and defaults to open. Resolve requires done or dropped."},
                "agentId":{"type":"string","maxLength":200,"description":"Optional exact local agent session ID filter for list."},
                "limit":{"type":"integer","minimum":1,"maximum":owner_pins::RESOLVED_PAGE,
                    "description":"Maximum resolved memos to include in list with state all."},
                "memo":{"type":"object","properties":memo,"minProperties":1,"additionalProperties":false,
                    "description":"Content for create or for updating your own memo. Create requires kind and title."},
                "optionIndex":{"type":"integer","minimum":0,"maximum":5,
                    "description":"Zero-based choice for answer. Give either optionIndex or text."},
                "text":{"type":"string","minLength":1,"maxLength":owner_pins::MAX_ANSWER_TEXT,
                    "description":"Custom answer text when the memo allows it."},
                "note":{"type":"string","maxLength":owner_pins::MAX_NOTE_CHARS,"description":"Optional note for resolve or answer."}
            }
        }
    })]
}

const MEMO_FIELDS: &[&str] = &["kind", "title", "detail", "links", "options", "allowCustom"];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum ListState {
    Open,
    All,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "camelCase", rename_all_fields = "camelCase", deny_unknown_fields)]
enum Request {
    List { state: Option<ListState>, agent_id: Option<String>, limit: Option<usize> },
    Read { pin_id: String },
    Create { action_id: String, memo: Map<String, Value> },
    Update { action_id: String, pin_id: String, expected_revision: u64, memo: Map<String, Value> },
    Resolve { action_id: String, pin_id: String, expected_revision: u64, state: State, note: Option<String> },
    Answer { action_id: String, pin_id: String, expected_revision: u64, option_index: Option<usize>, text: Option<String>, note: Option<String> },
    Delete { action_id: String, pin_id: String, expected_revision: u64 },
}

fn pin_error(error: PinError) -> anyhow::Error {
    match error {
        PinError::Invalid(_) => tool_arguments::invalid("arguments", "invalid memo fields"),
        PinError::Storage(_) => fault("assistant_unavailable"),
        error @ (PinError::RevisionConflict(_) | PinError::OwnerNoteImmutable | PinError::NotAuthor) => {
            fault(error.code().0).context(MemoTargetError(error))
        }
        _ => fault(error.code().0),
    }
}

#[derive(Debug)]
struct MemoTargetError(PinError);

impl std::fmt::Display for MemoTargetError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.code().1)
    }
}

pub(super) fn error_response(error: &anyhow::Error) -> Option<(u16, Value)> {
    let error = &error.downcast_ref::<MemoTargetError>()?.0;
    let (code, message) = error.code();
    let mut body = json!({"error":{"code":code,"message":message}});
    if let PinError::RevisionConflict(current) = error {
        body["error"]["details"] = json!({"currentRevision":current});
        Some((409, body))
    } else {
        Some((403, body))
    }
}

fn pin_id(id: &str) -> Result<()> {
    require(owner_pins::valid_id(id), "invalid_arguments")
}

fn action_id(id: &str) -> Result<()> {
    require(
        id.len() <= 128 && !id.is_empty() && id.trim() == id && !id.chars().any(char::is_control),
        "invalid_arguments",
    )
}

// Keep caller-chosen IDs out of the durable self-action receipt namespace.
fn receipt_action(action: &str) -> String {
    format!("pa-memos-{action}")
}

fn revision(revision: u64) -> Result<()> {
    require((1..=MAX_JSON_SAFE_INTEGER).contains(&revision), "invalid_arguments")
}

fn checked_memo(memo: Map<String, Value>) -> Result<owner_pins::store::AgentRequest> {
    require(!memo.is_empty() && memo.iter().all(|(name, value)| {
        MEMO_FIELDS.contains(&name.as_str()) && (!value.is_null() || name == "options")
    }), "invalid_arguments")?;
    owner_pins::tool::request(Value::Object(memo)).map_err(pin_error)
}

pub(super) fn call(store: &Store, caller: &VerifiedCaller, name: &str, args: &Value) -> Result<Value> {
    require(name == NAME, "unknown_tool")?;
    let request = tool_arguments::parse(args, "")?;
    match request {
        Request::List { state, agent_id, limit } => {
            parity::require_enabled(store, caller, "memoRead")?;
            if let Some(agent) = &agent_id {
                require(!agent.is_empty() && agent.len() <= 200 && agent.bytes().all(|b| {
                    b.is_ascii_alphanumeric() || b".-_:".contains(&b)
                }), "invalid_arguments")?;
            }
            let limit = limit.unwrap_or(owner_pins::RESOLVED_PAGE);
            require((1..=owner_pins::RESOLVED_PAGE).contains(&limit), "invalid_limit")?;
            let Some(pins) = OwnerPinsStore::existing_for_memos().map_err(pin_error)? else {
                return Ok(json!({"pins":[],"openCount":0}));
            };
            let list = pins.owner_list(matches!(state, Some(ListState::All)), agent_id.as_deref(), limit)
                .map_err(pin_error)?;
            Ok(serde_json::to_value(list)?)
        }
        Request::Read { pin_id: id } => {
            parity::require_enabled(store, caller, "memoRead")?;
            pin_id(&id)?;
            Ok(json!({"pin":existing_board()?.read_memo(&id).map_err(pin_error)?}))
        }
        Request::Create { action_id: action, memo } => {
            action_id(&action)?;
            let request = checked_memo(memo)?;
            require(request.kind.is_some() && request.title.is_some(), "invalid_arguments")?;
            let action = receipt_action(&action);
            let digest = crate::approvals::request_digest(&json!([NAME,args]));
            let (receipt, changed) = with_write(store, caller, |tx, agent| {
                OwnerPinsStore::pa_create(tx, agent, request, &action, &digest, Utc::now())
            })?;
            if let Some(pin) = changed {
                owner_pins::publish_pin(&pin);
            }
            Ok(receipt)
        }
        Request::Update { action_id, pin_id, expected_revision, memo } => {
            let change = MemoChange::Update(checked_memo(memo)?);
            write_change(store, caller, args, &action_id, &pin_id, expected_revision, change)
        }
        Request::Resolve { action_id, pin_id, expected_revision, state, note } => {
            require(matches!(state, State::Done | State::Dropped), "invalid_arguments")?;
            let note = note.as_deref().map(|note| owner_pins::text(note, "note", owner_pins::MAX_NOTE_CHARS, true))
                .transpose().map_err(pin_error)?;
            let change = MemoChange::Resolve { state, note };
            write_change(store, caller, args, &action_id, &pin_id, expected_revision, change)
        }
        Request::Answer { action_id, pin_id, expected_revision, option_index, text, note } => {
            let answer = AnswerInput::from_fields(option_index, text.as_deref(), note.as_deref()).map_err(pin_error)?;
            let mut receipt = write_change(store, caller, args, &action_id, &pin_id, expected_revision, MemoChange::Answer(answer))?;
            receipt["answeredBy"] = json!(AnswerActor::PersonalAssistant);
            receipt["delivery"] = json!("memoOnly");
            Ok(receipt)
        }
        Request::Delete { action_id: action, pin_id: id, expected_revision } => {
            action_id(&action)?;
            pin_id(&id)?;
            revision(expected_revision)?;
            parity::require_enabled(store, caller, "memoWrite")?;
            super::padelete::request_memo(store, caller, &action, &id, expected_revision, || {
                let pin = existing_board()?.read_memo(&id).map_err(pin_error)?;
                if pin.revision != expected_revision {
                    return Err(pin_error(PinError::RevisionConflict(pin.revision)));
                }
                Ok(super::padelete::Preview::memo(&pin.title))
            })
        }
    }
}

fn existing_board() -> Result<OwnerPinsStore> {
    OwnerPinsStore::existing_for_memos().map_err(pin_error)?.ok_or_else(|| fault("pin_not_found"))
}

fn with_write<T>(
    store: &Store,
    caller: &VerifiedCaller,
    run: impl FnOnce(MemoWrite<'_>, &AgentCaller) -> owner_pins::PinResult<T>,
) -> Result<T> {
    parity::require_enabled(store, caller, "memoWrite")?;
    let pins = OwnerPinsStore::open_default().map_err(pin_error)?;
    let mut connection = pins.memo_write_connection().map_err(pin_error)?;
    with_prepared_write(store, caller, &mut connection, MemoWriter::wait, run)
}

fn with_prepared_write<T>(
    store: &Store,
    caller: &VerifiedCaller,
    pins: &mut MemoWriter,
    mut wait: impl FnMut(&mut MemoWriter, Duration) -> owner_pins::PinResult<()>,
    run: impl FnOnce(MemoWrite<'_>, &AgentCaller) -> owner_pins::PinResult<T>,
) -> Result<T> {
    let mut deadline = None;
    let mut run = run;
    loop {
        // Reserve PA before pins. Return the uncalled operation only when
        // BEGIN fails, so a memo or receipt commit is never replayed.
        let attempt = store.reserve_grant(|grant| {
            let assistant = grant.require(caller, "memoWrite")?;
            match pins.try_begin().map_err(pin_error)? {
                Some(memo_tx) => {
                    let agent = AgentCaller {
                        agent_id: caller.session_id().as_str().to_owned(),
                        agent_name: Some(assistant.config.name),
                        turn_id: None,
                    };
                    run(memo_tx, &agent).map(Ok).map_err(pin_error)
                }
                None => Ok(Err(run)),
            }
        })?;
        // The PA reservation has ended before any blocking wait.
        run = match attempt {
            Ok(value) => return Ok(value),
            Err(retry) => retry,
        };
        let deadline = *deadline.get_or_insert_with(|| Instant::now() + WRITE_BUSY_TIMEOUT);
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(fault("assistant_unavailable"));
        }
        wait(pins, remaining).map_err(pin_error)?;
    }
}

fn write_change(
    store: &Store,
    caller: &VerifiedCaller,
    args: &Value,
    action: &str,
    id: &str,
    expected_revision: u64,
    change: MemoChange,
) -> Result<Value> {
    action_id(action)?;
    pin_id(id)?;
    revision(expected_revision)?;
    let action = receipt_action(action);
    let digest = crate::approvals::request_digest(&json!([NAME,args]));
    let (receipt, changed) = with_write(store, caller, |tx, agent| {
        OwnerPinsStore::pa_change(tx, &agent.agent_id, id, expected_revision, change, &action, &digest, Utc::now())
    })?;
    if let Some(pin) = changed {
        owner_pins::publish_pin(&pin);
    }
    Ok(receipt)
}

/// Entry for the verified owner approval flow. The MCP adapter never calls this directly.
pub(crate) fn delete_approved(
    store: &Store,
    caller: &VerifiedCaller,
    id: &str,
    expected_revision: u64,
    action: &str,
    approval: &super::padelete::DeleteApproval,
) -> Result<Value> {
    action_id(action)?;
    pin_id(id)?;
    revision(expected_revision)?;
    let action = receipt_action(action);
    let digest = crate::approvals::request_digest(&json!([NAME,"delete",id,expected_revision]));
    if approval.replay_only() {
        parity::require_enabled(store, caller, "memoWrite")?;
        let no_receipt = || fault("approval_consumed_no_receipt");
        let pins = OwnerPinsStore::existing_for_memos().map_err(pin_error)?.ok_or_else(no_receipt)?;
        return pins.replay_memo_delete(caller.session_id().as_str(), &action, &digest)
            .map_err(pin_error)?.ok_or_else(no_receipt);
    }
    let (receipt, removed) = with_write(store, caller, |tx, agent| {
        OwnerPinsStore::owner_delete_at_revision(tx, &agent.agent_id, id, expected_revision, &action, &digest, Utc::now())
    })?;
    if removed {
        owner_pins::publish_deleted(id);
    }
    Ok(receipt)
}

#[cfg(test)]
mod tests;
