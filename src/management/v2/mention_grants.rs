use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::mention_grants as grants;
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::{json, Value};
use std::net::TcpStream;

#[path = "mention_grant_batch.rs"]
mod batch;

pub(super) const PATH: &str = "/v2/mention-grants";
pub(super) fn matches(path: &str) -> bool {
    path == PATH
        || path
            .strip_prefix(PATH)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

#[derive(Debug, PartialEq)]
struct Failure {
    status: u16,
    code: &'static str,
    retryable: bool,
    details: Value,
}

impl From<(u16, &'static str)> for Failure {
    fn from((status, code): (u16, &'static str)) -> Self {
        Self {
            status,
            code,
            retryable: status == 503,
            details: json!({}),
        }
    }
}

impl Failure {
    fn peer(host: &str, source: &anyhow::Error) -> Self {
        let failure = grants::peer::failure(source);
        Self {
            status: failure.status,
            code: failure.code,
            retryable: failure.retryable,
            details: failure.details(host),
        }
    }

    fn grant(source: &anyhow::Error) -> Self {
        let failure = grants::peer::failure(source);
        Self {
            status: failure.status,
            code: failure.code,
            retryable: failure.retryable,
            details: failure.diagnostic(),
        }
    }

    fn authority(source: crate::asks::store::AskError) -> Self {
        let status = match source.code {
            "resourceNotFound" => 404,
            "director_state_unavailable" => 503,
            _ => 500,
        };
        let mut failure = Self::from((status, source.code));
        if !source.extra.is_null() {
            failure.details = source.extra;
        }
        failure
    }
}

const INVALID_FIELDS: &str = "invalidFields";
const TARGET_HOST_MISMATCH: &str = "targetHostMismatch";
const INVALID_ARTIFACT_LOCATOR: &str = "invalidArtifactLocator";

fn invalid_intent_details(reason: &str) -> Value {
    json!({"reasonCode": reason})
}

fn invalid_resource_fields(resource: &Value) -> &'static str {
    if resource["kind"] == "artifact"
        && (!resource["hostId"].as_str().is_some_and(|id| !id.is_empty())
            || !resource["artifactId"].as_str().is_some_and(crate::artifacts::is_artifact_id)
            || !resource["version"].as_i64().is_some_and(|version| version > 0))
    {
        INVALID_ARTIFACT_LOCATOR
    } else {
        INVALID_FIELDS
    }
}

fn invalid_request_body(body: &[u8], resource_path: &str) -> Failure {
    let reason = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|value| value.pointer(resource_path).map(invalid_resource_fields))
        .unwrap_or(INVALID_FIELDS);
    (400, reason).into()
}

/// The management daemon accepts ordinary and grant-bearing owner inputs on
/// the same route. Keep conflicting submissions of one identity apart while
/// their durable ledgers are being established. Same-kind replays continue
/// through their original idempotency logic.
type InputKey = (String, String);
type Ingress = std::collections::HashMap<InputKey, (bool, usize)>;

fn ingress() -> &'static std::sync::Mutex<Ingress> {
    static ACTIVE: std::sync::OnceLock<std::sync::Mutex<Ingress>> = std::sync::OnceLock::new();
    ACTIVE.get_or_init(Default::default)
}
pub(super) struct InputClaim(InputKey);
impl Drop for InputClaim {
    fn drop(&mut self) {
        let mut active = ingress().lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, count)) = active.get_mut(&self.0) {
            *count -= 1;
            if *count == 0 {
                active.remove(&self.0);
            }
        }
    }
}

pub(super) fn claim_input(
    session: &str,
    message: &str,
    with_grants: bool,
) -> Result<InputClaim, super::user_input::UserInputExecutionError> {
    let key = (session.to_owned(), message.to_owned());
    let conflict = || {
        super::input_ledger::route_error(
            "actionConflict",
            "This message ID belongs to a different submission".into(),
            false,
        )
    };
    {
        let mut active = ingress().lock().unwrap_or_else(|e| e.into_inner());
        let (kind, count) = active.entry(key.clone()).or_insert((with_grants, 0));
        if *kind != with_grants {
            return Err(conflict());
        }
        *count += 1;
    }
    let claim = InputClaim(key);
    if !with_grants {
        let check = || -> anyhow::Result<bool> {
            let path = crate::config::paths::runtime_dir()?
                .join("mention-grants/mention-grants-v1.sqlite3");
            if !path.try_exists()? {
                return Ok(false);
            }
            let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM submissions WHERE recipient_session=?1 AND message_id=?2)",
                rusqlite::params![session,message],|row|row.get(0))?)
        };
        if check().map_err(|_| {
            super::input_ledger::route_error(
                "persistenceUnavailable",
                "Could not check the message receipt".into(),
                true,
            )
        })? {
            return Err(conflict());
        }
    }
    Ok(claim)
}

struct DispatchPermit {
    // A slow peer reservation may outlive the original full-scope device.
    // Retain only its ID, never a bearer credential.
    sender: Option<String>,
    session: String,
    message: String,
    request: String,
    digest: String,
}

thread_local! {
    static DISPATCH: std::cell::RefCell<Option<DispatchPermit>> = const { std::cell::RefCell::new(None) };
}

struct RestorePermit(Option<DispatchPermit>);
impl Drop for RestorePermit {
    fn drop(&mut self) {
        DISPATCH.replace(self.0.take());
    }
}

pub(super) fn current_dispatch(session: &str, message: &str, request: &str) -> bool {
    DISPATCH.with_borrow(|permit| {
        permit.as_ref().is_some_and(|permit| {
            permit.session == session && permit.message == message && permit.request == request
        })
    })
}

fn require_dispatch_owner(permit: &DispatchPermit) -> Result<(), super::user_input::UserInputExecutionError> {
    if !super::owner_ingress_media::check_token(permit.sender.as_deref(), true)? {
        return Err(super::input_ledger::route_error("ownerRequired",
            "The original sender no longer has permission to issue grants".into(), false));
    }
    Ok(())
}

pub(super) fn release_for_dispatch(
    session: &str,
    message: &str,
    request: &str,
) -> Result<(), super::user_input::UserInputExecutionError> {
    DISPATCH.with_borrow(|permit| {
        let Some(permit) = permit else { return Ok(()); };
        if permit.session != session || permit.message != message || permit.request != request { return Ok(()); }
        require_dispatch_owner(permit)?;
        let release = || -> anyhow::Result<()> {
            super::input_disposal::check(session,[message])?;
        let mut db = grants::open(&crate::config::paths::runtime_dir()?.join("mention-grants"))?;
            let raw: String = db.query_row(
                "SELECT payload_json FROM submission_delivery WHERE recipient_session=?1 AND message_id=?2",
                rusqlite::params![session,message], |row| row.get(0),
            )?;
            let payload: Value = serde_json::from_str(&raw)?;
            let canonical = &payload["canonical"];
            anyhow::ensure!(super::native_requests::canonical_request_sha256(canonical)? == permit.digest,
                "stored grant input changed");
            let recipient: grants::wire::Agent = serde_json::from_value(canonical["recipient"].clone())?;
            anyhow::ensure!(recipient.session_id == session && recipient.host_id == crate::peers::pair::host()
                && canonical["params"]["clientUserMessageId"] == message, "grant recipient mismatch");
            let envelope = serde_json::from_value(canonical["mentionGrants"].clone())?;
            grants::release_submission(&mut db, &recipient, message, &permit.digest, request, &envelope,
                chrono::Utc::now().timestamp_millis())
        };
        release().map_err(|_| super::input_ledger::route_error("persistenceUnavailable",
            "Could not release the grant-bearing input".into(), true))
    })
}

pub(super) fn before_invocation(
    session: &str,
    message: &str,
    request: &str,
) -> Result<(), super::user_input::UserInputExecutionError> {
    if !current_dispatch(session, message, request) {
        return Ok(());
    }
    DISPATCH.with_borrow(|permit| require_dispatch_owner(permit.as_ref().expect("current dispatch")))?;
    let mark = || -> anyhow::Result<()> {
        let db = grants::open(&crate::config::paths::runtime_dir()?.join("mention-grants"))?;
        anyhow::ensure!(db.execute("UPDATE submission_delivery SET payload_json=json_set(payload_json,'$.dispatchInvoked',json('true'))
            WHERE recipient_session=?1 AND message_id=?2 AND outcome_json IS NULL AND json_extract(payload_json,'$.dispatchArmed')=1
            AND json_extract(payload_json,'$.dispatchId')=?3 AND json_extract(payload_json,'$.dispatchInvoked')=0",
            rusqlite::params![session,message,request])?==1,"invalid dispatch checkpoint");
        Ok(())
    };
    mark().map_err(|_| {
        super::input_ledger::route_error(
            "persistenceUnavailable",
            "Could not record input dispatch".into(),
            true,
        )
    })
}

/// Same strict wire and recipient checks on both sides of the ingress
/// transaction. Only the worker resolves targets and reserves grants.
fn parse_intent<'a>(
    session: &str,
    params: &'a Value,
) -> Result<(grants::wire::Envelope, grants::wire::Agent, &'a str), super::user_input::UserInputExecutionError> {
    let err = |code: &str, retryable| {
        let mut error = super::input_ledger::route_error(code, code.into(), retryable);
        error.details = json!({"messageId":params["clientUserMessageId"]});
        if code == "invalidIntent" {
            error.details["reasonCode"] = json!(INVALID_FIELDS);
        }
        error
    };
    if !super::input_ledger::enabled() {
        return Err(err("featureUnsupported", false));
    }
    if params.get("interruptSend").is_some() {
        return Err(err("unsupportedSendShape", false));
    }
    let raw = params.get("mentionGrants")
        .ok_or_else(|| err("invalidIntent", false))?;
    let envelope = grants::wire::Envelope::deserialize(raw).map_err(|_| {
        let mut error = err("invalidIntent", false);
        if raw["items"].as_array().is_some_and(|items| {
            items.iter().any(|item| invalid_resource_fields(&item["intent"]["resource"]) == INVALID_ARTIFACT_LOCATOR)
        }) {
            error.details["reasonCode"] = json!(INVALID_ARTIFACT_LOCATOR);
        }
        error
    })?;
    let recipient = grants::wire::Agent {
        host_id: crate::peers::pair::host(),
        session_id: session.to_owned(),
    };
    envelope
        .validate_for(&recipient)
        .map_err(|failure| {
            let mut error = err("invalidIntent", false);
            let reason = match failure.to_string().as_str() {
                "invalid artifact version" => INVALID_ARTIFACT_LOCATOR,
                "recipient mismatch" if envelope.items.iter().any(|item|
                    item.intent.recipient.host_id != recipient.host_id
                ) => TARGET_HOST_MISMATCH,
                _ => INVALID_FIELDS,
            };
            error.details["reasonCode"] = json!(reason);
            error
        })?;
    let message = params
        .get("clientUserMessageId")
        .and_then(Value::as_str)
        .ok_or_else(|| err("invalidIntent", false))?;
    if grants::batch::is_origin(message) {
        return Err(err("invalidIntent", false));
    }
    Ok((envelope, recipient, message))
}

pub(super) fn validate_intent(
    session: &str,
    params: &Value,
) -> Result<(), super::user_input::UserInputExecutionError> {
    use grants::wire::{Resource, Right};
    let (envelope, recipient, _) = parse_intent(session, params)?;
    let err = |code: &str| super::input_ledger::route_error(code, code.into(), code == "persistenceUnavailable");
    let active = |id: &str| {
        let row = crate::session::store::shared_session_row(id).map_err(|_| err("persistenceUnavailable"))?;
        if row.is_some_and(|row| row.agent_enabled && !row.is_retired()) {
            Ok(())
        } else {
            Err(err("resourceNotFound"))
        }
    };
    active(session)?;
    for item in &envelope.items {
        let intent = &item.intent;
        let host = grants::peer::resource_host(intent);
        if host != recipient.host_id {
            // Paired-host policy is local. Never call reserve_remote on HTTP.
            grants::peer::resolve_pair(host)
                .and_then(|peer| grants::peer::require_rights(&peer, intent.right_mask()))
                .map_err(|e| peer_submission_error(&intent.chip_id, host, &e))?;
            continue;
        }
        let allowed = match &intent.resource {
            Resource::Agent { agent } => {
                active(&agent.session_id)?;
                !intent.rights.contains(&Right::Delegate)
                    || !crate::personal_assistants::boundaries::is_assistant_session(&agent.session_id)
                        .map_err(|_| err("persistenceUnavailable"))?
            }
            Resource::Artifact { artifact_id, version, .. } => {
                crate::artifacts::store::ArtifactStore::open_default()
                    .and_then(|store| store.grantable_blob(artifact_id, *version))
                    .map_err(|_| err("persistenceUnavailable"))?
            }
        };
        if !allowed {
            let mut error = err("featureUnsupported");
            error.details["chipId"] = Value::from(intent.chip_id.clone());
            return Err(error);
        }
    }
    Ok(())
}

pub(super) fn submit(
    events: &super::repository::EventRepository,
    session: &str,
    request: &super::server::ValidatedCutexRequest,
    full_owner: bool,
    send: impl FnOnce(
        &super::server::ValidatedCutexRequest,
    ) -> Result<Value, super::user_input::UserInputExecutionError>,
) -> Result<Value, super::user_input::UserInputExecutionError> {
    let err = |code: &str, retryable| {
        let mut error = super::input_ledger::route_error(code, code.into(), retryable);
        if let Some(message) = request
            .params
            .get("clientUserMessageId")
            .and_then(Value::as_str)
        {
            error.details = json!({"messageId":message});
        }
        if code == "invalidIntent" {
            error.details["reasonCode"] = json!(INVALID_FIELDS);
        }
        error
    };
    let reservation_error = |source: anyhow::Error| {
        let failure = grants::peer::failure(&source);
        let mut error = err(failure.code, failure.retryable);
        error.details["cause"] = Value::from(failure.cause);
        error
    };
    if !full_owner {
        return Err(err("ownerRequired", false));
    }
    let sender = crate::management::listeners::current_client_token().map(|t| t.token_id);
    let (envelope, recipient, message) = parse_intent(session, &request.params)?;
    let mut clean = request.clone();
    clean.params.as_object_mut().unwrap().remove("mentionGrants");
    let mut content = clean.params.clone();
    if let Some(fields) = content.as_object_mut() {
        fields.remove("allowHeld");
        fields.insert("startIfOffline".into(), Value::Bool(true));
    }
    let canonical = json!({"params":content,"mentionGrants":envelope,"recipient":recipient});
    let digest = super::native_requests::canonical_request_sha256(&canonical)
        .map_err(|_| err("invalidIntent", false))?;
    let mut db = crate::config::paths::runtime_dir()
        .and_then(|dir| grants::open(&dir.join("mention-grants")))
        .map_err(|_| err("persistenceUnavailable", true))?;
    // Replays return the original response even if the target was later retired.
    if grants::receipt(&db, session, message)
        .map_err(|_| err("persistenceUnavailable", true))?
        .is_some()
    {
        let stored: String = db
            .query_row(
                "SELECT digest FROM submissions WHERE recipient_session=?1 AND message_id=?2",
                rusqlite::params![session, message],
                |row| row.get(0),
            )
            .map_err(|_| err("persistenceUnavailable", true))?;
        if stored != digest {
            // Private preview receipts included the optional transport flag in the input digest.
            let mut previous = canonical.clone();
            let mut matches = false;
            for flag in [false, true] {
                previous["params"]["allowHeld"] = Value::Bool(flag);
                matches |= super::native_requests::canonical_request_sha256(&previous)
                    .map_err(|_| err("invalidIntent", false))?
                    == stored;
            }
            if !matches {
                return Err(err("actionConflict", false));
            }
        }
        return match grants::delivery::reserve(&mut db, session, message, &stored, &canonical) {
            Ok(grants::delivery::Reservation::Finished(result)) => replay(result, message),
            Ok(_) => super::mention_grant_recovery::recover(&mut db, events, session, message)
                .map_err(|_| err("receiptPending", true))?
                .ok_or_else(|| err("receiptPending", true))
                .and_then(|value| replay(value, message)),
            Err(e) => Err(reservation_error(e)),
        };
    }
    // A durable ingress receipt may already be mirrored. Only the authenticated
    // grant worker for this exact request may consume its own open projection.
    // A failed read must never masquerade as a fresh identity.
    let ledger = super::input_ledger::default_ledger()
        .map_err(|_| err("persistenceUnavailable", true))?;
    let current = ledger.get(session, &[message.to_owned()])
        .map_err(|_| err("persistenceUnavailable", true))?;
    if let Some(record) = current.records.first() {
        use super::input_ledger::InputState;
        let open = matches!((record.state, record.reason.as_deref()),
            (InputState::Received, None)
                | (InputState::Held, Some("ownerIngress"))
                | (InputState::Waiting, Some("ownerRetry")));
        if !open || !super::owner_ingress::grant_dispatch(session, message, &request.request_id) {
            return Err(err("actionConflict", false));
        }
        let parsed = super::user_input::parse_ingress_submit_params(
            &super::owner_ingress::held_params(&clean.params)
        ).map_err(|_| err("invalidIntent", false))?;
        let expected = super::input_ledger_owner::new_input(parsed.strategy, &parsed.input);
        if record.kind != expected.kind || record.sender != expected.sender || record.intent != expected.intent {
            return Err(err("actionConflict", false));
        }
    }
    let directory = crate::asks::directory::Directory::load()
        .map_err(|_| err("persistenceUnavailable", true))?;
    if !directory
        .get(session)
        .is_some_and(|agent| agent.agent_enabled && !agent.archived)
    {
        return Err(err("resourceNotFound", false));
    }
    let chip_error = |chip: &str, code: &str, retryable| {
        let mut error = err(code, retryable);
        error.details["chipId"] = Value::from(chip);
        error
    };
    for item in &envelope.items {
        let intent = &item.intent;
        let host = grants::peer::resource_host(intent);
        if host != recipient.host_id {
            grants::peer::resolve_pair(host)
                .and_then(|peer| grants::peer::require_rights(&peer, intent.right_mask()))
                .map_err(|e| peer_submission_error(&intent.chip_id, host, &e))?;
            continue;
        }
        let body = serde_json::to_vec(&json!({"recipient":recipient,"resource":intent.resource}))
            .map_err(|_| err("invalidIntent", false))?;
        let preview = resolve(&db, &body, chrono::Utc::now().timestamp_millis())
            .map_err(|failure| {
                let mut error = chip_error(&intent.chip_id, failure.code, failure.retryable);
                if let (Some(details), Value::Object(extra)) =
                    (error.details.as_object_mut(), failure.details)
                {
                    details.extend(extra);
                }
                error
            })?;
        let rights =
            serde_json::to_value(&intent.rights).map_err(|_| err("invalidIntent", false))?;
        if !rights.as_array().is_some_and(|rights| {
            rights.iter().all(|r| {
                preview["allowedRights"]
                    .as_array()
                    .is_some_and(|allowed| allowed.contains(r))
            })
        }) {
            return Err(chip_error(&intent.chip_id, "featureUnsupported", false));
        }
    }
    // The private dispatch ID is generated only after both identity and rights
    // validation. Record the checkpoint before ingress can emit its first event.
    clean.request_id = format!("mention-dispatch-{}", uuid::Uuid::new_v4());
    let durable = json!({"canonical":canonical,"dispatchId":clean.request_id,
        "dispatchArmed":false,"dispatchInvoked":false,"daemonIncarnation":super::mention_grant_recovery::daemon_incarnation(),
        "checkpoint":events.checkpoint().map_err(|_|err("persistenceUnavailable",true))?});
    match grants::delivery::reserve(&mut db, session, message, &digest, &durable) {
        Ok(grants::delivery::Reservation::New) => (),
        Ok(grants::delivery::Reservation::Finished(result)) => return replay(result, message),
        Ok(grants::delivery::Reservation::Pending) => return Err(err("receiptPending", true)),
        Err(e) => return Err(reservation_error(e)),
    }
    for item in &envelope.items {
        let host = grants::peer::resource_host(&item.intent);
        if host != recipient.host_id {
            if let Err(error) = grants::peer::reserve_remote(&db, message, item) {
                // No input was dispatched. A remote commitment has no usable
                // recipient-side grant. Preserve the failed reservation.
                let error = peer_submission_error(&item.intent.chip_id, host, &error);
                grants::delivery::fail_item(
                    &mut db,
                    session,
                    message,
                    &error.code,
                    Some(&item.intent.chip_id),
                    Some(&error.details),
                )
                .map_err(|_| err("receiptPending", true))?;
                return Err(error);
            }
        }
    }
    let permit = DispatchPermit {
        sender,
        session: session.to_owned(),
        message: message.to_owned(),
        request: clean.request_id.clone(),
        digest: digest.clone(),
    };
    let sent = {
        let _restore = RestorePermit(DISPATCH.replace(Some(permit)));
        send(&clean)
    };
    let result = match sent {
        Ok(result) => result,
        Err(error) => {
            if !error.outcome_unknown {
                grants::delivery::fail(&mut db, session, message, &error.code)
                    .map_err(|_| err("receiptPending", true))?;
            }
            return Err(error);
        }
    };
    if result["disposition"] == "deduplicated"
        || (matches!(result["disposition"].as_str(), Some("started" | "steered"))
            && result["appServerAccepted"] == false)
    {
        if let Some(outcome) =
            super::mention_grant_recovery::recover(&mut db, events, session, message)
                .map_err(|_| err("receiptPending", true))?
        {
            return replay(outcome, message);
        }
        grants::delivery::fail(&mut db, session, message, "actionConflict")
            .map_err(|_| err("receiptPending", true))?;
        return Err(err("actionConflict", false));
    }
    if !super::server::owner_message_landed(&result) && result["disposition"] != "held" {
        return Err(err("receiptPending", true));
    }
    if super::input_disposal::requested(session, message)
        .map_err(|_| err("receiptPending", true))?
    {
        grants::delivery::fail(&mut db, session, message, "input_disposed")
            .map_err(|_| err("receiptPending", true))?;
        return Err(err("input_disposed", false));
    }
    grants::finalize_submission(
        &mut db,
        &recipient,
        message,
        &digest,
        &envelope,
        result,
        chrono::Utc::now().timestamp_millis(),
    )
    .map_err(|_| err("receiptPending", true))
}

fn peer_submission_error(
    chip: &str,
    host: &str,
    source: &anyhow::Error,
) -> super::user_input::UserInputExecutionError {
    let Failure {
        code,
        retryable,
        details,
        ..
    } = Failure::peer(host, source);
    let mut error = super::input_ledger::route_error(code, code.into(), retryable);
    error.details = details;
    error.details["chipId"] = Value::from(chip);
    error
}

fn failed_receipt(message: &str, outcome: &Value) -> Value {
    let mut receipt = json!({"messageId":message,"state":"failed","grantIds":[]});
    if let Some(code) = outcome.get("mentionGrantFailure") {
        receipt["error"] = json!({"code":code,"messageId":message,"retryable":false});
        if let Some(chip) = outcome.get("chipId") {
            receipt["error"]["chipId"] = chip.clone();
        }
        if let Some(details) = outcome.get("details") {
            receipt["error"]["details"] = details.clone();
        }
    }
    receipt
}

fn replay(
    value: Value,
    message: &str,
) -> Result<Value, super::user_input::UserInputExecutionError> {
    match value.get("mentionGrantFailure").and_then(Value::as_str) {
        Some(code) => {
            let mut error = super::input_ledger::route_error(
                code,
                "Original grant-bearing submission failed".into(),
                false,
            );
            error.details = value
                .get("details")
                .filter(|details| details.is_object())
                .cloned()
                .unwrap_or_else(|| json!({}));
            error.details["messageId"] = Value::from(message);
            if let Some(chip) = value.get("chipId") {
                error.details["chipId"] = chip.clone();
            }
            Err(error)
        }
        None => Ok(value),
    }
}

pub(super) fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let result = crate::config::paths::runtime_dir()
        .and_then(|dir| grants::open(&dir.join("mention-grants")))
        .map_err(|_| Failure::from((503, "persistenceUnavailable")))
        .and_then(|mut db| dispatch(&mut db, request));
    match result {
        Ok(body) => write_json_response(stream, 200, "OK", &body),
        Err(Failure { status, code, retryable, mut details }) => {
            let (code, details) = match code {
                INVALID_FIELDS | TARGET_HOST_MISMATCH | INVALID_ARTIFACT_LOCATOR => {
                    ("invalidIntent", invalid_intent_details(code))
                }
                "invalidIntent" => {
                    details["reasonCode"] = Value::from(INVALID_FIELDS);
                    (code, details)
                }
                _ => (code, details),
            };
            super::server::write_v2_error(
                stream,
                status,
                super::server::http_reason_for(status),
                code,
                code,
                retryable,
                details,
            )
        }
    }
}

/// A durable owner receipt can predate the worker's private reservation.
/// A status lookup must not create a reservation, release rights, or expose
/// the payload. Prefer the grant store as soon as that reservation exists.
fn ingress_receipts(session: Option<&str>, message: &str) -> anyhow::Result<Vec<(String, Value)>> {
    let path = crate::config::paths::runtime_dir()?.join("management-v2")
        .join(super::owner_ingress::DATABASE_FILE);
    if !path.try_exists()? { return Ok(Vec::new()); }
    let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::ZERO)?;
    let mut statement = db.prepare(
        "SELECT session,state,json_extract(outcome,'$.code') FROM owner_ingress WHERE client_user_message_id=?1 AND (?2 IS NULL OR session=?2)
         AND json_type(params,'$.mentionGrants')='object' LIMIT 2")?;
    let rows = statement.query_map(rusqlite::params![message, session], |row| {
        let state = row.get::<_, String>(1)?;
        let result = if state == "failed" {
            let code = row.get::<_, Option<String>>(2)?.unwrap_or_else(|| "dispatchInterrupted".into());
            failed_receipt(message, &json!({"mentionGrantFailure":code}))
        } else {
            json!({"messageId":message,"state":"pending","grantIds":[]})
        };
        Ok((row.get(0)?, result))
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

fn dispatch(db: &mut Connection, request: &SimpleHttpRequest) -> Result<Value, Failure> {
    let (path, query) = request.path.split_once('?').unwrap_or((&request.path, ""));
    let suffix = path.strip_prefix(PATH).ok_or((404, "routeNotFound"))?;
    let segments: Vec<_> = suffix.split('/').skip(1).collect();
    let mut query =
        super::artifact_store::query_params(query).map_err(|_| (400, "invalidIntent"))?;
    let now = chrono::Utc::now().timestamp_millis();
    let invalid = (400, "invalidIntent");
    let unavailable = (503, "persistenceUnavailable");
    match (request.method.as_str(), segments.as_slice()) {
        ("POST", ["batch"]) if query.is_empty() => batch::issue(grants::batch::Repository::new(db), &request.body),
        ("POST", ["batch", "preview"]) if query.is_empty() => batch::preview(&request.body, now),
        ("POST", ["prepare"]) if query.is_empty() => {
            let input = serde_json::from_slice(&request.body)
                .map_err(|_| invalid_request_body(&request.body, "/intent/resource"))?;
            grants::peer::prepare(db, &input, now)
                .map_err(|e| Failure::peer(&input.intent.recipient.host_id, &e))
        }
        ("GET", ["projects", project, "reshare-authority"]) if query.is_empty() => {
            grants::reshare::authority(db, project).map_err(|e| Failure::grant(&e))
        }
        ("PUT", ["projects", project, "reshare-authority"]) if query.is_empty() => {
            let change: grants::reshare::AuthorityChange =
                serde_json::from_slice(&request.body).map_err(|_| invalid)?;
            let id = crate::agent_management::ProjectId::new(*project).map_err(|_| invalid)?;
            let dir = crate::asks::directory::Directory::load().map_err(|_| unavailable)?;
            let active = |s: &str| {
                dir.get(s)
                    .is_some_and(|agent| !agent.archived && agent.agent_enabled)
            };
            if change.deputy_session.as_deref().is_some_and(|s| !active(s))
                || change.managed.iter().any(|b| {
                    let host = crate::peers::pair::host();
                    let manager = b.manager_host_id.as_deref().unwrap_or(&host);
                    let local_manager = manager == host;
                    let local_recipient = b.recipient.host_id == host;
                    (!local_manager && !local_recipient)
                        || (local_manager && !active(&b.manager_session))
                        || (local_recipient && !active(&b.recipient.session_id))
                        || (!local_manager
                            && !crate::peers::names::full_session_id(&b.manager_session))
                        || (!local_recipient
                            && !crate::peers::names::full_session_id(&b.recipient.session_id))
                })
            {
                return Err((404, "resourceNotFound").into());
            }
            crate::director_address::with_role_action(|roster, _| {
                use crate::asks::store::AskError;
                if !crate::memory::project_is_known(roster, &id) {
                    return Err(AskError::new("resourceNotFound", "Unknown project"));
                }
                Ok(grants::reshare::set_authority(db, project, &change)
                    .map_err(|e| Failure::grant(&e)))
            })
            .map_err(Failure::authority)?
        }
        ("POST", ["resolve"]) if query.is_empty() => resolve(db, &request.body, now),
        ("GET", []) => {
            let parent = query.remove("parentId");
            let recipient = query.remove("recipientSessionId");
            let state = query.remove("state");
            let after = query.remove("cursor").unwrap_or_default();
            let limit = query
                .remove("limit")
                .map(|v| v.parse::<usize>())
                .transpose()
                .map_err(|_| invalid)?
                .unwrap_or(50);
            if !query.is_empty()
                || !(1..=100).contains(&limit)
                || after.len() > 128
                || recipient.as_deref().is_some_and(|id| !crate::peers::names::full_session_id(id))
                || state.as_ref().is_some_and(|s| {
                    !matches!(s.as_str(), "pending" | "active" | "expired" | "revoked")
                })
            {
                return Err(invalid.into());
            }
            grants::views::page(db, parent.as_deref(), recipient.as_deref(), state.as_deref(), &after, limit, now)
                .map_err(|e| Failure::grant(&e.into()))
        }
        ("GET", ["submissions", message]) if !message.is_empty() => {
            let session = query.remove("sessionId");
            if !query.is_empty() {
                return Err(invalid.into());
            }
            let ingress = ingress_receipts(session.as_deref(), message).map_err(|_| unavailable)?;
            let session = match session {
                Some(session) => session,
                None => {
                    let mut statement = db
                        .prepare("SELECT recipient_session FROM submissions WHERE message_id=?1 LIMIT 2")
                        .map_err(|_| unavailable)?;
                    let mut sessions = statement.query_map([message], |r| r.get::<_, String>(0))
                        .map_err(|_| unavailable)?
                        .collect::<rusqlite::Result<std::collections::BTreeSet<_>>>()
                        .map_err(|_| unavailable)?;
                    sessions.extend(ingress.iter().map(|(s, _)| s.clone()));
                    match sessions.len() {
                        0 => return Err((404, "submissionNotFound").into()),
                        1 => sessions.pop_first().unwrap(),
                        _ => return Err((409, "sessionRequired").into()),
                    }
                }
            };
            let Some(receipt) = grants::receipt(db, &session, message).map_err(|_| unavailable)? else {
                return ingress.into_iter().find(|(s, _)| *s == session)
                    .map(|(_, pending)| pending).ok_or((404, "submissionNotFound").into());
            };
            if receipt.state == "pending" {
                let events =
                    super::repository::management_v2_repository().map_err(|_| unavailable)?;
                if let Some(result) =
                    super::mention_grant_recovery::recover(db, events, &session, message)
                        .map_err(|_| (503, "receiptPending"))?
                {
                    if result.get("mentionGrantFailure").is_some() {
                        return Ok(failed_receipt(message, &result));
                    }
                    return Ok(result["mentionGrantReceipt"].clone());
                }
            }
            if receipt.state == "failed" {
                let outcome: Option<String> = db.query_row("SELECT outcome_json FROM submission_delivery WHERE recipient_session=?1 AND message_id=?2",
                    rusqlite::params![session,message], |row|row.get(0)).map_err(|_| unavailable)?;
                let value = outcome
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()
                    .map_err(|_| unavailable)?
                    .unwrap_or(Value::Null);
                return Ok(failed_receipt(message, &value));
            }
            Ok(json!({"messageId":message,"state":receipt.state,"grantIds":receipt.grant_ids}))
        }
        ("GET", [id]) if !id.is_empty() && query.is_empty() => grants::views::detail(db, id, now)
            .map_err(|_| unavailable)?
            .ok_or((404, "grantNotFound").into()),
        ("POST", [id, "revoke"]) if !id.is_empty() && query.is_empty() => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields, rename_all = "camelCase")]
            struct Revoke {
                action_id: String,
                expected_revision: i64,
            }
            let body: Revoke = serde_json::from_slice(&request.body).map_err(|_| invalid)?;
            if body.action_id.is_empty() || body.action_id.len() > 128 || body.expected_revision < 1
            {
                return Err(invalid.into());
            }
            grants::revoke(db, id, &body.action_id, body.expected_revision, now)
                .map_err(|e| Failure::grant(&e))
        }
        _ => Err((404, "routeNotFound").into()),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ResolveRequest {
    recipient: grants::wire::Agent,
    resource: grants::wire::Resource,
    #[serde(default)]
    action_id: Option<String>,
}

fn resolve(db: &Connection, body: &[u8], now: i64) -> Result<Value, Failure> {
    let request: ResolveRequest = serde_json::from_slice(body)
        .map_err(|_| invalid_request_body(body, "/resource"))?;
    let local = crate::peers::pair::host();
    let result = resolve_preview(db, &request, &local, now)?;
    if let Some(diagnostic) = preview_diagnostic(&request, &local, &result) {
        eprintln!("cutex-mention-grant-preview {diagnostic}");
    }
    Ok(result)
}

fn preview_diagnostic(request: &ResolveRequest, local: &str, preview: &Value) -> Option<Value> {
    let code = match preview["state"].as_str()? {
        "denied" => "peerPolicyDenied",
        "unsupported" => "previewUnsupported",
        "offline" => "previewOffline",
        _ => return None,
    };
    let resource_host = match &request.resource {
        grants::wire::Resource::Agent { agent } => &agent.host_id,
        grants::wire::Resource::Artifact { host_id, .. } => host_id,
    };
    let peer = [&request.recipient.host_id, resource_host]
        .into_iter()
        .find(|id| id.as_str() != local)
        .filter(|id| id.strip_prefix("ci-").is_some_and(|suffix|
            suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
        ));
    let action = request.action_id.as_deref().filter(|id| {
        !id.is_empty() && id.len() <= 128
            && id.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"-_:.".contains(&byte))
    });
    Some(json!({"phase":"resolve","code":code,"peerHost":peer,"actionId":action}))
}

fn resolve_preview(
    db: &Connection,
    request: &ResolveRequest,
    local: &str,
    now: i64,
) -> Result<Value, Failure> {
    use crate::artifacts::{store::ArtifactStore, Scope, Which};
    use grants::wire::Resource;
    let (resource_host, kind, id, version, readonly) = match &request.resource {
        Resource::Agent { agent } => (&agent.host_id, "agent", &agent.session_id, 0, "see"),
        Resource::Artifact {
            host_id,
            artifact_id,
            version,
        } => {
            if *version < 1 || !crate::artifacts::is_artifact_id(artifact_id) {
                return Err((400, INVALID_ARTIFACT_LOCATOR).into());
            }
            (host_id, "artifact", artifact_id, *version, "read")
        }
    };
    let supported = |peer: &crate::peers::store::Peer, contact: bool| {
        let mut rights = Vec::new();
        let primary = if kind == "artifact" { 8 } else { 1 };
        if grants::peer::require_rights(peer, primary).is_ok() {
            rights.push(readonly);
            if kind == "agent" && contact {
                for (bit, right) in [(2, "message"), (4, "delegate")] {
                    if grants::peer::require_rights(peer, bit).is_ok() {
                        rights.push(right);
                    }
                }
            }
        }
        rights
    };
    if request.recipient.host_id != local && resource_host != local {
        return Err((400, TARGET_HOST_MISMATCH).into());
    }
    let directory =
        crate::asks::directory::Directory::load().map_err(|_| (503, "persistenceUnavailable"))?;
    let session = &request.recipient.session_id;
    let active = |id: &str| directory.get(id).filter(|a| !a.archived && a.agent_enabled);
    if request.recipient.host_id != local {
        // Resource-host preview is authenticated by this host's owner. No
        // resource metadata travels through the peer channel.
        let peer = grants::peer::resolve_pair(&request.recipient.host_id)
            .map_err(|e| Failure::peer(&request.recipient.host_id, &e))?;
        let (label, binary, rights) = match &request.resource {
            Resource::Agent { agent } => {
                let target = active(&agent.session_id).ok_or((404, "resourceNotFound"))?;
                if !crate::peers::policy::visible(&peer, target) {
                    return Err((403, "peerPolicyDenied").into());
                }
                let mut rights = supported(&peer, crate::peers::policy::can_deliver(&peer, target));
                if crate::personal_assistants::boundaries::is_assistant_session(&agent.session_id)
                    .map_err(|_|(503,"persistenceUnavailable"))? {
                    rights.retain(|right| *right != "delegate");
                }
                (
                    target.label(),
                    false,
                    rights,
                )
            }
            Resource::Artifact {
                artifact_id,
                version,
                ..
            } => {
                let (a, v) = ArtifactStore::open_default()
                    .and_then(|s| s.version(artifact_id, Which::Version(*version as u64)))
                    .map_err(|_| (503, "persistenceUnavailable"))?
                    .ok_or((404, "resourceNotFound"))?;
                (
                    a.name,
                    !crate::artifacts::paths::is_text_media(&v.media_type),
                    if v.storage == "blob" && v.sha256.is_some() && a.archived_at.is_none() {
                        supported(&peer, false)
                    } else {
                        Vec::new()
                    },
                )
            }
        };
        return Ok(
            json!({"recipient":request.recipient,"resource":request.resource,"label":label,
            "state":if rights.is_empty(){"unsupported"}else{"ready"},"allowedRights":rights,
            "existingRights":[],"requiresOwnerConnection":false,"metadataOnly":binary}),
        );
    }
    let recipient = active(session).ok_or((404, "resourceNotFound"))?;
    if resource_host != local {
        let pair = grants::peer::resolve_pair(resource_host);
        let state = match pair.as_ref().err().map(|e| Failure::peer(resource_host, e)) {
            None => "ready",
            Some(failure) => match failure.code {
                "featureUnsupported" => "unsupported",
                "peerPolicyDenied" => "denied",
                "peerUnavailable" => "offline",
                _ => return Err(failure),
            },
        };
        let rights = pair
            .as_ref()
            .ok()
            .map(|p| supported(p, true))
            .unwrap_or_default();
        let state = if state == "ready" && rights.is_empty() {
            "unsupported"
        } else {
            state
        };
        let existing = if let Ok(peer) = pair {
            let mut query=db.prepare("SELECT g.rights FROM effective_grants g JOIN peer_grants p ON p.grant_id=g.id WHERE g.recipient_host=?1
                AND g.recipient_session=?2 AND g.resource_host=?3 AND g.resource_kind=?4
                AND g.resource_id=?5 AND g.version=?6 AND g.revoked_ms IS NULL AND (g.expires_ms IS NULL OR g.expires_ms>?7)
                AND p.side='recipient' AND p.peer_id=?8 AND p.peer_created_at=?9 AND p.peer_revision=?10").map_err(|_|(503,"persistenceUnavailable"))?;
            let rows = query
                .query_map(
                    rusqlite::params![
                        local,
                        session,
                        resource_host,
                        kind,
                        id,
                        version,
                        now,
                        peer.peer_id,
                        peer.created_at,
                        i64::try_from(peer.grant_revision())
                            .map_err(|_| (403, "peerPolicyDenied"))?
                    ],
                    |r| r.get::<_, i64>(0),
                )
                .map_err(|_| (503, "persistenceUnavailable"))?;
            let mask = rows
                .fold(Ok(0i64), |acc: rusqlite::Result<i64>, row| Ok(acc? | row?))
                .map_err(|_| (503, "persistenceUnavailable"))?;
            [(1, "see"), (2, "message"), (4, "delegate"), (8, "read")]
                .into_iter()
                .filter_map(|(bit, name)| (mask & bit != 0).then_some(name))
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        return Ok(
            json!({"recipient":request.recipient,"resource":request.resource,"label":id,
            "state":state,"allowedRights":rights,
            "existingRights":existing,"requiresOwnerConnection":true,"metadataOnly":null}),
        );
    }
    let has = |kind, id, version, right| {
        grants::eligible(
            db,
            (local, session),
            (local, kind, id, version),
            right,
            now,
        )
        .map_err(|_| (503, "persistenceUnavailable"))
    };
    let (label, existing, allowed, binary) = match &request.resource {
        Resource::Agent { agent } => {
            if agent.session_id == *session {
                return Err((400, INVALID_FIELDS).into());
            }
            let id = &agent.session_id;
            let target = active(id).ok_or((404, "resourceNotFound"))?;
            let mut existing = Vec::new();
            if directory.boundary.may_see(session, id) || has("agent", id, 0, 1)? {
                existing.push("see");
            }
            if directory.boundary.may_message(session, id) || has("agent", id, 0, 2)? {
                existing.push("message");
            }
            let assistant = crate::personal_assistants::boundaries::is_assistant_session(id)
                .map_err(|_|(503,"persistenceUnavailable"))?;
            if !assistant && (directory.may_interact(session, id) || has("agent", id, 0, 4)?) {
                existing.push("delegate");
            }
            (
                target.label(),
                existing,
                if assistant { vec!["see", "message"] } else { vec!["see", "message", "delegate"] },
                false,
            )
        }
        Resource::Artifact {
            host_id: _,
            artifact_id,
            version,
        } => {
            if *version < 1 || !crate::artifacts::is_artifact_id(artifact_id) {
                return Err((400, INVALID_ARTIFACT_LOCATOR).into());
            }
            let (artifact, v) = ArtifactStore::open_default()
                .and_then(|s| s.version(artifact_id, Which::Version(*version as u64)))
                .map_err(|_| (503, "persistenceUnavailable"))?
                .ok_or((404, "resourceNotFound"))?;
            let mut projects = crate::personal_assistants::resource_access::projects(session);
            projects.extend(recipient.project.iter().cloned());
            let ordinary = artifact.scope == Scope::session(session)
                || projects
                    .into_iter()
                    .any(|p| artifact.scope == Scope::project(p));
            let existing = if ordinary || has("artifact", artifact_id, *version, 8)? {
                vec!["read"]
            } else {
                vec![]
            };
            let allowed = if v.storage == "blob" && artifact.archived_at.is_none() {
                vec!["read"]
            } else {
                vec![]
            };
            (
                artifact.name,
                existing,
                allowed,
                !crate::artifacts::paths::is_text_media(&v.media_type),
            )
        }
    };
    Ok(
        json!({"recipient":request.recipient,"resource":request.resource,"label":label,
        "state":if allowed.is_empty(){"unsupported"}else{"ready"},"allowedRights":allowed,"existingRights":existing,
        "requiresOwnerConnection":false,"metadataOnly":binary}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unreachable_peer_is_reported_and_kept_in_the_receipt() -> anyhow::Result<()> {
        use grants::delivery::{self, Reservation};

        let source = anyhow::Error::new(crate::peers::Error::new("peer_unreachable", 503))
            .context("could not check the remote commitment");
        let failure = Failure::peer("remote-sample", &source);
        assert_eq!(failure.status, 503);
        assert_eq!(failure.code, "peerUnavailable");
        assert_eq!(failure.details, json!({"peerHostId":"remote-sample","cause":"peer_unreachable"}));
        let error = peer_submission_error("chip", "remote-sample", &source);
        assert_eq!(error.code, "peerUnavailable");
        assert!(error.retryable);
        assert_eq!(error.details["chipId"], "chip");

        let mut db = Connection::open_in_memory()?;
        grants::migrate(&mut db)?;
        let payload = json!({});
        assert!(matches!(
            delivery::reserve(&mut db, "recipient", "message", "digest", &payload)?,
            Reservation::New
        ));
        delivery::fail_item(
            &mut db, "recipient", "message", &error.code, Some("chip"), Some(&error.details),
        )?;
        let Reservation::Finished(outcome) =
            delivery::reserve(&mut db, "recipient", "message", "digest", &payload)?
        else {
            panic!("missing failed submission outcome");
        };
        let receipt = failed_receipt("message", &outcome);
        assert_eq!(receipt["error"]["details"], error.details);
        let replayed = replay(outcome, "message").unwrap_err();
        assert_eq!(replayed.code, error.code);
        assert_eq!(replayed.details["messageId"], "message");
        assert_eq!(replayed.details["chipId"], "chip");
        assert_eq!(replayed.details["peerHostId"], "remote-sample");
        assert_eq!(replayed.details["cause"], "peer_unreachable");
        Ok(())
    }

    #[test]
    fn persistence_failures_stay_distinct_from_unknown_peer_errors() -> anyhow::Result<()> {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = crate::peers::store::Store::open()?;
        let sqlite = Connection::open(store.dir.join("missing-parent").join("grants.sqlite3"))
            .unwrap_err();
        let failure = Failure::peer("remote-sample", &anyhow::Error::new(sqlite).context("opening grants"));
        assert_eq!((failure.status, failure.code), (503, "persistenceUnavailable"));
        assert_eq!(failure.details, json!({"peerHostId":"remote-sample","cause":"sqlite:14"}));
        assert!(failure.retryable);

        let db = Connection::open_in_memory()?;
        db.execute_batch("CREATE TABLE grants (id INTEGER UNIQUE); INSERT INTO grants VALUES (1)")?;
        let sqlite = db
            .execute("INSERT INTO grants VALUES (1)", [])
            .unwrap_err();
        let failure = Failure::peer(
            "remote-sample",
            &anyhow::Error::new(sqlite).context("reserving grant"),
        );
        assert_eq!((failure.status, failure.code), (500, "internal"));
        assert_eq!(failure.details, json!({"peerHostId":"remote-sample","cause":"sqlite:2067"}));
        assert!(!failure.retryable);

        for (cause, upstream_status, status, code, retryable) in [
            ("persistence_unavailable", 503, 503, "persistenceUnavailable", true),
            ("receiptPending", 503, 503, "receiptPending", true),
            ("peer_rate_limited", 429, 503, "peerUnavailable", true),
            ("peer_unavailable", 503, 503, "peerUnavailable", true),
            ("peer_not_found", 404, 503, "peerUnavailable", false),
            ("remote_credential_refused", 401, 403, "peerPolicyDenied", false),
            ("identity_changed", 409, 403, "peerPolicyDenied", false),
            ("peer_protocol_error", 502, 409, "featureUnsupported", false),
            ("peer_unsupported", 502, 409, "featureUnsupported", false),
            ("invalid_request", 400, 400, "invalidIntent", false),
            ("unrecognized_error", 503, 500, "internal", false),
        ] {
            let typed = crate::peers::Error::new(cause, upstream_status);
            let failure = Failure::peer("remote-sample", &typed.into());
            assert_eq!((failure.status, failure.code), (status, code));
            assert_eq!(failure.retryable, retryable);
            assert_eq!(failure.details, json!({"peerHostId":"remote-sample","cause":cause}));
        }
        let failure = Failure::grant(&anyhow::anyhow!("unexpected local failure"));
        assert_eq!((failure.status, failure.code), (500, "internal"));
        assert_eq!(failure.details, json!({"cause":"internal"}));
        Ok(())
    }

    #[test]
    fn mention_grant_reports_remote_http_failure_separately_from_connect_failure() {
        let mut typed = crate::peers::Error::new("peer_unreachable", 500);
        typed.details["remoteStatus"] = json!(500);
        let error = peer_submission_error("chip", "remote-sample", &typed.into());
        assert_eq!(error.code, "peerUnavailable");
        assert!(error.retryable);
        assert_eq!(
            error.details,
            json!({"peerHostId":"remote-sample","chipId":"chip","cause":"peer_server_error","remoteStatus":500})
        );
    }

    #[test]
    fn local_peer_store_errors_have_their_own_code() -> anyhow::Result<()> {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let dir = crate::peers::store::Store::open()?.dir;
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("peers.json");
        std::fs::write(&path, b"corrupt")?;
        let source = grants::peer::resolve_pair("remote-sample").unwrap_err();
        let failure = Failure::peer("remote-sample", &source);
        assert_eq!((failure.status, failure.code), (503, "peerStoreUnavailable"));
        assert_eq!(failure.details["cause"], "peer_store_corrupt");

        std::fs::remove_file(&path)?;
        std::fs::create_dir(&path)?;
        let source = grants::peer::resolve_pair("remote-sample").unwrap_err();
        let failure = Failure::peer("remote-sample", &source);
        assert_eq!((failure.status, failure.code), (503, "peerStoreUnavailable"));
        assert_eq!(failure.details["cause"], "persistence_unavailable");
        Ok(())
    }

    #[test]
    fn authority_directory_failure_stays_retryable() {
        use crate::asks::store::AskError;

        let failure = Failure::authority(AskError::new("director_state_unavailable", "roster"));
        assert_eq!((failure.status, failure.code), (503, "director_state_unavailable"));
        assert!(failure.retryable);
    }

    fn request(method: &str, path: &str, body: Value) -> SimpleHttpRequest {
        SimpleHttpRequest {
            method: method.into(),
            path: format!("{PATH}{path}"),
            headers: Default::default(),
            body: serde_json::to_vec(&body).unwrap(),
        }
    }

    #[test]
    fn owner_ingress_media_rechecks_device_before_arming_or_invoking() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let permit = DispatchPermit { sender: Some("revoked".into()), session: "s".into(),
            message: "m".into(), request: "private-dispatch".into(), digest: String::new() };
        let _scope = RestorePermit(DISPATCH.replace(Some(permit)));
        assert_eq!(release_for_dispatch("s", "m", "private-dispatch").unwrap_err().code, "ownerRequired");
        assert_eq!(before_invocation("s", "m", "private-dispatch").unwrap_err().code, "ownerRequired");
        assert!(before_invocation("s", "m", "unrelated").is_ok());
        assert!(!crate::config::paths::runtime_dir().unwrap().join("mention-grants").exists());
    }

    #[test]
    fn owner_ingress_media_status_does_not_authorize_or_confuse_sessions() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let mut db = Connection::open_in_memory().unwrap();
        grants::migrate(&mut db).unwrap();
        let root = crate::config::paths::runtime_dir().unwrap().join("management-v2");
        std::fs::create_dir_all(&root).unwrap();
        let ingress = Connection::open(root.join(super::super::owner_ingress::DATABASE_FILE)).unwrap();
        ingress.execute_batch(r#"CREATE TABLE owner_ingress(session,client_user_message_id,params,state,outcome);
            INSERT INTO owner_ingress VALUES('s','m','{"mentionGrants":{"version":1}}','received',NULL);
            INSERT INTO owner_ingress VALUES('t','m','{"input":[]}','received',NULL);"#).unwrap();
        let get = |db: &mut Connection, query: &str| {
            dispatch(db, &request("GET", &format!("/submissions/m{query}"), Value::Null))
        };
        assert_eq!(get(&mut db, "").unwrap(), json!({"messageId":"m","state":"pending","grantIds":[]}));
        assert_eq!(get(&mut db, "?sessionId=t").unwrap_err().status, 404);
        ingress.execute_batch(r#"UPDATE owner_ingress SET params='{"mentionGrants":{}}',
            state='failed',outcome='{"code":"ownerRequired"}' WHERE session='t';"#).unwrap();
        assert_eq!(get(&mut db, "").unwrap_err().status, 409);
        let failure = get(&mut db, "?sessionId=t").unwrap();
        assert_eq!(failure["error"]["code"], "ownerRequired");
        assert_eq!(failure["grantIds"], json!([]));
        assert!(grants::receipt(&db,"s","m").unwrap().is_none());
        assert!(grants::receipt(&db,"t","m").unwrap().is_none());
    }

    #[test]
    fn invalid_intent_keeps_http_code_and_adds_a_reason() {
        use std::io::Read;
        use std::net::{Ipv4Addr, TcpListener};

        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let local = crate::peers::pair::host();
        let agent = |host: &str| json!({"hostId":host,"sessionId":"example"});
        for (path, body, reason) in [
            ("/prepare", json!({"clientMessageId":"old","granteeHostId":"old"}), INVALID_FIELDS),
            ("/resolve", json!({"recipient":agent("remote-a"),
                "resource":{"kind":"agent","agent":agent("remote-b")}}), TARGET_HOST_MISMATCH),
            ("/resolve", json!({"recipient":agent(&local),
                "resource":{"kind":"artifact","hostId":local,"artifactId":"bad","version":0}}),
                INVALID_ARTIFACT_LOCATOR),
            ("/resolve", json!({"recipient":agent(&local),"actionId":"preview-1",
                "resource":{"kind":"artifact","hostId":local,"artifactId":"bad","version":"latest"}}),
                INVALID_ARTIFACT_LOCATOR),
        ] {
            let req = request("POST", path, body);
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            let addr = listener.local_addr().unwrap();
            let server = std::thread::spawn(move || {
                let (mut socket, _) = listener.accept().unwrap();
                handle(&mut socket, &req).unwrap();
            });
            let mut client = TcpStream::connect(addr).unwrap();
            client.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
            let mut response = String::new();
            client.read_to_string(&mut response).unwrap();
            server.join().unwrap();
            assert!(response.starts_with("HTTP/1.1 400"), "{response}");
            let (_, body) = response.split_once("\r\n\r\n").unwrap();
            let response: Value = serde_json::from_str(body).unwrap();
            assert_eq!(response["error"]["code"], "invalidIntent");
            assert_eq!(response["error"]["details"]["reasonCode"], reason);
        }
    }

    #[test]
    fn preview_diagnostic_correlates_only_permitted_metadata() {
        let peer = "ci-0123456789abcdef0123456789abcdef";
        let body = json!({"recipient":{"hostId":"local","sessionId":"private-recipient"},
            "resource":{"kind":"artifact","hostId":peer,"artifactId":"private-artifact","version":1},
            "actionId":"preview-1"});
        let request: ResolveRequest = serde_json::from_value(body.clone()).unwrap();
        for (state, code) in [
            ("denied", "peerPolicyDenied"),
            ("unsupported", "previewUnsupported"),
            ("offline", "previewOffline"),
        ] {
            let preview = json!({"state":state,"label":"private label","content":"private content"});
            assert_eq!(preview_diagnostic(&request, "local", &preview),
                Some(json!({"phase":"resolve","code":code,"peerHost":peer,"actionId":"preview-1"})));
        }
        assert!(preview_diagnostic(&request, "local", &json!({"state":"ready"})).is_none());

        let mut old_body = body;
        old_body.as_object_mut().unwrap().remove("actionId");
        let legacy: ResolveRequest = serde_json::from_value(old_body.clone()).unwrap();
        assert_eq!(preview_diagnostic(&legacy, "local", &json!({"state":"offline"})).unwrap()["actionId"],
            Value::Null);
        old_body["actionId"] = json!("private content\n");
        old_body["resource"]["hostId"] = json!("private host content");
        let untrusted: ResolveRequest = serde_json::from_value(old_body).unwrap();
        assert_eq!(preview_diagnostic(&untrusted, "local", &json!({"state":"offline"})),
            Some(json!({"phase":"resolve","code":"previewOffline","peerHost":null,"actionId":null})));
    }

    #[test]
    fn mention_grants_inflight_input_keeps_its_original_submission_kind() {
        let session = uuid::Uuid::new_v4().to_string();
        let first = claim_input(&session, "m", true).unwrap();
        let replay = claim_input(&session, "m", true).unwrap();
        assert!(matches!(claim_input(&session,"m",false),Err(e) if e.code=="actionConflict"));
        drop(first);
        assert!(matches!(claim_input(&session,"m",false),Err(e) if e.code=="actionConflict"));
        drop(replay);
        let ordinary = claim_input(&session, "m", false).unwrap();
        assert!(matches!(claim_input(&session,"m",true),Err(e) if e.code=="actionConflict"));
        drop(ordinary);
        assert!(claim_input(&session, "m", true).is_ok());
    }
    #[test]
    fn owner_pages_receipts_and_revoke_share_one_record() {
        let mut db = Connection::open_in_memory().unwrap();
        grants::migrate(&mut db).unwrap();
        let session = grants::wire::Agent {
            host_id: "host".into(),
            session_id: "a".into(),
        };
        let envelope=serde_json::from_value(json!({"version":1,"items":[{"intent":{"chipId":"one",
            "recipient":session,"resource":{"kind":"agent","agent":{"hostId":"host","sessionId":"b"}},
            "rights":["see"],"duration":"untilRevoked"}}]})).unwrap();
        grants::stage(&mut db, "a", "msg", "digest").unwrap();
        let receipt =
            grants::accept_local(&mut db, &session, "msg", "digest", &envelope, 1).unwrap();
        let grant = &receipt.grant_ids[0];
        let listed = dispatch(&mut db, &request("GET", "?state=active", Value::Null)).unwrap();
        assert_eq!(listed["items"][0]["grantId"], *grant);
        assert_eq!(listed["items"][0]["recipient"]["sessionId"], "a");
        assert_eq!(
            dispatch(&mut db, &request("GET", "/submissions/msg", Value::Null)).unwrap()["state"],
            "accepted"
        );
        let revoke = request(
            "POST",
            &format!("/{grant}/revoke"),
            json!({"actionId":"remove","expectedRevision":1}),
        );
        let result = dispatch(&mut db, &revoke).unwrap();
        assert_eq!(result["grant"]["state"], "revoked");
        assert_eq!(dispatch(&mut db, &revoke).unwrap(), result);
        assert_eq!(
            dispatch(&mut db, &request("GET", "?state=active", Value::Null)).unwrap()["items"],
            json!([])
        );
        assert_eq!(
            dispatch(&mut db, &request("GET", "?limit=0", Value::Null)),
            Err((400, "invalidIntent").into())
        );
    }
}
