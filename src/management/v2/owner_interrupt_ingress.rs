//! Revalidate an owner interrupt at dispatch, on its original session lane.
//! Never convert an interrupt selection into a plain draft or an offline start.
use super::input_interrupt_send::{self as interrupt, InterruptSendMany};
use super::user_input::UserInputExecutionError as Error;
use crate::management::{client_tokens::VerifiedClientToken, listeners, users};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const SUBMIT: &str = "cutex/userInput/submit";

/// This is an identifier for an uncached authorization lookup, never a credential.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Sender {
    token_id: Option<String>,
    full: bool,
    interrupt: bool,
}

fn revoked() -> Error {
    interrupt::error(
        "owner_authorization_revoked",
        "the original device is no longer allowed to send this input",
        json!({}),
    )
}

thread_local! {
    static SENDER: std::cell::RefCell<Option<(String, Sender)>> = const { std::cell::RefCell::new(None) };
}

/// Restores both the outer receipt and the caller's request context, even
/// when a synchronous drain unwinds. This guard must stay on its own thread.
pub(super) struct SenderGuard {
    previous: Option<(String, Sender)>,
    token: Option<VerifiedClientToken>,
    _thread_bound: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl Drop for SenderGuard {
    fn drop(&mut self) {
        listeners::set_current_client_token(self.token.take());
        SENDER.with(|slot| slot.replace(self.previous.take()));
    }
}

pub(super) fn sender(session: &str) -> Option<Sender> {
    SENDER.with(|slot| {
        slot.borrow()
            .as_ref()
            .filter(|(target, _)| target == session)
            .map(|(_, device)| device.clone())
    })
}

impl Sender {
    fn verified(&self) -> Result<Option<VerifiedClientToken>, Error> {
        self.token_id
            .as_deref()
            .map(|id| {
                VerifiedClientToken::owner_dispatch_context(id, self.full)
                    .map_err(super::owner_ingress_media::auth_unavailable)?.ok_or_else(revoked)
            })
            .transpose()
    }
    pub(super) fn may_park(&self) -> Result<(), Error> {
        self.verified()?;
        if self.interrupt {
            return Err(interrupt::error(
                "owner_stopped",
                "a Stop superseded this interrupt",
                json!({}),
            ));
        }
        Ok(())
    }
}

fn install(session: &str, device: Sender, token: Option<VerifiedClientToken>) -> SenderGuard {
    let guard = SenderGuard {
        previous: SENDER.with(|slot| slot.replace(Some((session.into(), device)))),
        token: listeners::current_client_token(),
        _thread_bound: std::marker::PhantomData,
    };
    listeners::set_current_client_token(token);
    guard
}

/// Call only for the authenticated owner's durable receipt, never a token ID
/// supplied in request parameters. Device-less root and bridge use no token.
pub(super) fn enter_sender(
    session: &str,
    method: &str,
    params: &Value,
    client_token_id: Option<&str>,
) -> Result<SenderGuard, Error> {
    if !users::owner_input_is_authenticated() || !matches!(method, SUBMIT | interrupt::METHOD) {
        return Err(revoked());
    }
    let mut source = Sender {
        token_id: client_token_id.map(str::to_owned),
        interrupt: method == interrupt::METHOD || params.get("interruptSend").is_some(),
        full: method == interrupt::METHOD || super::owner_ingress_media::requires_full(params),
    };
    // A Full device can use images outside the Chat upload marker. Do
    // not later let a downgrade send them through a held worker.
    let token = source.verified()?;
    if token.as_ref().is_some_and(|device| device.scope.is_full())
        && params["input"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(|item| item["type"] == "localImage"))
    {
        source.full = true;
    }
    Ok(install(session, source, token))
}

/// Restore a held receipt's device even if the batch changes its carrier ID.
pub fn with_sender<T>(
    session: &str,
    device: Option<Sender>,
    run: impl FnOnce() -> Result<T, Error>,
) -> Result<T, Error> {
    let _guard = if let Some(sender) = device {
        let token = sender.verified()?;
        Some(install(session, sender, token))
    } else {
        None
    };
    run()
}

pub fn check_sender(session: &str) -> Result<(), Error> {
    let source = SENDER.with(|slot| slot.borrow().clone());
    if let Some((target, device)) = source {
        if target != session {
            return Err(revoked());
        }
        device.verified()?;
    }
    Ok(())
}

pub(super) fn check_direct_device() -> Result<(), Error> {
    if let Some(device) = listeners::current_client_token() {
        if !device.scope.is_full() || !device.principal.is_owner() {
            return Err(revoked());
        }
        VerifiedClientToken::owner_dispatch_context(&device.token_id, true)
            .map_err(super::owner_ingress_media::auth_unavailable)?.ok_or_else(revoked)?;
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct Selection {
    ids: Vec<String>,
    turn: String,
    generation: u64,
}

fn selection(session: &str, method: &str, params: &Value) -> Result<Selection, Error> {
    let invalid = |reason: &str| interrupt::error("invalid_request", reason, json!({}));
    let batch = match method {
        interrupt::METHOD if params.get("inputIds").is_none() => {
            let one = interrupt::parse(session, params)?;
            return Ok(Selection {
                ids: vec![one.input_id],
                turn: one.expected_turn_id,
                generation: one.expected_runtime_generation,
            });
        }
        interrupt::METHOD => InterruptSendMany::parse(params, false)?,
        SUBMIT => {
            for key in [super::owner_ingress::FLAG, "allowHeld", "startIfOffline"] {
                if params.get(key).is_some_and(|flag| !flag.is_boolean()) {
                    return Err(invalid("submit transport flags must be boolean"));
                }
            }
            // The media preflight and mention_grants::submit validate the
            // grant envelope. It is transport metadata, never native input.
            let mut plain = super::owner_ingress::held_params(params);
            if let Some(object) = plain.as_object_mut() {
                object.remove("mentionGrants");
            }
            let draft = super::user_input::parse_ingress_submit_params(&plain)
                .map_err(|message| invalid(&message))?;
            let mut batch = draft
                .interrupt_send
                .ok_or_else(|| invalid("missing interruptSend selection"))?;
            batch.input_ids.push(draft.client_user_message_id);
            batch
        }
        _ => return Err(invalid("unsupported interrupt method")),
    };
    Ok(Selection {
        ids: batch.input_ids,
        turn: batch.expected_turn_id,
        generation: batch.expected_runtime_generation,
    })
}

pub(super) fn validate(session: &str, method: &str, params: &Value) -> Result<(), Error> {
    selection(session, method, params).map(drop)
}

use super::server::persistence_user_input_error as storage;

fn stopped_since(received_at: chrono::DateTime<chrono::Utc>, cutoff: Option<&str>) -> bool {
    cutoff.is_some_and(|time| crate::asks::parse_time(time).is_none_or(|stop| stop >= received_at))
}

fn check_stop(id: &str, received: chrono::DateTime<chrono::Utc>) -> Result<(), Error> {
    let queue = super::user_input::user_input_repository().map_err(storage)?;
    let pause = queue.pause_state(id).map_err(storage)?;
    let asks = crate::asks::store::AskStore::open_default()
        .and_then(|store| store.overview_session(id))
        .map_err(storage)?;
    if stopped_since(
        received,
        pause
            .as_ref()
            .filter(|p| p.reason == super::queue_pause::REASON_INTERRUPTED)
            .map(|p| p.paused_at.as_str()),
    ) || stopped_since(
        received,
        asks.pauses
            .get(id)
            .filter(|p| p.stop_hold)
            .map(|p| p.since.as_str()),
    ) {
        return Err(interrupt::error(
            "owner_stopped",
            "a Stop superseded this interrupt",
            json!({}),
        ));
    }
    Ok(())
}

fn same_target(
    id: &str,
    thread: &str,
    session: &Value,
    selection: &Selection,
    runtime: Option<&crate::app_server::manager::AppServerManagedRuntimeStatus>,
) -> bool {
    !thread.is_empty()
        && !selection.turn.trim().is_empty()
        && selection.generation > 0
        && session["cutexSessionId"] == id
        && session["native"]["threadId"] == thread
        && session["runtime"]["appServerConnected"] == true
        && session["runtime"]["runtimeGeneration"] == selection.generation
        && runtime.is_some_and(|live| {
            live.connected
                && live.cutex_session_id == id
                && live.thread_id == thread
                && live.runtime_generation == selection.generation
                && live.active_turn_id.as_deref() == Some(&selection.turn)
        })
}

/// A completed standalone batch can be queried under another request ID
/// after its interrupted turn has ended. Require a single ledger snapshot
/// proving the same ordered selection, revisions, turn, generation and
/// attempt on every owner record. This path never enters a runtime handler.
pub(super) fn completed_batch(
    request: &InterruptSendMany,
    latest: &super::input_ledger::GetResult,
) -> Option<Value> {
    use super::input_ledger::{InputKind, InputState};
    let ids = &request.input_ids;
    if ids.is_empty() || latest.records.len() != ids.len() || !latest.missing.is_empty() {
        return None;
    }
    let identity = json!({"request":request, "draftInputId":null});
    let mut read = Vec::new();
    let mut submitted = Vec::new();
    let mut carrier = None;
    for (record, id) in latest.records.iter().zip(ids) {
        let mark = &record.details["interruptBatch"];
        if &record.input_id != id
            || record.kind != InputKind::Owner
            || record.state != InputState::InContext
            || mark["identity"] != identity
            || mark["attempt"].as_u64() != Some(record.attempt)
        {
            return None;
        }
        if record.turn_id.as_ref()? == &request.expected_turn_id {
            read.push(id.clone());
        } else {
            let actual = mark["carrierInputId"].as_str()?;
            if carrier.is_some_and(|prior| prior != actual) {
                return None;
            }
            carrier = Some(actual);
            submitted.push(id.clone());
        }
    }
    if carrier != submitted.last().map(String::as_str) {
        return None;
    }
    let result = interrupt::ManyOutcome {
        outcome: interrupt::Outcome::Interrupted {
            turn_id: request.expected_turn_id.clone(),
            started: false,
        },
        carrier_input_id: carrier.map(str::to_owned),
        already_in_context: read,
        submitted,
    };
    Some(interrupt::many_result(ids, latest, &result))
}

/// The worker owns the original dispatch claim and lane. No other method
/// (including a regular submit) is a fallback for a stale interrupt.
pub(super) fn dispatch(
    context: crate::management::server::ManagementRequestContext,
    events: &super::repository::EventRepository,
    head: &super::owner_ingress::Pending,
    method: &str,
    session: &Value,
    reservation: &super::session_coordination::OperationReservation<'_>,
) -> Result<Value, Error> {
    let id = &head.session;
    let _sender = enter_sender(id, method, &head.params, head.client_token_id.as_deref())?;
    let selected = selection(id, method, &head.params)?;
    if !users::caller_is_owner() || !super::input_ledger::enabled() {
        return Err(revoked());
    }
    if method == SUBMIT && head.params["clientUserMessageId"] != head.client_user_message_id {
        return Err(interrupt::error(
            "invalid_request",
            "interrupt carrier identity changed",
            json!({}),
        ));
    }
    let _permit = crate::maintenance::reserve_recipient_dispatch(id).map_err(storage)?;
    let _account = crate::profiles::cleanup_admission::admit_session(id)
        .map_err(crate::profiles::cleanup_admission::admission_error)?;
    if crate::session::store::shared_session_row(id)
        .map_err(storage)?
        .is_some_and(|row| row.workspace_migration_id.is_some())
    {
        return Err(interrupt::error(
            "workspace_migration_in_progress",
            "workspace migration holds this session",
            json!({}),
        ));
    }
    super::input_disposal::check(id, selected.ids.iter().map(String::as_str))
        .map_err(|error| interrupt::error("input_disposed", error.to_string(), json!({})))?;
    check_stop(id, head.received_at)?;
    if method == interrupt::METHOD && head.params.get("inputIds").is_some() {
        let request = InterruptSendMany::parse(&head.params, false)?;
        let latest = super::input_ledger::default_ledger()
            .map_err(storage)?
            .get(id, &request.input_ids)
            .map_err(super::input_ledger::ledger_error)?;
        if let Some(result) = completed_batch(&request, &latest) {
            check_sender(id)?;
            return Ok(result);
        }
    }
    let live = (context.load_runtime_status)(id).map_err(storage)?;
    if !same_target(id, &head.thread_id, session, &selected, live.as_ref()) {
        return Err(interrupt::error(
            "revision_conflict",
            "interrupt target is no longer active",
            json!({}),
        ));
    }
    super::model_overload_retry::dispatch_after_cancel_with_reservation(
        id,
        method,
        Some(reservation),
        || {
            check_sender(id)?;
            if method == interrupt::METHOD {
                // The runtime may disconnect between our live check and the
                // native request. Never auto-start a replacement generation.
                return interrupt::dispatch(true, id, session, &head.params, || {});
            }
            let request = super::server::ValidatedCutexRequest {
                request_id: head.management_request_id.clone(),
                method: method.into(),
                params: super::owner_ingress::route_params(&head.params),
            };
            super::offline_submit::dispatch_owner_submit(
                events,
                context,
                Some(crate::management::control_plane::HumanManagementPrincipal::authenticated()),
                id,
                session,
                &request,
            )
        },
    )
}

pub(super) fn receipt(request: &str, sequence: i64) -> Value {
    json!({"requestId":request,"sequence":sequence,"disposition":"received","durable":true,"appServerAccepted":false})
}

/// No single selected input owns this failure. Publish by request ID only,
/// after the worker has committed the terminal outcome in the receipt DB.
pub(super) fn failed(
    session: &str,
    request: &str,
    params: &Value,
    code: &str,
    message: &str,
    unknown: bool,
) {
    let result = super::repository::management_v2_repository().and_then(|events| events.append(super::model::PendingEvent {
        cutex_session_id: session.into(),
        host_id: crate::platform::host::current_host_name(),
        source: super::model::EventSource::Cutex,
        schema: None,
        correlation: super::model::EventCorrelation {
            management_request_id: Some(request.into()),
            ..Default::default()
        },
        native: None,
        cutex: Some(super::model::CutexMessage {
            method: "cutex/input/interruptSend/failed".into(),
            params: json!({
                "managementRequestId": request, "inputIds": params.get("inputIds").cloned().unwrap_or_else(||json!([params["inputId"]])),
                "stage":"admission", "error":{"source":"cutex","code":code,"message":message,
                "retryable":false,"details":{"outcomeUnknown":unknown}},
                "failedAt": chrono::Utc::now().to_rfc3339(),
            }),
        }),
    }));
    if let Err(error) = result {
        eprintln!("owner interrupt failure notification: {error:#}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::management::client_tokens::{ClientTokenStore, DeviceScope};

    fn batch() -> Value {
        json!({"inputIds":["b","a"],"expectedRevs":{"a":1,"b":2},"expectedTurnId":"T","expectedRuntimeGeneration":7})
    }

    #[test]
    fn strict_interrupt_shapes_preserve_order_and_carrier() {
        let single = json!({"inputId":"one","expectedRev":1,"expectedTurnId":"T","expectedRuntimeGeneration":7});
        assert_eq!(
            selection("s", interrupt::METHOD, &single).unwrap().ids,
            ["one"]
        );
        assert_eq!(
            selection("s", interrupt::METHOD, &batch()).unwrap().ids,
            ["b", "a"]
        );
        let mut submit = json!({"origin":{"kind":"other","clientId":"test"},"clientUserMessageId":"new",
            "strategy":"interrupt","input":[{"type":"text","text":"content"}],
            "allowHeld":true,"ingress":true,"startIfOffline":true,"interruptSend":batch()});
        let original = submit.clone();
        assert_eq!(
            selection("s", SUBMIT, &submit).unwrap().ids,
            ["b", "a", "new"]
        );
        assert_eq!(submit, original);
        submit["expectedTurnId"] = json!("other");
        assert!(validate("s", SUBMIT, &submit).is_err());
        submit = original;
        submit["clientUserMessageId"] = json!("b");
        assert!(validate("s", SUBMIT, &submit).is_err());
        let mut mixed = batch();
        mixed["inputId"] = json!("extra");
        assert!(validate("s", interrupt::METHOD, &mixed).is_err());
        let mut absent = batch();
        absent["expectedRevs"] = json!({"a":1});
        assert!(validate("s", interrupt::METHOD, &absent).is_err());
        assert!(validate("s", SUBMIT, &single).is_err());
        assert_eq!(
            receipt("rpc", 9),
            json!({"requestId":"rpc","sequence":9,"disposition":"received","durable":true,"appServerAccepted":false})
        );
    }

    #[test]
    fn completed_selection_replays_only_full_matching_owner_evidence() {
        use super::super::input_ledger::{Expect, InputLedger, InputState, Next};
        use super::super::user_input::UserInputStrategy;
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let ledger = InputLedger::open(home.root().join("batch.sqlite3"));
        let request = InterruptSendMany::parse(&batch(), false).unwrap();
        for id in &request.input_ids {
            let input = super::super::input_ledger_owner::new_input(
                UserInputStrategy::Auto, &[json!({"type":"text","text":id})]);
            ledger.transition("s", id, Expect::NEW, Next::received().create(input)).unwrap();
        }
        let mut latest = ledger.get("s", &request.input_ids).unwrap();
        assert!(completed_batch(&request, &latest).is_none());
        for row in &mut latest.records {
            row.state = InputState::InContext;
            row.turn_id = Some("new".into());
            row.details = json!({"interruptBatch":{
                "identity":{"request":request,"draftInputId":null},
                "attempt":row.attempt,"carrierInputId":"a"
            }});
        }
        let result = completed_batch(&request, &latest).unwrap();
        assert_eq!(result["submitted"], json!(["b","a"]));
        assert_eq!(result["carrierInputId"], "a");
        assert_eq!(result["interruptedTurnId"], "T");
        assert_eq!(result["stateRevision"], latest.state_revision);
        latest.records[0].turn_id = Some("T".into());
        let split = completed_batch(&request, &latest).unwrap();
        assert_eq!(split["alreadyInContext"], json!(["b"]));
        assert_eq!(split["submitted"], json!(["a"]));
        for patch in [
            json!({"inputIds":["a","b"]}), json!({"expectedRevs":{"a":2,"b":2}}),
            json!({"expectedTurnId":"other"}), json!({"expectedRuntimeGeneration":8}),
        ] {
            let mut changed = batch();
            changed.as_object_mut().unwrap().extend(patch.as_object().unwrap().clone());
            let other = InterruptSendMany::parse(&changed, false).unwrap();
            assert!(completed_batch(&other, &latest).is_none());
        }
        let mut stale = latest.clone();
        stale.records[0].attempt += 1;
        assert!(completed_batch(&request, &stale).is_none());
        latest.records[0].state = InputState::Uncertain;
        assert!(completed_batch(&request, &latest).is_none());
        latest.records.remove(0);
        assert!(completed_batch(&request, &latest).is_none());
    }

    #[test]
    fn stop_and_exact_target_are_fenced() {
        let now = chrono::Utc::now();
        assert!(!stopped_since(now, None));
        assert!(!stopped_since(
            now,
            Some(&(now - chrono::Duration::seconds(1)).to_rfc3339())
        ));
        for cutoff in [
            now.to_rfc3339(),
            (now + chrono::Duration::seconds(1)).to_rfc3339(),
            "malformed".into(),
        ] {
            assert!(stopped_since(now, Some(&cutoff)));
        }
        let session = json!({"cutexSessionId":"s","native":{"threadId":"t"},"runtime":{"appServerConnected":true,"runtimeGeneration":7}});
        let selected = selection("s", interrupt::METHOD, &batch()).unwrap();
        let mut live = crate::app_server::manager::AppServerManagedRuntimeStatus {
            claude_diagnostics: None,
            background_work: None,
            work: Default::default(),
            cutex_session_id: "s".into(),
            thread_id: "t".into(),
            runtime_generation: 7,
            connected: true,
            active_turn_id: Some("T".into()),
            active_turn_observed_at: None,
            thread_status: None,
            thread_status_observed_at: None,
            thread_settings: None,
            thread_settings_source: None,
            thread_settings_complete: false,
            thread_settings_observed_at: None,
            runtime_workspace_roots: None,
            instruction_sources: None,
            resume_snapshot_observed_at: None,
            event_method_counts: Default::default(),
            same_service_context_v1: false,
            initialized_user_agent: None,
            last_event_at: None,
            last_error: None,
        };
        let matches = |runtime: Option<
            &crate::app_server::manager::AppServerManagedRuntimeStatus,
        >| same_target("s", "t", &session, &selected, runtime);
        assert!(matches(Some(&live)));
        assert!(!matches(None));
        assert!(!same_target(
            "s",
            "another",
            &session,
            &selected,
            Some(&live)
        ));
        live.active_turn_id = Some("newer".into());
        assert!(!matches(Some(&live)));
        live.active_turn_id = Some("T".into());
        live.runtime_generation += 1;
        assert!(!matches(Some(&live)));
        live.runtime_generation -= 1;
        live.connected = false;
        assert!(!matches(Some(&live)));
    }

    #[test]
    fn worker_restores_device_and_checks_downgrade_rebind_and_revoke() {
        if crate::test_support::test_runs_in_private_home("management::v2::owner_interrupt_ingress::tests::worker_restores_device_and_checks_downgrade_rebind_and_revoke"){return;}
        let tokens = ClientTokenStore::open_default().unwrap();
        let issued = tokens
            .issue_scoped("test device", DeviceScope::Full)
            .unwrap();
        let id = &issued.token_id;
        let users = users::UserStore::beside(&tokens);
        assert!(users.principal_for_token(id).is_owner());
        assert!(enter_sender("s", SUBMIT, &json!({}), Some(id)).is_err());
        let _owner = users::authenticated_owner_request(true);
        let _input = users::authenticated_owner_input(true);
        listeners::set_current_client_token(Some(VerifiedClientToken::test_token("outer")));
        let source = {
            let _guard = enter_sender("s", interrupt::METHOD, &batch(), Some(id)).unwrap();
            check_sender("s").unwrap();
            assert!(check_sender("other").is_err());
            let token = listeners::current_client_token().unwrap();
            assert_eq!(token.token_id, *id);
            assert_eq!(token.scope, DeviceScope::Full);
            assert!(!token.still_valid_uncached());
            let held = super::super::owner_held::HeldOwnerInput::new(
                "s",
                "a",
                "req",
                "t",
                json!({}),
                false,
                chrono::Utc::now(),
            );
            let encoded = serde_json::to_string(&held).unwrap();
            assert!(!encoded.contains(&issued.token));
            let reloaded: super::super::owner_held::HeldOwnerInput =
                serde_json::from_str(&encoded).unwrap();
            let receipt = reloaded.sender.unwrap();
            assert_eq!(receipt.may_park().unwrap_err().code, "owner_stopped");
            tokens.set_scope(id, DeviceScope::Chat).unwrap();
            assert_eq!(
                check_sender("s").unwrap_err().code,
                "owner_authorization_revoked"
            );
            receipt
        };
        assert_eq!(listeners::current_client_token().unwrap().token_id, "outer");
        assert!(with_sender("s", Some(source), || -> Result<(), Error> {
            panic!("must not send")
        })
        .is_err());
        assert!(enter_sender("s", SUBMIT, &json!({"mentionGrants":[]}), Some(id)).is_err());
        let _guard = enter_sender("s", SUBMIT, &json!({}), Some(id)).unwrap();
        assert_eq!(
            listeners::current_client_token().unwrap().scope,
            DeviceScope::Chat
        );
        tokens.set_scope(id, DeviceScope::Read).unwrap();
        assert!(check_sender("s").is_err());
        tokens.set_scope(id, DeviceScope::Full).unwrap();
        check_sender("s").unwrap();
        users.bind_token(id, None, "test").unwrap();
        assert!(check_sender("s").is_err());
        tokens.revoke(id).unwrap();
        assert!(check_sender("s").is_err());
    }
}
