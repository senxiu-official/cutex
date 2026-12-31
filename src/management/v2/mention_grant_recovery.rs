//! Reconcile accepted native/queue submissions against the immutable dispatch
//! reservation. A missing event cannot authorize another send.
use super::model::{EventCheckpoint, EventEnvelope};
use super::repository::{EventRepository, ReplayQuery};
use crate::mention_grants as grants;
use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};

pub(super) fn daemon_incarnation() -> &'static str {
    static INCARNATION: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    INCARNATION.get_or_init(|| uuid::Uuid::new_v4().to_string())
}

/// A restart may have interrupted any pending reservation. Unknown delivery
/// stays pending and confers no rights until positive evidence is available.
pub(crate) fn resume_after_start() {
    let _=std::thread::Builder::new().name("mention-grant-recovery".into()).spawn(||{
        let reconcile=||->Result<()>{
            let dir=crate::config::paths::runtime_dir()?.join("mention-grants");
            if !dir.join("mention-grants-v1.sqlite3").try_exists()?{return Ok(());}
            let mut db=grants::open(&dir)?;
            let events=super::repository::management_v2_repository()?;
            let mut cursor=(String::new(),String::new());
            loop{
                let ids={
                    let mut stmt=db.prepare("SELECT recipient_session,message_id FROM submissions WHERE state='pending' AND
                        (recipient_session,message_id)>(?1,?2) ORDER BY recipient_session,message_id LIMIT 32")?;
                    let rows=stmt.query_map(params![cursor.0,cursor.1],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    rows
                };
                let Some(last)=ids.last() else{break};cursor=last.clone();
                for (session,message) in ids{
                    if let Err(error)=recover(&mut db,events,&session,&message){
                        eprintln!("mention grant recovery deferred: {error}");
                    }
                }
            }
            Ok(())
        };
        if let Err(error)=reconcile(){eprintln!("mention grant store recovery deferred: {error}");}
    });
}

pub(super) fn recover(
    db: &mut Connection,
    events: &EventRepository,
    session: &str,
    message: &str,
) -> Result<Option<Value>> {
    let row: Option<(String,String)> = db.query_row(
        "SELECT digest,payload_json FROM submissions JOIN submission_delivery USING(recipient_session,message_id) WHERE recipient_session=?1
            AND message_id=?2 AND state='pending' AND outcome_json IS NULL",
        params![session,message], |r|Ok((r.get(0)?,r.get(1)?)),
    ).optional()?;
    let Some((digest, raw)) = row else {
        return Ok(None);
    };
    if super::input_disposal::requested(session, message)? {
        grants::delivery::fail(db, session, message, "input_disposed")?;
        return Ok(Some(json!({"mentionGrantFailure":"input_disposed"})));
    }
    let payload: Value = serde_json::from_str(&raw)?;
    if (payload["dispatchArmed"] == false || payload["dispatchInvoked"] == false)
        && payload["daemonIncarnation"]
            .as_str()
            .is_some_and(|id| id != daemon_incarnation())
    {
        grants::delivery::fail(db, session, message, "dispatchInterrupted")?;
        return Ok(Some(json!({"mentionGrantFailure":"dispatchInterrupted"})));
    }
    let Some(token) = payload["dispatchId"].as_str() else {
        return Ok(None);
    };
    let canonical = &payload["canonical"];
    anyhow::ensure!(
        super::native_requests::canonical_request_sha256(canonical)? == digest,
        "invalid stored submission"
    );
    let recipient: grants::wire::Agent = serde_json::from_value(canonical["recipient"].clone())?;
    anyhow::ensure!(
        recipient.session_id == session
            && recipient.host_id == crate::peers::pair::host()
            && canonical["params"]["clientUserMessageId"] == message,
        "invalid stored recipient"
    );
    let envelope: grants::wire::Envelope =
        serde_json::from_value(canonical["mentionGrants"].clone())?;
    envelope.validate_for(&recipient)?;
    let checkpoint: EventCheckpoint = serde_json::from_value(payload["checkpoint"].clone())?;
    let mut cursor = checkpoint.cursor;
    let mut route_seen = false;
    loop {
        let page = events
            .page(ReplayQuery {
                stream_id: Some(checkpoint.stream_id.clone()),
                after: cursor.clone(),
                limit: 256,
                cutex_session_id: Some(session.to_owned()),
            })
            .map_err(|_| anyhow::anyhow!("grant submission evidence unavailable"))?;
        for event in &page.events {
            if event.source == super::model::EventSource::Cutex
                && event.cutex_session_id == session
                && event.correlation.management_request_id.as_deref() == Some(token)
                && event.correlation.client_user_message_id.as_deref() == Some(message)
                && event.cutex.as_ref().is_some_and(|e| {
                    e.method == "cutex/userInput/routeAccepted"
                        && e.params["input"] == canonical["params"]["input"]
                })
            {
                route_seen = true;
            }
            if let Some(outcome) = confirmed_outcome(
                event,
                session,
                message,
                token,
                &canonical["params"]["input"],
            ) {
                if let Some(code) = outcome.get("mentionGrantFailure").and_then(Value::as_str) {
                    grants::delivery::fail(db, session, message, code)?;
                    return Ok(Some(outcome));
                }
                let admitted =
                    chrono::DateTime::parse_from_rfc3339(&event.received_at)?.timestamp_millis();
                return grants::finalize_submission(
                    db, &recipient, message, &digest, &envelope, outcome, admitted,
                )
                .map(Some);
            }
        }
        if !page.has_more || page.next_cursor.is_none() || page.next_cursor == cursor {
            let previous_process = payload["daemonIncarnation"]
                .as_str()
                .is_some_and(|id| id != daemon_incarnation());
            if !page.has_more
                && !route_seen
                && previous_process
                && payload.get("dispatchInvoked").is_none()
            {
                grants::delivery::fail(db, session, message, "dispatchInterrupted")?;
                return Ok(Some(json!({"mentionGrantFailure":"dispatchInterrupted"})));
            }
            if route_seen && previous_process {
                if let Some(held) = super::owner_held::find(session, message)? {
                    if held.management_request_id == token
                        && held.params["input"] == canonical["params"]["input"]
                    {
                        let outcome = json!({"clientUserMessageId":message,"disposition":"held","appServerAccepted":false,
                            "nativeRequestId":null,"turnId":null,"queue":null,"heldBy":held.held_by,
                            "heldSince":held.held_since,"heldUntil":held.deadline});
                        return grants::finalize_submission(
                            db,
                            &recipient,
                            message,
                            &digest,
                            &envelope,
                            outcome,
                            chrono::Utc::now().timestamp_millis(),
                        )
                        .map(Some);
                    }
                }
            }
            return Ok(None);
        }
        cursor = page.next_cursor;
    }
}

fn confirmed_outcome(
    event: &EventEnvelope,
    session: &str,
    message: &str,
    token: &str,
    input: &Value,
) -> Option<Value> {
    if event.source != super::model::EventSource::Cutex
        || event.cutex_session_id != session
        || event.correlation.client_user_message_id.as_deref() != Some(message)
        || event.correlation.management_request_id.as_deref() != Some(token)
    {
        return None;
    }
    let cutex = event.cutex.as_ref()?;
    let params = &cutex.params;
    if params.get("clientUserMessageId")?.as_str()? != message || params.get("input")? != input {
        return None;
    }
    let mut result = json!({"clientUserMessageId":message,"appServerAccepted":false,"nativeRequestId":null,"turnId":null,"queue":null});
    match cutex.method.as_str() {
        "cutex/userInput/failed"
            if params.pointer("/error/details/mentionGrantNonDelivery")
                == Some(&Value::Bool(true)) =>
        {
            let code = params.pointer("/error/code")?.as_str()?;
            return Some(json!({"mentionGrantFailure":code}));
        }
        "cutex/userInput/submitted"
            if params["appServerAccepted"] == true
                && matches!(params["disposition"].as_str(), Some("steered" | "started")) =>
        {
            for key in [
                "disposition",
                "appServerAccepted",
                "nativeRequestId",
                "turnId",
                "imageDelivery",
                "passiveNotes",
            ] {
                if let Some(value) = params.get(key) {
                    result[key] = value.clone();
                }
            }
        }
        "cutex/userInput/held" => {
            result["disposition"] = json!("held");
            for key in ["heldBy", "heldSince", "heldUntil"] {
                result[key] = params.get(key)?.clone();
            }
        }
        "cutex/userInput/queued" => {
            let queue: super::user_input::UserInputQueueItem =
                serde_json::from_value(params.clone()).ok()?;
            if event.correlation.queue_id.as_ref() != Some(&queue.queue_id) {
                return None;
            }
            result["disposition"] = json!("queued");
            result["queue"] = serde_json::to_value(queue).ok()?;
        }
        _ => return None,
    }
    // Restore only references from the event that proved this exact private
    // dispatch. A new lookup could bind a later attempt or a changed file.
    if let Some(refs) = params.get("attachmentRefs").filter(|refs| refs.is_array()) {
        result["attachmentRefs"] = refs.clone();
    }
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::management::v2::model::{CutexMessage, EventCorrelation, EventSource, PendingEvent};

    #[test]
    fn mention_grants_only_tombstone_after_a_confirmed_dispatch_failure() {
        let dir = std::env::temp_dir().join(format!("mention-negative-{}", uuid::Uuid::new_v4()));
        let events = EventRepository::open(&dir, &crate::peers::pair::host()).unwrap();
        let mut db = Connection::open_in_memory().unwrap();
        grants::migrate(&mut db).unwrap();
        let host = crate::peers::pair::host();
        let recipient = grants::wire::Agent {
            host_id: host.clone(),
            session_id: "s".into(),
        };
        let input = json!([{"type":"text","text":"test"}]);
        let envelope = json!({"version":1,"items":[{"intent":{"recipient":recipient,"chipId":"chip",
           "rights":["see"],"duration":"7d","resource":{"kind":"agent","agent":{"hostId":host,"sessionId":"t"}}}}]});
        let canonical = json!({"recipient":recipient,"params":{"clientUserMessageId":"m","input":input},"mentionGrants":envelope});
        let digest = super::super::native_requests::canonical_request_sha256(&canonical).unwrap();
        let payload = json!({"canonical":canonical,"dispatchId":"reserved","dispatchArmed":false,"checkpoint":events.checkpoint().unwrap()});
        grants::delivery::reserve(&mut db, "s", "m", &digest, &payload).unwrap();
        grants::release_submission(
            &mut db,
            &recipient,
            "m",
            &digest,
            "reserved",
            &serde_json::from_value(envelope).unwrap(),
            10,
        )
        .unwrap();
        for known in [false, true] {
            events.append(PendingEvent{cutex_session_id:"s".into(),host_id:host.clone(),source:EventSource::Cutex,
                schema:None,native:None,correlation:EventCorrelation{management_request_id:Some("reserved".into()),
                client_user_message_id:Some("m".into()),..Default::default()},cutex:Some(CutexMessage{
                    method:"cutex/userInput/failed".into(),params:json!({"managementRequestId":"reserved",
                    "clientUserMessageId":"m","input":input,"stage":"route","origin":{"kind":"other","clientId":"desktop"},
                    "error":{"source":"cutex","message":"fixture","code":"fixture","retryable":false,
                    "details":{"mentionGrantNonDelivery":known}},"failedAt":chrono::Utc::now().to_rfc3339()})})}).unwrap();
            assert_eq!(
                recover(&mut db, &events, "s", "m").unwrap().is_some(),
                known
            );
            assert_eq!(
                grants::eligible(&db, (&host, "s"), (&host, "agent", "t", 0), 1, 11).unwrap(),
                false
            );
        }
        grants::delivery::fail(&mut db, "s", "m", "fixture").unwrap();
        drop(events);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn mention_grants_restart_before_invocation_with_staged_roots() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::mention_grant_recovery::tests::mention_grants_restart_before_invocation_with_staged_roots",
        ) {
            return;
        }
        let dir = std::env::temp_dir().join(format!("mention-staged-{}", uuid::Uuid::new_v4()));
        let host = crate::peers::pair::host();
        let events = EventRepository::open(&dir, &host).unwrap();
        let store = dir.join("grants");
        let mut db = grants::open(&store).unwrap();
        let recipient = grants::wire::Agent {
            host_id: host.clone(),
            session_id: "s".into(),
        };
        let envelope = json!({"version":1,"items":[{"intent":{"recipient":recipient,"chipId":"c",
            "rights":["see"],"duration":"7d","resource":{"kind":"agent","agent":{"hostId":host,"sessionId":"t"}}}}]});
        let canonical = json!({"recipient":recipient,"params":{"clientUserMessageId":"m","input":[]},
            "mentionGrants":envelope});
        let digest = super::super::native_requests::canonical_request_sha256(&canonical).unwrap();
        let payload = json!({"canonical":canonical,"dispatchId":"reserved","dispatchArmed":false,
            "dispatchInvoked":false,"daemonIncarnation":"old","checkpoint":events.checkpoint().unwrap()});
        grants::delivery::reserve(&mut db, "s", "m", &digest, &payload).unwrap();
        grants::release_submission(
            &mut db,
            &recipient,
            "m",
            &digest,
            "reserved",
            &serde_json::from_value(envelope).unwrap(),
            10,
        )
        .unwrap();
        drop(db);
        let mut db = grants::open(&store).unwrap();
        assert!(!grants::eligible(&db, (&host, "s"), (&host, "agent", "t", 0), 1, 11).unwrap());
        let result = recover(&mut db, &events, "s", "m").unwrap().unwrap();
        assert_eq!(result["mentionGrantFailure"], "dispatchInterrupted");
        let receipt = grants::receipt(&db, "s", "m").unwrap().unwrap();
        assert_eq!(receipt.state, "failed");
        assert!(receipt.grant_ids.is_empty());
        let revoked: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM grants WHERE revoked_ms IS NOT NULL",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(revoked, 1);
        drop(db);
        drop(events);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn mention_grants_recover_only_the_reserved_owner_dispatch() {
        let dir = std::env::temp_dir().join(format!("mention-recovery-{}", uuid::Uuid::new_v4()));
        let events = EventRepository::open(&dir, "host").unwrap();
        let mut db = Connection::open_in_memory().unwrap();
        grants::migrate(&mut db).unwrap();
        let host = crate::peers::pair::host();
        let recipient = json!({"hostId":host,"sessionId":"s"});
        let input = json!([{"type":"text","text":"read this"},
            {"type":"localImage","path":"session/image.gif","width":2,"height":3}]);
        let canonical = json!({"recipient":recipient,"params":{"clientUserMessageId":"m","input":input},
            "mentionGrants":{"version":1,"items":[{"intent":{"recipient":recipient,"chipId":"chip",
                "rights":["see"],"duration":"7d","resource":{"kind":"agent","agent":{"hostId":host,"sessionId":"target"}}}}]}});
        let digest =
            crate::management::v2::native_requests::canonical_request_sha256(&canonical).unwrap();
        let payload = json!({"canonical":canonical,"dispatchId":"reserved","checkpoint":events.checkpoint().unwrap()});
        grants::delivery::reserve(&mut db, "s", "m", &digest, &payload).unwrap();
        let refs = json!([{"inputIndex":1,"ref":"cutex:attachment/11111111-1111-4111-8111-111111111111",
            "mime":"image/gif","size":34}]);
        let append = |dispatch: &str, body: Value| {
            events.append(PendingEvent{
            cutex_session_id:"s".into(),host_id:"host".into(),source:EventSource::Cutex,schema:None,native:None,
            correlation:EventCorrelation{management_request_id:Some(dispatch.into()),client_user_message_id:Some("m".into()),..Default::default()},
            cutex:Some(CutexMessage{method:"cutex/userInput/submitted".into(),params:json!({"managementRequestId":dispatch,
                "clientUserMessageId":"m","input":body,"attachmentRefs":refs,"origin":{"kind":"other","clientId":"desktop"},
                "appServerAccepted":true,"disposition":"started","nativeRequestId":1,"nativeMethod":"turn/start",
                "turnId":"turn","submittedAt":chrono::Utc::now().to_rfc3339()})})
        }).unwrap()
        };
        append("different", input.clone());
        append("reserved", json!([{"type":"text","text":"other input"}]));
        assert!(recover(&mut db, &events, "s", "m").unwrap().is_none());
        let mut changed = input.clone();
        changed[1]["width"] = json!(42);
        append("reserved", changed);
        assert!(recover(&mut db, &events, "s", "m").unwrap().is_none());
        append("reserved", input);
        drop(events);
        let reopened = EventRepository::open(&dir, "host").unwrap();
        let result = recover(&mut db, &reopened, "s", "m").unwrap().unwrap();
        assert_eq!(result["mentionGrantReceipt"]["state"], "accepted");
        assert_eq!(result["attachmentRefs"], refs);
        assert_eq!(
            result["mentionGrantReceipt"]["grantIds"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let interrupted = json!({"dispatchArmed":false,"daemonIncarnation":"dead-daemon"});
        grants::delivery::reserve(&mut db, "s", "interrupted", "digest", &interrupted).unwrap();
        let failed = recover(&mut db, &reopened, "s", "interrupted")
            .unwrap()
            .unwrap();
        assert_eq!(failed["mentionGrantFailure"], "dispatchInterrupted");
        assert_eq!(
            grants::receipt(&db, "s", "interrupted")
                .unwrap()
                .unwrap()
                .state,
            "failed"
        );
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
