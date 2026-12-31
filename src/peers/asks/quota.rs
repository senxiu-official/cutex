//! Inbound delegation admission. The receiver's stored records are the
//! ledger. The dispatch proof is optional transport metadata, never a role,
//! part of the frozen create digest, or a value copied into Inbound.
use super::{AskState, Create, Error, Peer, Requester, Result, Store};
use crate::peers::{store::State, tells::quota};
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use serde_json::{json, Value};

fn transcript(
    id: &str,
    request: &Create,
    source: &str,
    target: &str,
    epoch: &str,
    issued: i64,
) -> Vec<u8> {
    serde_json::to_vec(&(
        "cutex/peer-ask/quota/v1",
        source,
        target,
        epoch,
        issued,
        id,
        &request.requester.cutex_session_id,
        &request.target,
        &request.mention_grant_id,
        &request.request_sha256,
    ))
    .expect("primitive quota transcript")
}

pub(in crate::peers) fn outbound(
    store: &Store,
    peer: &Peer,
    id: &str,
    caller: Option<&str>,
    request: &Create,
    mut body: Value,
) -> Value {
    // Delegations have neither an ownerSource relay nor a PA-to-PA route.
    // A member grant permits contact, but does not prove an exemption.
    let sender = &request.requester.cutex_session_id;
    if caller == Some(sender.as_str()) && request.request_sha256 == request.digest() {
        if let Some(proof) = quota::attest(
            store,
            peer,
            sender,
            false,
            |source, target, epoch, issued| transcript(id, request, source, target, epoch, issued),
        ) {
            body["quotaProof"] = proof;
        }
    }
    body
}

pub(super) fn verified(
    store: &Store,
    state: &State,
    peer: &Peer,
    id: &str,
    request: &Create,
    proof: Option<&Value>,
) -> bool {
    // receive_with_proof has already validated request_sha256 against the
    // canonical DTO including the dedicated member proof, when present.
    quota::verify_attestation(
        store,
        state,
        peer,
        proof,
        |source, target, epoch, issued| transcript(id, request, source, target, epoch, issued),
    )
}

pub(super) fn check(
    state: &AskState,
    peer: &Peer,
    sender: &str,
    exempt: bool,
    now: DateTime<Utc>,
) -> Result<()> {
    let policy = &peer.policy.inbound;
    let mut open = 0usize;
    let mut times = Vec::new();
    let hour = Duration::hours(1);
    let since = now - hour;
    for ask in state.asks.values() {
        let Requester::Peer {
            peer_id,
            cutex_session_id,
            ..
        } = &ask.requester
        else {
            continue;
        };
        if peer_id != &peer.peer_id {
            continue;
        }
        open += usize::from(ask.is_open());
        if !exempt
            && cutex_session_id == sender
            && !ask.peer_inbound.as_ref().is_some_and(|i| i.hourly_exempt)
        {
            if let Some(at) = crate::asks::parse_time(&ask.created_at).filter(|at| *at > since) {
                times.push(at);
            }
        }
    }
    let mut error = Error::new("peer_rate_limited", 429);
    let path = format!("/v2/peers/{}", peer.peer_id);
    if open >= policy.max_open_asks {
        // Completion, not passage of time, frees capacity. This protects
        // the whole peer even for trusted senders.
        error.details = json!({"rateLimit":{
            "kind":"maxOpenAsks", "scope":"peer", "peerId":peer.peer_id,
            "count":open, "limit":policy.max_open_asks,
            "settingsPath":path, "settingsField":"policy.inbound.maxOpenAsks"
        }});
        return Err(error);
    }
    let limit = policy.asks_per_hour;
    let count = times.len();
    if exempt || count < limit {
        return Ok(());
    }
    // A lowered policy may require more than the oldest ask to expire.
    // Zero is not configurable. Fail closed on a malformed stored value.
    if limit == 0 {
        return Err(Error::new("invalid_request", 400));
    }
    let (_, at, _) = times.select_nth_unstable(count - limit);
    let reset = (*at).min(now) + hour;
    let wait = ((reset - now).num_nanoseconds().unwrap_or(3_600_000_000_000) + 999_999_999)
        / 1_000_000_000;
    error.details = json!({"retryAfterSecs":wait,"rateLimit":{
        "kind":"asksPerHour", "scope":"peerSender", "peerId":peer.peer_id,
        "senderSessionId":sender, "count":count, "limit":limit, "windowSecs":3600,
        "retryAfterSecs":wait, "resetAt":reset.to_rfc3339_opts(SecondsFormat::Millis, true),
        "settingsPath":path, "settingsField":"policy.inbound.asksPerHour"
    }});
    Err(error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::model::{AskRecord, CloseOutcome, ExecutionState};
    use crate::peers::{
        model::Inbound,
        tests::{peer, remote_record},
    };

    fn row(p: &Peer, sender: &str, at: DateTime<Utc>, exempt: bool, open: bool) -> AskRecord {
        let (_, mut ask, _) = remote_record();
        let mut request = ask.remote.take().unwrap().request;
        request.requester.cutex_session_id = sender.into();
        request.request_sha256 = request.digest();
        ask.requester = Requester::Peer {
            peer_id: p.peer_id.clone(),
            cutex_session_id: sender.into(),
            name: Some("Director".into()),
            label: "owner".into(),
        };
        ask.peer_inbound = Some(Inbound {
            hourly_exempt: exempt,
            dead_letters: vec![],
            queued_at: None,
            result_undeliverable: false,
            delivery_stopped: false,
            last_error: None,
            request,
            peer_deliveries: vec![],
            received_ops: vec![],
            next_attempt_at: None,
            failures: 0,
        });
        ask.created_at = at.to_rfc3339();
        if !open {
            ask.execution = ExecutionState::Answered;
            ask.closed = Some(CloseOutcome::Completed);
            ask.closed_at = Some(at.to_rfc3339());
        }
        ask
    }

    #[test]
    fn hourly_usage_is_per_sender_and_open_capacity_is_peer_wide() {
        let now = DateTime::from_timestamp_millis(1_800_000_000_000).unwrap();
        let mut p = peer();
        let other = peer();
        let mut state = AskState::default();
        p.policy.inbound.asks_per_hour = 2;
        p.policy.inbound.max_open_asks = 3;
        for offset in [0, 1, 1001, 2001] {
            let ask = row(
                &p,
                "one",
                now - Duration::hours(1) + Duration::milliseconds(offset),
                false,
                false,
            );
            state.asks.insert(ask.ask_id.clone(), ask.into());
        }
        for ask in [
            row(&p, "one", now, true, true),
            row(&p, "two", now, false, true),
            row(&other, "one", now, false, true),
        ] {
            state.asks.insert(ask.ask_id.clone(), ask.into());
        }
        let limited = check(&state, &p, "one", false, now).unwrap_err();
        assert_eq!(
            (limited.status, limited.code.as_str()),
            (429, "peer_rate_limited")
        );
        let rate = &limited.details["rateLimit"];
        assert_eq!(rate["count"], 3);
        assert_eq!(rate["limit"], 2);
        assert_eq!(rate["senderSessionId"], "one");
        assert_eq!(rate["peerId"], p.peer_id);
        assert_eq!(rate["scope"], "peerSender");
        assert_eq!(
            rate["resetAt"],
            (now + Duration::milliseconds(1001)).to_rfc3339_opts(SecondsFormat::Millis, true)
        );
        assert_eq!(limited.details["retryAfterSecs"], 2);
        assert!(check(&state, &p, "one", false, now + Duration::milliseconds(1001)).is_ok());
        assert!(check(&state, &p, "two", false, now).is_ok());
        assert!(check(&state, &p, "one", true, now).is_ok());
        assert!(check(&state, &other, "one", false, now).is_ok());
        p.policy.inbound.max_open_asks = 2;
        for exempt in [false, true] {
            let full = check(&state, &p, "third", exempt, now).unwrap_err();
            assert_eq!(
                full.details,
                json!({"rateLimit":{"kind":"maxOpenAsks","scope":"peer",
                "peerId":p.peer_id,"count":2,"limit":2,"settingsPath":format!("/v2/peers/{}",p.peer_id),
                "settingsField":"policy.inbound.maxOpenAsks"}})
            );
        }
    }

    #[test]
    fn simultaneous_admissions_serialize_and_a_reopened_store_preserves_usage() {
        use crate::asks::store::AskStore;
        let home = crate::profiles::lifecycle::tests::TestHome::new();
        let path = home.root().join("delegations");
        let store = AskStore::at(path.clone());
        let mut p = peer();
        p.policy.inbound.asks_per_hour = 1;
        let now = Utc::now();
        let selection = crate::config::instance::selected().unwrap();
        let barrier = std::sync::Barrier::new(4);
        let run = || {
            let _scope = crate::config::instance::scoped_test_selection(selection.clone());
            let ask = row(&p, "sender", now, false, true);
            let id = ask.ask_id.clone();
            barrier.wait();
            store
                .with_records(&[&id], |state| -> Result<()> {
                    check(state, &p, "sender", false, now)?;
                    state.asks.insert(id.clone(), ask.into());
                    Ok(())
                })
                .unwrap()
        };
        std::thread::scope(|scope| {
            let threads = (0..4).map(|_| scope.spawn(run)).collect::<Vec<_>>();
            let results = threads
                .into_iter()
                .map(|t| t.join().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
            for error in results.into_iter().filter_map(std::result::Result::err) {
                assert_eq!(error.status, 429);
            }
        });
        let state = AskStore::at(path).snapshot().unwrap();
        assert_eq!(state.asks.len(), 1);
        assert_eq!(
            check(&state, &p, "sender", false, now).unwrap_err().details["rateLimit"]["count"],
            1
        );
    }
}
