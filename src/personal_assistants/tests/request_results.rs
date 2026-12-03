use super::*;
use crate::personal_assistants::request_results::{
    Followup, ReportOutcome, StopOutcome, VerificationInput, VerificationMethod,
    VerificationOutcome,
};

#[test]
fn pending_stop_waits_for_current_director_receipt_without_transfer_of_execution() {
    let f = isolated("stop-handshake");
    let request = accepted(&f);
    let mut current = director(2);
    current.session_id = Some("cutex.new-stop-director".into());
    let stopped = f
        .store
        .cancel_at_seat(
            "owner",
            &f.assistant.id,
            &request.id,
            "stop",
            request.revision,
            Some(&current),
        )
        .unwrap();
    assert_eq!(stopped.state, RequestState::Accepted);
    assert!(stopped.stop_receipt.is_none());
    assert_eq!(stopped.updated_at, request.updated_at);
    assert_eq!(stopped.director, request.director);
    let stop = stopped.stop_requested.as_ref().unwrap();
    assert_eq!(stop.recipient.as_ref(), Some(&current));
    assert_eq!(
        serde_json::to_value(&stop.source).unwrap()["origin"],
        "owner"
    );
    let db = f.store.connection().unwrap();
    let (recipient, message): (String, String) = db
        .query_row(
            "SELECT recipient,message FROM pa_notices WHERE id=?1",
            [format!("{}-{}", stopped.id, stopped.revision)],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(recipient, current.session_id.clone().unwrap());
    assert!(
        message.contains("STOP REQUESTED")
            && message.contains("\"stopRequested\"")
            && message.contains("\"origin\":\"owner\"")
    );
    let (inbox, _) = f
        .store
        .director_inbox(&recipient, 0, 100, |r| {
            r.stop_requested
                .as_ref()
                .is_some_and(|stop| stop.recipient.as_ref() == Some(&current))
        })
        .unwrap();
    assert_eq!(inbox.len(), 1);
    assert!(inbox[0].stop_only);
    must_fail(
        f.store.respond(
            &recipient,
            &request.id,
            "new-director-report",
            stopped.revision,
            Response::Report,
            "Cannot execute from a stop notice",
            &current,
        ),
        "director_changed",
    );
    must_fail(
        f.store.acknowledge_request_stop(
            request.director.session_id.as_deref().unwrap(),
            &request.id,
            "old-stop",
            stopped.revision,
            &current,
            StopOutcome::Stopped,
            "Stopped",
        ),
        "director_changed",
    );
    let same = f
        .store
        .cancel_at_seat(
            "owner",
            &f.assistant.id,
            &request.id,
            "stop-again",
            stopped.revision,
            Some(&current),
        )
        .unwrap();
    assert_eq!(same.revision, stopped.revision);
    assert_eq!(same.stop_requested.unwrap().requested_at, stop.requested_at);
    let receipt = f
        .store
        .acknowledge_request_stop(
            &recipient,
            &request.id,
            "receipt",
            stopped.revision,
            &current,
            StopOutcome::PartiallyOccurred,
            "The output was already uploaded; further work stopped",
        )
        .unwrap();
    assert_eq!(receipt.state, RequestState::Cancelled);
    assert_eq!(
        receipt.stop_receipt.as_ref().unwrap().outcome,
        StopOutcome::PartiallyOccurred
    );
    let replay = f
        .store
        .acknowledge_request_stop(
            &recipient,
            &request.id,
            "receipt",
            stopped.revision,
            &current,
            StopOutcome::PartiallyOccurred,
            "The output was already uploaded; further work stopped",
        )
        .unwrap();
    assert_eq!(replay.revision, receipt.revision);
    let (inbox, _) = f
        .store
        .director_inbox(&recipient, 0, 100, |_| true)
        .unwrap();
    assert!(inbox.is_empty());
}

#[test]
fn never_accepted_cancels_but_requeued_or_legacy_uncertain_work_requires_handshake() {
    let f = isolated("stop-history");
    let prepared = f
        .store
        .prepare(
            &f.session,
            "never",
            &draft(&f, "Never accepted"),
            &director(1),
        )
        .unwrap();
    let cancelled = f
        .store
        .cancel(
            "owner",
            &f.assistant.id,
            &prepared.id,
            "cancel-never",
            prepared.revision,
        )
        .unwrap();
    assert_eq!(cancelled.state, RequestState::Cancelled);
    assert!(cancelled.stop_requested.is_none());
    let mut accepted = accepted(&f);
    accepted.state = RequestState::Queued;
    let mut db = f.store.connection().unwrap();
    {
        let tx = db.transaction().unwrap();
        inbox::save(&tx, &accepted).unwrap();
        tx.commit().unwrap();
    }
    let stop = f
        .store
        .cancel_at_seat(
            "owner",
            &f.assistant.id,
            &accepted.id,
            "requeued-stop",
            accepted.revision,
            Some(&director(2)),
        )
        .unwrap();
    assert_eq!(stop.state, RequestState::Queued);
    assert!(stop.stop_requested.is_some());
    assert!(f.store.request(&stop.id).unwrap().ever_accepted.unwrap());
    assert!(serde_json::to_value(&stop)
        .unwrap()
        .get("everAccepted")
        .is_none());
    must_fail(
        f.store.respond(
            director(1).session_id.as_deref().unwrap(),
            &stop.id,
            "do-not-accept",
            stop.revision,
            Response::Accept,
            "",
            &director(1),
        ),
        "invalid_transition",
    );
    let legacy = f
        .store
        .prepare(
            &f.session,
            "legacy",
            &draft(&f, "Unknown historic acceptance"),
            &director(1),
        )
        .unwrap();
    db.execute(
        "UPDATE pa_requests SET body=json_remove(body,'$.everAccepted') WHERE id=?1",
        [&legacy.id],
    )
    .unwrap();
    let legacy = f
        .store
        .cancel_at_seat(
            "owner",
            &f.assistant.id,
            &legacy.id,
            "legacy-stop",
            legacy.revision,
            Some(&director(1)),
        )
        .unwrap();
    assert_eq!(legacy.state, RequestState::AwaitingOwner);
    assert!(legacy.stop_requested.is_some());
    let (inbox,_)=f.store.director_inbox(director(1).session_id.as_deref().unwrap(),0,100,|_|true).unwrap();
    assert!(inbox.iter().any(|item|item.request.id==legacy.id));
}

#[test]
fn followup_and_stop_preserve_passive_age_and_report_race_preserves_report() {
    let f = isolated("followup-clock");
    let request = accepted(&f);
    let clock = chrono::Utc::now() - chrono::Duration::hours(25);
    let db = f.store.connection().unwrap();
    db.execute("UPDATE pa_requests SET body=json_set(body,'$.updatedAt',?1,'$.followupResumedAt',?1) WHERE id=?2",rusqlite::params![clock.to_rfc3339(),request.id]).unwrap();
    f.store
        .mark_request_stale_page(0, 100, chrono::Utc::now())
        .unwrap();
    let before = f.store.request(&request.id).unwrap();
    assert!(before.report_overdue);
    let followup = Followup {
        waiting_on: Some("Director's test result".into()),
        next_check_at: Some(chrono::Utc::now() + chrono::Duration::hours(2)),
    };
    let later = f
        .store
        .set_request_followup(
            &f.session,
            &f.assistant.id,
            &request.id,
            "later",
            before.revision,
            &followup,
        )
        .unwrap();
    assert_eq!(later.updated_at, before.updated_at);
    assert_eq!(later.revision, before.revision);
    assert_eq!(later.stale_since, before.stale_since);
    assert_eq!(
        f.store.request(&request.id).unwrap().followup_resumed_at,
        before.followup_resumed_at
    );
    let stop = f
        .store
        .assistant_cancel_at_seat(
            &f.session,
            &request.id,
            "stop",
            later.revision,
            &director(1),
        )
        .unwrap();
    assert!(stop.report_overdue && stop.stop_receipt.is_none());
    assert_eq!(
        f.store.request(&request.id).unwrap().followup_resumed_at,
        before.followup_resumed_at
    );
    let report = f
        .store
        .respond_with_outcome(
            director(1).session_id.as_deref().unwrap(),
            &request.id,
            "racing-report",
            stop.revision,
            Response::Report,
            "Finished before seeing stop",
            &director(1),
            Some(ReportOutcome::Succeeded),
        )
        .unwrap();
    let ack = f
        .store
        .acknowledge_request_stop(
            director(1).session_id.as_deref().unwrap(),
            &request.id,
            "ack",
            report.revision,
            &director(1),
            StopOutcome::PartiallyOccurred,
            "The requested work had already finished",
        )
        .unwrap();
    assert_eq!(ack.state, RequestState::Completed);
    assert_eq!(ack.report_outcome, Some(ReportOutcome::Succeeded));
    assert_eq!(ack.reported_at, report.reported_at);
    assert_eq!(ack.detail, report.detail);
    assert!(!ack.report_overdue && ack.stale_since.is_none());
    let cleared = f
        .store
        .set_request_followup(
            "owner",
            &f.assistant.id,
            &request.id,
            "clear",
            ack.revision,
            &Followup {
                waiting_on: None,
                next_check_at: None,
            },
        )
        .unwrap();
    assert!(cleared.waiting_on.is_none() && cleared.next_check_at.is_none());
}

#[test]
fn declined_before_stop_receipt_stays_declined_and_pending_stop_cannot_be_revised() {
    let f = isolated("stop-declined");
    let mut request = accepted(&f);
    request.state = RequestState::Queued;
    let mut db = f.store.connection().unwrap();
    {
        let tx = db.transaction().unwrap();
        inbox::save(&tx, &request).unwrap();
        tx.commit().unwrap();
    }
    let stop = f
        .store
        .cancel_at_seat(
            "owner",
            &f.assistant.id,
            &request.id,
            "stop",
            request.revision,
            Some(&director(1)),
        )
        .unwrap();
    // A changed seat would normally permit a queued request revision. A pending
    // stop instead requires an explicit response; it cannot silently disappear.
    must_fail(
        f.store.revise(
            &f.session,
            &request.id,
            "revise",
            stop.revision,
            &draft(&f, "Changed goal"),
            &director(2),
        ),
        "request_stop_pending",
    );
    let declined = f
        .store
        .respond(
            director(1).session_id.as_deref().unwrap(),
            &request.id,
            "decline",
            stop.revision,
            Response::Decline,
            "I declined this work; nothing was started",
            &director(1),
        )
        .unwrap();
    let receipt = f
        .store
        .acknowledge_request_stop(
            director(1).session_id.as_deref().unwrap(),
            &request.id,
            "ack",
            declined.revision,
            &director(1),
            StopOutcome::Stopped,
            "No work remains active",
        )
        .unwrap();
    assert_eq!(receipt.state, RequestState::Declined);
    assert_eq!(receipt.detail, declined.detail);
    assert!(receipt.stop_receipt.is_some());
}

#[test]
fn followup_preserves_confirmation_watermark_and_director_optimistic_revision() {
    let f = isolated("followup-confirmation");
    let prepared = f
        .store
        .prepare(
            &f.session,
            "prepare",
            &draft(&f, "Check build"),
            &director(1),
        )
        .unwrap();
    let db = f.store.connection().unwrap();
    let watermark = || {
        db.query_row("SELECT request_revision,after_source_seq FROM pa_request_confirmation_windows WHERE request_id=?1",[&prepared.id],|row|Ok((row.get::<_,i64>(0)?,row.get::<_,i64>(1)?))).unwrap()
    };
    let before = watermark();
    let followup = Followup {
        waiting_on: Some("Owner decision".into()),
        next_check_at: None,
    };
    let same = f
        .store
        .set_request_followup(
            "owner",
            &f.assistant.id,
            &prepared.id,
            "followup",
            prepared.revision,
            &followup,
        )
        .unwrap();
    assert_eq!(same.revision, prepared.revision);
    assert_eq!(watermark(), before);
    let confirmed = f
        .store
        .confirm(
            "owner",
            &f.assistant.id,
            &prepared.id,
            "confirm",
            prepared.revision,
            f.assistant.revision,
            &director(1),
            &director(1),
        )
        .unwrap();
    let before = watermark();
    let same = f
        .store
        .set_request_followup(
            &f.session,
            &f.assistant.id,
            &prepared.id,
            "second",
            confirmed.revision,
            &followup,
        )
        .unwrap();
    assert_eq!(same.revision, confirmed.revision);
    assert_eq!(same.confirmation, confirmed.confirmation);
    assert_eq!(watermark(), before);
    let accepted = f
        .store
        .respond(
            director(1).session_id.as_deref().unwrap(),
            &prepared.id,
            "accept",
            confirmed.revision,
            Response::Accept,
            "",
            &director(1),
        )
        .unwrap();
    let same = f
        .store
        .set_request_followup(
            &f.session,
            &f.assistant.id,
            &prepared.id,
            "third",
            accepted.revision,
            &followup,
        )
        .unwrap();
    assert_eq!(same.revision, accepted.revision);
    assert!(f
        .store
        .respond(
            director(1).session_id.as_deref().unwrap(),
            &prepared.id,
            "report",
            accepted.revision,
            Response::Report,
            "Finished",
            &director(1)
        )
        .is_ok());
}

#[test]
fn owner_can_stop_with_no_director_and_recovery_routes_once_after_appointment() {
    let f = isolated("stop-no-director");
    let request = accepted(&f);
    let vacant = Seat {
        session_id: None,
        epoch: 2,
    };
    let db = f.store.connection().unwrap();
    let notices = || {
        db.query_row("SELECT count(*) FROM pa_notices", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap()
    };
    let before = notices();
    let pending = f
        .store
        .cancel_at_seat(
            "owner",
            &f.assistant.id,
            &request.id,
            "stop-vacant",
            request.revision,
            Some(&vacant),
        )
        .unwrap();
    assert_eq!(pending.state, RequestState::Accepted);
    assert!(pending.stop_requested.as_ref().unwrap().recipient.is_none());
    assert!(serde_json::to_value(&pending).unwrap()["stopRequested"]
        .get("recipient")
        .is_none());
    assert_eq!(notices(), before);
    let same = f
        .store
        .cancel_at_seat(
            "owner",
            &f.assistant.id,
            &request.id,
            "repeat",
            pending.revision,
            Some(&vacant),
        )
        .unwrap();
    assert_eq!(same.revision, pending.revision);
    assert!(f
        .store
        .route_waiting_stop_page(0, 1, |_| Ok(vacant.clone()))
        .unwrap()
        .is_none());
    assert!(f
        .store
        .request(&request.id)
        .unwrap()
        .stop_requested
        .unwrap()
        .recipient
        .is_none());
    let current = Seat {
        session_id: Some("cutex.appointed-director".into()),
        epoch: 3,
    };
    f.store
        .route_waiting_stop_page(0, 1, |_| Ok(current.clone()))
        .unwrap();
    let routed = f.store.request(&request.id).unwrap();
    assert_eq!(routed.director, request.director);
    assert_eq!(
        routed.stop_requested.as_ref().unwrap().recipient.as_ref(),
        Some(&current)
    );
    assert_eq!(
        routed.stop_requested.as_ref().unwrap().requested_at,
        pending.stop_requested.as_ref().unwrap().requested_at
    );
    assert_eq!(routed.updated_at, request.updated_at);
    assert_eq!(routed.revision, pending.revision + 1);
    assert_eq!(notices(), before + 1);
    f.store
        .route_waiting_stop_page(0, 1, |_| Ok(current.clone()))
        .unwrap();
    assert_eq!(notices(), before + 1);
    let (inbox, _) = f
        .store
        .director_inbox(current.session_id.as_deref().unwrap(), 0, 100, |r| {
            r.stop_requested
                .as_ref()
                .is_some_and(|stop| stop.recipient.as_ref() == Some(&current))
        })
        .unwrap();
    assert_eq!(inbox.len(), 1);
    assert!(inbox[0].stop_only);
}

#[test]
fn pa_verification_records_method_without_replacing_the_director_report() {
    let f = isolated("result-review");
    let request = accepted(&f);
    let report = f
        .store
        .respond_with_outcome(
            director(1).session_id.as_deref().unwrap(),
            &request.id,
            "report",
            request.revision,
            Response::Report,
            "All expected output was returned",
            &director(1),
            Some(ReportOutcome::Succeeded),
        )
        .unwrap();
    let reported_at = report.reported_at;
    assert!(reported_at.is_some());
    let mut check = VerificationInput {
        method: VerificationMethod::ReturnedEvidence,
        outcome: VerificationOutcome::Partial,
        detail: "I checked the returned log; did not independently rerun the build".into(),
        sources: vec!["returned-log".into()],
    };
    let reviewed = f
        .store
        .verify_request(&f.session, &request.id, "verify", report.revision, &check)
        .unwrap();
    assert_eq!(reviewed.reported_at, reported_at);
    assert_eq!(reviewed.report_outcome, Some(ReportOutcome::Succeeded));
    assert_eq!(reviewed.detail, report.detail);
    let verification = reviewed.verification.as_ref().unwrap();
    assert_eq!(verification.checked_by, f.session);
    assert_eq!(
        verification.check.method,
        VerificationMethod::ReturnedEvidence
    );
    assert_eq!(verification.check.outcome, VerificationOutcome::Partial);
    let replay = f
        .store
        .verify_request(&f.session, &request.id, "verify", report.revision, &check)
        .unwrap();
    assert_eq!(replay.revision, reviewed.revision);
    check.method = VerificationMethod::FilesArtifacts;
    check.detail = "Read the artifact directly and compared it with the acceptance criteria".into();
    check.outcome = VerificationOutcome::Passed;
    let independently = f
        .store
        .verify_request(
            &f.session,
            &request.id,
            "independent",
            reviewed.revision,
            &check,
        )
        .unwrap();
    assert_eq!(
        independently.verification.unwrap().check.method,
        VerificationMethod::FilesArtifacts
    );
    must_fail(
        f.store
            .verify_request(&f.session, &request.id, "stale", report.revision, &check),
        "revision_conflict",
    );
    let other_session = format!("cutex.{}", uuid::Uuid::new_v4());
    let other = f
        .store
        .begin("owner", "other-create", f.assistant.config.clone(), |_| {
            Ok(())
        })
        .unwrap();
    f.store.bind(&other.id, &other_session).unwrap();
    must_fail(
        f.store.verify_request(
            &other_session,
            &request.id,
            "foreign",
            independently.revision,
            &check,
        ),
        "request_not_found",
    );
}

fn accepted(f: &Fixture) -> DirectorRequest {
    let request = f
        .store
        .prepare(
            &f.session,
            "prepare",
            &draft(f, "Build the project"),
            &director(1),
        )
        .unwrap();
    let request = f
        .store
        .confirm(
            "owner",
            &f.assistant.id,
            &request.id,
            "confirm",
            request.revision,
            f.assistant.revision,
            &director(1),
            &director(1),
        )
        .unwrap();
    f.store
        .respond(
            director(1).session_id.as_deref().unwrap(),
            &request.id,
            "accept",
            request.revision,
            Response::Accept,
            "",
            &director(1),
        )
        .unwrap()
}

#[test]
fn optional_acceptance_and_evidence_follow_body_confirmation_and_notice() {
    let f = isolated("result-criteria");
    let empty = draft(&f, "Build the project");
    let legacy = serde_json::to_value(&empty).unwrap();
    assert!(legacy.get("acceptanceCriteria").is_none() && legacy.get("evidenceToReturn").is_none());
    let mut input = empty;
    input.acceptance_criteria = Some("The build and existing tests pass".into());
    input.evidence_to_return = Some("Return the log and artifact reference if useful".into());
    let request = f
        .store
        .prepare(&f.session, "prepare", &input, &director(1))
        .unwrap();
    let confirmed = f
        .store
        .confirm(
            "owner",
            &f.assistant.id,
            &request.id,
            "confirm",
            request.revision,
            f.assistant.revision,
            &director(1),
            &director(1),
        )
        .unwrap();
    let message: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT message FROM pa_notices WHERE id=?1",
            [format!("{}-{}", request.id, confirmed.revision)],
            |row| row.get(0),
        )
        .unwrap();
    assert!(message.contains(input.acceptance_criteria.as_deref().unwrap()));
    assert!(message.contains(input.evidence_to_return.as_deref().unwrap()));
    let clarification = f
        .store
        .respond(
            director(1).session_id.as_deref().unwrap(),
            &request.id,
            "clarify",
            confirmed.revision,
            Response::Clarify,
            "Which target?",
            &director(1),
        )
        .unwrap();
    input.acceptance_criteria = Some("Only the agreed target must pass".into());
    let revised = f
        .store
        .revise(
            &f.session,
            &request.id,
            "revise",
            clarification.revision,
            &input,
            &director(1),
        )
        .unwrap();
    assert!(revised.confirmation.is_none());
    assert_eq!(revised.acceptance_criteria, input.acceptance_criteria);
    input.evidence_to_return = Some("x".repeat(2049));
    must_fail(
        f.store
            .prepare(&f.session, "too-long", &input, &director(1)),
        "invalid_text",
    );
}

#[test]
fn failed_report_closes_reply_without_claiming_success_or_verification() {
    let f = isolated("result-failed");
    let request = accepted(&f);
    let caller = director(1).session_id.unwrap();
    let reply = f
        .store
        .respond_with_outcome(
            &caller,
            &request.id,
            "report",
            request.revision,
            Response::Report,
            "Build failed: see the returned log",
            &director(1),
            Some(ReportOutcome::Failed),
        )
        .unwrap();
    assert_eq!(reply.state, RequestState::Completed);
    assert_eq!(reply.report_outcome, Some(ReportOutcome::Failed));
    assert!(reply.verification.is_none());
    let replay = f
        .store
        .respond_with_outcome(
            &caller,
            &request.id,
            "report",
            request.revision,
            Response::Report,
            "Build failed: see the returned log",
            &director(1),
            Some(ReportOutcome::Failed),
        )
        .unwrap();
    assert_eq!(reply.revision, replay.revision);
    must_fail(
        f.store.respond_with_outcome(
            &caller,
            &request.id,
            "report",
            request.revision,
            Response::Report,
            "Build failed: see the returned log",
            &director(1),
            Some(ReportOutcome::Succeeded),
        ),
        "action_conflict",
    );
    must_fail(
        f.store.respond_with_outcome(
            &caller,
            &request.id,
            "invalid-result",
            reply.revision,
            Response::Progress,
            "More work",
            &director(1),
            Some(ReportOutcome::Succeeded),
        ),
        "invalid_arguments",
    );
}

#[test]
fn legacy_report_digest_and_unknown_outcome_survive_replay() {
    let f = isolated("result-legacy");
    let request = accepted(&f);
    let caller = director(1).session_id.unwrap();
    let reply = f
        .store
        .respond(
            &caller,
            &request.id,
            "legacy-report",
            request.revision,
            Response::Report,
            "Done",
            &director(1),
        )
        .unwrap();
    assert_eq!(reply.state, RequestState::Completed);
    assert!(reply.report_outcome.is_none() && reply.verification.is_none());
    assert!(serde_json::to_value(&reply)
        .unwrap()
        .get("reportOutcome")
        .is_none());
    // A persisted pre-feature receipt used this exact four-element payload.
    let old_digest = crate::approvals::request_digest(&json!([
        "directorResponse",
        [request.id, request.revision, Response::Report, "Done"]
    ]));
    f.store
        .connection()
        .unwrap()
        .execute(
            "UPDATE pa_actions SET digest=?1 WHERE actor=?2 AND action='legacy-report'",
            rusqlite::params![old_digest, caller],
        )
        .unwrap();
    let replay = f
        .store
        .respond(
            &caller,
            &request.id,
            "legacy-report",
            request.revision,
            Response::Report,
            "Done",
            &director(1),
        )
        .unwrap();
    assert!(replay.report_outcome.is_none());
    assert_eq!(reply.revision, replay.revision);
}
