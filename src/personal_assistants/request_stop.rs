//! A request-specific stop handshake. This never interrupts a runtime/thread.
use super::{
    fault, inbox,
    request_notice::{self, UpdateKind, UpdateLabels},
    request_results::{StopOrigin, StopOutcome, StopReceipt, StopRequest, StopSource},
    require, DirectorRequest, RequestState, Seat, Store,
};
use anyhow::Result;
use rusqlite::{params, Transaction, TransactionBehavior};
use serde_json::json;

pub(super) const INDEX: &str = "CREATE INDEX IF NOT EXISTS pa_requests_stop_recipient
    ON pa_requests(json_extract(body,'$.stopRequested.recipient.sessionId'),admission_seq)
    WHERE json_extract(body,'$.stopRequested') IS NOT NULL;
    CREATE INDEX IF NOT EXISTS pa_requests_stop_unassigned ON pa_requests(seq)
    WHERE json_extract(body,'$.stopRequested') IS NOT NULL
      AND json_extract(body,'$.stopRequested.recipient.sessionId') IS NULL
      AND json_extract(body,'$.stopReceipt') IS NULL;";

pub(super) fn needs_handshake(request: &DirectorRequest) -> bool {
    request.state == RequestState::Accepted || request.ever_accepted != Some(false)
}

pub(super) fn stop_seat(request: &DirectorRequest) -> Option<&Seat> {
    request
        .stop_requested
        .as_ref()
        .filter(|_| request.stop_receipt.is_none())
        .and_then(|stop| stop.recipient.as_ref())
}

pub(super) fn cancel_in(
    tx: &Transaction<'_>,
    assistant: &str,
    id: &str,
    revision: u64,
    source: StopSource,
    current: Option<&Seat>,
) -> Result<DirectorRequest> {
    let mut request = inbox::load(tx, id)?;
    require(request.assistant_id == assistant, "request_not_found")?;
    require(request.revision == revision, "revision_conflict")?;
    require(
        !matches!(
            request.state,
            RequestState::Declined | RequestState::Completed | RequestState::Cancelled
        ),
        "invalid_transition",
    )?;
    super::self_local::next_revision(request.revision)?;
    if !needs_handshake(&request) {
        inbox::updated(&mut request, RequestState::Cancelled, None);
        inbox::save(tx, &request)?;
        if source.origin == StopOrigin::Owner {
            let row = Store::read(tx, &request.assistant_id)?;
            if let Some(recipient) = row.session_id.as_deref() {
                let message = request_notice::freeze_update(
                    &request, None, recipient, UpdateKind::Withdrawal { stop_outcome: None },
                    "The owner withdrew this request before the Director accepted it.", UpdateLabels::default(),
                )?;
                inbox::notice_update(tx, &request, recipient, &message)?;
            }
        }
        return Ok(request);
    }
    let current = current.ok_or_else(|| fault("canonical_director_required"))?;
    let recipient = current.session_id.as_ref().map(|_| current.clone());
    if request
        .stop_requested
        .as_ref()
        .is_some_and(|stop| stop.recipient == recipient)
    {
        return Ok(request);
    }
    if let Some(stop) = &mut request.stop_requested {
        stop.recipient = recipient;
    } else {
        request.stop_requested = Some(StopRequest {
            requested_at: chrono::Utc::now(),
            source,
            recipient,
        });
    }
    request.revision = super::self_local::next_revision(request.revision)?;
    // This is an owner/PA edit, not evidence of Director progress. In particular
    // it must retain both passive flags and the hidden lifecycle timing anchor.
    super::request_followup::save_metadata(tx, &request)?;
    if let Some(recipient) = stop_seat(&request).and_then(|seat| seat.session_id.as_deref()) {
        dispatch_in(tx, &request, recipient)?;
    }
    Ok(request)
}

fn dispatch_in(tx: &Transaction<'_>, request: &DirectorRequest, recipient: &str) -> Result<()> {
    // Original execution authority remains request.director. Only the explicit
    // stop is re-admitted for this recipient's ordinary inbox/notice delivery.
    tx.execute("UPDATE pa_requests SET admission_seq=(SELECT coalesce(max(admission_seq),0)+1 FROM pa_requests) WHERE id=?1",[&request.id])?;
    inbox::notice(tx, request, recipient)
}

pub(super) fn route_waiting_stops(store: &Store, after: i64, limit: usize) -> Result<Option<i64>> {
    // Same directory-before-PA-writer order as explicit admissions. A vacant
    // seat never blocks saving the original owner stop action.
    super::host::with_directory(|directory| {
        store.route_waiting_stop_page(after, limit, |project| {
            super::host::seat(directory, project)
        })
    })
}

impl Store {
    pub(super) fn route_waiting_stop_page(
        &self,
        after: i64,
        limit: usize,
        seat: impl Fn(&str) -> Result<Seat>,
    ) -> Result<Option<i64>> {
        require(after >= 0 && (1..=100).contains(&limit), "invalid_limit")?;
        let mut conn = self.connection()?;
        let mut rows = {
            let mut query = conn.prepare(
                "SELECT seq,id,project FROM pa_requests WHERE json_extract(body,'$.stopRequested') IS NOT NULL
                  AND json_extract(body,'$.stopRequested.recipient.sessionId') IS NULL
                  AND json_extract(body,'$.stopReceipt') IS NULL
                  AND seq>?1 ORDER BY seq LIMIT ?2",
            )?;
            let page = query
                .query_map(params![after, limit as i64 + 1], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            page
        };
        let more = rows.len() > limit;
        rows.truncate(limit);
        let next = if more {
            rows.last().map(|row| row.0)
        } else {
            None
        };
        for (_, id, project) in rows {
            let current = match seat(&project) {
                Ok(seat) => seat,
                Err(error)
                    if matches!(
                        error.downcast_ref::<super::Fault>(),
                        Some(super::Fault("project_not_found" | "project_inactive"))
                    ) =>
                {
                    continue
                }
                Err(error) => return Err(error),
            };
            let Some(recipient) = current.session_id.as_deref() else {
                continue;
            };
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let mut request = inbox::load(&tx, &id)?;
            if request.project_id != project
                || request.stop_receipt.is_some()
                || !request
                    .stop_requested
                    .as_ref()
                    .is_some_and(|stop| stop.recipient.is_none())
            {
                continue;
            }
            request.stop_requested.as_mut().unwrap().recipient = Some(current.clone());
            request.revision = super::self_local::next_revision(request.revision)?;
            super::request_followup::save_metadata(&tx, &request)?;
            dispatch_in(&tx, &request, recipient)?;
            tx.commit()?;
            super::self_actions::publish(self, &request.assistant_id);
        }
        Ok(next)
    }

    pub(crate) fn cancel_at_seat(
        &self,
        actor: &str,
        assistant: &str,
        request: &str,
        action: &str,
        revision: u64,
        current: Option<&Seat>,
    ) -> Result<DirectorRequest> {
        require(actor == "owner", "owner_required")?;
        self.action(
            actor,
            action,
            "cancel",
            &(assistant, request, revision),
            |tx| {
                let stopped = cancel_in(
                    tx,
                    assistant,
                    request,
                    revision,
                    StopSource::owner(action),
                    current,
                )?;
                Ok((
                    assistant.into(),
                    stopped.clone(),
                    json!({"requestId":stopped.id,"stopRequested":stopped.stop_requested}),
                ))
            },
        )
    }

    pub(crate) fn assistant_cancel_at_seat(
        &self,
        caller: &str,
        request: &str,
        action: &str,
        revision: u64,
        current: &Seat,
    ) -> Result<DirectorRequest> {
        self.guarded_action(
            caller,
            action,
            "requestCancel",
            &(request, revision),
            |tx| {
                let row = Self::by_session(tx, caller)?;
                row.require_active()?;
                require(
                    inbox::load(tx, request)?.assistant_id == row.id,
                    "request_not_found",
                )
            },
            |tx| {
                let row = Self::by_session(tx, caller)?;
                let stopped = cancel_in(
                    tx,
                    &row.id,
                    request,
                    revision,
                    StopSource::assistant(caller, action),
                    Some(current),
                )?;
                Ok((
                    row.id,
                    stopped.clone(),
                    json!({"requestId":stopped.id,"stopRequested":stopped.stop_requested}),
                ))
            },
        )
    }

    pub(crate) fn acknowledge_request_stop(
        &self,
        caller: &str,
        request: &str,
        action: &str,
        revision: u64,
        current: &Seat,
        outcome: StopOutcome,
        detail: &str,
    ) -> Result<DirectorRequest> {
        self.acknowledge_request_stop_with_labels(caller, request, action, revision, current,
            outcome, detail, UpdateLabels::default())
    }

    pub(super) fn acknowledge_request_stop_with_labels(
        &self,
        caller: &str,
        request: &str,
        action: &str,
        revision: u64,
        current: &Seat,
        outcome: StopOutcome,
        detail: &str,
        labels: UpdateLabels<'_>,
    ) -> Result<DirectorRequest> {
        super::bounded(detail, 8192)?;
        require(
            current.session_id.as_deref() == Some(caller),
            "director_changed",
        )?;
        self.guarded_action(caller,action,"requestStopReceipt",&(request,revision,outcome,detail),|tx| {
            let request=inbox::load(tx,request)?;
            // Receipt replay remains possible after this same seat acknowledged.
            require(request.stop_requested.as_ref().is_some_and(|stop|stop.recipient.as_ref()==Some(current)),"director_changed")
        },|tx| {
            let mut request=inbox::load(tx,request)?;
            require(request.revision==revision,"revision_conflict")?;
            super::self_local::next_revision(request.revision)?;
            require(request.stop_requested.is_some() && request.stop_receipt.is_none(),"invalid_transition")?;
            request.stop_receipt=Some(StopReceipt { outcome,detail:detail.into(),acknowledged_at:chrono::Utc::now(),acknowledged_by:caller.into() });
            // A report may race with the stop. Preserve its outcome, time and
            // detail; the stop receipt is a separate response to the stop action.
            let state=match request.state {
                RequestState::Completed | RequestState::Declined => request.state,
                _ => RequestState::Cancelled,
            };
            let report=request.detail.clone();
            inbox::updated(&mut request,state,report.as_deref());
            inbox::save(tx,&request)?;
            let row=Self::read(tx,&request.assistant_id)?;
            if let Some(session)=row.session_id.as_deref() {
                let message = request_notice::freeze_update(
                    &request, Some(caller), session, UpdateKind::Withdrawal { stop_outcome: Some(outcome) },
                    detail, labels,
                )?;
                inbox::notice_update(tx, &request, session, &message)?;
            }
            Ok((request.assistant_id.clone(),request.clone(),json!({"requestId":request.id,"stopReceipt":request.stop_receipt})))
        })
    }
}
