use super::*;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde_json::{json, Value};

pub(super) const MEMORY_KEYS: i64 = 1000;
pub(super) const OPEN_REQUESTS: i64 = 50;

pub(super) struct DirectorInboxItem {
    pub(super) request: DirectorRequest,
    pub(super) clarification_full: bool,
    pub(super) stop_only: bool,
}

const DIRECTOR_REQUESTS: &str =
    "SELECT admission_seq,body FROM pa_requests WHERE director=?1 AND state<>'cancelled'
         AND (state<>'awaitingOwner' OR json_extract(body,'$.stopRequested.recipient.sessionId')=?1) AND admission_seq>?2
       UNION ALL
       SELECT admission_seq,body FROM pa_requests WHERE json_extract(body,'$.stopRequested') IS NOT NULL
         AND json_extract(body,'$.stopRequested.recipient.sessionId')=?1 AND admission_seq>?2
         AND state<>'cancelled' AND director IS NOT ?1
     ORDER BY admission_seq LIMIT ?3";

fn request_page(
    conn: &Connection,
    sql: &str,
    scope: &str,
    after: i64,
    limit: usize,
) -> Result<Vec<(i64, DirectorRequest)>> {
    let mut q = conn.prepare(sql)?;
    let rows = q.query_map(params![scope, after, limit as i64], |r| {
        Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
    })?;
    rows.map(|r| {
        let (seq, data) = r?;
        Ok((seq, serde_json::from_str(&data)?))
    })
    .collect()
}

fn open_requests_full(conn: &Connection, assistant: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_requests WHERE assistant=?1 AND state IN ('awaitingOwner','clarification') LIMIT 1 OFFSET ?2)",
        params![assistant, OPEN_REQUESTS - 1], |r| r.get(0),
    )?)
}

fn require_open_slot(tx: &Transaction<'_>, assistant: &str) -> Result<()> {
    require(!open_requests_full(tx, assistant)?, "open_request_limit")
}

pub(super) fn require_director_slot(tx: &Transaction<'_>, assistant: &str, director: &str, except: Option<&str>) -> Result<()> {
    let full: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM pa_requests WHERE assistant=?1 AND director=?2 AND state='queued' AND (?3 IS NULL OR id<>?3) LIMIT 1 OFFSET ?4)",
        params![assistant,director,except,OPEN_REQUESTS-1], |r|r.get(0),
    )?;
    require(!full, "open_request_limit")
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Draft {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_director: Option<bool>,
    #[serde(default, skip_serializing_if="Option::is_none")]
    pub needs_owner: Option<bool>,
    pub project_id: String,
    pub outcome: String,
    #[serde(default)]
    pub constraints: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acceptance_criteria: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_to_return: Option<String>,
    pub source_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_at: Option<chrono::DateTime<chrono::Utc>>,
}

pub(super) const MAX_OUTCOME_BYTES: usize = 8192;

impl Draft {
    pub(super) fn validate(&self) -> Result<()> {
        bounded(&self.outcome, MAX_OUTCOME_BYTES)?;
        bounded(&self.source_ref, 256)?;
        require(self.constraints.len() <= 4096, "invalid_text")?;
        super::request_results::validate_text(self.acceptance_criteria.as_deref())?;
        super::request_results::validate_text(self.evidence_to_return.as_deref())?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum Response {
    Accept,
    Clarify,
    Decline,
    Progress,
    Report,
}

impl Response {
    pub(super) fn transition(self, state: RequestState) -> Result<RequestState> {
        Ok(match (state,self) {
            (RequestState::Queued,Self::Accept)=>RequestState::Accepted,
            (RequestState::Queued|RequestState::Accepted,Self::Clarify)=>RequestState::Clarification,
            (RequestState::Queued|RequestState::Clarification,Self::Decline)=>RequestState::Declined,
            (RequestState::Accepted,Self::Progress)=>RequestState::Accepted,
            (RequestState::Accepted,Self::Report)=>RequestState::Completed,
            _=>return Err(fault("invalid_transition")),
        })
    }
}

pub(super) fn load(conn: &Connection, request: &str) -> Result<DirectorRequest> {
    let data: String = conn
        .query_row("SELECT body FROM pa_requests WHERE id=?1", [request], |r| {
            r.get(0)
        })
        .optional()?
        .ok_or_else(|| fault("request_not_found"))?;
    Ok(serde_json::from_str(&data)?)
}
pub(super) fn save(tx: &Transaction<'_>, r: &DirectorRequest) -> Result<()> {
    let mut body=serde_json::to_value(r)?;
    if let Some(accepted)=r.ever_accepted { body["everAccepted"]=json!(accepted); }
    tx.execute("INSERT INTO pa_requests(id,assistant,director,project,state,body,due_ms) VALUES(?1,?2,?3,?4,?5,?6,?7)
        ON CONFLICT(id) DO UPDATE SET director=excluded.director,state=excluded.state,body=excluded.body,due_ms=excluded.due_ms",
        params![r.id,r.assistant_id,r.director.session_id,r.project_id,serde_json::to_value(r.state)?.as_str(),serde_json::to_string(&body)?,r.due_at.map(|dt|dt.timestamp_millis())])?;
    super::request_confirmation::record_revision(tx, r)?;
    if let Some(occurrence) = &r.occurrence {
        if matches!(
            r.state,
            RequestState::Completed | RequestState::Declined | RequestState::Cancelled
        ) {
            Store::prune_closed_in(tx, &r.assistant_id, &occurrence.schedule_id)?;
        }
    }
    Ok(())
}
pub(super) fn notice(tx: &Transaction<'_>, r: &DirectorRequest, recipient: &str) -> Result<()> {
    let id = format!("{}-{}", r.id, r.revision);
    let (message, data) = super::request_notice::freeze(tx, r)?;
    insert_notice(tx, &id, recipient, &message)?;
    tx.execute(
        "INSERT INTO pa_notice_data(notice,body) VALUES(?1,?2)",
        params![id, serde_json::to_string(&data)?],
    )?;
    super::communications::admitted_local_request(tx, r, recipient)?;
    Ok(())
}

pub(super) fn notice_update(
    tx: &Transaction<'_>,
    r: &DirectorRequest,
    recipient: &str,
    message: &str,
) -> Result<()> {
    insert_notice(tx, &super::request_notice::update_notice_id(&r.id, r.revision), recipient, message)
}

fn insert_notice(tx: &Transaction<'_>, id: &str, recipient: &str, message: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO pa_notices(id,recipient,message,retry_at) VALUES(?1,?2,?3,?4)",
        params![
            id,
            recipient,
            message,
            chrono::Utc::now().timestamp()
        ],
    )?;
    Ok(())
}
pub(super) fn updated(r: &mut DirectorRequest, state: RequestState, note: Option<&str>) {
    super::request_staleness::clear(r);
    r.revision += 1;
    r.state = state;
    r.detail = note.map(str::to_owned);
    r.updated_at = crate::management::instance::now_utc();
}
pub(super) fn enqueue(tx: &Transaction<'_>, r: &DirectorRequest, recipient: &str) -> Result<()> {
    save(tx, r)?;
    tx.execute("UPDATE pa_requests SET admission_seq=(SELECT coalesce(max(admission_seq),0)+1 FROM pa_requests) WHERE id=?1",[&r.id])?;
    notice(tx, r, recipient)
}

fn draft_request(row: &Assistant, draft: &Draft, seat: &Seat, automatic: bool) -> DirectorRequest {
    DirectorRequest {
        id: id("dr"),
        assistant_id: row.id.clone(),
        project_id: draft.project_id.clone(),
        project_ref: Some(row.config.project_ref(&draft.project_id)),
        due_at: draft.due_at,
        occurrence: None,
        outcome: draft.outcome.clone(),
        constraints: draft.constraints.clone(),
        acceptance_criteria: draft.acceptance_criteria.clone(),
        evidence_to_return: draft.evidence_to_return.clone(),
        source_ref: draft.source_ref.clone(),
        needs_owner: Some(draft.needs_owner == Some(true)),
        confirmation: None,
        director: seat.clone(),
        assistant_revision: row.revision,
        state: if automatic {RequestState::Queued}else{RequestState::AwaitingOwner},
        revision: 1,
        updated_at: crate::management::instance::now_utc(),
        detail: None,
        report_outcome: None,
        reported_at: None,
        verification: None,
        stop_requested: None,
        stop_receipt: None,
        waiting_on: None,
        next_check_at: None,
        stale_since: None,
        report_overdue: false,
        not_picked_up: false,
        followup_resumed_at: None,
        ever_accepted: Some(false),
    }
}

impl Store {
    pub fn verify_request(
        &self, caller: &str, request: &str, action: &str, revision: u64,
        check: &super::request_results::VerificationInput,
    ) -> Result<DirectorRequest> {
        check.validate()?;
        self.guarded_action(caller,action,"verifyRequest",&(request,revision,check),
            |tx| {
                let row=Self::by_session(tx,caller)?;
                row.require_active()?;
                let request=load(tx,request)?;
                require(request.assistant_id==row.id,"request_not_found")?;
                row.scoped(&request.project_id)
            },|tx| {
                let mut request=load(tx,request)?;
                require(request.revision==revision,"revision_conflict")?;
                require(request.state==RequestState::Completed,"invalid_transition")?;
                request.verification=Some(super::request_results::Verification {
                    check:check.clone(), checked_at:chrono::Utc::now(), checked_by:caller.into(),
                });
                let detail=request.detail.clone();
                updated(&mut request,RequestState::Completed,detail.as_deref());
                save(tx,&request)?;
                Ok((request.assistant_id.clone(),request.clone(),json!({"requestId":request.id,"verification":request.verification})))
            })
    }

    /// CAS a bounded page without advancing work progress, admission or notices.
    pub(crate) fn mark_request_stale_page(
        &self, after: i64, limit: usize, now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(usize, Option<i64>)> {
        require(after >= 0 && (1..=100).contains(&limit), "invalid_limit")?;
        let conn = self.connection()?;
        conn.create_scalar_function("cutex_pa_followup_time_valid",1,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8 | rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC,
            |context| Ok(context.get_raw(0).as_str().ok().is_some_and(|value|chrono::DateTime::parse_from_rfc3339(value).is_ok())))?;
        let mut rows = {
            let mut statement = conn.prepare("SELECT seq,id,body FROM pa_requests WHERE state IN ('queued','accepted')
                AND director IS NOT NULL AND json_extract(body,'$.detail') IS NOT ?3
                AND json_extract(body,'$.staleSince') IS NULL AND cutex_pa_followup_time_valid(json_extract(body,'$.updatedAt'))
                AND seq>?1 ORDER BY seq LIMIT ?2")?;
            let page = statement.query_map(params![after, limit as i64 + 1, super::lifecycle::REQUEST_HOLD], |row| {
                Ok((row.get::<_,i64>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?))
            })?.collect::<rusqlite::Result<Vec<_>>>()?;
            page
        };
        let more = rows.len() > limit;
        rows.truncate(limit);
        let next = if more { rows.last().map(|row| row.0) } else { None };
        let mut count = 0;
        for (_, id, body) in rows {
            let request: DirectorRequest = serde_json::from_str(&body)?;
            let Some(marker) = super::request_staleness::marker(&request, now) else { continue; };
            // Preserve unknown fields and reject any intervening edit/progress.
            count += conn.execute("UPDATE pa_requests SET body=json_set(body,'$.staleSince',?1,
                '$.reportOverdue',json(?2),'$.notPickedUp',json(?3)) WHERE id=?4 AND body=?5 AND director IS NOT NULL AND state IN ('queued','accepted')",
                params![marker.since.to_rfc3339(),if marker.report_overdue {"true"}else{"false"},
                    if marker.report_overdue {"false"}else{"true"},id,body])?;
        }
        Ok((count, next))
    }

    pub fn prepare(
        &self,
        caller: &str,
        action: &str,
        draft: &Draft,
        seat: &Seat,
    ) -> Result<DirectorRequest> {
        self.prepare_with_home_scope(caller, action, draft, seat, None)
    }

    pub(super) fn prepare_with_home_scope(
        &self, caller: &str, action: &str, draft: &Draft, seat: &Seat,
        scope: Option<&super::project_rules::HomeWriteScope>,
    ) -> Result<DirectorRequest> {
        draft.validate()?;
        let authority = |tx: &rusqlite::Transaction<'_>, row: &Assistant| {
            if let Some(scope) = scope {
                let (role, stamp) = scope.authorize(tx, row, &draft.project_id)?;
                Ok((role, Some(stamp)))
            } else {
                row.requestable(&draft.project_id)?;
                Ok((phase1::role(row, &draft.project_id), None))
            }
        };
        self.guarded_action(
            caller, action, "prepare", draft,
            |tx| authority(tx, &Self::by_session(tx, caller)?).map(|_| ()),
            |tx| {
                let row = Self::by_session(tx, caller)?;
                let (role, stamp) = authority(tx, &row)?;
                let automatic = role == phase1::Role::ConfirmForYou && draft.needs_owner != Some(true);
                if !automatic {require_open_slot(tx, &row.id)?;}
                let recipient=if automatic {Some(seat.session_id.as_deref().ok_or_else(||fault("director_missing"))?)} else {None};
                if let Some(to)=recipient {require_director_slot(tx,&row.id,to,None)?;}
                let mut r = draft_request(&row, draft, seat, automatic);
                if let Some(stamp) = stamp {
                    super::project_scope::save_state(tx, &format!("home-write:{}", r.id), &stamp)?;
                }
                if let Some(to)=recipient {
                    r.confirmation=Some(super::request_notice::Confirmation::at_admission(
                        &r, super::request_notice::ConfirmedBy::Rule, None));
                    enqueue(tx,&r,to)?;
                }else{save(tx,&r)?;}
                Ok((row.id, r.clone(), json!({"requestId":r.id,"ownerDelegated":automatic,"scopeRulesRevision":row.scope_rules.as_ref().map_or(0,|s|s.revision)})))
            },
        )
    }
    pub fn request(&self, id: &str) -> Result<DirectorRequest> {
        load(&self.connection()?, id)
    }

    pub(super) fn queue_created_project_task(
        &self,
        proposal: &super::project_admin::creation::Proposal,
        outbox: &crate::agent_management::CreationOutbox,
        action: &str,
        task: &str,
    ) -> Result<DirectorRequest> {
        bounded(task, MAX_OUTCOME_BYTES)?;
        let seat = Seat {session_id:Some(outbox.director_session.as_str().into()),epoch:outbox.director_epoch};
        let draft = Draft {
            start_director: Some(false), needs_owner:Some(false), project_id:outbox.project_id.as_str().into(),
            outcome:task.into(), constraints:String::new(), acceptance_criteria:None, evidence_to_return:None,
            source_ref:format!("project-creation:{}",outbox.action_id.as_str()), due_at:None,
        };
        let who = if proposal.decision.as_ref().is_some_and(|value| value.decided_by.by == "owner-setting") {
            super::request_notice::ConfirmedBy::Rule
        } else { super::request_notice::ConfirmedBy::Owner };
        self.action(proposal.session_id().as_str(), action, "projectCreationFirstTask", &(&draft, &seat), |tx| {
            let row = proposal.published_actor_in(tx)?;
            require_director_slot(tx, &row.id, outbox.director_session.as_str(), None)?;
            let mut request = draft_request(&row, &draft, &seat, true);
            request.confirmation = Some(super::request_notice::Confirmation::at_admission(&request, who, None));
            enqueue(tx, &request, outbox.director_session.as_str())?;
            Ok((row.id, request.clone(), json!({"requestId":request.id,"projectCreationAction":outbox.action_id})))
        })
    }
    pub fn confirm(
        &self,
        actor: &str,
        assistant: &str,
        request: &str,
        action: &str,
        revision: u64,
        assistant_revision: u64,
        reviewed: &Seat,
        current: &Seat,
    ) -> Result<DirectorRequest> {
        self.confirm_with_scope(actor, assistant, request, action, revision, assistant_revision, reviewed, current, None)
    }
    pub(crate) fn confirm_with_scope(
        &self,
        actor: &str,
        assistant: &str,
        request: &str,
        action: &str,
        revision: u64,
        assistant_revision: u64,
        reviewed: &Seat,
        current: &Seat,
        scope: Option<&super::project_rules::HomeWriteScope>,
    ) -> Result<DirectorRequest> {
        self.action(
            actor,
            action,
            "confirm",
            &(assistant, request, revision, assistant_revision, reviewed),
            |tx| {
                if actor != "owner" {
                    let current = load(tx, request)?;
                    require(current.assistant_id == assistant, "request_not_found")?;
                    require(current.revision == revision, "revision_conflict")?;
                    Self::read(tx, assistant)?.requestable(&current.project_id)?;
                    return Err(fault("project_confirmation_required"));
                }
                let (prior, confirmed) = super::self_local::confirm_request_in(
                    tx,
                    assistant,
                    request,
                    revision,
                    assistant_revision,
                    reviewed,
                    current,
                    scope,
                )?;
                let audit = json!({"requestId":confirmed.id,"before":prior,"after":confirmed});
                Ok((assistant.into(), confirmed, audit))
            },
        )
    }
    pub(super) fn occurrence_receipt(&self, run: &crate::schedules::Run) -> Result<Option<String>> {
        let id = format!("dr-{}", run.id);
        Ok(self
            .connection()?
            .query_row("SELECT id FROM pa_requests WHERE id=?1", [id], |r| r.get(0))
            .optional()?)
    }
    pub(super) fn admit_occurrence(
        &self,
        run: &crate::schedules::Run,
        template: &recurring::Template,
        current: &Seat,
    ) -> Result<String> {
        let occurrence = recurring::Occurrence::for_run(run, template);
        self.action(
            "scheduler",
            &run.id,
            "scheduledRequest",
            &(&occurrence, template),
            |tx| {
                let request_id = format!("dr-{}", run.id);
                let exists: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pa_requests WHERE id=?1)",
                    [&request_id],
                    |r| r.get(0),
                )?;
                if exists {
                    let receipt = json!({"requestId":request_id,"occurrence":occurrence});
                    return Ok((template.assistant_id.clone(), request_id, receipt));
                }
                let row = Self::read(tx, &template.assistant_id)?;
                require(
                    template.project_ref.instance_id == row.config.home_instance_id,
                    "destination_scope_required",
                )?;
                row.requestable(&template.project_ref.project_id)?;
                require(
                    row.current_scope(
                        &template.project_ref.project_id,
                        template.assistant_revision,
                    ) && row.session_id.as_deref() == Some(&run.target_session_id),
                    "confirmation_stale",
                )?;
                require(template.confirmed_seat == *current, "director_changed")?;
                let recipient = current
                    .session_id
                    .as_deref()
                    .ok_or_else(|| fault("director_missing"))?;
                let request = DirectorRequest {
                    id: request_id,
                    assistant_id: row.id.clone(),
                    project_id: template.project_ref.project_id.clone(),
                    project_ref: Some(template.project_ref.clone()),
                    outcome: template.task.description().into(),
                    constraints: "Read-only coordination report.".into(),
                    acceptance_criteria: None,
                    evidence_to_return: None,
                    source_ref: run.schedule_id.clone(),
                    needs_owner: Some(false),
                    confirmation: None,
                    director: current.clone(),
                    assistant_revision: row.revision,
                    state: RequestState::Queued,
                    revision: 1,
                    updated_at: crate::management::instance::now_utc(),
                    detail: None,
                    report_outcome: None,
                    reported_at: None,
                    verification: None,
                    stop_requested: None,
                    stop_receipt: None,
                    waiting_on: None,
                    next_check_at: None,
                    stale_since: None,
                    report_overdue: false,
                    not_picked_up: false,
                    followup_resumed_at: None,
                    ever_accepted: Some(false),
                    due_at: Some(run.scheduled_at),
                    occurrence: Some(occurrence.clone()),
                };
                enqueue(tx, &request, recipient)?;
                let audit = json!({"requestId":request.id,"occurrence":occurrence,
                "projectRef":template.project_ref,"confirmedSeat":current});
                Ok((row.id, request.id, audit))
            },
        )
    }
    pub fn cancel(
        &self,
        actor: &str,
        assistant: &str,
        request: &str,
        action: &str,
        revision: u64,
    ) -> Result<DirectorRequest> {
        let prior=self.request(request)?;
        if super::request_stop::needs_handshake(&prior) {
            super::host::with_directory(|directory| {
                let current=super::host::seat(directory,&prior.project_id)?;
                self.cancel_at_seat(actor,assistant,request,action,revision,Some(&current))
            })
        } else { self.cancel_at_seat(actor,assistant,request,action,revision,None) }
    }
    pub fn respond(
        &self,
        caller: &str,
        request: &str,
        action: &str,
        revision: u64,
        response: Response,
        note: &str,
        current: &Seat,
    ) -> Result<DirectorRequest> {
        self.respond_with_outcome(caller,request,action,revision,response,note,current,None)
    }

    pub fn respond_with_outcome(
        &self, caller: &str, request: &str, action: &str, revision: u64,
        response: Response, note: &str, current: &Seat,
        report_outcome: Option<super::request_results::ReportOutcome>,
    ) -> Result<DirectorRequest> {
        self.respond_with_labels(caller, request, action, revision, response, note, current,
            report_outcome, super::request_notice::UpdateLabels::default())
    }

    pub(super) fn respond_with_labels(
        &self,
        caller: &str,
        request: &str,
        action: &str,
        revision: u64,
        response: Response,
        note: &str,
        current: &Seat,
        report_outcome: Option<super::request_results::ReportOutcome>,
        labels: super::request_notice::UpdateLabels<'_>,
    ) -> Result<DirectorRequest> {
        self.respond_with_scope(caller, request, action, revision, response, note, current, report_outcome, labels, None)
    }

    pub(super) fn respond_with_scope(
        &self,
        caller: &str,
        request: &str,
        action: &str,
        revision: u64,
        response: Response,
        note: &str,
        current: &Seat,
        report_outcome: Option<super::request_results::ReportOutcome>,
        labels: super::request_notice::UpdateLabels<'_>,
        scope: Option<&super::project_rules::HomeWriteScope>,
    ) -> Result<DirectorRequest> {
        require(report_outcome.is_none() || response == Response::Report,"invalid_arguments")?;
        let prior = self.request(request)?;
        require(
            current.session_id.as_deref() == Some(caller) && prior.director == *current,
            "director_changed",
        )?;
        require(
            note.len() <= 8192 && (response == Response::Accept || !note.trim().is_empty()),
            "invalid_text",
        )?;
        // Keep the legacy receipt digest byte-for-byte when the optional result
        // is absent; a report reply must not silently become a success.
        let identity = match report_outcome {
            None => json!([request,revision,response,note]),
            Some(outcome) => json!([request,revision,response,note,outcome]),
        };
        self.guarded_action(caller, action, "directorResponse", &identity,
          |tx| {
            let r = load(tx, request)?;
            require(r.director == *current, "director_changed")?;
            let row = Self::read(tx, &r.assistant_id)?;
            // A project may finish work it already accepted. Future admissions
            // still require current assistant scope and confirmation.
            if !matches!(r.state, RequestState::Accepted | RequestState::Completed) {
                super::project_rules::HomeWriteScope::recheck(tx, &row, &r, scope)?;
                // Scope-rule saves advance this revision too: a queued
                // delegated confirmation cannot survive a role downgrade.
                require(row.request_revision_current(&r), "confirmation_stale")?;
            }
            Ok(())
          }, |tx| {
            let mut r = load(tx,request)?;
            let row = Self::read(tx,&r.assistant_id)?;
            require(r.revision == revision, "revision_conflict")?;
            let next=response.transition(r.state)?;
            require(r.stop_requested.is_none() || response != Response::Accept,"invalid_transition")?;
            if response == Response::Accept { r.ever_accepted=Some(true); }
            if response == Response::Report {
                r.report_outcome = report_outcome;
                r.verification = None;
            }
            if next == RequestState::Clarification {
                require_open_slot(tx, &row.id)?;
            }
            updated(&mut r,next,Some(note));
            if response == Response::Report { r.reported_at = Some(chrono::Utc::now()); }
            save(tx,&r)?;
            if row.scoped(&r.project_id).is_ok() {
                let recipient = row.session_id.as_deref().ok_or_else(||fault("assistant_disabled"))?;
                let message = super::request_notice::freeze_update(
                    &r, Some(caller), recipient, super::request_notice::UpdateKind::Response { response },
                    note, labels,
                )?;
                notice_update(tx, &r, recipient, &message)?;
            }
            let mut audit=json!({"requestId":r.id,"response":response,"detail":note});
            if let Some(outcome)=report_outcome { audit["reportOutcome"]=json!(outcome); }
            Ok((r.assistant_id.clone(),r.clone(),audit))
        })
    }
    /// A clarification or stale destination creates a fresh owner decision. The
    /// original outcome stays in the audit history and the old inbox entry closes.
    pub fn revise(
        &self,
        caller: &str,
        request: &str,
        action: &str,
        revision: u64,
        draft: &Draft,
        seat: &Seat,
    ) -> Result<DirectorRequest> {
        self.revise_with_scope(caller, request, action, revision, draft, seat, None)
    }

    pub(super) fn revise_with_scope(
        &self,
        caller: &str,
        request: &str,
        action: &str,
        revision: u64,
        draft: &Draft,
        seat: &Seat,
        scope: Option<&super::project_rules::HomeWriteScope>,
    ) -> Result<DirectorRequest> {
        draft.validate()?;
        let authorize = |tx: &rusqlite::Transaction<'_>, row: &Assistant| -> Result<phase1::Role> {
            let r = load(tx, request)?;
            require(r.assistant_id == row.id, "request_not_found")?;
            require(r.project_id == draft.project_id, "project_mismatch")?;
            super::project_rules::HomeWriteScope::recheck(tx, row, &r, scope)?;
            match scope {
                Some(scope) => scope.authorize(tx, row, &draft.project_id).map(|(role, _)| role),
                None => Ok(phase1::role(row, &draft.project_id)),
            }
        };
        self.guarded_action(
            caller,
            action,
            "revise",
            &(request, revision, draft),
            |tx| authorize(tx, &Self::by_session(tx, caller)?).map(|_| ()),
            |tx| {
                let row = Self::by_session(tx, caller)?;
                let role = authorize(tx, &row)?;
                let mut r = load(tx, request)?;
                require(r.assistant_id == row.id, "request_not_found")?;
                require(r.revision == revision, "revision_conflict")?;
                require(r.stop_requested.is_none() || r.stop_receipt.is_some(),"request_stop_pending")?;
                require(r.project_id == draft.project_id, "project_mismatch")?;
                let stale = r.director != *seat || !row.request_revision_current(&r);
                require(
                    matches!(
                        r.state,
                        RequestState::AwaitingOwner | RequestState::Clarification
                    ) || (r.state == RequestState::Queued && stale),
                    "invalid_transition",
                )?;
                if r.state == RequestState::Queued {
                    require_open_slot(tx, &row.id)?;
                }
                let prior = r.clone();
                r.outcome = draft.outcome.clone();
                r.constraints = draft.constraints.clone();
                r.acceptance_criteria = draft.acceptance_criteria.clone();
                r.evidence_to_return = draft.evidence_to_return.clone();
                r.report_outcome = None;
                r.reported_at = None;
                r.verification = None;
                r.source_ref = draft.source_ref.clone();
                r.needs_owner = Some(r.needs_owner.unwrap_or(false) || draft.needs_owner == Some(true));
                r.due_at = draft.due_at;
                r.director = seat.clone();
                r.assistant_revision = row.revision;
                let automatic=role==phase1::Role::ConfirmForYou && r.needs_owner==Some(false);
                updated(&mut r, if automatic {RequestState::Queued}else{RequestState::AwaitingOwner}, None);
                // A changed body requires a fresh confirmation; never carry an
                // earlier Owner message forward to this new revision.
                r.confirmation = if automatic {
                    Some(super::request_notice::Confirmation::at_admission(
                        &r, super::request_notice::ConfirmedBy::Rule, None))
                } else { None };
                if automatic {
                    let to=seat.session_id.as_deref().ok_or_else(||fault("director_missing"))?;
                    require_director_slot(tx,&row.id,to,Some(&r.id))?;
                    enqueue(tx,&r,to)?;
                }else{save(tx,&r)?;}
                Ok((
                    row.id,
                    r.clone(),
                    json!({"requestId":r.id,"before":prior,"after":r,"ownerDelegated":automatic,"scopeRulesRevision":row.scope_rules.as_ref().map_or(0,|s|s.revision)}),
                ))
            },
        )
    }
    pub fn requests(
        &self,
        assistant: Option<&str>,
        director: Option<&str>,
        after: i64,
        limit: usize,
    ) -> Result<Vec<(i64, DirectorRequest)>> {
        require(assistant.is_some() ^ director.is_some(), "invalid_scope")?;
        require((1..=100).contains(&limit), "invalid_limit")?;
        let (sql, filter) = if let Some(id) = assistant {
            ("SELECT seq,body FROM pa_requests WHERE assistant=?1 AND seq>?2 ORDER BY seq LIMIT ?3",id)
        } else {
            (DIRECTOR_REQUESTS, director.unwrap_or_default())
        };
        let mut rows = request_page(&self.connection()?, sql, filter, after, limit)?;
        if director.is_some() {
            for (_, request) in &mut rows { super::request_staleness::clear(request); }
        }
        Ok(rows)
    }
    pub(super) fn due_requests(
        &self,
        row: &Assistant,
        start: i64,
        end: i64,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<DirectorRequest>, Option<String>)> {
        let (ms, seq) = match after {
            None => (i64::MIN, 0i64),
            Some(cursor) => {
                let (a, b) = cursor
                    .split_once('|')
                    .ok_or_else(|| fault("invalid_cursor"))?;
                (
                    a.parse::<i64>().map_err(|_| fault("invalid_cursor"))?,
                    b.parse::<i64>().map_err(|_| fault("invalid_cursor"))?,
                )
            }
        };
        let conn = self.connection()?;
        let mut q=conn.prepare("SELECT due_ms,seq,body FROM pa_requests WHERE assistant=?1 AND due_ms>=?2 AND due_ms<?3
          AND (due_ms,seq)>(?4,?5) AND state NOT IN ('completed','declined','cancelled')
          AND json_extract(body,'$.projectRef.instanceId')=?6 AND project IN (SELECT value FROM json_each(?7)) ORDER BY due_ms,seq LIMIT ?8")?;
        let mut rows = q.query(params![
            row.id,
            start,
            end,
            ms,
            seq,
            row.config.home_instance_id,
            serde_json::to_string(&row.config.project_ids)?,
            limit as i64 + 1
        ])?;
        let mut items = Vec::new();
        let mut last = String::new();
        while let Some(r) = rows.next()? {
            if items.len() == limit {
                return Ok((items, Some(last)));
            }
            last = format!("{}|{}", r.get::<_, i64>(0)?, r.get::<_, i64>(1)?);
            items.push(serde_json::from_str(&r.get::<_, String>(2)?)?);
        }
        Ok((items, None))
    }

    pub(super) fn director_scope_page(&self, director: &str, after: i64, limit: usize)
        -> Result<std::collections::BTreeMap<String, super::project_rules::HomeWriteScope>> {
        require((1..=100).contains(&limit), "invalid_limit")?;
        let rows = request_page(&self.connection()?, DIRECTOR_REQUESTS, director, after, limit)?;
        let mut scopes = std::collections::BTreeMap::new();
        for (_, r) in rows {
            if r.stop_requested.is_some() || matches!(r.state, RequestState::Accepted | RequestState::Completed) { continue; }
            // A disconnected catalog hides only requests that depend on it.
            if let Ok(Some(scope)) = super::project_rules::HomeWriteScope::for_request(self, &r) {
                scopes.insert(r.id, scope);
            }
        }
        Ok(scopes)
    }

    pub(super) fn director_inbox(
        &self,
        director: &str,
        after: i64,
        limit: usize,
        holds_seat: impl Fn(&DirectorRequest) -> bool,
    ) -> Result<(Vec<DirectorInboxItem>, Option<i64>)> {
        self.director_inbox_with_scopes(director, after, limit, &Default::default(), holds_seat)
    }

    pub(super) fn director_inbox_with_scopes(
        &self,
        director: &str,
        after: i64,
        limit: usize,
        scopes: &std::collections::BTreeMap<String, super::project_rules::HomeWriteScope>,
        holds_seat: impl Fn(&DirectorRequest) -> bool,
    ) -> Result<(Vec<DirectorInboxItem>, Option<i64>)> {
        require((1..=100).contains(&limit), "invalid_limit")?;
        let mut conn = self.connection()?;
        let tx = conn.transaction()?;
        let rows = request_page(&tx, DIRECTOR_REQUESTS, director, after, limit)?;
        let cursor = rows.last().map(|(seq, _)| *seq);
        let mut items = Vec::new();
        for (_, mut request) in rows {
            let source = Self::read(&tx, &request.assistant_id)?;
            let admitted = request.stop_requested.as_ref().and_then(|stop|stop.recipient.as_ref()).is_some_and(|seat|seat.session_id.as_deref()==Some(director)) || matches!(
                request.state,
                RequestState::Accepted | RequestState::Completed
            );
            let in_scope = admitted
                || (source.request_revision_current(&request)
                    && super::project_rules::HomeWriteScope::recheck(&tx, &source, &request, scopes.get(&request.id)).is_ok());
            if !holds_seat(&request) || !in_scope {
                continue;
            }
            let clarification_full =
                matches!(request.state, RequestState::Queued | RequestState::Accepted)
                    && open_requests_full(&tx, &request.assistant_id)?;
            super::request_staleness::clear(&mut request);
            items.push(DirectorInboxItem {
                stop_only: request.stop_requested.as_ref().and_then(|stop|stop.recipient.as_ref()).is_some_and(|seat|*seat!=request.director && seat.session_id.as_deref()==Some(director)),
                request,
                clarification_full,
            });
        }
        tx.commit()?;
        Ok((items, cursor))
    }
    pub fn memory_write(
        &self,
        session: &str,
        action: &str,
        key: &str,
        revision: u64,
        content: &str,
        source: &str,
    ) -> Result<Value> {
        self.for_session(session)?.require_active()?;
        bounded(key, 160)?;
        bounded(content, 8192)?;
        bounded(source, 256)?;
        self.guarded_action(
            session,
            action,
            "memoryWrite",
            &(key, revision, content, source),
            |tx| Self::by_session(tx, session)?.require_active(),
            |tx| {
                let row = Self::by_session(tx, session)?;
                let reply =
                    super::self_local::memory_write_in(tx, &row.id, key, revision, content, source)?;
                Ok((row.id, reply.clone(), reply))
            },
        )
    }
    pub fn memory(
        &self,
        session: &str,
        query: &str,
        after: &str,
        limit: usize,
    ) -> Result<Vec<Value>> {
        require(
            (1..=100).contains(&limit) && query.len() <= 256,
            "invalid_limit",
        )?;
        let conn = self.connection()?;
        let row = Self::by_session(&conn, session)?;
        row.require_active()?;
        Self::note_page(&conn, &row.id, query, after, limit)
    }
    pub(super) fn note_page(
        conn: &Connection,
        assistant: &str,
        query: &str,
        after: &str,
        limit: usize,
    ) -> Result<Vec<Value>> {
        let mut q = conn.prepare(
            "SELECT key,revision,content,source FROM pa_memory WHERE assistant=?1 AND key>?2
            AND (instr(key,?3)>0 OR instr(content,?3)>0) ORDER BY key LIMIT ?4",
        )?;
        let rows = q.query_map(params![assistant, after, query, limit as i64], |r| {
            Ok(
                json!({"key":r.get::<_,String>(0)?, "revision":r.get::<_,i64>(1)?,
                "content":r.get::<_,String>(2)?, "sourceRef":r.get::<_,String>(3)?}),
            )
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
}
