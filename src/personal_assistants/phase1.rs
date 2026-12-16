//! Owner scope rules and daily briefs, using the existing PA transaction and alarm outbox.
use super::*;
use chrono::{DateTime, Duration, Local, NaiveTime, TimeZone, Utc};
use serde_json::{json, Value};

pub const SCOPE_FEATURE: &str = "personal-assistants-scope-rules-v1";
pub const BRIEF_FEATURE: &str = "personal-assistants-brief-v1";
pub const REMINDER_FEATURE: &str = "personal-assistants-reminders-write-v1";
pub const BRIEF_OWNER: &str = "personal-assistant-briefs";
#[cfg(test)]
#[path="brief_health_tests.rs"]
mod health_tests;

pub(super) fn validated_brief_times(times: &[String], timezone: Option<&str>) -> Result<Vec<String>> {
    require(times.len() <= 24, "invalid_times")?;
    for time in times {
        require(time.len() == 5 && NaiveTime::parse_from_str(time, "%H:%M").is_ok(), "invalid_times")?;
    }
    if let Some(zone) = timezone {
        require(zone.len() <= 128 && zone.parse::<chrono_tz::Tz>().is_ok(), "invalid_timezone")?;
    }
    let mut sorted = times.to_vec();
    sorted.sort(); sorted.dedup();
    Ok(sorted)
}

pub(super) fn apply_brief_schedule(
    tx: &rusqlite::Transaction<'_>, row: &mut Assistant, expected_revision: u64,
    sorted_times: Vec<String>, timezone: Option<&str>, now: DateTime<Utc>,
) -> Result<Value> {
    let mut state = row.brief.clone().unwrap_or_default();
    require(state.revision == expected_revision, "revision_conflict")?;
    state.revision = super::recurring_source::allocate_brief_revision(tx,&row.id,state.revision)?;
    state.times = sorted_times;
    state.timezone = timezone.map(str::to_owned);
    state.cursor = Some(now);
    state.pending = None;
    state.stale = false;
    row.brief = Some(state);
    Store::save(tx, row)?;
    let source=super::recurring_health::Source { key:format!("brief:{}",row.id),revision:row.brief.as_ref().unwrap().revision,session:row.session_id.clone().unwrap_or_default() };
    super::recurring_health::reset_configuration(tx,&source)?;
    brief_view_with_health(tx,row)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Role {
    Observe,
    #[default]
    Coordinate,
    ConfirmForYou,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum Scope {
    All,
    Group {
        #[serde(rename = "groupId")]
        group_id: String,
        name: String,
        members: Vec<ProjectRef>,
    },
    Host {
        #[serde(rename = "instanceId")]
        instance_id: String,
    },
    Project {
        r#ref: ProjectRef,
    },
}
impl Scope {
    fn rank(&self, reference: &ProjectRef) -> Option<u8> {
        match self {
            Self::All => Some(0),
            Self::Group { members, .. } if members.contains(reference) => Some(1),
            Self::Host { instance_id } if *instance_id == reference.instance_id => Some(2),
            Self::Project { r#ref } if r#ref == reference => Some(3),
            _ => None,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Rule {
    pub id: String,
    pub scope: Scope,
    pub role: Role,
    #[serde(default)]
    pub note: Option<String>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuleSet {
    pub revision: u64,
    pub rules: Vec<Rule>,
}

pub(super) fn winning_rule<'a>(rules: Option<&'a RuleSet>, reference: &ProjectRef) -> Option<&'a Rule> {
    let mut best: Option<(u8, &Rule)> = None;
    for rule in rules.into_iter().flat_map(|set| &set.rules) {
        let Some(rank) = rule.scope.rank(reference) else {
            continue;
        };
        if best.is_none_or(|(prior, selected)| {
            rank > prior || (rank == prior && rule.role < selected.role)
        }) {
            best = Some((rank, rule));
        }
    }
    best.map(|(_, rule)| rule)
}
pub fn role(row: &Assistant, project: &str) -> Role {
    if let Some(set) = &row.project_rules {
        return set.effective_roles.get(project).copied().unwrap_or(Role::Observe);
    }
    winning_rule(row.scope_rules.as_ref(), &row.config.project_ref(project)).map_or(Role::Coordinate, |r| r.role)
}
pub fn scope_view(row: &Assistant) -> Value {
    if let Some(unified) = &row.project_rules {
        let effective: Vec<_> = unified.effective_roles.iter().map(|(project, role)| {
            json!({"ref":row.config.project_ref(project),"role":role,"ruleId":null})
        }).collect();
        return json!({"revision":unified.revision,"rules":[],"effective":effective,"readOnly":true,"reason":"project_rules_upgrade_required"});
    }
    let set = row.scope_rules.clone().unwrap_or_default();
    let effective: Vec<_> = row.config.project_ids.iter().map(|id| {
        let reference = row.config.project_ref(id);
        let rule = winning_rule(row.scope_rules.as_ref(), &reference);
        json!({"ref":reference,"role":rule.map_or(Role::Coordinate, |r|r.role),"ruleId":rule.map(|r|&r.id)})
    }).collect();
    json!({"revision":set.revision,"rules":set.rules,"effective":effective})
}
pub(super) fn validate_rules(rules: &[Rule]) -> Result<()> {
    require(rules.len() <= 128, "scope_too_large")?;
    let mut ids = BTreeSet::new();
    for r in rules {
        bounded(&r.id, 100)?;
        require(ids.insert(&r.id), "duplicate_rule_id")?;
        require(
            r.note.as_ref().is_none_or(|n| n.len() <= 4096),
            "invalid_text",
        )?;
        let refs: &[ProjectRef] = match &r.scope {
            Scope::Group {
                group_id,
                name,
                members,
            } => {
                bounded(group_id, 100)?;
                bounded(name, 256)?;
                require(members.len() <= 256, "scope_too_large")?;
                members
            }
            Scope::Host { instance_id } => {
                bounded(instance_id, 100)?;
                &[]
            }
            Scope::Project { r#ref } => std::slice::from_ref(r#ref),
            Scope::All => &[],
        };
        for reference in refs {
            bounded(&reference.instance_id, 100)?;
            crate::agent_management::ProjectId::new(&reference.project_id)
                .map_err(|_| fault("invalid_project_id"))?;
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Brief {
    pub at: String,
    pub text: String,
    pub sources: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BriefRun {
    pub id: String,
    pub scheduled_at: DateTime<Utc>,
    pub queued: bool,
    #[serde(default)]
    pub next_attempt: Option<DateTime<Utc>>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BriefState {
    pub revision: u64,
    pub times: Vec<String>,
    pub timezone: Option<String>,
    pub latest: Option<Brief>,
    pub cursor: Option<DateTime<Utc>>,
    pub pending: Option<BriefRun>,
    /// A previous delivered run was superseded without a successful write.
    #[serde(default)]
    pub stale: bool,
}
pub fn brief_view(row: &Assistant) -> Value {
    let state = row.brief.clone().unwrap_or_default();
    let pending = state.pending.map(|run| json!({"runId":run.id,"scheduledAt":run.scheduled_at,"queued":run.queued}));
    json!({"revision":state.revision,"times":state.times,"timezone":state.timezone,"latest":state.latest,"pending":pending,"stale":state.stale})
}
pub fn brief_view_with_health(conn: &rusqlite::Connection, row: &Assistant) -> Result<Value> {
    let mut view=brief_view(row);
    view["health"]=json!(super::recurring_health::read(conn,&format!("brief:{}",row.id))?);
    view["lastSubmissionEvidence"]=json!(super::brief_submission::latest_evidence(conn,&row.id)?);
    if let Some(run)=row.brief.as_ref().and_then(|state|state.pending.as_ref()) {
        let meta=super::brief_submission::read(conn,&row.id,&run.id)?;
        view["pending"]["transientFailures"]=json!(meta.transient_failures);
        view["pending"]["submissionRefused"]=json!(meta.submission_refused);
        view["pending"]["receiptPending"]=json!(meta.receipt_pending);
        view["pending"]["submissionEvidence"]=json!(meta.submission_evidence);
    }
    Ok(view)
}
fn last_slot<T: TimeZone>(times: &[String], now: DateTime<Utc>, zone: &T) -> Option<DateTime<Utc>> {
    let today = now.with_timezone(zone).date_naive();
    // Yesterday is sufficient for the most recent daily slot, including a DST gap.
    (0..=2)
        .flat_map(|days| {
            let date = today.checked_sub_signed(Duration::days(days));
            times.iter().filter_map(move |time| {
                let wall = date?.and_time(NaiveTime::parse_from_str(time, "%H:%M").ok()?);
                (0..=180)
                    .find_map(|minute| {
                        zone.from_local_datetime(&(wall + Duration::minutes(minute)))
                            .earliest()
                    })
                    .map(|t| t.with_timezone(&Utc))
            })
        })
        .filter(|at| *at <= now)
        .max()
}
impl Store {
    pub fn brief_status(&self, id: &str) -> Result<Value> {
        brief_view_with_health(&self.connection()?,&self.get(id)?)
    }
    pub fn save_scope_rules(
        &self,
        id: &str,
        action: &str,
        revision: u64,
        rules: &[Rule],
    ) -> Result<Value> {
        validate_rules(rules)?;
        self.action(
            "owner",
            action,
            "scopeRules",
            &(id, revision, rules),
            |tx| {
                let before = Self::read(tx, id)?;
                let reply = super::self_local::scope_roles_in(tx, id, revision, rules)?;
                super::operation_notices::changed(|fact| crate::agent_bus::operation_notices::append(tx, fact), &before, &Self::read(tx, id)?, crate::agent_bus::operation_notices::Actor::Owner)?;
                Ok((id.into(), reply, json!({"rules":rules})))
            },
        )
    }
    pub fn save_brief_schedule(
        &self,
        id: &str,
        action: &str,
        revision: u64,
        times: &[String],
        timezone: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<Value> {
        let sorted = validated_brief_times(times, timezone)?;
        self.action(
            "owner",
            action,
            "briefSchedule",
            &(id, revision, times, timezone),
            |tx| {
                let mut row = Self::read(tx, id)?;
                let view = apply_brief_schedule(tx, &mut row, revision, sorted, timezone, now)?;
                Ok((
                    id.into(),
                    view,
                    json!({"times":times,"timezone":timezone}),
                ))
            },
        )
    }
    pub fn write_brief(
        &self,
        caller: &str,
        action: &str,
        run: &str,
        text: &str,
        sources: &[String],
        now: DateTime<Utc>,
    ) -> Result<Value> {
        bounded(text, 16 * 1024)?;
        require(
            sources.len() <= 32
                && sources
                    .iter()
                    .all(|s| !s.trim().is_empty() && s.len() <= 1024),
            "invalid_sources",
        )?;
        self.guarded_action(
            caller,
            action,
            "briefWrite",
            &(run, text, sources),
            |tx| Self::by_session(tx, caller)?.require_active(),
            |tx| {
                let mut row = Self::by_session(tx, caller)?;
                let state = row.brief.as_mut().ok_or_else(|| fault("brief_run_stale"))?;
                require(
                    !state.times.is_empty() && state.pending.as_ref().is_some_and(|p| p.id == run),
                    "brief_run_stale",
                )?;
                state.latest = Some(Brief {
                    at: now.to_rfc3339(),
                    text: text.into(),
                    sources: sources.to_vec(),
                });
                state.pending = None;
                state.stale = false;
                state.revision = state
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| fault("revision_conflict"))?;
                Self::save(tx, &row)?;
                Ok((row.id.clone(), brief_view_with_health(tx,&row)?, json!({"runId":run})))
            },
        )
    }
    /// Persist the newest missed slot first. Only one unacknowledged run exists.
    pub(super) fn due_brief(
        &self,
        id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<(String, BriefRun)>> {
        use rusqlite::TransactionBehavior;
        let mut conn = self.connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut row = Self::read(&tx, id)?;
        if !row.enabled || row.session_id.is_none() {
            return Ok(None);
        }
        let Some(state) = row.brief.as_mut().filter(|s| !s.times.is_empty()) else {
            return Ok(None);
        };
        let mut changed = false;
        {
            let due = match state.timezone.as_deref() {
                Some(zone) => last_slot(
                    &state.times,
                    now,
                    &zone
                        .parse::<chrono_tz::Tz>()
                        .map_err(|_| fault("invalid_timezone"))?,
                ),
                None => last_slot(&state.times, now, &Local),
            };
            if let Some(at) = due.filter(|at| state.cursor.is_some_and(|cursor| *at > cursor)) {
                // Latest-slot wins, even if a previous delivered turn never
                // called pa_brief_write. Older run IDs can no longer write.
                state.stale |= state.pending.as_ref().is_some_and(|run| run.queued);
                state.pending = Some(BriefRun {
                    id: super::recurring_source::brief_run_id(&tx,&row.id,state.revision,at.timestamp())?,
                    scheduled_at: at,
                    queued: false,
                    next_attempt: None,
                });
                state.cursor = Some(now);
                Self::save(&tx, &row)?;
                changed = true;
            }
        }
        let due = row
            .brief
            .as_ref()
            .and_then(|s| s.pending.as_ref())
            .filter(|p| !p.queued && p.next_attempt.is_none_or(|at| at <= now))
            .cloned()
            .map(|p| (row.session_id.clone().unwrap(), p));
        let due=match due {
            Some((session,run)) if !super::brief_submission::read(&tx,id,&run.id)?.submission_refused =>Some((session,run)),
            _=>None,
        };
        tx.commit()?;
        if changed { self.publish_brief_changed(id); }
        Ok(due)
    }
    pub(super) fn mark_brief_queued(&self, id: &str, run: &str) -> Result<()> {
        self.mark_brief_queued_with_evidence(id,run,Utc::now(),None)
    }
    fn mark_brief_queued_with_evidence(&self, id: &str, run: &str, now: DateTime<Utc>, bus_queued: Option<DateTime<Utc>>) -> Result<()> {
        use rusqlite::TransactionBehavior;
        let mut conn = self.connection()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut row = Self::read(&tx, id)?;
        let mut changed = false;
        let state=row.brief.as_mut();
        if let Some(state)=state.filter(|state|state.pending.as_ref().is_some_and(|pending|pending.id==run && !pending.queued)) {
            let pending=state.pending.as_mut().unwrap();
            pending.queued = true;
            let mut meta=super::brief_submission::read(&tx,id,run)?;
            let mut evidence=meta.submission_evidence.clone().unwrap_or_else(||super::recurring_health::SubmissionEvidence::attempted(now));
            evidence.alarm_recorded_at.get_or_insert(now);
            evidence.bus_queued_observed_at=bus_queued;
            let submitted_at=evidence.alarm_recorded_at.unwrap();
            meta.submission_evidence=Some(evidence);
            meta.receipt_pending=false;
            meta.submission_refused=false;
            super::brief_submission::save(&tx,id,run,&meta)?;
            let source=super::recurring_health::Source { key:format!("brief:{id}"),revision:state.revision,session:row.session_id.clone().ok_or_else(||fault("assistant_disabled"))? };
            super::recurring_health::submitted(&tx,&source,run,submitted_at)?;
            Self::save(&tx, &row)?;
            changed = true;
        }
        tx.commit()?;
        if changed { self.publish_brief_changed(id); }
        Ok(())
    }
    fn retry_brief(&self, id: &str, run: &str, now: DateTime<Utc>, stage: &str, error: &anyhow::Error) -> Result<()> {
        let mut conn = self.connection()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut row = Self::read(&tx, id)?;
        let Some(session)=row.session_id.clone() else { return Ok(()); };
        let mut changed=false;
        if let Some(state)=row.brief.as_mut().filter(|state|state.pending.as_ref().is_some_and(|p|p.id==run && !p.queued)) {
            let pending=state.pending.as_mut().unwrap();
            let mut meta=super::brief_submission::read(&tx,id,run)?;
            if meta.submission_refused { return Ok(()); }
            let held=super::recurring_health::held(error);
            let permanent=error.is::<crate::schedules::runtime::Unavailable>() || error.is::<Fault>();
            // The alarm is already durable. A failed local receipt write must
            // reconcile that side effect, never consume the submission budget.
            let reconciling=stage=="recordQueued" || meta.submission_evidence.as_ref().is_some_and(|e|e.alarm_recorded_at.is_some());
            if !held && !permanent && !reconciling { meta.transient_failures=meta.transient_failures.saturating_add(1); }
            meta.submission_refused=!held && !reconciling && (meta.transient_failures>=super::recurring_health::MAX_TRANSIENT_FAILURES
                || permanent);
            let delay=30_i64 * (1_i64 << meta.transient_failures.saturating_sub(1).min(2));
            pending.next_attempt=Some(now+Duration::seconds(delay));
            let evidence=meta.submission_evidence.get_or_insert_with(||super::recurring_health::SubmissionEvidence::attempted(now));
            let source=super::recurring_health::Source{key:format!("brief:{id}"),revision:state.revision,session};
            if reconciling {
                evidence.alarm_recorded_at.get_or_insert(now);
                meta.receipt_pending=true;
                super::recurring_health::submitted(&tx,&source,run,evidence.alarm_recorded_at.unwrap())?;
            }
            meta.last_error=Some(error.to_string().chars().take(2048).collect());
            if meta.submission_refused {
                super::recurring_health::failed(&tx,&source,&super::recurring_health::cause(stage,error),&format!("{error:#}"),run,now)?;
            }
            super::brief_submission::save(&tx,id,run,&meta)?;
            Self::save(&tx, &row)?;
            changed=true;
        }
        tx.commit()?;
        if changed { self.publish_brief_changed(id); }
        Ok(())
    }
    pub fn create_reminder(
        &self,
        id: &str,
        action: &str,
        at: &str,
        message: &str,
    ) -> Result<Value> {
        bounded(message, 16 * 1024)?;
        DateTime::parse_from_rfc3339(at).map_err(|_| fault("invalid_date"))?;
        // Receipt lookup happens before checking future time: a late retry is safe.
        self.action(
            "owner",
            action,
            "reminderCreate",
            &(id, at, message),
            |tx| {
                let row = Self::read(tx, id)?;
                row.require_active()?;
                let caller = row.session_id.as_deref().unwrap();
                let alarm_id = format!(
                    "pa-owner-{}",
                    crate::approvals::request_digest(&json!([id, action]))
                );
                let result = crate::agent_bus::alarms::set(
                    caller,
                    crate::agent_bus::alarms::SetArgs {
                        alarm_id,
                        to: caller.into(),
                        message: message.into(),
                        at: Some(at.into()),
                        delay_seconds: None,
                    },
                )
                .map_err(|e| {
                    if e.to_string().contains("alarm time must be in the future") {
                        fault("invalid_date")
                    } else {
                        e
                    }
                })?;
                Ok((id.into(), json!({"alarmId":result["alarm_id"],"at":result["at"],"message":result["message"],"state":result["state"]}), json!({"at":at})))
            },
        )
    }
}

pub fn tick(
    store: &Store,
    now: DateTime<Utc>,
    online: impl Fn(&str, &str) -> Result<()>,
) -> Result<()> {
    if let Err(error)=super::recurring_health::deliver(&store.connection()?,now,super::recurring_health::send_owner_notice) {
        eprintln!("Personal Assistant brief health notification pending: {error:#}");
    }
    let mut after = String::new();
    loop {
        let rows = store.list(&after, 100)?;
        if rows.is_empty() {
            return Ok(());
        }
        after = rows.last().unwrap().id.clone();
        for row in rows {
            if !row.enabled || row.brief.as_ref().is_none_or(|s| s.times.is_empty()) {
                continue;
            }
            if let Some((session, run)) = store.due_brief(&row.id, now)? {
                let mut stage="runtimeOnline";
                let delivered = (|| -> Result<()> {
                    let meta=super::brief_submission::read(&store.connection()?,&row.id,&run.id)?;
                    if !meta.submission_evidence.as_ref().is_some_and(|e|e.alarm_recorded_at.is_some()) {
                        online(&session, &run.id)?;
                    }
                    let text=format!("Write the scheduled Personal Assistant brief for {}. Read pa_agenda_read, selected projects and pa_owner_notes_read, then save a concise sourced summary using pa_brief_write with runId {}. This is a scheduler reminder, not a new owner authorization. Do not confirm project actions unless the current scope role permits it.",run.scheduled_at.to_rfc3339(),run.id);
                    stage="alarmPersist";
                    let data = serde_json::json!({"kind":"paBrief", "code":"pa_brief",
                        "runId":run.id, "scheduledAt":run.scheduled_at.to_rfc3339()});
                    let alarm=crate::agent_bus::alarms::set_system_notice_with_data(
                        BRIEF_OWNER,
                        &run.id,
                        &session,
                        &text,
                        Some(&data),
                    )?;
                    stage="recordQueued";
                    store.mark_brief_queued_with_evidence(&row.id, &run.id,now,(alarm.state=="queued").then_some(now))
                })();
                if let Err(error) = delivered {
                    store.retry_brief(&row.id, &run.id, now,stage,&error)?;
                    eprintln!("Personal Assistant brief {} held: {error:#}", row.id);
                }
            }
        }
    }
}
/// Called under the alarm lock: use read-only PA state, never take a PA write lock.
pub(crate) fn alarm_enabled(alarm: &crate::agent_bus::alarms::Alarm) -> Result<bool> {
    let row = Store::by_session(&Store::read_only(&Store::default_root()?)?, &alarm.to)?;
    Ok(row.enabled
        && row.brief.as_ref().is_some_and(|s| {
            !s.times.is_empty() && s.pending.as_ref().is_some_and(|p| p.id == alarm.alarm_id)
        }))
}

/// Stopped-writer export. Retain all new PA state before making the old
/// Claude-only reader authoritative again. Old writers cannot retain these fields.
pub(crate) fn export_r298(home: &std::path::Path, displaced: &std::path::Path) -> Result<bool> {
    let root = home.join("runtime/personal-assistants");
    if !root.join(super::store::DB).try_exists()? {
        return Ok(false);
    }
    let store = Store::open(&root)?;
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let originals = {
        let mut query=tx.prepare("SELECT id FROM pa_assistants WHERE json_extract(body,'$.runtimePolicy') IS NOT NULL OR json_extract(body,'$.runtimeTransition') IS NOT NULL OR json_extract(body,'$.scopeRules') IS NOT NULL OR json_extract(body,'$.brief') IS NOT NULL ORDER BY id")?;
        let ids = query
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        ids.into_iter()
            .map(|id| Store::read(&tx, &id))
            .collect::<Result<Vec<_>>>()?
    };
    if originals.is_empty() {
        return Ok(false);
    }
    let snapshot = displaced.join("older-stores/r299-pa-runtime-policy.json");
    if snapshot.try_exists()? {
        require(
            serde_json::from_slice::<Vec<Assistant>>(&std::fs::read(&snapshot)?)? == originals,
            "rollback_snapshot_conflict",
        )?;
    } else {
        crate::config::atomic::write_private_pretty_json_atomic(
            &snapshot,
            &originals,
            "r299 PA runtime and phase1 snapshot",
        )?;
    }
    for original in &originals {
        let mut row = original.clone();
        // An old coordinator cannot implement observe. Narrow the legacy
        // selection instead of silently granting coordination on that project.
        row.config
            .project_ids
            .retain(|project| role(original, project) != Role::Observe);
        row.runtime_policy = None;
        row.runtime_transition = None;
        row.scope_rules = None;
        row.brief = None;
        row.revision = row
            .revision
            .checked_add(1)
            .ok_or_else(|| fault("revision_conflict"))?;
        row.track_scope_change(original);
        Store::save(&tx, &row)?;
    }
    tx.commit()?;
    Ok(true)
}
