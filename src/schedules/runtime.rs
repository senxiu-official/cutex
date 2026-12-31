use super::{message, Run, Store};
use anyhow::{ensure, Context};
use chrono::{DateTime, Local, Utc};

pub(crate) const REGISTRATION_BUSY_CAUSE: &str = "runtimeOnline:registration_busy";

#[derive(Debug)]
pub struct Paused;
impl std::fmt::Display for Paused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("target is paused; occurrence held")
    }
}
impl std::error::Error for Paused {}
#[derive(Debug)]
pub struct OwnerStopped;
impl std::fmt::Display for OwnerStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ownerStopped: explicit online is required; occurrence held")
    }
}
impl std::error::Error for OwnerStopped {}
#[derive(Debug)]
pub struct Unavailable(pub String);
impl std::fmt::Display for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Unavailable {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeOnlineFailure {
    RegistrationBusy,
    StartBusy,
    ConnectionTimeout,
    StartFailed,
    PermissionProfileMismatch,
    OwnerReviewRequired,
}

impl RuntimeOnlineFailure {
    pub const fn code(self) -> &'static str {
        match self {
            Self::RegistrationBusy => "registration_busy",
            Self::StartBusy => "runtime_start_busy",
            Self::ConnectionTimeout => "runtime_connection_timeout",
            Self::StartFailed => "runtime_start_failed",
            Self::PermissionProfileMismatch => "runtime_permission_profile_mismatch",
            Self::OwnerReviewRequired => "owner_start_required",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        [
            Self::RegistrationBusy,
            Self::StartBusy,
            Self::ConnectionTimeout,
            Self::StartFailed,
            Self::PermissionProfileMismatch,
            Self::OwnerReviewRequired,
        ]
        .into_iter()
        .find(|reason| reason.code() == code)
    }

    pub const fn retryable(self) -> bool {
        !matches!(self, Self::PermissionProfileMismatch | Self::OwnerReviewRequired)
    }

    pub fn from_error(error: &anyhow::Error) -> Option<Self> {
        use crate::app_server::client::AppServerClientError;
        use crate::http::client::HttpStatusError;
        if let Some(reason) = error.downcast_ref::<Self>() {
            return Some(*reason);
        }
        if error.is::<crate::app_server::startup::NativeStartupCapacity>() {
            return Some(Self::StartBusy);
        }
        if error.downcast_ref::<HttpStatusError>()
            .is_some_and(|status| status.status == 409 && status.code.as_deref() == Some(Self::RegistrationBusy.code()))
        {
            return Some(Self::RegistrationBusy);
        }
        if matches!(error.downcast_ref::<AppServerClientError>(), Some(AppServerClientError::Timeout { .. }))
            || error.downcast_ref::<std::io::Error>().is_some_and(|io| io.kind() == std::io::ErrorKind::TimedOut)
        {
            return Some(Self::ConnectionTimeout);
        }
        None
    }
}

impl std::fmt::Display for RuntimeOnlineFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}
impl std::error::Error for RuntimeOnlineFailure {}

pub trait Runtime {
    fn submit_template(&mut self, _store: &Store, _run: &Run) -> anyhow::Result<String> {
        anyhow::bail!("assistant template dispatch unavailable")
    }
    /// Fresh eligibility check; errors with Paused hold, Unavailable refuse.
    fn check(&mut self, run: &Run) -> anyhow::Result<()>;
    /// Idempotently verify/reconnect/start; the adapter must recheck pause at spawn.
    fn online(&mut self, run: &Run) -> anyhow::Result<()>;
    fn handoff(&mut self, run: &Run) -> anyhow::Result<String>;
    fn completed_at(&self) -> Option<DateTime<Utc>> {
        None
    }
    fn bus_queued_observed_at(&self) -> Option<DateTime<Utc>> { None }
}

pub fn tick<T: chrono::TimeZone>(
    store: &Store,
    now: DateTime<Utc>,
    zone: &T,
    runtime: &mut impl Runtime,
) -> anyhow::Result<usize> {
    let Some(_dispatch) = crate::maintenance::reserve_background_dispatch()? else {
        return Ok(0);
    };
    dispatch_due(store, now, zone, runtime)
}

fn dispatch_due<T: chrono::TimeZone>(
    store: &Store,
    now: DateTime<Utc>,
    zone: &T,
    runtime: &mut impl Runtime,
) -> anyhow::Result<usize> {
    let runs = store.claim(now, zone, 8)?;
    let count = runs.len();
    for run in runs {
        dispatch_run(store, &run, now, runtime, false)?;
    }
    Ok(count)
}

fn dispatch_run(
    store: &Store,
    run: &Run,
    now: DateTime<Utc>,
    runtime: &mut impl Runtime,
    already_online: bool,
) -> anyhow::Result<()> {
    let pa_owned = store.pa_owned_run(run)?;
    let mut stage = "targetCheck";
    let result = (|| {
        if crate::personal_assistants::lifecycle::holds_session_for_runtime_start(&run.target_session_id)? {
            return Err(Paused.into());
        }
        if run.assistant_template.is_some() {
            stage = "templateAdmission";
            return runtime.submit_template(store, run);
        }
        runtime.check(run)?;
        if !already_online {
            stage = "runtimeOnline";
            runtime.online(run)?;
            stage = "targetCheck";
            runtime.check(run)?;
        }
        stage = "alarmPersist";
        runtime.handoff(run)
    })();
    let completed = runtime.completed_at().unwrap_or(now);
    match result {
        Ok(message) => {
            store.finish_with_cause(run, "handedOff", None, Some(message), completed, None, runtime.bus_queued_observed_at())?;
        }
        Err(error) => {
            let held = if pa_owned {
                crate::personal_assistants::recurring_health::held(&error)
            } else {
                error.is::<Paused>() || error.is::<OwnerStopped>()
            };
            let outcome = if held {
                "held"
            } else if error.is::<CancelledTemplate>() {
                "cancelled"
            } else if error.is::<Unavailable>()
                || error.is::<crate::personal_assistants::Fault>()
                || RuntimeOnlineFailure::from_error(&error).is_some_and(|reason| !reason.retryable())
            {
                "refused"
            } else {
                "retrying"
            };
            let cause = crate::personal_assistants::recurring_health::cause(stage, &error);
            store.finish_with_cause(run, outcome, Some(format!("{error:#}")), None, completed, Some(&cause), None)?;
        }
    }
    Ok(())
}
#[derive(Debug)]
pub(crate) struct CancelledTemplate;
impl std::fmt::Display for CancelledTemplate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("schedule cancelled, paused, or superseded before admission")
    }
}
impl std::error::Error for CancelledTemplate {}

pub fn validate_target(target: &str) -> anyhow::Result<()> {
    // Schedule edits can call this with the schedule writer lock and an
    // open PA transaction. This validation uses the no-wait gate.
    if crate::personal_assistants::lifecycle::holds_session(target)? {
        return Err(Paused.into());
    }
    let record = crate::session::store::shared_session_row(target)?
        .ok_or_else(|| Unavailable("target agent is absent".into()))?;
    ensure!(
        !crate::agent_management::agent_execution_blocked(&record),
        Unavailable("target agent is archived".into())
    );
    ensure!(
        crate::runtime::lifecycle::cutex_session_host_is_local(
            &record.host_id,
            &crate::platform::host::current_host_name()
        ),
        Unavailable("target belongs to another host".into())
    );
    Ok(())
}
pub(crate) fn check_target(target: &str) -> anyhow::Result<()> {
    validate_target(target)?;
    let asks = crate::asks::store::AskStore::open_default()?;
    if asks.inspect(|state| state.owner_offline.contains(target))? {
        return Err(OwnerStopped.into());
    }
    if asks.inspect(|state| state.pauses.contains_key(target))? {
        return Err(Paused.into());
    }
    match crate::asks::pause_admission::gate(&asks, target)? {
        crate::asks::pause_admission::Gate::Open => Ok(()),
        crate::asks::pause_admission::Gate::Paused => Err(Paused.into()),
        crate::asks::pause_admission::Gate::Deferred => {
            Err(crate::asks::pause_admission::Deferred.into())
        }
    }
}
struct HostRuntime<F> {
    online: F,
    bus_queued: Option<DateTime<Utc>>,
}
impl<F: Fn(&str, &str) -> anyhow::Result<()>> Runtime for HostRuntime<F> {
    fn submit_template(&mut self, store: &Store, run: &Run) -> anyhow::Result<String> {
        crate::personal_assistants::recurring::dispatch(store, run, || self.check(run))
    }
    fn completed_at(&self) -> Option<DateTime<Utc>> {
        Some(Utc::now())
    }
    fn check(&mut self, run: &Run) -> anyhow::Result<()> {
        self.bus_queued=None;
        check_target(&run.target_session_id)
    }
    fn online(&mut self, run: &Run) -> anyhow::Result<()> {
        (self.online)(&run.target_session_id, &run.id).map_err(|error| {
            if error.chain().any(|cause| {
                cause.is::<crate::agent_management::AutomaticRuntimeStartOwnerStopped>()
                    || cause.to_string().starts_with("ownerStopped:")
            }) {
                OwnerStopped.into()
            } else {
                error
            }
        })
    }
    fn handoff(&mut self, run: &Run) -> anyhow::Result<String> {
        let alarm = message::handoff(run)?;
        self.bus_queued=(alarm.state=="queued").then(Utc::now);
        Ok(alarm.message_id)
    }
    fn bus_queued_observed_at(&self) -> Option<DateTime<Utc>> { self.bus_queued }
}
fn maintenance_tick(
    store: &Store,
    now: DateTime<Utc>,
    runtime: &mut impl Runtime,
    cursor: &mut i64,
) -> anyhow::Result<()> {
    use crate::maintenance::{inbox::{Input, Source}, Phase, Store as Maintenance};
    let Some(maintenance) = Maintenance::configured()? else { return Ok(()) };
    let Some((scan, op)) = maintenance.begin_source_scan()? else { return Ok(()) };
    store.plan_while_held(now, &Local)?;
    let mut after = 0;
    loop {
        let page = store.pending_occurrences(after)?;
        if page.is_empty() {
            break;
        }
        for (seq, run) in page {
            after = seq;
            let Some((source, recipient, payload)) = maintenance_destination(&run) else { continue };
            maintenance.hold_input(&Input {
                source,
                event_id: run.id,
                recipient,
                created_at: run.scheduled_at,
                due_at: Some(run.scheduled_at),
                quota_window: None,
                payload,
            }, now)?;
        }
    }
    if op.phase != Phase::Releasing { return Ok(()) }
    maintenance.mark_release_scan(op.operation_id, crate::maintenance::ReleaseScan::Schedules)?;
    drop(scan);
    maintenance.return_offline_source(Source::Schedule)?;
    maintenance.return_offline_source(Source::TemplateSchedule)?;
    let claims = maintenance.unsettled_claims(op.operation_id, *cursor, 16)?;
    *cursor = claims.last().map_or(0, |claim| claim.item.ordinal);
    for claim in claims.iter().filter(|claim| {
        matches!(claim.item.input.source, Source::Schedule | Source::TemplateSchedule)
    }) {
        release_occurrence(store, runtime, &maintenance, claim)?;
    }
    let Some((item, runtime_record)) = maintenance.ready_release_head(
        &op, Utc::now(), &[Source::Schedule, Source::TemplateSchedule],
        |item| crate::agent_bus::maintenance_delivery::live_recipient(&item.input.recipient),
    )? else { return Ok(()) };
    if let Some(claim) = maintenance.claim_head(item, runtime_record.runtime_generation, Utc::now())? {
        release_occurrence(store, runtime, &maintenance, &claim)?;
    }
    Ok(())
}

fn maintenance_destination(run: &Run) -> Option<(crate::maintenance::inbox::Source, String, serde_json::Value)> {
    use crate::maintenance::inbox::Source;
    if let Some(template) = &run.assistant_template {
        return template.confirmed_seat.session_id.as_ref().map(|recipient| (
            Source::TemplateSchedule, recipient.clone(),
            serde_json::json!({
                "requestId": format!("dr-{}", run.id),
                "scheduleId": run.schedule_id,
                "template": template,
            }),
        ));
    }
    Some((Source::Schedule, run.target_session_id.clone(), serde_json::json!(message::maintenance_proof(run))))
}

fn release_occurrence(
    store: &Store,
    runtime: &mut impl Runtime,
    maintenance: &crate::maintenance::Store,
    claim: &crate::maintenance::inbox::Claim,
) -> anyhow::Result<()> {
    use crate::maintenance::inbox::Settlement;
    let input = &claim.item.input;
    let Some(run) = store.occurrence(&input.event_id)? else {
        return maintenance.settle_head(claim, Settlement::Transferred, Utc::now());
    };
    if !maintenance_destination(&run).is_some_and(|(source, recipient, payload)| {
        source == input.source && recipient == input.recipient && payload == input.payload
    }) {
        return maintenance.settle_head(claim, Settlement::OutcomeUnknown, Utc::now());
    }
    if let Some(message) = run.message_id.as_deref().filter(|_| run.outcome == "handedOff") {
        return crate::agent_bus::alarms::release_alarm(
            &crate::agent_bus::alarms::store_path()?, maintenance, claim, message,
        );
    }
    if let Some(request_id) = run.request_id.as_deref().filter(|_| run.outcome == "handedOff") {
        if input.payload["requestId"].as_str() != Some(request_id) {
            return maintenance.settle_head(claim, Settlement::OutcomeUnknown, Utc::now());
        }
        let path = crate::agent_bus::alarms::store_path()?;
        if let Some(alarm) = crate::agent_bus::alarms::linked_pa_alarm(&path, request_id, &input.recipient)? {
            return crate::agent_bus::alarms::release_alarm(&path, maintenance, claim, &alarm.message_id);
        }
        let request = crate::personal_assistants::Store::open_default()?.request(request_id)?;
        if request.revision != 1 || request.director.session_id.as_deref() != Some(input.recipient.as_str()) {
            return maintenance.settle_head(claim, Settlement::Transferred, Utc::now());
        }
        return Ok(());
    }
    if matches!(run.outcome.as_str(), "cancelled" | "refused") {
        return maintenance.settle_head(claim, Settlement::Transferred, Utc::now());
    }
    match store.get(&run.schedule_id) {
        Ok(schedule) if schedule.enabled => {}
        Ok(_) => return maintenance.settle_head(claim, Settlement::Transferred, Utc::now()),
        Err(error) if matches!(error.downcast_ref::<super::Error>(), Some(super::Error::NotFound)) =>
            return maintenance.settle_head(claim, Settlement::Transferred, Utc::now()),
        Err(error) => return Err(error),
    }
    let Some(record) = crate::agent_bus::maintenance_delivery::live_recipient(&input.recipient)?
        else { return Ok(()) };
    let Some(_permit) = maintenance.reserve_claimed_bus_message(
        input.source, &input.recipient, record.runtime_generation, &input.event_id, None,
    )? else { return Ok(()) };
    let now = Utc::now();
    if let Some(run) = store.lease_occurrence(&run.id, now)? {
        dispatch_run(store, &run, now, runtime, true)?;
    }
    Ok(())
}

pub(crate) fn tick_host(
    store: &Store,
    now: DateTime<Utc>,
    online: impl Fn(&str, &str) -> anyhow::Result<()>,
) -> anyhow::Result<usize> {
    tick_host_with_cursor(store, now, online, &mut 0)
}

fn tick_host_with_cursor(
    store: &Store,
    now: DateTime<Utc>,
    online: impl Fn(&str, &str) -> anyhow::Result<()>,
    cursor: &mut i64,
) -> anyhow::Result<usize> {
    let mut runtime = HostRuntime { online: &online, bus_queued:None };
    let Some(_dispatch) = crate::maintenance::reserve_background_dispatch()? else {
        maintenance_tick(store, now, &mut runtime, cursor)?;
        return Ok(0);
    };
    let count = dispatch_due(store, now, &Local, &mut runtime)?;
    if let Err(error)=store.deliver_recurring_health_notices(now) {
        eprintln!("Personal Assistant recurring health notification pending: {error:#}");
    }
    if crate::personal_assistants::Store::present()? {
        let pa = crate::personal_assistants::Store::open_default()?;
        if let Err(error) = crate::personal_assistants::communications::expire_director_grants(&pa, now) {
            eprintln!("Personal Assistant communication expiration deferred: {error:#}");
        }
        if let Err(error)=crate::personal_assistants::project_scope::refresh(&pa) {
            eprintln!("Personal Assistant scope refresh deferred: {error:#}");
        }
        if let Err(error) = crate::personal_assistants::phase1::tick(&pa, now, |target, key| {
            check_target(target)?;
            online(target, key)?;
            check_target(target)
        }) {
            eprintln!("Personal Assistant brief scheduling deferred: {error:#}");
        }
    }
    if let Err(error) = store.deliver_template_reviews(|review, session| {
        use crate::owner_notify::store::{Level, NewNotification, OwnerNotifyStore};
        let notices = OwnerNotifyStore::open_default()?;
        let (settings, evaluator) = crate::notification_levels::Evaluator::current_with_owner();
        let change = if review.reason == "director_changed" {
            "项目 Director 席位或任期已变更"
        } else {
            "项目授权已变更"
        };
        let text = format!(
            "{change}，请在个人助理中重新确认周期模板 {}（第 {} 版）。此次请求未入队。",
            review.schedule_id, review.template_revision
        );
        let notice = NewNotification {
            agent_id: session.to_string(),
            agent_name: None,
            text,
            level: Level::Info,
            needs_reply: false,
            delegation: None,
            job: None,
            turn_id: None,
        };
        notices.template_review_once(review, notice, &settings, &evaluator, now)?;
        crate::management::v2::owner_notify::publish_pending_notices(&notices);
        Ok(())
    }) {
        eprintln!("Personal Assistant template notification pending: {error:#}");
    }
    Ok(count)
}
/// The Agent Bus process holds the worker lock across ticks and restart recovery.
/// A busy PA admission read can delay later runs in the single-worker batch.
pub fn spawn(
    online: impl Fn(&str, &str) -> anyhow::Result<()> + Send + 'static,
) -> anyhow::Result<()> {
    std::thread::Builder::new()
        .name("cutex-recurring-schedules".into())
        .spawn(move || {
            loop {
                let result = (|| -> anyhow::Result<()> {
                    let store = Store::open_default()?;
                    let _worker = store.worker_lock()?;
                    store.recover_dispatching(Utc::now())?;
                    let mut cursor = String::new();
                    let mut release_cursor = 0;
                    let mut maintenance = std::time::Instant::now();
                    loop {
                        tick_host_with_cursor(&store, Utc::now(), &online, &mut release_cursor)?;
                        if std::time::Instant::now() >= maintenance {
                            let mut assistants = None;
                            match store.maintain_templates(
                                &cursor,
                                Utc::now(),
                                |assistant, schedule| {
                                    if assistants.is_none() {
                                        assistants = Some(
                                            crate::personal_assistants::Store::open_default()?,
                                        );
                                    }
                                    assistants
                                        .as_ref()
                                        .unwrap()
                                        .prune_closed_schedule(assistant, schedule)?;
                                    Ok(())
                                },
                            ) {
                                Ok(next) => cursor = next,
                                Err(e) => eprintln!(
                                    "Personal Assistant template retention pending: {e:#}"
                                ),
                            }
                            maintenance =
                                std::time::Instant::now() + std::time::Duration::from_secs(60);
                        }
                        std::thread::sleep(std::time::Duration::from_secs(2));
                    }
                })();
                if let Err(error) = result {
                    eprintln!("Cutex schedules: {error:#}");
                }
                // An unavailable schedule store must not take down the Agent Bus.
                std::thread::sleep(std::time::Duration::from_secs(30));
            }
        })
        .context("start recurring schedule worker")?;
    Ok(())
}

pub fn agent_tools() -> Vec<serde_json::Value> {
    vec![
        serde_json::json!({"name":"schedule_list","description":"List owner-created recurring schedules targeting you. Read-only; only the owner creates, changes or deletes these schedules.","inputSchema":{"type":"object","properties":{"cursor":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100}},"additionalProperties":false}}),
    ]
}
pub fn agent_list(session: &str, args: &serde_json::Value) -> anyhow::Result<serde_json::Value> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Args {
        cursor: Option<String>,
        limit: Option<usize>,
    }
    let args: Args = serde_json::from_value(args.clone())?;
    ensure!(
        crate::agent_bus::routing::is_full_durable_cutex_session_id(session),
        "authenticated durable agent required"
    );
    ensure!(
        args.cursor.as_ref().is_none_or(|c| c.len() <= 100),
        "invalid cursor"
    );
    Ok(serde_json::to_value(own_list(
        &Store::open_default()?,
        session,
        args.cursor.as_deref(),
        args.limit.unwrap_or(50),
    )?)?)
}

pub(crate) fn own_list(
    store: &Store,
    session: &str,
    cursor: Option<&str>,
    limit: usize,
) -> anyhow::Result<super::Page<super::Schedule>> {
    let mut page = store.list(Some(session), cursor, limit)?;
    for row in &mut page.data {
        row.assistant_template = None;
        if row
            .last_run
            .as_ref()
            .is_some_and(|run| run.target_session_id != session)
        {
            row.last_run = None;
        }
        if let Some(run) = &mut row.last_run {
            run.lease_token = None;
            run.assistant_template = None;
        }
    }
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schedules::{CreateArgs, Rule};

    fn owner_stop_holds(explicit: bool, late: bool) {
        let target = format!("cutex.{}", uuid::Uuid::new_v4());
        let root =
            std::env::temp_dir().join(format!("schedule-owner-stop-{}", uuid::Uuid::new_v4()));
        let _instance = crate::config::instance::scoped_test_selection(
            crate::config::instance::Selection::Custom(root.join("instance")),
        );
        let mut record = crate::session::model::CutexSessionRecord::new(
            target.clone(),
            None,
            crate::platform::host::current_host_name(),
            root.to_string_lossy().into_owned(),
            None,
        )
        .unwrap();
        record.agent_enabled = true;
        if explicit {
            record.explicit_launch = Some(crate::agent_management::ExplicitLaunchContract {
                version: 4,
                migration_action_id: None,
                native_id: uuid::Uuid::new_v4().to_string(),
                native_home: root.join("native"),
                bundle_manifest: root.join("bundle.json"),
                bundle_sha256: crate::role_revision::Sha256::new("a".repeat(64)).unwrap(),
            });
        }
        let path = crate::session::store::cutex_sessions_path().unwrap();
        crate::session::store::with_locked_session_rows(&path, |rows| {
            rows.insert_session(&target, record);
            rows.commit().map(drop)
        })
        .unwrap();
        let asks = crate::asks::store::AskStore::open_default().unwrap();
        if !late {
            asks.with_state(|state| {
                state.owner_offline.insert(target.clone());
            })
            .unwrap();
        }
        let store = Store::open(&root).unwrap();
        let now = Utc::now();
        let row = store
            .create(
                CreateArgs {
                    action_id: format!("owner-stop-{}", uuid::Uuid::new_v4()),
                    target_session_id: target.clone(),
                    message: "report".into(),
                    rule: Rule::Interval { hours: 1 },
                    enabled: true,
                },
                now,
                &Utc,
                |_| Ok(()),
            )
            .unwrap();
        let mut runtime = HostRuntime {
            bus_queued: None,
            online: |_: &str, _: &str| -> anyhow::Result<()> {
                if late {
                    // The HostRuntime check passed before this owner stop.
                    asks.with_state(|state| {
                        state.owner_offline.insert(target.clone());
                    })?;
                    anyhow::bail!("ownerStopped: explicit online is required");
                }
                panic!("schedule must not invoke either launch adapter for an owner-stopped agent")
            },
        };
        tick(&store, now + chrono::Duration::hours(1), &Utc, &mut runtime).unwrap();
        let run = store.get(&row.id).unwrap().last_run.unwrap();
        assert_eq!(run.outcome, "held");
        assert!(run
            .last_error
            .as_deref()
            .unwrap()
            .starts_with("ownerStopped:"));
        assert!(run.message_id.is_none());
        asks.with_state(|state| {
            state.owner_offline.remove(&target);
        })
        .unwrap();
        // The owner's start clears this marker; the same held occurrence then
        // becomes eligible, with its original message/slot intact.
        runtime.check(&run).unwrap();
        assert_eq!(run.message, "report");
        assert_eq!(
            run.scheduled_at.timestamp_millis(),
            row.next_run_at.unwrap().timestamp_millis()
        );
        crate::session::store::with_locked_session_rows(&path, |rows| {
            rows.remove_session(&target);
            rows.commit().map(drop)
        })
        .unwrap();
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn owner_stopped_automatic_target_is_held_until_owner_starts_it() {
        owner_stop_holds(false, false);
    }
    #[test]
    fn owner_stopped_explicit_launch_target_is_held_until_owner_starts_it() {
        owner_stop_holds(true, false);
    }
    #[test]
    fn schedule_automatic_stop_between_check_and_online_is_held() {
        owner_stop_holds(false, true);
    }
    #[test]
    fn schedule_explicit_stop_between_check_and_online_is_held() {
        owner_stop_holds(true, true);
    }
    #[test]
    fn delayed_delivery_keeps_original_slot_and_stable_text_across_retries() {
        let root = std::env::temp_dir().join(format!("schedule-slot-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&root).unwrap();
        let now = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        store
            .create(
                CreateArgs {
                    action_id: "slot-time".into(),
                    target_session_id: format!("cutex.{}", uuid::Uuid::new_v4()),
                    message: "x".repeat(65408),
                    rule: Rule::Interval { hours: 1 },
                    enabled: true,
                },
                now,
                &Utc,
                |_| Ok(()),
            )
            .unwrap();
        let first = store
            .claim(now + chrono::Duration::hours(1), &Utc, 1)
            .unwrap()
            .remove(0);
        let text = message::delivery_message(&first);
        store
            .finish(
                &first,
                "held",
                Some("ownerStopped".into()),
                None,
                now + chrono::Duration::hours(1),
            )
            .unwrap();
        let retry = store
            .claim(now + chrono::Duration::days(7), &Utc, 1)
            .unwrap()
            .remove(0);
        assert_eq!(message::delivery_message(&retry), text);
        assert!(text.starts_with("[scheduled_task] Originally scheduled for "));
        assert!(text.contains("2026-01-01T01:00:00+00:00"));
        assert!(text.ends_with(&format!("\n\n{}", "x".repeat(65408))));
        assert!(text.len() <= 65536);
        assert_eq!(retry.id, first.id);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}
