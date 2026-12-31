//! Host-wide bounded project observation. This module never forwards a native
//! request, starts a runtime or stores a PA request or its authorization.
use crate::{
    agent_management::{
        current_project_id, project_entry, AgentManagementSnapshot, AgentManagementStore,
        ProjectId, ProjectLifecycle,
    },
    asks::{
        self,
        continuation::{LimitReason, Phase, WakeCondition},
        model::{Hold, QuestionRoute, QuestionState},
    },
    http::server::{write_json_response, SimpleHttpRequest},
    management::server::ManagementRuntimeStatusLoader,
    personal_assistants::project_activity::{
        Counts, Director, Gap, Sample, State, Waits, MAX_ITEMS,
    },
    session::model::{
        CutexSessionRecord, CutexSessionRuntimeBackend as Backend, CutexSessionStore,
    },
};
use chrono::{DateTime, Utc};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    net::TcpStream,
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};

const HOST_TTL: Duration = Duration::from_secs(5);
const JOB_TTL: Duration = Duration::from_secs(60);
const MAX_PROJECTS: usize = 512;
const MAX_MEMBERS: usize = 4096;

type Jobs = Result<super::human_jobs::ProjectActivityJobs, Gap>;
type Samples = BTreeMap<String, Sample>;
type SessionRows<'a> = BTreeMap<&'a str, &'a CutexSessionRecord>;
type Projects = BTreeMap<String, Project>;

#[derive(Default)]
struct Cache {
    host: Option<(Instant, Option<Samples>)>,
    jobs: Option<(Instant, DateTime<Utc>, Jobs)>,
}

impl Cache {
    fn read(&mut self, ids: &BTreeSet<String>, load: ManagementRuntimeStatusLoader) -> Samples {
        self.read_with(ids, super::human_jobs::project_activity_jobs, |at, jobs| {
            collect(load, at, jobs)
        })
    }

    fn read_with(
        &mut self,
        ids: &BTreeSet<String>,
        sample_jobs: impl FnOnce() -> Jobs,
        sample_host: impl FnOnce(DateTime<Utc>, &Jobs) -> anyhow::Result<Samples>,
    ) -> Samples {
        if self
            .host
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() >= HOST_TTL)
        {
            if self
                .jobs
                .as_ref()
                .is_none_or(|(at, _, _)| at.elapsed() >= JOB_TTL)
            {
                let start = Instant::now();
                self.jobs = Some((start, Utc::now(), sample_jobs()));
            }
            let started = Instant::now();
            let (_, jobs_at, jobs) = self.jobs.as_ref().expect("job sample attempted");
            self.host = Some((started, sample_host(*jobs_at, jobs).ok()));
        }
        // Fail closed and cache failures too, so one unavailable source cannot
        // turn a burst of PA reads into a burst of whole-host refreshes.
        let Some(rows) = &self.host.as_ref().expect("host sample attempted").1 else {
            return ids
                .iter()
                .map(|id| (id.clone(), Sample::unavailable()))
                .collect();
        };
        ids.iter()
            .filter_map(|id| rows.get(id).map(|row| (id.clone(), row.clone())))
            .collect()
    }
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    load: ManagementRuntimeStatusLoader,
) -> anyhow::Result<()> {
    let ids = request
        .path
        .split_once('?')
        .and_then(|(_, query)| parse_query(query));
    let Some(ids) = ids.filter(|_| request.method == "GET" && request.body.is_empty()) else {
        return super::server::write_v2_error(
            stream,
            400,
            "Bad Request",
            "invalid_arguments",
            "expected a bounded list of project IDs",
            false,
            json!({}),
        );
    };
    let rows = sample(ids, load);
    write_json_response(stream, 200, "OK", &serde_json::to_value(rows)?)
}

pub(crate) fn sample(ids: BTreeSet<String>, load: ManagementRuntimeStatusLoader) -> BTreeMap<String, Sample> {
    static CACHE: OnceLock<Mutex<Cache>> = OnceLock::new();
    match CACHE.get_or_init(Mutex::default).try_lock() {
        Ok(mut cache) => cache.read(&ids, load),
        Err(_) => ids
            .into_iter()
            .map(|id| {
                let mut sample = Sample::unavailable();
                sample.gaps.values_mut().for_each(|gap| *gap = Gap::Stale);
                (id, sample)
            })
            .collect(),
    }
}

fn parse_query(query: &str) -> Option<BTreeSet<String>> {
    if query.len() > 8192 {
        return None;
    }
    let mut ids = BTreeSet::new();
    for (i, (key, id)) in url::form_urlencoded::parse(query.as_bytes()).enumerate() {
        if i >= MAX_ITEMS || key != "projectId" || ProjectId::new(id.as_ref()).is_err() {
            return None;
        }
        ids.insert(id.into_owned());
    }
    (!ids.is_empty()).then_some(ids)
}

#[derive(Clone, Copy, Default)]
struct Member {
    online: Option<usize>,
    busy: Option<usize>,
    turns: Option<usize>,
    shells: Option<usize>,
    terminals: Option<usize>,
    subagents: Option<usize>,
    paused: bool,
    generation: Option<u64>,
    background_running: bool,
    subagents_unsupported: bool,
    connection_at: Option<DateTime<Utc>>,
}

impl Member {
    fn director(self) -> Director {
        if self.paused {
            Director::Paused
        } else if self.online == Some(0) {
            Director::Offline
        } else if self.busy == Some(1) {
            Director::Busy
        } else if self.online == Some(1) && self.busy == Some(0) {
            Director::Idle
        } else {
            Director::Unknown
        }
    }
}

fn observe_member(
    id: &str,
    record: Option<&CutexSessionRecord>,
    asks: Option<&asks::store::AskState>,
    load: ManagementRuntimeStatusLoader,
) -> Member {
    let paused = asks.is_some_and(|state| {
        asks::agent_pause::is_paused(state, id) || asks::project_control::is_paused(state, id)
    });
    let mut member = Member {
        paused,
        ..Member::default()
    };
    let Some(record) = record.filter(|record| record.cutex_session_id == id && record.is_active())
    else {
        return member;
    };
    member.generation = Some(record.runtime_generation);
    let presence = asks.and_then(|state| state.presence.get(id));
    let Ok(status) = load(id) else {
        return member;
    };
    if !crate::personal_assistants::self_runtime::has_runtime_claim(record)
        && !presence.is_some_and(|presence| presence.online || presence.wake_pending.is_some())
        && !status.as_ref().is_some_and(|s| s.connected)
    {
        return Member {
            online: Some(0),
            busy: Some(0),
            turns: Some(0),
            shells: Some(0),
            terminals: Some(0),
            subagents: Some(0),
            ..member
        };
    }
    let Some(status) = status.filter(|status| {
        status.connected
            && status.cutex_session_id == id
            && status.runtime_generation == record.runtime_generation
            && record.app_server_thread_id() == Some(status.thread_id.as_str())
    }) else {
        return member;
    };
    member.online = Some(1);
    member.connection_at = status
        .resume_snapshot_observed_at
        .as_deref()
        .or(status.active_turn_observed_at.as_deref())
        .and_then(asks::parse_time);
    let busy = presence
        .filter(|p| p.online && p.runtime_generation == member.generation)
        .map(|p| p.busy);
    if status.active_turn_id.is_some() {
        member.busy = Some(1);
        member.turns = Some(1);
    } else {
        let observed = status.resume_snapshot_observed_at.is_some()
            || status.active_turn_observed_at.is_some();
        member.turns = observed.then_some(0);
        member.busy = busy.map(usize::from);
    }
    if let Some(background) = status.background_work {
        member.background_running = background.running;
        if background.complete {
            member.shells = Some(background.shells);
            member.terminals = Some(background.terminals);
            if record.runtime_backend == Backend::ClaudeSubscription {
                member.subagents = Some(background.subagents);
            }
        }
    }
    member.subagents_unsupported = record.runtime_backend != Backend::ClaudeSubscription;
    member
}

#[derive(Default)]
struct Project {
    members: BTreeMap<String, Option<u64>>,
    director: Option<String>,
    director_epoch: Option<u64>,
    history_partial: bool,
    open: usize,
    owner: usize,
    scheduled: usize,
    dependencies: usize,
    ready: usize,
    next_wake: Option<DateTime<Utc>>,
}

fn observe_asks(
    projects: &mut BTreeMap<String, Project>,
    state: &asks::store::AskState,
    now: DateTime<Utc>,
) {
    let owner_questions: BTreeSet<_> = state
        .questions
        .values()
        .filter(|q| {
            q.state == QuestionState::Open
                && (q.route == QuestionRoute::Owner || q.routed_to_owner_at.is_some())
        })
        .map(|q| q.ask_id.as_str())
        .collect();
    for ask in state
        .asks
        .values()
        .filter(|a| a.is_open() && !a.follow_up_ended)
    {
        let Some(project) = ask.project_id.as_ref().and_then(|id| projects.get_mut(id)) else {
            continue;
        };
        project.open += 1;
        let continuation = ask.bounded_continuation.current.as_ref();
        if matches!(ask.hold, Some(Hold::WaitingForApproval))
            || owner_questions.contains(ask.ask_id.as_str())
            || ask.requester.is_owner()
                && ask.review == Some(asks::model::ReviewState::AwaitingAcceptance)
            || continuation.is_some_and(|r| {
                r.state == Phase::Paused
                    && matches!(
                        r.limit_reason,
                        Some(LimitReason::Stall | LimitReason::Quota)
                    )
            })
        {
            project.owner += 1;
        }
        if ask.awaiting.is_some()
            || continuation.is_some_and(|r| {
                r.state == Phase::Waiting
                    && matches!(r.declaration.wake, Some(WakeCondition::Children { .. }
                        | WakeCondition::Command { .. } | WakeCondition::ProcessExit { .. }
                        | WakeCondition::Http { .. } | WakeCondition::File { .. }))
            })
        {
            project.dependencies += 1;
        }
        let timer = continuation
            .filter(|r| {
                r.state == Phase::Waiting
                    && matches!(r.declaration.wake, Some(WakeCondition::After { .. }))
            })
            .and_then(|r| r.next_wake_at)
            .filter(|due| *due > now);
        if let Some(due) = timer {
            project.scheduled += 1;
            project.next_wake = Some(project.next_wake.map_or(due, |old| old.min(due)));
        }
        if (ask.resume_pending() || continuation.is_some_and(|r| r.state == Phase::Ready))
            && !state.leases.contains_key(&ask.target_cutex_session_id)
        {
            project.ready += 1;
        }
    }
}

fn collect(
    load: ManagementRuntimeStatusLoader,
    jobs_at: DateTime<Utc>,
    jobs: &Jobs,
) -> anyhow::Result<Samples> {
    static PROCESS_EPOCH: OnceLock<String> = OnceLock::new();
    let now = Utc::now();
    let directory = AgentManagementStore::open_default()?;
    let roster = directory.directory_snapshot_shared()?;
    let sessions = crate::session::store::shared_cutex_session_store().ok();
    let rows = session_rows(sessions.as_deref())?;
    let mut projects = active_projects(&roster)?;
    let primary_projects = group_members(&roster, rows.as_ref(), &mut projects);
    let asks = asks::store::AskStore::open_default()
        .and_then(|store| store.overview(asks::overview::Scope::Active))
        .ok()
        .filter(|state| state.asks.len() <= 16_384 && state.questions.len() <= 16_384);
    if let Some(state) = asks.as_deref() {
        observe_asks(&mut projects, state, now);
    }
    let alarms = observe_alarms();
    let services = crate::services::store::ServiceStore::open_default()
        .ok()
        .and_then(|store| store.load().ok())
        .map(|registry| {
            let mut counts = BTreeMap::<String, usize>::new();
            for service in registry.services.into_values().filter(|row| !row.archived) {
                if let Some(project) = service.project_id.or_else(|| {
                    service
                        .owner_cutex_session_id
                        .as_deref()
                        .and_then(|owner| primary_projects.get(owner).cloned())
                }) {
                    *counts.entry(project).or_default() += 1;
                }
            }
            counts
        });
    let journal = super::project_events::work_activity(projects.keys().cloned()).ok();
    let mut observed = BTreeMap::new();
    let epoch = PROCESS_EPOCH.get_or_init(|| uuid::Uuid::new_v4().to_string());
    let mut samples: Samples = projects
        .iter()
        .map(|(id, project)| {
            let members: Vec<_> = project
                .members
                .keys()
                .map(|sid| {
                    let member = *observed.entry(sid.clone()).or_insert_with(|| {
                        let record = rows
                            .as_ref()
                            .and_then(|rows| rows.get(sid.as_str()))
                            .copied();
                        observe_member(sid, record, asks.as_deref(), load)
                    });
                    (sid.as_str(), member)
                })
                .collect();
            let director = project
                .director
                .as_deref()
                .and_then(|id| observed.get(id))
                .copied()
                .map_or(Director::Missing, Member::director);
            let sum = |field: fn(Member) -> Option<usize>| {
                members
                    .iter()
                    .try_fold(0, |sum, (_, member)| field(*member).map(|n| sum + n))
            };
            let count_member = |counts: &BTreeMap<String, usize>| {
                members
                    .iter()
                    .map(|(id, _)| counts.get(*id).copied().unwrap_or_default())
                    .sum()
            };
            let known_jobs = jobs
                .as_ref()
                .ok()
                .map_or(0, |inventory| count_member(&inventory.by_session));
            let control = asks
                .as_ref()
                .and_then(|state| state.project_control.projects.get(id));
            let project_paused = asks
                .as_ref()
                .map(|_| control.is_some_and(|value| value.pause_id.is_some()));
            let ask_count = |count| asks.as_ref().map(|_| count);
            let mut row = Sample {
                observed_at: Some(now),
                project_paused,
                director,
                counts: Counts {
                    online: sum(|m| m.online),
                    busy: sum(|m| m.busy),
                    active_turns: sum(|m| m.turns),
                    jobs: jobs
                        .as_ref()
                        .ok()
                        .filter(|inventory| !inventory.partial)
                        .map(|_| known_jobs),
                    shells: sum(|m| m.shells),
                    terminals: sum(|m| m.terminals),
                    native_subagents: sum(|m| m.subagents),
                    open_delegations: ask_count(project.open),
                    scheduled_alarms: alarms.as_ref().ok().map(|(sessions, projects)| {
                        count_member(sessions) + projects.get(id).copied().unwrap_or_default()
                    }),
                    registered_services: services
                        .as_ref()
                        .map(|counts| counts.get(id).copied().unwrap_or_default()),
                },
                waits: Waits {
                    owner: ask_count(project.owner),
                    scheduled: ask_count(project.scheduled),
                    jobs_or_children: ask_count(project.dependencies),
                    ready_without_turn: ask_count(project.ready),
                    next_wake_at: project.next_wake,
                },
                ..Sample::default()
            };
            if project.history_partial {
                for key in ["epoch", "workCursor", "lastWorkAt"] {
                    row.gaps.insert(key.into(), Gap::Partial);
                }
            } else if let Some((at, work)) = journal
                .as_ref()
                .and_then(|(at, cursors)| cursors.get(id).map(|work| (at, work)))
            {
                row.observed_at = Some(now.min(*at));
                row.work_cursor = Some(work.cursor.clone());
                row.last_work_at = work.last_work_at;
                row.epoch = Some(crate::approvals::request_digest(&json!([
                    epoch,
                    work.history_epoch,
                    project.director_epoch,
                    control.map(|value| value.epoch),
                    project.members,
                    members
                        .iter()
                        .map(|(id, m)| (id, m.generation, m.online, m.connection_at, m.paused))
                        .collect::<Vec<_>>()
                ])));
            } else {
                for key in ["epoch", "workCursor", "lastWorkAt"] {
                    row.gaps.insert(key.into(), Gap::Unavailable);
                }
            }
            if jobs.is_ok() {
                row.observed_at = row.observed_at.map(|at| at.min(jobs_at));
            }
            if let Err(reason) = jobs {
                row.gaps.insert("counts.jobs".into(), *reason);
            } else if row.counts.jobs.is_none() {
                row.gaps.insert("counts.jobs".into(), Gap::Partial);
            }
            for (key, count) in [
                ("online", row.counts.online),
                ("busy", row.counts.busy),
                ("activeTurns", row.counts.active_turns),
                ("shells", row.counts.shells),
                ("terminals", row.counts.terminals),
                ("nativeSubagents", row.counts.native_subagents),
                ("openDelegations", row.counts.open_delegations),
                ("scheduledAlarms", row.counts.scheduled_alarms),
                ("registeredServices", row.counts.registered_services),
            ] {
                if count.is_none() {
                    let gap = match key {
                        "scheduledAlarms" => *alarms.as_ref().unwrap_err(),
                        "openDelegations" | "registeredServices" => Gap::Unavailable,
                        "nativeSubagents"
                            if members.iter().any(|(_, m)| m.subagents_unsupported) =>
                        {
                            Gap::Unsupported
                        }
                        _ => Gap::Partial,
                    };
                    row.gaps.insert(format!("counts.{key}"), gap);
                }
            }
            if asks.is_none() {
                for key in [
                    "projectPaused",
                    "waits.owner",
                    "waits.scheduled",
                    "waits.jobsOrChildren",
                    "waits.readyWithoutTurn",
                    "waits.nextWakeAt",
                ] {
                    row.gaps.insert(key.into(), Gap::Unavailable);
                }
            }
            if row.director == Director::Unknown {
                row.gaps.insert("director".into(), Gap::Partial);
            }
            row.state = classify(
                &row,
                known_jobs != 0
                    || members.iter().any(|(_, m)| {
                        m.busy == Some(1) || m.turns == Some(1) || m.background_running
                    }),
            );
            (id.clone(), row)
        })
        .collect();
    // Session archive/restore can change live membership with no roster edit.
    // Compare each sampled project's effective membership at both ends.
    drop(rows);
    drop(sessions);
    let current_roster = directory.directory_snapshot_shared()?;
    let current_sessions = crate::session::store::shared_cutex_session_store().ok();
    let current_rows = session_rows(current_sessions.as_deref())?;
    let mut current_projects = active_projects(&current_roster)?;
    group_members(
        &current_roster,
        current_rows.as_ref(),
        &mut current_projects,
    );
    invalidate_changed_memberships(&mut samples, &projects, &current_projects);
    Ok(samples)
}

fn session_rows(store: Option<&CutexSessionStore>) -> anyhow::Result<Option<SessionRows<'_>>> {
    anyhow::ensure!(
        store.is_none_or(|store| store.sessions.len() <= MAX_MEMBERS * 4),
        "session observation budget exceeded"
    );
    // Match canonical IDs even when older stores used different storage keys.
    Ok(store.map(|store| {
        store
            .sessions
            .values()
            .map(|record| (record.cutex_session_id.as_str(), record))
            .collect()
    }))
}

fn active_projects(roster: &AgentManagementSnapshot) -> anyhow::Result<Projects> {
    anyhow::ensure!(
        roster.project_states.len() <= MAX_PROJECTS
            && roster.agents.len() <= MAX_MEMBERS
            && roster.current_project_memberships.len() <= MAX_MEMBERS,
        "project activity budget exceeded"
    );
    let mut projects = BTreeMap::new();
    for id in roster.project_states.keys().chain(roster.projects.keys()) {
        if let Some((director, state)) = project_entry(roster, id)
            .filter(|(_, state)| state.lifecycle == ProjectLifecycle::Active)
        {
            let director_id = director.map(|a| a.authorized_director_session.as_str().to_owned());
            projects.insert(
                id.as_str().to_owned(),
                Project {
                    members: director_id.iter().cloned().map(|id| (id, None)).collect(),
                    director: director_id,
                    director_epoch: director
                        .map(|a| a.authority_epoch)
                        .or(state.last_director_epoch),
                    ..Project::default()
                },
            );
        }
    }
    anyhow::ensure!(
        projects.len() <= MAX_PROJECTS,
        "project activity budget exceeded"
    );
    Ok(projects)
}

fn invalidate_changed_memberships(samples: &mut Samples, before: &Projects, after: &Projects) {
    for (id, row) in samples {
        let previous = &before[id];
        if after.get(id).is_none_or(|current| {
            current.members != previous.members
                || current.director != previous.director
                || current.director_epoch != previous.director_epoch
                || current.history_partial != previous.history_partial
        }) {
            *row = Sample::unavailable();
            row.gaps.insert("membership".into(), Gap::Stale);
        }
    }
}

fn group_members<'a>(
    roster: &'a AgentManagementSnapshot,
    rows: Option<&SessionRows<'_>>,
    projects: &mut Projects,
) -> BTreeMap<&'a str, String> {
    let mut primary_projects = BTreeMap::new();
    let mut add = |session: &'a str, id: &ProjectId, revision, legacy| {
        if let Some(project) = projects.get_mut(id.as_str()) {
            project.members.insert(session.to_owned(), revision);
            primary_projects.insert(session, id.as_str().to_owned());
            // The project journal currently derives turn attribution from
            // managed agents and Directors. Live membership is broader than
            // that history, so two idle endpoint samples cannot prove quiet.
            project.history_partial |= legacy && project.director.as_deref() != Some(session);
        }
    };
    for agent in roster
        .agents
        .values()
        .filter(|agent| agent.retired_at.is_none())
    {
        if let Some(id) = current_project_id(roster, agent) {
            let revision = roster
                .current_project_memberships
                .get(&agent.cutex_session_id)
                .map(|row| row.revision);
            add(agent.cutex_session_id.as_str(), &id, revision, false);
        }
    }
    // An owner can assign a durable legacy session directly. Its current
    // membership exists without a ManagedAgentRecord (also used by run control).
    for (session, membership) in &roster.current_project_memberships {
        // Archive preserves the membership, and deletion cleanup can lag.
        // Only a successful session read can rule out a legacy member.
        if !roster.agents.contains_key(session)
            && rows.is_none_or(|rows| {
                rows.get(session.as_str())
                    .is_some_and(|record| record.is_active())
            })
        {
            if let Some(id) = &membership.project_id {
                add(session.as_str(), id, Some(membership.revision), true);
            }
        }
    }
    primary_projects
}

type GroupedAlarms = (BTreeMap<String, usize>, BTreeMap<String, usize>);

fn observe_alarms() -> Result<GroupedAlarms, Gap> {
    let scheduled = crate::agent_bus::alarms::scheduled_alarm_counts()
        .map_err(|_| Gap::Unavailable)?;
    let mut by_project = BTreeMap::new();
    if !scheduled.director.is_empty() {
        let roles = crate::director_address::Store::open_default()
            .and_then(|store| store.snapshot())
            .map_err(|_| Gap::Partial)?;
        for (message_id, owner) in scheduled.director {
            let role = roles.alarm_roles.get(&message_id)
                .filter(|role| role.owner == owner)
                .ok_or(Gap::Partial)?;
            *by_project.entry(role.project_id.clone()).or_default() += 1;
        }
    }
    Ok((scheduled.by_session, by_project))
}

fn classify(row: &Sample, positive: bool) -> State {
    let c = &row.counts;
    let w = &row.waits;
    if row.project_paused == Some(true) {
        return State::Paused;
    }
    let work = [
        c.busy,
        c.active_turns,
        c.jobs,
        c.shells,
        c.terminals,
        c.native_subagents,
    ];
    if positive || work.iter().flatten().any(|&n| n != 0) {
        return State::Active;
    }
    let waits = [
        c.open_delegations,
        w.owner,
        w.scheduled,
        w.jobs_or_children,
        w.ready_without_turn,
    ];
    if waits.iter().flatten().any(|&n| n != 0) {
        return State::Waiting;
    }
    let no_jobs = c.jobs == Some(0) || row.gaps.get("counts.jobs") == Some(&Gap::NotApplicable);
    if row.project_paused == Some(false)
        && row.work_cursor.is_some()
        && c.online.is_some()
        && no_jobs
        && [
            c.busy,
            c.active_turns,
            c.shells,
            c.terminals,
            c.native_subagents,
        ]
        .into_iter()
        .chain(waits)
        .all(|n| n == Some(0))
    {
        State::Quiet
    } else {
        State::Unknown
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        agent_management::CurrentProjectMembership,
        role_revision::{CutexSessionId, Rfc3339},
        session::model::CutexSessionArchiveState,
    };

    fn set_legacy_membership(
        roster: &mut AgentManagementSnapshot,
        session: &str,
        project: Option<&str>,
        revision: u64,
    ) {
        let session = CutexSessionId::new(session).unwrap();
        roster.current_project_memberships.insert(
            session.clone(),
            CurrentProjectMembership {
                cutex_session_id: session,
                project_id: project.map(|id| ProjectId::new(id).unwrap()),
                revision,
                updated_at: Rfc3339::new("2026-11-29T00:00:00Z").unwrap(),
            },
        );
    }

    fn session_row(id: &str) -> CutexSessionRecord {
        CutexSessionRecord::new_at(
            id.into(),
            None,
            "host".into(),
            "workspace".into(),
            None,
            "2026-11-29T00:00:00Z".into(),
        )
        .unwrap()
    }

    #[test]
    fn activity_observes_explicit_membership_without_a_managed_record() {
        let mut roster = AgentManagementSnapshot::empty();
        let session = "cutex.00000000-0000-0000-0000-000000000041";
        let detached = "cutex.00000000-0000-0000-0000-000000000042";
        set_legacy_membership(&mut roster, session, Some("scope"), 8);
        set_legacy_membership(&mut roster, detached, None, 9);
        let mut store = CutexSessionStore::default();
        store
            .sessions
            .insert("old-storage-alias".into(), session_row(session));
        store
            .sessions
            .insert(detached.into(), session_row(detached));
        let rows = session_rows(Some(&store)).unwrap();
        let mut projects = BTreeMap::from([("scope".into(), Project::default())]);
        let primary = group_members(&roster, rows.as_ref(), &mut projects);
        assert!(projects["scope"].history_partial);
        assert_eq!(projects["scope"].members.get(session), Some(&Some(8)));
        assert_eq!(primary.get(session).map(String::as_str), Some("scope"));
        assert!(!primary.contains_key(detached));
        let member = observe_member(session, None, None, |_| {
            panic!("no durable runtime identity")
        });
        assert_eq!(member.online, None);
        let mut sample = fully_observed();
        sample.counts.online = member.online;
        assert_eq!(classify(&sample, false), State::Unknown);
    }

    #[test]
    fn archived_and_missing_legacy_members_do_not_mark_history_partial() {
        let mut roster = AgentManagementSnapshot::empty();
        let archived = "cutex.00000000-0000-0000-0000-000000000041";
        let missing = "cutex.00000000-0000-0000-0000-000000000042";
        set_legacy_membership(&mut roster, archived, Some("scope"), 1);
        set_legacy_membership(&mut roster, missing, Some("scope"), 1);
        let mut store = CutexSessionStore::default();
        let mut record = session_row(archived);
        record.archive_state = CutexSessionArchiveState::Retired;
        store.sessions.insert(archived.into(), record);
        let rows = session_rows(Some(&store)).unwrap();
        let mut projects = BTreeMap::from([("scope".into(), Project::default())]);
        let primary = group_members(&roster, rows.as_ref(), &mut projects);
        assert!(primary.is_empty());
        assert!(projects["scope"].members.is_empty());
        assert!(!projects["scope"].history_partial);

        // Failure to read the session store does not prove those rows are gone.
        group_members(&roster, None, &mut projects);
        assert_eq!(projects["scope"].members.len(), 2);
        assert!(projects["scope"].history_partial);
    }

    #[test]
    fn only_projects_with_changed_membership_become_stale() {
        let session = "cutex.00000000-0000-0000-0000-000000000041";
        let mut roster = AgentManagementSnapshot::empty();
        set_legacy_membership(&mut roster, session, Some("other"), 1);
        let group = |roster: &AgentManagementSnapshot| {
            let mut projects = BTreeMap::from([
                ("scope".into(), Project::default()),
                ("other".into(), Project::default()),
            ]);
            group_members(roster, None, &mut projects);
            projects
        };
        let before = group(&roster);
        let mut samples = BTreeMap::from([
            ("scope".into(), fully_observed()),
            ("other".into(), fully_observed()),
        ]);
        // A new store revision alone carries no project membership evidence.
        roster.store_revision += 1;
        invalidate_changed_memberships(&mut samples, &before, &group(&roster));
        assert!(samples.values().all(|row| row.work_cursor.is_some()));

        set_legacy_membership(&mut roster, session, Some("other"), 2);
        invalidate_changed_memberships(&mut samples, &before, &group(&roster));
        assert!(samples["scope"].work_cursor.is_some());
        assert_eq!(samples["other"].gaps.get("membership"), Some(&Gap::Stale));
        assert!(samples["other"].work_cursor.is_none());
    }

    fn fully_observed() -> Sample {
        Sample {
            project_paused: Some(false),
            work_cursor: Some("pe:0".into()),
            counts: Counts {
                online: Some(3),
                busy: Some(0),
                active_turns: Some(0),
                jobs: Some(0),
                shells: Some(0),
                terminals: Some(0),
                native_subagents: Some(0),
                open_delegations: Some(0),
                scheduled_alarms: Some(1),
                registered_services: Some(2),
            },
            waits: Waits {
                owner: Some(0),
                scheduled: Some(0),
                jobs_or_children: Some(0),
                ready_without_turn: Some(0),
                next_wake_at: None,
            },
            ..Sample::default()
        }
    }

    #[test]
    fn classification_needs_complete_zeroes_and_preserves_positive_activity() {
        let mut sample = fully_observed();
        assert_eq!(classify(&sample, false), State::Quiet);
        sample.counts.native_subagents = None;
        sample
            .gaps
            .insert("counts.nativeSubagents".into(), Gap::Unsupported);
        assert_eq!(classify(&sample, false), State::Unknown);
        assert_eq!(classify(&sample, true), State::Active);
        sample.counts.open_delegations = Some(1);
        assert_eq!(classify(&sample, false), State::Waiting);
        sample.project_paused = Some(true);
        assert_eq!(classify(&sample, true), State::Paused);

        let mut sample = fully_observed();
        sample.counts.jobs = None;
        assert_eq!(classify(&sample, false), State::Unknown);
        sample.gaps.insert("counts.jobs".into(), Gap::NotApplicable);
        assert_eq!(classify(&sample, false), State::Quiet);
        sample.work_cursor = None;
        assert_eq!(classify(&sample, false), State::Unknown);
    }

    #[test]
    fn project_batches_share_one_source_refresh_and_keep_observation_time() {
        let ids: Vec<_> = (0..20).map(|i| format!("project-{i}")).collect();
        let first_ids = ids[..16].iter().cloned().collect();
        let second_ids = ids[16..].iter().cloned().collect();
        let mut cache = Cache::default();
        let first = cache.read_with(
            &first_ids,
            || Ok(super::super::human_jobs::ProjectActivityJobs::default()),
            |at, _| {
                Ok(ids
                    .iter()
                    .map(|id| {
                        (
                            id.clone(),
                            Sample {
                                observed_at: Some(at),
                                ..fully_observed()
                            },
                        )
                    })
                    .collect())
            },
        );
        let second = cache.read_with(
            &second_ids,
            || panic!("warm read triggered Job IPC"),
            |_, _| panic!("warm read rescanned sources"),
        );
        assert_eq!((first.len(), second.len()), (16, 4));
        assert_eq!(
            first.values().next().unwrap().observed_at,
            second.values().next().unwrap().observed_at
        );
        cache.host.as_mut().unwrap().0 -= HOST_TTL;
        let renewed = cache.read_with(
            &second_ids,
            || panic!("Job cache refreshed before one minute"),
            |_, _| anyhow::bail!("directory unavailable"),
        );
        assert_eq!(renewed.values().next().unwrap().state, State::Unknown);
        assert!(renewed.values().next().unwrap().counts.jobs.is_none());
    }

    #[test]
    fn internal_query_is_bounded_and_rejects_other_parameters() {
        assert_eq!(
            parse_query("projectId=one&projectId=one&projectId=two")
                .unwrap()
                .len(),
            2
        );
        assert!(parse_query("projectId=one&source=secret").is_none());
        assert!(parse_query("projectId=one%2Ftwo").is_none());
        assert!(parse_query(&["projectId=one"; 17].join("&")).is_none());
    }
}
