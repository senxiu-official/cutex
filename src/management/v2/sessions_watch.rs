//! Host event `cutex/sessions/changed`: the agent list or project membership
//! changed, whichever process wrote it.
//!
//! `journal_watch` forwards events other processes append to the shared
//! journal. This store watcher additionally emits a semantic invalidation
//! when session / project state changes, including writes that emit no
//! event of their own (Agent Management runs inside `cutex agent serve`).
//!
//! Management serve therefore watches the durable session store and the
//! Agent Management store (like the alarms watcher) and publishes one host
//! event under [`HOST_EVENT_SESSION_ID`] when a session appeared, disappeared,
//! was archived / restored / renamed / regrouped, or the project store
//! changed. Params: `{added, removed, changed, projectsChanged, hostId}`.
//! Runtime state and timestamps are not watched: their own events cover them.
//!
//! Claude runtime pins (`session-claude-runtime`): a session whose pinned
//! release or pending repin (`pending-deployment.json` in its state dir,
//! written by a deferred repin, removed when it applies) changed is listed in
//! `changed`; a change of the host's selected Claude runtime
//! (`runtime/claude/deployment.json`) adds `claudeRuntimeChanged: true`.

use crate::platform::lock_accounting::checked_operation;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use serde_json::{json, Value};

use crate::session::model::{CutexSessionRecord, CutexSessionStore};

use super::services::HOST_EVENT_SESSION_ID;

pub const SESSIONS_CHANGED_EVENT: &str = "cutex/sessions/changed";
pub const CAPABILITY: &str = "sessions-changed-event";
const WATCH_INTERVAL: Duration = Duration::from_secs(1);

/// What of one session the sidebar shows (membership, archive state, names,
/// groups). Anything else has its own event.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Fingerprint {
    archive_state: String,
    formal_agent_name: Option<String>,
    display_name_override: Option<String>,
    groups: Vec<String>,
    /// The pinned Claude runtime's release (Claude sessions only).
    claude_release: Option<String>,
    created_by: Option<crate::session::model::SessionCreatedBy>,
}

impl Fingerprint {
    fn of(record: &CutexSessionRecord) -> Self {
        Self {
            archive_state: serde_json::to_value(record.archive_state)
                .ok()
                .and_then(|value| value.as_str().map(str::to_string))
                .unwrap_or_default(),
            formal_agent_name: record.formal_agent_name.clone(),
            display_name_override: record.display_name_override.clone(),
            groups: record.agent_groups.clone(),
            created_by: record.created_by.clone(),
            claude_release: record
                .claude_session
                .as_ref()
                .map(|session| super::claude_runtime_api::release_of(&session.deployment)),
        }
    }
}

fn fingerprints(store: &CutexSessionStore) -> BTreeMap<String, Fingerprint> {
    store
        .sessions
        .values()
        .map(|record| (record.cutex_session_id.clone(), Fingerprint::of(record)))
        .collect()
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Changes {
    added: Vec<String>,
    removed: Vec<String>,
    changed: Vec<String>,
    projects_changed: bool,
    claude_runtime_changed: bool,
}

impl Changes {
    fn is_empty(&self) -> bool {
        self.added.is_empty()
            && self.removed.is_empty()
            && self.changed.is_empty()
            && !self.projects_changed
            && !self.claude_runtime_changed
    }
}

fn diff(before: &BTreeMap<String, Fingerprint>, after: &BTreeMap<String, Fingerprint>) -> Changes {
    let mut changes = Changes::default();
    for (id, now) in after {
        match before.get(id) {
            None => changes.added.push(id.clone()),
            Some(old) if old != now => changes.changed.push(id.clone()),
            Some(_) => {}
        }
    }
    changes.removed = before.keys().filter(|id| !after.contains_key(*id)).cloned().collect();
    changes
}

type Stamp = Option<(SystemTime, u64)>;

fn stamp(path: &Path) -> Stamp {
    std::fs::metadata(path)
        .ok()
        .map(|m| (m.modified().unwrap_or(SystemTime::UNIX_EPOCH), m.len()))
}

/// Stamps of the Claude runtime files: the host's selected deployment and
/// each Claude session's pending repin.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct ClaudeStamps {
    pub(super) selected: Stamp,
    pub(super) pending: BTreeMap<String, Stamp>,
}

#[cfg(test)]
pub(super) fn claude_stamps(store: &CutexSessionStore) -> ClaudeStamps {
    ClaudeStamps {
        selected: crate::runtime::claude::deployment_path().ok().and_then(|path| stamp(&path)),
        pending: store
            .sessions
            .values()
            .filter_map(|record| {
                let session = record.claude_session.as_ref()?;
                let path = session.state_dir.join(crate::runtime::claude_pin::PENDING_FILE);
                Some((record.cutex_session_id.clone(), stamp(&path)))
            })
            .collect(),
    }
}

#[derive(Default)]
struct Watch {
    primed: bool,
    /// The snapshot last compared; an unchanged store hands out the same one.
    store: Option<Arc<CutexSessionStore>>,
    sessions: BTreeMap<String, Fingerprint>,
    projects: Option<crate::agent_management::RosterStamp>,
    claude: ClaudeStamps,
    cursor: Option<crate::store::ChangeCursor>,
    /// Only active Claude rows are needed for pending-repin file observations.
    pending_paths: BTreeMap<String, std::path::PathBuf>,
    pending_marker: Stamp,
    ticks_since_sweep: u8,
}

/// One watcher step on the current session store snapshot, project store
/// stamp and Claude runtime stamps. The first step only primes.
fn step(
    watch: &mut Watch,
    store: Arc<CutexSessionStore>,
    projects: Option<crate::agent_management::RosterStamp>,
    claude: ClaudeStamps,
) -> Changes {
    let projects_changed = watch.primed && projects != watch.projects;
    watch.projects = projects;
    let claude_runtime_changed = watch.primed && claude.selected != watch.claude.selected;
    // A pending repin written or removed: the session's resource changed
    // (sessions that appeared are reported as added).
    let pending_changed = if watch.primed {
        claude
            .pending
            .iter()
            .filter(|(id, now)| { watch.claude.pending.get(*id).is_some_and(|before| before != *now)
            })
            .map(|(id, _)| id.clone())
            .collect()
    } else {
        Vec::new()
    };
    watch.claude = claude;
    let same_store = watch.store.as_ref().is_some_and(|known| Arc::ptr_eq(known, &store));
    let mut changes = Changes::default();
    if !same_store {
        let now = fingerprints(&store);
        if watch.primed {
            changes = diff(&watch.sessions, &now);
        }
        watch.sessions = now;
        watch.store = Some(store);
    }
    changes.projects_changed = projects_changed;
    changes.claude_runtime_changed = claude_runtime_changed;
    for id in pending_changed {
        if !changes.changed.contains(&id) && !changes.added.contains(&id) {
            changes.changed.push(id);
        }
    }
    changes.changed.sort();
    watch.primed = true;
    changes
}

pub(crate) fn event_params(changes: &Changes, host_id: &str) -> Value {
    let mut params = json!({
        "added": changes.added,
        "removed": changes.removed,
        "changed": changes.changed,
        "projectsChanged": changes.projects_changed,
        "hostId": host_id,
    });
    // Only when set, so the usual event keeps its earlier shape.
    if changes.claude_runtime_changed {
        params["claudeRuntimeChanged"] = json!(true);
    }
    params
}

/// The roster (projects) commit stamp; SQL commits are not visible as file
/// timestamps.
fn projects_stamp() -> anyhow::Result<Option<crate::agent_management::RosterStamp>> {
    Ok(crate::agent_management::roster_stamp(
        &crate::config::paths::runtime_dir()?.join("agent-management").join("v1"),
    ))
}

static WATCH: Mutex<Option<Watch>> = Mutex::new(None);

fn inactive_cached_sessions(watch: &Watch, cached: impl IntoIterator<Item = String>) -> Vec<String> {
    cached.into_iter().filter(|id| !watch.sessions.get(id).is_some_and(|row| row.archive_state == "active")).collect()
}

fn poll() -> anyhow::Result<()> {
    let projects = projects_stamp()?;
    let cached = super::session_cache_lifecycle::cached_sessions();
    let (changes, forgotten) = {
        let mut guard = WATCH.lock().unwrap_or_else(|e| e.into_inner());
        let watch = guard.get_or_insert_with(Watch::default);
        let changes = keyed_step(watch, projects)?;
        let forgotten = inactive_cached_sessions(watch, cached);
        (changes, forgotten)
    };
    // A budgeted delta page may not have reached a newly cached session yet.
    // Resolve candidates against the authoritative row after dropping WATCH;
    // both a stale page and a transient read error must preserve active caches.
    for session in forgotten { forget_confirmed_inactive(&session); }
    if changes.is_empty() {
        return Ok(());
    }
    let repository = super::repository::management_v2_repository()?;
    super::server::append_cutex_event(
        repository,
        HOST_EVENT_SESSION_ID,
        super::model::EventCorrelation::default(),
        SESSIONS_CHANGED_EVENT,
        event_params(&changes, &crate::platform::host::current_host_name()),
    )
}

fn confirmed_inactive<E>(state: Result<Option<bool>, E>) -> bool {
    matches!(state, Ok(None | Some(false)))
}

fn forget_confirmed_inactive(session: &str) {
    if confirmed_inactive(crate::session::store::shared_session_row(session).map(|row| row.map(|row| row.is_active()))) {
        super::session_cache_lifecycle::forget(session);
    }
}

fn watch_row(watch: &mut Watch, record: &Arc<CutexSessionRecord>) {
    let id = &record.cutex_session_id;
    if let Some(session) = record.claude_session.as_ref().filter(|_| record.is_active()) {
        let path = session.state_dir.join(crate::runtime::claude_pin::PENDING_FILE);
        if watch.pending_paths.get(id) != Some(&path) {
            watch.pending_paths.insert(id.clone(), path);
            watch.ticks_since_sweep = SWEEP_TICKS;
        }
    } else {
        watch.pending_paths.remove(id);
        watch.claude.pending.remove(id);
    }
}

// Check the marker before the files so a concurrent writer can trigger
// another pass. Older writers, direct edits and missed timestamps converge
// within ten successful polls even when the session cursor never advances.
const SWEEP_TICKS: u8 = 10;

fn refresh_pending(
    watch: &mut Watch,
    changes: &mut Changes,
    marker: Stamp,
    mut read: impl FnMut(&Path) -> Stamp,
) {
    watch.ticks_since_sweep += 1;
    if watch.primed && marker == watch.pending_marker && watch.ticks_since_sweep < SWEEP_TICKS {
        return;
    }
    watch.pending_marker = marker;
    watch.ticks_since_sweep = 0;
    for (id, path) in &watch.pending_paths {
        let now = read(path);
        let old = watch.claude.pending.entry(id.clone()).or_insert(now);
        if watch.primed && *old != now && !changes.added.contains(id) {
            changes.changed.push(id.clone());
        }
        *old = now;
    }
}

/// One budgeted feed page per tick. A gap rebuilds fingerprints once from
/// bounded catalog pages, capturing the feed head before those pages.
fn keyed_step(watch: &mut Watch, projects: Option<crate::agent_management::RosterStamp>) -> anyhow::Result<Changes> {
    use crate::session::store::{
        session_changes_at, session_page_at, shared_session_row_at, SessionChanges,
    };
    use crate::store::PageBudget;
    let path = crate::session::store::cutex_sessions_path()?;
    let mut changes = Changes::default();
    let delta = watch
        .cursor
        .as_ref()
        .map(|cursor| session_changes_at(&path, cursor, PageBudget::DELTA_DEFAULT))
        .transpose()?;
    match delta.flatten() {
        Some(SessionChanges::Page {
            changes: rows,
            cursor,
            ..
        }) => {
            for change in rows {
                let record = if change.deleted {
                    None
                } else {
                    shared_session_row_at(&path, &change.key)?
                };
                if let Some(record) = record {
                    let now = Fingerprint::of(&record);
                    match watch
                        .sessions
                        .insert(record.cutex_session_id.clone(), now.clone())
                    {
                        None => changes.added.push(record.cutex_session_id.clone()),
                        Some(old) if old != now => {
                            changes.changed.push(record.cutex_session_id.clone())
                        }
                        Some(_) => {}
                    }
                    watch_row(watch, &record);
                } else {
                    if watch.sessions.remove(&change.key).is_some() {
                        changes.removed.push(change.key.clone());
                    }
                    watch.pending_paths.remove(&change.key);
                    watch.claude.pending.remove(&change.key);
                }
            }
            watch.cursor = Some(cursor);
        }
        _ => {
            let mut sessions = BTreeMap::new();
            let mut head = None;
            watch.pending_paths.clear();
            watch.ticks_since_sweep = SWEEP_TICKS;
            for retired in [false, true] {
                let mut cursor = None;
                loop {
                    let Some(page) = session_page_at(
                        &path,
                        retired,
                        cursor.as_deref(),
                        PageBudget::LIST_DEFAULT,
                    )?
                    else {
                        break;
                    };
                    if head.is_none() {
                        head = Some(page.change_cursor);
                    }
                    for record in page.rows {
                        watch_row(watch, &record);
                        sessions.insert(record.cutex_session_id.clone(), Fingerprint::of(&record));
                    }
                    cursor = page.next;
                    if cursor.is_none() {
                        break;
                    }
                }
            }
            if watch.primed {
                changes = diff(&watch.sessions, &sessions);
            }
            watch.claude.pending.retain(|id, _| watch.pending_paths.contains_key(id));
            watch.sessions = sessions;
            watch.cursor = head;
        }
    }
    let selected = crate::runtime::claude::deployment_path().ok().and_then(|path| stamp(&path));
    if watch.primed {
        changes.projects_changed = projects != watch.projects;
        changes.claude_runtime_changed = selected != watch.claude.selected;
    }
    let marker = if watch.pending_paths.is_empty() {
        None
    } else {
        crate::runtime::claude_pin::pending_marker().ok().and_then(|path| stamp(&path))
    };
    refresh_pending(watch, &mut changes, marker, stamp);
    watch.projects = projects;
    watch.claude.selected = selected;
    watch.primed = true;
    changes.added.sort();
    changes.added.dedup();
    changes.changed.sort();
    changes.changed.dedup();
    changes.removed.sort();
    changes.removed.dedup();
    Ok(changes
    )
}

/// Management serve: watch the session and project stores for
/// `cutex/sessions/changed`.
pub fn start_watcher() -> anyhow::Result<()> {
    std::thread::Builder::new().name("cutex-sessions-watch".into()).spawn(|| {
        let mut failing = false;
        loop {
            match poll() {
                Ok(()) => failing = false,
                Err(error) => {
                    if !failing {
                        eprintln!("sessions watcher: {error:#}");
                    }
                    failing = true;
                }
            }
            checked_operation!(RetrySleep, std::thread::sleep(WATCH_INTERVAL));
        }
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_sweeps_follow_cross_process_changes_and_bound_idle_reads() {
        for count in [0, 8, 500] {
            let mut watch = Watch::default();
            watch.pending_paths = (0..count).map(|i| (i.to_string(), i.to_string().into())).collect();
            let mut changes = Changes::default();
            refresh_pending(&mut watch, &mut changes, None, |_| None);
            watch.primed = true;
            let mut reads = 0;
            for _ in 0..60 {
                refresh_pending(&mut watch, &mut changes, None, |_| { reads += 1; None });
            }
            assert_eq!(reads, 6 * count);
            assert!(changes.is_empty());
            if count == 0 { continue; }
            let present = Some((SystemTime::UNIX_EPOCH, 42));
            refresh_pending(&mut watch, &mut changes, present, |p| (p == Path::new("0")).then_some(present).flatten());
            assert_eq!(changes.changed, ["0"]);
            changes.changed.clear();
            refresh_pending(&mut watch, &mut changes, None, |_| None);
            assert_eq!(changes.changed, ["0"]);
            changes.changed.clear();
            for _ in 0..SWEEP_TICKS {
                refresh_pending(&mut watch, &mut changes, None, |p| if p == Path::new("1") { present } else { None });
            }
            assert_eq!(changes.changed, ["1"]);
        }
    }

    #[test]
    fn incomplete_change_page_does_not_evict_an_active_or_unknown_session() {
        let watch = Watch::default();
        let candidates = inactive_cached_sessions(&watch, ["new-active-session".to_string()]);
        assert_eq!(candidates.len(), 1);
        assert!(!confirmed_inactive::<()>(Ok(Some(true))));
        assert!(!confirmed_inactive::<()>(Err(())));
        assert!(confirmed_inactive::<()>(Ok(None)));
        assert!(confirmed_inactive::<()>(Ok(Some(false))));
    }

    #[test]
    fn session_beyond_the_watch_page_keeps_its_lineage_until_durable_deletion() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::sessions_watch::tests::session_beyond_the_watch_page_keeps_its_lineage_until_durable_deletion",
        ) {
            return;
        }
        let id = format!("cutex.page-tail-{}", uuid::Uuid::new_v4());
        let path = crate::session::store::cutex_sessions_path().unwrap();
        crate::session::store::with_locked_session_rows(&path, |rows| {
            rows.insert_session(id.clone(), record(&id, "tail"));
            rows.commit()?;
            Ok(())
        }).unwrap();
        super::super::subagent_lineage::record_edge(&id, "root", "child", "root");
        let watch = Watch::default(); // its budgeted page has not reached id
        for candidate in inactive_cached_sessions(&watch, [id.clone()]) { forget_confirmed_inactive(&candidate); }
        assert!(super::super::subagent_lineage::is_descendant(&id, "root", "child"));
        crate::session::store::with_locked_session_rows(&path, |rows| {
            rows.remove_session(&id);
            rows.commit()?;
            Ok(())
        }).unwrap();
        forget_confirmed_inactive(&id);
        assert!(!super::super::session_cache_lifecycle::cached_sessions().contains(&id));
    }

    #[test]
    fn cache_reclamation_keeps_active_sessions_and_forgets_retired_and_deleted() {
        let prefix = uuid::Uuid::new_v4().to_string();
        let active = format!("cutex.active-{prefix}");
        let retired = format!("cutex.retired-{prefix}");
        let deleted = format!("cutex.deleted-{prefix}");
        for id in [&active, &retired, &deleted] {
            super::super::subagent_lineage::record_edge(id, "root", "child", "root");
        }
        let mut archived = record(&retired, "retired");
        archived.archive_state = crate::session::model::CutexSessionArchiveState::Retired;
        let mut watch = Watch::default();
        watch.sessions = fingerprints(&store(&[record(&active, "active"), archived]));
        let forgotten = inactive_cached_sessions(&watch, [active.clone(), retired.clone(), deleted.clone()]);
        assert_eq!(forgotten, [retired.clone(), deleted.clone()]);
        for id in forgotten { super::super::session_cache_lifecycle::forget(&id); }
        assert!(super::super::subagent_lineage::is_descendant(&active, "root", "child"));
        let cached = super::super::session_cache_lifecycle::cached_sessions();
        assert!(!cached.contains(&retired) && !cached.contains(&deleted));
        super::super::session_cache_lifecycle::forget(&active);
    }

    fn record(id: &str, name: &str) -> CutexSessionRecord {
        let mut record = CutexSessionRecord::new_at(
            id.to_string(),
            None,
            crate::platform::host::current_host_name(),
            "/tmp".to_string(),
            None,
            "2026-10-15T00:00:00Z".to_string(),
        )
        .expect("session fixture");
        record.formal_agent_name = Some(name.to_string());
        record
    }

    fn store(records: &[CutexSessionRecord]) -> Arc<CutexSessionStore> {
        let mut store = CutexSessionStore::default();
        for record in records {
            store.sessions.insert(record.cutex_session_id.clone(), record.clone());
        }
        Arc::new(store)
    }

    #[test]
    fn primes_then_reports_added_removed_and_changed_sessions() {
        let mut watch = Watch::default();
        let director = record("cutex.d", "director");
        let first = store(&[director.clone()]);
        assert!(step(&mut watch, first.clone(), None, ClaudeStamps::default()).is_empty(), "first step only primes");
        assert!(step(&mut watch, first, None, ClaudeStamps::default()).is_empty(), "same snapshot");

        // agent_create in another process: the new session appears.
        let mut worker = record("cutex.w", "worker");
        let created = step(&mut watch, store(&[director.clone(), worker.clone()]), None, ClaudeStamps::default(),);
        assert_eq!(created.added, vec!["cutex.w".to_string()]);
        assert!(created.removed.is_empty() && created.changed.is_empty() && !created.projects_changed);
        worker.stamp_created_by_at_creation(Some(&crate::session::model::SessionCreatedBy::Owner)).unwrap();
        let provenance = step(&mut watch, store(&[director.clone(), worker.clone()]), None, ClaudeStamps::default(),);
        assert_eq!(provenance.changed, vec!["cutex.w".to_string()], "creation-time stamp invalidates early observer materialization");

        // Runtime-only updates (timestamps, generation) are not reported.
        let mut busy = worker.clone();
        busy.updated_at = "2026-10-15T01:00:00Z".into();
        busy.runtime_generation += 1;
        assert!(step(&mut watch, store(&[director.clone(), busy.clone()]), None, ClaudeStamps::default()).is_empty());

        let mut grouped = busy.clone();
        grouped.agent_groups.push("project:p".into());
        let regrouped = step(&mut watch, store(&[director.clone(), grouped]), None, ClaudeStamps::default(),);
        assert_eq!(regrouped.changed, vec!["cutex.w".to_string()]);

        let removed = step(&mut watch, store(&[director]), None, ClaudeStamps::default(),);
        assert_eq!(removed.removed, vec!["cutex.w".to_string()]);
    }

    #[test]
    fn project_store_writes_are_reported() {
        let mut watch = Watch::default();
        let snapshot = store(&[record("cutex.d", "director")]);
        let at = |seq| Some(("epoch".to_string(), seq));
        assert!(step(&mut watch, snapshot.clone(), at(1), ClaudeStamps::default()).is_empty());
        assert!(step(&mut watch, snapshot.clone(), at(1), ClaudeStamps::default()).is_empty());
        let changes = step(&mut watch, snapshot, at(2), ClaudeStamps::default());
        assert!(changes.projects_changed && changes.added.is_empty());
        let params = event_params(&changes, "host");
        assert_eq!(params["projectsChanged"], json!(true));
        assert_eq!(params["hostId"], json!("host"));
        super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": SESSIONS_CHANGED_EVENT,
            "params": params,
        }))
        .expect("event matches the method schema");
    }

    #[test]
    fn claude_pins_pending_repins_and_the_selected_runtime_are_reported() {
        let mut watch = Watch::default();
        let at = |secs| Some((SystemTime::UNIX_EPOCH + Duration::from_secs(secs), 10));
        let claude = |selected: Stamp, pending: Stamp| ClaudeStamps {
            selected,
            pending: [("cutex.c".to_string(), pending)].into(),
        };
        let snapshot = store(&[record("cutex.c", "claude")]);
        assert!(step(&mut watch, snapshot.clone(), None, claude(at(1), None)).is_empty());
        assert!(step(&mut watch, snapshot.clone(), None, claude(at(1), None)).is_empty());

        // A deferred repin writes the pending file; applying it removes it.
        let deferred = step(&mut watch, snapshot.clone(), None, claude(at(1), at(5)));
        assert_eq!(deferred.changed, vec!["cutex.c".to_string()]);
        assert!(!deferred.claude_runtime_changed);
        assert_eq!(step(&mut watch, snapshot.clone(), None, claude(at(1), None)).changed, vec!["cutex.c".to_string()]);

        // `cutex human claude install`: the selected runtime changed.
        let installed = step(&mut watch, snapshot.clone(), None, claude(at(2), None));
        assert!(installed.claude_runtime_changed && installed.changed.is_empty());
        let params = event_params(&installed, "host");
        assert_eq!(params["claudeRuntimeChanged"], json!(true));
        super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": SESSIONS_CHANGED_EVENT,
            "params": params,
        }))
        .expect("event matches the method schema");
        assert!(event_params(&deferred, "host").get("claudeRuntimeChanged").is_none());
    }

    #[test]
    fn schema_refuses_unknown_params() {
        assert!(super::super::contract_validation::validate_cutex_event_message(&json!({
            "method": SESSIONS_CHANGED_EVENT,
            "params": {"added": [], "removed": [], "changed": [], "projectsChanged": false, "hostId": "h", "extra": 1},
        }))
        .is_err());
    }

    /// The bug: Agent Management runs in the Agent Bus process, whose journal
    /// appends never reach Management's live subscribers. The watcher turns
    /// the resulting store write into a live host event.
    #[test]
    fn a_session_created_by_another_process_reaches_live_subscribers() {
        if crate::test_support::test_runs_in_private_home(
            "management::v2::sessions_watch::tests::a_session_created_by_another_process_reaches_live_subscribers",
        ) {
            return;
        }
        use super::super::model::{CutexMessage, EventCorrelation, EventSource, PendingEvent};
        use super::super::repository::{management_v2_repository, EventRepository, ReplayQuery};

        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        *WATCH.lock().unwrap_or_else(|e| e.into_inner()) = None;
        let host = crate::platform::host::current_host_name();
        let director = record("cutex.00000000-0000-0000-0000-0000000000d1", "director");
        let mut before = CutexSessionStore::default();
        before.sessions.insert(director.cutex_session_id.clone(), director.clone());
        crate::session::store::save_cutex_session_store(&before).expect("seed store");

        let repository = management_v2_repository().expect("repository");
        poll().expect("prime");
        let subscription = repository
            .page_and_subscribe(ReplayQuery { limit: 1000, ..ReplayQuery::default() }, 64,)
            .expect("subscribe");

        // `cutex agent serve`: its own repository instance on the same journal.
        let agent_bus = EventRepository::open(repository.root(), host.clone()).expect("second process");
        agent_bus
            .append(PendingEvent {
                cutex_session_id: director.cutex_session_id.clone(),
                host_id: host.clone(),
                source: EventSource::Cutex,
                schema: None,
                correlation: EventCorrelation::default(),
                native: None,
                cutex: Some(CutexMessage {
                    method: "cutex/test/otherProcess".into(),
                    params: json!({}),
                }),
            })
            .expect("append from the other process");
        let worker = record("cutex.00000000-0000-0000-0000-0000000000a1", "worker");
        let mut after = before.clone();
        after.sessions.insert(worker.cutex_session_id.clone(), worker.clone());
        crate::session::store::save_cutex_session_store(&after).expect("adopt");
        // Other background producers may publish to this process concurrently.
        // The contract here is that the other repository's exact test append
        // is not delivered, rather than that the whole host is silent.
        let drain = |duration: Duration| {
            let until = std::time::Instant::now() + duration;
            let mut events = Vec::new();
            while let Some(left) = until.checked_duration_since(std::time::Instant::now()) {
                match subscription.receiver.recv_timeout(left) {
                    Ok(event) => events.push(event),
                    Err(_) => break,
                }
            }
            events
        };
        for event in drain(Duration::from_millis(50)) {
            assert!(event.cutex.as_ref().is_none_or(|m|m.method != "cutex/test/otherProcess"),
                "appends of another process are not published live");
        }

        poll().expect("watch");
        let event = drain(Duration::from_secs(1)).into_iter().find(|event| {event.cutex.as_ref()
            .is_some_and(|m| {m.method == SESSIONS_CHANGED_EVENT && m.params["added"] == json!([worker.cutex_session_id])
                })
            })
            .expect("live host event for the newly adopted worker");
        assert_eq!(event.cutex_session_id, HOST_EVENT_SESSION_ID);
        let message = event.cutex.expect("cutex message");
        assert_eq!(message.method, SESSIONS_CHANGED_EVENT);
        assert_eq!(message.params["added"], json!([worker.cutex_session_id]));
        poll().expect("unchanged");
        assert!(drain(Duration::from_millis(50)).iter().all(|event|event.cutex.as_ref()
            .is_none_or(|m|m.method != SESSIONS_CHANGED_EVENT || m.params["added"] != json!([worker.cutex_session_id]))),
            "unchanged worker must not be announced again");
    }
}
