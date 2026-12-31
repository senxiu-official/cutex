use super::*;
use crate::management::v2::model::EventEnvelope;
use crate::management::v2::repository::{management_v2_repository, ReplayError, ReplayQuery};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

static STARTED: Mutex<bool> = Mutex::new(false);
static DAEMON: AtomicBool = AtomicBool::new(false);

pub(crate) fn daemon_start() -> Result<()> {
    DAEMON.store(true, Ordering::Release);
    start_if_enabled()
}

pub(crate) fn start_if_enabled() -> Result<()> {
    if !DAEMON.load(Ordering::Acquire) {
        return Ok(());
    }
    let store = Store::for_host()?;
    let Some(db) = store.reader()? else {
        return Ok(());
    };
    if !enabled_any(&db)? {
        return Ok(());
    }
    let mut started = STARTED.lock().unwrap_or_else(|e| e.into_inner());
    if *started {
        return Ok(());
    }
    std::thread::Builder::new()
        .name("cutex-agenda-events".into())
        .spawn(move || {
            let mut previous_error = String::new();
            let mut candidate_cursor = 0i64;
            let mut approval_cursor = 0i64;
            loop {
                // Recheck while sharing the same lifecycle lock as a concurrent enable.
                {
                    let mut started = STARTED.lock().unwrap_or_else(|e| e.into_inner());
                    if matches!(
                        store
                            .reader()
                            .and_then(|r| r.map_or(Ok(false), |db| enabled_any(&db))),
                        Ok(false)
                    ) {
                        *started = false;
                        return;
                    }
                }
                match page(&store).and_then(|more| {
                    let recovery = reconcile_candidates(&store, &mut candidate_cursor)?;
                    let approvals = super::selection::ApprovalSelection::reconcile(
                        &store,
                        &mut approval_cursor,
                    )?;
                    Ok(backfill(&store)? || recovery || approvals || more)
                }) {
                    Ok(more) => {
                        previous_error.clear();
                        if more {
                            std::thread::sleep(Duration::from_millis(50));
                            continue;
                        }
                    }
                    Err(e) => {
                        let detail = format!("{e:#}");
                        if detail != previous_error {
                            eprintln!("project agenda projection unavailable: {detail}");
                            previous_error = detail;
                        }
                    }
                }
                std::thread::sleep(Duration::from_secs(2));
            }
        })?;
    *started = true;
    Ok(())
}

fn enabled_any(db: &Connection) -> Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM agenda_settings WHERE choice='on' OR (choice='inherit' AND ?1))",[DEFAULT_ENABLED],|r|r.get(0))?)
}

// A candidate can precede its original ask commit. Page past missing asks and
// revisit them on the next sweep, including after a restart or a switch cycle.
pub(crate) fn reconcile_candidates(store: &Store, after: &mut i64) -> Result<bool> {
    let Some(db) = store.reader()? else {
        return Ok(false);
    };
    let mut q = db.prepare("SELECT c.rowid,c.project,c.host,c.ask_id FROM agenda_candidates c JOIN agenda_selections s USING(project,actor,operation,action_id) JOIN agenda_settings p ON p.project=c.project WHERE c.rowid>?1
        AND s.applied_ask IS NULL AND (p.choice='on' OR (p.choice='inherit' AND ?2)) ORDER BY c.rowid LIMIT 32")?;
    let rows = q
        .query_map(params![*after, DEFAULT_ENABLED], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(q);
    drop(db);
    if rows.is_empty() {
        *after = 0;
        return Ok(false);
    }
    let asks = crate::asks::store::AskStore::open_default()?;
    let (_, sources) = asks.agenda_sources(rows.iter().map(|(_, _, host, id)| (id.as_str(), host.as_str())))?;
    for ((cursor, project, host, _), source) in rows.iter().zip(sources) {
        if let Some(source) = source {
            if store.origin(host, &source.ask)?.as_deref() == Some(project.as_str()) {
                store.observe_source(
                    project,
                    host,
                    &source.ask,
                    source.answer.as_ref(),
                    source.lineage.as_ref(),
                )?;
            }
        }
        *after = *cursor;
    }
    if rows.len() < 32 {
        *after = 0;
    }
    Ok(rows.len() == 32)
}

/// A first manual binding can postdate its children and follow-ups. Read
/// immutable lineage in bounded pages; keep proof of scope in the sidecar.
fn backfill(store: &Store) -> Result<bool> {
    const LIMIT: usize = 32;
    let Some(db) = store.reader()? else {
        return Ok(false);
    };
    let next: Option<(String, i64, String)> = db
        .query_row(
            "SELECT s.project,s.revision,coalesce(h.after_key,'')
        FROM agenda_settings s LEFT JOIN agenda_history h USING(project)
        WHERE (s.choice='on' OR (s.choice='inherit' AND ?1)) AND coalesce(h.complete,0)=0
        AND EXISTS(SELECT 1 FROM agenda_members m WHERE m.project=s.project)
        ORDER BY s.project LIMIT 1",
            [DEFAULT_ENABLED],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let asks = crate::asks::store::AskStore::open_default;
    let host = crate::platform::host::current_host_name();
    if let Some((project, revision, after)) = next {
        let asks = asks()?;
        let rows = asks.agenda_lineage_page(&after, LIMIT)?;
        let local: Vec<_> = rows.iter().filter(|(_, edge)| edge.reference.host_id() == host).collect();
        let (outbox, sources) = asks.agenda_sources(local.iter().map(|(_, edge)| (edge.reference.id(), host.as_str())))?;
        let mut gap = false;
        let mut observed = std::collections::BTreeMap::new();
        for ((_, edge), source) in local.into_iter().zip(sources) {
            let Some(source) = source else {
                gap = true;
                continue;
            };
            if store.origin(&host, &source.ask)?.as_deref() == Some(&project) {
                store.observe_source(
                    &project,
                    &host,
                    &source.ask,
                    source.answer.as_ref(),
                    Some(edge),
                )?;
                observed.insert(edge.reference.id(), project.as_str());
            }
        }
        if !observed.is_empty() {
            store_routes(store, &host, &outbox, &observed)?;
        }
        let last = rows.last().map_or(after.as_str(), |(k, _)| k.as_str());
        store.writer()?.execute("INSERT INTO agenda_history(project,after_key,complete,partial)
            SELECT ?1,?2,?3,?4 WHERE EXISTS(SELECT 1 FROM agenda_settings WHERE project=?1 AND revision=?5)
            ON CONFLICT(project) DO UPDATE SET after_key=excluded.after_key,complete=excluded.complete,
            partial=agenda_history.partial OR excluded.partial WHERE agenda_history.after_key=?6",
            params![project,last,rows.len()<LIMIT,gap,revision,after])?;
        return Ok(true);
    }
    let mut q=db.prepare("SELECT m.project,m.ask_id FROM agenda_members m JOIN agenda_work w USING(project,host,ask_id) JOIN agenda_settings s ON s.project=m.project WHERE w.hydrated=0 AND m.host=?1
        AND (s.choice='on' OR (s.choice='inherit' AND ?2)) LIMIT ?3")?;
    let pending = q
        .query_map(params![host, DEFAULT_ENABLED, LIMIT as i64], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if pending.is_empty() {
        if db.query_row(
            "SELECT EXISTS(SELECT 1 FROM agenda_source_cursor WHERE singleton=1 AND history_gap=1)",
            [],
            |r| r.get::<_, bool>(0),
        )? {
            store.writer()?.execute("UPDATE agenda_source_cursor SET history_gap=0 WHERE singleton=1 AND NOT EXISTS(
                SELECT 1 FROM agenda_members m JOIN agenda_work w USING(project,host,ask_id) JOIN agenda_settings s ON s.project=m.project WHERE w.hydrated=0 AND (s.choice='on' OR (s.choice='inherit' AND ?1)))",[DEFAULT_ENABLED])?;
        }
        return Ok(false);
    }
    apply_events(store, pending.iter().map(|(_, id)| id.as_str()).collect())?;
    Ok(true)
}

// Keep the binding so a later verified event can repair it. Clear the latest
// result and count this delegation as unknown until its provenance matches.
fn mark_unverified(store: &Store, host: &str, id: &str, verified: Option<&str>) -> Result<()> {
    let Some(db) = store.reader()? else { return Ok(()); };
    let mut q = db.prepare(
        "SELECT m.project,m.agenda FROM (SELECT project FROM agenda_settings WHERE choice='on' OR (choice='inherit' AND ?4)) s
         CROSS JOIN agenda_members m ON m.project=s.project AND m.host=?1 AND m.ask_id=?2
         CROSS JOIN agenda_work w ON (w.project,w.host,w.ask_id)=(m.project,m.host,m.ask_id)
         WHERE m.project IS NOT ?3 AND (w.hydrated!=-1 OR w.state!='unknown')"
    )?;
    let rows = q.query_map(params![host,id,verified,DEFAULT_ENABLED], |r|
        Ok((r.get::<_,String>(0)?, r.get::<_,String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (project, agenda) in rows {
        let changed = store.writer()?.execute(
            "UPDATE agenda_work SET state='unknown',hydrated=-1,title='',result_at=NULL,result_preview=NULL,answer_revision=NULL
             WHERE project=?1 AND host=?2 AND ask_id=?3 AND EXISTS(SELECT 1 FROM agenda_members m
             JOIN agenda_settings s ON m.project=s.project WHERE m.project=?1 AND m.host=?2 AND m.ask_id=?3
             AND m.agenda=?4 AND (s.choice='on' OR (s.choice='inherit' AND ?5)))",
            params![project,host,id,agenda,DEFAULT_ENABLED])?;
        if changed > 0 {
            crate::management::v2::project_agendas::invalidate(&project, &json!({"agendaId":agenda}))?;
        }
    }
    Ok(())
}

fn ask_key(event: &EventEnvelope) -> Option<&str> {
    let message = event.cutex.as_ref()?;
    if !message.method.starts_with("cutex/ask/") && !message.method.starts_with("cutex/delegation/")
    {
        return None;
    }
    let params = &message.params;
    params["askId"]
        .as_str()
        .or_else(|| params.pointer("/ask/askId").and_then(Value::as_str))
}

fn page(store: &Store) -> Result<bool> {
    let Some(db) = store.reader()? else {
        return Ok(false);
    };
    if !enabled_any(&db)? {
        return Ok(false);
    }
    let pos: Option<(String, String, bool)> = db
        .query_row(
            "SELECT stream,cursor,history_gap FROM agenda_source_cursor WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let repo = management_v2_repository()?;
    let query = ReplayQuery {
        stream_id: pos.as_ref().map(|v| v.0.clone()),
        after: pos
            .as_ref()
            .filter(|v| !v.1.is_empty())
            .map(|v| v.1.clone()),
        limit: 128,
        cutex_session_id: None,
    };
    let (page, gap, reset) = match repo.page(query) {
        Ok(page) => (page, pos.as_ref().is_some_and(|v| v.2), false),
        Err(ReplayError::StreamChanged { .. } | ReplayError::CursorExpired { .. }) => (
            repo.page(ReplayQuery {
                limit: 128,
                ..Default::default()
            })?,
            true,
            true,
        ),
        Err(e) => return Err(e.into()),
    };
    let cursor = page
        .events
        .last()
        .map(|e| e.cursor.as_str())
        .or(page.checkpoint.cursor.as_deref())
        .unwrap_or_default();
    if cursor.is_empty() && !reset {
        return Ok(false);
    }
    if !reset
        && pos
            .as_ref()
            .is_some_and(|v| v.0 == page.stream_id && v.1 == cursor)
    {
        return Ok(false);
    }
    let ids: BTreeSet<_> = page.events.iter().filter_map(ask_key).collect();
    apply_events(store, ids)?;
    // Entries are revision/source-key idempotent. An interrupted pass resumes
    // from the last fully applied page, including across an older backend run.
    let mut db = store.writer()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if reset {
        mark_gap(&tx)?;
    }
    tx.execute("INSERT INTO agenda_source_cursor VALUES(1,?1,?2,?3)
        ON CONFLICT(singleton) DO UPDATE SET stream=excluded.stream,cursor=excluded.cursor,history_gap=excluded.history_gap",
        params![page.stream_id,cursor,gap])?;
    tx.commit()?;
    Ok(page.has_more)
}

pub(super) fn apply_events(store: &Store, ids: BTreeSet<&str>) -> Result<()> {
    if ids.is_empty() { return Ok(()); }
    let asks = crate::asks::store::AskStore::open_default()?;
    let host = crate::platform::host::current_host_name();
    let (outbox, sources) = asks.agenda_sources(ids.iter().map(|id| (*id, host.as_str())))?;
    let mut verified = std::collections::BTreeMap::new();
    for (id, source) in ids.into_iter().zip(sources) {
        let Some(source) = source else {
            mark_unverified(store, &host, id, None)?;
            continue;
        };
        let origin = store.origin(&host, &source.ask)?;
        mark_unverified(store, &host, id, origin.as_deref())?;
        if let Some(project) = origin {
            store.observe_source(&project, &host, &source.ask, source.answer.as_ref(), source.lineage.as_ref())?;
            verified.insert(id, project);
        }
    }
    store_routes(store, &host, &outbox, &verified)
}

fn store_routes(
    store: &Store,
    host: &str,
    outbox: &crate::asks::store::AskState,
    projects: &std::collections::BTreeMap<&str, impl AsRef<str>>,
) -> Result<()> {
    let mut deliveries = std::collections::BTreeMap::<&str, Vec<_>>::new();
    for record in outbox.deliveries.values().filter(|d| projects.contains_key(d.ask_id.as_str())) {
        deliveries.entry(&record.ask_id).or_default().push(record);
    }
    for (id, records) in deliveries {
        let routes = super::result_notices::group_routes(outbox, records);
        super::result_notices::store_member_routes(store, projects[id].as_ref(), host, id, routes)?;
    }
    Ok(())
}

fn mark_gap(tx: &Transaction<'_>) -> Result<()> {
    tx.execute(
        "UPDATE agenda_work SET hydrated=0 WHERE EXISTS(SELECT 1 FROM agenda_members m WHERE
            (m.project,m.host,m.ask_id)=(agenda_work.project,agenda_work.host,agenda_work.ask_id))",
        [],
    )?;
    tx.execute("DELETE FROM agenda_history", [])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn project_agendas_cursor_expiry_rehydrates_previously_complete_bindings() {
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let store = Store::for_host().unwrap();
        let asks = crate::asks::store::AskStore::open_default().unwrap();
        let host = crate::platform::host::current_host_name();
        let project = "p";
        store.set_choice(project, "enable", 0, Choice::On).unwrap();
        let owner = Actor {
            id: "owner",
            authority: Authority::Owner,
        };
        let agenda = store
            .action(
                project,
                &owner,
                "add",
                &serde_json::from_value(json!({"op":"create","title":"Status","goal":"Verify"}))
                    .unwrap(),
            )
            .unwrap()["agendaId"]
            .clone();
        let mut input = crate::asks::store::tests::new_ask("gap-source", "fresh");
        input.requester = crate::asks::model::Requester::Owner;
        let ask = asks
            .with_new_ask_state(&input, |s| {
                let (mut ask, _) = s.create_ask(input.clone(), chrono::Utc::now()).unwrap();
                ask.requester_project_id = Some(project.into());
                s.asks.insert(ask.ask_id.clone(), ask.clone().into());
                ask
            })
            .unwrap();
        store
            .observe_source(project, &host, &ask, None, None)
            .unwrap();
        store
            .action(
                project,
                &owner,
                "attach",
                &serde_json::from_value(json!({"op":"attach","agendaId":agenda,
            "askRef":{"hostId":host,"askId":ask.ask_id},"expectedBindingRevision":0}))
                .unwrap(),
            )
            .unwrap();
        let mut db = store.writer().unwrap();
        db.execute(
            "UPDATE agenda_work SET hydrated=1,title='old' WHERE project=?1",
            [project],
        )
        .unwrap();
        let tx = db.transaction().unwrap();
        mark_gap(&tx).unwrap();
        tx.execute(
            "INSERT INTO agenda_source_cursor VALUES(1,'stream','cursor',1)",
            [],
        )
        .unwrap();
        tx.commit().unwrap();
        for _ in 0..10 {
            if !backfill(&store).unwrap() {
                break;
            }
        }
        let observed: (String, i64) = db
            .query_row(
                "SELECT title,hydrated FROM agenda_work WHERE project=?1 AND ask_id=?2",
                params![project, ask.ask_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(observed, (ask.title, 1));
        assert!(!db
            .query_row(
                "SELECT history_gap FROM agenda_source_cursor WHERE singleton=1",
                [],
                |r| r.get::<_, bool>(0)
            )
            .unwrap());
    }
}
