//! Read-only projections, never inputs to a mutation or an authorization digest.
//! One verified WAL snapshot per view. Filtering happens before JSON decoding.
//! Before index installation SQLite may scan, but the decoded set is identical.
use super::{
    collection_window::read,
    model::*,
    store::{ask_state_from_owned_rows, AskState, AskStore},
};
use crate::management::v2::hot_store::{self, Rows};
use anyhow::Context;
use rusqlite::{Connection, OptionalExtension};
use std::{collections::BTreeSet, sync::Arc};

const ACTIVE: &str = "json_extract(CAST(value_json AS TEXT),'$.closed') IS NULL OR json_extract(CAST(value_json AS TEXT),'$.execution') IN ('queued','pendingReview','admitted','running')";
const LIVE_DELIVERIES: &str =
    "json_extract(CAST(value_json AS TEXT),'$.state') IN ('pending','queuedAsEvent')";
const JOB_COUNT: &str = "json_array_length(CAST(value_json AS TEXT),'$.jobs')";
const FIRST_JOB: &str = "json_extract(CAST(value_json AS TEXT),'$.jobs[0].jobId')";
const MULTIPLE_JOBS: &str = "CASE WHEN json_array_length(CAST(value_json AS TEXT),'$.jobs')>1 THEN json_extract(CAST(value_json AS TEXT),'$.jobs') END";
pub(super) fn prepare_jobs(db: &Connection, cold: bool) -> anyhow::Result<()> {
    let (table, prefix, index) = job_table(cold);
    db.execute_batch(&format!("CREATE INDEX IF NOT EXISTS {index} ON {table}({JOB_COUNT},{FIRST_JOB},row_key,{MULTIPLE_JOBS})
        WHERE {prefix}collection='asks' AND {JOB_COUNT}>0"))?;
    Ok(())
}
fn job_table(cold: bool) -> (&'static str, &'static str, &'static str) {
    if cold {
        ("asks_archive_rows", "", "asks_archive_jobs_v2")
    } else {
        (
            "hot_store_rows",
            "store='asks' AND ",
            "asks_overview_jobs_v2",
        )
    }
}
const APPROVAL: &str =
    "json_extract(CAST(value_json AS TEXT),'$.boundedContinuation.approval') IS NOT NULL";
const OPEN_QUESTION: &str = "json_extract(CAST(value_json AS TEXT),'$.state')='open'";
const RELATION: &str = "json_extract(CAST(value_json AS TEXT),'$.askId')";
pub(super) fn prepare(db: &Connection) -> anyhow::Result<()> {
    db.execute_batch("CREATE INDEX IF NOT EXISTS asks_overview_events_v1 ON hot_store_rows(json_extract(CAST(value_json AS TEXT),'$.cutexSessionId'),json_extract(CAST(value_json AS TEXT),'$.nativeMessageId'),row_key) WHERE store='asks' AND collection='events'")?;
    db.execute_batch("CREATE INDEX IF NOT EXISTS asks_overview_ids_v1 ON hot_store_rows(collection,row_key) WHERE store='asks'")?;
    for (name, kind, predicate) in [
        ("active", "asks", ACTIVE),
        ("approval", "asks", APPROVAL),
        ("deliveries", "deliveries", LIVE_DELIVERIES),
        ("questions", "questions", OPEN_QUESTION),
    ] {
        db.execute_batch(&format!("CREATE INDEX IF NOT EXISTS asks_overview_{name}_v1 ON hot_store_rows(row_key) WHERE store='asks' AND collection='{kind}' AND ({predicate})"))?;
    }
    db.execute_batch("CREATE INDEX IF NOT EXISTS asks_overview_owner_v1 ON hot_store_rows(json_extract(CAST(value_json AS TEXT),'$.ownerInputId'),row_key)
        WHERE store='asks' AND collection='deliveries' AND json_extract(CAST(value_json AS TEXT),'$.ownerInputId') IS NOT NULL")?;
    prepare_jobs(db, false)?;
    db.execute_batch(&format!("CREATE INDEX IF NOT EXISTS asks_overview_answers_v1 ON hot_store_rows({RELATION},row_key) WHERE store='asks' AND collection='answers'"))?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Scope {
    Active,
    Agent,
    Admission,
    Approvals,
    Controls,
}

// Preserve revision IDs, levels and receipt keys. Only the live delivery
// review needs a brief in this projection. SQLite keeps unsigned JSON numbers
// intact when replacing these string fields. Cold rows must first pass SHA.
pub(super) fn selected(db: &Connection, cold: bool, id: &str) -> anyhow::Result<AskRecord> {
    selected_with_brief(db, cold, id, false)
}

fn selected_with_brief(
    db: &Connection,
    cold: bool,
    id: &str,
    brief: bool,
) -> anyhow::Result<AskRecord> {
    find_summary(db, cold, id, brief)?.context("missing indexed ask")
}

fn find_summary(
    db: &Connection,
    cold: bool,
    id: &str,
    brief: bool,
) -> anyhow::Result<Option<AskRecord>> {
    let hot: Option<String> = db
        .prepare_cached(
            "SELECT json_set(CAST(value_json AS TEXT),'$.body.text',
        CASE WHEN ?2 THEN json_extract(CAST(value_json AS TEXT),'$.body.text') ELSE '' END,
        '$.revisions', json((SELECT json_group_array(json_set(value,'$.text',''))
            FROM json_each(CAST(r.value_json AS TEXT),'$.revisions'))))
        FROM hot_store_rows AS r WHERE store='asks' AND collection='asks' AND row_key=?1",
        )?
        .query_row(rusqlite::params![id, brief], |r| r.get(0))
        .optional()?;
    let ask: AskRecord = if let Some(json) = hot {
        if cold {
            anyhow::ensure!(!db.prepare_cached("SELECT EXISTS(SELECT 1 FROM asks_archive_rows WHERE collection='asks' AND row_key=?)")?.query_row([id],|r|r.get::<_,bool>(0))?,"ambiguous hot/cold ask");
        }
        serde_json::from_str(&json)?
    } else {
        // Verify the original archive bytes first, then decode only the
        // projected JSON. Keep arbitrary-precision sequence/revision fields.
        let Some(bytes) = read(db, cold, "asks", id)? else {
            return Ok(None);
        };
        summary_from_bytes(db, &bytes, brief)?
    };
    anyhow::ensure!(ask.ask_id == id, "ask key mismatch");
    Ok(Some(ask))
}

pub(super) fn summary_from_bytes(
    db: &Connection,
    bytes: &[u8],
    brief: bool,
) -> anyhow::Result<AskRecord> {
    let json: String = db
        .prepare_cached(
            "SELECT json_set(CAST(?1 AS TEXT),'$.body.text',
            CASE WHEN ?2 THEN json_extract(CAST(?1 AS TEXT),'$.body.text') ELSE '' END,
            '$.revisions',json((SELECT json_group_array(json_set(value,'$.text',''))
                FROM json_each(CAST(?1 AS TEXT),'$.revisions'))))",
        )?
        .query_row(rusqlite::params![bytes, brief], |r| r.get(0))?;
    Ok(serde_json::from_str(&json)?)
}

// The WITHOUT ROWID primary key carries value_json. SQLite's default
// estimate can prefer it over a partial index even when almost all asks
// are closed. Pin known projection indexes once installed.
fn hint(db: &Connection, index: &str) -> anyhow::Result<String> {
    let found = db
        .prepare_cached("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name=?)")?
        .query_row([index], |r| r.get::<_, bool>(0))?;
    Ok(if found {
        format!("INDEXED BY {index}")
    } else {
        String::new()
    })
}
fn keys(db: &Connection, kind: &str, predicate: &str) -> anyhow::Result<Vec<String>> {
    let index = match predicate {
        ACTIVE => "active",
        APPROVAL => "approval",
        LIVE_DELIVERIES => "deliveries",
        OPEN_QUESTION => "questions",
        "1" => "ids",
        _ => anyhow::bail!("unknown overview filter"),
    };
    let hint = hint(db, &format!("asks_overview_{index}_v1"))?;
    Ok(db.prepare(&format!("SELECT row_key FROM hot_store_rows {hint} WHERE store='asks' AND collection='{kind}' AND ({predicate})"))?
        .query_map([],|r|r.get(0))?.collect::<Result<Vec<_>,_>>()?)
}
fn attach(
    rows: &mut Rows,
    db: &Connection,
    cold: bool,
    kind: &str,
    id: &str,
) -> anyhow::Result<()> {
    let key = (kind.to_owned(), id.to_owned());
    if !rows.contains_key(&key) {
        if let Some(bytes) = read(db, cold, kind, id)? {
            rows.insert(key, bytes);
        }
    }
    Ok(())
}
// Keyed deliveries, receipts and input preflight share this last step.
// Incoming review needs the brief, never the text of prior revisions.
fn related_summaries(
    db: &Connection,
    cold: bool,
    rows: Rows,
    ids: BTreeSet<String>,
    brief: bool,
) -> anyhow::Result<AskState> {
    let mut state = ask_state_from_owned_rows(rows)?;
    for id in ids {
        if let Some(ask) = find_summary(db, cold, &id, brief)? {
            state.asks.insert(id, ask.into());
        }
    }
    Ok(state)
}

#[derive(Default)]
struct DeliveryLinks {
    asks: BTreeSet<String>,
    answer_asks: BTreeSet<String>,
}

impl DeliveryLinks {
    fn finish(self, db: &Connection, rows: &mut Rows) -> anyhow::Result<BTreeSet<String>> {
        if !self.answer_asks.is_empty() {
            let index = hint(db, "asks_overview_answers_v1")?;
            let mut query = db.prepare(&format!(
                "SELECT row_key FROM hot_store_rows {index} WHERE store='asks' AND collection='answers'
                 AND {RELATION} IN (SELECT value FROM json_each(?1) WHERE type='text')"
            ))?;
            let wanted = serde_json::to_string(&self.answer_asks)?;
            let mut matches = query.query([wanted])?;
            while let Some(row) = matches.next()? {
                attach(rows, db, false, "answers", row.get_ref(0)?.as_str()?)?;
            }
        }
        Ok(self.asks)
    }
}

fn delivery(
    rows: &mut Rows,
    db: &Connection,
    cold: bool,
    id: &str,
    links: &mut DeliveryLinks,
) -> anyhow::Result<()> {
    let Some(bytes) = read(db, cold, "deliveries", id)? else {
        return Ok(());
    };
    let d: DeliveryRecord = serde_json::from_slice(&bytes)?;
    if let Some(event) = d.event_id.as_deref() {
        attach(rows, db, cold, "events", event)?;
    }
    match d.kind {
        DeliveryKind::Answer => {
            attach(rows, db, cold, "answers", &d.ref_id)?;
            // duplicate_answer compares attempts, including pre-guard copies.
            if !cold {
                links.answer_asks.insert(d.ask_id.clone());
            }
        }
        DeliveryKind::Question => attach(rows, db, cold, "questions", &d.ref_id)?,
        _ => {}
    }
    links.asks.insert(d.ask_id);
    rows.insert(("deliveries".into(), id.into()), bytes);
    Ok(())
}
// A single binding can be looked up by job ID. For multiple bindings,
// inspect only the job metadata carried in the index, never revision chains.
fn extend_job_ids(
    db: &Connection,
    cold: bool,
    jobs: &BTreeSet<String>,
    ids: &mut BTreeSet<String>,
) -> anyhow::Result<()> {
    if jobs.is_empty() {
        return Ok(());
    }
    let wanted = serde_json::to_string(jobs)?;
    for archived in [false, true].into_iter().take(if cold { 2 } else { 1 }) {
        let (table, prefix, index) = job_table(archived);
        let index = hint(db, index)?;
        // Put the stronger range before the partial-index predicate. SQLite
        // can otherwise seek to >0, visiting every single-job entry too.
        let mut q = db.prepare(&format!(
            "SELECT row_key FROM {table} {index} WHERE {prefix}collection='asks'
             AND {JOB_COUNT}=1 AND {JOB_COUNT}>0 AND {FIRST_JOB} IN (SELECT value FROM json_each(?1) WHERE type='text')
             UNION ALL
             SELECT row_key FROM {table} {index} WHERE {prefix}collection='asks'
             AND {JOB_COUNT}>1 AND {JOB_COUNT}>0
             AND EXISTS(SELECT 1 FROM json_each({MULTIPLE_JOBS}) AS j
                WHERE json_extract(j.value,'$.jobId') IN (SELECT value FROM json_each(?1)))"
        ))?;
        for key in q.query_map([&wanted], |row| row.get::<_, String>(0))? {
            ids.insert(key?);
        }
    }
    Ok(())
}

type BusRefs = (BTreeSet<String>, BTreeSet<String>);

/// Never mix this projection into the scheduler's full-state cache. The
/// referenced bus IDs are independent of the Ask change feed. Read both
/// under the very same transaction that would build the projection.
#[derive(PartialEq, Eq)]
struct AdmissionKey {
    path: std::path::PathBuf,
    position: hot_store::ask_changes::Position,
    bus_version: Option<(u64, crate::store::Epoch)>,
    refs: Arc<BusRefs>,
}

type AdmissionCache = std::sync::Mutex<Option<(Arc<AdmissionKey>, Arc<AskState>)>>;
static LAST_ADMISSION: AdmissionCache = std::sync::Mutex::new(None);

#[derive(PartialEq, Eq)]
struct ActiveKey {
    path: std::path::PathBuf,
    position: hot_store::ask_changes::Position,
}

type ActiveCache = std::sync::Mutex<Option<(Arc<ActiveKey>, Arc<AskState>)>>;
static LAST_ACTIVE: ActiveCache = std::sync::Mutex::new(None);

// The verified position covers only the rows for store='asks' in hot_store_rows.
fn active_view(db: &Connection, path: std::path::PathBuf, cache: &ActiveCache) -> anyhow::Result<Arc<AskState>> {
    let Some(position) = hot_store::ask_changes::verified_position(db)? else {
        return current(db, Scope::Active, None).map(Arc::new);
    };
    let key = ActiveKey { path, position };
    let observed = cache.try_lock().ok().and_then(|slot| slot.clone());
    if let Some((_, state)) = observed.as_ref().filter(|(cached, _)| **cached == key) {
        return Ok(Arc::clone(state));
    }
    let state = Arc::new(current(db, Scope::Active, None)?);
    let replaced = if let Ok(mut slot) = cache.try_lock() {
        let unchanged = match (&*slot, &observed) {
            (Some((cached, _)), Some((seen, _))) => Arc::ptr_eq(cached, seen)
                && !(cached.path == key.path && cached.position.newer_than(&key.position)),
            (None, None) => true,
            _ => false,
        };
        unchanged.then(|| slot.replace((Arc::new(key), Arc::clone(&state)))).flatten()
    } else {
        None
    };
    drop(replaced);
    Ok(state)
}

const LIVE_STATUS_ROWS: [&str; 4] = ["presence", "pauses", "leases", "owner_offline"];
const ADMISSION_QUEUE_ROWS: [&str; 2] = ["waits", "next_step_leases"];
const ADMISSION_STATE_KEYS: [&str; 4] = ["revision", "project_control", "lineage", "routing"];

fn refresh_admission_delta(
    db: &Connection,
    before: &AdmissionKey,
    position: &hot_store::ask_changes::Position,
    state: &Arc<AskState>,
) -> anyhow::Result<Option<Arc<AskState>>> {
    let Some(keys) = hot_store::ask_changes::recent_keys_pinned(db, &before.position, position)? else {
        return Ok(None);
    };
    let mut selected = Vec::new();
    for (kind, id) in keys {
        if LIVE_STATUS_ROWS.contains(&kind.as_str()) || ADMISSION_QUEUE_ROWS.contains(&kind.as_str())
            || (kind == "state" && ADMISSION_STATE_KEYS.contains(&id.as_str()))
        {
            selected.push((kind, id));
        } else if kind != "actions" && !(kind == "state" && matches!(id.as_str(), "next_seq" | "notices" | "commands")) {
            // Ask, delivery and related records can change which rows the
            // projection includes. The normal query recomputes that set.
            return Ok(None);
        }
    }
    if selected.is_empty() { return Ok(Some(Arc::clone(state))); }
    let changes = selected.into_iter().map(|(kind, id)| {
        let bytes = read(db, false, &kind, &id)?;
        Ok(((kind, id), bytes))
    }).collect::<anyhow::Result<Vec<_>>>()?;
    let mut updated = (**state).clone();
    super::store::row_reuse::apply_delta(&mut updated, &changes)?;
    Ok(Some(Arc::new(updated)))
}

/// Each HTTP connection can run on a new thread. Share immutable views
/// across connections, with no waiting on the ordinary publication path.
static OWNER_ADMISSION: AdmissionCache = std::sync::Mutex::new(None);

pub(super) struct OwnerAdmissionRead(Option<(Arc<AdmissionKey>, Arc<AskState>)>);

impl OwnerAdmissionRead {
    /// Capture the publication before starting this reader's WAL transaction.
    /// A publisher finishing late cannot replace a newer epoch or position.
    pub(super) fn begin() -> Self {
        Self(OWNER_ADMISSION.try_lock().ok().and_then(|slot| slot.clone()))
    }

    pub(super) fn view(self, db: &Connection, path: std::path::PathBuf) -> anyhow::Result<Arc<AskState>> {
        // The existing delta builder only touches this private slot. No
        // shared cache lock is held for SQL, decoding or dropping old views.
        let local = AdmissionCache::new(self.0.clone());
        let state = admission_view(db, path, &local)?;
        let Some(next) = local.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner) else {
            return Ok(state);
        };
        if self.0.as_ref().is_some_and(|(key, _)| Arc::ptr_eq(key, &next.0)) {
            return Ok(state);
        }
        if let Ok(mut slot) = OWNER_ADMISSION.try_lock() {
            let unchanged = match (&*slot, &self.0) {
                (Some((current, _)), Some((observed, _))) => Arc::ptr_eq(current, observed),
                (None, None) => true,
                _ => false,
            };
            if unchanged { *slot = Some(next); }
        }
        Ok(state)
    }
}

fn admission_view(db: &Connection, path: std::path::PathBuf, cache: &AdmissionCache) -> anyhow::Result<Arc<AskState>> {
    use std::sync::PoisonError;
    use crate::management::v2::control_timing::admission::{Phase, Reason};
    let Some(position) = hot_store::ask_changes::verified_position(db)? else {
        Reason::ViewUnversioned.count();
        let _build = Phase::ViewBuild.start();
        let refs = hot_store::pending_bus_ask_refs(db)?;
        return current(db, Scope::Admission, Some(&refs)).map(Arc::new);
    };
    let bus_version = hot_store::bus_reference_version(db)?;
    let cached = cache.lock().unwrap_or_else(PoisonError::into_inner).clone();
    let cached = cached.filter(|(key, _)| key.path == path && key.position.same_epoch(&position));
    let refs = match cached.as_ref() {
        Some((previous, state)) if bus_version.is_some() && previous.bus_version == bus_version => {
            if previous.position == position {
                Reason::ViewHit.count();
                return Ok(Arc::clone(state));
            }
            Arc::clone(&previous.refs)
        }
        _ => Arc::new(hot_store::pending_bus_ask_refs(db)?),
    };
    let reusable = match cached.as_ref() {
        Some((previous, state)) if previous.refs == refs => {
            if previous.position == position {
                Reason::ViewHit.count();
                Some(Arc::clone(state))
            } else {
                let updated = refresh_admission_delta(db, previous, &position, state)?;
                if updated.is_some() { Reason::ViewDelta.count(); }
                updated
            }
        }
        _ => None,
    };
    let rebuilt = reusable.is_none();
    let state = match reusable {
        Some(state) => state,
        None => {
            Reason::ViewMiss.count();
            let _build = Phase::ViewBuild.start();
            Arc::new(current(db, Scope::Admission, Some(&refs))?)
        }
    };
    let key = Arc::new(AdmissionKey { path, position, bus_version, refs });
    let old = cache.lock().unwrap_or_else(PoisonError::into_inner)
        .replace((Arc::clone(&key), Arc::clone(&state)));
    // The same key was published between our miss and our own publication.
    // Count confirmed duplicate work without waiting inside a read transaction.
    if rebuilt && old.as_ref().is_some_and(|(published, _)| published == &key) {
        Reason::ViewConcurrentMiss.count();
    }
    drop(old);
    Ok(state)
}

fn current(db: &Connection, scope: Scope, refs: Option<&BusRefs>) -> anyhow::Result<AskState> {
    use Scope::*;
    let mut rows = Rows::new();
    let mut links = DeliveryLinks::default();
    {
        for key in ["revision", "project_control"] {
            attach(&mut rows, db, false, "state", key)?;
        }
        for kind in LIVE_STATUS_ROWS {
            for id in keys(db, kind, "1")? {
                attach(&mut rows, db, false, kind, &id)?;
            }
        }
    }
    if matches!(scope, Admission | Approvals) {
        attach(&mut rows, db, false, "state", "lineage")?;
    }
    if matches!(scope, Admission | Active | Agent | Approvals) {
        attach(&mut rows, db, false, "state", "routing")?;
    }
    if matches!(scope, Admission | Agent) {
        for id in keys(db, "deliveries", LIVE_DELIVERIES)? {
            delivery(&mut rows, db, false, &id, &mut links)?;
        }
    }
    if matches!(scope, Active | Agent | Admission) {
        for id in keys(db, "questions", OPEN_QUESTION)? {
            attach(&mut rows, db, false, "questions", &id)?;
        }
    }
    if scope == Admission {
        for kind in ADMISSION_QUEUE_ROWS {
            for id in keys(db, kind, "1")? {
                attach(&mut rows, db, false, kind, &id)?;
            }
        }
    }
    // Incoming review uses the immutable brief of live deliveries. Other
    // visible asks only need list fields.
    let delivered = links.finish(db, &mut rows)?;
    let mut ids = delivered.clone();
    if matches!(scope, Active | Agent | Admission | Approvals) {
        ids.extend(keys(db, "asks", ACTIVE)?);
    }
    if scope == Admission {
        let (linked, jobs) = refs.context("missing admission bus references")?;
        ids.extend(linked.iter().cloned());
        extend_job_ids(db, false, jobs, &mut ids)?;
    }
    let mut state = ask_state_from_owned_rows(rows)?;
    let mut approval_ids = BTreeSet::new();
    if scope == Approvals {
        approval_ids.extend(keys(db, "asks", APPROVAL)?);
        for a in state.routing.approvals.values() {
            let id = a.delegation_ref.id();
            if db.prepare_cached("SELECT EXISTS(SELECT 1 FROM hot_store_rows WHERE store='asks' AND collection='asks' AND row_key=?)")?.query_row([id],|r|r.get::<_,bool>(0))? {approval_ids.insert(id.to_string());}
        }
        ids.extend(approval_ids.iter().cloned());
    }
    ids.extend(state.questions.values().map(|q| q.ask_id.clone()));
    for id in ids {
        if !approval_ids.contains(&id) && state.asks.contains_key(&id) {
            continue;
        }
        if !db.prepare_cached("SELECT EXISTS(SELECT 1 FROM hot_store_rows WHERE store='asks' AND collection='asks' AND row_key=?)")?.query_row([&id],|r|r.get::<_,bool>(0))? {continue;}
        // Approval actions rederive the exact request digest. Text and
        // attachment metadata are mandatory for these particular records.
        let a = if approval_ids.contains(&id) {
            let a: AskRecord = serde_json::from_slice(
                &read(db, false, "asks", &id)?.context("approval ask disappeared")?,
            )?;
            if let Some(root) = a.routing_request.as_ref().and_then(|r| r.root.as_ref()) {
                if let Some(bytes) = read(db, false, "asks", root.id())? {
                    state.asks.insert(
                        root.id().to_owned(),
                        serde_json::from_slice::<AskRecord>(&bytes)?.into(),
                    );
                }
            }
            for key in &a.body.attachments {
                if let Some(bytes) = read(db, false, "artifacts", key)? {
                    state
                        .artifacts
                        .insert(key.clone(), serde_json::from_slice(&bytes)?);
                }
            }
            a
        } else {
            selected_with_brief(db, false, &id, delivered.contains(&id))?
        };
        if let Some(key) = a.answer_id.as_ref() {
            if let Some(bytes) = read(db, false, "answers", key)? {
                state
                    .answers
                    .insert(key.clone(), serde_json::from_slice(&bytes)?);
            }
        }
        state.asks.insert(id, a.into());
    }
    if scope == Approvals {
        attach_stall_deliveries(db, &mut state)?;
    }
    Ok(state)
}

// A pending notice may be blocked or queued by the requester, independently
// of the handler's admission. Project trees and exact details normally read
// handler status only. The approvals overview already has all status rows.
pub(super) fn attach_stall_recipient(
    db: &Connection, rows: &mut Rows, ask: &AskRecord,
) -> anyhow::Result<()> {
    if ask.bounded_continuation.stall_delivery_id.is_some()
        && super::continuation::stall::current(ask).is_some()
    {
        if let Some(session) = ask.requester.session() {
            for kind in ["presence", "pauses", "owner_offline", "leases"] {
                attach(rows, db, false, kind, session)?;
            }
        }
    }
    Ok(())
}

// Tree and approvals use partial snapshots. A settled notification is no
// longer a live delivery. Read only the current pause's keyed receipt, in
// this same transaction, including the archive when present.
pub(super) fn attach_stall_deliveries(db: &Connection, state: &mut AskState) -> anyhow::Result<()> {
    let mut cold = None;
    for ask in state.asks.values() {
        let Some(key) = &ask.bounded_continuation.stall_delivery_id else { continue };
        if super::continuation::stall::current(ask).is_none() || state.deliveries.contains_key(key) {
            continue;
        }
        if cold.is_none() {
            cold = Some(super::archive::persisted_cutoff_in(db)?.is_some());
        }
        if let Some(bytes) = read(db, cold.unwrap(), "deliveries", key)? {
            let row: DeliveryRecord = serde_json::from_slice(&bytes)?;
            if row.ask_id == ask.ask_id && row.delivery_id == *key {
                state.deliveries.insert(key.clone(), row);
            }
        }
    }
    Ok(())
}

impl AskStore {
    pub(crate) fn overview_events(&self, session: &str) -> anyhow::Result<AskState> {
        hot_store::verified_snapshot(&self.database_path(),"asks",|db,_|{
            let mut rows=Rows::new();
            let hint=hint(db,"asks_overview_events_v1")?;
            let mut q=db.prepare(&format!("SELECT row_key,value_json FROM hot_store_rows {hint} WHERE store='asks' AND collection='events'
                AND json_extract(CAST(value_json AS TEXT),'$.cutexSessionId')=?"))?;
            let mut found=q.query([session])?;
            while let Some(row)=found.next()? {
                let bytes:Vec<u8>=row.get(1)?;
                let event:EventOutboxRecord=serde_json::from_slice(&bytes)?;
                for key in event.delivery_ids {attach(&mut rows,db,false,"deliveries",&key)?;}
                if let Some(key)=event.event_artifact {attach(&mut rows,db,false,"artifacts",&key)?;}
                rows.insert(("events".into(),row.get(0)?),bytes);
            }
            ask_state_from_owned_rows(rows)
        })?.map_or_else(||self.legacy_overview(),Ok)
    }
    pub(crate) fn event_text(&self, state: &AskState, id: &str) -> Option<Vec<u8>> {
        state.artifacts.get(id)?;
        std::fs::read(self.artifact_path(id).ok()?).ok()
    }
    pub(crate) fn inspect_overview<T>(&self, f: impl FnOnce(&AskState) -> T) -> anyhow::Result<T> {
        let state = self.overview(Scope::Approvals)?;
        Ok(f(&state))
    }
    /// Only retained Bus recipients and references can affect receipt cleanup.
    /// Read all their facts at one verified generation, including cold links.
    pub(crate) fn overview_receipts(
        &self,
        sessions: &BTreeSet<String>,
        linked: &BTreeSet<String>,
        jobs: &BTreeSet<String>,
    ) -> anyhow::Result<AskState> {
        hot_store::verified_snapshot(&self.database_path(), "asks", |db, _| {
            let cold = super::archive::persisted_cutoff_in(db)?.is_some();
            let mut rows = Rows::new();
            attach(&mut rows, db, false, "state", "project_control")?;
            for session in sessions {
                for kind in ["presence", "pauses"] {
                    attach(&mut rows, db, false, kind, session)?;
                }
            }
            let mut ids = linked.clone();
            extend_job_ids(db, cold, jobs, &mut ids)?;
            related_summaries(db, cold, rows, ids, false)
        })?
        .map_or_else(|| self.legacy_overview(), Ok)
    }

    pub(crate) fn lease_overview(&self, id: &str) -> anyhow::Result<Arc<AskState>> {
        self.read_summary(ListRead::Projected, |db| {
            let mut rows = Rows::new();
            attach(&mut rows, db, false, "state", "project_control")?;
            for kind in ["presence", "pauses"] {
                attach(&mut rows, db, false, kind, id)?;
            }
            let mut holder = None;
            if let Some(bytes) = read(db, false, "leases", id)? {
                let lease: AdmissionLease = serde_json::from_slice(&bytes)?;
                match &lease.holder {
                    LeaseHolder::Ask { ask_id, .. } => {
                        holder = find_summary(db, false, ask_id, false)?;
                    }
                    LeaseHolder::Event { event_id } => {
                        attach(&mut rows, db, false, "events", event_id)?
                    }
                    LeaseHolder::Owner => {}
                }
                rows.insert(("leases".into(), id.into()), bytes);
            }
            let mut state = ask_state_from_owned_rows(rows)?;
            if let Some(ask) = holder {
                state.asks.insert(ask.ask_id.clone(), ask.into());
            }
            Ok(state)
        })
    }
    /// Use a keyed reservation lookup even for a result that is no longer
    /// pending. An interrupted owner request can still carry its old event.
    pub(super) fn owner_reservations(
        &self,
        owner: &str,
        include_pending: bool,
    ) -> anyhow::Result<Arc<AskState>> {
        self.read_summary(ListRead::Locked,|db|{
            let mut rows=Rows::new();
            let mut links=DeliveryLinks::default();
            let index=hint(db,"asks_overview_owner_v1")?;
            let mut query=db.prepare(&format!("SELECT row_key FROM hot_store_rows {index} WHERE store='asks' AND collection='deliveries'
                AND json_extract(CAST(value_json AS TEXT),'$.ownerInputId') IS NOT NULL
                AND json_extract(CAST(value_json AS TEXT),'$.ownerInputId')=?1"))?;
            let mut found=query.query([owner])?;
            while let Some(row)=found.next()? {
                delivery(&mut rows,db,false,row.get_ref(0)?.as_str()?,&mut links)?;
            }
            if include_pending {
                for id in keys(db, "deliveries", LIVE_DELIVERIES)? {
                    delivery(&mut rows, db, false, &id, &mut links)?;
                }
            }
            let ids = links.finish(db, &mut rows)?;
            related_summaries(db, false, rows, ids, false)
        })
    }

    pub fn owner_delivery_reserved(&self, session: &str, owner: &str) -> anyhow::Result<bool> {
        let state = self.owner_reservations(owner, false)?;
        Ok(state.deliveries.values().any(|d| {
            d.owner_input_id.as_deref() == Some(owner)
                && super::delivery::is_for(&state, d, session)
        }))
    }

    pub fn owner_requested_offline(&self, session: &str) -> anyhow::Result<bool> {
        self.read_list(ListRead::Locked, |db| Ok(read(db, false, "owner_offline", session)?.is_some()), |s| Ok(s.owner_offline.contains(session)))
    }

    pub fn session_delivery_paused(&self, session: &str) -> anyhow::Result<bool> {
        Ok(self.overview_session(session)?.pauses.contains_key(session))
    }

    pub fn session_admission_lease(&self, session: &str) -> anyhow::Result<Option<AdmissionLease>> {
        Ok(self.overview_session(session)?.leases.get(session).cloned())
    }

    /// Keep the existing lock order through the owner-queue check.
    pub(crate) fn online_or_queued(
        &self,
        queued: impl FnOnce() -> anyhow::Result<bool>,
    ) -> anyhow::Result<bool> {
        let Some(_guard) = self.overview_guard()? else {
            return queued();
        };
        let online=hot_store::verified_snapshot(&self.database_path(),"asks",|db,_|{
            Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM hot_store_rows WHERE store='asks' AND collection='presence'
                AND json_extract(CAST(value_json AS TEXT),'$.online')=1)",[],|row|row.get::<_,bool>(0))?)
        })?.map_or_else(||self.legacy_overview().map(|state|state.presence.values().any(|p|p.online)),Ok)?;
        if online {
            Ok(true)
        } else {
            queued()
        }
    }
}

/// List reads can borrow a generation-matched scheduler snapshot. On a
/// miss they must specify the columns to fetch. Never warm ASK_STATE_CACHE
/// with a partial state, or invoke the scheduler's cold loader from a view.
#[derive(Clone, Copy)]
pub(super) enum ListRead {
    /// Read-only WAL snapshot. No admission locks, no cached full state.
    Exact,
    /// Pin the projection's WAL snapshot while serializing with admission.
    LockedExact,
    /// Existing immutable snapshot or a projected read pinned under the lock.
    Locked,
    /// Existing immutable snapshot or a projected WAL read.
    Projected,
}

impl AskStore {
    #[track_caller]
    pub(super) fn read_list<T>(
        &self,
        mode: ListRead,
        select: impl FnOnce(&Connection) -> anyhow::Result<T>,
        from_state: impl FnOnce(Arc<AskState>) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let mut guard = if matches!(mode, ListRead::Locked | ListRead::LockedExact) {
            let Some(guard) = self.overview_guard()? else {
                return from_state(Arc::new(AskState::default()));
            };
            Some(guard)
        } else {
            None
        };
        if matches!(mode, ListRead::Locked | ListRead::Projected) {
            if let Some(state) = self.cached_overview()? {
                drop(guard);
                return from_state(state);
            }
        }
        match hot_store::verified_snapshot(&self.database_path(), "asks", |db, _| {
            // Reading verified metadata already pinned this WAL transaction.
            // Subsequent rows cannot straddle the next queue synchronization.
            drop(guard.take());
            select(db)
        })? {
            Some(result) => Ok(result),
            // legacy_overview refuses an existing unverified SQLite store.
            None => from_state(Arc::new(self.legacy_overview()?)),
        }
    }

    #[track_caller]
    fn read_summary(
        &self,
        mode: ListRead,
        select: impl FnOnce(&Connection) -> anyhow::Result<AskState>,
    ) -> anyhow::Result<Arc<AskState>> {
        self.read_list(mode, |db| select(db).map(Arc::new), Ok)
    }

    pub(crate) fn overview_session(&self, id: &str) -> anyhow::Result<Arc<AskState>> {
        self.read_summary(ListRead::Locked, |db| {
            let mut rows = Rows::new();
            attach(&mut rows, db, false, "state", "commands")?;
            attach(&mut rows, db, false, "state", "project_control")?;
            for kind in ["facades", "presence", "leases", "pauses"] {
                attach(&mut rows, db, false, kind, id)?;
            }
            ask_state_from_owned_rows(rows)
        })
    }
    #[track_caller]
    pub(crate) fn overview(&self, scope: Scope) -> anyhow::Result<Arc<AskState>> {
        let mode = match scope {
            Scope::Active => {
                let path = self.database_path();
                return match hot_store::ask_changes::cached_probe(&path, |db, _| active_view(db, path.clone(), &LAST_ACTIVE))? {
                    Some(state) => Ok(state),
                    None => self.legacy_overview().map(Arc::new),
                };
            }
            Scope::Controls => ListRead::Exact,
            Scope::Agent => ListRead::LockedExact,
            Scope::Approvals => ListRead::Projected,
            Scope::Admission => return self.read_list(ListRead::Locked,
                |db| admission_view(db, self.database_path(), &LAST_ADMISSION), Ok),
        };
        self.read_summary(mode, |db| current(db, scope, None))
    }

    pub(crate) fn overview_deliveries(&self, refs: &[&str]) -> anyhow::Result<AskState> {
        self.delivery_rows(Some(refs), true)
    }

    pub(crate) fn hot_deliveries(&self, refs: &[&str]) -> anyhow::Result<AskState> {
        self.delivery_rows(Some(refs), false)
    }

    /// Decode first, then validate the change-feed epoch, sequence and
    /// generation under the fence. A concurrent acknowledgement must never
    /// be captured from the old view. The callback runs exactly once.
    #[track_caller]
    pub(crate) fn inspect_live_deliveries<T>(
        &self,
        f: impl FnOnce(&AskState) -> T,
    ) -> anyhow::Result<T> {
        use hot_store::ask_changes;
        let path = self.database_path();
        for _ in 0..2 {
            let candidate = hot_store::verified_snapshot(&path, "asks", |db, _| {
                let Some(position) = ask_changes::verified_position(db)? else { return Ok(None) };
                Ok(Some((position, Self::collect_deliveries(db, None, false)?)))
            })?;
            let Some((position, state)) = candidate.flatten() else { break };
            let Some(_guard) = self.overview_guard()? else { continue };
            if ask_changes::current(&path)?.as_ref() == Some(&position) {
                return Ok(f(&state));
            }
        }
        // Legacy stores without a feed, or sustained writer churn, retain
        // the serialized path so a review cannot starve.
        let Some(_guard) = self.overview_guard()? else {
            return Ok(f(&AskState::default()));
        };
        let state = self.delivery_rows(None, false)?;
        Ok(f(&state))
    }

    fn delivery_rows(&self, refs: Option<&[&str]>, archived: bool) -> anyhow::Result<AskState> {
        let snapshot = hot_store::verified_snapshot(&self.database_path(), "asks", |db, _| {
            Self::collect_deliveries(db, refs, archived)
        })?;
        snapshot.map_or_else(|| self.legacy_overview(), Ok)
    }

    fn collect_deliveries(db: &Connection, refs: Option<&[&str]>, archived: bool) -> anyhow::Result<AskState> {
        let cold = archived && super::archive::persisted_cutoff_in(db)?.is_some();
        let mut rows = Rows::new();
        let mut links = DeliveryLinks::default();
        if let Some(refs) = refs {
            for id in refs {
                delivery(&mut rows, db, cold, id, &mut links)?;
            }
        } else {
            for id in keys(db, "deliveries", LIVE_DELIVERIES)? {
                delivery(&mut rows, db, false, &id, &mut links)?;
            }
        }
        let ids = links.finish(db, &mut rows)?;
        related_summaries(db, cold, rows, ids, true)
    }

    /// Same verified generation for an attempt and its lease, or for the
    /// frozen event carrying a batch. Only hot rows can be submitted.
    pub(crate) fn submission_rows(
        &self,
        session: &str,
        message: &str,
        asks: Option<&[String]>,
    ) -> anyhow::Result<AskState> {
        hot_store::verified_snapshot(&self.database_path(), "asks", |db, _| {
            let mut rows = Rows::new();
            if let Some(ids) = asks {
                attach(&mut rows, db, false, "leases", session)?;
                let mut state=ask_state_from_owned_rows(rows)?;
                for id in ids {
                    if let Some(summary)=find_summary(db,false,id,false)?{
                        state.asks.insert(id.clone(),summary.into());
                    }
                }
                return Ok(state);
            } else {
                let index = hint(db, "asks_overview_events_v1")?;
                let mut q = db.prepare(&format!(
                    "SELECT row_key,value_json FROM hot_store_rows {index} WHERE store='asks' AND collection='events'
                       AND json_extract(CAST(value_json AS TEXT),'$.cutexSessionId')=?1
                       AND json_extract(CAST(value_json AS TEXT),'$.nativeMessageId')=?2"
                ))?;
                let mut events = q.query([session, message])?;
                while let Some(row) = events.next()? {
                    rows.insert(("events".into(),row.get(0)?), row.get(1)?);
                }
            }
            ask_state_from_owned_rows(rows)
        })?.map_or_else(||self.legacy_overview(), Ok)
    }
    pub(crate) fn overview_ids(&self) -> anyhow::Result<Vec<String>> {
        if let Some(ids) = hot_store::verified_snapshot(&self.database_path(), "asks", |db, _| {
            let mut ids = Vec::new();
            for kind in ["asks", "questions", "artifacts"] {
                ids.extend(keys(db, kind, "1")?);
            }
            Ok(ids)
        })? {
            return Ok(ids);
        }
        let s = self.legacy_overview()?;
        Ok(s.asks
            .keys()
            .chain(s.questions.keys())
            .chain(s.artifacts.keys())
            .cloned()
            .collect())
    }
    pub(crate) fn overview_ask(&self, id: &str) -> anyhow::Result<Option<AskRecord>> {
        let value = hot_store::verified_snapshot(&self.database_path(), "asks", |db, _| {
            let cold = super::archive::persisted_cutoff_in(db)?.is_some();
            find_summary(db, cold, id, false)
        })?;
        value.map_or_else(
            || Ok(self.legacy_overview()?.asks.get(id).map(|a| (**a).clone())),
            Ok,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::asks::store::tests::{temp_store, REQUESTER};

    #[test]
    fn active_projection_uses_only_asks_hot_rows() {
        let (store, root) = temp_store("active-rows");
        let input = super::super::store::tests::new_ask("active-rows-ask", "fixture");
        store.with_state(|state| state.create_ask(input, chrono::Utc::now()).unwrap()).unwrap();

        let db = Connection::open_in_memory().unwrap();
        db.execute("ATTACH DATABASE ? AS fixture", [store.database_path().to_str().unwrap()])
            .unwrap();
        db.execute_batch(
            "CREATE TABLE hot_store_rows AS
                SELECT store, collection, row_key, value_json FROM fixture.hot_store_rows WHERE store='asks';
             DETACH DATABASE fixture;
             INSERT INTO hot_store_rows
                SELECT 'other-store', collection, row_key, CAST('invalid ask JSON' AS BLOB)
                  FROM hot_store_rows WHERE collection='asks';",
        )
        .unwrap();

        // Additional tables are absent. A query for active asks that fails
        // to limit itself to the Ask store encounters the decoy JSON.
        assert_eq!(current(&db, Scope::Active, None).unwrap().asks.len(), 1);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn active_view_reuses_only_the_exact_verified_position() {
        let (store, _root) = temp_store("active-view-cache");
        let now = chrono::Utc::now();
        let input = super::super::store::tests::new_ask("active-view-ask", "fixture");
        store.with_state(|state| state.create_ask(input, now).unwrap()).unwrap();
        let path = store.database_path();
        let cache = ActiveCache::new(None);
        let read = || hot_store::ask_changes::cached_probe(&path, |db, _| active_view(db, path.clone(), &cache))
            .unwrap().unwrap();
        let first = read();
        assert!(Arc::ptr_eq(&first, &read()));
        let input = super::super::store::tests::new_ask("active-view-ask-2", "new fixture");
        store.with_state(|state| state.create_ask(input, now).unwrap()).unwrap();
        let changed = read();
        assert_eq!(changed.asks.len(), first.asks.len() + 1);
        assert!(Arc::ptr_eq(&changed, &read()));
    }

    #[test]
    fn projected_admission_releases_fence_before_first_row_but_keeps_snapshot() {
        let (store, dir) = temp_store("admission-boundary");
        store.with_state(|state| state.next_seq = 100).unwrap();
        for mode in [ListRead::Locked, ListRead::LockedExact] {
            let before = store.shared().unwrap().next_seq;
            store.clear_test_snapshot();
            let selected = store.read_list(mode, |db| {
                assert!(store.try_with_state(|state| state.next_seq += 1)?.is_some());
                let bytes = read(db, false, "state", "next_seq")?.unwrap();
                Ok(serde_json::from_slice::<u64>(&bytes)?)
            }, |_| panic!("expected a projected snapshot")).unwrap();
            assert_eq!(selected, before);
            assert_eq!(store.shared().unwrap().next_seq, before + 1);
        }
        store.inspect_live_deliveries(|_| {
            assert!(store.try_with_state(|_| ()).unwrap().is_none());
        }).unwrap();
        store.inspect_revision(|_| {
            assert!(store.try_with_state(|_| ()).unwrap().is_none());
        }).unwrap();
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn admission_reuses_only_identical_ask_positions_and_bus_references() {
        let (store, dir) = temp_store("admission-memo");
        store.with_state(|s| s.next_seq = 100).unwrap();
        let cache = AdmissionCache::default();
        let path = store.database_path();
        let read = || store.read_list(ListRead::LockedExact,
            |db| admission_view(db, path.clone(), &cache), |_| panic!("not a WAL view")).unwrap();
        let initial = read();
        assert!(Arc::ptr_eq(&initial, &read()));
        let message = serde_json::json!({
            "snapshot":{"state":"pending","toCutexSessionId":REQUESTER},
            "canonicalEnvelope":{"controlPayload":{"askId":"linked"}}
        });
        let bus_generation = hot_store::commit(&path, "agent_bus", 0, (0..800).map(|i| hot_store::RowChange::Put {
            collection:"message".into(),key:format!("bus-{i}"),value:serde_json::to_vec(&message).unwrap(),
        }).collect()).unwrap();
        let (linked, cold_count) = crate::store::metrics::measure(read);
        assert!(cold_count.rows_visited >= 800, "the fixture must exercise a real candidate scan");
        assert!(!Arc::ptr_eq(&initial, &linked));
        let (cached, warm_count) = crate::store::metrics::measure(read);
        assert!(Arc::ptr_eq(&linked, &cached));
        assert!(warm_count.rows_visited < 16, "a cache hit scanned Bus rows: {warm_count:?}");
        assert!(!store.owner_requested_offline(REQUESTER).unwrap());
        store.with_state(|s| { s.owner_offline.insert(REQUESTER.into()); }).unwrap();
        assert!(store.owner_requested_offline(REQUESTER).unwrap());
        assert!(!store.owner_requested_offline("other-session").unwrap());
        let (updated, ask_change_count) = crate::store::metrics::measure(read);
        assert!(ask_change_count.rows_visited < 16, "an Ask-only change scanned Bus rows: {ask_change_count:?}");
        assert!(!Arc::ptr_eq(&updated, &linked));
        assert!(updated.owner_offline.contains(REQUESTER));
        assert!(!initial.owner_offline.contains(REQUESTER));
        assert_eq!(updated.revision, store.shared().unwrap().revision);
        let position = hot_store::ask_changes::current(&path).unwrap().unwrap();
        hot_store::commit_asks(&path, position.generation, vec![hot_store::RowChange::Put {
            collection: "state".into(), key: "next_seq".into(), value: b"101".to_vec(),
        }]).unwrap();
        let (advanced, unrelated_change_count) = crate::store::metrics::measure(read);
        assert!(unrelated_change_count.rows_visited < 16, "sequence churn scanned Bus rows: {unrelated_change_count:?}");
        assert!(Arc::ptr_eq(&advanced, &updated), "sequence churn rebuilt admission");
        assert_eq!(advanced.revision, store.shared().unwrap().revision);
        assert!(advanced.owner_offline.contains(REQUESTER));
        let changed = serde_json::json!({
            "snapshot":{"state":"pending","toCutexSessionId":REQUESTER},
            "canonicalEnvelope":{"controlPayload":{"askId":"other-linked"}}
        });
        hot_store::commit(&path, "agent_bus", bus_generation, vec![hot_store::RowChange::Put {
            collection:"message".into(),key:"bus-0".into(),value:serde_json::to_vec(&changed).unwrap(),
        }]).unwrap();
        let (revised, bus_change_count) = crate::store::metrics::measure(read);
        assert!(bus_change_count.rows_visited >= 800);
        assert!(!Arc::ptr_eq(&advanced, &revised));
        // A transport reset can precede a legacy re-import at the same
        // generation. Never use pre-reset references to skip that scan.
        hot_store::bus_changes::invalidate(&path, "agent_bus").unwrap();
        let (reloaded, epoch_change_count) = crate::store::metrics::measure(read);
        assert!(epoch_change_count.rows_visited >= 800);
        assert!(Arc::ptr_eq(&revised, &reloaded));
        let ask = store.with_state(|s| {
            let input = super::super::store::tests::new_ask("new-admission-ask", "fixture");
            s.create_ask(input, chrono::Utc::now()).unwrap().0.ask_id
        }).unwrap();
        assert!(read().asks.contains_key(&ask), "a new eligible ask must refresh the selected rows");
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn admission_delta_matches_full_rebuild_for_each_whitelisted_row() {
        use crate::asks::{
            project_control::RunControl,
            store::{ask_state_rows, tests::new_ask, ActionRecord, Notice, Presence, QueuedCommand, RuntimeCommand, WaitRecord},
        };
        use hot_store::{ask_changes::Position, RowChange};

        let (store, dir) = temp_store("admission-delta-equivalence");
        let path = store.database_path();
        let now = chrono::Utc::now();
        let ask = store.with_state(|state| {
            state.create_ask(new_ask("delta-active", "fixture"), now).unwrap().0.ask_id
        }).unwrap();
        let lease = AdmissionLease {
            cutex_session_id: REQUESTER.into(), holder: LeaseHolder::Owner,
            native_message_id: "fixture-owner-input".into(), runtime_generation: 7,
            turn_id: None, since: now.to_rfc3339(),
        };
        let mut fixture = AskState { revision: 42, next_seq: 100, ..AskState::default() };
        fixture.presence.insert(REQUESTER.into(), Presence { online: true, ..Presence::default() });
        crate::asks::control::owner_pause(&mut fixture, REQUESTER, now);
        fixture.leases.insert(REQUESTER.into(), lease.clone());
        fixture.next_step_leases.insert(REQUESTER.into(), AdmissionLease {
            holder: LeaseHolder::Event { event_id: "fixture-result".into() }, ..lease
        });
        fixture.owner_offline.insert(REQUESTER.into());
        fixture.waits.insert("fixture-wait".into(), WaitRecord {
            wait_id: "fixture-wait".into(), cutex_session_id: REQUESTER.into(), action_id: "wait".into(),
            asks: vec![ask.clone()], all: true, started_at: now.to_rfc3339(),
            deadline: (now + chrono::Duration::minutes(1)).to_rfc3339(), cancel_epoch: 0,
        });
        fixture.project_control.projects.insert("alpha".into(), RunControl {
            project_id: "alpha".into(), epoch: 3, pause_id: Some("fixture-pause".into()),
            requested_by: None, requested_at: Some(now), mode: Default::default(), scope: Default::default(),
            note: None, membership_revision: 1, excluded_session_ids: BTreeSet::new(),
            members: BTreeSet::from([REQUESTER.into()]), interrupt_unknown: BTreeSet::new(),
            notice_claimed: BTreeSet::new(),
        });
        fixture.lineage.revision = 8;
        let mut policy = fixture.routing.policy("alpha");
        policy.revision = 5;
        fixture.routing.policies.insert("alpha".into(), policy);
        fixture.actions.insert("fixture-action".into(), ActionRecord {
            tool: "fixture".into(), request_sha256: "0".repeat(64), result: None, at: now.to_rfc3339(),
        });
        fixture.commands.push(QueuedCommand {
            command_id: "fixture-command".into(), command: RuntimeCommand::StopAttempt { ask_id: ask, attempt: 1 },
            created_at: now.to_rfc3339(),
        });
        fixture.notices.push(Notice { method: "fixture".into(), sessions: vec![REQUESTER.into()], params: serde_json::Value::Null });

        let rows = ask_state_rows(&fixture).unwrap();
        let selected: BTreeSet<_> = LIVE_STATUS_ROWS.into_iter().chain(ADMISSION_QUEUE_ROWS)
            .map(|collection| (collection, None))
            .chain(ADMISSION_STATE_KEYS.into_iter().map(|key| ("state", Some(key))))
            .collect();
        let ignored = BTreeSet::from([("actions", None), ("state", Some("next_seq")),
            ("state", Some("notices")), ("state", Some("commands"))]);
        let classify = |collection: &str, key: &str| (collection.to_owned(), (collection == "state").then(|| key.to_owned()));
        let expected: BTreeSet<_> = selected.iter().chain(&ignored)
            .map(|(collection, key)| classify(collection, key.unwrap_or_default())).collect();
        let actual: BTreeSet<_> = rows.keys().map(|(collection, key)| classify(collection, key)).collect();
        assert_eq!(expected, actual, "fixtures must exercise every permitted row class");

        let read_snapshot = |before: Option<(&AdmissionKey, &Arc<AskState>)>, context: &str, changes_projection: bool| {
            hot_store::verified_snapshot(&path, "asks", |db, _| {
                let position: Position = hot_store::ask_changes::verified_position(db)?.unwrap();
                let refs = Arc::new(BusRefs::default());
                let rebuilt = current(db, Scope::Admission, Some(&refs))?;
                if let Some((key, state)) = before {
                    let refreshed = refresh_admission_delta(db, key, &position, state)?
                        .unwrap_or_else(|| panic!("{context} fell back to rebuilding"));
                    assert_eq!(*refreshed, rebuilt, "{context}");
                    assert_eq!(rebuilt != **state, changes_projection, "{context} must exercise the projection");
                }
                Ok((AdmissionKey { path: path.clone(), position, bus_version: None, refs }, Arc::new(rebuilt)))
            }).unwrap().unwrap()
        };
        let (mut key, mut state) = read_snapshot(None, "initial", false);
        for ((collection, row_key), value) in rows {
            let affects_projection = selected.contains(&(collection.as_str(), (collection == "state").then_some(row_key.as_str())));
            let label = format!("{collection}/{row_key}");
            let put = RowChange::Put { collection: collection.clone(), key: row_key.clone(), value };
            let delete = RowChange::Delete { collection, key: row_key };
            for (operation, change) in [("put", put), ("delete", delete)] {
                hot_store::commit_asks(&path, key.position.generation, vec![change]).unwrap();
                (key, state) = read_snapshot(Some((&key, &state)), &format!("{operation} {label}"), affects_projection);
            }
        }
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn pending_answer_revisions_use_one_history_pass_before_index_installation() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (store, dir) = temp_store("answer-pass");
        let now = chrono::Utc::now();
        store.with_state(|state| {
            for index in 0..512 {
                let answer_id = format!("answer-{index}");
                let ask_id = format!("ask-{}", index % 511);
                state.answers.insert(answer_id.clone(), AnswerRecord {
                    answer_id: answer_id.clone(),
                    ask_id: ask_id.clone(),
                    attempt: 1,
                    revision: if index == 511 { 2 } else { 1 },
                    status: AnswerStatus::Completed,
                    metadata: AnswerMetadata::default(),
                    artifact_id: None,
                    preview: None,
                    bytes: 0,
                    created_at: now.to_rfc3339(),
                });
                if index < 64 {
                    let delivery_id = format!("delivery-{index}");
                    state.deliveries.insert(delivery_id.clone(), serde_json::from_value(serde_json::json!({
                        "deliveryId": delivery_id, "askId": ask_id, "refId": answer_id,
                        "kind": "answer", "requesterCutexSessionId": REQUESTER,
                        "state": "pending", "createdAt": now, "updatedAt": now
                    })).unwrap());
                }
            }
        }).unwrap();
        for indexed in [false, true] {
            if indexed {
                store.prepare_project_history_indexes().unwrap();
            }
            {
                let mut db = Connection::open_with_flags(store.database_path(), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
                assert_eq!(!hint(&db, "asks_overview_answers_v1").unwrap().is_empty(), indexed);
                let ticks = Arc::new(AtomicUsize::new(0));
                let counter = ticks.clone();
                db.progress_handler(1000, Some(move || {
                    counter.fetch_add(1, Ordering::Relaxed);
                    false
                })).unwrap();
                let state = current(&db, Scope::Admission, Some(&BusRefs::default())).unwrap();
                let steps = ticks.load(Ordering::Relaxed);
                assert!(steps < 70, "admission ran {steps}k VM steps");
                assert_eq!(state.answers.len(), 65);
                assert!(crate::asks::delivery::duplicate_answer(&state, &state.deliveries["delivery-0"]));
                assert!(!crate::asks::delivery::duplicate_answer(&state, &state.deliveries["delivery-1"]));
            }
        }
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
