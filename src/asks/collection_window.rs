//! Management collection pages. The background tree-index worker installs
//! a compact projection with triggers so an r339 writer also maintains it.
//! Never install, repair, or migrate anything on the read path.
use super::{
    model::AskRecord,
    store::{ask_state_from_owned_rows, AskFilter, AskState},
    view::CleanupBounds,
};
use crate::director_address::ReadView;
use crate::management::v2::{
    admission::is_numbered_ask,
    hot_store::{self, Rows},
};
use anyhow::Context;
use rusqlite::{Connection, OptionalExtension};
use std::cmp::Reverse;
use std::collections::{BTreeMap, HashSet};
use std::path::Path;

// Keep the stored unsigned decimal digits. json_extract would round values
// above i64::MAX to a double and collapse adjacent sequence keys.
pub(super) const SEQ: &str = "printf('%20s',CAST(value_json AS TEXT)->'$.seq')";
const CLOSED: &str = "json_extract(CAST(value_json AS TEXT),'$.closed')";
pub(super) const EXEC: &str = "json_extract(CAST(value_json AS TEXT),'$.execution')";
const QUESTION_ASK: &str = "json_extract(CAST(value_json AS TEXT),'$.askId')";
// Requester is a tagged enum, so unlike the outer record its fields
// retain snake_case. Keep the extracted keys independent of the body.
pub(super) const HEADER: &str = "json_extract(CAST(value_json AS TEXT),'$.projectId','$.targetCutexSessionId','$.requester.kind','$.requester.cutex_session_id','$.requester.peer_id','$.remote.peerId','$.updatedAt')";

#[derive(Clone, Copy)]
struct Tier {
    table: &'static str,
    prefix: &'static str,
    index: &'static str,
    questions: &'static str,
}
const HOT: Tier = Tier {
    table: "hot_store_rows",
    prefix: "store='asks' AND ",
    index: "asks_summary_hot_v1_page",
    questions: "asks_list_hot_question_v1",
};
const COLD: Tier = Tier {
    table: "asks_archive_rows",
    prefix: "",
    index: "asks_summary_cold_v1_page",
    questions: "asks_list_cold_question_v1",
};

// Split by open/closed and whether an ask can occupy a numbered slot.
// This keeps open-list and queue probes out of the closed result history.
// A closed record can retain its queued execution after owner disposition.
const OPEN: i64 = 0;
const OPEN_QUEUE: i64 = 1;
const CLOSED_OTHER: i64 = 2;
const CLOSED_QUEUE: i64 = 3;

pub(super) fn bucket() -> String {
    format!("CASE WHEN {CLOSED} IS NULL THEN CASE WHEN {EXEC} IN ('queued','running') THEN {OPEN_QUEUE} ELSE {OPEN} END
        WHEN {EXEC}='queued' THEN {CLOSED_QUEUE} ELSE {CLOSED_OTHER} END")
}

fn ready(db: &Connection, tier: Tier) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT count(*)=2 FROM sqlite_schema WHERE type='index' AND name IN (?,?)",
        [tier.index, tier.questions],
        |row| row.get(0),
    )
}

pub(super) fn prepare(db: &Connection, cold: bool) -> anyhow::Result<()> {
    let tier = if cold { COLD } else { HOT };
    if !cold {
        super::overview::prepare(db)?;
    }
    super::overview_headers::prepare(db, cold)?;
    if ready(db, tier)? {
        return Ok(());
    }
    let Tier {
        table,
        prefix,
        questions,
        ..
    } = tier;
    db.execute_batch(&format!(
        "CREATE INDEX IF NOT EXISTS {questions} ON {table}({QUESTION_ASK},row_key) WHERE {prefix}collection='questions';"
    ))?;
    Ok(())
}

pub(crate) struct Page {
    pub state: AskState,
    pub ids: Vec<String>,
    pub more: bool,
    pub cursor: Option<String>,
}

#[derive(serde::Deserialize)]
struct Header<'a>(
    #[serde(borrow)] Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow)] std::borrow::Cow<'a, str>,
    #[serde(borrow)] std::borrow::Cow<'a, str>,
    #[serde(borrow)] Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow)] Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow)] Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow)] std::borrow::Cow<'a, str>,
);

pub(super) fn read(
    db: &Connection,
    cold: bool,
    collection: &str,
    key: &str,
) -> anyhow::Result<Option<Vec<u8>>> {
    let hot: Option<Vec<u8>> = db.prepare_cached(
        "SELECT value_json FROM hot_store_rows WHERE store='asks' AND collection=? AND row_key=?",
    )?.query_row([collection,key],|r|r.get(0)).optional()?;
    if cold {
        let archived: Option<(Vec<u8>, String)> = db
            .prepare_cached(
                "SELECT value_json,sha256 FROM asks_archive_rows WHERE collection=? AND row_key=?",
            )?
            .query_row([collection, key], |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?;
        if let Some((bytes, sha)) = archived {
            anyhow::ensure!(hot.is_none(), "ambiguous hot/cold collection row");
            anyhow::ensure!(
                super::sha256_hex(&bytes) == sha,
                "ask archive digest mismatch"
            );
            return Ok(Some(bytes));
        }
    }
    Ok(hot)
}

fn involving(
    db: &Connection,
    cold: bool,
    id: &str,
    caller: &str,
    roles: Option<&ReadView<'_>>,
) -> anyhow::Result<bool> {
    #[cfg(test)]
    if super::model::route::pinned(id).is_some() {
        return Ok(super::overview::selected(db, cold, id)?.readable_by(caller));
    }
    let Some(roles) = roles else { return Ok(false) };
    Ok(roles.possible_handover(id, caller)
        && roles.readable_by(&super::overview::selected(db, cold, id)?, caller))
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Order {
    Newest(Reverse<u64>),
    Cleanup(chrono::DateTime<chrono::Utc>),
}

fn query(tier: Tier) -> String {
    let table = super::overview_headers::summary_table(tier.table == COLD.table);
    let index = tier.index;
    format!("SELECT seq,row_key,execution,header,peer FROM {table} INDEXED BY {index} WHERE bucket=?1 ORDER BY seq DESC,row_key")
}

fn planned(db: &Connection, tier: Tier) -> anyhow::Result<String> {
    if super::overview_headers::ready(db, tier.table == COLD.table)? {
        return Ok(query(tier));
    }
    // Mid-upgrade: same filter and ordering, without requiring preparation.
    let Tier { table, prefix, .. } = tier;
    let bucket = bucket();
    let peer = super::overview_headers::PEER;
    Ok(format!("SELECT {SEQ},row_key,{EXEC},{HEADER},{peer} FROM {table} WHERE {prefix}collection='asks' AND ({bucket})=?1 ORDER BY {SEQ} DESC,row_key"))
}

/// A scoped page is still a subset of the owner's newest MAX_LIMIT rows.
/// The original membership check only considered the live (hot) store.
#[derive(Clone, Copy)]
pub(crate) struct Visibility<'a> {
    pub sessions: &'a HashSet<String>,
    pub limit: usize,
}
impl Visibility<'_> {
    fn participants(self, requester: Option<&str>, target: &str, peer: bool) -> bool {
        !peer
            && self.sessions.contains(target)
            && requester.is_none_or(|id| self.sessions.contains(id))
    }
    pub(crate) fn allows(self, ask: &AskRecord) -> bool {
        let requester = match &ask.requester {
            super::model::Requester::Owner => None,
            super::model::Requester::Agent {
                cutex_session_id, ..
            } => Some(cutex_session_id.as_str()),
            super::model::Requester::Peer { .. } => return false,
        };
        self.participants(
            requester,
            &ask.target_cutex_session_id,
            ask.remote.is_some() || ask.peer_inbound.is_some(),
        )
    }
}
fn select(
    db: &Connection,
    tiers: &[Tier],
    filter: &AskFilter,
    peer: Option<&str>,
    limit: usize,
    cleanup: Option<&CleanupBounds>,
    roles: Option<&ReadView<'_>>,
    visibility: Option<Visibility<'_>>,
) -> anyhow::Result<(Vec<String>, bool, Option<String>)> {
    let cold = tiers.len() == 2;
    let mut keys = BTreeMap::new();
    let buckets: &[i64] = match filter.state.as_deref() {
        Some("open") => &[OPEN, OPEN_QUEUE],
        Some("closed") => &[CLOSED_OTHER, CLOSED_QUEUE],
        Some("queued") => &[OPEN_QUEUE, CLOSED_QUEUE],
        Some("running") => &[OPEN_QUEUE, CLOSED_OTHER],
        Some(_) => &[OPEN, CLOSED_OTHER],
        None => &[OPEN, OPEN_QUEUE, CLOSED_OTHER, CLOSED_QUEUE],
    };
    for &tier in tiers {
        let mut stmt = db.prepare(&planned(db, tier)?)?;
        for &which in buckets {
            let mut iter = stmt.query([which])?;
            let mut matched = 0usize;
            while let Some(row) = iter.next()? {
                let seq: u64 = row.get_ref(0)?.as_str()?.trim_start().parse()?;
                let id = row.get_ref(1)?.as_str()?;
                let execution = row.get_ref(2)?.as_str()?;
                if filter
                    .state
                    .as_deref()
                    .is_some_and(|s| !matches!(s, "open" | "closed") && s != execution)
                {
                    continue;
                }
                let Header(project, target, kind, session, inbound, outbound, updated) =
                    serde_json::from_str(row.get_ref(3)?.as_str()?)?;
                let requester = match kind.as_ref() {
                    "owner" => "owner",
                    "peer" => "peer",
                    "agent" => session.as_deref().context("missing requester session")?,
                    _ => anyhow::bail!("invalid indexed requester"),
                };
                if filter
                    .project
                    .as_deref()
                    .is_some_and(|p| project.as_deref() != Some(p))
                    || filter.target.as_deref().is_some_and(|t| target != t)
                    || filter.requester.as_deref().is_some_and(|r| requester != r)
                    || peer.is_some_and(|p| {
                        outbound.as_deref() != Some(p)
                            && !(kind == "peer" && inbound.as_deref() == Some(p))
                    })
                {
                    continue;
                }
                if let Some(caller) = filter.involving.as_deref() {
                    if caller != requester
                        && caller != target
                        && !involving(db, cold, id, caller, roles)?
                    {
                        continue;
                    }
                }
                let order = if let Some(bounds) = cleanup {
                    let Some(at) = super::parse_time(&updated) else {
                        continue;
                    };
                    if !bounds.includes(at, id) {
                        continue;
                    }
                    Order::Cleanup(at)
                } else {
                    Order::Newest(Reverse(seq))
                };
                let visible = match visibility {
                    None => true,
                    Some(v) => {
                        tier.table == HOT.table
                            && kind != "peer"
                            && v.participants(
                                if kind == "owner" {
                                    None
                                } else {
                                    Some(requester)
                                },
                                &target,
                                row.get(4)?,
                            )
                    }
                };
                anyhow::ensure!(
                    keys.insert((order, id.to_owned()), visible).is_none(),
                    "ambiguous collection key"
                );
                if keys.len() > limit + 1 {
                    keys.pop_last();
                }
                matched += 1;
                // Each source is already ordered for the normal newest-first page.
                // Cleanup uses RFC3339 instants, not lexical timestamp order.
                if cleanup.is_none() && matched > limit {
                    break;
                }
            }
        }
    }
    let mut more = keys.len() > limit;
    if more {
        keys.pop_last();
    }
    let cursor = match (more, cleanup, keys.last_key_value().map(|(k, _)| k)) {
        (true, Some(bounds), Some((Order::Cleanup(at), id))) => Some(bounds.encode(*at, id)),
        _ => None,
    };
    let mut ids: Vec<_> = keys
        .into_iter()
        .filter_map(|((_, id), visible)| visible.then_some(id))
        .collect();
    if let Some(v) = visibility {
        more |= ids.len() > v.limit;
        ids.truncate(v.limit);
    }
    Ok((ids, more, cursor))
}

fn hydrate(
    db: &Connection,
    tiers: &[Tier],
    ids: &[String],
    mut detail: Option<AskRecord>,
) -> anyhow::Result<AskState> {
    let cold = tiers.len() == 2;
    let mut related = Rows::new();
    let mut page = Vec::with_capacity(ids.len());
    let mut sessions = HashSet::new();
    let mut routing = false;
    for id in ids {
        let a = if let Some(ask) = detail.take() {
            anyhow::ensure!(ask.ask_id == *id, "ask key mismatch");
            if ask.bounded_continuation.stall_delivery_id.is_some() {
                super::overview::attach_stall_recipient(db, &mut related, &ask)?;
                if let Some(bytes) = read(db, false, "state", "project_control")? {
                    related.insert(("state".into(), "project_control".into()), bytes);
                }
            }
            // Full record and disposition/answer history only for this detail.
            for tier in tiers {
                let Tier { table, prefix, .. } = *tier;
                for kind in ["answers", "deliveries"] {
                    let mut q=db.prepare(&format!("SELECT row_key FROM {table} WHERE {prefix}collection='{kind}' AND {QUESTION_ASK}=?"))?;
                    let mut matches = q.query([id])?;
                    while let Some(row) = matches.next()? {
                        let key: String = row.get(0)?;
                        let bytes =
                            read(db, cold, kind, &key)?.context("missing related detail row")?;
                        related.insert((kind.into(), key), bytes);
                    }
                }
            }
            ask
        } else {
            super::overview::selected(db, cold, id)?
        };
        if is_numbered_ask(&a) {
            sessions.insert(a.target_cutex_session_id.clone());
        }
        routing |= a.routing_approval_id.is_some();
        if let Some(key) = a.answer_id.as_ref() {
            if let Some(bytes) = read(db, cold, "answers", key)? {
                related.insert(("answers".into(), key.clone()), bytes);
            }
        }
        for &tier @ Tier {
            table,
            prefix,
            questions,
            ..
        } in tiers
        {
            let hint = if ready(db, tier)? {
                format!("INDEXED BY {questions}")
            } else {
                String::new()
            };
            let mut stmt = db.prepare_cached(&format!(
                "SELECT row_key FROM {table} {hint} WHERE {prefix}collection='questions' AND {QUESTION_ASK}=?"
            ))?;
            let mut iter = stmt.query([id])?;
            while let Some(row) = iter.next()? {
                let key: String = row.get(0)?;
                let bytes =
                    read(db, cold, "questions", &key)?.context("missing indexed question")?;
                related.insert(("questions".into(), key), bytes);
            }
        }
        page.push(a);
    }
    if routing {
        if let Some(bytes) = read(db, false, "state", "routing")? {
            related.insert(("state".into(), "routing".into()), bytes);
        }
    }
    // Queue positions also depend on earlier work outside the page, active
    // resumes, and the agent/project pause gates. Read only relevant targets.
    if !sessions.is_empty() {
        if let Some(bytes) = read(db, false, "state", "project_control")? {
            related.insert(("state".into(), "project_control".into()), bytes);
        }
        for session in &sessions {
            for kind in ["pauses", "presence"] {
                if let Some(bytes) = read(db, false, kind, session)? {
                    related.insert((kind.into(), session.clone()), bytes);
                }
            }
        }
        let selected: HashSet<_> = ids.iter().map(String::as_str).collect();
        for &tier in tiers {
            let mut stmt = db.prepare(&planned(db, tier)?)?;
            for which in [OPEN_QUEUE, CLOSED_QUEUE] {
                let mut iter = stmt.query([which])?;
                while let Some(row) = iter.next()? {
                    let id = row.get_ref(1)?.as_str()?;
                    if selected.contains(id) {
                        continue;
                    }
                    let h: Header<'_> = serde_json::from_str(row.get_ref(3)?.as_str()?)?;
                    if sessions.contains(h.1.as_ref()) {
                        let other = super::overview::selected(db, cold, id)?;
                        if is_numbered_ask(&other) {
                            page.push(other);
                        }
                    }
                }
            }
        }
    }
    let mut state = ask_state_from_owned_rows(related)?;
    for record in page {
        state.asks.insert(record.ask_id.clone(), record.into());
    }
    Ok(state)
}

impl super::store::AskStore {
    /// The detail panel has a canonical key. It neither resolves partial
    /// identifiers nor needs the scheduler's full, mutable source snapshot.
    pub(crate) fn detail_snapshot(&self, id: &str) -> anyhow::Result<AskState> {
        self.read_list(
            super::overview::ListRead::LockedExact,
            |db| {
                let cold = super::archive::persisted_cutoff_in(db)?.is_some();
                let Some(bytes) = read(db, cold, "asks", id)? else {
                    return Ok(AskState::default());
                };
                let tiers = if cold { &[HOT, COLD][..] } else { &[HOT][..] };
                hydrate(
                    db,
                    tiers,
                    &[id.to_owned()],
                    Some(serde_json::from_slice(&bytes)?),
                )
            },
            |state| Ok(std::sync::Arc::unwrap_or_clone(state)),
        )
    }
}

pub(super) fn load(
    path: &Path,
    filter: &AskFilter,
    peer: Option<&str>,
    limit: usize,
    cleanup: Option<&CleanupBounds>,
) -> anyhow::Result<Option<Page>> {
    load_page(path, filter, peer, limit, cleanup, None)
}

impl super::store::AskStore {
    pub(crate) fn scoped_window(
        &self,
        filter: &AskFilter,
        peer: Option<&str>,
        limit: usize,
        visibility: Visibility<'_>,
    ) -> anyhow::Result<Option<Page>> {
        load_page(
            &self.database_path(),
            filter,
            peer,
            limit,
            None,
            Some(visibility),
        )
    }
}

fn load_page(
    path: &Path,
    filter: &AskFilter,
    peer: Option<&str>,
    limit: usize,
    cleanup: Option<&CleanupBounds>,
    visibility: Option<Visibility<'_>>,
) -> anyhow::Result<Option<Page>> {
    if !path.try_exists()? {
        return Ok(None);
    }
    // No authority/sidecar I/O while the WAL snapshot is open.
    let authority = filter
        .involving
        .as_ref()
        .and_then(|_| super::directory::Directory::director_snapshot_shared().ok());
    let roles = authority.as_deref().and_then(|a| ReadView::load(a).ok());
    // Missing ownership data never expands access beyond direct matches.
    Ok(hot_store::verified_snapshot(path, "asks", |db, _| {
        let cold = super::archive::persisted_cutoff_in(db)?.is_some();
        let tiers = if cold { &[HOT, COLD][..] } else { &[HOT][..] };
        let (ids, more, cursor) = select(
            db,
            tiers,
            filter,
            peer,
            limit,
            cleanup,
            roles.as_ref(),
            visibility,
        )?;
        let state = hydrate(db, tiers, &ids, None)?;
        if let Some(v) = visibility {
            anyhow::ensure!(
                ids.iter()
                    .all(|id| state.asks.get(id).is_some_and(|ask| v.allows(ask))),
                "inconsistent scoped ask projection"
            );
        }
        Ok(Some(Page {
            state,
            ids,
            more,
            cursor,
        }))
    })?
    .flatten())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scoped_window_history_budget_keeps_owner_horizon_and_hot_visibility() {
        use super::super::store::tests::{temp_store, REQUESTER, TARGET};
        let (store, root) = temp_store("scoped-window");
        super::super::overview_cost::seed(&store);
        let sessions = [REQUESTER.to_string(), TARGET.to_string()]
            .into_iter()
            .collect();
        let read = |sessions: &HashSet<String>, limit, owner_limit| {
            store
                .scoped_window(
                    &AskFilter::default(),
                    None,
                    owner_limit,
                    Visibility { sessions, limit },
                )
                .unwrap()
                .unwrap()
        };
        let page = read(&sessions, 3, 1000);
        assert_eq!(
            page.ids,
            (2045..=2047)
                .rev()
                .map(|i| format!("ask-{i:032x}"))
                .collect::<Vec<_>>()
        );
        assert!(page.more);
        for missing in [REQUESTER, TARGET] {
            let mut one = sessions.clone();
            one.remove(missing);
            let page = read(&one, 3, 1000);
            assert!(page.ids.is_empty() && page.more);
        }
        // Only the cold half matches, even though both participants are allowed.
        let db = rusqlite::Connection::open(store.database_path()).unwrap();
        db.execute("UPDATE hot_store_rows SET value_json=CAST(json_set(CAST(value_json AS TEXT),'$.projectId','other') AS BLOB) WHERE store='asks' AND collection='asks'",[]).unwrap();
        let page = store
            .scoped_window(
                &AskFilter {
                    project: Some("alpha".into()),
                    ..Default::default()
                },
                None,
                1024,
                Visibility {
                    sessions: &sessions,
                    limit: 3,
                },
            )
            .unwrap()
            .unwrap();
        assert!(page.ids.is_empty() && !page.more);
        drop(db);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn collection_select_seeks_both_tiers_without_sorting() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE hot_store_rows(store TEXT,collection TEXT,row_key TEXT,value_json BLOB,
            PRIMARY KEY(store,collection,row_key)) WITHOUT ROWID;
            CREATE TABLE asks_archive_rows(collection TEXT,row_key TEXT,value_json BLOB,sha256 TEXT,archived_at TEXT,
            PRIMARY KEY(collection,row_key)) WITHOUT ROWID;",
        )
        .unwrap();
        for (tier, cold) in [(HOT, false), (COLD, true)] {
            prepare(&db, cold).unwrap();
            let plans = db
                .prepare(&format!("EXPLAIN QUERY PLAN {}", query(tier)))
                .unwrap()
                .query_map([OPEN], |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert!(
                plans
                    .iter()
                    .any(|s| s.contains("SEARCH") && s.contains(tier.index)),
                "{plans:?}"
            );
            assert!(
                plans.iter().all(|s| !s.contains("TEMP B-TREE")),
                "{plans:?}"
            );
        }
    }
}
