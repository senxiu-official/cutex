use super::*;
use crate::asks::{model::*, store::AskState};
use std::collections::{BTreeMap, BTreeSet};

/// The only identifiers crossing from the result outbox to the agenda store.
/// The occurrence is stable across preview, wait claims, event retries and restarts.
pub(crate) struct Fact<'a> {
    ask: &'a str,
    key: String,
    occurrence: &'a str,
}

pub(crate) fn fact<'a>(state: &AskState, delivery: &'a DeliveryRecord) -> Option<Fact<'a>> {
    let key = match delivery.kind {
        DeliveryKind::Answer => {
            let answer = state.answers.get(&delivery.ref_id)?;
            if answer.ask_id != delivery.ask_id {
                return None;
            }
            format!("answer:{}:{}", answer.answer_id, answer.revision)
        }
        DeliveryKind::State => {
            let ask = state.asks.get(&delivery.ask_id)?;
            let notice = crate::asks::terminal_notices::for_delivery(ask, delivery);
            if let Some(notice) = notice.filter(|n| n.closed == Some(CloseOutcome::Accepted)) {
                format!("accepted:{}:{}", delivery.ask_id, notice.revision)
            } else if delivery.ref_id.split('@').next() == Some("accepted") {
                // Older outboxes store the canonical transition in ref_id.
                format!("accepted:{}:{}", delivery.ask_id, delivery.ref_id)
            } else {
                return None;
            }
        }
        DeliveryKind::Question => return None,
    };
    Some(Fact {
        ask: &delivery.ask_id,
        key,
        occurrence: &delivery.delivery_id,
    })
}

fn linked(db: &Connection, project: &str, host: &str, ask: &str) -> Result<Option<String>> {
    Ok(db
        .query_row(
            "SELECT m.agenda FROM agenda_members m WHERE m.project=?1 AND m.host=?2 AND m.ask_id=?3
             AND NOT EXISTS(SELECT 1 FROM agenda_work w WHERE w.project=?1 AND w.host=?2 AND w.ask_id=?3 AND w.state='unknown')",
            params![project, host, ask],
            |r| r.get(0),
        )
        .optional()?)
}

pub(crate) fn result_note(
    session: &str,
    facts: &[Fact<'_>],
    fits: impl FnOnce(&str) -> bool,
) -> Result<Option<String>> {
    if facts.is_empty() {
        return Ok(None);
    }
    let store = Store::for_host()?.opportunistic();
    // Only the project's Director or deputy receives a result summary and update hint.
    let scopes = tools::context_scopes_from(&store, session)?;
    if scopes.is_empty() {
        return Ok(None);
    }
    let host = crate::platform::host::current_host_name();
    let mut db = store.writer()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut lines = BTreeMap::new();
    for (project, term) in &scopes {
        let scope = serde_json::to_string(term)?;
        let settings = read_settings(&tx, project)?;
        if !settings.enabled(DEFAULT_ENABLED) || settings.revision != term.0 {
            continue;
        }
        for fact in facts {
            let Some(agenda) = linked(&tx, project, &host, fact.ask)? else {
                continue;
            };
            let prior:Option<(String,Option<String>,Option<String>)>=tx.query_row(
                "SELECT occurrence,scope,summary FROM agenda_result_receipts WHERE project=?1 AND agenda=?2 AND recipient=?3 AND evidence=?4",
                params![project,agenda,session,fact.key], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
            let key = (project, agenda);
            let line = match prior {
                Some((occurrence, Some(old_scope), Some(text)))
                    if occurrence == fact.occurrence && old_scope == scope =>
                {
                    text
                }
                Some(_) => continue,
                None => {
                    let line = views::notice_summary(&tx, project, &key.1, session)?;
                    tx.execute("INSERT INTO agenda_result_receipts(project,agenda,recipient,evidence,occurrence,scope,summary)
                        VALUES(?1,?2,?3,?4,?5,?6,?7)",params![project,key.1,session,fact.key,fact.occurrence,scope,line])?;
                    line
                }
            };
            lines.entry(key).or_insert(line);
        }
    }
    if lines.is_empty() {
        return Ok(None);
    }
    let summaries = lines.into_values().collect::<Vec<_>>();
    let note = format!(
        "<project-agendas>\n{}\n</project-agendas>\n{}",
        summaries.join("\n"),
        context::MANAGER_UPDATE_HINT
    );
    if !fits(&note) {
        return Ok(None);
    }
    if tools::context_scopes_from(&store, session)? != scopes {
        return Ok(None);
    }
    tx.commit()?;
    Ok(Some(note))
}

/// Observe the original delivery routes from committed outbox records. Neither
/// answer text nor titles, paths, recipient labels or previews enter this queue.
#[cfg(test)]
pub(super) fn observe_member_routes(
    store: &Store,
    project: &str,
    host: &str,
    ask: &str,
    state: &AskState,
) -> Result<()> {
    let groups = group_routes(state, state.deliveries.values().filter(|d| d.ask_id == ask));
    store_member_routes(store, project, host, ask, groups)
}

/// Resource membership and receipt extraction run outside the source store's lock.
pub(super) fn group_routes<'a>(
    state: &AskState,
    deliveries: impl IntoIterator<Item = &'a DeliveryRecord>,
) -> BTreeMap<String, Vec<Option<String>>> {
    let mut groups = BTreeMap::<String, Vec<Option<String>>>::new();
    for d in deliveries {
        if let Some(fact) = fact(state, d) {
            groups
                .entry(fact.key)
                .or_default()
                .push(crate::asks::delivery::recipient(state, d));
        }
    }
    groups
}

pub(super) fn store_member_routes(
    store: &Store,
    project: &str,
    host: &str,
    ask: &str,
    groups: BTreeMap<String, Vec<Option<String>>>,
) -> Result<()> {
    use crate::agent_management::{AgentManagementStore, ProjectId};
    if groups.is_empty() {
        return Ok(());
    }
    let roster = AgentManagementStore::open_default()?.snapshot_shared()?;
    let pid = ProjectId::new(project.to_owned())?;
    let mut members = BTreeSet::new();
    for id in groups.values().flatten().flatten() {
        if crate::memory::project_for_session(&roster, id).as_ref() == Some(&pid)
            && tools::management_role(&roster, &pid, id).is_none()
        {
            members.insert(id.as_str());
        }
    }
    let mut db = store.writer()?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let settings = read_settings(&tx, project)?;
    if !settings.enabled(DEFAULT_ENABLED) {
        return Ok(());
    }
    let Some(agenda) = linked(&tx, project, host, ask)? else {
        return Ok(());
    };
    for (evidence, recipients) in &groups {
        if recipients
            .iter()
            .all(|r| r.as_deref().is_some_and(|id| members.contains(id)))
        {
            tx.execute("INSERT INTO agenda_member_results(project,agenda,host,ask_id,evidence,switch_revision)
                VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT DO NOTHING",
                params![project,agenda,host,ask,evidence,settings.revision])?;
        }
    }
    tx.commit()?;
    Ok(())
}

#[derive(Clone)]
pub(super) struct Batch {
    pub id: String,
    pub blocks: Vec<(String, String)>,
}

impl Store {
    pub(super) fn has_member_results(&self, project: &str, revision: i64) -> Result<bool> {
        let Some(db) = self.reader()? else {
            return Ok(false);
        };
        Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM agenda_member_results n JOIN agenda_members m USING(project,agenda,host,ask_id) WHERE n.project=?1 AND n.switch_revision=?2 AND n.delivered=0)",
            params![project,revision],|r|r.get(0))?)
    }

    /// Freeze the high-water mark, identities and exact passive payload in the
    /// independent store before RPC. A later arrival cannot change a retry.
    pub(super) fn member_batch(
        &self,
        project: &str,
        revision: i64,
        scope: &str,
        session: &str,
        budget: crate::app_server::external_input::size::Budget,
    ) -> Result<Option<Batch>> {
        let mut db = self.writer()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let settings = read_settings(&tx, project)?;
        if settings.revision != revision || !settings.enabled(DEFAULT_ENABLED) {
            return Ok(None);
        }
        // Direct returns to the same recipient already carry their own annotation.
        tx.execute("UPDATE agenda_member_results AS n SET delivered=1 WHERE project=?1 AND delivered=0
            AND EXISTS(SELECT 1 FROM agenda_result_receipts r WHERE r.project=n.project AND r.agenda=n.agenda
            AND r.evidence=n.evidence AND r.recipient=?2)",params![project,session])?;
        let frozen: Option<i64> = tx
            .query_row(
                "SELECT through_seq FROM agenda_result_batches WHERE project=?1 AND scope=?2 LIMIT 1",
                params![project, scope],
                |r| r.get(0),
            )
            .optional()?;
        let through:Option<i64>=tx.query_row("SELECT max(seq) FROM (SELECT n.seq FROM agenda_member_results n JOIN agenda_members m USING(project,agenda,host,ask_id) WHERE n.project=?1 AND n.switch_revision=?2 AND n.delivered=0 ORDER BY n.seq LIMIT 128)",
            params![project,revision],|r|r.get(0))?;
        let Some(through) = through else {
            tx.commit()?;
            return Ok(None);
        };
        let mut end = frozen.unwrap_or(through);
        let eligible = |end| -> Result<Vec<String>> {
            let mut query = tx.prepare(
                "SELECT DISTINCT n.agenda FROM agenda_member_results n JOIN agenda_members m USING(project,agenda,host,ask_id) WHERE n.project=?1 AND n.switch_revision=?2
                AND n.delivered=0 AND n.seq<=?3 ORDER BY n.agenda",
            )?;
            let rows = query
                .query_map(params![project, revision, end], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        };
        let mut agendas = eligible(end)?;
        if agendas.is_empty() && end != through {
            end = through;
            agendas = eligible(end)?;
        }
        if agendas.is_empty() {
            return Ok(None);
        }
        let id = format!(
            "agenda-results-{}",
            crate::approvals::request_digest(&json!([project, scope, end, agendas]))
        );
        let saved: Option<String> = tx
            .query_row(
                "SELECT blocks FROM agenda_result_batches WHERE project=?1 AND packet_id=?2",
                params![project, id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(saved) = saved {
            let blocks = serde_json::from_str(&saved)?;
            tx.commit()?;
            return Ok(Some(Batch { id, blocks }));
        }
        let lines = agendas
            .iter()
            .map(|agenda| views::notice_summary(&tx, project, agenda, session))
            .collect::<Result<Vec<_>>>()?;
        let blocks =
            super::transport::pack(&id, &lines, budget, &format!("\n{}", context::MANAGER_UPDATE_HINT))?;
        tx.execute("INSERT INTO agenda_result_batches(project,scope,through_seq,packet_id,blocks) VALUES(?1,?2,?3,?4,?5)
            ON CONFLICT(project) DO UPDATE SET scope=excluded.scope,through_seq=excluded.through_seq,
            packet_id=excluded.packet_id,blocks=excluded.blocks",params![project,scope,end,id,serde_json::to_string(&blocks)?])?;
        tx.commit()?;
        Ok(Some(Batch { id, blocks }))
    }

    pub(super) fn finish_member_batch(
        &self,
        project: &str,
        revision: i64,
        id: &str,
        session: &str,
    ) -> Result<()> {
        let mut db = self.writer()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute("INSERT INTO agenda_result_receipts(project,agenda,recipient,evidence,occurrence)
            SELECT n.project,n.agenda,?4,n.evidence,?3 FROM agenda_member_results n JOIN agenda_members m USING(project,agenda,host,ask_id) WHERE n.project=?1 AND n.switch_revision=?2 AND n.delivered=0
            AND n.seq<=(SELECT through_seq FROM agenda_result_batches WHERE project=?1 AND packet_id=?3)
            ON CONFLICT DO NOTHING",params![project,revision,id,session])?;
        tx.execute("UPDATE agenda_member_results SET delivered=1 WHERE project=?1 AND switch_revision=?2 AND delivered=0
            AND seq<=(SELECT through_seq FROM agenda_result_batches WHERE project=?1 AND packet_id=?3)",
            params![project,revision,id])?;
        tx.execute(
            "DELETE FROM agenda_result_batches WHERE project=?1 AND packet_id=?2",
            params![project, id],
        )?;
        tx.commit()?;
        Ok(())
    }
}
