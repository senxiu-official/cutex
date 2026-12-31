use super::lineage::{self, Membership, Node, Parent};
use super::*;
use crate::asks::model::{AskRecord, ExecutionState, Requester, ReviewState};
use std::collections::{HashSet, VecDeque};

pub(crate) struct Source {
    pub ask: AskRecord,
    pub answer: Option<crate::asks::model::AnswerRecord>,
    pub lineage: Option<crate::asks::lineage::LineageRecord>,
}

#[derive(Clone, Copy)]
enum AttachmentAccess {
    Allowed,
    UnknownProject,
    Hidden,
}

fn choice(db: &Connection, project: &str, host: &str, ask: &str) -> Result<Option<Option<String>>> {
    Ok(db.query_row("SELECT agenda FROM agenda_bindings WHERE project=?1 AND host=?2 AND ask_id=?3 AND explicit=1",
        params![project,host,ask],|r|r.get(0)).optional()?)
}

pub(super) fn refresh(tx: &Transaction<'_>, project: &str, ask: &AskRef) -> Result<()> {
    let host = ask.host_id.as_str();
    let mut node=tx.prepare_cached("SELECT parent_kind,parent_id,follow_up FROM agenda_work WHERE project=?1 AND host=?2 AND ask_id=?3")?;
    let initial = lineage::resolve(&ask.ask_id, |id| {
        let selected = choice(tx, project, host, id)?;
        if selected.is_some() {
            return Ok(Some(Node {
                choice: selected,
                follow_up: None,
                parent: Parent::Unknown,
            }));
        }
        Ok(node
            .query_row(params![project, host, id], |r| {
                let kind: String = r.get(0)?;
                let parent = match kind.as_str() {
                    "root" => Parent::Root,
                    "verified" => Parent::Verified(r.get(1)?),
                    _ => Parent::Unknown,
                };
                Ok(Node {
                    choice: None,
                    follow_up: r.get(2)?,
                    parent,
                })
            })
            .optional()?)
    })?;
    let mut descendants=tx.prepare_cached("SELECT ask_id FROM agenda_work WHERE project=?1 AND host=?2 AND follow_up=?3
        UNION SELECT ask_id FROM agenda_work WHERE project=?1 AND host=?2 AND follow_up IS NULL AND parent_kind='verified' AND parent_id=?3")?;
    let mut queue = VecDeque::from([ask.ask_id.clone()]);
    let mut visited = HashSet::new();
    while let Some(id) = queue.pop_front() {
        if !visited.insert(id.clone()) {
            continue;
        }
        if id != ask.ask_id && choice(tx, project, host, &id)?.is_some() {
            continue;
        }
        if let Membership::Bound {
            agenda,
            selected_at,
        } = &initial
        {
            tx.execute("INSERT INTO agenda_members(project,host,ask_id,agenda,selected_at) VALUES(?1,?2,?3,?4,?5)
                ON CONFLICT(project,host,ask_id) DO UPDATE SET agenda=excluded.agenda,selected_at=excluded.selected_at",
                params![project,host,id,agenda,selected_at])?;
        } else {
            tx.execute(
                "DELETE FROM agenda_members WHERE project=?1 AND host=?2 AND ask_id=?3",
                params![project, host, id],
            )?;
            tx.execute("UPDATE agenda_work SET title='',result_at=NULL,result_preview=NULL,answer_revision=NULL,hydrated=0
                WHERE project=?1 AND host=?2 AND ask_id=?3 AND hydrated!=0",params![project,host,id])?;
        }
        for child in descendants.query_map(params![project, host, id], |r| r.get::<_, String>(0))? {
            queue.push_back(child?);
        }
    }
    Ok(())
}

impl Store {
    pub(crate) fn origin(&self, host: &str, ask: &AskRecord) -> Result<Option<String>> {
        let Some(requester) = local_requester(ask) else {
            return Ok(None);
        };
        let declared = ask.requester_project_id.as_deref();
        if let Some(db) = self.reader()? {
            // This stamp was committed when the project first observed the ask.
            // r329 can discard the JSON field, but cannot rewrite this evidence.
            let stamp: Option<(String, bool)> = db.query_row(
                "SELECT project, requester=?3 AND request_digest=?4
                 FROM agenda_origins WHERE host=?1 AND ask_id=?2",
                params![host, ask.ask_id, requester, ask.request_sha256],
                |r| Ok((r.get(0)?, r.get(1)?)),
            ).optional()?;
            if let Some((project, matches)) = stamp {
                return Ok((matches && declared.is_none_or(|p| p == project)).then_some(project));
            }
            if declared.is_none() {
                // Older explicit selections can retain the digest only in the
                // candidate receipt. Require an actual binding to that project.
                return Ok(db.query_row(
                    "SELECT min(c.project) FROM agenda_candidates c
                     JOIN agenda_members m USING(project,host,ask_id)
                     JOIN agenda_work w USING(project,host,ask_id)
                     WHERE c.host=?1 AND c.ask_id=?2 AND c.request_digest=?3 AND w.requester IS ?4
                     HAVING count(DISTINCT c.project)=1",
                    params![host, ask.ask_id, ask.request_sha256, ask.requester.session()], |r| r.get(0),
                ).optional()?);
            }
        }
        Ok(declared.map(str::to_owned))
    }

    pub(crate) fn attachment_source(
        &self,
        project: &str,
        host: &str,
        reference: &AskRef,
        actor: &Actor<'_>,
    ) -> Result<Source> {
        use crate::short_ids::{query, Kind};
        reference.validate()?;
        ensure!(actor.may_bind(), "forbidden");
        ensure!(reference.host_id == host, "agenda_delegation_unavailable");
        let asks = crate::asks::store::AskStore::open_default()?;
        let id = crate::short_ids::stored_id(&reference.ask_id);
        let selector = query(&id);
        let id = if selector.valid_hex && matches!(selector.kind, None | Some(Kind::Ask)) {
            if selector.hex.len() == 32 {
                format!("ask-{}", selector.hex)
            } else {
                ensure!(
                    (crate::short_ids::settings().minimum()..32).contains(&selector.hex.len()),
                    "agenda_delegation_unavailable"
                );
                let matches = asks.lookup_short_id(&selector.hex, selector.suffix_only)?;
                ensure!(!matches.truncated, "agenda_delegation_unavailable");
                let mut visible = None;
                let mut unknown_project = false;
                for ask in matches.asks {
                    match self.attachment_access(project, host, &ask, actor)? {
                        AttachmentAccess::Allowed => {
                            ensure!(visible.is_none(), "agenda_delegation_unavailable");
                            visible = Some(ask.ask_id);
                        }
                        AttachmentAccess::UnknownProject => unknown_project = true,
                        AttachmentAccess::Hidden => {}
                    }
                }
                if visible.is_none() && unknown_project {
                    anyhow::bail!("agenda_delegation_project_unknown");
                }
                visible.ok_or_else(|| anyhow::anyhow!("agenda_delegation_unavailable"))?
            }
        } else {
            id
        };
        let source = asks
            .agenda_source(&id, host)?
            .ok_or_else(|| anyhow::anyhow!("agenda_delegation_unavailable"))?;
        match self.attachment_access(project, host, &source.ask, actor)? {
            AttachmentAccess::Allowed => (),
            AttachmentAccess::UnknownProject => anyhow::bail!("agenda_delegation_project_unknown"),
            AttachmentAccess::Hidden => anyhow::bail!("agenda_delegation_unavailable"),
        }
        Ok(source)
    }

    fn attachment_access(
        &self,
        project: &str,
        host: &str,
        ask: &AskRecord,
        actor: &Actor<'_>,
    ) -> Result<AttachmentAccess> {
        let role = actor.authority.role();
        let requester = ask.requester.session() == Some(actor.id);
        let participant = requester
            || (role != Role::Coordinator
                && ((ask.remote.is_none() && ask.target_cutex_session_id == actor.id)
                    || crate::director_address::can_read(ask, actor.id)));
        if !(participant || role == Role::Owner || (actor.manages() && ask.requester.is_owner())) {
            return Ok(AttachmentAccess::Hidden);
        }
        Ok(match self.origin(host, ask)?.as_deref() {
            Some(origin) if origin == project => AttachmentAccess::Allowed,
            // Only independent access to the delegation can disclose missing provenance.
            None if (participant || role == Role::Owner) && ask.requester_project_id.is_none() =>
                AttachmentAccess::UnknownProject,
            _ => AttachmentAccess::Hidden,
        })
    }

    pub(crate) fn observe_source(
        &self,
        project: &str,
        host: &str,
        ask: &AskRecord,
        answer: Option<&crate::asks::model::AnswerRecord>,
        lineage: Option<&crate::asks::lineage::LineageRecord>,
    ) -> Result<()> {
        if !self.settings(project)?.enabled(DEFAULT_ENABLED) {
            return Ok(());
        }
        Self::observe_source_on(&mut self.writer()?, project, host, ask, answer, lineage)
    }

    pub(super) fn observe_source_on(
        db: &mut Connection,
        project: &str,
        host: &str,
        ask: &AskRecord,
        answer: Option<&crate::asks::model::AnswerRecord>,
        lineage: Option<&crate::asks::lineage::LineageRecord>,
    ) -> Result<()> {
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !read_settings(&tx, project)?.enabled(DEFAULT_ENABLED) {
            return Ok(());
        }
        if let Some(origin) = ask.requester_project_id.as_deref() {
            ensure!(origin == project, "not_found");
            let requester = local_requester(ask).ok_or_else(|| anyhow::anyhow!("not_found"))?;
            // Older binaries may rewrite delegation JSON without the new field.
            // Preserve independently verified provenance once its enabled project sees it.
            tx.execute("INSERT INTO agenda_origins(project,host,ask_id,requester,request_digest) VALUES(?1,?2,?3,?4,?5)
                ON CONFLICT(host,ask_id) DO NOTHING",params![origin,host,ask.ask_id,requester,ask.request_sha256])?;
        }
        let parent = ask
            .source_lineage
            .as_ref()
            .filter(|p| ask.requester.session() == Some(p.owner_session_id.as_str()))
            .and(ask.parent_ask.as_deref());
        let (kind, parent) = match lineage.map(|l| &l.parent) {
            Some(crate::asks::lineage::ParentFact::None) => ("root", None),
            Some(crate::asks::lineage::ParentFact::Verified(p))
                if p.reference.host_id() == host =>
            {
                ("verified", Some(p.reference.id()))
            }
            None if parent.is_some() => ("verified", parent),
            None if ask.requester.is_owner() && ask.parent_ask.is_none() => ("root", None),
            _ => ("unknown", None),
        };
        let changed=tx.execute("INSERT INTO agenda_work(project,host,ask_id,parent_kind,parent_id,follow_up,title,state,source_revision,activity_at,requester,target)
            VALUES(?1,?2,?3,?4,?5,?6,'',?7,?8,?9,?10,?11) ON CONFLICT(project,host,ask_id) DO UPDATE SET
            parent_kind=excluded.parent_kind,parent_id=excluded.parent_id,follow_up=excluded.follow_up,state=excluded.state,
            source_revision=excluded.source_revision,activity_at=excluded.activity_at WHERE excluded.source_revision>agenda_work.source_revision
            OR (excluded.source_revision=agenda_work.source_revision AND (agenda_work.state='unknown' OR (agenda_work.parent_kind='unknown' AND excluded.parent_kind!='unknown')))",
            params![project,host,ask.ask_id,kind,parent,ask.follow_up_of,work_state(ask),i64::try_from(ask.revision)?,ask.updated_at,
                ask.requester.session(),ask.remote.is_none().then_some(&ask.target_cutex_session_id)])?;
        let reference = AskRef {
            host_id: host.into(),
            ask_id: ask.ask_id.clone(),
        };
        Store::bind_candidate(&tx, project, host, ask)?;
        if changed > 0 {
            refresh(&tx, project, &reference)?;
        }
        let member:Option<(String,i64)>=tx.query_row("SELECT m.agenda,w.hydrated FROM agenda_members m JOIN agenda_work w USING(project,host,ask_id) WHERE m.project=?1 AND m.host=?2 AND m.ask_id=?3 AND w.source_revision=?4 LIMIT 1",
            params![project,host,ask.ask_id,i64::try_from(ask.revision)?],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        let Some((agenda, hydrated)) = member else {
            tx.commit()?;
            return Ok(());
        };
        if changed > 0 || hydrated != 1 {
            tx.execute("UPDATE agenda_work SET title=?4,hydrated=1,result_at=NULL,result_preview=NULL,answer_revision=NULL
                WHERE project=?1 AND host=?2 AND ask_id=?3",params![project,host,ask.ask_id,ask.title])?;
            let (kind, milestone) =
                if ask.closed == Some(crate::asks::model::CloseOutcome::Accepted) {
                    ("delegationAccepted", Some("accepted"))
                } else {
                    ("delegationChanged", None)
                };
            work_event(
                &tx,
                project,
                &reference,
                kind,
                &ask.updated_at,
                &json!({"title":ask.title,"askRef":reference,"milestone":milestone,"state":work_state(ask)}),
                &format!("state:{}:{}", ask.ask_id, ask.revision),
            )?;
        }
        if let Some(answer) = answer
            .filter(|a| a.ask_id == ask.ask_id && ask.answer_id.as_ref() == Some(&a.answer_id))
        {
            tx.execute("UPDATE agenda_work SET result_at=?4,result_preview=?5,answer_revision=?6 WHERE project=?1 AND host=?2 AND ask_id=?3
                AND source_revision=?7",params![project,host,ask.ask_id,answer.created_at,answer.preview,answer.revision,i64::try_from(ask.revision)?])?;
            work_event(
                &tx,
                project,
                &reference,
                "delegationReturned",
                &answer.created_at,
                &json!({"askRef":reference,"title":ask.title,"milestone":"returned","answerRevision":answer.revision}),
                &format!("answer:{}:{}", answer.answer_id, answer.revision),
            )?;
        }
        tx.commit()?;
        if changed > 0 || hydrated != 1 {
            crate::management::v2::project_agendas::invalidate(
                project,
                &json!({"agendaId":agenda,"revision":ask.revision}),
            )?;
        }
        Ok(())
    }
}

fn local_requester(ask: &AskRecord) -> Option<&str> {
    if ask.peer_inbound.is_some() {
        return None;
    }
    match &ask.requester {
        Requester::Owner => Some("owner"),
        Requester::Agent {
            cutex_session_id, ..
        } => Some(cutex_session_id),
        Requester::Peer { .. } => None,
    }
}

fn work_event(
    tx: &Transaction<'_>,
    project: &str,
    ask: &AskRef,
    kind: &str,
    at: &str,
    payload: &Value,
    key: &str,
) -> Result<()> {
    let inserted=tx.execute("INSERT INTO agenda_events(project,at,actor,kind,payload,source_key) VALUES(?1,?2,'system',?3,?4,?5)
        ON CONFLICT(project,source_key) DO NOTHING",params![project,at,kind,serde_json::to_string(payload)?,key])?;
    if inserted > 0 {
        tx.execute(
            "INSERT INTO agenda_work_events(seq,project,host,ask_id) VALUES(?1,?2,?3,?4)",
            params![tx.last_insert_rowid(), project, ask.host_id, ask.ask_id],
        )?;
    }
    Ok(())
}

fn work_state(ask: &AskRecord) -> &'static str {
    if ask.closed.is_some() {
        return "ended";
    }
    if ask.review == Some(ReviewState::AwaitingAcceptance) {
        return "awaitingAcceptance";
    }
    match ask.execution {
        ExecutionState::PendingReview | ExecutionState::Queued => "queued",
        ExecutionState::Admitted | ExecutionState::Running => "running",
        ExecutionState::Answered => "ended",
        ExecutionState::Failed
        | ExecutionState::Interrupted
        | ExecutionState::Rejected
        | ExecutionState::Cancelled => "interrupted",
    }
}
