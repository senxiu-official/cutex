use super::*;
use crate::asks::{model::AskRecord, store::AskError, tools::ToolContext};
use std::cell::RefCell;

#[derive(Clone)]
struct Intent {
    project: String,
    actor: String,
    action: String,
}
impl Intent {
    fn current_authority(&self) -> Result<Authority> {
        if self.actor == "owner" {
            return Ok(Authority::Owner);
        }
        Ok(tools::project_authority(&self.actor, Some(&self.project))?.1)
    }
}
struct ApprovalIntent<'a> {
    id: &'a str,
    reference: &'a AskRef,
    revision: i64,
    control_digest: &'a str,
}
thread_local! {static CREATION: RefCell<Option<Intent>>=const{RefCell::new(None)};}

pub(crate) fn error(e: anyhow::Error) -> AskError {
    let code = match e.to_string().as_str() {
        "not_found" | "agenda_not_found" => "agenda_not_found",
        "agenda_delegation_unavailable" => "agenda_delegation_unavailable",
        "agenda_delegation_project_unknown" => "agenda_delegation_project_unknown",
        "agenda_artifact_unavailable" => "agenda_artifact_unavailable",
        "forbidden" => "agenda_forbidden",
        "ambiguous" => "agenda_ambiguous",
        "agenda_disabled" => "agenda_disabled",
        "agenda_busy" => "agenda_busy",
        "action_id_conflict" => "action_id_conflict",
        "revision_conflict" => "revision_conflict",
        "project_required" => "project_required",
        "invalid_request" => "invalid_arguments",
        "agenda_notes_too_large" => "agenda_notes_too_large",
        "agenda_ref_label_too_long" => "agenda_ref_label_too_long",
        "agenda_ref_target_too_long" => "agenda_ref_target_too_long",
        "agenda_ref_limit" => "agenda_ref_limit",
        "agenda_authority_changed" => "agenda_authority_changed",
        "owner_reopen_required" => "owner_reopen_required",
        "project_archived" => "project_archived",
        _ => "agenda_unavailable",
    };
    let error = AskError::new(code, super::error_message(code));
    if code == "agenda_busy" {
        error.with(json!({"retryable":true}))
    } else if let Some(conflict) = e.downcast_ref::<BindingConflict>() {
        error.with(json!({"agendaId":conflict.agenda_id,"bindingRevision":conflict.revision}))
    } else {
        error
    }
}

pub(crate) fn refusal(e: anyhow::Error) -> Value {
    let e = error(e);
    let mut out = if e.extra.is_object() {
        e.extra
    } else {
        json!({})
    };
    out["code"] = json!(e.code);
    out
}

pub(super) fn resolve(db: &Connection, project: &str, selector: &str) -> Result<Option<String>> {
    super::actions::valid_id(selector)?;
    ensure!(!selector.trim().is_empty(), "invalid_request");
    if selector == "none" {
        return Ok(None);
    }
    let mut rows = db.prepare(
        "SELECT id FROM agendas WHERE project=?1 AND (id=?2 OR title=?2)
        ORDER BY id=?2 DESC,id LIMIT 2",
    )?;
    let ids = rows
        .query_map(params![project, selector], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let first = ids.first().ok_or_else(|| anyhow::anyhow!("not_found"))?;
    ensure!(ids.len() == 1 || first == selector, "ambiguous");
    super::actions::ensure_editable(db, project, first)?;
    Ok(Some(first.clone()))
}

fn creation_project(ctx: &ToolContext<'_>, args: &Value, selector: &str) -> Result<String> {
    let roles: Vec<_> = tools::selection_rights(ctx.caller)?.into_iter().collect();
    ensure!(!roles.is_empty(), "forbidden");
    if roles.len() == 1 {
        return Ok(roles[0].0.clone());
    }
    if let Some(p) = args.pointer("/targetRef/projectId").and_then(Value::as_str) {
        return roles
            .into_iter()
            .find(|(id, _)| id == p)
            .map(|v| v.0)
            .ok_or_else(|| anyhow::anyhow!("not_found"));
    }
    if selector == "none" {
        let target = args["target"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("project_required"))?;
        let dir = ctx
            .world
            .directory()
            .map_err(|_| anyhow::anyhow!("not_found"))?;
        let recipient = dir
            .resolve(Some(ctx.caller), target)
            .map_err(|_| anyhow::anyhow!("project_required"))?;
        return roles
            .into_iter()
            .find(|(p, _)| Some(p.as_str()) == recipient.project.as_deref())
            .map(|v| v.0)
            .ok_or_else(|| anyhow::anyhow!("project_required"));
    }
    let store = Store::for_host()?;
    let db = store
        .reader()?
        .ok_or_else(|| anyhow::anyhow!("agenda_disabled"))?;
    let mut matches = Vec::new();
    for (project, _) in roles {
        let mut q=db.prepare_cached("SELECT id FROM agendas WHERE project=?1 AND (id=?2 OR title=?2) ORDER BY id=?2 DESC,id LIMIT 2")?;
        for id in q.query_map(params![project, selector], |r| r.get::<_, String>(0))? {
            matches.push((project.clone(), id?));
        }
    }
    if matches.iter().any(|(_, id)| id == selector) {
        matches.retain(|(_, id)| id == selector);
    }
    ensure!(!matches.is_empty(), "not_found");
    ensure!(matches.len() == 1, "ambiguous");
    Ok(matches.pop().expect("one match").0)
}

impl Store {
    // Sparse index for the short interval between the agenda intent and the
    // original action receipt. A fresh omitted action does one path lookup
    // and never opens or waits for the optional SQLite database.
    fn pending_path(&self, actor: &str, kind: &str, action: &str) -> PathBuf {
        self.root.join(format!(
            "intent-{}",
            crate::approvals::request_digest(&json!([actor, kind, action]))
        ))
    }

    fn check_pending(&self, actor: &str, kind: &str, action: &str) -> Result<()> {
        if self.pending_path(actor, kind, action).exists() {
            // Wait only for this matching hint's writer to settle; a WAL
            // reader alone could otherwise observe the snapshot before commit.
            let mut db = self.writer()?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let reserved:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM agenda_selections WHERE actor=?1 AND operation=?2 AND action_id=?3)",
                params![actor,kind,action],|r|r.get(0))?;
            ensure!(!reserved, "action_id_conflict");
            self.clear_pending(actor, kind, action);
        }
        Ok(())
    }

    pub(super) fn clear_pending(&self, actor: &str, kind: &str, action: &str) {
        let _ = std::fs::remove_file(self.pending_path(actor, kind, action));
    }
    fn verify_omitted_selection(&self, actor: &str, kind: &str, action: &str) -> Result<()> {
        self.check_pending(actor, kind, action)?;
        let Ok(Some(db)) = self.clone().opportunistic().reader() else {
            return Ok(());
        };
        let reserved: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM agenda_selections WHERE actor=?1 AND operation=?2 AND action_id=?3)",
            params![actor, kind, action],
            |row| row.get(0),
        ).unwrap_or(false);
        ensure!(!reserved, "action_id_conflict");
        Ok(())
    }

    fn reserve(
        &self,
        intent: &Intent,
        kind: &str,
        selector: &str,
        body: &Value,
        already_committed: bool,
        approval: Option<ApprovalIntent<'_>>,
    ) -> Result<()> {
        let authority = intent.current_authority()?;
        ensure!(
            match kind {
                "delegate" => matches!(
                    authority.role(),
                    Role::Director | Role::Deputy | Role::Coordinator
                ),
                "approval" => matches!(authority.role(), Role::Owner | Role::Director),
                _ => false,
            },
            "forbidden"
        );
        let authority = serde_json::to_string(&authority)?;
        let mut db = self.writer()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure!(
            read_settings(&tx, &intent.project)?.enabled(DEFAULT_ENABLED),
            "agenda_disabled"
        );
        let digest = crate::approvals::request_digest(body);
        let previous: Option<(String, String, String, Option<String>)> = tx
            .query_row(
                "SELECT project,selector,digest,authority FROM agenda_selections WHERE actor=?1 AND operation=?2 AND action_id=?3",
                params![intent.actor, kind, intent.action],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        if let Some(old) = previous {
            ensure!(
                old.3.as_deref() == Some(authority.as_str()),
                "agenda_authority_changed"
            );
            ensure!(
                old.0 == intent.project && old.1 == selector && old.2 == digest,
                "action_id_conflict"
            );
            return Ok(());
        }
        ensure!(!already_committed, "action_id_conflict");
        let id = resolve(&tx, &intent.project, selector)?;
        tx.execute("INSERT INTO agenda_selections(project,actor,action_id,operation,selector,agenda,digest,authority)
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![intent.project,intent.actor,intent.action,kind,selector,id,digest,authority])?;
        if let Some(a) = approval {
            tx.execute("UPDATE agenda_selections SET approval_id=?4,host=?5,ask_id=?6,expected_binding=?7,control_digest=?8
                WHERE actor=?1 AND operation=?2 AND action_id=?3",params![intent.actor,kind,intent.action,a.id,a.reference.host_id,
                a.reference.ask_id,a.revision,a.control_digest])?;
        }
        // Publish the hint while this transaction still owns the write lock.
        // A reader finding an uncommitted hint verifies against the durable row.
        let marker = self.pending_path(&intent.actor, kind, &intent.action);
        crate::platform::file_lock::open_private(&marker, true)?.sync_all()?;
        #[cfg(unix)]
        std::fs::File::open(&self.root)?.sync_all()?;
        tx.commit()?;
        Ok(())
    }

    pub(super) fn bind_candidate(
        tx: &Transaction<'_>,
        project: &str,
        host: &str,
        ask: &AskRecord,
    ) -> Result<()> {
        let found:Option<(Option<String>,String,String,Option<String>)>=tx.query_row("SELECT s.agenda,c.actor,c.action_id,s.authority FROM agenda_candidates c JOIN agenda_selections s USING(project,actor,operation,action_id) WHERE c.project=?1 AND c.host=?2 AND c.ask_id=?3
            AND c.operation='delegate' AND c.request_digest=?4 AND c.actor=?5 AND c.action_id=?6 AND s.applied_ask IS NULL",
            params![project,host,ask.ask_id,ask.request_sha256,ask.requester.session(),ask.action_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
        if let Some((agenda, actor, id, authority)) = found {
            let authority = authority.as_deref().map(serde_json::from_str::<Authority>).transpose()?;
            if let Some(saved @ Authority::Assistant { .. }) = authority {
                let current = crate::personal_assistants::resource_access::agenda_roles(&actor);
                if !matches!(saved, Authority::Assistant { edit: true, .. })
                    || current.get(project).is_none_or(|access| access.authority != saved)
                {
                    return Ok(());
                }
            }
            if let Some(dest) = &agenda {
                let closed: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM agendas WHERE project=?1 AND id=?2 AND state='closed' AND closed_role='owner')", params![project,dest], |r| r.get(0))?;
                if closed {
                    return Ok(());
                }
            }
            let reference = AskRef {
                host_id: host.into(),
                ask_id: ask.ask_id.clone(),
            };
            let n=tx.execute("INSERT INTO agenda_bindings(project,host,ask_id,agenda,revision,last_action,explicit)
                VALUES(?1,?2,?3,?4,1,?5,1) ON CONFLICT(project,host,ask_id) DO NOTHING",params![project,host,ask.ask_id,agenda,id])?;
            if n == 0 {
                let previous = super::actions::binding(tx, project, &reference)?;
                if previous.0 != agenda || previous.2.as_deref() != Some(&id) {
                    return Ok(());
                }
            } else {
                append(
                    tx,
                    project,
                    agenda.as_deref(),
                    &actor,
                    "delegateSelection",
                    &json!({"askRef":reference,"actionId":id,"authority":authority}),
                )?;
                super::projection::refresh(tx, project, &reference)?;
            }
            tx.execute("UPDATE agenda_selections SET applied_ask=?4 WHERE actor=?1 AND operation='delegate' AND action_id=?2 AND project=?3",
                params![actor,id,project,ask.ask_id])?;
        }
        Ok(())
    }
}

pub(crate) fn capture_candidate(host: &str, ask: &AskRecord) -> Result<()> {
    CREATION.with(|cell|{
        let pending=cell.borrow();
        let Some(i)=pending.as_ref() else{return Ok(())};
        ensure!(ask.requester.session()==Some(i.actor.as_str()) && ask.action_id==i.action,"action_id_conflict");
        let authority=i.current_authority()?;
        let role=authority.role();
        if role==Role::Coordinator {
            let snapshot=crate::agent_management::AgentManagementStore::open_default()?.snapshot_shared()?;
            let project=crate::agent_management::ProjectId::new(i.project.clone())?;
            ensure!(snapshot.projects.get(&project).is_some_and(|p|p.authorized_director_session.as_str()==ask.target_cutex_session_id),"forbidden");
        } else {ensure!(matches!(role,Role::Director|Role::Deputy),"forbidden");}
        let store=Store::for_host()?;
        let db=store.writer()?;
        let current:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM agenda_selections WHERE project=?1 AND actor=?2
            AND action_id=?3 AND operation='delegate' AND authority=?4)",params![i.project,i.actor,i.action,serde_json::to_string(&authority)?],|r|r.get(0))?;
        ensure!(current,"agenda_authority_changed");

        db.execute("INSERT INTO agenda_candidates(project,host,ask_id,actor,action_id,operation,request_digest)
            VALUES(?1,?2,?3,?4,?5,'delegate',?6) ON CONFLICT(host,ask_id,operation) DO NOTHING",
            params![i.project,host,ask.ask_id,i.actor,i.action,ask.request_sha256])?;
        Ok(())
    })
}

pub(crate) fn creation_scope(requester: &str, action: &str) -> Option<String> {
    CREATION.with(|cell| {
        cell.borrow()
            .as_ref()
            .filter(|i| i.actor == requester && i.action == action)
            .map(|i| i.project.clone())
    })
}

pub(crate) fn selected_creation() -> bool {
    CREATION.with(|c| c.borrow().is_some())
}

pub(crate) struct ApprovalSelection {
    intent: Intent,
    approval: String,
    reference: AskRef,
}

impl ApprovalSelection {
    /// Page all pending decisions, including operations whose original event
    /// has expired. A stale decision cannot hold up other projects' feeds.
    pub(super) fn reconcile(agendas: &Store, after: &mut i64) -> Result<bool> {
        let Some(db) = agendas.reader()? else {
            return Ok(false);
        };
        let mut q=db.prepare("SELECT s.rowid,s.project,s.actor,s.action_id,s.host,s.ask_id,s.approval_id FROM agenda_selections s JOIN agenda_settings p ON p.project=s.project WHERE s.operation='approval' AND s.applied_ask IS NULL
            AND s.rowid>?1 AND (p.choice='on' OR (p.choice='inherit' AND ?2)) ORDER BY s.rowid LIMIT 32")?;
        let pending = q
            .query_map(params![*after, DEFAULT_ENABLED], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    Self {
                        intent: Intent {
                            project: r.get(1)?,
                            actor: r.get(2)?,
                            action: r.get(3)?,
                        },
                        reference: AskRef {
                            host_id: r.get(4)?,
                            ask_id: r.get(5)?,
                        },
                        approval: r.get(6)?,
                    },
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(q);
        drop(db);
        let more = pending.len() == 32;
        if !pending.is_empty() {
            let asks = crate::asks::store::AskStore::open_default()?;
            for (cursor, selection) in pending {
                let receipt = asks.inspect(|s| {
                    crate::asks::operations::lookup(
                        s,
                        &selection.intent.actor,
                        &selection.intent.action,
                    )
                })?;
                if receipt["status"] == "found"
                    && receipt["result"]["routingApproval"]["id"] == selection.approval
                    && receipt["result"]["routingApproval"]["state"] == "approved"
                {
                    if let Err(e) = selection.finish(&receipt["result"]) {
                        if e.downcast_ref::<BindingConflict>().is_none()
                            && !matches!(
                                e.to_string().as_str(),
                                "action_id_conflict"
                                    | "agenda_authority_changed"
                                    | "forbidden"
                                    | "owner_reopen_required"
                                    | "agenda_disabled"
                            )
                        {
                            return Err(e);
                        }
                    }
                }
                *after = cursor;
            }
        }
        if !more {
            *after = 0;
        }
        Ok(more)
    }

    pub(crate) fn prepare(
        store: &crate::asks::store::AskStore,
        actor: &str,
        action: &str,
        approval: &str,
        body: &mut Value,
        http_path: Option<&str>,
    ) -> Result<Option<Self>> {
        let original = body.get("agenda").map(|_| body.clone());
        let Some(selector) = body.as_object_mut().and_then(|o| o.remove("agenda")) else {
            ensure!(
                body.get("expectedBindingRevision").is_none(),
                "invalid_request"
            );
            Store::for_host()?.check_pending(actor, "approval", action)?;
            let key = format!("{actor}\u{1f}{action}");
            if store.inspect(|s| s.actions.contains_key(&key))? {
                Store::for_host()?.verify_omitted_selection(actor, "approval", action)?;
            }
            return Ok(None);
        };
        ensure!(body["decision"] == "approve", "invalid_request");
        let selector = selector
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("invalid_request"))?;
        let expected = body
            .as_object_mut()
            .and_then(|o| o.remove("expectedBindingRevision"))
            .map(|v| {
                v.as_i64()
                    .filter(|n| *n >= 0)
                    .ok_or_else(|| anyhow::anyhow!("invalid_request"))
            })
            .transpose()?;
        let allowed_project = if actor == "owner" {
            None
        } else {
            let hint = body["project_id"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("invalid_request"))?;
            ensure!(
                tools::project_for(actor, Some(hint))?.1 == Role::Director,
                "forbidden"
            );
            Some(hint.to_owned())
        };
        let (record, previous) = store.inspect(|s| {
            (
                s.routing
                    .approvals
                    .get(approval)
                    .filter(|r| allowed_project.as_ref().is_none_or(|p| p == &r.project_id))
                    .cloned(),
                crate::asks::operations::lookup(s, actor, action)["status"] == "found",
            )
        })?;
        let record = record.ok_or_else(|| anyhow::anyhow!("not_found"))?;
        let project = record.project_id;
        let host = crate::platform::host::current_host_name();
        ensure!(record.delegation_ref.host_id() == host, "not_found");
        let ask = store
            .lookup_ask(record.delegation_ref.id())?
            .ok_or_else(|| anyhow::anyhow!("not_found"))?;
        let agendas = Store::for_host()?;
        ensure!(
            agendas.origin(&host, &ask)?.as_deref() == Some(project.as_str()),
            "not_found"
        );
        let reference = AskRef {
            host_id: host,
            ask_id: ask.ask_id,
        };
        let db = agendas.enabled_reader(&project)?;
        let (current, rev, _, _) = super::actions::binding(&db, &project, &reference)?;
        if !previous && expected.is_some_and(|v| v != rev) {
            return Err(BindingConflict {
                agenda_id: current,
                revision: rev,
            }
            .into());
        }
        let original = original.as_ref().expect("selected approval body");
        let control = match http_path {
            Some(path) => json!({"operation":"approval.decide","path":path,"body":original}),
            None => {
                json!({"domain":"delegation-routing-control-v1","projectId":project,"arguments":original})
            }
        };
        let intent = Intent {
            project,
            actor: actor.into(),
            action: action.into(),
        };
        agendas.reserve(
            &intent,
            "approval",
            selector,
            &json!([approval, expected, body]),
            previous,
            Some(ApprovalIntent {
                id: approval,
                reference: &reference,
                revision: rev,
                control_digest: &crate::approvals::request_digest(&control),
            }),
        )?;
        Ok(Some(Self {
            intent,
            approval: approval.into(),
            reference,
        }))
    }

    pub(crate) fn finish(self, receipt: &Value) -> Result<Value> {
        ensure!(
            receipt["routingApproval"]["id"] == self.approval
                && receipt["routingApproval"]["state"] == "approved"
                && receipt["delegationId"] == self.reference.ask_id,
            "invalid_request"
        );
        let i = &self.intent;
        let roster = crate::agent_management::AgentManagementStore::open_default()?;
        let fence = roster.lock_mutations()?;
        let authority = serde_json::to_string(&i.current_authority()?)?;
        let store = Store::for_host()?;
        let mut db = store.writer()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure!(
            read_settings(&tx, &i.project)?.enabled(DEFAULT_ENABLED),
            "agenda_disabled"
        );
        let (dest, applied, expected, digest, recorded): (Option<String>, Option<String>, i64, String, Option<String>) = tx
            .query_row(
            "SELECT agenda,applied_ask,expected_binding,control_digest,authority FROM agenda_selections WHERE project=?1 AND actor=?2 AND operation='approval' AND action_id=?3",
            params![i.project, i.actor, i.action],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )?;
        ensure!(
            recorded.as_deref() == Some(authority.as_str()),
            "agenda_authority_changed"
        );
        ensure!(
            receipt["receipt"]["effectState"] == "committed"
                && receipt["receipt"]["actionId"] == i.action
                && receipt["receipt"]["requestDigest"] == digest,
            "action_id_conflict"
        );
        let changed = applied.is_none();
        if let Some(previous) = applied {
            ensure!(previous == self.reference.ask_id, "action_id_conflict");
        } else {
            let (current, rev, _, _) = super::actions::binding(&tx, &i.project, &self.reference)?;
            if expected != rev {
                return Err(BindingConflict {
                    agenda_id: current,
                    revision: rev,
                }
                .into());
            }
            super::actions::write_binding(
                &tx,
                &i.project,
                &self.reference,
                dest.as_deref(),
                rev,
                &i.action,
                true,
            )?;
            append(
                &tx,
                &i.project,
                dest.as_deref(),
                &i.actor,
                "approvalSelection",
                &json!({"askRef":self.reference,"approvalId":self.approval,"authority":serde_json::from_str::<Authority>(&authority)?}),
            )?;
            tx.execute("UPDATE agenda_selections SET applied_ask=?4 WHERE project=?1 AND actor=?2 AND action_id=?3 AND operation='approval'",
                params![i.project,i.actor,i.action,self.reference.ask_id])?;
        }
        tx.commit()?;
        drop(fence);
        store.clear_pending(&i.actor, "approval", &i.action);
        let receipt = json!({"agendaId":dest,"askRef":self.reference,"bindingRevision":expected+1});
        if changed {
            crate::management::v2::project_agendas::invalidate(&i.project, &receipt)?;
        }
        Ok(receipt)
    }
}

/// Called only after the original store has identified an existing delegation
/// action. Fresh ordinary submissions do not open the agenda database here.
pub(crate) fn check_delegate_replay(
    actor: &str,
    action: &str,
) -> std::result::Result<(), AskError> {
    if !selected_creation() {
        Store::for_host()
            .and_then(|store| store.verify_omitted_selection(actor, "delegate", action))
            .map_err(error)?;
    }
    Ok(())
}

pub(crate) fn delegate(
    ctx: &ToolContext<'_>,
    mut args: Value,
    id: &str,
    run: impl FnOnce(Value) -> std::result::Result<Value, AskError>,
) -> std::result::Result<Value, AskError> {
    let Some(selector) = args.as_object_mut().and_then(|o| o.remove("agenda")) else {
        if let Ok(store) = Store::for_host() {
            store
                .check_pending(ctx.caller, "delegate", id)
                .map_err(error)?;
        }
        return run(args);
    };
    let selector = selector
        .as_str()
        .ok_or_else(|| AskError::new("invalid_arguments", "agenda must be a string"))?;
    let project = creation_project(ctx, &args, selector).map_err(error)?;
    let actor = crate::asks::model::Requester::Agent {
        cutex_session_id: ctx.caller.into(),
        name: None,
    };
    let committed = ctx
        .store
        .inspect(|s| s.find_by_action(&actor, id).is_some())
        .map_err(error)?
        || ctx
            .store
            .archived_by_action(&actor, id)
            .map_err(error)?
            .is_some();
    let i = Intent {
        project: project.clone(),
        actor: ctx.caller.into(),
        action: id.into(),
    };
    let store = Store::for_host().map_err(error)?;
    store
        .reserve(&i, "delegate", selector, &args, committed, None)
        .map_err(error)?;
    struct Reset(Option<Intent>);
    impl Drop for Reset {
        fn drop(&mut self) {
            CREATION.with(|c| c.replace(self.0.take()));
        }
    }
    let _reset = Reset(CREATION.with(|c| c.replace(Some(i))));
    let mut result = run(args)?;
    if result["ok"] == false {
        return Ok(result);
    }
    let complete = (|| -> Result<()> {
        let host = crate::platform::host::current_host_name();
        let active = ctx
            .store
            .inspect(|s| s.find_by_action(&actor, id).map(|a| a.ask_id.clone()))?;
        let key = match active {
            Some(key) => Some(key),
            None => ctx.store.archived_by_action(&actor, id)?.map(|a| a.ask_id),
        }
        .ok_or_else(|| anyhow::anyhow!("agenda_source_pending"))?;
        let source = ctx
            .store
            .agenda_source(&key, &host)?
            .ok_or_else(|| anyhow::anyhow!("agenda_source_pending"))?;
        ensure!(
            store.origin(&host, &source.ask)?.as_deref() == Some(project.as_str()),
            "agenda_source_pending"
        );
        store.observe_source(
            &project,
            &host,
            &source.ask,
            source.answer.as_ref(),
            source.lineage.as_ref(),
        )?;
        let db = store.enabled_reader(&project)?;
        let matched:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM agenda_candidates c JOIN agenda_selections s USING(project,actor,action_id,operation) WHERE project=?1 AND c.host=?2
            AND c.ask_id=?3 AND actor=?4 AND action_id=?5 AND operation='delegate' AND c.request_digest=?6 AND s.applied_ask=c.ask_id)",
            params![project,host,key,ctx.caller,id,source.ask.request_sha256],|r|r.get(0))?;
        ensure!(matched, "agenda_binding_pending");
        store.clear_pending(ctx.caller, "delegate", id);
        Ok(())
    })();
    if let Err(error) = complete {
        eprintln!("agenda binding pending for action {id}: {error:#}");
        result["agendaSelection"] = json!({"state":"pending"});
    }
    Ok(result)
}
