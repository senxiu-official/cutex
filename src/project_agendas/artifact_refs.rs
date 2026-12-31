//! Local, project-scoped artifact references. Artifact and agenda writes use
//! separate transactions. The agenda transaction owns detach suppression.
use super::*;
use crate::agent_management::{AgentManagementSnapshot, AgentManagementStore, ProjectId, ProjectLifecycle, project_entry};
use crate::artifacts::{
    self, ArtifactSummary, ArtifactVersion, Scope, Which, host::ArtifactHost, store::ArtifactStore,
};

pub(crate) const CHANGED: &str = "cutex/projectAgenda/changed";

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Op {
    Attach,
    Detach,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ArtifactAction {
    op: Op,
    agenda_id: String,
    artifact_id: String,
    expected_revision: Option<i64>,
}

fn member_project(session: &str) -> Result<Option<String>> {
    let snapshot = crate::memory::load_agent_management_directory()?;
    Ok(crate::memory::project_for_session(&snapshot, session)
        .filter(|id| {
            project_entry(&snapshot, id)
                .is_some_and(|(_, state)| state.lifecycle == ProjectLifecycle::Active)
        })
        .map(|id| id.as_str().to_owned()))
}

pub(super) fn member_has_agendas(session: &str) -> Result<bool> {
    let store = Store::for_host()?;
    let Some(db) = store.reader()? else {
        return Ok(false);
    };
    let Some(project) = member_project(session)? else {
        return Ok(false);
    };
    Ok(read_settings(&db, &project)?.enabled(DEFAULT_ENABLED))
}

fn attachment_label(artifact: &ArtifactSummary) -> String {
    artifact
        .name
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(80)
        .collect()
}

fn local_artifact(
    project: &str, version: Option<(ArtifactSummary, ArtifactVersion)>,
) -> Result<ArtifactSummary> {
    let (artifact, _) = version
        .filter(|(artifact, _)| artifact.scope == Scope::project(project))
        .ok_or_else(|| anyhow::anyhow!("agenda_artifact_unavailable"))?;
    Ok(artifact)
}

fn revision_bump(tx: &Transaction<'_>, project: &str, agenda: &str) -> Result<i64> {
    tx.execute(
        "UPDATE agendas SET updated_at=?3,revision=revision+1 WHERE project=?1 AND id=?2",
        params![
            project,
            agenda,
            crate::asks::now_rfc3339(chrono::Utc::now())
        ],
    )?;
    actions::revision(tx, project, agenda)
}

fn suppress(tx: &Transaction<'_>, project: &str, agenda: &str, id: &str, owner: bool) -> Result<()> {
    tx.execute(
        "INSERT INTO agenda_detached_artifacts VALUES (?1,?2,?3,?4)
        ON CONFLICT(project,agenda,artifact_id) DO UPDATE SET owner_detached=MAX(owner_detached,excluded.owner_detached)",
        params![project, agenda, id, owner],
    )?;
    Ok(())
}

pub(super) fn remember_removed_ref(
    tx: &Transaction<'_>,
    project: &str,
    agenda: &str,
    ref_id: &str,
    owner: bool,
) -> Result<()> {
    let id: Option<String> = tx.query_row(
        "SELECT json_extract(r.target,'$.artifactId') FROM agenda_refs r WHERE r.project=?1 AND r.agenda=?2 AND r.id=?3
         AND EXISTS(SELECT 1 FROM agenda_artifact_refs m WHERE (m.project,m.agenda,m.ref)=(r.project,r.agenda,r.id))",
        params![project,agenda,ref_id], |row| row.get(0)).optional()?;
    if let Some(id) = id {
        suppress(tx, project, agenda, &id, owner)?;
    }
    Ok(())
}

struct Target<'a> {
    project: &'a str,
    agenda: &'a str,
    host: &'a str,
    id: &'a str,
}

struct Reference {
    id: String,
    which: Which,
    attached_by: Option<String>,
}

impl Target<'_> {
    fn detached_by_owner(&self, db: &Connection) -> Result<Option<bool>> {
        Ok(db.query_row("SELECT owner_detached FROM agenda_detached_artifacts WHERE project=?1 AND agenda=?2 AND artifact_id=?3",
            params![self.project,self.agenda,self.id], |r| r.get(0)).optional()?)
    }

    fn refs(&self, db: &Connection) -> Result<Vec<Reference>> {
        let mut query = db.prepare("SELECT r.id,r.target,m.attached_by
            FROM agenda_refs r
            LEFT JOIN agenda_artifact_refs m ON (r.project,r.agenda,r.id)=(m.project,m.agenda,m.ref)
            WHERE r.project=?1 AND r.agenda=?2 AND r.kind='artifact'
            AND json_extract(r.target,'$.hostId')=?3 AND json_extract(r.target,'$.artifactId')=?4")?;
        let rows = query.query_map(
            params![self.project, self.agenda, self.host, self.id],
            |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<String>>(2)?))
            },
        )?;
        rows.map(|row| {
            let (id, target, attached_by) = row?;
            let target: Value = serde_json::from_str(&target)?;
            let version = &target["version"];
            let which = version.as_str().and_then(Which::parse).or_else(|| version.as_u64().map(Which::Version))
                .ok_or_else(|| anyhow::anyhow!("invalid_request"))?;
            Ok(Reference { id, which, attached_by })
        }).collect()
    }

    fn add(
        &self,
        tx: &Transaction<'_>,
        actor: &str,
        artifact: &ArtifactSummary,
        which: Which,
    ) -> Result<(String, bool)> {
        if let Some(reference) = self
            .refs(tx)?
            .into_iter()
            .find(|reference| reference.which == which)
        {
            return Ok((reference.id, false));
        }
        let count: i64 = tx.query_row(
            "SELECT COUNT(*) FROM agenda_refs WHERE project=?1 AND agenda=?2",
            params![self.project, self.agenda],
            |r| r.get(0),
        )?;
        ensure!(count < 64, "agenda_ref_limit");
        let id = format!("ref-{}", uuid::Uuid::new_v4().simple());
        let version = match which { Which::Latest => json!("latest"), Which::Version(n) => json!(n) };
        let target = json!({"hostId":self.host,"artifactId":self.id,"version":version});
        tx.execute("INSERT INTO agenda_refs(project,agenda,id,position,label,kind,target)
            SELECT ?1,?2,?3,COALESCE(MAX(position)+1,0),?4,'artifact',?5 FROM agenda_refs WHERE project=?1 AND agenda=?2",
            params![self.project,self.agenda,id,attachment_label(artifact),target.to_string()])?;
        tx.execute("INSERT INTO agenda_artifact_refs VALUES (?1,?2,?3,?4,?5)",
            params![self.project,self.agenda,id,artifact.audience,actor])?;
        Ok((id, true))
    }
}

fn artifact_authority(snapshot: &AgentManagementSnapshot, pid: &ProjectId, session: Option<&str>) -> Result<Authority> {
    ensure!(project_entry(snapshot, pid).is_some_and(|(_, s)| s.lifecycle == ProjectLifecycle::Active), "project_archived");
    let Some(session) = session else { return Ok(Authority::Owner); };
    let project = pid.as_str();
    ensure!(!crate::agent_management::pending_forget::contains(session), "forbidden");
    let authority = tools::project_authority(session, Some(project));
    if tools::pa_session(session)? {
        return authority.map(|(_, authority)| authority);
    }
    if let Ok((_, authority)) = authority {
        return Ok(authority);
    }
    ensure!(crate::memory::project_for_session(snapshot, session).as_ref() == Some(pid), "forbidden");
    Ok(Authority::ArtifactPublisher)
}

fn owns_artifact(store: &ArtifactStore, project: &str, id: &str, session: Option<&str>) -> Result<bool> {
    Ok(store.version(id, Which::Version(1))?.is_some_and(|(artifact, version)|
        artifact.scope == Scope::project(project) && version.producer.session_id.as_deref() == session))
}

pub(crate) fn apply_action(
    project: &str,
    session: Option<&str>,
    id: &str,
    action: ArtifactAction,
) -> Result<Value> {
    apply_action_checked(project, session, id, action, |_| Ok(()))
}

fn apply_action_checked(
    project: &str,
    session: Option<&str>,
    id: &str,
    action: ArtifactAction,
    revalidate: impl FnOnce(&AgentManagementSnapshot) -> Result<()>,
) -> Result<Value> {
    if let Some(session) = session {
        if tools::pa_session(session)? {
            return write_assistant_artifact_action(project, session, id, action, revalidate);
        }
    }
    let roster = AgentManagementStore::open_default()?;
    let _guard = roster.lock_mutations()?;
    let snapshot = roster.snapshot_shared()?;
    revalidate(&snapshot)?;
    let pid = ProjectId::new(project.to_owned())?;
    let authority = artifact_authority(&snapshot, &pid, session)?;
    // A binding discovered after preparation must enter the PA writer path
    // on a fresh attempt, with its database handles opened before authority.
    ensure!(!matches!(authority, Authority::Assistant { .. }), "agenda_authority_changed");
    let actor = Actor { id: session.unwrap_or("owner"), authority };
    crate::personal_assistants::resource_access::with_agenda_write(actor.id, project, authority, || {
        write_action(project, &actor, session, id, action)
    })
}

fn write_action(
    project: &str,
    actor: &Actor<'_>,
    session: Option<&str>,
    id: &str,
    action: ArtifactAction,
) -> Result<Value> {
    actions::line(id, 160)?;
    actions::valid_id(&action.agenda_id)?;
    let (artifact_id, which) = artifacts::parse_ref(&action.artifact_id)
        .ok_or_else(|| anyhow::anyhow!("invalid_request"))?;
    let store = Store::for_host()?;
    let authority = actor.authority;
    let unrestricted = authority != Authority::ArtifactPublisher;
    let artifacts = (action.op == Op::Attach || !unrestricted)
        .then(ArtifactStore::open_default)
        .transpose()?;
    let owns_artifact = match &artifacts {
        Some(store) if !unrestricted => owns_artifact(store, project, &artifact_id, session)?,
        _ => false,
    };
    let attach_summary = artifacts
        .as_ref()
        .filter(|_| action.op == Op::Attach)
        .map(|store| store.version(&artifact_id, which).and_then(|found| local_artifact(project, found)));
    let mut db = store.writer()?;
    write_artifact_action_on(
        &mut db, project, actor, session, id, action, &artifact_id, which, owns_artifact, attach_summary,
    )
}

fn write_assistant_artifact_action(
    project: &str,
    session: &str,
    id: &str,
    action: ArtifactAction,
    revalidate: impl FnOnce(&AgentManagementSnapshot) -> Result<()>,
) -> Result<Value> {
    actions::line(id, 160)?;
    actions::valid_id(&action.agenda_id)?;
    let (artifact_id, which) = artifacts::parse_ref(&action.artifact_id)
        .ok_or_else(|| anyhow::anyhow!("invalid_request"))?;
    let (_, authority) = tools::project_authority(session, Some(project))?;
    let actor = Actor { id: session, authority };
    let mut db = Store::for_host()?.prepare_writer()?;
    // Preserve replay of an existing receipt if the artifact disappeared
    // after the original commit. A new attach must still resolve its version.
    let (artifact_reader, preparation_error) = if action.op == Op::Attach {
        match ArtifactStore::open_default()?.prepare_version_reader() {
            Ok(reader) => (Some(reader), None),
            Err(error) => (None, Some(error)),
        }
    } else {
        (None, None)
    };
    tools::write_for_assistant(session, project, authority, revalidate, || {
        let attach_summary = match (artifact_reader.as_ref(), preparation_error) {
            (Some(reader), _) => Some(
                ArtifactStore::version_in(reader, &artifact_id, which)
                    .and_then(|found| local_artifact(project, found)),
            ),
            (_, Some(error)) => Some(Err(error)),
            _ => None,
        };
        write_artifact_action_on(
            &mut db, project, &actor, Some(session), id, action, &artifact_id, which, false, attach_summary,
        )
    })
}

fn write_artifact_action_on(
    db: &mut Connection,
    project: &str,
    actor: &Actor<'_>,
    session: Option<&str>,
    id: &str,
    action: ArtifactAction,
    artifact_id: &str,
    which: Which,
    owns_artifact: bool,
    attach_summary: Option<Result<ArtifactSummary>>,
) -> Result<Value> {
    let host = crate::platform::host::current_host_name();
    let authority = actor.authority;
    let unrestricted = authority != Authority::ArtifactPublisher;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    ensure!(
        read_settings(&tx, project)?.enabled(DEFAULT_ENABLED),
        "agenda_disabled"
    );
    let digest = crate::approvals::request_digest(&serde_json::to_value(&action)?);
    if let Some(result) = replay(&tx, project, actor, id, &digest)? {
        return Ok(result);
    }
    let mut revision = actions::revision(&tx, project, &action.agenda_id)?;
    ensure!(
        action
            .expected_revision
            .is_none_or(|expected| expected == revision),
        "revision_conflict"
    );
    let target = Target {
        project,
        agenda: &action.agenda_id,
        host: &host,
        id: artifact_id,
    };
    let mut value =
        json!({"op":action.op,"agendaId":action.agenda_id,"artifactId":artifact_id,"actionId":id});
    let changed = match action.op {
        Op::Attach => {
            actions::ensure_editable(&tx, project, target.agenda)?;
            ensure!(unrestricted || owns_artifact, "agenda_artifact_unavailable");
            if target.detached_by_owner(&tx)? == Some(true) {
                ensure!(matches!(authority.role(), Role::Owner | Role::Director | Role::Deputy), "forbidden");
            }
            let artifact = attach_summary.expect("attach needs an artifact store")?;
            let (reference, inserted) = target.add(&tx, actor.id, &artifact, which)?;
            if which == Which::Latest {
                tx.execute("DELETE FROM agenda_detached_artifacts WHERE project=?1 AND agenda=?2 AND artifact_id=?3",
                    params![project,target.agenda,artifact_id])?;
            }
            value["refId"] = json!(reference);
            inserted
        }
        Op::Detach => {
            let all_versions = !action.artifact_id.trim().contains('@');
            let owns = unrestricted || owns_artifact;
            let mut removed = Vec::new();
            for reference in target.refs(&tx)? {
                if (all_versions || reference.which == which)
                    && (owns || reference.attached_by.as_deref() == session)
                {
                    suppress(&tx, project, target.agenda, artifact_id, session.is_none())?;
                    tx.execute(
                        "DELETE FROM agenda_refs WHERE project=?1 AND agenda=?2 AND id=?3",
                        params![project, target.agenda, reference.id],
                    )?;
                    removed.push(reference.id);
                }
            }
            ensure!(!removed.is_empty(), "agenda_artifact_unavailable");
            value["removedRefIds"] = json!(removed);
            true
        }
    };
    if changed {
        revision = revision_bump(&tx, project, target.agenda)?;
    }
    value["revision"] = json!(revision);
    append(
        &tx,
        project,
        Some(target.agenda),
        actor.id,
        if action.op == Op::Attach {
            "artifactAttached"
        } else {
            "artifactDetached"
        },
        &value,
    )?;
    save_receipt(&tx, project, actor, id, &digest, &value)?;
    tx.commit()?;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifacts::store::tests::{agent, blob, temp_store};

    #[test]
    fn inherited_artifact_follow_latest_and_owner_detach_survive_republish() {
        let (artifacts, root) = temp_store("agenda-reference");
        let agendas = Store::at(root.join("agendas"));
        let owner = Actor {
            id: "owner",
            authority: Authority::Owner,
        };
        agendas.set_choice("p", "on", 0, Choice::On).unwrap();
        let created = agendas
            .action(
                "p",
                &owner,
                "create",
                &serde_json::from_value(json!({"op":"create","title":"Review","goal":"Release"}))
                    .unwrap(),
            )
            .unwrap();
        let agenda = created["agendaId"].as_str().unwrap();
        let host = crate::platform::host::current_host_name();
        let db = agendas.writer().unwrap();
        db.execute("INSERT INTO agenda_work(project,host,ask_id,parent_kind,parent_id,title,state,source_revision,activity_at,target)
            VALUES('p',?1,'child','verified','parent','Child','running',1,'2026-12-14','cutex.publisher')", [&host]).unwrap();
        agendas
            .action(
                "p",
                &owner,
                "attach-parent",
                &serde_json::from_value(json!({"op":"attach","agendaId":agenda,
            "askRef":{"hostId":host,"askId":"parent"},"expectedBindingRevision":0}))
                .unwrap(),
            )
            .unwrap();
        assert_eq!(
            inherited_agenda(&db, "p", &host, "child", "cutex.publisher")
                .unwrap()
                .as_deref(),
            Some(agenda)
        );
        assert_eq!(
            inherited_agenda(&db, "p", &host, "child", "cutex.other").unwrap(),
            None
        );
        assert_eq!(
            inherited_agenda(&db, "other", &host, "child", "cutex.publisher").unwrap(),
            None
        );
        drop(db);

        let scope = Scope::project("p");
        let publish = |text| {
            let mut row = blob(&scope, "release.md", text, agent("cutex.publisher"));
            row.audience = Some("owner".into());
            artifacts
                .publish(row, u64::MAX, chrono::Utc::now())
                .unwrap()
                .artifact
        };
        let active = ("child".into(), "cutex.publisher".into());
        let first = publish("first");
        let (receipt, added) = agendas
            .attach_published("p", agenda, Some(&active), &first, "cutex.publisher", true)
            .unwrap();
        assert!(added);
        assert_eq!(receipt["state"], "attached");
        let second = publish("second");
        assert_eq!(second.artifact_id, first.artifact_id);
        assert_eq!(second.latest_version, 2);
        let (same, added) = agendas
            .attach_published("p", agenda, Some(&active), &second, "cutex.publisher", false)
            .unwrap();
        assert!(!added);
        assert_eq!(receipt["refId"], same["refId"]);
        let refs = agendas
            .refs("p", agenda, true, None, Some("owner"))
            .unwrap();
        assert_eq!(refs["refs"].as_array().unwrap().len(), 1);
        assert_eq!(refs["refs"][0]["audience"], "owner");
        assert_eq!(refs["refs"][0]["target"]["version"], "latest");
        assert!(same.get("detachHint").is_none());
        assert!(receipt.get("detachHint").is_some());
        let db = agendas.writer().unwrap();
        // r335 verifies this exact schema version and its four checksums.
        assert_eq!(Store::version(&db).unwrap(), 4);
        Store::verify(&db, 4).unwrap();
        let on_disk: String = db.query_row("SELECT target FROM agenda_refs WHERE project='p' AND agenda=?1 AND id=?2",
            params![agenda, receipt["refId"].as_str().unwrap()], |r| r.get(0)).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&on_disk).unwrap()["version"], "latest");
        // An r335 removal has no code to write a tombstone. SQLite retains that
        // action across a downgrade even through the original DELETE statement.
        db.execute("DELETE FROM agenda_refs WHERE project=?1 AND agenda=?2 AND id=?3",
            params!["p", agenda, receipt["refId"].as_str().unwrap()]).unwrap();
        assert_eq!(db.query_row("SELECT owner_detached FROM agenda_detached_artifacts WHERE project='p' AND agenda=?1 AND artifact_id=?2",
            params![agenda, first.artifact_id], |r| r.get::<_,bool>(0)).unwrap(), true);
        db.execute("DELETE FROM agenda_detached_artifacts WHERE project='p' AND agenda=?1", [agenda]).unwrap();
        drop(db);
        let (_, _) = agendas.attach_published("p", agenda, Some(&active), &second, "cutex.publisher", false).unwrap();
        assert_eq!(
            agendas.refs("p", agenda, true, None, Some("team")).unwrap()["refs"],
            json!([])
        );

        let found = agendas.refs("p", agenda, true, None, None).unwrap();
        agendas
            .action(
                "p",
                &owner,
                "remove",
                &serde_json::from_value(json!({"op":"refs","agendaId":agenda,
            "expectedRevision":found["revision"],"change":{"type":"remove","refId":found["refs"][0]["refId"]}}))
                .unwrap(),
            )
            .unwrap();
        let third = publish("third");
        let (detached, added) = agendas
            .attach_published("p", agenda, Some(&active), &third, "cutex.publisher", true)
            .unwrap();
        assert!(!added);
        assert_eq!(detached["state"], "detached");
        assert_eq!(
            agendas.refs("p", agenda, true, None, None).unwrap()["refs"],
            json!([])
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}

pub(super) fn call_agent(
    session: &str,
    project: Option<&str>,
    id: &str,
    action: ArtifactAction,
    revalidate: impl FnOnce(&AgentManagementSnapshot) -> Result<()>,
) -> Result<Value> {
    let project = match project {
        Some(project) => project.to_owned(),
        None if tools::pa_session(session)? => tools::project_authority(session, None)?.0,
        None => member_project(session)?.ok_or_else(|| anyhow::anyhow!("project_required"))?,
    };
    let result = apply_action_checked(&project, Some(session), id, action, revalidate)?;
    crate::management::v2::project_agendas::invalidate(&project, &result)?;
    Ok(result)
}

pub(crate) enum PublishAttachment {
    Omitted,
    NoneRequested,
    Selected {
        project: String,
        agenda: String,
        inherited: Option<(String, String)>,
    },
}

fn inherited_agenda(
    db: &Connection,
    project: &str,
    host: &str,
    ask: &str,
    session: &str,
) -> Result<Option<String>> {
    Ok(db
        .query_row(
            "SELECT m.agenda FROM agenda_members m WHERE m.project=?1 AND m.host=?2 AND m.ask_id=?3
             AND EXISTS(SELECT 1 FROM agenda_work w WHERE (w.project,w.host,w.ask_id)=(m.project,m.host,m.ask_id)
                        AND w.target=?4 AND w.hydrated>=0)",
            params![project, host, ask, session],
            |r| r.get(0),
        )
        .optional()?)
}

impl PublishAttachment {
    pub(crate) fn prepare_agent(
        scope: &Scope,
        selector: Option<&str>,
        active: Option<(&str, &str)>,
        session: &str,
    ) -> Result<Self> {
        if scope.kind == "project"
            && (selector.is_some_and(|value| value != "none") || (selector.is_none() && active.is_some()))
            && tools::pa_session(session)?
        {
            let allowed = tools::project_authority(session, Some(&scope.id));
            if selector.is_none() && allowed.is_err() {
                return Ok(Self::Omitted);
            }
            allowed?;
        }
        Self::prepare(scope, selector, active)
    }

    pub(crate) fn prepare(
        scope: &Scope,
        selector: Option<&str>,
        active: Option<(&str, &str)>,
    ) -> Result<Self> {
        if selector == Some("none") {
            return Ok(Self::NoneRequested);
        }
        if selector.is_none() && active.is_none() {
            return Ok(Self::Omitted);
        }
        if scope.kind != "project" {
            ensure!(selector.is_none(), "project_required");
            return Ok(Self::Omitted);
        }
        let project = &scope.id;
        let store = Store::for_host()?;
        if selector.is_none() && !store.settings(project)?.enabled(DEFAULT_ENABLED) {
            return Ok(Self::Omitted);
        }
        let db = store.enabled_reader(project)?;
        if let Some(selector) = selector {
            let agenda = selection::resolve(&db, project, selector)?
                .ok_or_else(|| anyhow::anyhow!("not_found"))?;
            return Ok(Self::Selected {
                project: project.clone(),
                agenda,
                inherited: None,
            });
        }
        let Some((ask, session)) = active else {
            return Ok(Self::Omitted);
        };
        let host = crate::platform::host::current_host_name();
        let Some(agenda) = inherited_agenda(&db, project, &host, ask, session)? else {
            return Ok(Self::Omitted);
        };
        Ok(Self::Selected {
            project: project.clone(),
            agenda,
            inherited: Some((ask.into(), session.into())),
        })
    }

    pub(crate) fn finish(
        self,
        host: &dyn ArtifactHost,
        artifact: &ArtifactSummary,
        session: Option<&str>,
    ) -> Option<Value> {
        let (project, agenda, inherited) = match self {
            Self::Omitted => return None,
            Self::NoneRequested => return Some(json!({"state":"skipped","code":"none_requested"})),
            Self::Selected {
                project,
                agenda,
                inherited,
            } => (project, agenda, inherited),
        };
        let actor = session.unwrap_or("owner");
        let detach_hint = session.is_none_or(crate::agent_bus::tool_policy::agenda_detach_hint_allowed);
        let result = (|| -> Result<(Value, bool)> {
            let roster = AgentManagementStore::open_default()?;
            let _guard = roster.lock_mutations()?;
            let snapshot = roster.snapshot_shared()?;
            let pid = ProjectId::new(project.clone())?;
            let authority = artifact_authority(&snapshot, &pid, session)?;
            if authority == Authority::ArtifactPublisher {
                ensure!(
                    owns_artifact(&host.store()?, &project, &artifact.artifact_id, session)?,
                    "agenda_artifact_unavailable"
                );
            }
            crate::personal_assistants::resource_access::with_agenda_write(actor, &project, authority, || {
                Store::for_host()?.attach_published(
                    &project, &agenda, inherited.as_ref(), artifact, actor, detach_hint,
                )
            })
        })();
        Some(match result {
            Ok((value, changed)) => {
                if changed {
                    host.emit(
                        CHANGED,
                        json!({"projectId":project,"agendaId":agenda,"revision":value["revision"]}),
                    );
                }
                value
            }
            Err(error) => {
                json!({"state":"skipped","agendaId":agenda,"code":selection::error(error).code})
            }
        })
    }
}

impl Store {
    fn attach_published(
        &self,
        project: &str,
        agenda: &str,
        inherited: Option<&(String, String)>,
        artifact: &ArtifactSummary,
        actor: &str,
        detach_hint: bool,
    ) -> Result<(Value, bool)> {
        let host = crate::platform::host::current_host_name();
        let mut db = self.writer()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure!(
            artifact.scope == Scope::project(project),
            "agenda_artifact_unavailable"
        );
        ensure!(
            read_settings(&tx, project)?.enabled(DEFAULT_ENABLED),
            "agenda_disabled"
        );
        actions::ensure_editable(&tx, project, agenda)?;
        if let Some((ask, session)) = inherited {
            ensure!(
                inherited_agenda(&tx, project, &host, ask, session)?.as_deref() == Some(agenda),
                "revision_conflict"
            );
        }
        let title: String = tx.query_row(
            "SELECT title FROM agendas WHERE project=?1 AND id=?2",
            params![project, agenda],
            |r| r.get(0),
        )?;
        let target = Target {
            project,
            agenda,
            host: &host,
            id: &artifact.artifact_id,
        };
        if target.detached_by_owner(&tx)?.is_some() {
            return Ok((json!({"state":"detached","agendaId":agenda,"title":title}), false));
        }
        let (ref_id, added) = target.add(&tx, actor, artifact, Which::Latest)?;
        let revision = if added {
            revision_bump(&tx, project, agenda)?
        } else {
            actions::revision(&tx, project, agenda)?
        };
        let mut value = json!({"state":"attached","agendaId":agenda,"title":title,"refId":ref_id,"revision":revision});
        if detach_hint {
            value["detachHint"] = json!(format!("To detach, call agenda with op=detach, agendaId={agenda}, and artifactId={}", artifact.artifact_id));
        }
        if added {
            append(
                &tx,
                project,
                Some(agenda),
                actor,
                "artifactAttached",
                &value,
            )?;
        }
        tx.commit()?;
        Ok((value, added))
    }
}
