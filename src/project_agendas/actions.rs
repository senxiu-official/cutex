use super::*;
use serde::Deserializer;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Owner,
    Director,
    Deputy,
    Coordinator,
    Observer,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "role",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Authority {
    Owner,
    ArtifactPublisher,
    Director {
        seat_epoch: u64,
    },
    Deputy {
        seat_epoch: u64,
        grant_revision: u64,
    },
    Assistant {
        coordinate: bool,
        #[serde(default, skip_serializing_if = "super::is_false")]
        edit: bool,
        assistant_revision: u64,
        scope_revision: u64,
        rules_revision: u64,
    },
}

impl Authority {
    pub fn role(self) -> Role {
        match self {
            Self::Owner => Role::Owner,
            Self::ArtifactPublisher => Role::Observer,
            Self::Director { .. } => Role::Director,
            Self::Deputy { .. } => Role::Deputy,
            Self::Assistant {
                coordinate: true, ..
            } => Role::Coordinator,
            Self::Assistant {
                coordinate: false, ..
            } => Role::Observer,
        }
    }
}

pub struct Actor<'a> {
    pub id: &'a str,
    pub authority: Authority,
}

impl Actor<'_> {
    pub fn manages(&self) -> bool {
        matches!(
            self.authority.role(),
            Role::Owner | Role::Director | Role::Deputy
        )
    }
    pub fn may_bind(&self) -> bool {
        self.may_edit_agendas()
    }

    pub(super) fn may_edit_agendas(&self) -> bool {
        self.manages() || matches!(self.authority, Authority::Assistant { coordinate: true, edit: true, .. })
    }

    fn may_control_owner_state(&self) -> bool {
        self.authority.role() == Role::Owner
            || matches!(self.authority, Authority::Assistant { coordinate: true, edit: true, .. })
    }
    fn role_name(&self) -> &'static str {
        match self.authority.role() {
            Role::Owner => "owner",
            Role::Director => "director",
            Role::Deputy => "deputy",
            Role::Coordinator => "pa",
            Role::Observer => "observer",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AskRef {
    pub host_id: String,
    pub ask_id: String,
}

#[derive(Debug)]
pub struct BindingConflict {
    pub agenda_id: Option<String>,
    pub revision: i64,
}

impl std::fmt::Display for BindingConflict {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.write_str("revision_conflict")
    }
}
impl std::error::Error for BindingConflict {}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum ChangeRef {
    Add {
        label: String,
        kind: String,
        target: Value,
    },
    Edit {
        ref_id: String,
        label: String,
    },
    Remove {
        ref_id: String,
    },
    Reorder {
        ref_ids: Vec<String>,
    },
}

fn nullable<'de, D: Deserializer<'de>>(
    de: D,
) -> std::result::Result<Option<Option<String>>, D::Error> {
    Option::<String>::deserialize(de).map(Some)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(
    tag = "op",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum Action {
    Create {
        title: String,
        goal: String,
        status_line: Option<String>,
        notes: Option<String>,
    },
    Update {
        agenda_id: String,
        expected_revision: i64,
        title: Option<String>,
        goal: Option<String>,
        #[serde(
            default,
            deserialize_with = "nullable",
            skip_serializing_if = "Option::is_none"
        )]
        status_line: Option<Option<String>>,
        #[serde(
            default,
            deserialize_with = "nullable",
            skip_serializing_if = "Option::is_none"
        )]
        notes: Option<Option<String>>,
    },
    SetState {
        agenda_id: String,
        expected_revision: i64,
        state: String,
    },
    Refs {
        agenda_id: String,
        expected_revision: i64,
        change: ChangeRef,
    },
    Attach {
        agenda_id: String,
        ask_ref: AskRef,
        expected_binding_revision: i64,
    },
    Detach {
        agenda_id: String,
        ask_ref: AskRef,
        expected_binding_revision: i64,
    },
    Undo {
        undo_action_id: String,
        expected_binding_revision: i64,
    },
    SetPinOrder {
        agenda_ids: Vec<String>,
        expected_order_revision: i64,
    },
}

pub(super) fn valid_id(value: &str) -> Result<()> {
    ensure!(value.chars().count() <= 256, "agenda_ref_target_too_long");
    ensure!(
        !value.is_empty() && !value.chars().any(char::is_control),
        "invalid_request"
    );
    Ok(())
}

impl AskRef {
    pub(super) fn validate(&self) -> Result<()> {
        valid_id(&self.host_id)?;
        valid_id(&self.ask_id)
    }
}

impl Action {
    fn validate_ids(&self) -> Result<()> {
        match self {
            Self::Create { .. } => Ok(()),
            Self::Refs {
                agenda_id, change, ..
            } => {
                valid_id(agenda_id)?;
                match change {
                    ChangeRef::Add { .. } => Ok(()),
                    ChangeRef::Edit { ref_id, .. } | ChangeRef::Remove { ref_id } => {
                        valid_id(ref_id)
                    }
                    ChangeRef::Reorder { ref_ids } => {
                        ensure!(ref_ids.len() <= 64, "agenda_ref_limit");
                        ref_ids.iter().try_for_each(|id| valid_id(id))
                    }
                }
            }
            Self::Update { agenda_id, .. } | Self::SetState { agenda_id, .. } => {
                valid_id(agenda_id)
            }
            Self::Attach {
                agenda_id, ask_ref, ..
            }
            | Self::Detach {
                agenda_id, ask_ref, ..
            } => {
                valid_id(agenda_id)?;
                ask_ref.validate()
            }
            Self::Undo { undo_action_id, .. } => valid_id(undo_action_id),
            Self::SetPinOrder { agenda_ids, .. } => {
                agenda_ids.iter().try_for_each(|id| valid_id(id))
            }
        }
    }
}

pub(super) fn line(text: &str, bound: usize) -> Result<&str> {
    let text = text.trim();
    ensure!(
        !text.is_empty() && text.chars().count() <= bound && !text.chars().any(char::is_control),
        "invalid_request"
    );
    Ok(text)
}

pub(super) fn revision(db: &Connection, project: &str, agenda: &str) -> Result<i64> {
    db.query_row(
        "SELECT revision FROM agendas WHERE project=?1 AND id=?2",
        params![project, agenda],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(|| anyhow::anyhow!("agenda_not_found"))
}

pub(super) fn guard(db: &Connection, project: &str, agenda: &str, expected: i64) -> Result<()> {
    ensure!(
        revision(db, project, agenda)? == expected,
        "revision_conflict"
    );
    Ok(())
}

pub(super) fn ensure_editable(db: &Connection, project: &str, agenda: &str) -> Result<()> {
    let closed: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM agendas WHERE project=?1 AND id=?2 AND state='closed' AND closed_role='owner')",
        params![project,agenda],|r|r.get(0))?;
    ensure!(!closed, "owner_reopen_required");
    Ok(())
}

fn fresh(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4().simple())
}

fn validate_target(kind: &str, target: &Value) -> Result<()> {
    let keys: &[&str] = match kind {
        "file" => &["hostId", "absolutePath"],
        "artifact" => &["hostId", "artifactId", "version"],
        "service" => &["hostId", "slug"],
        "delegation" => &["hostId", "askId"],
        "url" => &["url"],
        _ => anyhow::bail!("invalid_request"),
    };
    let obj = target
        .as_object()
        .ok_or_else(|| anyhow::anyhow!("invalid_request"))?;
    ensure!(obj.len() == keys.len(), "invalid_request");
    for key in keys {
        if *key == "version" {
            ensure!(
                target["version"].as_i64().is_some_and(|v| v > 0),
                "invalid_request"
            );
        } else {
            let value = target[key].as_str().unwrap_or("");
            let limit = if matches!(*key, "url" | "absolutePath") {
                8192
            } else {
                256
            };
            ensure!(value.chars().count() <= limit, "agenda_ref_target_too_long");
            line(value, limit)?;
        }
    }
    if kind == "file" {
        let path = target["absolutePath"].as_str().unwrap_or("");
        let b = path.as_bytes();
        ensure!(
            path.starts_with('/')
                || path.starts_with("\\\\")
                || (b.len() > 2
                    && b[0].is_ascii_alphabetic()
                    && b[1] == b':'
                    && matches!(b[2], b'/' | b'\\')),
            "invalid_request"
        );
    }
    if kind == "url" {
        let url = url::Url::parse(target["url"].as_str().unwrap_or(""))
            .map_err(|_| anyhow::anyhow!("invalid_request"))?;
        ensure!(
            matches!(url.scheme(), "https" | "http") && url.host().is_some(),
            "invalid_request"
        );
    }
    Ok(())
}

fn edit_refs(tx: &Transaction<'_>, project: &str, agenda: &str, change: &ChangeRef, owner: bool) -> Result<()> {
    const MAX_REFS: i64 = 64;
    if let ChangeRef::Add { label, .. } | ChangeRef::Edit { label, .. } = change {
        ensure!(label.chars().count() <= 80, "agenda_ref_label_too_long");
    }
    match change {
        ChangeRef::Add {
            kind,
            label,
            target,
        } => {
            validate_target(kind, target)?;
            let count: i64 = tx.query_row(
                "SELECT count(*) FROM agenda_refs WHERE project=?1 AND agenda=?2",
                params![project, agenda],
                |row| row.get(0),
            )?;
            ensure!(count < MAX_REFS, "agenda_ref_limit");
            tx.execute("INSERT INTO agenda_refs(project,agenda,id,position,label,kind,target)
                SELECT ?1,?2,?3,COALESCE(MAX(position)+1,0),?4,?5,?6 FROM agenda_refs WHERE project=?1 AND agenda=?2",
                params![project,agenda,fresh("ref"),line(label,80)?,kind,serde_json::to_string(target)?])?;
        }
        ChangeRef::Edit { ref_id, label } => {
            ensure!(
                tx.execute(
                    "UPDATE agenda_refs SET label=?4 WHERE project=?1 AND agenda=?2 AND id=?3",
                    params![project, agenda, ref_id, line(label, 80)?]
                )? == 1,
                "not_found"
            );
        }
        ChangeRef::Remove { ref_id } => {
            super::artifact_refs::remember_removed_ref(tx, project, agenda, ref_id, owner)?;
            ensure!(
                tx.execute(
                    "DELETE FROM agenda_refs WHERE project=?1 AND agenda=?2 AND id=?3",
                    params![project, agenda, ref_id]
                )? == 1,
                "not_found"
            );
        }
        ChangeRef::Reorder { ref_ids } => {
            let unique: std::collections::HashSet<_> = ref_ids.iter().collect();
            let count: i64 = tx.query_row(
                "SELECT COUNT(*) FROM agenda_refs WHERE project=?1 AND agenda=?2",
                params![project, agenda],
                |r| r.get(0),
            )?;
            ensure!(
                unique.len() == ref_ids.len() && count == ref_ids.len() as i64,
                "invalid_request"
            );
            for (index, id) in ref_ids.iter().enumerate() {
                ensure!(tx.execute("UPDATE agenda_refs SET position=?4 WHERE project=?1 AND agenda=?2 AND id=?3",params![project,agenda,id,index as i64])?==1,"invalid_request");
            }
        }
    }
    Ok(())
}

impl Store {
    /// Caller validates the current seat, project lifecycle and object scope
    /// before entry. Direct ref reads never grant access to the target.
    pub fn action(&self, project: &str, actor: &Actor<'_>, id: &str, op: &Action) -> Result<Value> {
        self.action_with_writer(project, actor, id, op, None)
    }

    pub(super) fn action_with_writer(
        &self,
        project: &str,
        actor: &Actor<'_>,
        id: &str,
        op: &Action,
        writer: Option<&mut Connection>,
    ) -> Result<Value> {
        line(id, 160)?;
        op.validate_ids()?;
        match op {
            Action::Attach { .. } | Action::Detach { .. } | Action::Undo { .. } => {
                ensure!(actor.may_bind(), "forbidden")
            }
            Action::SetPinOrder { .. } => {
                ensure!(actor.may_control_owner_state(), "forbidden")
            }
            _ => ensure!(actor.may_edit_agendas(), "forbidden"),
        }
        let mut opened;
        let db = match writer {
            Some(db) => db,
            None => {
                opened = self.writer()?;
                &mut opened
            }
        };
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure!(
            read_settings(&tx, project)?.enabled(DEFAULT_ENABLED),
            "agenda_disabled"
        );
        let digest = crate::approvals::request_digest(&serde_json::to_value(op)?);
        if let Some(result) = replay(&tx, project, actor, id, &digest)? {
            return Ok(result);
        }
        match op {
            Action::Update { agenda_id, .. }
            | Action::Refs { agenda_id, .. }
            | Action::Attach { agenda_id, .. }
            | Action::Detach { agenda_id, .. } => ensure_editable(&tx, project, agenda_id)?,
            _ => {}
        }
        let now = crate::asks::now_rfc3339(chrono::Utc::now());
        let notes = match op {
            Action::Create { notes, .. } => notes.as_deref(),
            Action::Update { notes, .. } => notes.as_ref().and_then(|value| value.as_deref()),
            _ => None,
        };
        ensure!(
            notes.is_none_or(|text| text.len() <= 16 * 1024),
            "agenda_notes_too_large"
        );
        let (agenda, kind, mut extra) = match op {
            Action::Create {
                title,
                goal,
                status_line,
                notes,
            } => {
                let agenda = fresh("ag");
                let status = status_line.as_deref().map(|s| line(s, 240)).transpose()?;
                tx.execute("INSERT INTO agendas(project,id,title,goal,state,status_line,status_as_of,status_by,notes,created_at,updated_at,revision)
                    VALUES(?1,?2,?3,?4,'open',?5,?6,?7,?8,?9,?9,1)",
                    params![project,agenda,line(title,80)?,line(goal,240)?,status,status.map(|_|&now),status.map(|_|actor.id),notes,now])?;
                (Some(agenda), "create", json!({}))
            }
            Action::Update {
                agenda_id,
                expected_revision,
                title,
                goal,
                status_line,
                notes,
            } => {
                guard(&tx, project, agenda_id, *expected_revision)?;
                ensure!(
                    title.is_some() || goal.is_some() || status_line.is_some() || notes.is_some(),
                    "invalid_request"
                );
                let title = title.as_deref().map(|s| line(s, 80)).transpose()?;
                let goal = goal.as_deref().map(|s| line(s, 240)).transpose()?;
                let status = status_line
                    .as_ref()
                    .and_then(|s| s.as_deref())
                    .map(|s| line(s, 240))
                    .transpose()?;
                tx.execute("UPDATE agendas SET title=COALESCE(?3,title),goal=COALESCE(?4,goal),
                     notes=CASE WHEN ?5 THEN ?6 ELSE notes END,
                     status_by=CASE WHEN ?7 AND status_line IS NOT ?8 THEN ?9 ELSE status_by END,
                     status_as_of=CASE WHEN ?7 AND status_line IS NOT ?8 THEN ?10 ELSE status_as_of END,
                     status_line=CASE WHEN ?7 THEN ?8 ELSE status_line END WHERE project=?1 AND id=?2",
                    params![project,agenda_id,title,goal,notes.is_some(),notes.as_ref().and_then(|s|s.as_deref()),
                            status_line.is_some(),status,status.map(|_|actor.id),status.map(|_|&now)])?;
                (Some(agenda_id.clone()), "update", json!({}))
            }
            Action::SetState {
                agenda_id,
                expected_revision,
                state,
            } => {
                guard(&tx, project, agenda_id, *expected_revision)?;
                ensure!(
                    matches!(state.as_str(), "open" | "paused" | "closed"),
                    "invalid_request"
                );
                let (old, closer): (String, Option<String>) = tx.query_row(
                    "SELECT state,closed_role FROM agendas WHERE project=?1 AND id=?2",
                    params![project, agenda_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                if old != *state {
                    ensure!(
                        old != "closed"
                            || closer.as_deref() != Some("owner")
                            || (actor.may_control_owner_state() && state == "open"),
                        "owner_reopen_required"
                    );
                    let closed = state == "closed";
                    tx.execute("UPDATE agendas SET state=?3,closed_at=?4,closed_by=?5,closed_role=?6 WHERE project=?1 AND id=?2",
                        params![project,agenda_id,state,closed.then_some(&now),closed.then_some(actor.id),closed.then_some(actor.role_name())])?;
                }
                (Some(agenda_id.clone()), "setState", json!({}))
            }
            Action::Refs {
                agenda_id,
                expected_revision,
                change,
            } => {
                guard(&tx, project, agenda_id, *expected_revision)?;
                edit_refs(&tx, project, agenda_id, change, actor.authority.role() == Role::Owner)?;
                (Some(agenda_id.clone()), "refs", json!({}))
            }
            Action::Attach {
                agenda_id,
                ask_ref,
                expected_binding_revision,
            }
            | Action::Detach {
                agenda_id,
                ask_ref,
                expected_binding_revision,
            } => {
                revision(&tx, project, agenda_id)?;
                let attach = matches!(op, Action::Attach { .. });
                let prev = binding(&tx, project, ask_ref)?;
                if prev.1 != *expected_binding_revision
                    || (!attach && prev.0.as_ref() != Some(agenda_id))
                {
                    return Err(BindingConflict {
                        agenda_id: prev.0,
                        revision: prev.1,
                    }
                    .into());
                }
                let dest = attach.then_some(agenda_id.as_str());
                let rev = write_binding(&tx, project, ask_ref, dest, prev.1, id, true)?;
                (
                    Some(agenda_id.clone()),
                    if attach { "attach" } else { "detach" },
                    json!({"bindingRevision":rev,"askRef":ask_ref,"previousAgendaId":prev.0,"previousExplicit":prev.3}),
                )
            }
            Action::Undo {
                undo_action_id,
                expected_binding_revision,
            } => {
                let past:Option<String>=tx.query_row("SELECT response FROM agenda_actions WHERE project=?1 AND actor=?2 AND id=?3 AND authority=?4",params![project,actor.id,undo_action_id,serde_json::to_string(&actor.authority)?],|r|r.get(0)).optional()?;
                let old: Value =
                    serde_json::from_str(&past.ok_or_else(|| anyhow::anyhow!("not_found"))?)?;
                ensure!(
                    matches!(old["op"].as_str(), Some("attach" | "detach")),
                    "invalid_request"
                );
                let ask: AskRef = serde_json::from_value(old["askRef"].clone())?;
                let (active, revision, last, _) = binding(&tx, project, &ask)?;
                if revision != *expected_binding_revision
                    || old["bindingRevision"].as_i64() != Some(revision)
                    || last.as_deref() != Some(undo_action_id)
                {
                    return Err(BindingConflict {
                        agenda_id: active,
                        revision,
                    }
                    .into());
                }
                let dest = old["previousAgendaId"].as_str();
                let explicit = old["previousExplicit"]
                    .as_bool()
                    .unwrap_or(dest.is_some() || revision > 1);
                let rev = write_binding(&tx, project, &ask, dest, revision, id, explicit)?;
                (
                    dest.or(old["agendaId"].as_str()).map(str::to_owned),
                    "undo",
                    json!({"bindingRevision":rev,"askRef":ask}),
                )
            }
            Action::SetPinOrder {
                agenda_ids,
                expected_order_revision,
            } => {
                let rev = order_revision(&tx, project)?;
                ensure!(rev == *expected_order_revision, "revision_conflict");
                let unique: std::collections::HashSet<_> = agenda_ids.iter().collect();
                ensure!(unique.len() == agenda_ids.len(), "invalid_request");
                tx.execute(
                    "UPDATE agendas SET pin_order=NULL WHERE project=?1 AND pin_order IS NOT NULL",
                    [project],
                )?;
                for (index, agenda) in agenda_ids.iter().enumerate() {
                    ensure!(
                        tx.execute(
                            "UPDATE agendas SET pin_order=?3 WHERE project=?1 AND id=?2",
                            params![project, agenda, index as i64]
                        )? == 1,
                        "not_found"
                    );
                }
                tx.execute("INSERT INTO agenda_project_order VALUES(?1,?2) ON CONFLICT(project) DO UPDATE SET revision=excluded.revision",params![project,rev+1])?;
                (None, "setPinOrder", json!({"orderRevision":rev+1}))
            }
        };
        if matches!(
            op,
            Action::Update { .. } | Action::SetState { .. } | Action::Refs { .. }
        ) {
            tx.execute(
                "UPDATE agendas SET updated_at=?3,revision=revision+1 WHERE project=?1 AND id=?2",
                params![project, agenda, now],
            )?;
        }
        let revision = agenda
            .as_deref()
            .map(|a| revision(&tx, project, a))
            .transpose()?;
        extra["op"] = json!(kind);
        extra["actionId"] = json!(id);
        extra["agendaId"] = json!(agenda);
        extra["revision"] = json!(revision);
        append(
            &tx,
            project,
            agenda.as_deref(),
            actor.id,
            kind,
            &json!({"input":op,"result":extra,"authority":actor.authority}),
        )?;
        save_receipt(&tx, project, actor, id, &digest, &extra)?;
        tx.commit()?;
        Ok(extra)
    }
}

pub(super) fn order_revision(db: &Connection, project: &str) -> Result<i64> {
    Ok(db
        .query_row(
            "SELECT revision FROM agenda_project_order WHERE project=?1",
            [project],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0))
}

pub(super) fn binding(
    db: &Connection,
    project: &str,
    ask: &AskRef,
) -> Result<(Option<String>, i64, Option<String>, bool)> {
    Ok(db.query_row(
        "SELECT m.agenda,coalesce(b.revision,0),b.last_action,coalesce(b.explicit,0)
        FROM (SELECT ?1 AS project,?2 AS host,?3 AS ask_id LIMIT 1) x
        LEFT JOIN agenda_members m USING(project,host,ask_id)
        LEFT JOIN agenda_bindings b ON b.project=x.project AND b.host=x.host AND b.ask_id=x.ask_id",
        params![project, ask.host_id, ask.ask_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?)
}

pub(super) fn write_binding(
    tx: &Transaction<'_>,
    project: &str,
    ask: &AskRef,
    agenda: Option<&str>,
    previous: i64,
    action: &str,
    explicit: bool,
) -> Result<i64> {
    if let Some(target) = agenda {
        ensure_editable(tx, project, target)?;
    }
    if let (Some(previous_agenda), _, _, _) = binding(tx, project, ask)? {
        ensure_editable(tx, project, &previous_agenda)?;
    }
    let next = previous + 1;
    tx.execute("INSERT INTO agenda_bindings(project,host,ask_id,agenda,revision,last_action,explicit) VALUES(?1,?2,?3,?4,?5,?6,?7)
        ON CONFLICT(project,host,ask_id) DO UPDATE SET agenda=excluded.agenda,revision=excluded.revision,last_action=excluded.last_action,explicit=excluded.explicit",
        params![project,ask.host_id,ask.ask_id,agenda,next,action,explicit])?;
    super::projection::refresh(tx, project, ask)?;
    Ok(next)
}
