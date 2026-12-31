use super::actions::order_revision;
use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};

const FIELDS: &str =
    "a.id,a.title,a.goal,a.state,a.status_line,a.status_as_of,a.status_by,a.revision,
    a.pin_order,a.created_at,a.updated_at,a.closed_at,a.closed_by,a.closed_role,
    (SELECT COUNT(*) FROM agenda_refs r WHERE r.project=a.project AND r.agenda=a.id),
    EXISTS(SELECT 1 FROM agenda_bindings b WHERE b.project=a.project AND b.agenda=a.id)";

#[derive(Serialize, Deserialize)]
struct Cursor {
    project: String,
    state: String,
    pin: i64,
    time: String,
    id: String,
}

fn viewer_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Value> {
    Ok(json!({"agendaId":row.get::<_,String>(0)?, "title":row.get::<_,String>(1)?,
        "state":row.get::<_,String>(2)?, "statusLine":row.get::<_,Option<String>>(3)?}))
}

fn summary(r: &rusqlite::Row<'_>, project: &str, owner_view: bool) -> rusqlite::Result<Value> {
    let optional = |column| r.get::<_, Option<String>>(column);
    let rev: i64 = r.get(7)?;
    let closed_role = optional(13)?;
    let allowed_actions = if !owner_view {vec![]} else if closed_role.as_deref()==Some("owner") {vec!["setState"]} else {vec!["update","setState","attach","refs"]};
    let status_time = optional(5)?;
    let stale = status_time
        .as_deref()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .is_some_and(|t| chrono::Utc::now().signed_duration_since(t).num_days() >= 7);
    let partial = !owner_view || r.get::<_, bool>(15)?;
    Ok(
        json!({"agendaId":r.get::<_,String>(0)?,"projectId":project,"title":r.get::<_,String>(1)?,
        "goal":r.get::<_,String>(2)?,"state":r.get::<_,String>(3)?,"statusLine":optional(4)?,
        "statusAsOf":status_time,"statusBy":optional(6)?,"revision":rev,"pinOrder":r.get::<_,Option<i64>>(8)?,
        "createdAt":r.get::<_,String>(9)?,"updatedAt":r.get::<_,String>(10)?,"closedAt":optional(11)?,
        "closedById":optional(12)?,"closedByRole":closed_role,
        "lastActivityAt":null,"inactiveDays":null,"refCount":if owner_view{r.get::<_,i64>(14)?}else{0},
        "counts":{"byState":{"queued":0,"running":0,"awaitingAcceptance":0,"ended":0,"interrupted":0,"unknown":0}},
        "latestResult":null,"projectionState":if partial{"partial"}else{"complete"},
        "newerActivity":false,"statusStale":stale,
        "allowedActions":allowed_actions}),
    )
}

const VISIBLE_REF:&str="r.kind='url' OR (r.kind='delegation' AND EXISTS(SELECT 1 FROM agenda_work w WHERE w.project=r.project
    AND w.host=json_extract(r.target,'$.hostId') AND w.ask_id=json_extract(r.target,'$.askId') AND (w.requester=?4 OR w.target=?4)))";

fn references(
    db: &Connection,
    project: &str,
    agenda: &str,
    owner: bool,
    session: Option<&str>,
    artifact_access: bool,
) -> Result<Vec<Value>> {
    let mut statement = db.prepare(&format!(
        "SELECT r.id,r.label,r.kind,r.target,m.audience
        FROM agenda_refs r
        LEFT JOIN agenda_artifact_refs m ON (r.project,r.agenda,r.id)=(m.project,m.agenda,m.ref)
        WHERE r.project=?1 AND r.agenda=?2
        AND (?3 OR (?4 IS NOT NULL AND ({VISIBLE_REF})) OR (?5 AND m.ref IS NOT NULL)) ORDER BY r.position,r.id"
    ))?;
    let mut rows = statement.query(params![project, agenda, owner, session, artifact_access])?;
    let mut values = vec![];
    while let Some(r) = rows.next()? {
        let target: Value = serde_json::from_str(&r.get::<_, String>(3)?)?;
        let mut value = json!({"refId":r.get::<_,String>(0)?,"label":r.get::<_,String>(1)?,"kind":r.get::<_,String>(2)?,"target":target});
        if let Some(audience) = r.get::<_, Option<String>>(4)? { value["audience"] = json!(audience); }
        values.push(value);
    }
    Ok(values)
}

fn may_read_artifacts(owner: bool, session: Option<&str>, project: &str) -> bool {
    owner || session.is_some_and(|session| {
        crate::artifacts::host::session_project(session).as_deref() == Some(project)
            || crate::personal_assistants::resource_access::projects(session).iter().any(|id| id == project)
    })
}

fn artifact_audiences(project: &str, refs: &mut [Value]) {
    // Current artifact metadata is authoritative. No agenda transaction
    // stays open while accessing the artifact store.
    let host = crate::platform::host::current_host_name();
    let mut local = refs.iter_mut().filter(|row| row["kind"] == "artifact" && row["target"]["hostId"] == host).peekable();
    if local.peek().is_none() { return; }
    let Ok(store) = crate::artifacts::store::ArtifactStore::open_default() else { return; };
    let mut seen = std::collections::HashMap::new();
    for row in local {
        let Some(id) = row["target"]["artifactId"].as_str() else { continue; };
        let audience = seen.entry(id.to_string()).or_insert_with(|| {
            store.get(id).ok().flatten().filter(|info| info.scope == crate::artifacts::Scope::project(project)).map(|info| info.audience)
        });
        if let Some(audience) = audience { row["audience"] = json!(audience); }
    }
}

fn work_summary(
    db: &Connection,
    project: &str,
    row: &mut Value,
    owner: bool,
    session: Option<&str>,
) -> Result<()> {
    let id = row["agendaId"]
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("agenda_data_invalid"))?
        .to_owned();
    let mut groups=db.prepare_cached("SELECT coalesce(w.state,'unknown'),count(*),max(w.activity_at),
        max(w.ask_id IS NULL OR w.parent_kind='unknown' OR w.hydrated<0) FROM agenda_members m LEFT JOIN agenda_work w
        ON (w.project,w.host,w.ask_id)=(m.project,m.host,m.ask_id) WHERE m.project=?1 AND m.agenda=?2
        AND (?3 OR w.requester=?4 OR w.target=?4) GROUP BY w.state")?;
    let mut rows = groups.query(params![project, id, owner, session])?;
    let mut last = None::<String>;
    let mut partial = !owner;
    while let Some(group) = rows.next()? {
        let state: String = group.get(0)?;
        let bucket = if row["counts"]["byState"].get(&state).is_some() {
            state.as_str()
        } else {
            "unknown"
        };
        row["counts"]["byState"][bucket] = json!(group.get::<_, i64>(1)?);
        last = std::cmp::max(last, group.get(2)?);
        partial |= group.get::<_, bool>(3)?;
    }
    let latest=db.query_row("SELECT w.host,w.ask_id,w.title,w.result_preview,w.result_at,w.answer_revision
        FROM agenda_members m JOIN agenda_work w ON (w.project,w.host,w.ask_id)=(m.project,m.host,m.ask_id)
        WHERE m.project=?1 AND m.agenda=?2 AND w.result_at IS NOT NULL AND (?3 OR w.requester=?4 OR w.target=?4) ORDER BY w.result_at DESC,w.ask_id LIMIT 1",
        params![project,id,owner,session],|r|Ok(json!({"askRef":{"hostId":r.get::<_,String>(0)?,"askId":r.get::<_,String>(1)?},
            "title":r.get::<_,String>(2)?,"preview":r.get::<_,Option<String>>(3)?,"at":r.get::<_,String>(4)?,
            "answerRevision":r.get::<_,i64>(5)?}))).optional()?;
    let parse = |s: &str| chrono::DateTime::parse_from_rfc3339(s).ok();
    let result_at = latest
        .as_ref()
        .and_then(|v| v["at"].as_str())
        .and_then(parse);
    let status_at = row["statusAsOf"].as_str().and_then(parse);
    row["newerActivity"] = json!(result_at.zip(status_at).is_some_and(|(a, b)| a > b));
    row["latestResult"] = json!(latest);
    row["inactiveDays"] = json!(last.as_deref().and_then(parse).map(|t| chrono::Utc::now()
        .signed_duration_since(t)
        .num_days()
        .max(0)));
    row["lastActivityAt"] = json!(last);
    let gap = db
        .query_row(
            "SELECT history_gap FROM agenda_source_cursor WHERE singleton=1",
            [],
            |r| r.get::<_, bool>(0),
        )
        .optional()?;
    let history: Option<(bool, bool)> = db
        .query_row(
            "SELECT complete,partial FROM agenda_history WHERE project=?1",
            [project],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    row["projectionState"] = json!(
        if partial || gap == Some(true) || history.is_some_and(|v| v.1) {
            "partial"
        } else if last.is_some() && !history.is_some_and(|v| v.0) {
            "catchingUp"
        } else {
            "complete"
        }
    );
    if session.is_some() {
        row["refCount"]=json!(db.query_row(&format!("SELECT count(*) FROM agenda_refs r WHERE project=?1 AND agenda=?2 AND (?3 OR ({VISIBLE_REF}))"),
            params![project,id,owner,session],|r|r.get::<_,i64>(0))?);
    }
    Ok(())
}

/// The caller established agenda membership and recipient authority in this snapshot.
pub(super) fn notice_summary(db: &Connection, project: &str, agenda: &str, session: &str) -> Result<String> {
    let mut row=db.query_row(&format!("SELECT {FIELDS} FROM agendas a WHERE a.project=?1 AND a.id=?2"),
        params![project,agenda], |r|summary(r,project,false))?;
    work_summary(db,project,&mut row,false,Some(session))?;
    Ok(context::summary(&row))
}

impl Store {
    pub(super) fn enabled_reader(&self, project: &str) -> Result<Connection> {
        let db = self
            .reader()?
            .ok_or_else(|| anyhow::anyhow!("agenda_disabled"))?;
        ensure!(
            read_settings(&db, project)?.enabled(DEFAULT_ENABLED),
            "agenda_disabled"
        );
        Ok(db)
    }

    pub fn list(
        &self,
        host: &str,
        project: &str,
        state: &str,
        cursor: Option<&str>,
        limit: usize,
        owner_view: bool,
    ) -> Result<Value> {
        if owner_view {
            return self.list_for(host, project, state, cursor, limit, true, None);
        }
        ensure!(matches!(state, "open" | "paused" | "closed" | "all") && (1..=100).contains(&limit), "invalid_request");
        ensure!(cursor.is_none_or(|s| s.len() <= 160), "invalid_request");
        let db = self.enabled_reader(project)?;
        let mut query = db.prepare("SELECT id,title,state,status_line FROM agendas WHERE project=?1
            AND (?2='all' OR state=?2) AND (?3 IS NULL OR id>?3) ORDER BY id LIMIT ?4")?;
        let mut items = query.query_map(params![project, state, cursor, (limit + 1) as i64], viewer_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let next = if items.len() > limit {
            items.truncate(limit);
            items.last().map(|row| row["agendaId"].clone())
        } else { None };
        Ok(json!({"hostId":host,"projectId":project,"items":items,"nextCursor":next,"allowedActions":[]}))
    }
    pub(super) fn list_for(
        &self,
        host: &str,
        project: &str,
        state: &str,
        cursor: Option<&str>,
        limit: usize,
        owner_view: bool,
        session: Option<&str>,
    ) -> Result<Value> {
        ensure!(
            matches!(state, "open" | "paused" | "closed" | "all") && (1..=100).contains(&limit),
            "invalid_request"
        );
        let mut db = self.enabled_reader(project)?;
        let tx = db.transaction()?;
        let seek = cursor
            .map(|s| -> Result<Cursor> {
                ensure!(s.len() <= 1600, "invalid_request");
                let c: Cursor = serde_json::from_slice(
                    &URL_SAFE_NO_PAD
                        .decode(s)
                        .map_err(|_| anyhow::anyhow!("invalid_request"))?,
                )
                .map_err(|_| anyhow::anyhow!("invalid_request"))?;
                ensure!(c.project == project && c.state == state, "invalid_request");
                Ok(c)
            })
            .transpose()?;
        let pin = seek.as_ref().map(|c| c.pin);
        let time = seek.as_ref().map(|c| c.time.as_str());
        let id = seek.as_ref().map(|c| c.id.as_str());
        let sql=format!("WITH ordered AS (SELECT a.*,coalesce((
            SELECT max(w.activity_at) FROM agenda_members m JOIN agenda_work w ON (w.project,w.host,w.ask_id)=(m.project,m.host,m.ask_id)
             WHERE m.project=a.project AND m.agenda=a.id AND (?7 OR w.requester=?8 OR w.target=?8)),a.updated_at) AS sort_at FROM agendas a WHERE a.project=?1)
            SELECT {FIELDS} FROM ordered a WHERE (?2='all' OR a.state=?2)
            AND (?3 IS NULL OR coalesce(a.pin_order,9223372036854775807)>?3 OR
             (coalesce(a.pin_order,9223372036854775807)=?3 AND (a.sort_at<?4 OR (a.sort_at=?4 AND a.id>?5))))
            ORDER BY coalesce(a.pin_order,9223372036854775807),a.sort_at DESC,a.id LIMIT ?6");
        let mut items = tx
            .prepare(&sql)?
            .query_map(
                params![
                    project,
                    state,
                    pin,
                    time,
                    id,
                    (limit + 1) as i64,
                    owner_view,
                    session
                ],
                |r| summary(r, project, owner_view),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if owner_view || session.is_some() {
            for row in &mut items {
                work_summary(&tx, project, row, owner_view, session)?;
            }
        }
        let next = if items.len() > limit {
            items.truncate(limit);
            let row = &items[limit - 1];
            Some(
                URL_SAFE_NO_PAD.encode(serde_json::to_vec(&Cursor {
                    project: project.into(),
                    state: state.into(),
                    pin: row["pinOrder"].as_i64().unwrap_or(i64::MAX),
                    time: row["lastActivityAt"]
                        .as_str()
                        .or(row["updatedAt"].as_str())
                        .unwrap_or_default()
                        .into(),
                    id: row["agendaId"].as_str().unwrap_or_default().into(),
                })?),
            )
        } else {
            None
        };
        let partial = items.iter().any(|v| v["projectionState"] == "partial");
        let catching_up = items.iter().any(|v| v["projectionState"] == "catchingUp");
        Ok(
            json!({"hostId":host,"projectId":project,"asOf":crate::asks::now_rfc3339(chrono::Utc::now()),
            "projectionState":if partial{"partial"}else if catching_up{"catchingUp"}else{"complete"},"nextCursor":next,"orderRevision":order_revision(&tx,project)?,
            "allowedActions":if owner_view{vec!["create","setPinOrder"]}else{vec![]},"items":items}),
        )
    }

    pub fn detail(
        &self,
        project: &str,
        agenda: &str,
        owner_view: bool,
        refs_only: bool,
    ) -> Result<Value> {
        super::actions::valid_id(agenda)?;
        if owner_view {
            return self.detail_for(project, agenda, true, None, refs_only);
        }
        ensure!(!refs_only, "forbidden");
        let row = self.enabled_reader(project)?.query_row(
            "SELECT id,title,state,status_line FROM agendas WHERE project=?1 AND id=?2",
            params![project,agenda], viewer_row).optional()?.ok_or_else(|| anyhow::anyhow!("not_found"))?;
        Ok(json!({"agenda":row}))
    }
    pub(super) fn detail_for(
        &self,
        project: &str,
        agenda: &str,
        owner_view: bool,
        session: Option<&str>,
        refs_only: bool,
    ) -> Result<Value> {
        if refs_only { return self.refs(project, agenda, owner_view, session, None); }
        let artifact_access = may_read_artifacts(owner_view, session, project);
        let mut db = self.enabled_reader(project)?;
        let tx = db.transaction()?;
        let query =
            format!("SELECT {FIELDS},a.notes FROM agendas a WHERE a.project=?1 AND a.id=?2");
        let (mut row, notes) = tx
            .query_row(&query, params![project, agenda], |r| {
                Ok((
                    summary(r, project, owner_view)?,
                    r.get::<_, Option<String>>(16)?,
                ))
            })
            .optional()?
            .ok_or_else(|| anyhow::anyhow!("not_found"))?;
        let mut refs = references(&tx, project, agenda, owner_view, session, artifact_access)?;
        row["notes"] = json!(notes);
        if owner_view || session.is_some() {
            work_summary(&tx, project, &mut row, owner_view, session)?;
        }
        drop(tx);
        if artifact_access { artifact_audiences(project, &mut refs); }
        row["refCount"] = json!(refs.len());
        row["refs"] = json!(refs);
        Ok(json!({"agenda":row}))
    }

    pub(crate) fn refs(&self, project: &str, agenda: &str, owner: bool, session: Option<&str>, audience: Option<&str>) -> Result<Value> {
        ensure!(audience.is_none_or(|value| crate::artifacts::AUDIENCES.contains(&value)), "invalid_request");
        super::actions::valid_id(agenda)?;
        let artifact_access = may_read_artifacts(owner, session, project);
        let mut db = self.enabled_reader(project)?;
        let tx = db.transaction()?;
        let revision = super::actions::revision(&tx, project, agenda)?;
        if !owner && session.is_none() { return Ok(json!({"revision":revision,"refs":[],"filtered":true})); }
        let mut refs = references(&tx, project, agenda, owner, session, artifact_access)?;
        drop(tx);
        if artifact_access { artifact_audiences(project, &mut refs); }
        if let Some(audience) = audience { refs.retain(|row| row["kind"] == "artifact" && row["audience"] == audience); }
        Ok(json!({"revision":revision,"refs":refs}))
    }

    pub fn events(
        &self,
        project: &str,
        agenda: &str,
        before: Option<i64>,
        limit: usize,
        owner_view: bool,
    ) -> Result<Value> {
        ensure!(owner_view, "forbidden");
        ensure!(
            (1..=100).contains(&limit) && before.is_none_or(|v| v > 0),
            "invalid_request"
        );
        let db = self.enabled_reader(project)?;
        let found: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM agendas WHERE project=?1 AND id=?2)",
            params![project, agenda],
            |r| r.get(0),
        )?;
        ensure!(found, "not_found");
        let mut stmt=db.prepare("SELECT seq,kind,at,actor,payload FROM agenda_events WHERE project=?1 AND (agenda=?2 OR
            (?4 AND EXISTS(SELECT 1 FROM agenda_work_events h JOIN agenda_members m ON (h.project,h.host,h.ask_id)=(m.project,m.host,m.ask_id) WHERE h.seq=agenda_events.seq AND m.project=?1 AND m.agenda=?2)))
            AND (?3 IS NULL OR seq<?3) AND (?4 OR kind IN ('create','update','setState')) ORDER BY seq DESC LIMIT ?5")?;
        let mut rows = stmt.query(params![
            project,
            agenda,
            before,
            owner_view,
            (limit + 1) as i64
        ])?;
        let mut events = vec![];
        while let Some(r) = rows.next()? {
            let mut item = json!({"seq":r.get::<_,i64>(0)?,"kind":r.get::<_,String>(1)?,"at":r.get::<_,String>(2)?,"actor":r.get::<_,String>(3)?});
            if owner_view {
                let p: Value = serde_json::from_str(&r.get::<_, String>(4)?)?;
                for key in ["askRef", "title", "milestone", "answerRevision", "authority"] {
                    if let Some(value) = p
                        .get(key)
                        .or_else(|| p.get("result").and_then(|v| v.get(key)))
                    {
                        item[key] = value.clone();
                    }
                }
            }
            events.push(item);
        }
        let next = if events.len() > limit {
            events.truncate(limit);
            Some(events[limit - 1]["seq"].to_string())
        } else {
            None
        };
        Ok(json!({"events":events,"nextCursor":next}))
    }

    pub fn lookup(&self, project: &str, asks: &[AskRef], owner_view: bool) -> Result<Value> {
        self.lookup_for(project, asks, owner_view, None)
    }

    pub(super) fn lookup_for(&self, project: &str, asks: &[AskRef], owner_view: bool, session: Option<&str>) -> Result<Value> {
        ensure!(asks.len() <= 100, "invalid_request");
        asks.iter().try_for_each(AskRef::validate)?;
        let mut db = self.enabled_reader(project)?;
        let tx = db.transaction()?;
        let mut items = vec![];
        if owner_view || session.is_some() {
            let mut stmt = tx.prepare(
                "SELECT a.id,a.title,a.status_line,a.status_as_of,coalesce(b.revision,0),
                  CASE WHEN ?4 THEN (SELECT COUNT(*) FROM agenda_refs r WHERE r.project=a.project AND r.agenda=a.id) ELSE 0 END, m.selected_at
                FROM agenda_members m JOIN agendas a ON a.project=m.project AND a.id=m.agenda
                LEFT JOIN agenda_bindings b ON b.project=m.project AND b.host=m.host AND b.ask_id=m.ask_id
                WHERE m.project=?1 AND m.host=?2 AND m.ask_id=?3
                AND (?4 OR EXISTS(SELECT 1 FROM agenda_work w
                    WHERE (w.project,w.host,w.ask_id)=(m.project,m.host,m.ask_id)
                      AND (w.requester=?5 OR w.target=?5)))",
            )?;
            for ask in asks {
                let row=stmt.query_row(params![project,ask.host_id,ask.ask_id,owner_view,session],|r|Ok(json!({"askRef":ask,
                    "agendaId":r.get::<_,String>(0)?,"title":r.get::<_,String>(1)?,"statusLine":r.get::<_,Option<String>>(2)?,
                    "statusAsOf":r.get::<_,Option<String>>(3)?,"bindingRevision":r.get::<_,i64>(4)?,"refCount":r.get::<_,i64>(5)?,
                    "source":if r.get::<_,String>(6)?==ask.ask_id{"explicit"}else{"inherited"},
                    "selectedAt":r.get::<_,String>(6)?}))).optional()?;
                if let Some(row) = row {
                    items.push(row);
                }
            }
        }
        Ok(json!({"items":items}))
    }
}
