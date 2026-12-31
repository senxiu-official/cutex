//! Revert only the complete suffix owned by the removed turns. The immutable
//! plan consists of opaque version IDs, never client-provided paths or bodies.
use super::restore::Choice;
use super::*;
use crate::management::v2::incoming_review::{Preview, Review};

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
pub(crate) struct Selection {
    pub digest: String,
    pub ids: Vec<String>,
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
pub(crate) struct Plan {
    pub selection: Selection,
    key: String,
    choices: Vec<Choice>,
}
pub(super) struct Computed {
    key: String,
    pub(super) digest: String,
    pub(super) items: Vec<Value>,
    pub(super) choices: Vec<Choice>,
}
fn digest<T: Serialize>(v: &T) -> Result<String> {
    Ok(content_revision(&serde_json::to_vec(v)?))
}
struct Project {
    store: MemoryStore,
    id: String,
    members: Vec<String>,
}
fn project(session: &str) -> Result<Option<Project>> {
    let snapshot = crate::memory::load_agent_management_directory()?;
    let Some(scope) = crate::memory::memory_scope_for_session(&snapshot, session)? else {
        return Ok(None);
    };
    if scope.dir != legacy_project_memory_dir(&scope.project_id)? || !scope.dir.try_exists()? {
        return Ok(None);
    }
    let members = crate::memory::project_member_session_ids(&snapshot, &scope.project_id);
    Ok(Some(Project {
        store: MemoryStore::new(scope.dir),
        id: scope.project_id.as_str().to_owned(),
        members,
    }))
}

impl History {
    pub(super) fn compute(
        &self,
        store: &MemoryStore,
        session: &str,
        p: &Preview,
    ) -> Result<Computed> {
        let turns: BTreeSet<_> = p.removed_turn_ids.iter().cloned().collect();
        ensure!(
            turns.len() == p.removed_turn_ids.len(),
            "memory_plan_changed"
        );
        let mut files: BTreeMap<String, Vec<(String, String, String)>> = BTreeMap::new();
        let mut query=self.db.prepare("SELECT file,id,source,turn FROM memory_versions WHERE project=? AND session=? AND thread=? AND retired=0 AND redacted=0 AND instance IS NOT NULL AND turn IN (SELECT value FROM json_each(?)) ORDER BY seq")?;
        let mut rows = query.query(params![
            self.key,
            session,
            p.thread_id,
            serde_json::to_string(&turns)?
        ])?;
        while let Some(r) = rows.next()? {
            files
                .entry(r.get(0)?)
                .or_default()
                .push((r.get(1)?, r.get(2)?, r.get(3)?));
        }
        drop(rows);
        drop(query);
        let mut hints: BTreeMap<String, BTreeSet<String>> = p
            .memory_hints
            .iter()
            .map(|(file, ids)| (file.clone(), ids.iter().cloned().collect()))
            .collect();
        let mut outstanding=self.db.prepare("SELECT file,turn FROM memory_calls WHERE project=? AND session=? AND thread=? AND retired_by IS NULL AND (done=0 OR contested=1) AND turn IN (SELECT value FROM json_each(?))")?;
        for row in outstanding.query_map(
            params![
                self.key,
                session,
                p.thread_id,
                serde_json::to_string(&turns)?
            ],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )? {
            let (file, turn) = row?;
            hints.entry(file).or_default().insert(turn);
        }
        let mut items = Vec::new();
        let mut choices = Vec::new();
        for (file, versions) in files {
            let Some(head) = self.head(&file)? else {
                continue;
            };
            let first = versions.first().unwrap();
            let mut related = versions
                .iter()
                .map(|v| v.2.clone())
                .collect::<BTreeSet<_>>();
            let incomplete = if let Some(hinted) = hints.remove(&file) {
                let missing = !hinted.is_subset(&related);
                related.extend(hinted);
                missing
            } else {
                false
            };
            let mut reason = None;
            let mut later: Option<Author> = None;
            let mut effective = Some(head.id.clone());
            let mut seen = BTreeSet::new();
            for (id, source, _) in versions.iter().rev() {
                // A compensation has its own audit ID but points back to the
                // effective version. Never skip another member's intervening edit.
                loop {
                    let Some(cursor) = effective.as_deref() else {
                        reason = Some("later_write");
                        break;
                    };
                    ensure!(seen.insert(cursor.to_owned()), "memory_plan_changed");
                    let (kind,prior,author):(String,Option<String>,Option<String>)=self.db.query_row(
                        "SELECT source,effective,author FROM memory_versions WHERE project=? AND file=? AND id=?",params![self.key,file,cursor],
                        |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
                    if cursor == id {
                        effective = prior;
                        break;
                    }
                    if kind == "restore" {
                        effective = prior;
                        continue;
                    }
                    later = author.and_then(|s| serde_json::from_str(&s).ok());
                    reason = Some("later_write");
                    break;
                }
                if reason.is_some() {
                    break;
                }
                if source != "verified" {
                    reason = Some("unverified");
                    break;
                }
            }
            let before: Option<String> = self.db.query_row(
                "SELECT prev FROM memory_versions WHERE id=?",
                [&first.0],
                |r| r.get(0),
            )?;
            let from = self.body(before.as_deref());
            let to = self.body(Some(&head.id))?;
            let op = match (&from, &to) {
                (Ok(orig), new) if orig == new => "unchanged",
                (Ok(None), _) => "create",
                (_, None) => "delete",
                _ => "update",
            };
            if self.pending(&file)? {
                reason = Some("in_flight")
            } else if !image(store, &file).is_ok_and(|current| current.matches(Some(&head))) {
                reason = Some("later_write")
            } else if incomplete
                || from.is_err()
                || from
                    .as_ref()
                    .ok()
                    .and_then(|v| v.as_deref())
                    .is_some_and(|s| validate_memory_content(s).is_err())
            {
                reason = Some("missing_evidence")
            } else if op == "unchanged" && reason.is_none() {
                reason = Some("no_change")
            }
            let id = digest(&(
                &self.key,
                session,
                &p.thread_id,
                &file,
                &first.0,
                &head.id,
                &before,
            ))?;
            if reason.is_none() {
                choices.push(Choice {
                    id: id.clone(),
                    file: file.clone(),
                    head: head.id.clone(),
                    target: before,
                    forget: false,
                })
            }
            items.push(json!({"id":id,"file":file,"operation":op,"turnIds":related,
                "source":if !incomplete && versions.iter().all(|v|v.1=="verified"){"verified"}else{"candidate"},
                "selectable":reason.is_none(),"reason":reason,"laterAuthor":later,"currentVersionId":head.id,"firstVersionId":first.0}));
        }
        for (file, turn_ids) in &hints {
            let head = self.head(file)?;
            items.push(json!({"id":digest(&("hint",session,file,turn_ids))?,"file":file,"operation":"unchanged","turnIds":turn_ids,
                "source":"candidate","selectable":false,"reason":if self.pending(file)?{"in_flight"}else{"missing_evidence"},"laterAuthor":null,
                "currentVersionId":head.map(|h|h.id),"firstVersionId":null}));
        }
        let digest = digest(&("memory-v1", &self.key, session, &p.thread_id, turns, &items))?;
        Ok(Computed {
            key: self.key.clone(),
            items,
            digest,
            choices,
        })
    }
}

fn compute(project: &Project, session: &str, p: &Preview) -> Result<Computed> {
    let store = &project.store;
    let _lock = store.write_lock()?;
    let history = History::required(store)?;
    store.reconcile_index_locked(false)?;
    let mut plan = history.compute(store, session, p)?;
    plan.digest = digest(&(
        &plan.digest,
        project.members.iter().collect::<BTreeSet<_>>(),
    ))?;
    Ok(plan)
}

pub(crate) fn preview(
    session: &str,
    p: &Preview,
    offset: usize,
    limit: usize,
) -> Result<Option<Value>> {
    let Some(project) = project(session)? else {
        return Ok(None);
    };
    let plan = compute(&project, session, p)?;
    let next = offset.saturating_add(limit);
    let overlap = crate::session::store::shared_session_row(session)?
        .as_ref()
        .and_then(|r| r.claude_session.as_ref())
        .is_some_and(|claude| {
            crate::runtime::claude::adapter_features(&claude.deployment.adapter_source)
                ["memoryRewindGuardV1"]
                != true
        });
    Ok(Some(
        json!({"projectId":project.id,"memberCount":project.members.len(),"planDigest":plan.digest,"coverage":"partial",
        "items":plan.items.iter().skip(offset).take(limit).collect::<Vec<_>>(),
        "nextCursor":(next<plan.items.len()).then(||next.to_string()),
        "rewindFilesBlockedReason":overlap.then_some("memory_rewind_overlap")}),
    ))
}

pub(crate) fn prepare(session: &str, p: &Preview, selection: Selection) -> Result<Plan> {
    let project = project(session)?.context("memory_plan_changed")?;
    let mut plan = compute(&project, session, p)?;
    ensure!(plan.digest == selection.digest, "memory_plan_changed");
    let ids: BTreeSet<_> = selection.ids.iter().collect();
    plan.choices.retain(|c| ids.contains(&c.id));
    ensure!(
        !ids.is_empty() && ids.len() == selection.ids.len() && ids.len() == plan.choices.len(),
        "memory_not_selectable"
    );
    Ok(Plan {
        selection,
        key: plan.key,
        choices: plan.choices,
    })
}

// A crash may leave the memory receipt durable before finish_confirm.
// Match the original project instance and plan before recovering other files.
pub(super) fn apply_plan(
    store: &MemoryStore,
    action: &str,
    plan: &Plan,
    members: &[String],
) -> Result<Value> {
    let _lock = store.lock_before_recovery()?;
    let h = History::required(store)?;
    ensure!(h.key == plan.key, "memory_plan_changed");
    let request = digest(plan)?;
    if let Some(saved) = h.replay(action, &request)? {
        return Ok(saved);
    }
    History::recover(store).context("memory_history_unavailable")?;
    h.run(store, action, &request, &plan.choices, members)
}

pub(crate) fn complete(session: &str, review: &Review, receipt: &mut Value) {
    let Some(plan) = &review.memory_plan else {
        return;
    };
    let apply = || -> Result<Value> {
        let preview = review.preview.as_ref().context("missing preview")?;
        let turns: Vec<String> = serde_json::from_value(receipt["removedTurnIds"].clone())?;
        ensure!(
            receipt["threadId"] == preview.thread_id
                && receipt["revertedBeforeTurnId"] == review.before_turn_id
                && turns.len() == preview.removed_turn_ids.len()
                && turns.iter().collect::<BTreeSet<_>>()
                    == preview.removed_turn_ids.iter().collect::<BTreeSet<_>>(),
            "history mismatch"
        );
        let project = project(session)?.context("missing project")?;
        let action = format!(
            "review:{}:{}",
            review.revert_review_id,
            review
                .confirm
                .as_ref()
                .context("missing confirm")?
                .action_id
        );
        let result = apply_plan(&project.store, &action, plan, &project.members)?;
        if let Ok(repo) = crate::management::v2::repository::management_v2_repository() {
            for item in result["items"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|i| i["status"] == "applied")
            {
                if let Some(file) = item["file"].as_str() {
                    if let Err(e) = crate::management::v2::memory::emit_memory_changed(
                        repo,
                        &project.members,
                        &project.id,
                        file,
                        "restored",
                        None,
                    ) {
                        eprintln!("could not publish restored memory event: {e}");
                    }
                }
            }
        }
        Ok(result)
    };
    receipt["memory"]=apply().unwrap_or_else(|_|json!({"status":"pending","indexUpdated":false,"notificationsQueued":0,
        "items":plan.choices.iter().map(|c|json!({"id":c.id,"file":c.file,"status":"pending","reason":"missing_evidence"})).collect::<Vec<_>>() }));
}

// A session may have moved projects since writing. Retire the observed
// instances wherever they were recorded. This transaction touches SQLite
// only, and is replay-safe if startup sees the same runtime receipt again.
pub(crate) fn retire(
    session: &str,
    thread: &str,
    turns: &[String],
    action: Option<&str>,
) -> Result<()> {
    if turns.is_empty() {
        return Ok(());
    }
    let home = crate::config::paths::config_dir()?;
    if !home
        .join("runtime/memory-history/topics.sqlite3")
        .try_exists()?
    {
        return Ok(());
    }
    let mut db = History::database(&home)?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let key = digest(&(
        session,
        thread,
        action.map(str::to_owned).unwrap_or_else(uid),
    ))?;
    if !tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM memory_calls WHERE retired_by=?)",
        [&key],
        |r| r.get::<_, bool>(0),
    )? {
        tx.execute("UPDATE memory_calls SET retired_by=?, done=1 WHERE session=? AND thread=? AND retired_by IS NULL AND turn IN (SELECT value FROM json_each(?))",
            params![key,session,thread,serde_json::to_string(turns)?])?;
        tx.execute("UPDATE memory_versions SET retired=1 WHERE instance IN (SELECT instance FROM memory_calls WHERE retired_by=?)",[key])?;
    }
    tx.commit()?;
    Ok(())
}
