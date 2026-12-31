//! Project-owned Director task requests stored by the PA service.
use super::{DirectorRequest, RequestState, Store};
use crate::{agent_management::ProjectId, role_revision::sha256_bytes};
use rusqlite::{params, Connection, TransactionBehavior};
use serde::Serialize;

#[derive(Debug, Serialize)]
pub(crate) struct Task {
    pub id: String,
    pub assistant: String,
    pub title: String,
    pub revision: u64,
    pub bytes: u64,
    pub open: bool,
    digest: crate::role_revision::Sha256,
}

// Both disjoint arms can seek (instance, project) on v4. Older read-only
// stores need no migration. Keep the creator join in both arms, but only a
// missing instance inherits the creator's home. Explicit remote refs win.
const SCOPE: &str = "WITH scoped AS (
    SELECT r.seq, r.id, r.assistant, r.state, r.body
    FROM pa_requests r JOIN pa_assistants a ON a.id=r.assistant
    WHERE json_extract(r.body,'$.projectRef.instanceId')=?2 AND r.project=?1
    UNION ALL
    SELECT r.seq, r.id, r.assistant, r.state, r.body
    FROM pa_requests r JOIN pa_assistants a ON a.id=r.assistant
    WHERE json_extract(r.body,'$.projectRef.instanceId') IS NULL AND r.project=?1
      AND json_extract(a.body,'$.config.homeInstanceId')=?2
)";
const INVENTORY: &str = "SELECT body FROM scoped ORDER BY seq";

// Count only positively identified terminal requests. A missing field,
// unknown state or disagreement between row and payload must block deletion.
const CHECK: &str = "SELECT count(*), count(*) FILTER (WHERE
    state IN ('completed','cancelled','declined') AND json_extract(body,'$.state')=state
    AND json_extract(body,'$.id')=id AND json_extract(body,'$.assistantId')=assistant
    AND json_extract(body,'$.projectId')=?1
    AND (json_type(body,'$.projectRef') IS NULL OR json_type(body,'$.projectRef')='null'
         OR (json_extract(body,'$.projectRef.instanceId')=?2
             AND json_extract(body,'$.projectRef.projectId')=?1))
) FROM scoped";
const REMOVE: &str = "DELETE FROM pa_requests WHERE seq IN (SELECT seq FROM scoped)";

fn inventory_in(db: &Connection, project: &ProjectId, home: &str) -> anyhow::Result<Vec<Task>> {
    let mut statement = db.prepare(&format!("{SCOPE} {INVENTORY}"))?;
    let rows = statement.query_map(params![project.as_str(), home], |row| {
        row.get::<_, String>(0)
    })?;
    rows.map(|body| {
        let body = body?;
        let task: DirectorRequest = serde_json::from_str(&body)?;
        let open = !matches!(
            task.state,
            RequestState::Completed | RequestState::Cancelled | RequestState::Declined
        );
        Ok(Task {
            id: task.id,
            assistant: task.assistant_id,
            title: task
                .outcome
                .lines()
                .next()
                .unwrap_or_default()
                .chars()
                .take(256)
                .collect(),
            revision: task.revision,
            bytes: body.len() as u64,
            open,
            digest: sha256_bytes(body.as_bytes()),
        })
    })
    .collect()
}

pub(crate) fn inventory(project: &ProjectId) -> anyhow::Result<Vec<Task>> {
    if !Store::present()? {
        return Ok(vec![]);
    }
    let db = Store::read_only(&Store::default_root()?)?;
    inventory_in(&db, project, &crate::management::instance::instance_id())
}

pub(crate) fn remove_deleted_project(project: &ProjectId) -> anyhow::Result<()> {
    if !Store::present()? {
        return Ok(());
    }
    let store = Store::open_default()?;
    let mut db = store.connection()?;
    remove_in(&mut db, project, &crate::management::instance::instance_id())
}

fn remove_in(db: &mut Connection, project: &ProjectId, home: &str) -> anyhow::Result<()> {
    // Recheck under the same writer reservation as the bulk delete. An
    // empty scope is also success when replaying an already committed step.
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let scope = [project.as_str(), home];
    let (total, closed): (i64, i64) = tx.query_row(&format!("{SCOPE} {CHECK}"), scope, |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    anyhow::ensure!(total == closed, "a project task is still open");
    let expected = usize::try_from(total)?;
    let removed = tx.execute(&format!("{SCOPE} {REMOVE}"), scope)?;
    anyhow::ensure!(removed == expected, "project task deletion incomplete");
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
#[path = "project_tasks_tests.rs"]
mod tests;
