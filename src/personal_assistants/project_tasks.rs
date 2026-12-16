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

fn inventory_in(db: &Connection, project: &ProjectId, home: &str) -> anyhow::Result<Vec<Task>> {
    let mut statement = db.prepare(
        "SELECT r.body
         FROM pa_requests r JOIN pa_assistants a ON a.id=r.assistant
         WHERE r.project=?1 AND coalesce(json_extract(r.body,'$.projectRef.instanceId'),
                                        json_extract(a.body,'$.config.homeInstanceId'))=?2
         ORDER BY r.seq",
    )?;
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
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let tasks = inventory_in(&tx, project, &crate::management::instance::instance_id())?;
    anyhow::ensure!(
        !tasks.iter().any(|task| task.open),
        "a project task is still open"
    );
    for task in tasks {
        tx.execute(
            "DELETE FROM pa_requests WHERE id=?1 AND assistant=?2",
            params![task.id, task.assistant],
        )?;
    }
    tx.commit()?;
    Ok(())
}
