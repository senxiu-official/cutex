//! Project-scope artifact deletion with restart-safe blob reclamation.
use super::*;
use crate::agent_management::ProjectId;
use crate::role_revision::Sha256;
use rusqlite::OpenFlags;
use serde::Serialize;

const DATABASE: &str = "artifacts-v1.sqlite3";
const DELETE_PREFIX: &str = "projectDeleteBlobsV1:";
const DELETED_PREFIX: &str = "projectDeletedV1:";

pub(super) fn project_is_deleted(connection: &Connection, project: &str) -> rusqlite::Result<bool> {
    connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM meta WHERE key = ?1)",
        [format!("{DELETED_PREFIX}{project}")],
        |row| row.get(0),
    )
}

#[derive(Debug, Serialize)]
pub(crate) struct ProjectArtifact {
    pub id: String,
    pub revision: u64,
    pub bytes: u64,
}

impl ArtifactStore {
    pub(crate) fn project_delete_inventory(
        &self,
        project: &ProjectId,
    ) -> anyhow::Result<Vec<ProjectArtifact>> {
        let path = self.dir.join(DATABASE);
        match std::fs::metadata(&path) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
            Err(error) => return Err(error.into()),
        }
        let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        connection.busy_timeout(std::time::Duration::from_secs(10))?;
        let mut statement = connection.prepare(
            "SELECT a.artifact_id, a.revision,
                    coalesce(sum(CASE WHEN v.storage = 'blob' THEN v.bytes ELSE 0 END), 0)
             FROM artifacts a LEFT JOIN artifact_versions v ON v.artifact_id = a.artifact_id
             WHERE a.scope_kind = 'project' AND a.scope_id = ?1
             GROUP BY a.artifact_id, a.revision ORDER BY a.artifact_id",
        )?;
        let rows = statement.query_map([project.as_str()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?;
        rows.map(|row| {
            let (id, revision, bytes) = row?;
            Ok(ProjectArtifact {
                id,
                revision: u64::try_from(revision)?,
                bytes: u64::try_from(bytes)?,
            })
        })
        .collect()
    }

    /// The caller has frozen project writes. Drop the rows and save blob
    /// candidates in the same commit so a crash cannot lose reclamation work.
    pub(crate) fn remove_deleted_project(&self, project: &ProjectId) -> anyhow::Result<()> {
        let key = format!("{DELETE_PREFIX}{project}");
        let mut connection = self.connection()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let pending: Option<String> = transaction
            .query_row("SELECT value FROM meta WHERE key = ?1", [&key], |row| {
                row.get(0)
            })
            .optional()?;
        if pending.is_none() {
            transaction.execute(
                "INSERT OR IGNORE INTO meta (key, value) VALUES (?1, '1')",
                [format!("{DELETED_PREFIX}{project}")],
            )?;
            let shas = {
                let mut statement = transaction.prepare(
                    "SELECT DISTINCT v.sha256
                     FROM artifacts a JOIN artifact_versions v ON a.artifact_id = v.artifact_id
                     WHERE a.scope_kind = 'project' AND a.scope_id = ?1
                       AND v.storage = 'blob' AND v.sha256 IS NOT NULL
                     ORDER BY v.sha256",
                )?;
                let rows =
                    statement.query_map([project.as_str()], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()?
                    .into_iter()
                    .map(|sha| {
                        Sha256::new(sha).map_err(|_| anyhow::anyhow!("invalid artifact blob hash"))
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?
            };
            transaction.execute(
                "INSERT INTO meta (key, value) VALUES (?1, ?2)",
                params![key, serde_json::to_string(&shas)?],
            )?;
            for sql in [
                "DELETE FROM artifact_source_stamps WHERE artifact_id IN (
                     SELECT artifact_id FROM artifacts WHERE scope_kind = 'project' AND scope_id = ?1)",
                "DELETE FROM artifact_versions WHERE artifact_id IN (
                     SELECT artifact_id FROM artifacts WHERE scope_kind = 'project' AND scope_id = ?1)",
                "DELETE FROM actions WHERE json_valid(result)
                     AND json_extract(result,'$.artifact.scope.kind') = 'project'
                     AND json_extract(result,'$.artifact.scope.id') = ?1",
                "DELETE FROM artifacts WHERE scope_kind = 'project' AND scope_id = ?1",
                "DELETE FROM capture_files WHERE project_id = ?1",
                "DELETE FROM turn_windows WHERE project_id = ?1",
            ] {
                transaction.execute(sql, [project.as_str()])?;
            }
            transaction.execute(
                "DELETE FROM meta WHERE key = ?1",
                [format!("{CAPTURE_REQUESTED_PREFIX}{project}")],
            )?;
        }
        transaction.commit()?;
        self.reclaim_project_blobs(&mut connection, &key)
    }

    fn reclaim_project_blobs(&self, connection: &mut Connection, key: &str) -> anyhow::Result<()> {
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let pending: Option<String> = transaction
            .query_row("SELECT value FROM meta WHERE key = ?1", [key], |row| {
                row.get(0)
            })
            .optional()?;
        if let Some(pending) = pending {
            let candidates: Vec<Sha256> = serde_json::from_str(&pending)?;
            for sha in candidates {
                let used: bool = transaction.query_row(
                    "SELECT EXISTS(SELECT 1 FROM artifact_versions WHERE storage = 'blob' AND sha256 = ?1)",
                    [sha.as_str()],
                    |row| row.get(0),
                )?;
                if used {
                    continue;
                }
                let path = self.blob_path(sha.as_str());
                let parent = path.parent().context("missing artifact blob parent")?;
                match parent.canonicalize() {
                    Ok(actual) => {
                        let expected = self
                            .dir
                            .canonicalize()?
                            .join("blobs")
                            .join(&sha.as_str()[..2]);
                        anyhow::ensure!(
                            actual == expected,
                            "artifact blob directory is redirected"
                        );
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error.into()),
                }
                match std::fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
        transaction.execute("DELETE FROM meta WHERE key = ?1", [key])?;
        transaction.commit()?;
        Ok(())
    }
}
