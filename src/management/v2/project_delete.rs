//! Owner-facing wire types for a confirmed permanent project deletion.
mod execute;
pub(crate) mod journal;
mod preview;

use crate::{
    agent_management::{AgentActionId, ProjectId},
    role_revision::{sha256_bytes, Sha256},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::net::TcpStream;
use std::path::{Path, PathBuf};

pub const CONTRACT_VERSION: u8 = 1;

const PATH_PREFIX: &str = "/v2/agent-management/projects/";

/// Accept missing leaves, but propagate inaccessible or ambiguous ancestors.
fn canonical_for_overlap(path: &Path) -> anyhow::Result<PathBuf> {
    match path.canonicalize() {
        Ok(path) => Ok(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let parent = path.parent().ok_or(error)?;
            let name = path
                .file_name()
                .ok_or_else(|| anyhow::anyhow!("invalid path"))?;
            Ok(canonical_for_overlap(parent)?.join(name))
        }
        Err(error) => Err(error.into()),
    }
}

pub fn ensure_record_storage_separate(path: &Path, retained: &[PathBuf]) -> anyhow::Result<()> {
    let path = canonical_for_overlap(path)?;
    for root in retained {
        let root = canonical_for_overlap(root)?;
        anyhow::ensure!(
            !path.starts_with(&root) && !root.starts_with(&path),
            "managed data at {} overlaps a retained folder at {}",
            path.display(),
            root.display(),
        );
    }
    Ok(())
}

fn retained_local_paths(paths: &[RetainedPath]) -> Vec<PathBuf> {
    let host = crate::platform::host::current_host_name();
    paths
        .iter()
        .filter(|path| crate::runtime::lifecycle::cutex_session_host_is_local(&path.host_id, &host))
        .map(|path| PathBuf::from(&path.path))
        .collect()
}

pub(crate) fn unlink_project_memory_entry(
    project: &ProjectId,
    filename: Option<&str>,
) -> anyhow::Result<()> {
    super::storage_cleanup_fs::unlink_project_memory_entry(
        &crate::config::paths::config_dir()?,
        project,
        filename,
    )
}

pub(super) fn preview_target(path: &str) -> Option<&str> {
    let target = path
        .strip_prefix(PATH_PREFIX)?
        .strip_suffix("/delete-preview")?;
    (!target.contains('/')).then_some(target)
}

pub(super) fn delete_target(path: &str) -> Option<&str> {
    let target = path.strip_prefix(PATH_PREFIX)?.strip_suffix("/delete")?;
    (!target.contains('/')).then_some(target)
}

pub(super) fn delete_control_target(path: &str) -> Option<&str> {
    let target = path.strip_prefix(PATH_PREFIX)?.strip_suffix("/delete-control")?;
    (!target.contains('/')).then_some(target)
}

pub(super) use execute::{handle_delete, handle_delete_control};

pub(super) fn handle_preview(
    stream: &mut TcpStream,
    request: &crate::http::server::SimpleHttpRequest,
    encoded: &str,
    context: &crate::management::server::ManagementRequestContext,
) -> anyhow::Result<()> {
    use super::server::{decode_path_segment, write_v2_error};
    use crate::agent_management::AgentManagementStore;
    use serde_json::json;
    if request.method != "GET" {
        return write_v2_error(
            stream,
            405,
            "Method Not Allowed",
            "method_not_allowed",
            "Use GET for the project deletion preview.",
            false,
            json!({}),
        );
    }
    let Some(project) = decode_path_segment(encoded).and_then(|id| ProjectId::new(id).ok()) else {
        return write_v2_error(
            stream,
            400,
            "Bad Request",
            "invalid_request",
            "The project ID is invalid.",
            false,
            json!({}),
        );
    };
    let result = (|| -> anyhow::Result<_> {
        let snapshot = AgentManagementStore::project_delete_preview_snapshot()?;
        if snapshot.project_tombstones.contains_key(&project) {
            return Ok(Err(true));
        }
        Ok(
            preview::make(&snapshot, &project, context.load_runtime_status, true)?
                .map(|prepared| prepared.preview)
                .ok_or(false),
        )
    })();
    match result {
        Ok(Ok(preview)) => crate::http::server::write_json_response(
            stream,
            200,
            "OK",
            &serde_json::to_value(preview)?,
        ),
        Ok(Err(true)) => write_v2_error(
            stream,
            410,
            "Gone",
            "project_deleted",
            "The project has been deleted.",
            false,
            json!({}),
        ),
        Ok(Err(false)) => write_v2_error(
            stream,
            404,
            "Not Found",
            "project_not_found",
            "The project was not found on this host.",
            false,
            json!({}),
        ),
        Err(error) => {
            eprintln!("project deletion preview for {project}: {error:#}");
            write_v2_error(
                stream,
                503,
                "Service Unavailable",
                "project_delete_unavailable",
                "The host could not read the project deletion inventory.",
                true,
                json!({}),
            )
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProjectDeleteRequest {
    pub action_id: AgentActionId,
    pub preview_digest: Sha256,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectDeletePreview {
    pub contract_version: u8,
    pub project_id: ProjectId,
    pub project_revision: u64,
    pub preview_digest: Sha256,
    pub deletes: Vec<DeleteInventory>,
    pub members: Vec<DeleteMember>,
    pub retained_paths: Vec<RetainedPath>,
    pub blockers: Vec<DeleteBlocker>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteMember {
    pub session_id: crate::role_revision::CutexSessionId,
    pub name: String,
    pub host_id: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum InventoryKind {
    ProjectRecord,
    ProjectMemory,
    Delegations,
    Tasks,
    Board,
    Artifacts,
    Services,
    MemberConversations,
    MemberLocalCopies,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DeleteInventory {
    pub kind: InventoryKind,
    pub count: u64,
    pub bytes: Option<u64>,
    /// Optional detail on the board inventory. Older backends can still load
    /// a pending deletion plan containing this field.
    #[serde(default,rename="agendaRecords",skip_serializing_if="Option::is_none")]
    pub agenda_records: Option<u64>,
    #[serde(default,rename="memberRequestRecords",skip_serializing_if="Option::is_none")]
    pub member_request_records: Option<u64>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RetainedPathKind {
    ProjectWorkspace,
    UserDirectory,
    ManagedWorktree,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RetainedPath {
    pub kind: RetainedPathKind,
    pub path: String,
    pub host_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct DeleteBlocker {
    pub code: BlockerCode,
    pub target: BlockerTarget,
    pub actions: Vec<Remediation>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockerCode {
    ProjectNotArchived,
    MemberNotArchived,
    MemberBusy,
    DelegationOpen,
    MemberProtected,
    MemberDeleteUnsupported,
    MemberReferenced,
    MemberLifecyclePending,
    ProjectProtected,
    ProjectMemoryUnmanaged,
    ProjectStorageOverlap,
    ProjectTaskOpen,
    ProjectActionPending,
    ProjectDeleteInProgress,
    ProjectDeleteAbandoned,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockerTargetKind {
    Project,
    Member,
    Delegation,
    Task,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockerTarget {
    pub kind: BlockerTargetKind,
    pub id: String,
    pub name: String,
    pub host_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Remediation {
    pub code: &'static str,
    pub method: &'static str,
    pub path: String,
    pub body: Value,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectDeleteReceipt {
    pub contract_version: u8,
    pub action_id: AgentActionId,
    pub project_id: ProjectId,
    pub state: DeleteState,
    pub retained_paths: Vec<RetainedPath>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DeleteState {
    Complete,
}

impl ProjectDeletePreview {
    /// The private fence adds identity/revision evidence that cannot be inferred
    /// from inventory totals. The caller builds it in deterministic key order.
    pub fn bind(
        project_id: ProjectId,
        project_revision: u64,
        deletes: Vec<DeleteInventory>,
        members: Vec<DeleteMember>,
        mut retained_paths: Vec<RetainedPath>,
        blockers: Vec<DeleteBlocker>,
        fence: &impl Serialize,
    ) -> serde_json::Result<Self> {
        retained_paths.sort();
        retained_paths.dedup();
        let preview_digest = sha256_bytes(&serde_json::to_vec(&(
            CONTRACT_VERSION,
            &project_id,
            project_revision,
            &deletes,
            &members,
            &retained_paths,
            &blockers,
            fence,
        ))?);
        Ok(Self {
            contract_version: CONTRACT_VERSION,
            project_id,
            project_revision,
            preview_digest,
            deletes,
            members,
            retained_paths,
            blockers,
        })
    }
}
