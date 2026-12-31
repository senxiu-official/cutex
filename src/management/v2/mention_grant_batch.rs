use super::Failure;
use crate::agent_management::{AgentManagementSnapshot, AgentManagementStore, ProjectId};
use crate::asks::directory::{AgentInfo, Directory};
use crate::mention_grants::{
    batch,
    wire::{self, Agent, BatchItem, Resource, Right},
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;

const LIMIT: usize = 50;
const INVALID: (u16, &str) = (400, "invalidIntent");
const UNAVAILABLE: (u16, &str) = (503, "persistenceUnavailable");
const MISSING: (u16, &str) = (404, "resourceNotFound");
const SNAPSHOT_CHANGED: (u16, &str) = (409, "batchSnapshotChanged");

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Side {
    Recipients,
    Resources,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ProjectSnapshot {
    project_id: String,
    side: Side,
    revision: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IssueRequest {
    action_id: String,
    items: Vec<BatchItem>,
    rights: BTreeSet<Right>,
    expires_at: Option<DateTime<Utc>>,
    project_snapshot: Option<ProjectSnapshot>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PreviewRequest {
    scope: Scope,
    side: Side,
    recipient: Option<Agent>,
    resource: Option<Resource>,
    rights: BTreeSet<Right>,
    expires_at: Option<DateTime<Utc>>,
}

#[derive(Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Scope {
    Project { project_id: String },
}

#[derive(Clone, Copy)]
enum Anchor<'a> {
    Recipient(&'a Agent),
    Resource(&'a Resource),
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PreviewItem {
    #[serde(flatten)]
    item: BatchItem,
    recipient_label: String,
    resource_label: String,
}

fn active<'a>(directory: &'a Directory, id: &str) -> Option<&'a AgentInfo> {
    directory
        .get(id)
        .filter(|agent| agent.agent_enabled && !agent.archived)
}

fn resource_key(resource: &Resource) -> (&str, &str, &str, i64) {
    match resource {
        Resource::Agent { agent } => (&agent.host_id, "agent", &agent.session_id, 0),
        Resource::Artifact {
            host_id,
            artifact_id,
            version,
        } => (host_id, "artifact", artifact_id, *version),
    }
}

fn self_grant(resource: &Resource, recipient: &str) -> bool {
    matches!(resource, Resource::Agent{agent} if agent.session_id == recipient)
}

fn validate_resource(
    directory: &Directory,
    resource: &Resource,
    rights: i64,
) -> Result<String, Failure> {
    match resource {
        Resource::Agent { agent } => {
            if !matches!(rights, 1 | 3 | 5 | 7)
                || !crate::peers::names::full_session_id(&agent.session_id)
            {
                return Err(INVALID.into());
            }
            let target = active(directory, &agent.session_id).ok_or(MISSING)?;
            if rights & 4 != 0
                && crate::personal_assistants::boundaries::is_assistant_session(&agent.session_id)
                    .map_err(|_| UNAVAILABLE)?
            {
                return Err((409, "featureUnsupported").into());
            }
            Ok(target.label())
        }
        Resource::Artifact {
            artifact_id,
            version,
            ..
        } => {
            use crate::artifacts::{store::ArtifactStore, Which};
            if rights != 8 || *version < 1 || !crate::artifacts::is_artifact_id(artifact_id) {
                return Err(INVALID.into());
            }
            let (artifact, version) = ArtifactStore::open_default()
                .and_then(|store| store.version(artifact_id, Which::Version(*version as u64)))
                .map_err(|_| UNAVAILABLE)?
                .ok_or(MISSING)?;
            if artifact.archived_at.is_some() || version.storage != "blob" {
                return Err((409, "featureUnsupported").into());
            }
            Ok(artifact.name)
        }
    }
}

fn expire(expires: Option<DateTime<Utc>>, now: i64) -> Result<Option<i64>, Failure> {
    let expiry = expires.map(|value| value.timestamp_millis());
    if expiry.is_some_and(|ms| ms <= now) {
        return Err(INVALID.into());
    }
    Ok(expiry)
}

struct ProjectPreview<'a> {
    project_id: &'a str,
    host: &'a str,
    anchor: Anchor<'a>,
    rights: &'a BTreeSet<Right>,
    expires_ms: Option<i64>,
}

impl ProjectPreview<'_> {
    fn expand(
        &self,
        roster: &AgentManagementSnapshot,
        directory: &Directory,
    ) -> Result<(ProjectSnapshot, Vec<PreviewItem>), Failure> {
        let id = ProjectId::new(self.project_id.to_owned()).map_err(|_| INVALID)?;
        if !crate::memory::project_is_known(roster, &id) {
            return Err(MISSING.into());
        }
        let member_ids = crate::memory::project_member_session_ids(roster, &id);
        let members = member_ids.iter().filter_map(|id| active(directory, id));
        let local_ref = |agent: &AgentInfo| Agent {
            host_id: self.host.to_owned(),
            session_id: agent.cutex_session_id.clone(),
        };
        let rights = wire::right_mask(self.rights);
        let (side, anchor, items): (_, _, Vec<_>) = match self.anchor {
            Anchor::Resource(resource) => {
                let label = validate_resource(directory, resource, rights)?;
                let items = members
                    .filter(|member| !self_grant(resource, &member.cutex_session_id))
                    .map(|member| PreviewItem {
                        item: BatchItem {
                            recipient: local_ref(member),
                            resource: resource.clone(),
                        },
                        recipient_label: member.label(),
                        resource_label: label.clone(),
                    })
                    .collect();
                (Side::Recipients, json!(resource), items)
            }
            Anchor::Recipient(recipient) => {
                if !matches!(rights, 1 | 3 | 5 | 7)
                    || !crate::peers::names::full_session_id(&recipient.session_id)
                {
                    return Err(INVALID.into());
                }
                let receiver = active(directory, &recipient.session_id).ok_or(MISSING)?;
                let assistants = if rights & 4 != 0 {
                    crate::personal_assistants::project_contacts::bound_sessions()
                        .map_err(|_| UNAVAILABLE)?
                } else {
                    Default::default()
                };
                let items = members
                    .filter(|member| {
                        member.cutex_session_id != recipient.session_id
                            && !assistants.contains(&member.cutex_session_id)
                    })
                    .map(|member| PreviewItem {
                        item: BatchItem {
                            recipient: recipient.clone(),
                            resource: Resource::Agent {
                                agent: local_ref(member),
                            },
                        },
                        recipient_label: receiver.label(),
                        resource_label: member.label(),
                    })
                    .collect();
                (Side::Resources, json!(recipient), items)
            }
        };
        if items.len() > LIMIT {
            let mut failure = Failure::from((409, "batchLimitExceeded"));
            failure.details = json!({"limit":LIMIT,"itemCount":items.len()});
            return Err(failure);
        }
        let selections: Vec<_> = items.iter().map(|row| &row.item).collect();
        let revision = crate::approvals::request_digest(&json!({"projectId":self.project_id,
            "side":side,"anchor":anchor,"rights":self.rights,"expiresMs":self.expires_ms,"items":selections}));
        Ok((
            ProjectSnapshot {
                project_id: self.project_id.to_owned(),
                side,
                revision,
            },
            items,
        ))
    }
}

pub(super) fn preview(body: &[u8], now: i64) -> Result<Value, Failure> {
    let input: PreviewRequest = serde_json::from_slice(body).map_err(|_| INVALID)?;
    let Scope::Project { project_id } = &input.scope;
    let host = crate::peers::pair::host();
    let (anchor, anchor_host) = match (input.side, &input.recipient, &input.resource) {
        (Side::Recipients, None, Some(resource)) => {
            (Anchor::Resource(resource), resource_key(resource).0)
        }
        (Side::Resources, Some(recipient), None) => {
            (Anchor::Recipient(recipient), recipient.host_id.as_str())
        }
        _ => return Err(INVALID.into()),
    };
    if anchor_host != host {
        return Err((400, super::TARGET_HOST_MISMATCH).into());
    }
    let plan = ProjectPreview {
        project_id,
        host: &host,
        anchor,
        rights: &input.rights,
        expires_ms: expire(input.expires_at, now)?,
    };
    let store = AgentManagementStore::open_default().map_err(|_| UNAVAILABLE)?;
    let _fence = store.lock_mutations().map_err(|_| UNAVAILABLE)?;
    let roster = store.directory_snapshot_shared().map_err(|_| UNAVAILABLE)?;
    let directory = Directory::load().map_err(|_| UNAVAILABLE)?;
    let (snapshot, items) = plan.expand(&roster, &directory)?;
    Ok(json!({"projectSnapshot":snapshot,"items":items,"limit":LIMIT}))
}

pub(super) fn issue(mut repository: batch::Repository<'_>, body: &[u8]) -> Result<Value, Failure> {
    let mut input: IssueRequest = serde_json::from_slice(body).map_err(|_| INVALID)?;
    if !(1..=128).contains(&input.action_id.len())
        || input.action_id.chars().any(char::is_control)
        || input.action_id.trim().is_empty()
        || input.items.is_empty()
        || input.items.len() > LIMIT
    {
        return Err(INVALID.into());
    }
    let host = crate::peers::pair::host();
    if input
        .items
        .iter()
        .any(|item| item.recipient.host_id != host || resource_key(&item.resource).0 != host)
    {
        return Err((400, super::TARGET_HOST_MISMATCH).into());
    }
    input.items.sort_unstable_by(|a, b| {
        (&a.recipient.session_id, resource_key(&a.resource))
            .cmp(&(&b.recipient.session_id, resource_key(&b.resource)))
    });
    if input.items.windows(2).any(|pair| pair[0] == pair[1])
        || input.items.iter().any(|item| {
            !crate::peers::names::full_session_id(&item.recipient.session_id)
                || self_grant(&item.resource, &item.recipient.session_id)
        })
    {
        return Err(INVALID.into());
    }
    let digest = crate::approvals::request_digest(&json!(input));
    if let Some(saved) = repository
        .replay(&input.action_id, &digest)
        .map_err(|e| Failure::grant(&e))?
    {
        return Ok(saved);
    }
    let store = AgentManagementStore::open_default().map_err(|_| UNAVAILABLE)?;
    let _fence = store.lock_mutations().map_err(|_| UNAVAILABLE)?;
    if let Some(saved) = repository
        .replay(&input.action_id, &digest)
        .map_err(|e| Failure::grant(&e))?
    {
        return Ok(saved);
    }
    let now = Utc::now().timestamp_millis();
    let expires_ms = expire(input.expires_at, now)?;
    let directory = Directory::load().map_err(|_| UNAVAILABLE)?;
    let rights = wire::right_mask(&input.rights);
    if let Some(expected) = &input.project_snapshot {
        let first = input.items.first().ok_or(INVALID)?;
        let anchor = match expected.side {
            Side::Recipients => Anchor::Resource(&first.resource),
            Side::Resources => Anchor::Recipient(&first.recipient),
        };
        let plan = ProjectPreview {
            project_id: &expected.project_id,
            host: &host,
            anchor,
            rights: &input.rights,
            expires_ms,
        };
        let roster = store.directory_snapshot_shared().map_err(|_| UNAVAILABLE)?;
        let (current, rows) = plan.expand(&roster, &directory).map_err(|failure| {
            if matches!(failure.status, 404 | 409) {
                Failure::from(SNAPSHOT_CHANGED)
            } else {
                failure
            }
        })?;
        if current != *expected
            || input
                .items
                .iter()
                .any(|item| !rows.iter().any(|row| row.item == *item))
        {
            return Err(SNAPSHOT_CHANGED.into());
        }
    } else {
        for item in &input.items {
            if active(&directory, &item.recipient.session_id).is_none() {
                let mut failure = Failure::from(MISSING);
                failure.details = json!({"recipientSessionId":item.recipient.session_id});
                return Err(failure);
            }
            validate_resource(&directory, &item.resource, rights)?;
        }
    }
    repository
        .issue(batch::Issue {
            action: &input.action_id,
            digest: &digest,
            items: &input.items,
            rights,
            now_ms: now,
            expires_ms,
        })
        .map_err(|e| Failure::grant(&e))
}
