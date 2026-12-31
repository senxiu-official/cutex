//! Versioned transfer identities on an authenticated peer connection.
use super::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
pub(crate) mod staging;

pub(crate) const FEATURE: &str = "owner-image-forward.v2";
pub(crate) const CHUNK_ROUTE: &str = "/peer/v1/owner-images/chunk";
pub(crate) const DIRECTOR_CHUNK_ROUTE: &str = "/peer/v1/owner-images/director-chunk";
pub(crate) const CHUNK_BYTES: usize = 64 * 1024;
pub(crate) const STAGING_BYTES: u64 = 128 * 1024 * 1024;
const IMAGE_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Image {
    pub attachment_ref: String,
    pub source_owner_session_id: String,
    pub source_owner_message_id: String,
    pub mime: String,
    pub size: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_grant: Option<ArtifactGrant>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ArtifactGrant {
    pub(crate) host_id: String,
    pub(crate) artifact_id: String,
    pub(crate) version: i64,
    pub(crate) grant_id: String,
}

impl ArtifactGrant {
    pub(crate) fn verify_recipient(&self, recipient: &str) -> anyhow::Result<()> {
        anyhow::ensure!(
            crate::mention_grants::communication_attachment_readable(
                recipient,
                &self.host_id,
                &self.artifact_id,
                self.version,
                &self.grant_id
            )?,
            "attachmentForwardDenied"
        );
        Ok(())
    }

    pub(crate) fn verify_source_bytes(
        &self,
        source_host: &str,
        expected_size: u64,
        expected_sha256: &str,
    ) -> anyhow::Result<()> {
        use crate::artifacts::{read, store::ArtifactStore, Which};
        use anyhow::{ensure, Context};
        ensure!(
            self.host_id == source_host && self.version > 0 && expected_size <= IMAGE_BYTES,
            "attachmentForwardDenied"
        );
        let store = ArtifactStore::open_default()?;
        let (artifact, version) = store
            .version(&self.artifact_id, Which::Version(self.version as u64))?
            .context("attachmentForwardDenied")?;
        ensure!(version.bytes == expected_size, "attachmentForwardDenied");
        let path = read::locate(&store, &version, &artifact.scope)
            .path
            .context("attachmentForwardDenied")?;
        let (bytes, size) = read::window_for_version(&path, 0, expected_size as usize, &version, &artifact.scope)?;
        ensure!(
            size == expected_size && crate::asks::sha256_hex(&bytes) == expected_sha256,
            "attachmentForwardDenied"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum Authority {
    DirectorMember {
        project_host_id: String,
        project_id: String,
        seat_epoch: u64,
    },
    AssistantDirector {
        assistant_id: String,
        project_host_id: String,
        project_id: String,
        seat_epoch: u64,
        grant_revision: u64,
    },
    AssistantContact {
        assistant_id: String,
        recipient_assistant_id: String,
        grant_revision: u64,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Route {
    Delegate,
    Tell,
    PaCommunication,
    PaDirectorRequest,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Manifest {
    pub version: u8,
    pub pair_epoch: String,
    pub source_host_id: String,
    pub target_host_id: String,
    pub action_id: String,
    pub route_kind: Route,
    pub delivery_id: String,
    pub delivery_mode: crate::agent_bus::delivery::AgentDeliveryMode,
    pub sender_session_id: String,
    pub recipient_session_id: String,
    pub authority: Authority,
    pub images: Vec<Image>,
}

fn id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

impl Manifest {
    /// Validate wire structure and pairing. Route-specific authorization
    /// still runs against the authoritative roster and communication grant.
    pub(crate) fn validate(&self, peer: &str, local: &str, epoch: &str) -> Result<u64> {
        let invalid = || Error::new("invalid_image_manifest", 400);
        if self.version != 2
            || self.source_host_id != peer
            || self.target_host_id != local
            || self.pair_epoch != epoch
            || peer == local
        {
            return Err(Error::new("attachmentForwardDenied", 403));
        }
        if ![
            peer,
            local,
            epoch,
            &self.action_id,
            &self.delivery_id,
            &self.sender_session_id,
            &self.recipient_session_id,
        ]
        .into_iter()
        .all(id)
            || !(1..=8).contains(&self.images.len())
        {
            return Err(invalid());
        }
        if matches!(self.authority, Authority::DirectorMember { .. }) {
            return Err(Error::new("attachmentForwardDenied", 403));
        }
        let valid_route = match (&self.route_kind, &self.authority) {
            (
                _,
                Authority::AssistantDirector {
                    assistant_id,
                    project_host_id,
                    project_id,
                    seat_epoch,
                    grant_revision,
                },
            ) => {
                project_host_id == local
                    && id(assistant_id)
                    && id(project_id)
                    && *seat_epoch > 0
                    && *grant_revision > 0
            }
            (
                Route::PaCommunication,
                Authority::AssistantContact {
                    assistant_id,
                    recipient_assistant_id,
                    grant_revision: _,
                },
            ) => id(assistant_id) && id(recipient_assistant_id),
            _ => false,
        };
        if !valid_route {
            return Err(invalid());
        }
        let mut seen = BTreeSet::new();
        let mut total = 0;
        for image in &self.images {
            match (&self.authority, &image.artifact_grant) {
                (Authority::AssistantContact { .. }, Some(g))
                    if id(&g.host_id)
                        && crate::artifacts::is_artifact_id(&g.artifact_id)
                        && g.version > 0
                        && id(&g.grant_id) =>
                {
                    ()
                }
                (Authority::AssistantDirector { .. }, None) => (),
                _ => return Err(Error::new("attachmentForwardDenied", 403)),
            }
            let uuid = image
                .attachment_ref
                .strip_prefix("cutex:attachment/")
                .ok_or_else(invalid)?;
            if !uuid::Uuid::parse_str(uuid).is_ok_and(|v| v.to_string() == uuid)
                || !seen.insert(uuid)
                || image.source_owner_session_id != self.sender_session_id
                || !id(&image.source_owner_message_id)
                || !(1..=IMAGE_BYTES).contains(&image.size)
                || !matches!(
                    image.mime.as_str(),
                    "image/png" | "image/jpeg" | "image/gif" | "image/webp"
                )
                || image.sha256.len() != 64
                || !image
                    .sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(invalid());
            }
            total += image.size;
        }
        Ok(total)
    }

    pub(crate) fn digest(&self) -> Result<String> {
        let mut canonical = b"cutex:owner-image-forward:v2\0".to_vec();
        serde_json::to_writer(&mut canonical, self)
            .map_err(|_| Error::new("invalid_image_manifest", 400))?;
        Ok(crate::asks::sha256_hex(&canonical))
    }
}
