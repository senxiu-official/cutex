use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(super) const MIB: u64 = 1024 * 1024;
pub(super) const GIB: u64 = 1024 * MIB;
pub(super) const MAX_FILE: u64 = GIB;
pub(super) const BLOCK: u64 = 4 * MIB;
pub(super) const DAY: i64 = 24 * 60 * 60;
pub(super) const MAX_AGE: i64 = 3 * DAY;
pub(super) const DOWNLOAD_TTL: i64 = 15 * 60;
pub(super) const WRITE_TTL: i64 = 5 * 60;
pub(super) const MAX_ACTIVE_IO: usize = 4;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Limits {
    pub host_bytes: u64,
    pub session_bytes: u64,
    pub pending_bytes: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            host_bytes: 20 * GIB,
            session_bytes: 4 * GIB,
            pending_bytes: 4 * GIB,
        }
    }
}

impl Limits {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }

    pub(super) fn fits(self, physical: u64, pending: u64, session: u64, requested: u64) -> bool {
        physical.saturating_add(pending).saturating_add(requested) <= self.host_bytes
            && pending.saturating_add(requested) <= self.pending_bytes
            && session.saturating_add(requested) <= self.session_bytes
    }
}

#[derive(Debug)]
pub(super) enum Fault {
    Invalid,
    TooLarge,
    Missing,
    Gone,
    Conflict,
    ChunkConflict,
    MissingChunks,
    Digest,
    Corrupt,
    Busy,
    Quota,
    Storage(anyhow::Error),
}

impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Invalid => "Invalid transfer request",
            Self::TooLarge => "Object or block exceeds the size limit",
            Self::Missing => "Transfer or resource was not found",
            Self::Gone => "Transfer is no longer available",
            Self::Conflict => "Request conflicts with its original transfer",
            Self::ChunkConflict => "This block was already confirmed with different bytes",
            Self::MissingChunks => "Some blocks have not been confirmed",
            Self::Digest => "Block or object SHA-256 does not match",
            Self::Corrupt => "The file is no longer verifiable",
            Self::Busy => "A transfer slot is not available",
            Self::Quota => "Storage quota or volume headroom is exhausted",
            Self::Storage(error) => return write!(f, "Transfer storage failed: {error}"),
        })
    }
}

impl From<anyhow::Error> for Fault {
    fn from(error: anyhow::Error) -> Self {
        Self::Storage(error)
    }
}

impl From<std::io::Error> for Fault {
    fn from(value: std::io::Error) -> Self {
        if value.kind() == std::io::ErrorKind::StorageFull {
            Self::Quota
        } else {
            Self::Storage(value.into())
        }
    }
}

pub(super) type Result<T> = std::result::Result<T, Fault>;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct Create {
    pub request_id: String,
    pub target: Target,
    pub name: String,
    pub bytes: u64,
    pub media_type: String,
    pub sha256: String,
    #[serde(default, deserialize_with = "deserialize_browser_import", skip_serializing_if = "Option::is_none")]
    pub browser_import: Option<BrowserImport>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct BrowserImport {
    pub guest_id: String,
    pub lease_id: String,
    pub request_id: String,
    pub download_id: String,
}

impl BrowserImport {
    fn valid(&self) -> bool {
        use crate::browser_relay::model::identifier;
        identifier(&self.guest_id)
            && identifier(&self.lease_id)
            && identifier(&self.request_id)
            && self.download_id.len() == 32
            && self.download_id.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }
}

fn deserialize_browser_import<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<BrowserImport>, D::Error> {
    BrowserImport::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub(super) enum Target {
    SessionAttachment {
        #[serde(rename = "sessionId")]
        session_id: String,
    },
}

impl Create {
    pub(super) fn session(&self) -> &str {
        let Target::SessionAttachment { session_id } = &self.target;
        session_id
    }

    pub(super) fn validate(&self) -> Result<()> {
        if self.bytes > MAX_FILE {
            return Err(Fault::TooLarge);
        }
        if !digest(&self.sha256)
            || !bounded_text(&self.request_id, 128)
            || (self.browser_import.is_none() && !bounded_text(&self.name, 255))
            || !bounded_text(self.session(), 128)
            || !bounded_text(&self.media_type, 128)
            || !self.media_type.is_ascii()
        {
            return Err(Fault::Invalid);
        }
        if self.bytes == 0 && self.sha256 != format!("{:x}", Sha256::digest([])) {
            return Err(Fault::Digest);
        }
        if self.browser_import.as_ref().is_some_and(|source| {
            !source.valid()
                || self.name.len() > 255
                || self.name.chars().count() > 200
                || display_name(&self.name) != self.name
        }) {
            return Err(Fault::Invalid);
        }
        Ok(())
    }

    pub(super) fn mime(&self) -> &str {
        if self
            .media_type
            .split_once('/')
            .is_some_and(|(kind, subtype)| {
                [kind, subtype].iter().all(|part| {
                    !part.is_empty()
                        && part
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b".-+".contains(&b))
                })
            })
        {
            &self.media_type
        } else {
            "application/octet-stream"
        }
    }
}

pub(super) fn display_name(name: &str) -> String {
    let mut clean: String = name
        .chars()
        .map(|c| {
            if c.is_control() || "/\\:<>|\"?*".contains(c) {
                '_'
            } else {
                c
            }
        })
        .collect();
    clean = clean.trim_matches([' ', '.']).to_owned();
    let stem = clean
        .split('.')
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    let reserved_port = ["COM", "LPT"].iter().any(|prefix| {
        stem.strip_prefix(prefix).is_some_and(|suffix| {
            matches!(
                suffix,
                "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
    });
    if clean.is_empty() {
        "attachment".into()
    } else if reserved_port || matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL") {
        format!("_{clean}")
    } else {
        clean
    }
}

pub(super) fn bounded_text(value: &str, max: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}

pub(super) fn digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(super) fn id(value: &str) -> bool {
    Uuid::parse_str(value)
        .ok()
        .is_some_and(|id| id.get_version_num() == 4 && id.to_string() == value)
}

pub(super) fn new_id() -> String {
    Uuid::new_v4().to_string()
}

pub(super) fn block_bytes(bytes: u64, index: u64) -> Option<u64> {
    let start = index.checked_mul(BLOCK)?;
    (start < bytes).then(|| (bytes - start).min(BLOCK))
}

pub(super) fn now() -> i64 {
    chrono::Utc::now().timestamp()
}
