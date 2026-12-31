//! Browser task files carry references and verified metadata. Binary data stays
//! in the host's file and artifact transfer services.
use super::{
    auth::AgentContext,
    commands::{Command, Status},
    model::{Registration, RelayError, Result, TabAvailability, TabController},
    results::TabIdentity,
    state::{Device, Lease, Relay, State},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::HashSet, sync::Arc, time::{Duration, Instant}};
use crate::management::v2::file_data::DownloadAccess;

pub const CAPABILITY: &str = "browser-task-files-v1";
pub(crate) const BINARY_CAPABILITY: &str = "file-transfer-binary-v1";
pub(crate) const TRANSFER_DEADLINE: &str = "browser-task-files-transfer-deadline-v1";
pub(crate) const TRANSFER_TIMEOUT: Duration = Duration::from_secs(225);
pub(crate) const TRANSFER_REPLY_MARGIN: Duration = Duration::from_secs(5);
pub(crate) const TRANSFER_BUDGET_HEADER: &str = "x-cutex-browser-file-budget-ms";
pub(crate) const TOOL: &str = "browser_files";
pub(crate) const KIND: &str = "tab.files";
const MAX_BYTES: u64 = 1 << 30;
const MAX_FILES: usize = 8;
const MAX_DOWNLOADS: usize = 32;
const MAX_SELECTION_NAME_BYTES: usize = 255;
const FILE_REF_PATTERN: &str = r"^(cutex:file/[A-Za-z0-9][A-Za-z0-9._-]{0,127}|cutex:artifact/af-[0-9a-f]{32}@[1-9][0-9]{0,19})$";

pub(crate) fn host_supports(features: &[(&str, &str)]) -> bool {
    [CAPABILITY, BINARY_CAPABILITY]
        .into_iter()
        .all(|need| features.iter().any(|(name, _)| *name == need))
}

pub(super) fn host_supports_transfer_deadline() -> bool {
    crate::management::v2::capabilities::MANAGEMENT_FEATURES
        .iter().any(|(name, _)| *name == TRANSFER_DEADLINE)
}

pub(super) fn negotiated(registration: &Registration) -> bool {
    registration.executor == "inApp"
        && registration
            .capabilities
            .iter()
            .any(|cap| cap == CAPABILITY)
}

pub(crate) fn transfers_files(arguments: &Value) -> bool {
    arguments["mode"] == "set" && arguments["checkOnly"] != true
}

pub(super) fn transfer_deadline(registration: &Registration, operation: &Value) -> bool {
    operation["kind"] == KIND && transfers_files(operation)
        && negotiated(registration)
        && registration.capabilities.iter().any(|cap| cap == TRANSFER_DEADLINE)
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Fence {
    page_generation: Option<u64>,
    identity: Option<TabIdentity>,
}

impl Fence {
    pub(super) fn capture(lease: &Lease, device: &Device) -> Result<Self> {
        if let Some(observation) = device
            .tab_observations
            .as_ref()
            .and_then(|(_, tabs)| tabs.get(&lease.view.lease_id))
        {
            if matches!(observation.controller, TabController::Owner) {
                return Err(RelayError::new("owner_paused"));
            }
            match observation.availability {
                TabAvailability::Paused => return Err(RelayError::new("owner_paused")),
                TabAvailability::Unavailable => return Err(RelayError::new("browser_unavailable")),
                _ => {}
            }
            return Ok(Self {
                page_generation: lease.page_generation.max(Some(observation.page_generation)),
                identity: lease.identity.clone(),
            });
        }
        Ok(Self {
            page_generation: lease.page_generation,
            identity: lease.identity.clone(),
        })
    }

    pub(super) fn require_document(self) -> Result<Self> {
        if self.page_generation.is_none() {
            return Err(RelayError::new("stale_ref"));
        }
        Ok(self)
    }

    pub(super) fn covers_refs(&self, lease: &Lease) -> bool {
        self.page_generation == lease.page_generation
    }

    pub(super) fn check(&self, state: &State, request: &Command) -> Result<()> {
        let device = state
            .devices
            .get(&request.target.device_id)
            .filter(|device| {
                device.sender.is_some()
                    && device.generation == request.generation
                    && device.registration.host_id == request.target.host_id
                    && negotiated(&device.registration)
            })
            .ok_or(RelayError::new("stale_connection"))?;
        let lease = request
            .lease_id
            .as_ref()
            .and_then(|id| state.leases.get(id))
            .filter(|lease| {
                lease.view.state == "active"
                    && lease.generation == request.generation
                    && lease.view.target == request.target
                    && lease.view.cutex_session_id == request.authority.agent.session
            })
            .ok_or(RelayError::new("lease_revoked"))?;
        let now = Self::capture(lease, device)?;
        if now.page_generation != self.page_generation || now.identity != self.identity {
            return Err(RelayError::new("stale_ref"));
        }
        Ok(())
    }
}

pub(super) fn check_pause(session: &str) -> Result<()> {
    use crate::asks::pause_admission::{gate_bounded, Gate};
    let store = crate::asks::store::AskStore::open_default()
        .map_err(|_| RelayError::new("browser_unavailable"))?;
    match gate_bounded(&store, session) {
        Ok(Gate::Open) => Ok(()),
        Ok(Gate::Paused) => Err(RelayError::new("owner_paused")),
        Ok(Gate::Deferred) => Err(RelayError::new("busy")),
        Err(_) => Err(RelayError::new("browser_unavailable")),
    }
}

pub(super) fn may_start_download(operation: &Value) -> bool {
    match operation["kind"].as_str() {
        Some("tab.act" | "tab.actBatch" | "tab.navigate") => {
            super::commands::has_side_effects(operation)
        }
        Some(KIND) => operation["mode"] == "set" && operation["checkOnly"] != true,
        _ => false,
    }
}

/// The authenticated data routes have no authority of their own to read task
/// files or import a download. They borrow the original dispatched command.
fn with_transfer_command<T>(
    relay: &Relay,
    device_token_id: Option<&str>,
    request_id: &str,
    lease_id: &str,
    selection_read: bool,
    inspect: impl Fn(&State, &Command) -> Result<T>,
) -> Result<T> {
    let denied = || RelayError::new("permission_denied");
    let find = |state: &State| {
        let lease = state.leases.get(lease_id).ok_or_else(denied)?;
        let device = state
            .devices
            .get(&lease.view.target.device_id)
            .ok_or_else(denied)?;
        let matches_identity = match device_token_id {
            Some(id) => device.identity.id.strip_prefix("client:") == Some(id),
            None => device.identity.id.starts_with("root:"),
        };
        if !matches_identity {
            return Err(denied());
        }
        let mut candidates = state.requests.values().filter(|request| {
            request.request_id == request_id
                && request.lease_id.as_deref() == Some(lease_id)
                && request.target == lease.view.target
                && request.generation == lease.generation
                && request.authority.agent.session == lease.view.cutex_session_id
        });
        let request = candidates.next().ok_or_else(denied)?;
        // Chromium can abort a navigation because the response is a download.
        // The device still has to tie its download event to that navigation.
        let navigation_download = request.operation_kind == "tab.navigate"
            && request.status == Status::OutcomeUnknown
            && request.abort_cause.is_none()
            && request
                .code
                .is_some_and(|error| error.code == "outcome_unknown");
        if candidates.next().is_some()
            || request.purpose != "agent"
            || !request.dispatched
            || !(request.status.sent()
                || request.status == Status::Succeeded
                || navigation_download)
            || !request.status.terminal() && Instant::now() >= request.deadline
        {
            return Err(denied());
        }
        let fence = request.file_fence.as_ref().ok_or_else(denied)?;
        if fence.page_generation.is_none() {
            return Err(RelayError::new("stale_ref"));
        }
        fence.check(state, request)?;
        Ok((
            request.key.clone(),
            device.identity.clone(),
            Arc::clone(&request.authority.current),
            request.authority.agent.session.clone(),
        ))
    };
    let lock = || {
        relay
            .state
            .lock()
            .map_err(|_| RelayError::new("browser_unavailable"))
    };
    let (key, identity, current, session) = {
        let state = lock()?;
        find(&state)?
    };
    identity.check()?;
    if !current() {
        return Err(denied());
    }
    check_pause(&session)?;
    let mut state = lock()?;
    if find(&state)?.0 != key {
        return Err(denied());
    }
    let request = state.requests.get(&key).ok_or_else(denied)?;
    let value = inspect(&state, request)?;
    if selection_read {
        // Each authorized window is activity on the existing lease.
        state.leases.get_mut(lease_id).ok_or_else(denied)?.touched = Instant::now();
    }
    Ok(value)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileAccess {
    Metadata,
    Content,
}

pub(crate) fn authorize_browser_file_read(
    device_token_id: Option<&str>,
    request_id: &str,
    lease_id: &str,
    file_ref: &str,
    access: FileAccess,
) -> Result<Value> {
    let (file, agent) = with_transfer_command(
        super::relay(),
        device_token_id,
        request_id,
        lease_id,
        access == FileAccess::Content,
        |_, request| {
            let denied = || RelayError::new("permission_denied");
            if !request.status.sent()
                || request.operation_kind != KIND
                || request.operation["mode"] != "set"
                || access == FileAccess::Content && request.operation["checkOnly"] == true
            {
                return Err(denied());
            }
            let file = request.operation["files"]
                .as_array()
                .and_then(|files| files.iter().find(|file| file["fileRef"] == file_ref))
                .cloned()
                .ok_or_else(denied)?;
            Ok((file, request.authority.agent.clone()))
        },
    )?;
    if crate::management::v2::file_data::recheck_browser_file(&agent, file_ref)? != file {
        return Err(RelayError::new("file_source_changed"));
    }
    Ok(file)
}

pub(crate) fn authorize_download_transfer(
    device_token_id: Option<&str>,
    session: &str,
    guest: &str,
    lease_id: &str,
    request_id: &str,
    download_id: &str,
) -> Result<AgentContext> {
    super::relay().authorize_browser_download(
        device_token_id,
        session,
        guest,
        lease_id,
        request_id,
        download_id,
    )
}

impl Relay {
    pub(super) fn authorize_browser_download(
        &self,
        device_token_id: Option<&str>,
        session: &str,
        guest: &str,
        lease_id: &str,
        request_id: &str,
        download_id: &str,
    ) -> Result<AgentContext> {
        if !lower_hex(download_id, 32) {
            return Err(RelayError::new("invalid_request"));
        }
        with_transfer_command(
            self,
            device_token_id,
            request_id,
            lease_id,
            false,
            |state, request| {
                if !request.download_input
                    || request.authority.agent.session != session
                    || request.target.guest_id.as_deref() != Some(guest)
                    || state.requests.values().any(|other| {
                        other.dispatched
                            && other.authority.agent.turn == request.authority.agent.turn
                            && other.lease_id.as_deref() == Some(lease_id)
                            && other.cancel_download.as_deref() == Some(download_id)
                    })
                {
                    return Err(RelayError::new("permission_denied"));
                }
                Ok(request.authority.agent.clone())
            },
        )
    }
}

pub(crate) fn argument_schema(title: Value, id: Value) -> Value {
    json!({
        "type":"object", "additionalProperties":false,
        "properties":{
            "title":title, "guestId":id, "mode":{"type":"string","enum":["set","downloads","cancelDownload"]},
            "ref":id, "fileRefs":{"type":"array", "minItems":1, "maxItems":MAX_FILES, "uniqueItems":true,
                "items":{"type":"string", "pattern":FILE_REF_PATTERN}},
            "checkOnly":{"type":"boolean"},
            "downloadId":{"type":"string", "pattern":"^[0-9a-f]{32}$"}
        },
        "required":["title","guestId","mode"],
        "oneOf":[
            {"properties":{"mode":{"type":"string","const":"set"}}, "required":["ref","fileRefs"], "not":{"required":["downloadId"]}},
            {"properties":{"mode":{"type":"string","const":"downloads"}}, "not":{"anyOf":[{"required":["ref"]},{"required":["fileRefs"]},{"required":["checkOnly"]},{"required":["downloadId"]}]}},
            {"properties":{"mode":{"type":"string","const":"cancelDownload"}}, "required":["downloadId"], "not":{"anyOf":[{"required":["ref"]},{"required":["fileRefs"]},{"required":["checkOnly"]}]}}
        ]
    })
}

fn lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn session_ref(value: &str) -> bool {
    value.strip_prefix("cutex:file/").is_some_and(|id| {
        id.len() <= 128
            && id.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    })
}

fn file_ref(value: &str) -> bool {
    session_ref(value)
        || value
            .strip_prefix("cutex:artifact/af-")
            .and_then(|reference| reference.split_once('@'))
            .is_some_and(|(id, version)| {
                lower_hex(id, 32)
                    && !version.starts_with('0')
                    && !version.is_empty()
                    && version.bytes().all(|b| b.is_ascii_digit())
                    && version.parse::<u64>().is_ok()
            })
}

pub(crate) fn canonical_arguments(arguments: &Value) -> bool {
    match arguments["mode"].as_str() {
        Some("set") => arguments["fileRefs"].as_array().is_some_and(|refs| {
            refs.iter()
                .all(|reference| reference.as_str().is_some_and(file_ref))
        }),
        Some("cancelDownload") => arguments["downloadId"]
            .as_str()
            .is_some_and(|id| lower_hex(id, 32)),
        Some("downloads") => true,
        _ => false,
    }
}

fn safe_name(value: &str) -> bool {
    !value.trim().is_empty()
        && value != "."
        && value != ".."
        && value.chars().count() <= 200
        && !value
            .chars()
            .any(|c| c.is_control() || matches!(c, '/' | '\\' | ':'))
}

fn selection_name(name: &str) -> Result<()> {
    if name.len() > MAX_SELECTION_NAME_BYTES {
        return Err(RelayError::new("file_name_too_long"));
    }
    // Match the desktop's portable leaf-name rules before dispatching a selection.
    let stem = name.split('.').next().unwrap_or_default().trim_end_matches(' ');
    let stem = stem.to_ascii_lowercase();
    let device_number = stem.strip_prefix("com").or_else(|| stem.strip_prefix("lpt"));
    let reserved = matches!(stem.as_str(), "con" | "prn" | "aux" | "nul" | "conin$" | "conout$")
        || device_number.is_some_and(|suffix| matches!(suffix, "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"));
    if !safe_name(name)
        || name != name.trim_matches(|c: char| c.is_whitespace() || c == '\u{feff}')
        || name.ends_with('.')
        || name.chars().any(|c| matches!(c, '<' | '>' | '"' | '|' | '?' | '*' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
        || reserved
    {
        return Err(RelayError::new("browser_file_unavailable"));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct File {
    pub file_ref: String,
    pub name: String,
    pub bytes: u64,
    pub sha256: String,
}

impl File {
    fn valid(&self) -> bool {
        file_ref(&self.file_ref)
            && safe_name(&self.name)
            && self.bytes <= MAX_BYTES
            && lower_hex(&self.sha256, 64)
    }
}

pub(super) fn operation(arguments: &Value) -> Value {
    let mut operation = json!({"kind":KIND,"mode":arguments["mode"]});
    for key in ["ref", "fileRefs", "checkOnly", "downloadId"] {
        if let Some(value) = arguments.get(key) {
            operation[key] = value.clone();
        }
    }
    operation
}

pub(super) fn resolve(
    operation: &mut Value,
    mut read: impl FnMut(&str) -> Result<Value>,
) -> Result<()> {
    let refs = operation
        .as_object_mut()
        .and_then(|op| op.remove("fileRefs"))
        .ok_or(RelayError::new("invalid_request"))?;
    let refs = refs
        .as_array()
        .filter(|refs| (1..=MAX_FILES).contains(&refs.len()))
        .ok_or(RelayError::new("invalid_request"))?;
    let mut files = Vec::with_capacity(refs.len());
    let mut total = 0;
    for reference in refs {
        let reference = reference
            .as_str()
            .ok_or(RelayError::new("invalid_request"))?;
        let file: File = serde_json::from_value(read(reference)?)
            .map_err(|_| RelayError::new("browser_file_unavailable"))?;
        if file.file_ref != reference || !file.valid() {
            return Err(RelayError::new("browser_file_unavailable"));
        }
        selection_name(&file.name)?;
        total += file.bytes;
        if total > MAX_BYTES {
            return Err(RelayError::new("browser_file_too_large"));
        }
        files.push(file);
    }
    operation["files"] = json!(files);
    Ok(())
}

pub(super) fn verify_selection(agent: &AgentContext, operation: &Value) -> Result<()> {
    let files = operation["files"]
        .as_array()
        .ok_or(RelayError::new("invalid_request"))?;
    for file in files {
        let name = file["name"].as_str().ok_or(RelayError::new("invalid_request"))?;
        selection_name(name)?;
        let reference = file["fileRef"]
            .as_str()
            .ok_or(RelayError::new("invalid_request"))?;
        if crate::management::v2::file_data::recheck_browser_file(agent, reference)? != *file {
            return Err(RelayError::new("file_source_changed"));
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
enum DownloadState {
    Pending,
    Transferring,
    Completed,
    Cancelled,
    Failed,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum DownloadReason {
    Cancelled,
    Interrupted,
    TransferFailed,
    PermissionDenied,
    LeaseRevoked,
    DeadlineExceeded,
    TooLarge,
    StorageUnavailable,
    InvalidFile,
}

fn present<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Download {
    download_id: String,
    name: String,
    received_bytes: u64,
    state: DownloadState,
    #[serde(default, deserialize_with = "present")]
    file: Option<File>,
    #[serde(rename = "reason", default, deserialize_with = "present")]
    _reason: Option<DownloadReason>,
}

#[derive(Deserialize)]
enum Kind {
    #[serde(rename = "tab.files")]
    Files,
}

#[derive(Deserialize)]
#[serde(tag = "mode", rename_all = "camelCase", deny_unknown_fields)]
enum Response {
    Set {
        kind: Kind,
        multiple: bool,
        count: usize,
        selected: bool,
    },
    Downloads {
        kind: Kind,
        downloads: Vec<Download>,
    },
    CancelDownload {
        kind: Kind,
        downloads: Vec<Download>,
    },
}

pub(super) fn validate_response(
    value: &mut Value,
    operation: &Value,
    verify: impl FnMut(&str, &Value) -> Result<DownloadAccess>,
) -> Result<()> {
    let bad = || RelayError::new("invalid_result");
    if value["mode"] != operation["mode"] {
        return Err(bad());
    }
    match Response::deserialize(&*value).map_err(|_| bad())? {
        Response::Set {
            kind: Kind::Files,
            multiple,
            count,
            selected,
        } => {
            if operation["files"].as_array().map(Vec::len) != Some(count)
                || !(1..=MAX_FILES).contains(&count)
                || !multiple && count > 1
                || selected == (operation["checkOnly"] == true)
            {
                return Err(bad());
            }
        }
        Response::Downloads {
            kind: Kind::Files,
            downloads,
        }
        | Response::CancelDownload {
            kind: Kind::Files,
            downloads,
        } => {
            if downloads.len() > MAX_DOWNLOADS {
                return Err(bad());
            }
            let mut ids = HashSet::new();
            let mut file_refs = HashSet::new();
            let mut cancelled_target = operation["mode"] != "cancelDownload";
            for download in &downloads {
                if !lower_hex(&download.download_id, 32)
                    || !ids.insert(&download.download_id)
                    || !safe_name(&download.name)
                    || download.received_bytes > MAX_BYTES
                    || (download.state == DownloadState::Completed) != download.file.is_some()
                {
                    return Err(bad());
                }
                if operation["downloadId"].as_str() == Some(download.download_id.as_str()) {
                    cancelled_target = matches!(
                        download.state,
                        DownloadState::Completed | DownloadState::Cancelled | DownloadState::Failed
                    );
                }
                if let Some(file) = &download.file {
                    if !file.valid()
                        || !session_ref(&file.file_ref)
                        || !file_refs.insert(&file.file_ref)
                        || file.bytes != download.received_bytes
                        || file.name != download.name
                    {
                        return Err(bad());
                    }
                }
            }
            if !cancelled_target {
                return Err(bad());
            }
            let cancel_target = if operation["mode"] == "cancelDownload" {
                operation["downloadId"].as_str()
            } else {
                None
            };
            project_expired_downloads(value, &downloads, cancel_target, verify)?;
        }
    }
    Ok(())
}

pub(super) fn recheck_downloads(
    value: &mut Value,
    cancel_target: Option<&str>,
    verify: impl FnMut(&str, &Value) -> Result<DownloadAccess>,
) -> Result<()> {
    let bad = || RelayError::new("invalid_result");
    // The command arguments were cleared after settlement. The retained
    // response already passed command-bound validation before projection.
    let downloads = match Response::deserialize(&*value).map_err(|_| bad())? {
        Response::Set { .. } if cancel_target.is_none() => return Ok(()),
        Response::Downloads { downloads, .. } if cancel_target.is_none() => downloads,
        Response::CancelDownload { downloads, .. } if cancel_target.is_some() => downloads,
        _ => return Err(bad()),
    };
    project_expired_downloads(value, &downloads, cancel_target, verify)
}

fn project_expired_downloads(
    value: &mut Value,
    downloads: &[Download],
    cancel_target: Option<&str>,
    mut verify: impl FnMut(&str, &Value) -> Result<DownloadAccess>,
) -> Result<()> {
    let rows = value["downloads"].as_array_mut().ok_or(RelayError::new("invalid_result"))?;
    let mut expired = Vec::new();
    for (index, download) in downloads.iter().enumerate().filter(|(_, row)| row.file.is_some()) {
        if verify(&download.download_id, &rows[index]["file"])? == DownloadAccess::Expired {
            expired.push(index);
        }
    }
    for index in expired.into_iter().rev() {
        let id = &downloads[index].download_id;
        if cancel_target == Some(id.as_str()) {
            // Retain the terminal receipt without exposing the expired file.
            rows[index] = json!({"downloadId": id, "name": "Download", "receivedBytes": 0,
                "state": "failed", "reason": "invalid_file"});
        } else {
            rows.remove(index);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_bus::mcp_browser::{validate_arguments, validate_model_arguments};

    fn metadata(reference: &str, bytes: u64) -> Value {
        json!({"fileRef":reference,"name":"résumé.pdf","sha256":"0".repeat(64),"bytes":bytes})
    }

    #[test]
    fn browser_files_selection_limits_utf8_bytes_without_changing_download_names() {
        let at_limit = "界".repeat(85);
        let over = format!("{at_limit}a");
        assert_eq!(at_limit.len(), 255);
        assert_eq!(over.len(), 256);
        assert!(safe_name(&over));
        let artifact = format!("cutex:artifact/af-{}@1", "a".repeat(32));
        for reference in ["cutex:file/example", artifact.as_str()] {
            let input = json!({"mode":"set","ref":"input","fileRefs":[reference]});
            let file = |name: &str| json!({"fileRef":reference,"bytes":0,"name":name,"sha256":"0".repeat(64)});
            assert!(resolve(&mut operation(&input), |_| Ok(file(&at_limit))).is_ok());
            assert_eq!(resolve(&mut operation(&input), |_| Ok(file(&over))).unwrap_err().code, "file_name_too_long");
            let agent = AgentContext { session: "fixture".into(), runtime: "runtime".into(), thread: "thread".into(),
                generation: 1, turn: "turn".into(), credential_identity: "fixture".into() };
            let frame = json!({"kind":KIND,"mode":"set","ref":"input","files":[file(&over)]});
            assert_eq!(verify_selection(&agent, &frame).unwrap_err().code, "file_name_too_long");
        }
    }

    #[test]
    fn browser_files_selection_admits_only_portable_leaf_names() {
        let reference = "cutex:file/example";
        let input = json!({"mode":"set","ref":"input","fileRefs":[reference]});
        let file = |name: &str| json!({"fileRef":reference,"bytes":0,"name":name,"sha256":"0".repeat(64)});
        for name in ["résumé.pdf", "项目 计划.txt", "COM10.txt", ".gitignore", &"a".repeat(200)] {
            assert!(resolve(&mut operation(&input), |_| Ok(file(name))).is_ok(), "{name:?}");
        }
        for name in ["\u{3000}report.txt", "report.txt\u{00a0}", "\u{feff}report.txt", "report.",
            "report?.txt", "report\u{202e}.txt", "NUL .txt", "conout$.txt", "LPT².txt", &"a".repeat(201)] {
            assert_eq!(resolve(&mut operation(&input), |_| Ok(file(name))).unwrap_err().code,
                "browser_file_unavailable", "{name:?}");
        }
    }

    #[test]
    fn browser_files_reject_model_metadata_paths_unpinned_and_duplicate_refs() {
        let valid = json!({"title":"Attach","guestId":"g","mode":"set","ref":"r1",
            "fileRefs":["cutex:file/example",format!("cutex:artifact/af-{}@3", "a".repeat(32))]});
        for validate in [validate_arguments, validate_model_arguments] {
            assert!(validate(TOOL, &valid).is_ok());
            for unsupported in [
                "/tmp/file".to_owned(),
                "cutex:file/.".to_owned(),
                format!("cutex:file/{}", "a".repeat(129)),
                format!("cutex:artifact/af-{}@latest", "a".repeat(32)),
                format!("cutex:artifact/af-{}@0", "a".repeat(32)),
                format!("cutex:artifact/af-{}@18446744073709551616", "a".repeat(32)),
            ] {
                let mut invalid = valid.clone();
                invalid["fileRefs"] = json!([unsupported]);
                assert!(validate(TOOL, &invalid).is_err(), "{invalid}");
            }
            let mut invalid = valid.clone();
            invalid["files"] = json!([metadata("cutex:file/example", 0)]);
            assert!(validate(TOOL, &invalid).is_err());
            invalid.as_object_mut().unwrap().remove("files");
            invalid["fileRefs"] = json!(["cutex:file/example", "cutex:file/example"]);
            assert!(validate(TOOL, &invalid).is_err());
            invalid["fileRefs"] = json!((0..9)
                .map(|i| format!("cutex:file/f{i}"))
                .collect::<Vec<_>>());
            assert!(validate(TOOL, &invalid).is_err());
            assert!(validate(
                TOOL,
                &json!({"title":"List","guestId":"g","mode":"downloads","checkOnly":false})
            )
            .is_err());
            assert!(validate("browser_act", &json!({"title":"Attach","guestId":"g","actions":[{"kind":"tab.files","mode":"downloads"}]})).is_err());
        }
    }

    #[test]
    fn browser_files_metadata_resolution_checks_total_and_preserves_zero_byte_same_name_files() {
        let input = json!({"title":"Select","guestId":"g","mode":"set","ref":"r1","checkOnly":true,
            "fileRefs":["cutex:file/first","cutex:file/second"]});
        let mut op = operation(&input);
        resolve(&mut op, |reference| {
            Ok(metadata(
                reference,
                if reference.ends_with("first") {
                    MAX_BYTES
                } else {
                    0
                },
            ))
        })
        .unwrap();
        assert_eq!(
            op,
            json!({"kind":KIND,"mode":"set","ref":"r1","checkOnly":true,
            "files":[metadata("cutex:file/first", MAX_BYTES),metadata("cutex:file/second", 0)]})
        );
        assert_eq!(
            resolve(&mut operation(&input), |reference| Ok(metadata(
                reference, MAX_BYTES
            )))
            .unwrap_err()
            .code,
            "browser_file_too_large"
        );
        assert_eq!(
            resolve(&mut operation(&input), |_| Ok(metadata(
                "cutex:file/other",
                0
            )))
            .unwrap_err()
            .code,
            "browser_file_unavailable"
        );
        assert_eq!(
            resolve(&mut operation(&input), |_| Err(RelayError::new(
                "file_unavailable"
            )))
            .unwrap_err()
            .code,
            "file_unavailable"
        );
    }

    #[test]
    fn browser_files_preflight_and_download_response_require_exact_request_and_task_metadata() {
        let mut op = json!({"kind":KIND,"mode":"set","files":[metadata("cutex:file/example", 0)],"checkOnly":true});
        let mut result =
            json!({"kind":KIND,"mode":"set","multiple":false,"count":1,"selected":false});
        validate_response(&mut result, &op, |_, _| panic!("set has no completion")).unwrap();
        result["selected"] = json!(true);
        assert!(validate_response(&mut result, &op, |_, _| unreachable!()).is_err());
        op["checkOnly"] = json!(false);
        validate_response(&mut result, &op, |_, _| unreachable!()).unwrap();
        result["unexpected"] = json!(true);
        assert!(validate_response(&mut result, &op, |_, _| unreachable!()).is_err());

        let id = "a".repeat(32);
        let file = metadata("cutex:file/example", 0);
        let row = json!({"downloadId":id,"name":"résumé.pdf","receivedBytes":0,"state":"completed","file":file});
        let mut result = json!({"kind":KIND,"mode":"downloads","downloads":[row]});
        let op = json!({"kind":KIND,"mode":"downloads"});
        let mut checks = 0;
        validate_response(&mut result, &op, |download, supplied| {
            checks += 1;
            assert_eq!(download, id);
            assert_eq!(*supplied, file);
            Ok(DownloadAccess::Current)
        })
        .unwrap();
        assert_eq!(checks, 1);
        assert_eq!(
            validate_response(&mut result, &op, |_, _| Err(RelayError::new(
                "file_unavailable"
            )))
            .unwrap_err()
            .code,
            "file_unavailable"
        );
        for (field, value) in [
            ("name", json!("../test")),
            ("reason", json!("private path")),
            ("file", Value::Null),
            ("state", json!("pending")),
            ("receivedBytes", json!(MAX_BYTES + 1)),
            ("localPath", json!("/tmp/download")),
        ] {
            result["downloads"][0] = row.clone();
            result["downloads"][0][field] = value;
            assert!(
                validate_response(&mut result, &op, |_, _| panic!("invalid row reached storage"))
                    .is_err()
            );
        }
        result["downloads"] = json!([row, row]);
        assert!(validate_response(&mut result, &op, |_, _| panic!(
            "duplicate download ID reached storage"
        ))
        .is_err());
        result["downloads"] = json!(vec![row; 33]);
        assert!(validate_response(&mut result, &op, |_, _| panic!(
            "oversized list reached storage"
        ))
        .is_err());
        let cancel = json!({"kind":KIND,"mode":"cancelDownload","downloadId":id});
        let mut cancelled = json!({"kind":KIND,"mode":"cancelDownload","downloads":[{
            "downloadId":id,"name":"résumé.pdf","receivedBytes":0,"state":"cancelled","reason":"cancelled"}]});
        validate_response(&mut cancelled, &cancel, |_, _| unreachable!()).unwrap();
        cancelled["downloads"][0]["downloadId"] = json!("b".repeat(32));
        assert!(validate_response(&mut cancelled, &cancel, |_, _| unreachable!()).is_err());
    }

    #[test]
    fn browser_files_b1_expired_entries_preserve_current_results_and_cancel_targets() {
        let expired = "a".repeat(32);
        let current = "b".repeat(32);
        let old_row = json!({"downloadId":expired,"name":"résumé.pdf","receivedBytes":0,
            "state":"completed","file":metadata("cutex:file/original", 0)});
        let new_row = json!({"downloadId":current,"name":"résumé.pdf","receivedBytes":1,
            "state":"completed","file":metadata("cutex:file/current", 1)});
        let verify = |download: &str, _: &Value| {
            Ok(if download == expired { DownloadAccess::Expired } else { DownloadAccess::Current })
        };
        let op = json!({"kind":KIND,"mode":"downloads"});
        let mut value = json!({"kind":KIND,"mode":"downloads","downloads":[old_row,new_row]});
        // Expiry cannot hide a duplicate reference, even if its ID differs.
        let mut duplicate = value.clone();
        duplicate["downloads"][0]["file"] = duplicate["downloads"][1]["file"].clone();
        duplicate["downloads"][0]["receivedBytes"] = json!(1);
        assert!(validate_response(&mut duplicate, &op, |_, _| panic!("duplicate reached storage")).is_err());
        validate_response(&mut value, &op, verify).unwrap();
        assert_eq!(value["downloads"], json!([new_row]));

        let cancel = |id| json!({"kind":KIND,"mode":"cancelDownload","downloadId":id});
        let cancelled = json!({"downloadId":current,"name":"new-download","receivedBytes":0,"state":"cancelled"});
        let mut value = json!({"kind":KIND,"mode":"cancelDownload","downloads":[old_row,cancelled]});
        validate_response(&mut value, &cancel(&current), verify).unwrap();
        assert_eq!(value["downloads"], json!([cancelled]));

        value["downloads"] = json!([old_row,new_row]);
        validate_response(&mut value, &cancel(&expired), verify).unwrap();
        assert_eq!(value["downloads"], json!([
            {"downloadId":expired,"name":"Download","receivedBytes":0,"state":"failed","reason":"invalid_file"},
            new_row
        ]));
    }
}
