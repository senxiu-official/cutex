//! Task files use the browser command's authority, separate from owner drafts.
use super::{
    model::*,
    store::{Attachment, Store, TaskReader, Upload},
    Actor, IoSlot,
};
use crate::artifacts::{
    host::{ArtifactHost, ManagementHost},
    store::ArtifactStore,
    ArtifactSummary, ArtifactVersion, Which,
};
use crate::browser_relay::{
    auth::AgentContext,
    files::{authorize_browser_file_read, authorize_download_transfer, FileAccess},
    model::{identifier, RelayError, Result as RelayResult, Target},
};
use crate::http::server::SimpleHttpRequest;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

pub(crate) const TASK_FILE_READ_PATH: &str = "/v2/task-files/read";
pub(crate) const TASK_FILE_READ_TOOL: &str = "task_file_read";
pub(crate) const TASK_FILE_READ_BODY_LIMIT: usize = 1024;
const MAX_TASK_READ: usize = 8 * 1024;
const REQUEST_HEADER: &str = "x-cutex-browser-request-id";
const LEASE_HEADER: &str = "x-cutex-browser-lease-id";
const FILE_PREFIX: &str = "cutex:file/";
const ARTIFACT_PREFIX: &str = "cutex:artifact/";
const MAX_ARTIFACT_INDICES: usize = 128;
type ArtifactDigests = Arc<Vec<[u8; 32]>>;
static VERIFIED_ARTIFACTS: Mutex<VecDeque<(String, ArtifactDigests)>> = Mutex::new(VecDeque::new());

pub(super) fn task_key(agent: &AgentContext) -> String {
    let binding = json!([
        agent.session,
        agent.runtime,
        agent.thread,
        agent.generation,
        agent.turn,
        agent.credential_identity
    ]);
    format!("{:x}", Sha256::digest(binding.to_string()))
}

pub(super) fn authorize_import(
    actor: &Actor,
    session: &str,
    import: &BrowserImport,
) -> Result<String> {
    actor.revalidate()?;
    if !actor.full_owner {
        return Err(Fault::Missing);
    }
    let agent = authorize_download_transfer(
        actor.device_id(),
        session,
        &import.guest_id,
        &import.lease_id,
        &import.request_id,
        &import.download_id,
    )
    .map_err(|_| Fault::Missing)?;
    if agent.session != session || !identifier(&agent.turn) {
        return Err(Fault::Missing);
    }
    Ok(task_key(&agent))
}

pub(super) fn authorize_upload(store: &Store, actor: &Actor, upload: &Upload) -> Result<()> {
    if !upload.browser_import {
        return Ok(());
    }
    let (import, task) = store.browser_import(&upload.id)?.ok_or(Fault::Missing)?;
    if authorize_import(actor, &upload.session, &import)? != task {
        return Err(Fault::Missing);
    }
    Ok(())
}

fn unavailable() -> RelayError {
    RelayError::new("file_unavailable")
}

fn storage_fault(fault: Fault) -> RelayError {
    match fault {
        Fault::Storage(_) => RelayError::new("file_storage_unavailable"),
        Fault::Busy => RelayError::new("busy"),
        Fault::TooLarge => RelayError::new("file_too_large"),
        Fault::Corrupt | Fault::Digest => RelayError::new("file_digest_mismatch"),
        _ => unavailable(),
    }
}

fn check_task_file_on(
    reader: &TaskReader,
    agent: &AgentContext,
    file_id: &str,
) -> Result<(Attachment, BrowserImport)> {
    if !identifier(&agent.turn) || !id(file_id) {
        return Err(Fault::Missing);
    }
    let file = reader.file(file_id)?;
    if file.session != agent.session || file.removed || !file.available {
        return Err(Fault::Missing);
    }
    let (source, task) = reader.file_browser_import(file_id)?.ok_or(Fault::Missing)?;
    if task != task_key(agent) {
        return Err(Fault::Missing);
    }
    Ok((file, source))
}

fn task_file(
    store: &Store,
    agent: &AgentContext,
    file_id: &str,
) -> Result<(Attachment, BrowserImport)> {
    task_file_on(&store.task_reader()?, agent, file_id)
}

fn task_file_on(
    reader: &TaskReader,
    agent: &AgentContext,
    file_id: &str,
) -> Result<(Attachment, BrowserImport)> {
    let (file, source) = check_task_file_on(reader, agent, file_id)?;
    super::require_epoch(&file.session, &file.epoch, true)?;
    Ok((file, source))
}

fn attachment_metadata(file: &Attachment) -> Value {
    json!({
        "fileRef": format!("{FILE_PREFIX}{}", file.id),
        "name": file.name,
        "bytes": file.bytes,
        "sha256": file.sha,
    })
}

fn parse_pinned(reference: &str) -> Option<(&str, u64)> {
    let (id, value) = reference.strip_prefix(ARTIFACT_PREFIX)?.split_once('@')?;
    if !crate::artifacts::is_artifact_id(id)
        || value.starts_with('0')
        || !value.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let version = value.parse::<i64>().ok().filter(|v| *v > 0)?;
    Some((id, version as u64))
}

fn catalog_version(
    id: &str,
    version: u64,
) -> RelayResult<(ArtifactStore, ArtifactSummary, ArtifactVersion)> {
    let unavailable_store = |_| RelayError::new("file_storage_unavailable");
    let store = ManagementHost.store().map_err(unavailable_store)?;
    let (artifact, version) = store
        .version(id, Which::Version(version))
        .map_err(unavailable_store)?
        .ok_or_else(unavailable)?;
    Ok((store, artifact, version))
}

fn browser_artifact_access(
    agent: &AgentContext,
    artifact: &ArtifactSummary,
    exact: &ArtifactVersion,
) -> RelayResult<()> {
    let caller = crate::artifacts::tools::Caller {
        session: agent.session.clone(),
        project: ManagementHost.session_project(&agent.session),
        ..Default::default()
    };
    let pinned_grant = || {
        exact.storage == "blob"
            && crate::mention_grants::local_root_readable(
                &agent.session,
                &artifact.artifact_id,
                exact.version as i64,
            )
            .unwrap_or(false)
    };
    if caller.may_read(&artifact.scope) || pinned_grant() {
        Ok(())
    } else {
        Err(unavailable())
    }
}

fn artifact_source(
    reference: &str,
    agent: Option<&AgentContext>,
) -> RelayResult<(Value, super::super::artifact_store::raw::Download)> {
    let (id, version) =
        parse_pinned(reference).ok_or_else(|| RelayError::new("invalid_request"))?;
    let (store, artifact, exact) = catalog_version(id, version)?;
    if let Some(agent) = agent {
        browser_artifact_access(agent, &artifact, &exact)?;
    }
    let sha = exact
        .sha256
        .as_deref()
        .filter(|hash| digest(hash))
        .ok_or_else(|| RelayError::new("file_digest_unavailable"))?;
    if exact.bytes > MAX_FILE {
        return Err(RelayError::new("file_too_large"));
    }
    let source = super::super::artifact_store::raw::prepare_version(&store, &artifact, &exact)
        .map_err(|e| match e.code {
            "artifact_source_changed" | "artifact_source_identity_unavailable" => {
                RelayError::new("file_source_changed")
            }
            _ => unavailable(),
        })?;
    // Use the original leaf and the same Windows-safe rules as the attachment store.
    let name: String = display_name(source.browser_name())
        .chars()
        .take(200)
        .collect();
    let name = display_name(&name);
    Ok((
        json!({"fileRef":reference,"name":name,"bytes":exact.bytes,"sha256":sha}),
        source,
    ))
}

fn verify_artifact(
    source: &mut super::super::artifact_store::raw::Download,
    sha: &str,
) -> RelayResult<ArtifactDigests> {
    let digests = Arc::new(
        source
            .browser_block_digests(BLOCK as usize)
            .map_err(|_| RelayError::new("file_source_changed"))?
            .ok_or_else(|| RelayError::new("file_digest_mismatch"))?,
    );
    let mut indices = VERIFIED_ARTIFACTS
        .lock()
        .map_err(|_| RelayError::new("file_storage_unavailable"))?;
    indices.retain(|(key, _)| key != sha);
    if indices.len() >= MAX_ARTIFACT_INDICES {
        indices.pop_front();
    }
    indices.push_back((sha.to_owned(), digests.clone()));
    Ok(digests)
}

fn verify_attachment(store: &Store, file: &Attachment) -> Result<()> {
    let _slot = IoSlot::acquire()?;
    let mut digest = Sha256::new();
    for index in 0..file.bytes.div_ceil(BLOCK) {
        digest.update(store.block(file, index)?.data);
    }
    if format!("{:x}", digest.finalize()) != file.sha {
        return Err(Fault::Digest);
    }
    Ok(())
}

fn resolve(agent: &AgentContext, reference: &str, verify_digest: bool) -> RelayResult<Value> {
    if !identifier(&agent.turn) {
        return Err(RelayError::new("permission_denied"));
    }
    if let Some(file_id) = reference.strip_prefix(FILE_PREFIX) {
        let store = super::store().map_err(storage_fault)?;
        let (file, _) = task_file(&store, agent, file_id).map_err(storage_fault)?;
        if verify_digest {
            verify_attachment(&store, &file).map_err(storage_fault)?;
        }
        return Ok(attachment_metadata(&file));
    }
    super::session_epoch(&agent.session, true).map_err(storage_fault)?;
    let (metadata, mut source) = artifact_source(reference, Some(agent))?;
    if verify_digest {
        let _slot = IoSlot::acquire().map_err(storage_fault)?;
        let sha = metadata["sha256"].as_str().ok_or_else(unavailable)?;
        verify_artifact(&mut source, sha)?;
    }
    Ok(metadata)
}

pub(crate) fn resolve_browser_file(agent: &AgentContext, reference: &str) -> RelayResult<Value> {
    resolve(agent, reference, true)
}

pub(crate) fn recheck_browser_file(agent: &AgentContext, reference: &str) -> RelayResult<Value> {
    resolve(agent, reference, false)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DownloadAccess {
    Current,
    Expired,
}

pub(crate) fn bind_browser_download(
    agent: &AgentContext,
    target: &Target,
    lease_id: &str,
    download_id: &str,
    metadata: &Value,
) -> RelayResult<DownloadAccess> {
    let store = super::store().map_err(storage_fault)?;
    let (file, access) =
        classify_browser_download(&store, agent, target, lease_id, download_id, metadata)?;
    super::require_epoch(&file.session, &file.epoch, true).map_err(storage_fault)?;
    Ok(access)
}

fn classify_browser_download(
    store: &Store,
    agent: &AgentContext,
    target: &Target,
    lease_id: &str,
    download_id: &str,
    metadata: &Value,
) -> RelayResult<(Attachment, DownloadAccess)> {
    let file_id = metadata["fileRef"]
        .as_str()
        .and_then(|value| value.strip_prefix(FILE_PREFIX))
        .filter(|file_id| id(file_id))
        .ok_or_else(unavailable)?;
    let file = store.file(file_id).map_err(storage_fault)?;
    let (source, task) = store
        .file_browser_import(file_id)
        .map_err(storage_fault)?
        .ok_or_else(unavailable)?;
    // Only an exact, previously committed download from this lease can be
    // expired. Keep malformed or fabricated entries separate from expiry.
    if !identifier(&agent.turn)
        || file.session != agent.session
        || source.lease_id != lease_id
        || source.download_id != download_id
        || Some(source.guest_id.as_str()) != target.guest_id.as_deref()
        || attachment_metadata(&file) != *metadata
    {
        return Err(unavailable());
    }
    let access = if file.removed || task != task_key(agent) {
        DownloadAccess::Expired
    } else if file.available {
        DownloadAccess::Current
    } else {
        return Err(unavailable());
    };
    Ok((file, access))
}

pub(super) struct ReadFence<'a> {
    lease: &'a str,
    request: &'a str,
}

pub(super) fn is_artifact_data_request(request: &SimpleHttpRequest) -> bool {
    let path = request.path.split('?').next().unwrap_or_default();
    request.method == "GET"
        && path.starts_with("/v2/artifact-store/")
        && path.ends_with("/content")
        && (request.headers.contains_key(REQUEST_HEADER)
            || request.headers.contains_key(LEASE_HEADER))
}

impl<'a> ReadFence<'a> {
    pub(super) fn from_request(request: &'a SimpleHttpRequest) -> Result<Option<Self>> {
        match (
            request.headers.get(REQUEST_HEADER),
            request.headers.get(LEASE_HEADER),
        ) {
            (None, None) => Ok(None),
            (Some(request), Some(lease)) if identifier(request) && identifier(lease) => {
                Ok(Some(Self { request, lease }))
            }
            _ => Err(Fault::Invalid),
        }
    }

    pub(super) fn download_actor(&self, actor: &Actor) -> String {
        // A scoped lease cannot be used by the same owner without its original headers.
        let key = json!([actor.id, self.lease, self.request]).to_string();
        format!("browser-read:{:x}", Sha256::digest(key))
    }

    fn authorize(&self, actor: &Actor, reference: &str, access: FileAccess) -> Result<Value> {
        actor.revalidate()?;
        if !actor.full_owner {
            return Err(Fault::Missing);
        }
        authorize_browser_file_read(actor.device_id(), self.request, self.lease, reference, access)
            .map_err(|_| Fault::Missing)
    }

    pub(super) fn authorize_attachment(&self, actor: &Actor, file: &Attachment, access: FileAccess) -> Result<()> {
        let reference = format!("{FILE_PREFIX}{}", file.id);
        let pinned = self.authorize(actor, &reference, access)?;
        if file.removed || !file.available || pinned != attachment_metadata(file) {
            return Err(Fault::Missing);
        }
        Ok(())
    }
}

fn artifact_window(
    fence: ReadFence<'_>,
    file_ref: &str,
    offset: u64,
    max_bytes: usize,
) -> Result<Value> {
    let actor = Actor::authenticated()?;
    let pinned = fence.authorize(&actor, file_ref, FileAccess::Content)?;
    let (actual, mut source) = artifact_source(file_ref, None).map_err(|_| Fault::Gone)?;
    if actual != pinned {
        return Err(Fault::Gone);
    }
    let size = actual["bytes"].as_u64().ok_or(Fault::Gone)?;
    if offset > size || max_bytes == 0 || max_bytes as u64 > BLOCK {
        return Err(Fault::Invalid);
    }
    let _slot = IoSlot::acquire()?;
    let sha = actual["sha256"].as_str().ok_or(Fault::Gone)?;
    let cached = VERIFIED_ARTIFACTS
        .lock()
        .map_err(|_| Fault::Busy)?
        .iter()
        .find(|(key, _)| key == sha)
        .map(|(_, digests)| digests.clone());
    let digests = match cached {
        Some(digests) => digests,
        None => verify_artifact(&mut source, sha).map_err(|_| Fault::Gone)?,
    };
    let count = max_bytes.min((size - offset) as usize);
    let bytes = source
        .read_verified_browser_window(&digests, BLOCK as usize, offset, count)
        .map_err(|_| Fault::Gone)?
        .ok_or(Fault::Digest)?;
    if fence.authorize(&actor, file_ref, FileAccess::Content)? != pinned {
        return Err(Fault::Gone);
    }
    let (_, version) = parse_pinned(file_ref).ok_or(Fault::Invalid)?;
    Ok(json!({
        "version": version,
        "offset": offset,
        "totalBytes": size,
        "sha256": actual["sha256"],
        "externalChanged": false,
        "encoding": "base64",
        "content": STANDARD.encode(&bytes),
        "truncated": offset + (bytes.len() as u64) < size,
    }))
}

pub(in crate::management::v2) fn handle_scoped_artifact(
    stream: &mut std::net::TcpStream,
    request: &SimpleHttpRequest,
) -> Option<anyhow::Result<()>> {
    let fence = match ReadFence::from_request(request) {
        Ok(None) => return None,
        Ok(Some(fence)) => fence,
        Err(fault) => return Some(super::write_fault(stream, fault)),
    };
    let read = || -> Result<Value> {
        let (path, query) = request.path.split_once('?').ok_or(Fault::Invalid)?;
        let path = path
            .strip_prefix("/v2/artifact-store/")
            .ok_or(Fault::Invalid)?;
        let parts: Vec<_> = path.split('/').collect();
        let [id, "versions", version, "content"] = parts.as_slice() else {
            return Err(Fault::Invalid);
        };
        if request.method != "GET" || !request.body.is_empty() {
            return Err(Fault::Invalid);
        }
        let file_ref = format!("{ARTIFACT_PREFIX}{id}@{version}");
        parse_pinned(&file_ref).ok_or(Fault::Invalid)?;
        let mut offset = None;
        let mut max_bytes = None;
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            match key.as_ref() {
                "offset" if offset.is_none() => {
                    offset = Some(value.parse().map_err(|_| Fault::Invalid)?)
                }
                "maxBytes" if max_bytes.is_none() => {
                    max_bytes = Some(value.parse().map_err(|_| Fault::Invalid)?)
                }
                _ => return Err(Fault::Invalid),
            }
        }
        artifact_window(
            fence,
            &file_ref,
            offset.ok_or(Fault::Invalid)?,
            max_bytes.ok_or(Fault::Invalid)?,
        )
    };
    Some(match read() {
        Ok(value) => crate::http::server::write_json_response(stream, 200, "OK", &value),
        Err(fault) => super::write_fault(stream, fault),
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TaskRead {
    file_ref: String,
    #[serde(default)]
    offset: u64,
    #[serde(default = "default_task_read_bytes")]
    max_bytes: usize,
}

fn default_task_read_bytes() -> usize {
    MAX_TASK_READ
}

fn read_task_window(
    store: &Store,
    reader: TaskReader,
    file: &Attachment,
    offset: u64,
    maximum: usize,
) -> Result<Vec<u8>> {
    if offset > file.bytes || !(1..=MAX_TASK_READ).contains(&maximum) {
        return Err(Fault::Invalid);
    }
    if offset == file.bytes {
        return Ok(Vec::new());
    }
    let start = (offset % BLOCK) as usize;
    store.task_window(reader, file, offset / BLOCK, start..start + maximum)
}

pub(crate) fn task_file_read_definition() -> Value {
    json!({
        "name": TASK_FILE_READ_TOOL,
        "description": "Read up to 8192 bytes from a completed browser download belonging to the current task. Decode the base64 content and follow nextOffset until it is null.",
        "inputSchema": {
            "type":"object", "additionalProperties":false, "required":["fileRef"],
            "properties": {
                "fileRef":{"type":"string", "pattern":"^cutex:file/[A-Za-z0-9][A-Za-z0-9._-]{0,127}$"},
                "offset":{"type":"integer", "minimum":0, "maximum":MAX_FILE},
                "maxBytes":{"type":"integer", "minimum":1, "maximum":MAX_TASK_READ},
            }
        },
        "annotations": {"readOnlyHint": true}
    })
}

pub(crate) fn handle_task_file_read(
    stream: &mut std::net::TcpStream,
    request: &SimpleHttpRequest,
    context: crate::management::server::ManagementRequestContext,
) -> anyhow::Result<()> {
    let read = || -> RelayResult<Value> {
        if request.method != "POST"
            || request.path != TASK_FILE_READ_PATH
            || request.body.len() > TASK_FILE_READ_BODY_LIMIT
        {
            return Err(RelayError::new("invalid_request"));
        }
        let agent = crate::browser_relay::auth::agent(request, context, true)?;
        if crate::agent_bus::tool_policy::browser_surface(&agent.session).is_none() {
            return Err(RelayError::new("permission_denied"));
        }
        let input: TaskRead = serde_json::from_slice(&request.body)
            .map_err(|_| RelayError::new("invalid_request"))?;
        let file_id = input
            .file_ref
            .strip_prefix(FILE_PREFIX)
            .ok_or_else(|| RelayError::new("invalid_request"))?;
        let slot = IoSlot::acquire().map_err(storage_fault)?;
        let (store, reader) = super::connected_store().map_err(storage_fault)?;
        let (file, _) = task_file_on(&reader, &agent, file_id).map_err(storage_fault)?;
        let bytes =
            read_task_window(&store, reader, &file, input.offset, input.max_bytes).map_err(|fault| {
                match fault {
                    Fault::Invalid => RelayError::new("invalid_request"),
                    fault => storage_fault(fault),
                }
            })?;
        // Only the bounded window remains. Let other transfers use the slot
        // while the live Bus fence is checked again before returning any bytes.
        drop(slot);
        let current = crate::browser_relay::auth::agent(request, context, true)?;
        let (verified, _) = task_file(&store, &current, file_id).map_err(storage_fault)?;
        if attachment_metadata(&verified) != attachment_metadata(&file) {
            return Err(unavailable());
        }
        let after = input.offset + bytes.len() as u64;
        Ok(json!({
            "ok": true,
            "file": attachment_metadata(&file),
            "offset": input.offset,
            "nextOffset": (after < file.bytes).then_some(after),
            "encoding": "base64",
            "content": STANDARD.encode(bytes),
        }))
    };
    let value = read().unwrap_or_else(|error| json!({"ok":false,"code":error.code}));
    crate::http::server::write_json_response(stream, 200, "OK", &value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::HashMap, io::Cursor, path::PathBuf};

    struct Fixture(PathBuf);

    fn check_task_file(
        store: &Store,
        agent: &AgentContext,
        file_id: &str,
    ) -> Result<(Attachment, BrowserImport)> {
        check_task_file_on(&store.task_reader()?, agent, file_id)
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn agent() -> AgentContext {
        AgentContext {
            session: "cutex.a".into(),
            runtime: "runtime".into(),
            thread: "thread".into(),
            generation: 2,
            turn: "turn-1".into(),
            credential_identity: "agent:test".into(),
        }
    }

    fn request(
        agent: &AgentContext,
        bytes: &[u8],
        browser_import: Option<BrowserImport>,
    ) -> Create {
        serde_json::from_value(json!({
            "requestId": "import-1", "target":{"kind":"session-attachment","sessionId":agent.session},
            "name":"literal.txt", "bytes":bytes.len(), "mediaType":"text/plain",
            "sha256":format!("{:x}", Sha256::digest(bytes)),
        })).map(|mut request: Create| {
            request.browser_import = browser_import;
            request
        }).unwrap()
    }

    fn origin() -> BrowserImport {
        BrowserImport {
            guest_id: "guest".into(),
            lease_id: "lease".into(),
            request_id: "click".into(),
            download_id: "a".repeat(32),
        }
    }

    #[test]
    fn browser_files_download_import_bounds_utf8_byte_and_character_counts() {
        let mut create = request(&agent(), b"", Some(origin()));
        create.name = "界".repeat(85);
        assert_eq!(create.name.len(), 255);
        assert!(create.validate().is_ok());
        create.name.push('x');
        assert_eq!(create.name.len(), 256);
        assert!(matches!(create.validate(), Err(Fault::Invalid)));
        create.name = "x".repeat(200);
        assert!(create.validate().is_ok());
        create.name.push('x');
        assert!(matches!(create.validate(), Err(Fault::Invalid)));
    }

    #[test]
    fn browser_files_b1_only_proven_stale_or_removed_downloads_expire() {
        let root =
            Fixture(std::env::temp_dir().join(format!("download-expiry-{}", uuid::Uuid::new_v4())));
        let store = Store::open(&root.0, Limits::default()).unwrap();
        let agent = agent();
        let origin = origin();
        let upload = store
            .create_for(
                "desktop",
                &request(&agent, b"", Some(origin.clone())),
                "epoch",
                10,
                Some(&task_key(&agent)),
            )
            .unwrap();
        let committed = store.commit("desktop", &upload, 11, || Ok(())).unwrap();
        assert!(read_task_window(&store, store.task_reader().unwrap(), &committed, 0, MAX_TASK_READ)
            .unwrap()
            .is_empty());
        let metadata = attachment_metadata(&committed);
        let target = Target {
            host_id: "local".into(),
            device_id: "desktop".into(),
            guest_id: Some(origin.guest_id),
        };
        let check = |agent: &AgentContext,
                     target: &Target,
                     lease_id: &str,
                     download_id: &str,
                     value: &Value| {
            classify_browser_download(&store, agent, target, lease_id, download_id, value)
                .map(|(_, access)| access)
        };
        let check_exact = |agent: &AgentContext, metadata: &Value| {
            check(
                agent,
                &target,
                &origin.lease_id,
                &origin.download_id,
                metadata,
            )
        };
        assert_eq!(check_exact(&agent, &metadata), Ok(DownloadAccess::Current));

        let mut later = agent.clone();
        later.turn = "turn-2".into();
        assert_eq!(check_exact(&later, &metadata), Ok(DownloadAccess::Expired));
        assert!(check_task_file(&store, &later, &committed.id).is_err());
        assert!(check(
            &later,
            &target,
            "other-lease",
            &origin.download_id,
            &metadata
        )
        .is_err());
        assert!(check(
            &later,
            &target,
            &origin.lease_id,
            &"b".repeat(32),
            &metadata
        )
        .is_err());
        let mut other_guest = target.clone();
        other_guest.guest_id = Some("other-guest".into());
        assert!(check(
            &later,
            &other_guest,
            &origin.lease_id,
            &origin.download_id,
            &metadata
        )
        .is_err());
        let mut other_session = later.clone();
        other_session.session = "cutex.other".into();
        assert!(check_exact(&other_session, &metadata).is_err());

        store
            .remove_file("desktop", "delete", &committed, &committed.sha)
            .unwrap();
        assert_eq!(check_exact(&agent, &metadata), Ok(DownloadAccess::Expired));
        assert!(check_task_file(&store, &agent, &committed.id).is_err());
        let mut forged = metadata.clone();
        forged["sha256"] = json!("9".repeat(64));
        assert!(check_exact(&agent, &forged).is_err());
        forged["fileRef"] = json!(format!("{FILE_PREFIX}{}", uuid::Uuid::new_v4()));
        assert!(check_exact(&agent, &forged).is_err());
    }

    #[test]
    fn browser_files_b1_cancel_and_commit_publish_only_the_winning_state() {
        use std::sync::Barrier;

        let root =
            Fixture(std::env::temp_dir().join(format!("download-race-{}", uuid::Uuid::new_v4())));
        let store = Store::open(&root.0, Limits::default()).unwrap();
        let agent = agent();
        let mut create = request(&agent, b"", Some(origin()));
        let task = task_key(&agent);
        let upload = store
            .create_for("desktop", &create, "epoch", 10, Some(&task))
            .unwrap();
        let checked = Barrier::new(2);
        let cancelled = Barrier::new(2);
        std::thread::scope(|scope| {
            let commit = scope.spawn(|| {
                store.commit("desktop", &upload, 11, || {
                    checked.wait();
                    cancelled.wait();
                    Ok(())
                })
            });
            checked.wait();
            let result = store.cancel("desktop", &upload.id);
            cancelled.wait();
            result.unwrap();
            assert!(matches!(commit.join().unwrap(), Err(Fault::Gone)));
        });
        let cancelled = store.upload("desktop", &upload.id).unwrap();
        let cancelled = store.state(&cancelled, 0, 12).unwrap();
        assert_eq!(cancelled["state"], "canceled");
        assert!(cancelled.get("attachment").is_none());

        create.request_id = "commit-wins".into();
        create.browser_import.as_mut().unwrap().download_id = "c".repeat(32);
        let upload = store
            .create_for("desktop", &create, "epoch", 12, Some(&task))
            .unwrap();
        let committed = store.commit("desktop", &upload, 13, || Ok(())).unwrap();
        assert!(matches!(
            store.cancel("desktop", &upload.id),
            Err(Fault::Conflict)
        ));
        assert_eq!(
            check_task_file(&store, &agent, &committed.id).unwrap().0.id,
            committed.id
        );
    }

    #[test]
    fn browser_task_file_commit_is_bound_and_windowed() {
        let root =
            Fixture(std::env::temp_dir().join(format!("task-file-{}", uuid::Uuid::new_v4())));
        let store = Store::open(&root.0, Limits::default()).unwrap();
        let agent = agent();
        let data = [vec![b'a'; BLOCK as usize], b"tail".to_vec()].concat();
        let create = request(&agent, &data, Some(origin()));
        let key = task_key(&agent);
        assert!(matches!(
            store.create("owner", &create, "epoch", 10),
            Err(Fault::Missing)
        ));
        let upload = store
            .create_for("owner", &create, "epoch", 10, Some(&key))
            .unwrap();
        assert!(upload.browser_import);
        assert!(store.file_browser_import(&upload.id).unwrap().is_none());
        assert!(matches!(
            store.commit("owner", &upload, 11, || Ok(())),
            Err(Fault::MissingChunks)
        ));
        for (index, block) in data.chunks(BLOCK as usize).enumerate() {
            let sha = format!("{:x}", Sha256::digest(block));
            store
                .receive(
                    "owner",
                    &upload,
                    index as u64,
                    block.len() as u64,
                    &sha,
                    &mut Cursor::new(block),
                    12,
                    || Ok(()),
                )
                .unwrap();
        }
        assert!(matches!(
            store.commit("owner", &upload, 13, || Err(Fault::Missing)),
            Err(Fault::Missing)
        ));
        let file = store.commit("owner", &upload, 14, || Ok(())).unwrap();
        assert!(
            !file.attached,
            "browser imports do not become owner-shared input attachments"
        );
        let exact = check_task_file(&store, &agent, &file.id).unwrap();
        verify_attachment(&store, &exact.0).unwrap();
        assert_eq!(exact.1, origin());
        assert_eq!(attachment_metadata(&exact.0)["sha256"], create.sha256);
        let read = |offset, maximum| {
            read_task_window(&store, store.task_reader()?, &file, offset, maximum)
        };
        assert_eq!(read(BLOCK - 1, 8).unwrap(), b"a");
        assert_eq!(read(BLOCK, 8).unwrap(), b"tail");
        assert!(read(file.bytes, 1).unwrap().is_empty());
        assert!(matches!(read(file.bytes + 1, 1), Err(Fault::Invalid)));
        assert!(matches!(read(0, MAX_TASK_READ + 1), Err(Fault::Invalid)));

        let mut changed = agent.clone();
        changed.session = "cutex.b".into();
        assert!(matches!(
            check_task_file(&store, &changed, &file.id),
            Err(Fault::Missing)
        ));
        changed = agent.clone();
        changed.turn = "turn-2".into();
        assert!(matches!(
            check_task_file(&store, &changed, &file.id),
            Err(Fault::Missing)
        ));
        changed = agent.clone();
        changed.generation += 1;
        assert!(matches!(
            check_task_file(&store, &changed, &file.id),
            Err(Fault::Missing)
        ));
        changed = agent.clone();
        changed.credential_identity = "rotated".into();
        assert!(matches!(
            check_task_file(&store, &changed, &file.id),
            Err(Fault::Missing)
        ));
        assert!(matches!(
            store.create_for("owner", &create, "epoch", 15, Some(&task_key(&changed))),
            Err(Fault::Missing)
        ));
        assert_eq!(
            store
                .create_for("owner", &create, "epoch", 15, Some(&key))
                .unwrap()
                .id,
            upload.id
        );
        let mut duplicate = create;
        duplicate.request_id = "import-2".into();
        assert!(matches!(
            store.create_for("owner", &duplicate, "epoch", 16, Some(&key)),
            Err(Fault::Conflict)
        ));
        assert!(store
            .remove_file("owner", "remove", &file, &file.sha)
            .is_ok());
        assert!(matches!(
            check_task_file(&store, &agent, &file.id),
            Err(Fault::Missing)
        ));

        let mut legacy = request(&agent, b"", None);
        legacy.request_id = "legacy".into();
        let upload = store.create("owner", &legacy, "epoch", 17).unwrap();
        assert!(!upload.browser_import);
        let draft = store.commit("owner", &upload, 18, || Ok(())).unwrap();
        assert!(matches!(
            check_task_file(&store, &agent, &draft.id),
            Err(Fault::Missing)
        ));
    }

    #[test]
    fn browser_task_file_rechecks_the_whole_part_on_each_window() {
        use super::super::store::TASK_READ_COUNTS;
        use std::io::{Seek, SeekFrom, Write};

        for change in ["overwrite", "truncate", "append"] {
            let root =
                Fixture(std::env::temp_dir().join(format!("task-window-{}", uuid::Uuid::new_v4())));
            let store = Store::open(&root.0, Limits::default()).unwrap();
            let agent = agent();
            let data: Vec<u8> = (0..131_073).map(|i| (i % 251) as u8).collect();
            let upload = store
                .create_for(
                    "owner",
                    &request(&agent, &data, Some(origin())),
                    "epoch",
                    10,
                    Some(&task_key(&agent)),
                )
                .unwrap();
            store
                .receive(
                    "owner",
                    &upload,
                    0,
                    data.len() as u64,
                    &format!("{:x}", Sha256::digest(&data)),
                    &mut Cursor::new(&data),
                    11,
                    || Ok(()),
                )
                .unwrap();
            let file = store.commit("owner", &upload, 12, || Ok(())).unwrap();
            let read = || -> Result<Vec<u8>> {
                let (store, reader) = Store::open_connected(&root.0, Limits::default())?;
                let (current, _) = check_task_file_on(&reader, &agent, &file.id)?;
                let data = read_task_window(&store, reader, &current, 65_535, MAX_TASK_READ)?;
                check_task_file(&store, &agent, &file.id)?;
                Ok(data)
            };
            TASK_READ_COUNTS.with(|counts| counts.take());
            for _ in 0..2 {
                assert_eq!(read().unwrap(), &data[65_535..65_535 + MAX_TASK_READ]);
            }
            let counts = TASK_READ_COUNTS.with(|counts| counts.take());
            assert_eq!(counts.connections, 4);
            assert_eq!(counts.schema_batches, 2);
            assert_eq!(counts.verified_blocks, 2);
            assert_eq!(counts.verified_bytes, 2 * data.len() as u64);
            assert_eq!(counts.max_scratch, 64 * 1024);

            let mut parts = std::fs::read_dir(root.0.join("parts")).unwrap();
            let part = parts.next().unwrap().unwrap().path();
            assert!(parts.next().is_none());
            let mut writer = std::fs::OpenOptions::new().write(true).open(&part).unwrap();
            let modified = writer.metadata().unwrap().modified().unwrap();
            match change {
                "overwrite" => {
                    writer.seek(SeekFrom::End(-1)).unwrap();
                    writer.write_all(&[data[data.len() - 1] ^ 1]).unwrap();
                    writer.set_modified(modified).unwrap();
                    assert_eq!(writer.metadata().unwrap().len(), data.len() as u64);
                    assert_eq!(writer.metadata().unwrap().modified().unwrap(), modified);
                }
                "truncate" => writer.set_len(data.len() as u64 - 1).unwrap(),
                "append" => writer.set_len(data.len() as u64 + 1).unwrap(),
                _ => unreachable!(),
            }
            drop(writer);
            assert!(matches!(read(), Err(Fault::Corrupt)), "{change}");
            assert!(matches!(read(), Err(Fault::Missing)), "{change}");
        }
    }

    #[test]
    fn browser_task_file_reference_and_headers_use_exact_shapes() {
        let id = "af-1234567890abcdef1234567890abcdef";
        let reference = |version| format!("{ARTIFACT_PREFIX}{id}@{version}");
        assert_eq!(parse_pinned(&reference("2")), Some((id, 2)));
        for bad in ["", "0", "01", "latest", "+1", "9223372036854775808", "1/2"] {
            assert!(parse_pinned(&reference(bad)).is_none(), "{bad}");
        }
        let mut request = SimpleHttpRequest {
            method: "GET".into(),
            path: "/v2/file-downloads/t/chunks/0".into(),
            body: Vec::new(),
            headers: HashMap::new(),
        };
        assert!(ReadFence::from_request(&request).unwrap().is_none());
        request.headers.insert(REQUEST_HEADER.into(), "req".into());
        assert!(matches!(
            ReadFence::from_request(&request),
            Err(Fault::Invalid)
        ));
        request.headers.insert(LEASE_HEADER.into(), "lease".into());
        let actor = Actor {
            id: "owner-root".into(),
            full_owner: true,
            owner: true,
            scope: None,
        };
        let fence = ReadFence::from_request(&request).unwrap().unwrap();
        assert_ne!(fence.download_actor(&actor), actor.id);
        assert_ne!(
            fence.download_actor(&actor),
            ReadFence {
                request: "req",
                lease: "other"
            }
            .download_actor(&actor)
        );
        request
            .headers
            .insert(LEASE_HEADER.into(), "lease/1".into());
        assert!(matches!(
            ReadFence::from_request(&request),
            Err(Fault::Invalid)
        ));
    }

    #[test]
    fn browser_task_file_import_validates_shape_without_changing_legacy_encoding() {
        let legacy = request(&agent(), b"", None);
        let mut value = serde_json::to_value(&legacy).unwrap();
        assert!(value.get("browserImport").is_none());
        value["browserImport"] = Value::Null;
        assert!(serde_json::from_value::<Create>(value.clone()).is_err());
        value["browserImport"] = json!(origin());
        value["browserImport"]["other"] = json!("extra");
        assert!(serde_json::from_value::<Create>(value.clone()).is_err());
        value["browserImport"]
            .as_object_mut()
            .unwrap()
            .remove("other");
        value["browserImport"]["downloadId"] = json!("A".repeat(32));
        assert!(matches!(
            serde_json::from_value::<Create>(value.clone())
                .unwrap()
                .validate(),
            Err(Fault::Invalid)
        ));
        value["browserImport"] = json!(origin());
        value["name"] = json!("../outside");
        assert!(matches!(
            serde_json::from_value::<Create>(value.clone())
                .unwrap()
                .validate(),
            Err(Fault::Invalid)
        ));
        value["name"] = json!("文".repeat(85));
        assert!(serde_json::from_value::<Create>(value)
            .unwrap()
            .validate()
            .is_ok());
    }

    #[test]
    fn browser_task_file_http_returns_two_pages_only_to_the_original_turn() {
        use crate::agent_bus::agent_auth::{
            agent_credential, authenticate, BusCaller, BROWSER_FENCE_PATH,
        };
        use crate::app_server::manager::AppServerManagedRuntimeStatus;
        use crate::http::server::{read_simple_http_request, write_json_response};
        use crate::management::v2::file_transfer_http_tests::{
            exchange_with, sessions, transfer_context, PrivateInstance,
        };
        use std::{
            cell::Cell,
            net::TcpListener,
            thread,
            time::{Duration, Instant},
        };

        const SECRET: &str = "synthetic-task-file-bus-secret";
        const SESSION: &str = "cutex.transfer-visible";
        const OTHER_SESSION: &str = "cutex.transfer-denied";
        const THREAD: &str = "test-thread";
        const RUNTIME: &str = "file-reader";
        const GENERATION: u64 = 2;
        const TURN: &str = "origin-turn";
        thread_local! {
            static ACTIVE_TURN: Cell<&'static str> = const { Cell::new(TURN) };
            static SWITCH_AFTER_STATUS: Cell<bool> = const { Cell::new(false) };
        }

        // The transfer limit is process-wide. Saturating it must not affect
        // unrelated transfers in parallel tests.
        if crate::test_support::test_runs_in_private_home(
            "management::v2::file_data::browser::tests::browser_task_file_http_returns_two_pages_only_to_the_original_turn",
        ) {
            return;
        }
        let _lock = crate::config::paths::test_home_env_lock();
        let instance = PrivateInstance::new();
        sessions(&instance);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = crate::config::store::load_codez_config_checked().unwrap();
        config.agent_bus_port = Some(listener.local_addr().unwrap().port());
        config.agent_bus_token = Some(SECRET.into());
        crate::config::store::save_codez_config(&config).unwrap();
        let mut profiles = crate::profiles::model::AccountsStore::default();
        profiles.accounts.push(
            serde_json::from_value(json!({
                "id":"file-profile", "name":"File profile", "browser_tools":true,
            }))
            .unwrap(),
        );
        crate::profiles::store::save_store(&profiles).unwrap();
        let mut records = crate::session::store::load_cutex_session_store().unwrap();
        for session in [SESSION, OTHER_SESSION] {
            let row = records.sessions.get_mut(session).unwrap();
            row.agent_enabled = true;
            row.profile = Some("File profile".into());
        }
        crate::session::store::save_cutex_session_store(&records).unwrap();

        let token = agent_credential(SECRET, RUNTIME, SESSION);
        let bearer = format!("Bearer {token}");
        let agent = AgentContext {
            session: SESSION.into(),
            runtime: RUNTIME.into(),
            thread: THREAD.into(),
            generation: GENERATION,
            turn: TURN.into(),
            credential_identity: format!("agent:{:x}", Sha256::digest(&bearer)),
        };
        let data = b"hello";
        let store = super::super::store().unwrap();
        let upload = store
            .create_for(
                "synthetic-desktop",
                &request(&agent, data, Some(origin())),
                &super::super::session_epoch(SESSION, true).unwrap(),
                10,
                Some(&task_key(&agent)),
            )
            .unwrap();
        store
            .receive(
                "synthetic-desktop",
                &upload,
                0,
                5,
                &format!("{:x}", Sha256::digest(data)),
                &mut Cursor::new(data),
                11,
                || Ok(()),
            )
            .unwrap();
        let file = store
            .commit("synthetic-desktop", &upload, 12, || Ok(()))
            .unwrap();

        // The loopback fixture stands in for a live Bus observation. The
        // Management dispatcher authenticates the original cxa1 itself.
        listener.set_nonblocking(true).unwrap();
        let _other_transfers: Vec<_> = (1..MAX_ACTIVE_IO)
            .map(|_| IoSlot::acquire().unwrap())
            .collect();
        let bus = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(15);
            let mut calls = 0;
            while calls < 9 && Instant::now() < deadline {
                let mut stream = match listener.accept() {
                    Ok((stream, _)) => stream,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(e) => panic!("fixture accept: {e}"),
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                let req = read_simple_http_request(&mut stream).unwrap();
                assert_eq!(
                    (req.method.as_str(), req.path.as_str()),
                    ("POST", BROWSER_FENCE_PATH)
                );
                assert_eq!(req.body, b"{}");
                if matches!(calls, 1 | 3 | 5) {
                    // Before replying to each post-read fence, a different
                    // transfer must be able to claim the last slot.
                    let _transfer = IoSlot::acquire().expect("task window still owns the slot");
                    assert!(matches!(IoSlot::acquire(), Err(Fault::Busy)));
                }
                let BusCaller::Agent(principal) = authenticate(&req.headers, Some(SECRET)).unwrap()
                else {
                    panic!("fixture expected the browser's agent credential");
                };
                write_json_response(&mut stream, 200, "OK", &json!({
                    "cutexSessionId":principal.cutex_session_id, "runtimeAgentId":principal.runtime_agent_id,
                    "threadId":THREAD, "runtimeGeneration":GENERATION,
                })).unwrap();
                calls += 1;
            }
            calls
        });
        let mut context = transfer_context();
        context.load_runtime_status = |session| {
            let turn = ACTIVE_TURN.with(Cell::get);
            if SWITCH_AFTER_STATUS.with(|switch| switch.replace(false)) {
                ACTIVE_TURN.with(|active| active.set("next-turn"));
            }
            Ok(Some(AppServerManagedRuntimeStatus {
                cutex_session_id: session.into(),
                thread_id: THREAD.into(),
                runtime_generation: GENERATION,
                connected: true,
                active_turn_id: Some(turn.into()),
                claude_diagnostics: None,
                background_work: None,
                active_turn_observed_at: None,
                thread_status: None,
                thread_status_observed_at: None,
                thread_settings: None,
                thread_settings_source: None,
                thread_settings_complete: false,
                thread_settings_observed_at: None,
                runtime_workspace_roots: None,
                instruction_sources: None,
                resume_snapshot_observed_at: None,
                same_service_context_v1: false,
                work: Default::default(),
                event_method_counts: Default::default(),
                initialized_user_agent: None,
                last_event_at: None,
                last_error: None,
            }))
        };
        let read = |token: &str, runtime, offset| {
            let arguments =
                json!({"fileRef":format!("{FILE_PREFIX}{}",file.id),"maxBytes":3,"offset":offset});
            let headers = format!("X-Cutex-Agent-Id: {runtime}\r\nX-Cutex-Mcp-Thread-Id: {THREAD}\r\nX-Cutex-Mcp-Generation: {GENERATION}\r\n");
            let (status, _, body) = exchange_with(
                context,
                "POST",
                TASK_FILE_READ_PATH,
                Some(token),
                serde_json::to_vec(&arguments).unwrap(),
                "application/json",
                &headers,
            );
            assert_eq!(status, 200);
            serde_json::from_slice::<Value>(&body).unwrap()
        };
        let first = read(&token, RUNTIME, 0);
        assert_eq!(first["ok"], true, "{first}");
        assert_eq!(first["nextOffset"], 3);
        assert_eq!(
            STANDARD.decode(first["content"].as_str().unwrap()).unwrap(),
            b"hel"
        );
        let last = read(&token, RUNTIME, 3);
        assert_eq!(last["ok"], true, "{last}");
        assert!(last["nextOffset"].is_null());
        assert_eq!(
            STANDARD.decode(last["content"].as_str().unwrap()).unwrap(),
            b"lo"
        );
        // A turn change between the two checks must suppress the bytes,
        // even though the task no longer owns an I/O slot at revalidation.
        SWITCH_AFTER_STATUS.with(|switch| switch.set(true));
        assert_eq!(
            read(&token, RUNTIME, 0),
            json!({"ok":false,"code":"file_unavailable"})
        );
        assert_eq!(ACTIVE_TURN.with(Cell::get), "next-turn");
        assert_eq!(
            read(&token, RUNTIME, 0),
            json!({"ok":false,"code":"file_unavailable"})
        );
        ACTIVE_TURN.with(|active| active.set(TURN));
        let other = agent_credential(SECRET, "other-reader", OTHER_SESSION);
        assert_eq!(
            read(&other, "other-reader", 0),
            json!({"ok":false,"code":"file_unavailable"})
        );
        let _last = IoSlot::acquire().unwrap();
        assert_eq!(read(&token, RUNTIME, 0), json!({"ok":false,"code":"busy"}));
        assert_eq!(bus.join().unwrap(), 9);
    }
}
