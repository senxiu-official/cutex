//! Host-local binary object transfers. The authenticated Management listener
//! hands us chunk headers before reading the request body.
mod model;
mod parts;
mod store;
mod browser;
#[cfg(test)]
mod tests;

use crate::{
    browser_relay::files::FileAccess,
    http::server::{self, KeepAlive, SimpleHttpRequest},
    management::{
        client_tokens::DeviceScope,
        listeners,
        users::{Principal, Scope},
    },
};
pub use model::Limits;
pub(crate) use browser::{
    bind_browser_download, handle_task_file_read, recheck_browser_file, resolve_browser_file,
    task_file_read_definition, DownloadAccess, TASK_FILE_READ_BODY_LIMIT, TASK_FILE_READ_PATH,
    TASK_FILE_READ_TOOL,
};
pub(super) use browser::handle_scoped_artifact;
use model::*;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    io::{Cursor, Read, Write},
    net::TcpStream,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc::{sync_channel, SyncSender},
        Once,
    },
    time::Duration,
};
use store::{Attachment, Store};

const TRANSFERS: &str = "/v2/file-transfers";
const DOWNLOADS: &str = "/v2/file-downloads";
const USAGE: &str = "/v2/file-attachments/usage";
const CONTROL_LIMIT: usize = 32 * 1024;

#[derive(Clone, Copy)]
enum Route<'a> {
    Create,
    Status(&'a str),
    Upload(&'a str, u64),
    Commit(&'a str),
    Cancel(&'a str),
    Usage,
    Lease,
    Download(&'a str, u64),
    File(&'a str, &'a str),
    Remove(&'a str, &'a str),
}

fn route<'a>(method: &str, path: &'a str) -> Option<Route<'a>> {
    let path = path.split_once('?').map_or(path, |(head, _)| head);
    if path == TRANSFERS && method == "POST" {
        return Some(Route::Create);
    }
    if path == DOWNLOADS && method == "POST" {
        return Some(Route::Lease);
    }
    if path == USAGE && method == "GET" {
        return Some(Route::Usage);
    }
    let mut segments = path.strip_prefix("/v2/")?.split('/');
    let root = segments.next()?;
    let first = segments.next()?;
    if first.is_empty() {
        return None;
    }
    let middle = segments.next();
    let last = segments.next();
    if segments.next().is_some() {
        return None;
    }
    match (method, root, middle, last) {
        ("GET", "file-transfers", None, None) if id(first) => Some(Route::Status(first)),
        ("POST", "file-transfers", Some("commit"), None) if id(first) => Some(Route::Commit(first)),
        ("DELETE", "file-transfers", None, None) if id(first) => Some(Route::Cancel(first)),
        ("PUT", "file-transfers", Some("chunks"), Some(index)) if id(first) => {
            Some(Route::Upload(first, index.parse().ok()?))
        }
        ("GET", "file-downloads", Some("chunks"), Some(index)) if id(first) => {
            Some(Route::Download(first, index.parse().ok()?))
        }
        ("GET", "sessions", Some("file-attachments"), Some(file)) if id(file) => {
            Some(Route::File(first, file))
        }
        ("DELETE", "sessions", Some("file-attachments"), Some(file)) if id(file) => {
            Some(Route::Remove(first, file))
        }
        _ => None,
    }
}

pub(crate) fn is_path(path: &str) -> bool {
    path == TRANSFERS
        || path == DOWNLOADS
        || path == USAGE
        || path.starts_with("/v2/file-transfers/")
        || path.starts_with("/v2/file-downloads/")
        || path
            .strip_prefix("/v2/sessions/")
            .and_then(|rest| rest.split_once('/'))
            .is_some_and(|(_, tail)| tail.starts_with("file-attachments/"))
}

pub(crate) fn is_upload(request: &SimpleHttpRequest) -> bool {
    matches!(
        route(&request.method, &request.path),
        Some(Route::Upload(..))
    )
}

pub(crate) fn is_read(method: &str, path: &str) -> bool {
    matches!(
        route(method, path),
        Some(Route::Usage | Route::Lease | Route::Download(..) | Route::File(..))
    )
}

pub(crate) fn is_data_work(request: &SimpleHttpRequest) -> bool {
    (request.method == "POST" && request.path == TASK_FILE_READ_PATH)
        || browser::is_artifact_data_request(request)
        || matches!(
        route(&request.method, &request.path),
        Some(Route::Usage | Route::Upload(..) | Route::Download(..) | Route::Commit(..))
        )
}

pub(crate) fn body_limit() -> usize {
    CONTROL_LIMIT
}

#[derive(Debug)]
pub(crate) struct IncomingChunk {
    pub length: usize,
    pub strict_framing: bool,
    pub header_bytes: usize,
    pub prefix: Vec<u8>,
}

fn root() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?
        .join("file-transfers")
        .join("v1"))
}

fn store() -> Result<Store> {
    connected_store().map(|(store, _)| store)
}

fn connected_store() -> Result<(Store, store::TaskReader)> {
    let limits = crate::config::store::load_codez_config().file_transfer_limits;
    Store::open_connected(&root()?, limits)
}

pub(super) fn advertised_limits() -> Value {
    let limits = crate::config::store::load_codez_config().file_transfer_limits;
    json!({"maxFileBytes":MAX_FILE,"blockBytes":BLOCK,"controlBodyBytes":CONTROL_LIMIT,
        "hostBytes":limits.host_bytes,"sessionBytes":limits.session_bytes,"pendingBytes":limits.pending_bytes})
}

struct Actor {
    id: String,
    full_owner: bool,
    owner: bool,
    scope: Option<Scope>,
}

impl Actor {
    fn authenticated() -> Result<Self> {
        let Some(token) = listeners::current_client_token() else {
            return Ok(Self {
                id: "owner-root".into(),
                full_owner: true,
                owner: true,
                scope: None,
            });
        };
        let (owner, scope) = match token.principal {
            Principal::Owner => (true, None),
            Principal::User { ref grant, .. } => (false, Some(Scope::load(grant)?)),
            Principal::Pending => return Err(Fault::Missing),
        };
        Ok(Self {
            id: format!("device:{}", token.token_id),
            full_owner: owner && token.scope == DeviceScope::Full,
            owner,
            scope,
        })
    }

    fn can_read(&self, attachment: &Attachment) -> bool {
        self.full_owner
            || (attachment.attached
                && (self.owner
                    || self
                        .scope
                        .as_ref()
                        .is_some_and(|scope| scope.sees_session(&attachment.session))))
    }

    fn revalidate(&self) -> Result<()> {
        if listeners::current_client_token().map(|token| token.try_valid_uncached())
            .transpose().map_err(Fault::Storage)? == Some(false) {
            return Err(Fault::Missing);
        }
        Ok(())
    }

    fn device_id(&self) -> Option<&str> {
        self.id.strip_prefix("device:")
    }
}

fn session_epoch(id: &str, active: bool) -> Result<String> {
    let row = crate::session::store::shared_session_row(id)?.ok_or(Fault::Missing)?;
    if !crate::runtime::lifecycle::cutex_session_host_is_local(
        &row.host_id,
        &crate::platform::host::current_host_name(),
    ) || (active
        && (row.is_retired()
            || row.archive_state != crate::session::model::CutexSessionArchiveState::Active))
    {
        return Err(Fault::Missing);
    }
    // The session store preserves created_at for a row's entire lifetime.
    // Recreating the same ID after deletion must establish a new epoch.
    Ok(row.created_at.clone())
}

fn require_epoch(session: &str, expected: &str, active: bool) -> Result<()> {
    if session_epoch(session, active)? != expected {
        return Err(Fault::Missing);
    }
    Ok(())
}

fn authorize_read(actor: &Actor, file: &Attachment) -> Result<()> {
    if !actor.can_read(file) {
        return Err(Fault::Missing);
    }
    actor.revalidate()?;
    require_epoch(&file.session, &file.epoch, false)
}

struct IoSlot;
static ACTIVE_IO: AtomicUsize = AtomicUsize::new(0);
impl IoSlot {
    fn acquire() -> Result<Self> {
        ACTIVE_IO
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                (current < MAX_ACTIVE_IO).then_some(current + 1)
            })
            .map_err(|_| Fault::Busy)?;
        Ok(Self)
    }
}
impl Drop for IoSlot {
    fn drop(&mut self) {
        ACTIVE_IO.fetch_sub(1, Ordering::Release);
    }
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
enum ReadTarget {
    SessionAttachment {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(rename = "fileId")]
        file_id: String,
    },
    ArtifactVersion {
        #[serde(rename = "artifactId")]
        artifact_id: String,
        version: u64,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DownloadRequest {
    request_id: String,
    target: ReadTarget,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RemoveRequest {
    request_id: String,
    sha256: String,
    confirmation: String,
}

fn parse<T: for<'a> Deserialize<'a>>(request: &SimpleHttpRequest) -> Result<T> {
    serde_json::from_slice(&request.body).map_err(|_| Fault::Invalid)
}

pub(crate) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    root_authenticated: bool,
    incoming: Option<IncomingChunk>,
) -> anyhow::Result<()> {
    if !root_authenticated {
        return super::server::write_v2_error(
            stream,
            401,
            "Unauthorized",
            "unauthorized",
            "valid Management authentication is required",
            false,
            json!({}),
        );
    }
    let Some(route) = route(&request.method, &request.path) else {
        return write_fault(stream, Fault::Missing);
    };
    let actor = match Actor::authenticated() {
        Ok(actor) => actor,
        Err(error) => return write_fault(stream, error),
    };
    if !actor.full_owner && !is_read(&request.method, &request.path) {
        return super::server::write_v2_error(
            stream,
            403,
            "Forbidden",
            "owner_required",
            "this transfer requires the owner with full device scope",
            false,
            json!({}),
        );
    }
    let result = execute(stream, request, route, &actor, incoming);
    match result {
        Ok(Some((status, body))) => server::write_json_response(
            stream,
            status,
            super::server::http_reason_for(status),
            &body,
        ),
        Ok(None) => Ok(()),
        Err(error) => write_fault(stream, error),
    }
}

fn execute(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    route: Route<'_>,
    actor: &Actor,
    incoming: Option<IncomingChunk>,
) -> Result<Option<(u16, Value)>> {
    let browser_read = browser::ReadFence::from_request(request)?;
    if browser_read.is_some() && !matches!(route, Route::File(..) | Route::Lease | Route::Download(..)) {
        return Err(Fault::Invalid);
    }
    let store = store()?;
    let at = now();
    let result = match route {
        Route::Create => {
            let input: Create = parse(request)?;
            input.validate()?;
            let epoch = session_epoch(input.session(), true)?;
            let upload = match &input.browser_import {
                Some(import) => {
                    let task = browser::authorize_import(actor, input.session(), import)?;
                    store.create_for(&actor.id, &input, &epoch, at, Some(&task))?
                }
                None => store.create(&actor.id, &input, &epoch, at)?,
            };
            (201, store.state(&upload, 0, at)?)
        }
        Route::Status(id) => {
            let upload = store.upload(&actor.id, id)?;
            require_epoch(&upload.session, &upload.epoch, false)?;
            browser::authorize_upload(&store, actor, &upload)?;
            let cursor = cursor(&request.path)?;
            (200, store.state(&upload, cursor, at)?)
        }
        Route::Upload(id, index) => {
            let upload = store.upload(&actor.id, id)?;
            require_epoch(&upload.session, &upload.epoch, true)?;
            browser::authorize_upload(&store, actor, &upload)?;
            let incoming = incoming.ok_or(Fault::Invalid)?;
            let received = receive(stream, request, &store, actor, &upload, index, incoming, at)?;
            (
                200,
                json!({"transferId":id,"index":index,"confirmedBytes":received}),
            )
        }
        Route::Commit(id) => {
            let _io = IoSlot::acquire()?;
            let upload = store.upload(&actor.id, id)?;
            require_epoch(&upload.session, &upload.epoch, true)?;
            browser::authorize_upload(&store, actor, &upload)?;
            let file = store.commit(&actor.id, &upload, at, || {
                actor.revalidate()?;
                require_epoch(&upload.session, &upload.epoch, true)?;
                browser::authorize_upload(&store, actor, &upload)
            })?;
            require_epoch(&file.session, &file.epoch, true)?;
            browser::authorize_upload(&store, actor, &upload)?;
            if file.removed {
                return Err(Fault::Gone);
            }
            (
                200,
                json!({"transferId":id,"state":"committed","attachment":file.view()}),
            )
        }
        Route::Cancel(id) => {
            let upload = store.upload(&actor.id, id)?;
            require_epoch(&upload.session, &upload.epoch, false)?;
            store.cancel(&actor.id, id)?;
            (200, json!({"transferId":id,"state":"canceled"}))
        }
        Route::File(session, file) => {
            let file = read_file(&store, actor, session, file)?;
            if let Some(fence) = &browser_read {
                // A selection preflight can verify the pinned attachment's metadata.
                fence.authorize_attachment(actor, &file, FileAccess::Metadata)?;
            }
            (200, file.view())
        }
        Route::Remove(session, file) => {
            let input: RemoveRequest = parse(request)?;
            if !bounded_text(&input.request_id, 128)
                || !digest(&input.sha256)
                || input.confirmation != file
            {
                return Err(Fault::Invalid);
            }
            let file = read_file(&store, actor, session, file)?;
            store.remove_file(&actor.id, &input.request_id, &file, &input.sha256)?;
            (200, json!({"fileId":file.id,"removed":true}))
        }
        Route::Usage => {
            if !actor.owner {
                return Err(Fault::Missing);
            }
            actor.revalidate()?;
            let _io = IoSlot::acquire()?;
            let (_, query) = request.path.split_once('?').ok_or(Fault::Invalid)?;
            let mut params = url::form_urlencoded::parse(query.as_bytes());
            let (key, session) = params.next().ok_or(Fault::Invalid)?;
            if key != "sessionId" || params.next().is_some() || !bounded_text(&session, 256) {
                return Err(Fault::Invalid);
            }
            session_epoch(&session, false)?;
            (200, store.usage(&session)?)
        }
        Route::Lease => {
            let input: DownloadRequest = parse(request)?;
            if !bounded_text(&input.request_id, 128) {
                return Err(Fault::Invalid);
            }
            let file = match input.target {
                ReadTarget::SessionAttachment {
                    session_id,
                    file_id,
                } => read_file(&store, actor, &session_id, &file_id)?,
                ReadTarget::ArtifactVersion {
                    artifact_id,
                    version,
                } => {
                    if !crate::artifacts::is_artifact_id(&artifact_id) || version == 0 {
                        return Err(Fault::Invalid);
                    }
                    // Artifact capability and source verification ship in 1B.
                    return Err(Fault::Missing);
                }
            };
            let lease_actor = if let Some(fence) = &browser_read {
                fence.authorize_attachment(actor, &file, FileAccess::Content)?;
                fence.download_actor(actor)
            } else {
                actor.id.clone()
            };
            (201, store.lease(&lease_actor, &input.request_id, &file, at)?)
        }
        Route::Download(lease, index) => {
            let _io = IoSlot::acquire()?;
            let lease_actor = browser_read.as_ref().map_or_else(
                || actor.id.clone(), |fence| fence.download_actor(actor));
            let file = store.download_file(&lease_actor, lease, at)?;
            authorize_read(actor, &file)?;
            if let Some(fence) = &browser_read {
                fence.authorize_attachment(actor, &file, FileAccess::Content)?;
            }
            let block = store.block(&file, index)?;
            let current = store.download_file(&lease_actor, lease, now())?;
            authorize_read(actor, &current)?;
            if let Some(fence) = &browser_read {
                fence.authorize_attachment(actor, &current, FileAccess::Content)?;
            }
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nETag: \"{}\"\r\nX-Cutex-Chunk-SHA256: {}\r\nCache-Control: private, no-transform\r\nX-Content-Type-Options: nosniff\r\nAccess-Control-Expose-Headers: Content-Length, ETag, X-Cutex-Chunk-SHA256\r\n{}Connection: close\r\n\r\n",
                block.data.len(),file.sha,block.sha,server::extra_response_headers()
            );
            server::set_keep_alive(KeepAlive::Off);
            let written = server::write_response_parts(
                stream,
                &[head.as_bytes(), &block.data],
                Duration::from_secs(30),
            );
            server::close_after_response(stream);
            // Headers may have been sent. The client can retry the same range;
            // never append another HTTP response after binary output starts.
            if let Err(error) = written {
                eprintln!("file transfer write ended: {error}");
            }
            return Ok(None);
        }
    };
    Ok(Some(result))
}

fn read_file(store: &Store, actor: &Actor, session: &str, reference: &str) -> Result<Attachment> {
    if !id(reference) {
        return Err(Fault::Missing);
    }
    let session = super::server::decode_path_segment(session).ok_or(Fault::Missing)?;
    let file = store.file(reference)?;
    if file.session != session {
        return Err(Fault::Missing);
    }
    authorize_read(actor, &file)?;
    Ok(file)
}

#[allow(clippy::too_many_arguments)]
fn receive(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    store: &Store,
    actor: &Actor,
    upload: &store::Upload,
    index: u64,
    incoming: IncomingChunk,
    at: i64,
) -> Result<u64> {
    server::set_keep_alive(KeepAlive::Off);
    if incoming.length as u64 > BLOCK {
        return Err(Fault::TooLarge);
    }
    if !incoming.strict_framing
        || incoming.header_bytes > CONTROL_LIMIT
        || request.headers.get("content-type").map(String::as_str)
            != Some("application/octet-stream")
        || request
            .headers
            .get("content-length")
            .is_none_or(|n| n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(Fault::Invalid);
    }
    let sha = request
        .headers
        .get("x-cutex-chunk-sha256")
        .filter(|hash| digest(hash))
        .ok_or(Fault::Invalid)?;
    if block_bytes(upload.bytes, index) != Some(incoming.length as u64) {
        return Err(Fault::Invalid);
    }
    actor.revalidate()?;
    let _io = IoSlot::acquire()?;
    if let Some(expect) = request.headers.get("expect") {
        if !expect.eq_ignore_ascii_case("100-continue") {
            return Err(Fault::Invalid);
        }
        stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
    }
    let front = incoming.length.min(incoming.prefix.len());
    let mut bytes =
        Cursor::new(&incoming.prefix[..front]).chain(stream.take((incoming.length - front) as u64));
    store.receive(
        &actor.id,
        upload,
        index,
        incoming.length as u64,
        sha,
        &mut bytes,
        at,
        || {
            actor.revalidate()?;
            require_epoch(&upload.session, &upload.epoch, true)?;
            browser::authorize_upload(store, actor, upload)
        },
    )
}

fn cursor(path: &str) -> Result<u64> {
    let Some((_, query)) = path.split_once('?') else {
        return Ok(0);
    };
    let mut params = url::form_urlencoded::parse(query.as_bytes());
    match (params.next(), params.next()) {
        (Some((key, value)), None) if key == "cursor" => value.parse().map_err(|_| Fault::Invalid),
        (None, None) => Ok(0),
        _ => Err(Fault::Invalid),
    }
}

fn write_fault(stream: &mut TcpStream, fault: Fault) -> anyhow::Result<()> {
    let (status, code) = match &fault {
        Fault::Invalid => (400, "invalid_transfer"),
        Fault::TooLarge => (413, "transfer_too_large"),
        Fault::Missing => (404, "file_transfer_not_found"),
        Fault::Gone => (410, "file_transfer_unavailable"),
        Fault::Conflict => (409, "transfer_conflict"),
        Fault::ChunkConflict => (409, "chunk_conflict"),
        Fault::MissingChunks => (409, "missing_chunks"),
        Fault::Digest => (422, "digest_mismatch"),
        Fault::Corrupt => (409, "blob_unavailable"),
        Fault::Busy => (429, "transfer_busy"),
        Fault::Quota => (507, "storage_quota_exceeded"),
        Fault::Storage(_) => (503, "transfer_storage_unavailable"),
    };
    let message = if let Fault::Storage(cause) = &fault {
        eprintln!("file transfer storage: {cause:#}");
        "Transfer storage is unavailable".to_owned()
    } else {
        fault.to_string()
    };
    if status == 429 {
        server::set_extra_response_headers(format!(
            "{}Retry-After: 1\r\n",
            server::extra_response_headers()
        ));
    }
    super::server::write_v2_error(
        stream,
        status,
        super::server::http_reason_for(status),
        code,
        &message,
        matches!(status, 429 | 503),
        json!({"blockBytes":BLOCK,"maxFileBytes":MAX_FILE}),
    )
}

pub(crate) fn start_sweeper() {
    static START: Once = Once::new();
    START.call_once(|| {
        let (sender, receiver) = sync_channel::<(String, String)>(64);
        let _ = std::thread::Builder::new()
            .name("file-data-sweep".into())
            .spawn(move || {
                let mut cursor = String::new();
                loop {
                    if let Err(error) = sweep(&mut cursor) {
                        eprintln!("file transfer sweep: {error}");
                    }
                    if let Ok((session, epoch)) = receiver.recv_timeout(Duration::from_secs(10)) {
                        let result = (|| -> Result<()> {
                            if root()?.join("index.sqlite3").is_file() {
                                store()?.forget_session(&session, &epoch)?;
                            }
                            Ok(())
                        })();
                        if let Err(error) = result {
                            eprintln!("file transfer session cleanup deferred: {error}");
                        }
                    }
                }
            });
        let _ = DELETED_SESSIONS.set(sender);
    });
}

static DELETED_SESSIONS: std::sync::OnceLock<SyncSender<(String, String)>> =
    std::sync::OnceLock::new();

fn sweep(cursor: &mut String) -> Result<()> {
    if !root()?.join("index.sqlite3").is_file() {
        return Ok(());
    }
    let store = store()?;
    for (session, epoch) in store.sessions_after(cursor)? {
        let row = crate::session::store::shared_session_row(&session)?;
        // Successful authoritative lookup, never a transient store failure.
        if row.is_none_or(|row| row.created_at != epoch) {
            store.forget_session(&session, &epoch)?;
        }
        *cursor = session;
    }
    // Start another pass when nothing follows the last processed session.
    if store.sessions_after(cursor)?.is_empty() {
        cursor.clear();
    }
    store.prune(now())
}

pub(super) fn session_deleted(session: &str, epoch: &str) {
    if let Some(sender) = DELETED_SESSIONS.get() {
        let _ = sender.try_send((session.to_owned(), epoch.to_owned()));
    }
}
