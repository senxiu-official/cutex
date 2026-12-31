//! Owner-selected pictures backed by the host session store.
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::http::server::{SimpleHttpRequest, write_json_response};
use crate::management::server::ManagementSessionMutationHandler;
use crate::management::user_profiles::{ImageRules, parse_upload_limited, validate_image};
use crate::session::model::{is_session_avatar_picture_tag, session_avatar_picture};
use crate::platform::lock_accounting::checked_operation;

pub const INTERNAL_METHOD: &str = "cutex/internal/session-avatar-picture";
pub const DIR: &str = "session-avatar-images";
pub const PEER_FEATURE: &str = "session-avatar-pictures.v1";
const SWEEP_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
const LIMIT: usize = 64 * 1024;
const RULES: ImageRules = ImageRules {
    max_bytes: LIMIT,
    min_side: 16,
    max_side: 128,
    square: true,
};

pub(super) fn accepts_pictures(request: &SimpleHttpRequest) -> bool {
    request
        .headers
        .get("x-cutex-session-avatar-pictures")
        .is_some_and(|v| v == "1")
}

/// Project one cached, capability-neutral row for a direct HTTP read.
pub(super) fn project_read(row: &mut Value, accept: bool) {
    let Some(row) = row.as_object_mut() else {
        return;
    };
    let picture = row.remove("avatarPicture");
    if let Some(picture) = picture.filter(|picture| accept && !picture.is_null()) {
        let fallback = row.insert("avatar".into(), picture).unwrap_or(Value::Null);
        row.insert("avatarFallback".into(), fallback);
    }
}

pub(super) fn project_list(value: &mut Value, accept: bool) {
    if let Some(rows) = value["sessions"].as_array_mut() {
        for row in rows {
            if let Some(resource) = row.get_mut("resource") {
                project_read(resource, accept);
            } else {
                project_read(row, accept);
            }
        }
    }
}

pub(super) fn write_resource(stream: &mut TcpStream, value: &Value) -> anyhow::Result<()> {
    let previous = crate::http::server::extra_response_headers();
    crate::http::server::set_extra_response_headers(format!(
        "{previous}Vary: X-Cutex-Session-Avatar-Pictures\r\n"
    ));
    let result = write_json_response(stream, 200, "OK", value);
    crate::http::server::set_extra_response_headers(previous);
    result
}

pub fn parse_path(path: &str) -> Option<String> {
    let session = path
        .strip_prefix("/v2/sessions/")?
        .strip_suffix("/avatar")?;
    if session.is_empty() || session.contains('/') {
        return None;
    }
    let session = super::server::decode_path_segment(session)?;
    crate::agent_bus::routing::is_full_durable_cutex_session_id(&session).then_some(session)
}

pub(super) fn tag(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn path_of(version: &str) -> anyhow::Result<PathBuf> {
    anyhow::ensure!(
        is_session_avatar_picture_tag(version),
        "invalid avatar version"
    );
    Ok(crate::config::paths::config_dir()?.join(DIR).join(version))
}

/// Serialize publishing a blob and its session reference with the sweeper.
fn lock_directory(dir: &Path) -> anyhow::Result<File> {
    if let Ok(metadata) = fs::symlink_metadata(dir) {
        anyhow::ensure!(
            metadata.is_dir() && !metadata.file_type().is_symlink(),
            "unsafe avatar directory"
        );
    }
    crate::management::client_tokens::ensure_private_dir(dir)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join(".sweep.lock"))?;
    fs2::FileExt::lock_exclusive(&lock)?;
    Ok(lock)
}

pub(crate) fn start_sweeper() -> anyhow::Result<()> {
    let dir = crate::config::paths::config_dir()?.join(DIR);
    let store = crate::session::store::cutex_sessions_path()?;
    std::thread::Builder::new()
        .name("session-avatar-sweep".into())
        .spawn(move || {
            loop {
                if let Err(error) = sweep(&dir, &store) {
                    eprintln!("session avatar cleanup incomplete: {error:#}");
                }
                checked_operation!(RetrySleep, std::thread::sleep(SWEEP_INTERVAL));
            }
        })?;
    Ok(())
}

fn sweep(dir: &Path, store_path: &Path) -> anyhow::Result<()> {
    sweep_with(dir, store_path, || Ok(()), || Ok(()))
}

fn sweep_with(
    dir: &Path,
    store_path: &Path,
    after_scan: impl FnOnce() -> anyhow::Result<()>,
    after_quarantine: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    use std::collections::HashSet;
    use crate::session::store;
    const QUARANTINED: &str = ".swept-";

    match fs::symlink_metadata(dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
        Ok(metadata) => anyhow::ensure!(
            metadata.is_dir() && !super::archive_location::linked(&metadata),
            "unsafe avatar directory"
        ),
    }
    let read_revision = store::prepare_session_revision_read(store_path)?;
    let (revision, referenced) = store::with_cutex_session_store_at(store_path, |snapshot| {
        let references: HashSet<_> = snapshot.sessions.values()
            .filter_map(|row| row.avatar_picture_sha256.clone())
            .collect();
        (snapshot.store_revision.get(), references)
    })?;
    let mut candidates = Vec::new();
    let mut quarantined = Vec::new();
    for entry in checked_operation!(DirectoryScan, fs::read_dir(dir))? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !entry.file_type()?.is_file() {
            continue;
        }
        if name.strip_prefix(QUARANTINED).is_some_and(|key| {
            is_session_avatar_picture_tag(key) || key.split_once('-').is_some_and(|(tag, id)| {
                is_session_avatar_picture_tag(tag)
                    && uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.simple().to_string() == id)
            })
        }) {
            quarantined.push(entry.path());
        } else if is_session_avatar_picture_tag(name) && !referenced.contains(name) {
            let id = uuid::Uuid::new_v4().simple();
            candidates.push((entry.path(), dir.join(format!("{QUARANTINED}{name}-{id}"))));
        }
    }
    // Retirement names are unique so concurrent sweepers can drain them safely.
    for path in quarantined {
        remove_swept_picture(&path)?;
    }
    after_scan()?;
    let mut quarantined = Vec::new();
    for (source, destination) in candidates {
        let _picture_lock = lock_directory(dir)?;
        let claimed = store::with_session_store_lock(store_path, || {
            if read_revision()? != revision {
                return Ok(false);
            }
            // The name disappears atomically with respect to adding a durable
            // reference. Only this rename runs under the session writer fence.
            match fs::rename(source, &destination) {
                Ok(()) => quarantined.push(destination),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
            Ok(true)
        })?;
        if !claimed {
            break;
        }
    }
    after_quarantine()?;
    for path in quarantined {
        remove_swept_picture(&path)?;
    }
    Ok(())
}

fn remove_swept_picture(path: &Path) -> anyhow::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result.map_err(Into::into),
    }
}

/// Called while the durable session writer lock is held, so a fork cannot
/// install an already swept picture from a stale source snapshot.
pub(crate) fn validate_new_reference(
    home: &Path,
    previous: Option<&crate::session::model::CutexSessionRecord>,
    record: &crate::session::model::CutexSessionRecord,
) -> anyhow::Result<()> {
    let Some(version) = record.avatar_picture_sha256.as_deref() else {
        return Ok(());
    };
    if previous.and_then(|row| row.avatar_picture_sha256.as_deref()) == Some(version) {
        return Ok(());
    }
    anyhow::ensure!(
        is_session_avatar_picture_tag(version),
        "invalid session avatar picture reference"
    );
    let metadata = fs::symlink_metadata(home.join(DIR).join(version))?;
    anyhow::ensure!(
        metadata.is_file() && !metadata.file_type().is_symlink(),
        "session avatar picture is unavailable"
    );
    Ok(())
}

fn read_blob(version: &str) -> anyhow::Result<Vec<u8>> {
    let path = path_of(version)?;
    let metadata = fs::symlink_metadata(&path)?;
    anyhow::ensure!(
        metadata.is_file() && !metadata.file_type().is_symlink(),
        "avatar is not a regular file"
    );
    let mut bytes = Vec::new();
    File::open(path)?
        .take((LIMIT + 1) as u64)
        .read_to_end(&mut bytes)?;
    anyhow::ensure!(
        bytes.len() <= LIMIT && tag(&bytes) == version,
        "avatar content mismatch"
    );
    Ok(bytes)
}

fn store_blob(bytes: &[u8]) -> anyhow::Result<String> {
    let version = tag(bytes);
    let path = path_of(&version)?;
    crate::config::atomic::write_private_bytes_atomic(&path, bytes)?;
    Ok(version)
}

pub(super) fn content_type(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("image/png")
    } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        Some("image/jpeg")
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        Some("image/webp")
    } else {
        None
    }
}

fn read_picture(version: &str) -> Option<(&'static str, Vec<u8>)> {
    let bytes = read_blob(version).ok()?;
    Some((content_type(&bytes)?, bytes))
}

pub(crate) fn peer_picture(
    session: &str,
    version: &str,
    peer: &crate::peers::store::Peer,
) -> crate::peers::Result<Value> {
    use crate::peers::Error;
    use base64::Engine;

    let missing = || Error::new("not_found", 404);
    if !crate::agent_bus::routing::is_full_durable_cutex_session_id(session)
        || !is_session_avatar_picture_tag(version)
    {
        return Err(missing());
    }
    let directory = crate::asks::directory::Directory::load()
        .map_err(|_| Error::new("persistence_unavailable", 503))?;
    let agent = directory
        .agents
        .get(session)
        .filter(|agent| crate::peers::policy::visible(peer, agent))
        .ok_or_else(missing)?;
    if agent
        .avatar_picture
        .as_ref()
        .and_then(|avatar| avatar["version"].as_str())
        != Some(version)
    {
        return Err(missing());
    }
    let (mime, bytes) = read_picture(version).ok_or_else(missing)?;
    Ok(json!({
        "version": version,
        "contentType": mime,
        "data": base64::engine::general_purpose::STANDARD.encode(bytes),
    }))
}

/// Reject APNG control chunks using PNG chunk boundaries.
pub(super) fn static_png(bytes: &[u8]) -> bool {
    let mut rest = &bytes[8..];
    while let Some(header) = rest.get(..8) {
        let size = u32::from_be_bytes(header[..4].try_into().expect("fixed chunk length")) as usize;
        let Some(next) = size.checked_add(12).and_then(|end| rest.get(end..)) else {
            return false;
        };
        match &header[4..8] {
            b"acTL" | b"fcTL" | b"fdAT" => return false,
            b"IEND" => return next.is_empty(),
            _ => rest = next,
        }
    }
    false
}

/// Validate one complete WebP frame envelope and its canvas dimensions.
pub(super) fn static_webp(bytes: &[u8], canvas: (u32, u32)) -> bool {
    let Some(mut rest) = bytes.get(12..) else {
        return false;
    };
    let mut frames = 0;
    while !rest.is_empty() {
        let Some(header) = rest.get(..8) else {
            return false;
        };
        let size = u32::from_le_bytes(header[4..8].try_into().expect("fixed header")) as usize;
        let Some(end) = size
            .checked_add(8)
            .and_then(|end| end.checked_add(size % 2))
        else {
            return false;
        };
        let Some(payload) = rest.get(8..end) else {
            return false;
        };
        match &header[..4] {
            b"VP8 " if size > 10 && payload.get(3..6) == Some(&[0x9d, 0x01, 0x2a]) => {
                let width = u16::from_le_bytes([payload[6], payload[7]]) & 0x3fff;
                let height = u16::from_le_bytes([payload[8], payload[9]]) & 0x3fff;
                if (u32::from(width), u32::from(height)) != canvas {
                    return false;
                }
                frames += 1;
            }
            b"VP8L" if size > 5 && payload.first() == Some(&0x2f) => {
                let dimensions =
                    u32::from_le_bytes(payload[1..5].try_into().expect("checked VP8L header"));
                if ((dimensions & 0x3fff) + 1, ((dimensions >> 14) & 0x3fff) + 1) != canvas {
                    return false;
                }
                frames += 1;
            }
            b"VP8X" if size == 10 && payload[0] & 0x02 == 0 => {}
            b"ALPH" | b"ICCP" | b"EXIF" | b"XMP " => {}
            _ => return false,
        }
        rest = &rest[end..];
    }
    frames == 1
}

fn error(stream: &mut TcpStream, status: u16, code: &str, detail: &str) -> anyhow::Result<()> {
    super::server::write_v2_error(
        stream,
        status,
        super::server::http_reason_for(status),
        code,
        detail,
        status == 503,
        json!({}),
    )
}

fn decode_body(body: &[u8]) -> Result<(u64, Vec<u8>), (u16, String, String)> {
    let invalid = |detail: &str| (400, "invalid_avatar".into(), detail.into());
    if body.len() > LIMIT.div_ceil(3) * 4 + 4096 {
        return Err((
            413,
            "avatar_too_large".into(),
            "avatar request exceeds its size limit".into(),
        ));
    }
    let mut input: Value =
        serde_json::from_slice(body).map_err(|_| invalid("expected a JSON avatar object"))?;
    let revision = input
        .as_object_mut()
        .and_then(|input| input.remove("expectedRevision"))
        .and_then(|rev| rev.as_u64())
        .filter(|rev| (1..=9_007_199_254_740_991).contains(rev))
        .ok_or_else(|| invalid("expectedRevision must be a session revision"))?;
    let (_, bytes) = decode_picture(&input)?;
    Ok((revision, bytes))
}

/// Both upload and peer ingress enforce the same limits and image rules.
pub(super) fn decode_picture(input: &Value) -> Result<(String, Vec<u8>), (u16, String, String)> {
    let invalid = |detail: &str| (400, "invalid_avatar".into(), detail.into());
    if input["data"]
        .as_str()
        .is_some_and(|data| data.len() > LIMIT.div_ceil(3) * 4)
    {
        return Err((
            413,
            "avatar_too_large".into(),
            "the image may be at most 64 KiB".into(),
        ));
    }
    let upload =
        parse_upload_limited(input, LIMIT).map_err(|e| (e.status, e.code.into(), e.message))?;
    let (image, bytes) =
        validate_image(&upload, RULES).map_err(|e| (e.status, e.code.into(), e.message))?;
    if upload.content_type == "image/png" && !static_png(&bytes) {
        return Err(invalid("the PNG must contain one static image"));
    }
    if upload.content_type == "image/webp" && !static_webp(&bytes, (image.width, image.height)) {
        return Err(invalid("the WebP must contain one complete static frame"));
    }
    Ok((image.content_type, bytes))
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    session: &str,
    mutate: ManagementSessionMutationHandler,
    events: &super::repository::EventRepository,
) -> anyhow::Result<()> {
    let record = match crate::session::store::shared_session_row(session) {
        Ok(Some(record)) => record,
        Ok(None) => return error(stream, 404, "session_not_found", "session not found"),
        Err(_) => {
            return error(
                stream,
                503,
                "session_unavailable",
                "session store unavailable",
            );
        }
    };
    match request.method.as_str() {
        "GET" => {
            let Some(version) = record.avatar_picture_sha256.as_deref() else {
                return error(
                    stream,
                    404,
                    "avatar_not_found",
                    "no host-stored picture for this session",
                );
            };
            if let Some(query) = request.path.split_once('?').map(|(_, query)| query) {
                let mut values = url::form_urlencoded::parse(query.as_bytes());
                if !matches!(values.next(), Some((key, value)) if key == "version" && value == version)
                    || values.next().is_some()
                {
                    return error(
                        stream,
                        404,
                        "avatar_not_found",
                        "requested picture version is unavailable",
                    );
                }
            }
            let Some((mime, bytes)) = read_picture(version) else {
                return error(stream, 404, "avatar_not_found", "picture is unavailable");
            };
            super::users_api::write_versioned_image(stream, request, version, mime, &bytes, true)
        }
        "PUT" => {
            let (revision, bytes) = match decode_body(&request.body) {
                Ok(result) => result,
                Err((status, code, detail)) => return error(stream, status, &code, &detail),
            };
            if revision != record.durable_revision() {
                return conflict(stream, revision, record.durable_revision());
            }
            let version = tag(&bytes);
            if record.avatar_picture_sha256.as_deref() == Some(&version)
                && record.avatar_mode == Some(crate::session::model::CutexSessionAvatarMode::Fixed)
                && read_blob(&version).is_ok()
            {
                return write_json_response(
                    stream,
                    200,
                    "OK",
                    &json!({
                        "cutexSessionId":session,"revision":revision,"avatarMode":record.avatar_mode,
                        "avatar":session_avatar_picture(&record),
                    }),
                );
            }
            let lock =
                crate::config::paths::config_dir().and_then(|home| lock_directory(&home.join(DIR)));
            let Ok(picture_lock) = lock else {
                return error(
                    stream,
                    503,
                    "avatar_store_unavailable",
                    "picture store could not be locked",
                );
            };
            let Ok(stored) = store_blob(&bytes) else {
                return error(
                    stream,
                    503,
                    "avatar_store_unavailable",
                    "picture could not be stored",
                );
            };
            let result = match mutate(
                session,
                INTERNAL_METHOD,
                json!({"expectedRevision":revision,"version":stored}),
            ) {
                Ok(result) => result,
                Err(e) if e.code == "revision_conflict" => {
                    let current = e.details["currentRevision"]
                        .as_u64()
                        .or_else(|| {
                            crate::session::store::shared_session_row(session)
                                .ok()
                                .flatten()
                                .map(|row| row.durable_revision())
                        })
                        .unwrap_or(revision);
                    return conflict(stream, revision, current);
                }
                Err(e) if e.code == "session_not_found" => {
                    return error(stream, 404, &e.code, &e.message);
                }
                Err(_) => {
                    return error(
                        stream,
                        503,
                        "session_unavailable",
                        "picture selection could not be committed",
                    );
                }
            };
            drop(picture_lock);
            super::server::append_cutex_event(
                events,
                session,
                Default::default(),
                "cutex/session/metadataUpdated",
                json!({"sessionRevision":result["revision"],"displayName":result["displayName"],
                    "displayNameOverride":result["displayNameOverride"],"note":result["note"],
                    "avatar":result["avatar"],"avatarPicture":result["avatarPicture"],
                    "avatarMode":result["avatarMode"],"badge":result["badge"],
                    "updatedAt":chrono::Utc::now().to_rfc3339()}),
            )?;
            write_json_response(
                stream,
                200,
                "OK",
                &json!({
                    "cutexSessionId":session,"revision":result["revision"],
                    "avatarMode":result["avatarMode"],"avatar":result["avatarPicture"],
                }),
            )
        }
        _ => error(stream, 405, "method_not_allowed", "use GET or PUT"),
    }
}

fn conflict(stream: &mut TcpStream, expected: u64, current: u64) -> anyhow::Result<()> {
    super::server::write_v2_error(
        stream,
        409,
        "Conflict",
        "revision_conflict",
        "session revision changed",
        true,
        json!({
            "revision": current,
            "expectedRevision": expected,
            "currentRevision": current,
            "resyncRequired": true,
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use std::io::Cursor;

    #[test]
    fn session_avatar_picture_sweep_keeps_live_and_retired_references() {
        use crate::session::model::{CutexSessionArchiveState, CutexSessionRecord};
        use crate::session::store::SessionRepository;
        use crate::store::{ApplyBatch, Expect, KeyedStore, Scope};
        use std::sync::Arc;

        let home = std::env::temp_dir().join(format!("avatar-sweep-{}", uuid::Uuid::new_v4()));
        let dir = home.join(DIR);
        let path = home.join("cutex-sessions.json");
        let guard = lock_directory(&dir).unwrap();
        let repo = SessionRepository::open(&path).unwrap();
        let record = |version: String, archive_state| {
            let mut row = CutexSessionRecord::new(
                format!("cutex.{}", uuid::Uuid::new_v4()),
                None,
                crate::platform::host::current_host_name(),
                home.to_string_lossy().into_owned(),
                None,
            )
            .unwrap();
            row.avatar_picture_sha256 = Some(version);
            row.archive_state = archive_state;
            row
        };
        let put = |row: CutexSessionRecord| {
            repo.apply(ApplyBatch::new(Scope::Host).put(
                row.cutex_session_id.clone(),
                Arc::new(row),
                Expect::Absent,
            ))
        };
        let live = tag(b"live");
        let retired = tag(b"retired");
        let orphan = tag(b"orphan");
        let newly_linked = tag(b"newly-linked");
        for version in [&live, &retired, &orphan, &newly_linked] {
            crate::config::atomic::write_private_bytes_atomic(
                &dir.join(version),
                version.as_bytes(),
            )
            .unwrap();
        }
        fs::write(dir.join("keep.txt"), b"outside the blob namespace").unwrap();
        put(record(live.clone(), CutexSessionArchiveState::default())).unwrap();
        put(record(retired.clone(), CutexSessionArchiveState::Retired)).unwrap();
        drop(guard);
        sweep_with(&dir, &path, || {
            assert!(crate::session::store::try_with_session_store_lock(&path, || Ok(()))?.is_some());
            let picture = OpenOptions::new().read(true).write(true).open(dir.join(".sweep.lock"))?;
            fs2::FileExt::try_lock_exclusive(&picture)?;
            drop(picture);
            put(record(newly_linked.clone(), CutexSessionArchiveState::default())).unwrap();
            Ok(())
        }, || Ok(())).unwrap();
        assert!(dir.join(&newly_linked).is_file());
        assert!(dir.join(&orphan).is_file(), "a changed revision invalidated the scan");

        let error = sweep_with(&dir, &path, || Ok(()), || {
            assert!(crate::session::store::try_with_session_store_lock(&path, || Ok(()))?.is_some());
            anyhow::bail!("simulated interruption after quarantine")
        }).unwrap_err();
        assert_eq!(error.to_string(), "simulated interruption after quarantine");
        let quarantine = fs::read_dir(&dir).unwrap().flatten()
            .find(|entry| entry.file_name().to_string_lossy().starts_with(&format!(".swept-{orphan}-")))
            .unwrap().path();
        assert!(quarantine.is_file());
        assert!(!dir.join(&orphan).exists());
        assert!(put(record(orphan.clone(), CutexSessionArchiveState::default())).is_err());

        sweep(&dir, &path).unwrap();
        sweep(&dir, &path).unwrap();
        assert!(dir.join(live).is_file());
        assert!(dir.join(retired).is_file());
        assert!(dir.join(newly_linked).is_file());
        assert!(dir.join("keep.txt").is_file());
        assert!(!dir.join(&orphan).exists());
        assert!(!quarantine.exists());
        assert!(put(record(orphan, CutexSessionArchiveState::default())).is_err());
    }

    #[test]
    fn session_avatar_picture_validates_type_size_and_dimensions() {
        let upload = |content_type, bytes: &[u8]| {
            serde_json::to_vec(&json!({
                "expectedRevision": 7, "contentType": content_type,
                "data": base64::engine::general_purpose::STANDARD.encode(bytes),
            }))
            .unwrap()
        };
        let png = |width, height| {
            let mut buffer = Cursor::new(Vec::new());
            image::DynamicImage::new_rgba8(width, height)
                .write_to(&mut buffer, image::ImageFormat::Png)
                .unwrap();
            buffer.into_inner()
        };
        let square = png(128, 128);
        assert_eq!(
            decode_body(&upload("image/png", &square)),
            Ok((7, square.clone()))
        );
        assert!(decode_body(&upload("image/jpeg", &square)).is_err());
        let mut jpeg = Cursor::new(Vec::new());
        image::DynamicImage::new_rgb8(32, 32)
            .write_to(&mut jpeg, image::ImageFormat::Jpeg)
            .unwrap();
        let jpeg = jpeg.into_inner();
        assert_eq!(decode_body(&upload("image/jpeg", &jpeg)), Ok((7, jpeg)));
        // A synthetic 32px square encoded with ffmpeg/libwebp.
        let mut webp = base64::engine::general_purpose::STANDARD
            .decode("UklGRh4AAABXRUJQVlA4TBEAAAAvH8AHAAdQoML0qf+BiOh/AAA=")
            .unwrap();
        assert_eq!(
            decode_body(&upload("image/webp", &webp)),
            Ok((7, webp.clone()))
        );
        webp[16] += 2;
        assert!(decode_body(&upload("image/webp", &webp)).is_err());
        assert!(decode_body(&upload("image/png", &png(129, 129))).is_err());
        assert!(decode_body(&upload("image/png", &png(32, 64))).is_err());
        // Two frames from a synthetic 32px APNG.
        let apng = base64::engine::general_purpose::STANDARD.decode(concat!(
            "iVBORw0KGgoAAAANSUhEUgAAACAAAAAgCAIAAAD8GO2jAAAACXBIWXMAAAABAAAAAQBPJcTWAAAACGFjVEw",
            "AAAACAAAAAYSKo+YAAAAaZmNUTAAAAAAAAAAgAAAAIAAAAAAAAAAAAAEAAgAAlDRyUgAAACdJREFUeJzt",
            "zbEJAAAIwLD+f7R4hYMQyJ5qjgkEAoFAIBAIBIInwQL81PguoNym9QAAABpmY1RMAAAAAQAAAAEAAAAB",
            "AAAAAAAAAAAAAQACAADPH4u8AAAAEGZkQVQAAAACeJxjYGD4BwABAgD/sTfbYgAAAABJRU5ErkJggg=="
        )).unwrap();
        assert!(!static_png(&apng));
        assert!(decode_body(&upload("image/png", &apng)).is_err());
        assert!(decode_body(&upload("image/svg+xml", b"<svg/>")).is_err());
        assert_eq!(
            decode_body(&upload("image/png", &vec![0; LIMIT + 1]))
                .unwrap_err()
                .0,
            413
        );
        assert!(decode_body(br#"{"contentType":"image/png","data":"AA=="}"#).is_err());
    }
}
