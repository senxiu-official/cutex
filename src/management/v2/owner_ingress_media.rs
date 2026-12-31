//! Build a self-contained dispatch payload before taking any ingress locks.
//! The session upload store already owns the lifetime of local images (including
//! queue and transcript references). A duplicate reuses the first frozen payload.
//! No network fetch, grant reservation or publication belongs at this boundary.
use super::{attachments, user_input::UserInputExecutionError as Error};
use crate::management::client_tokens::{DeviceScope, VerifiedClientToken};
use crate::platform::file_stamp::FileStamp;
use serde_json::Value;
use std::{fs, io::Read, path::Path};

fn refuse(code: &str) -> Error {
    super::input_ledger::route_error(code, code.to_owned(), false)
}

fn unavailable() -> Error {
    refuse("attachmentUnavailable")
}

pub(super) fn auth_unavailable(_: anyhow::Error) -> Error {
    super::input_ledger::route_error("persistence_unavailable",
        "Device authorization storage is temporarily unavailable".into(), true)
}

fn scope_for(token: Option<&str>) -> Result<Option<DeviceScope>, Error> {
    let Some(id) = token else {
        return Ok(Some(DeviceScope::Full));
    };
    Ok(VerifiedClientToken::owner_dispatch_context(id, false)
        .map_err(auth_unavailable)?.map(|device| device.scope))
}

pub(crate) fn check_token(token: Option<&str>, require_full: bool) -> Result<bool, Error> {
    Ok(scope_for(token)?.is_some_and(|scope| !require_full || scope.is_full()))
}

#[cfg(test)]
fn token_authorized(token: Option<&str>, require_full: bool) -> bool {
    check_token(token, require_full).unwrap()
}

pub(crate) fn requires_full(params: &Value) -> bool {
    params.get("mentionGrants").is_some()
        || params["input"].as_array().is_some_and(|parts| {
            parts
                .iter()
                .any(|item| !matches!(item["type"].as_str(), Some("text" | "localImage")))
        })
}

pub(crate) fn preflight(session: &str, params: &Value) -> Result<Value, Error> {
    let sender = crate::management::listeners::current_client_token();
    if !crate::management::users::caller_is_owner()
        || sender.as_ref().is_some_and(|t| {
            !t.principal.is_owner()
                || !matches!(t.scope, DeviceScope::Full | DeviceScope::Chat)
        })
    {
        return Err(refuse("ownerRequired"));
    }
    if let Some(t) = &sender {
        if !t.try_valid_uncached().map_err(auth_unavailable)? {
            return Err(refuse("ownerRequired"));
        }
    }
    let chat = sender
        .as_ref()
        .filter(|t| !t.scope.is_full())
        .map(|t| t.token_id.as_str());
    prepare(session, params, chat, true)
}

pub(super) fn needs_read(params: &Value) -> bool {
    params["input"].as_array().is_some_and(|parts| {
        parts
            .iter()
            .any(|part| matches!(part["type"].as_str(), Some("image" | "localImage")))
    })
}

// A witness for a single received row. It confers no authority to dispatch.
// The scheduler compares the entire row again after regaining the lane.
#[derive(Default)]
pub(super) struct Proof {
    limit: Option<u64>,
    images: Vec<VerifiedImage>,
}

struct VerifiedImage {
    index: usize,
    path: String,
    stamp: FileStamp,
    snapshot: Option<super::owner_images::Snapshot>,
    // Windows FileStamp does not include an inode or change time. Keep
    // writes and replacements denied from before hashing through routing.
    #[cfg(windows)]
    _file: fs::File,
}

impl Proof {
    pub(super) fn contains(&self, path: &str) -> bool {
        self.images.iter().any(|image| image.path == path)
    }

    pub(super) fn snapshots(
        &mut self,
        input: &[Value],
    ) -> anyhow::Result<Vec<super::owner_images::Snapshot>> {
        let mut locals = input
            .iter()
            .enumerate()
            .filter(|(_, part)| part["type"] == "localImage");
        for image in &self.images {
            anyhow::ensure!(locals.next().is_some_and(|(index, part)|
                image.index == index && part["path"] == image.path), "attachmentUnavailable");
        }
        anyhow::ensure!(locals.next().is_none(), "attachmentUnavailable");
        Ok(self
            .images
            .iter_mut()
            .filter_map(|image| image.snapshot.take())
            .collect())
    }

    // Re-read configuration and resolve canonical paths after the slow
    // byte pass, still outside any reservation. The next operation is a
    // nonblocking lane attempt. No proof is carried over to a later scan.
    fn finish_inspection(&self, session: &str, chat: Option<&str>) -> Result<(), Error> {
        #[cfg(test)]
        if let Some(hook) = BEFORE_FINISH.take() {
            hook();
        }
        let limit = crate::config::store::load_codez_config()
            .attachments
            .effective()
            .max_bytes;
        if self.limit != Some(limit) {
            return Err(unavailable());
        }
        for image in &self.images {
            image_source(session, &image.path, chat, false)?;
        }
        Ok(())
    }

    // Recheck authority and exact filesystem identity after the lane and
    // receipt are reclaimed. Never follow a replacement link for the
    // metadata check or compare a stamp obtained from a different open.
    pub(super) fn confirm(
        &self,
        session: &str,
        params: &Value,
        token: Option<&str>,
    ) -> Result<(), Error> {
        let scope = scope_for(token)?.ok_or_else(|| refuse("ownerRequired"))?;
        if !scope.is_full() && requires_full(params) {
            return Err(refuse("ownerRequired"));
        }
        if params.get("mentionGrants").is_some() {
            super::mention_grants::validate_intent(session, params)?;
        }
        let Some(first) = self.images.first() else {
            return Ok(());
        };
        let dir = Path::new(&first.path).parent().ok_or_else(unavailable)?;
        if !ordinary(dir, true) || !dir.parent().is_some_and(|root| ordinary(root, true)) {
            return Err(unavailable());
        }
        for image in &self.images {
            let path = Path::new(&image.path);
            let meta = fs::symlink_metadata(path).map_err(|_| unavailable())?;
            if path.parent() != Some(dir)
                || !ordinary_metadata(&meta, false)
                || FileStamp::from_metadata(&meta).as_ref() != Some(&image.stamp)
                || token
                    .filter(|_| !scope.is_full())
                    .is_some_and(|id| !attachments::upload_marker_exists(path, id))
            {
                return Err(unavailable());
            }
        }
        Ok(())
    }
}

pub(super) fn inspect(session: &str, params: &Value, token: Option<&str>) -> Result<Proof, Error> {
    let scope = scope_for(token)?.ok_or_else(|| refuse("ownerRequired"))?;
    let mut proof = Proof::default();
    let checked = prepare_inner(
        session,
        params,
        token.filter(|_| !scope.is_full()),
        false,
        &mut proof,
    )?;
    if checked != *params {
        return Err(unavailable());
    }
    if proof.limit.is_some() {
        proof.finish_inspection(session, token.filter(|_| !scope.is_full()))?;
    }
    Ok(proof)
}

pub(super) fn revalidate(session: &str, params: &Value, token: Option<&str>) -> Result<(), Error> {
    inspect(session, params, token).map(drop)
}

fn prepare(session: &str, params: &Value, chat: Option<&str>, stage: bool) -> Result<Value, Error> {
    prepare_inner(session, params, chat, stage, &mut Proof::default())
}

fn prepare_inner(
    session: &str,
    params: &Value,
    chat: Option<&str>,
    stage: bool,
    proof: &mut Proof,
) -> Result<Value, Error> {
    if chat.is_some() && requires_full(params) {
        return Err(refuse("ownerRequired"));
    }
    let mut frozen = params.clone();
    // Binary transfer v1 alone supplies no runtime-readable session projection.
    // Never remove a nonempty attachment list or manufacture a model path.
    if let Some(files) = frozen
        .as_object_mut()
        .and_then(|p| p.remove("fileAttachments"))
    {
        if !files.as_array().is_some_and(Vec::is_empty) {
            return Err(refuse("attachment_read_unavailable"));
        }
    }
    if params.get("mentionGrants").is_some() {
        super::mention_grants::validate_intent(session, params)?;
    }
    let parts = frozen
        .get_mut("input")
        .and_then(Value::as_array_mut)
        .filter(|p| !p.is_empty())
        .ok_or_else(|| refuse("invalid_request"))?;
    let count = parts
        .iter()
        .filter(|p| matches!(p["type"].as_str(), Some("image" | "localImage")))
        .count();
    if count > super::owner_images::MAX_IMAGES {
        return Err(refuse("tooManyAttachments"));
    }
    let settings = (count > 0).then(|| {
        crate::config::store::load_codez_config()
            .attachments
            .effective()
    });
    proof.limit = settings.map(|s| s.max_bytes);
    for (index, part) in parts.iter_mut().enumerate() {
        match part["type"].as_str() {
            Some("text") => {}
            Some("mention" | "skill") => super::user_input::validate_user_input(part)
                .map_err(|_| refuse("invalid_request"))?,
            Some("image") => {
                use base64::Engine;
                let (header, data) = part["url"]
                    .as_str()
                    .and_then(|s| s.split_once(','))
                    .ok_or_else(|| refuse("attachmentUploadRequired"))?;
                let mime = header
                    .strip_prefix("data:")
                    .and_then(|s| s.strip_suffix(";base64"))
                    .ok_or_else(|| refuse("attachmentUploadRequired"))?;
                let limit = settings.unwrap().max_bytes as usize;
                if data.len() > limit.div_ceil(3) * 4 {
                    return Err(refuse("attachmentTooLarge"));
                }
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(data)
                    .map_err(|_| unavailable())?;
                if bytes.len() > limit || !attachments::bytes_match(mime, &bytes) {
                    return Err(unavailable());
                }
            }
            Some("localImage") => {
                let path = part["path"].as_str().ok_or_else(unavailable)?;
                let (stored, dimensions) =
                    freeze_image(session, path, chat, stage, settings.unwrap(), index, proof)?;
                part["path"] = stored.into();
                // Freeze parser enrichment as well, so queued / recovered grant
                // evidence can be matched by exact equality without reopening the source.
                if !(part["width"].as_u64().is_some_and(|n| n > 0)
                    && part["height"].as_u64().is_some_and(|n| n > 0))
                {
                    if let Some((width, height)) = dimensions {
                        part["width"] = width.into();
                        part["height"] = height.into();
                    }
                }
            }
            _ => return Err(refuse("invalid_request")),
        }
    }
    Ok(frozen)
}

fn ordinary(path: &Path, dir: bool) -> bool {
    fs::symlink_metadata(path).is_ok_and(|m| ordinary_metadata(&m, dir))
}

fn ordinary_metadata(m: &fs::Metadata, dir: bool) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if m.file_attributes() & 0x400 != 0 {
            return false;
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if !dir && m.nlink() != 1 {
            return false;
        }
    }
    if dir {
        m.is_dir()
    } else {
        m.is_file()
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static BEFORE_FINISH: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
    pub(super) static BEFORE_READ: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
}

fn read_image(
    path: &Path,
    limit: u64,
    _pin: bool,
) -> Result<(Vec<u8>, fs::File, FileStamp), Error> {
    #[cfg(test)]
    if let Some(hook) = BEFORE_READ.take() {
        hook();
    }
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    if _pin {
        use std::os::windows::fs::OpenOptionsExt;
        options.share_mode(windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ);
    }
    let file = options.open(path).map_err(|_| unavailable())?;
    let meta = file.metadata().map_err(|_| unavailable())?;
    let stamp = FileStamp::from_metadata(&meta).ok_or_else(unavailable)?;
    if meta.len() > limit {
        return Err(refuse("attachmentTooLarge"));
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    (&file)
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| unavailable())?;
    if bytes.len() as u64 != meta.len() {
        return Err(unavailable());
    }
    Ok((bytes, file, stamp))
}

fn image_source(
    session: &str,
    raw: &str,
    chat: Option<&str>,
    stage: bool,
) -> Result<(std::path::PathBuf, Option<std::path::PathBuf>), Error> {
    use crate::artifacts::paths;
    let path = Path::new(raw);
    if !path.is_absolute() || paths::validate_local_path(path).is_err() {
        return Err(unavailable());
    }
    let root = attachments::attachments_root().map_err(|_| unavailable())?;
    let dir = root.join(attachments::session_dir_name(session));
    for parent in [&root, &dir] {
        match fs::symlink_metadata(parent) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Ok(_) if ordinary(parent, true) => {}
            _ => return Err(unavailable()),
        }
    }
    if !ordinary(path, false) {
        return Err(unavailable());
    }
    let source = fs::canonicalize(path).map_err(|_| unavailable())?;
    if paths::validate_resolved_local_path(&source).is_err() {
        return Err(unavailable());
    }
    let managed = fs::canonicalize(&dir).is_ok_and(|p| source.parent() == Some(p.as_path()));
    if managed {
        if super::workspace::display_path(&source) != raw
            || chat.is_some_and(|id| !attachments::uploaded_by(session, id, raw))
        {
            return Err(unavailable());
        }
    } else if !stage
        || chat.is_some()
        || paths::forbidden_reason(&source).is_some()
        || super::host_files::is_owner_local_secret_file(&source)
    {
        return Err(unavailable());
    }
    Ok((source, (!managed).then_some(dir)))
}

fn freeze_image(
    session: &str,
    raw: &str,
    chat: Option<&str>,
    stage: bool,
    settings: crate::config::attachments::AttachmentSettings,
    index: usize,
    proof: &mut Proof,
) -> Result<(String, Option<(u32, u32)>), Error> {
    let (source, destination) = image_source(session, raw, chat, stage)?;
    let (bytes, _file, stamp) = read_image(&source, settings.max_bytes, !stage)?;
    let &(mime, ext) = attachments::SUPPORTED_TYPES
        .iter()
        .find(|(mime, _)| attachments::bytes_match(mime, &bytes))
        .ok_or_else(|| refuse("attachmentUnsupportedFormat"))?;
    let name = format!("{}.{ext}", crate::asks::sha256_hex(&bytes));
    let stored = if let Some(dir) = destination {
        let root = dir.parent().ok_or_else(unavailable)?;
        let destination = dir.join(&name);
        if fs::symlink_metadata(&destination).is_ok() && !ordinary(&destination, false) {
            return Err(unavailable());
        }
        let (created, record) =
            attachments::store_upload(root, session, Some(mime), &bytes, settings)
                .map_err(|_| unavailable())?;
        if !created && read_image(&destination, settings.max_bytes, false)?.0 != bytes {
            return Err(unavailable());
        }
        record["path"].as_str().ok_or_else(unavailable)?.to_owned()
    } else {
        if source.file_name() != Some(name.as_ref()) {
            return Err(unavailable());
        }
        raw.to_owned()
    };
    let dimensions = super::image_dimensions::dimensions(&bytes);
    if !stage {
        if FileStamp::of(&source).as_ref() != Some(&stamp) {
            return Err(unavailable());
        }
        proof.images.push(VerifiedImage {
            index,
            path: stored.clone(),
            stamp,
            snapshot: (bytes.len() <= super::owner_images::MAX_IMAGE_BYTES).then_some(
                super::owner_images::Snapshot {
                    input_index: index,
                    mime,
                    bytes,
                },
            ),
            #[cfg(windows)]
            _file,
        });
    }
    Ok((stored, dimensions))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::management::client_tokens::ClientTokenStore;
    use crate::profiles::lifecycle::tests::TestHome;
    use serde_json::json;
    const GIF: &[u8] = b"GIF89a\x02\0\x03\0demo";

    fn input(path: &Path) -> Value {
        json!({"clientUserMessageId":"m","origin":{"kind":"other","clientId":"client"},
            "strategy":"auto","input":[{"type":"text","text":"inspect"},{"type":"localImage","path":path}]})
    }

    #[test]
    fn malformed_grant_never_gets_an_owner_receipt() {
        let _home = TestHome::new();
        let params = json!({"input":[{"type":"text","text":"grant"}],"mentionGrants":{}});
        assert!(preflight("s", &params).is_err());
    }

    #[test]
    fn missing_image_never_gets_an_owner_receipt() {
        let home = TestHome::new();
        let params = input(&home.root().join("missing.png"));
        assert!(preflight("s", &params).is_err());
    }

    #[test]
    fn recovery_requires_media_proof() {
        let home = TestHome::new();
        let raw = home.root().join("draft.gif");
        fs::write(&raw, GIF).unwrap();
        let params = input(&raw);
        assert!(revalidate("s", &params, None).is_err());
    }

    #[test]
    fn stage_then_drop_source_recheck_and_detect_replacement() {
        let home = TestHome::new();
        let raw = home.root().join("draft.gif");
        fs::write(&raw, GIF).unwrap();
        let params = input(&raw);
        let parsed = super::super::user_input::parse_ingress_submit_params(&params).unwrap();
        assert!(parsed.input[1].get("width").is_none());
        let stored = preflight("s", &params).unwrap();
        assert_eq!(stored["input"][1]["width"], 2);
        assert_eq!(stored["input"][1]["height"], 3);
        fs::remove_file(raw).unwrap();
        let restored: Value =
            serde_json::from_slice(&serde_json::to_vec(&stored).unwrap()).unwrap();
        revalidate("s", &restored, None).unwrap();
        assert_eq!(preflight("s", &restored).unwrap(), restored);
        assert_eq!(
            super::super::user_input::parse_user_input_submit_params(&restored)
                .unwrap()
                .input,
            restored["input"].as_array().unwrap().clone()
        );
        assert!(preflight("another", &restored).is_err());
        assert!(revalidate("another", &restored, None).is_err());
        assert!(prepare("s", &restored, Some("no-marker"), false).is_err());
        let path = Path::new(restored["input"][1]["path"].as_str().unwrap());
        assert_eq!(fs::read(path).unwrap(), GIF);
        fs::write(path, b"GIF89a\x02\0\x03\0twin").unwrap();
        assert!(revalidate("s", &restored, None).is_err());
        assert!(preflight("s", &restored).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn final_check_rejects_redirected_parent_even_with_the_same_image_inode() {
        let home = TestHome::new();
        let raw = home.root().join("draft.gif");
        fs::write(&raw, GIF).unwrap();
        let frozen = preflight("s", &input(&raw)).unwrap();
        let proof = inspect("s", &frozen, None).unwrap();
        let image = Path::new(frozen["input"][1]["path"].as_str().unwrap());
        let parent = image.parent().unwrap();
        let moved = parent.with_file_name("moved");
        fs::rename(parent, &moved).unwrap();
        std::os::unix::fs::symlink(moved, parent).unwrap();
        assert_eq!(FileStamp::of(image).as_ref(), Some(&proof.images[0].stamp));
        assert!(proof.confirm("s", &frozen, None).is_err());
    }

    #[test]
    fn inspected_media_rechecks_sender_and_path_before_routing() {
        use crate::management::users::{UserStore, OWNER};
        let home = TestHome::new();
        let clients = ClientTokenStore::open_default().unwrap();
        let id = clients.issue("test-media").unwrap().token_id;
        UserStore::beside(&clients)
            .bind_token(&id, Some(OWNER), "cli")
            .unwrap();
        let raw = home.root().join("inspect.gif");
        fs::write(&raw, GIF).unwrap();
        let frozen = preflight("s", &input(&raw)).unwrap();
        let mut proof = inspect("s", &frozen, Some(&id)).unwrap();
        proof.confirm("s", &frozen, Some(&id)).unwrap();
        let mut changed = frozen.clone();
        changed["input"][1]["path"] = json!(raw);
        assert!(proof
            .snapshots(changed["input"].as_array().unwrap())
            .is_err());
        let snapshots = proof
            .snapshots(frozen["input"].as_array().unwrap())
            .unwrap();
        assert_eq!(snapshots[0].bytes, GIF);
        assert_eq!(snapshots[0].input_index, 1);
        clients.set_scope(&id, DeviceScope::Chat).unwrap();
        assert!(proof.confirm("s", &frozen, Some(&id)).is_err());
        clients.revoke(&id).unwrap();
        assert!(proof.confirm("s", &frozen, Some(&id)).is_err());

        let path = Path::new(frozen["input"][1]["path"].as_str().unwrap());
        #[cfg(unix)]
        {
            let replacement = home.root().join("new.gif");
            fs::write(&replacement, b"GIF89a\x02\0\x03\0twin").unwrap();
            fs::rename(replacement, path).unwrap();
            assert!(proof.confirm("s", &frozen, None).is_err());
        }
        #[cfg(windows)]
        assert!(fs::write(path, b"GIF89a\x02\0\x03\0twin").is_err());
    }

    #[test]
    fn unsupported_references_are_not_silently_stripped_or_fetched() {
        let _home = TestHome::new();
        let mut params =
            json!({"input":[{"type":"text","text":"test"}],"fileAttachments":[{"fileId":"fake"}]});
        assert_eq!(
            preflight("s", &params).unwrap_err().code,
            "attachment_read_unavailable"
        );
        params.as_object_mut().unwrap().remove("fileAttachments");
        params["input"] = json!([{"type":"image","url":"https://example.invalid/test.png"}]);
        assert_eq!(
            preflight("s", &params).unwrap_err().code,
            "attachmentUploadRequired"
        );
        params["input"][0]["url"] = json!("data:image/gif;base64,R0lGODlh");
        assert_eq!(preflight("s", &params).unwrap(), params);
        assert!(prepare("s", &params, Some("chat"), true).is_err());
        params["input"][0]["url"] = json!("data:image/png;base64,R0lGODlh");
        assert!(preflight("s", &params).is_err());
    }

    #[test]
    fn dispatch_rejects_downgrade_rebinding_and_revocation() {
        use crate::management::users::{UserStore, OWNER};
        let _home = TestHome::new();
        let clients = ClientTokenStore::open_default().unwrap();
        let users = UserStore::beside(&clients);
        let id = clients.issue("test").unwrap().token_id;
        users.bind_token(&id, Some(OWNER), "cli").unwrap();
        let token = Some(id.as_str());
        for path in [clients.tokens_path(), users.path()] {
            let saved = path.with_extension("saved");
            std::fs::rename(&path, &saved).unwrap();
            std::fs::create_dir(&path).unwrap();
            let error = check_token(token, true).unwrap_err();
            assert_eq!(error.code, "persistence_unavailable");
            assert!(error.retryable);
            std::fs::remove_dir(&path).unwrap();
            std::fs::rename(saved, path).unwrap();
        }
        assert!(token_authorized(token, true));
        let params = json!({"input":[{"type":"mention","name":"tool","path":"tool"}]});
        assert!(requires_full(&params));
        revalidate("s", &params, token).unwrap();
        clients.set_scope(&id, DeviceScope::Chat).unwrap();
        assert!(token_authorized(token, false));
        assert!(!token_authorized(token, true));
        assert!(revalidate("s", &params, token).is_err());
        clients.set_scope(&id, DeviceScope::Read).unwrap();
        assert!(!token_authorized(token, false));
        clients.set_scope(&id, DeviceScope::Full).unwrap();
        users.bind_token(&id, None, "cli").unwrap();
        assert!(!token_authorized(token, false));
        users.bind_token(&id, Some(OWNER), "cli").unwrap();
        assert!(token_authorized(token, true));
        clients.revoke(&id).unwrap();
        assert!(!token_authorized(token, false));
    }

    #[test]
    fn prepared_grant_checks_local_resources_without_issuing_rights() {
        use crate::session::model::{CutexSessionRecord, CutexSessionStore};
        let _home = TestHome::new();
        let _enabled = super::super::input_ledger::pin_enabled(Some(true));
        let host = crate::peers::pair::host();
        let mut store = CutexSessionStore::default();
        for id in ["cutex.s", "cutex.t"] {
            let mut record = CutexSessionRecord::new_at(
                id.into(),
                Some(format!("thread-{id}")),
                host.clone(),
                "/tmp".into(),
                None,
                "2026-08-10T00:00:00Z".into(),
            )
            .unwrap();
            record.agent_enabled = true;
            store.sessions.insert(id.into(), record);
        }
        crate::session::store::save_cutex_session_store(&store).unwrap();
        let params = json!({"clientUserMessageId":"m","input":[{"type":"text","text":"grant"}],
            "mentionGrants":{"version":1,"items":[{"intent":{"chipId":"chip",
               "recipient":{"sessionId":"cutex.s","hostId":host},"rights":["see"],"duration":"7d",
               "resource":{"kind":"agent","agent":{"sessionId":"cutex.t","hostId":host}}}}]}});
        assert_eq!(preflight("cutex.s", &params).unwrap(), params);
        assert!(requires_full(&params));
        assert!(prepare("cutex.s", &params, Some("chat"), true).is_err());
        assert_eq!(
            preflight("cutex.t", &params).unwrap_err().code,
            "invalidIntent"
        );
        let mut missing = params.clone();
        missing["mentionGrants"]["items"][0]["intent"]["resource"]["agent"]["sessionId"] =
            json!("cutex.missing");
        assert_eq!(
            preflight("cutex.s", &missing).unwrap_err().code,
            "resourceNotFound"
        );
        let mut changed = params.clone();
        changed["mentionGrants"]["items"][0]["intent"]["rights"] = json!(["delegate"]);
        assert_eq!(
            preflight("cutex.s", &changed).unwrap_err().code,
            "invalidIntent"
        );
        store.sessions.get_mut("cutex.t").unwrap().agent_enabled = false;
        crate::session::store::save_cutex_session_store(&store).unwrap();
        assert_eq!(
            revalidate("cutex.s", &params, None).unwrap_err().code,
            "resourceNotFound"
        );
        assert!(!crate::config::paths::runtime_dir()
            .unwrap()
            .join("mention-grants/mention-grants-v1.sqlite3")
            .exists());
    }

    #[cfg(unix)]
    #[test]
    fn reject_links_and_special_files_before_open() {
        let home = TestHome::new();
        let real = home.root().join("draft.gif");
        fs::write(&real, GIF).unwrap();
        let link = home.root().join("link.gif");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert!(preflight("s", &input(&link)).is_err());
        assert!(preflight("s", &input(Path::new("/dev/zero"))).is_err());
        let saved = preflight("s", &input(&real)).unwrap();
        let path = saved["input"][1]["path"].as_str().unwrap();
        fs::remove_file(path).unwrap();
        std::os::unix::fs::symlink(real, path).unwrap();
        assert!(revalidate("s", &saved, None).is_err());
    }
}
