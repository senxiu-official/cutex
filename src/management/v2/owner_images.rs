//! Capture the bytes of local images before committing an owner message.
//! Only the authenticated owner submit path may supply the input paths.
use crate::platform::lock_accounting::checked_operation;
use anyhow::{ensure, Context};
use serde_json::Value;
use std::fs::File;
use std::io::Read;
use std::path::Path;

use super::attachments::{bytes_match, SUPPORTED_TYPES};

pub(super) const MAX_IMAGES: usize = 8;
pub(super) const MAX_IMAGE_BYTES: usize = 8 * 1024 * 1024;

pub(super) struct Snapshot {
    pub input_index: usize,
    pub mime: &'static str,
    pub bytes: Vec<u8>,
}

fn capture(input: &[Value]) -> Vec<Snapshot> {
    input
        .iter()
        .enumerate()
        .filter(|(_, part)| part["type"] == "localImage")
        .take(MAX_IMAGES)
        .filter_map(|(input_index, part)| capture_one(input_index, part).ok())
        .collect()
}

fn capture_one(input_index: usize, part: &Value) -> anyhow::Result<Snapshot> {
    let path = part["path"].as_str().context("attachmentUnavailable")?;
    let path = Path::new(path);
    ensure!(path.is_absolute(), "attachmentUnavailable");
    let file = File::open(path).map_err(|_| anyhow::anyhow!("attachmentUnavailable"))?;
    let metadata = file
        .metadata()
        .map_err(|_| anyhow::anyhow!("attachmentUnavailable"))?;
    ensure!(metadata.is_file(), "attachmentUnavailable");
    ensure!(
        metadata.len() <= MAX_IMAGE_BYTES as u64,
        "attachmentTooLarge"
    );
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_IMAGE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| anyhow::anyhow!("attachmentUnavailable"))?;
    ensure!(bytes.len() <= MAX_IMAGE_BYTES, "attachmentTooLarge");
    let mime = SUPPORTED_TYPES
        .iter()
        .find(|(mime, _)| bytes_match(mime, &bytes))
        .map(|&(mime, _)| mime)
        .context("attachmentUnsupportedFormat")?;
    Ok(Snapshot {
        input_index,
        mime,
        bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn captures_file_contents_in_message_order_before_the_original_changes() {
        let path = std::env::temp_dir().join(format!("cutex-owner-image-{}", uuid::Uuid::new_v4()));
        let png = b"\x89PNG\r\n\x1a\nimage";
        std::fs::write(&path, png).unwrap();
        let input = [
            json!({"type":"text","text":"inspect"}),
            json!({"type":"localImage","path":path}),
        ];
        let snapshots = capture(&input);
        std::fs::write(&path, b"changed").unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(snapshots[0].input_index, 1);
        assert_eq!(snapshots[0].mime, "image/png");
        assert_eq!(snapshots[0].bytes, png);
    }

    #[test]
    fn missing_and_excess_images_do_not_reject_owner_input() {
        let inputs = vec![json!({"type":"localImage","path":"missing"}); MAX_IMAGES + 1];
        assert!(capture(&inputs).is_empty());
    }

    #[test]
    fn thumbnail_requires_recipient_snapshot_and_exact_bytes() {
        let parent = std::env::temp_dir().join(format!("cutex-thumbnail-{}",uuid::Uuid::new_v4()));
        let session = "recipient";
        let bytes = b"GIF89aone";
        let digest = crate::asks::sha256_hex(bytes);
        let root = parent.join("recipients").join(crate::asks::sha256_hex(session.as_bytes()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join(format!("{digest}.gif"));
        std::fs::write(&path, bytes).unwrap();
        let image = serde_json::from_value(json!({
            "attachmentRef":"cutex:attachment/11111111-1111-4111-8111-111111111111",
            "mime":"image/gif","size":bytes.len(),"sha256":digest,"localPath":path,
            "origin":{"kind":"owner","sessionId":"sender","messageId":"owner-input"}
        })).unwrap();
        assert_eq!(read_received_snapshot(&parent,session,&image).unwrap(),Some(("image/gif",bytes.to_vec())));
        assert_eq!(read_received_snapshot(&parent,"another",&image).unwrap(),None);
        std::fs::write(path,b"GIF89atwo").unwrap();
        assert_eq!(read_received_snapshot(&parent,session,&image).unwrap(),None);
        std::fs::remove_dir_all(parent).unwrap();
    }
}

const IMAGE_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS owner_image_snapshots (
    session TEXT NOT NULL,
    message TEXT NOT NULL,
    input_index INTEGER NOT NULL,
    input_digest TEXT NOT NULL,
    ref_id TEXT NOT NULL UNIQUE,
    mime TEXT NOT NULL,
    bytes BLOB NOT NULL,
    PRIMARY KEY(session,message,input_index)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS owner_image_project(
    session TEXT NOT NULL, message TEXT NOT NULL, project TEXT NOT NULL,
    PRIMARY KEY(session,message,project)
) WITHOUT ROWID;";

const MERGED_IMAGE_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS owner_image_merge (
    session TEXT NOT NULL,
    message TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    binding TEXT NOT NULL,
    input_index INTEGER NOT NULL,
    ref_id TEXT NOT NULL,
    PRIMARY KEY(session,message,binding,input_index)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS owner_image_merge_ref ON owner_image_merge(session,ref_id);";

#[derive(Debug)]
struct AttachmentMessageConflict;

impl std::fmt::Display for AttachmentMessageConflict {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("attachmentMessageConflict")
    }
}

impl std::error::Error for AttachmentMessageConflict {}

pub fn input_error(stage: &str, error: &anyhow::Error) -> Option<super::user_input::UserInputExecutionError> {
    error.is::<AttachmentMessageConflict>().then(|| super::user_input::UserInputExecutionError {
        stage: stage.into(),
        code: "attachment_message_conflict".into(),
        message: "The attachment snapshot does not match this message input.".into(),
        retryable: false,
        details: serde_json::json!({}),
        outcome_unknown: false,
    })
}

fn existing(
    db: &rusqlite::Connection,
    session: &str,
    message: &str,
    digest: &str,
) -> anyhow::Result<Vec<Value>> {
    let mut q = db.prepare(
        "SELECT input_index,input_digest,ref_id,mime,length(bytes)
        FROM owner_image_snapshots WHERE session=?1 AND message=?2 ORDER BY input_index",
    )?;
    let mut rows = q.query(rusqlite::params![session, message])?;
    let mut refs = Vec::new();
    while let Some(row) = rows.next()? {
        ensure!(row.get::<_, String>(1)? == digest, AttachmentMessageConflict);
        let id: String = row.get(2)?;
        refs.push(serde_json::json!({
            "inputIndex":row.get::<_,i64>(0)?, "ref": format!("cutex:attachment/{id}"),
            "mime":row.get::<_,String>(3)?, "size":row.get::<_,i64>(4)?
        }));
    }
    Ok(refs)
}

fn has_merge_table(db: &rusqlite::Connection) -> anyhow::Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='owner_image_merge' AND type='table')", [], |r| r.get(0))?)
}

fn input_refs(db: &rusqlite::Connection, session: &str, message: &str, digest: &str, binding: Option<&str>) -> anyhow::Result<Vec<Value>> {
    let Some(binding) = binding else { return existing(db, session, message, digest); };
    let mut query = db.prepare_cached(
        "SELECT m.input_index,m.ref_id,s.mime,length(s.bytes) FROM owner_image_merge m
         JOIN owner_image_snapshots s ON s.session=m.session AND s.ref_id=m.ref_id
         WHERE m.session=?1 AND m.message=?2 AND m.input_digest=?3 AND m.binding=?4 ORDER BY m.input_index",
    )?;
    let rows = query.query_map(rusqlite::params![session,message,digest,binding], |row| {
        let id: String = row.get(1)?;
        Ok(serde_json::json!({"inputIndex":row.get::<_,i64>(0)?, "ref":format!("cutex:attachment/{id}"),
            "mime":row.get::<_,String>(2)?, "size":row.get::<_,i64>(3)?}))
    })?;
    let refs = rows.collect::<Result<Vec<_>, _>>()?;
    ensure!(!refs.is_empty(), AttachmentMessageConflict);
    Ok(refs)
}

/// Write the exact revised input's image positions before publishing its queue
/// identity. If the queue write fails, no identity points to the new rows.
/// The originals remain immutable and supply both the bytes and access scope.
/// The queue writer is acquired first. Never read or write it from an image
/// write transaction except through the queue transaction already held.
pub(super) fn stage_queue_input(
    session: &str,
    message: &str,
    digest: &str,
    input: &[Value],
    sources: &[(&super::user_input::UserInputQueueItem, &str, Option<&str>)],
) -> anyhow::Result<Option<String>> {
    if sources.is_empty() || !input.iter().any(|part| part["type"] == "localImage") {
        return Ok(None);
    }
    let parent = directory()?;
    if !parent.join("images.sqlite3").try_exists()? {
        return Ok(None);
    }
    let blocked = || super::user_input::QueueDependency::Writer(
        parent.join("images.sqlite3"), std::time::Duration::from_secs(10),
    );
    let mut db = open_with_timeout(&parent, std::time::Duration::ZERO)
        .map_err(|e| blocked().before_write(e))?;
    let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "owner_image")
        .map_err(|e| blocked().before_write(e))?;
    if has_merge_table(&tx)? {
        let active = sources.iter().find(|(item, _, _)| item.client_user_message_id == message)
            .and_then(|(_, _, binding)| *binding);
        tx.execute("DELETE FROM owner_image_merge WHERE session=?1 AND message=?2 AND binding IS NOT ?3",
            rusqlite::params![session,message,active])?;
    }
    let mut originals = Vec::new();
    for &(item, original_digest, binding) in sources {
        for reference in input_refs(&tx, session, &item.client_user_message_id, original_digest, binding)? {
            let index = reference["inputIndex"].as_u64().context("invalid owner image index")? as usize;
            let part = item.input.get(index).filter(|part| part["type"] == "localImage").context("invalid owner image index")?;
            originals.push(Some((&part["path"], reference)));
        }
    }
    let mut refs = Vec::new();
    for (index, part) in input.iter().enumerate().filter(|(_, part)| part["type"] == "localImage") {
        if let Some(original) = originals.iter_mut().find(|entry| entry.as_ref().is_some_and(|(path, _)| *path == &part["path"])) {
            let (_, mut reference) = original.take().expect("matched snapshot");
            reference["inputIndex"] = serde_json::json!(index);
            refs.push(reference);
        }
    }
    if refs.is_empty() {
        return Ok(None);
    }
    let binding = uuid::Uuid::new_v4().to_string();
    tx.execute_batch(MERGED_IMAGE_SCHEMA)?;
    for reference in &refs {
        let id = reference["ref"].as_str().and_then(|value| value.strip_prefix("cutex:attachment/")).context("invalid owner image reference")?;
        tx.execute("INSERT INTO owner_image_merge VALUES(?1,?2,?3,?4,?5,?6)",
            rusqlite::params![session,message,digest,binding,reference["inputIndex"].as_i64(),id])?;
    }
    tx.commit()?;
    Ok(Some(binding))
}

type BindingKey = (String, String, String);

/// Run under the queue writer so a provisional binding cannot become live
/// between checking its identity and deleting it. Original snapshots stay.
pub(super) fn prune_unbound_batch(
    after: &BindingKey,
    mut active: impl FnMut(&str, &str, &str) -> anyhow::Result<bool>,
) -> anyhow::Result<Option<BindingKey>> {
    let parent = directory()?;
    if !parent.join("images.sqlite3").try_exists()? { return Ok(None); }
    let blocked = || super::user_input::QueueDependency::Writer(
        parent.join("images.sqlite3"), std::time::Duration::from_secs(10),
    );
    let mut db = open_with_timeout(&parent, std::time::Duration::ZERO)
        .map_err(|e| blocked().before_write(e))?;
    if !has_merge_table(&db).map_err(|e| blocked().before_write(e))? { return Ok(None); }
    let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "owner_image_maintenance")
        .map_err(|e| blocked().before_write(e))?;
    let keys = {
        let mut query = tx.prepare("SELECT DISTINCT session,message,binding FROM owner_image_merge
            WHERE (session,message,binding) > (?1,?2,?3) ORDER BY session,message,binding LIMIT 64")?;
        let rows = query.query_map(rusqlite::params![after.0,after.1,after.2], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
        rows.collect::<Result<Vec<BindingKey>, _>>()?
    };
    for (session, message, binding) in &keys {
        if !active(session, message, binding)? {
            tx.execute("DELETE FROM owner_image_merge WHERE session=?1 AND message=?2 AND binding=?3",
                rusqlite::params![session,message,binding])?;
        }
    }
    tx.commit()?;
    Ok(keys.into_iter().last())
}

/// Persist a message's snapshots as a unit. Existing uploads and file paths
/// may disappear before a retry. Consult the immutable record before opening
/// the inputs, and recheck after acquiring the writer transaction.
pub(super) fn stage(
    db: &mut rusqlite::Connection,
    session: &str,
    message: &str,
    digest: &str,
    projects: &[String],
    input: &[Value],
) -> anyhow::Result<Vec<Value>> {
    stage_with_assistant(db, session, message, digest, projects, None, input)
}

fn stage_with_assistant(
    db: &mut rusqlite::Connection,
    session: &str,
    message: &str,
    digest: &str,
    projects: &[String],
    assistant: Option<&crate::personal_assistants::Assistant>,
    input: &[Value],
) -> anyhow::Result<Vec<Value>> {
    db.execute_batch(IMAGE_SCHEMA)?;
    let previous = existing(db, session, message, digest)?;
    if !previous.is_empty() {
        return Ok(previous);
    }
    let images = super::owner_ingress::inspected_snapshots(session, message, input)?
        .unwrap_or_else(|| capture(input));
    if images.is_empty() {
        return Ok(Vec::new());
    }
    // An unavailable directory grants no forwarding rights for this submission.
    let contacts = assistant.map(|pa|
        crate::personal_assistants::communications::image_contact_scope(pa).unwrap_or_default());
    let mut director_seats = Vec::new();
    let remote_seats = assistant.map(|pa|
        crate::personal_assistants::crosshost_outbox::image_director_scope(pa).unwrap_or_default());
    let directory = assistant.and_then(|_| crate::memory::load_agent_management_directory().ok());
    if let (Some(pa), Some(roster)) = (assistant, directory) {
        for (project, seat) in &roster.projects {
            if pa.requestable(project.as_str()).is_ok()
                && crate::memory::project_is_known(&roster, project)
            {
                director_seats.push((
                    project.as_str().to_owned(),
                    seat.authorized_director_session.as_str().to_owned(),
                    i64::try_from(seat.authority_epoch)?,
                ));
            }
        }
    }
    let tx = crate::platform::lock_accounting::runtime::Immediate::begin(db, "owner_image")?;
    let previous = existing(&tx, session, message, digest)?;
    if !previous.is_empty() {
        return Ok(previous);
    }
    for project in projects {
        tx.execute(
            "INSERT INTO owner_image_project(session,message,project) VALUES(?1,?2,?3)",
            rusqlite::params![session, message, project],
        )?;
    }
    if let Some(pa) = assistant {
        tx.execute_batch("CREATE TABLE IF NOT EXISTS owner_image_remote_scope (
            session TEXT NOT NULL,message TEXT NOT NULL,seats TEXT NOT NULL,PRIMARY KEY(session,message)) WITHOUT ROWID")?;
        tx.execute("INSERT INTO owner_image_remote_scope VALUES (?1,?2,?3)",
            rusqlite::params![session,message,serde_json::to_string(&remote_seats)?])?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS owner_image_pa_project (
            session TEXT NOT NULL,message TEXT NOT NULL,project TEXT NOT NULL,seat TEXT NOT NULL,epoch INTEGER NOT NULL,
            PRIMARY KEY(session,message,project)) WITHOUT ROWID")?;
        for (project, seat, epoch) in director_seats {
            tx.execute(
                "INSERT INTO owner_image_pa_project VALUES(?1,?2,?3,?4,?5)",
                rusqlite::params![session, message, project, seat, epoch],
            )?;
        }
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS owner_image_contact_scope (
            session TEXT NOT NULL, message TEXT NOT NULL, contacts TEXT NOT NULL,
            PRIMARY KEY(session,message)) WITHOUT ROWID",
        )?;
        tx.execute(
            "INSERT INTO owner_image_contact_scope VALUES (?1,?2,?3)",
            rusqlite::params![session, message, serde_json::to_string(&contacts)?],
        )?;
        tx.execute_batch("CREATE TABLE IF NOT EXISTS owner_image_assistant (
            session TEXT NOT NULL, message TEXT NOT NULL, assistant TEXT NOT NULL, home TEXT NOT NULL,
            revision INTEGER NOT NULL, PRIMARY KEY(session,message)) WITHOUT ROWID")?;
        tx.execute(
            "INSERT INTO owner_image_assistant VALUES (?1,?2,?3,?4,?5)",
            rusqlite::params![
                session,
                message,
                pa.id,
                pa.config.home_instance_id,
                i64::try_from(pa.revision)?
            ],
        )?;
    }
    for image in images {
        tx.execute(
            "INSERT INTO owner_image_snapshots
            (session,message,input_index,input_digest,ref_id,mime,bytes)
            VALUES (?1,?2,?3,?4,?5,?6,?7)",
            rusqlite::params![
                session,
                message,
                i64::try_from(image.input_index)?,
                digest,
                uuid::Uuid::new_v4().to_string(),
                image.mime,
                image.bytes
            ],
        )?;
    }
    let refs = existing(&tx, session, message, digest)?;
    tx.commit()?;
    Ok(refs)
}

#[cfg(test)]
mod store_tests {
    use super::*;
    #[test]
    fn unsupported_and_large_owner_files_stage_without_refs() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let input = [serde_json::json!({"type":"localImage","path":path})];
        std::fs::write(&path, b"BMbitmap").unwrap();
        let projects = ["project".to_owned()];
        assert!(stage(&mut db, "director", "bmp", "a", &projects, &input)
            .unwrap()
            .is_empty());
        File::create(&path)
            .unwrap()
            .set_len(MAX_IMAGE_BYTES as u64 + 1)
            .unwrap();
        assert!(stage(&mut db, "director", "large", "b", &projects, &input)
            .unwrap()
            .is_empty());
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn retry_reuses_original_without_reopening_original_path() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        let path = std::env::temp_dir().join(format!("cutex-owner-image-{}", uuid::Uuid::new_v4()));
        std::fs::write(&path, b"GIF89aFirst").unwrap();
        let input = [serde_json::json!({"type":"localImage","path":path})];
        let first = stage(&mut db, "director", "message", "digest", &[], &input).unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(
            stage(&mut db, "director", "message", "digest", &[], &input).unwrap(),
            first
        );
        assert_eq!(
            stage(&mut db, "director", "message", "other", &[], &input)
                .unwrap_err()
                .to_string(),
            "attachmentMessageConflict"
        );
        let bytes: Vec<u8> = db
            .query_row("SELECT bytes FROM owner_image_snapshots", [], |r| r.get(0))
            .unwrap();
        assert_eq!(bytes, b"GIF89aFirst");
    }
}

fn directory() -> anyhow::Result<std::path::PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join("owner-image-forward"))
}

fn open_database(directory: &Path) -> anyhow::Result<rusqlite::Connection> {
    open_with_timeout(directory, std::time::Duration::from_secs(10))
}

#[cfg(test)]
pub(crate) fn stage_for_proof_test(
    session: &str, params: &super::user_input::UserInputSubmitParams,
) -> anyhow::Result<rusqlite::Connection> {
    let mut db = open_database(&directory()?)?;
    stage(&mut db, session, &params.client_user_message_id,
        &super::user_input::input_identity_sha256(params)?, &["project".into()], &params.input)?;
    Ok(db)
}

fn open_with_timeout(directory: &Path, timeout: std::time::Duration) -> anyhow::Result<rusqlite::Connection> {
    crate::management::client_tokens::ensure_private_dir(directory)?;
    let db = rusqlite::Connection::open(directory.join("images.sqlite3"))?;
    db.busy_timeout(timeout)?;
    db.pragma_update(None, "journal_mode", "WAL")?;
    Ok(db)
}

/// Called only by the first-message identity registration. Subsequent
/// submissions cannot convert an existing non-owner message to an owner one.
pub(super) fn stage_owner_input(
    session: &str,
    params: &super::user_input::UserInputSubmitParams,
) -> anyhow::Result<bool> {
    use super::user_input::UserInputOriginKind;
    if !params.input.iter().any(|p| p["type"] == "localImage")
        || !crate::management::users::owner_input_is_authenticated()
        || matches!(
            params.origin.kind,
            UserInputOriginKind::Automation
                | UserInputOriginKind::AgentBus
                | UserInputOriginKind::Tui
        )
    {
        return Ok(false);
    }
    if let Some(fact) = super::user_input::user_input_repository()?
        .owner_instruction_delivery(session, &params.client_user_message_id)?
    {
        return Ok(fact.owner_image_source
            && fact.canonical_sha256 == super::user_input::input_identity_sha256(params)?);
    }
    let authority = crate::memory::load_agent_management_directory()?;
    let projects: Vec<String> = authority
        .projects
        .values()
        .filter(|p| {
            p.authorized_director_session.as_str() == session
                && crate::memory::project_is_known(&authority, &p.project_id)
        })
        .map(|p| p.project_id.as_str().to_owned())
        .collect();
    let assistant = if crate::personal_assistants::Store::present()? {
        crate::personal_assistants::Store::bound_session_for_listing(session)
            .ok()
            .filter(|pa| pa.session_id.as_deref() == Some(session) && pa.require_active().is_ok())
    } else {
        None
    };
    if projects.is_empty() && assistant.is_none() {
        return Ok(false);
    }
    let mut db = open_database(&directory()?)?;
    let refs = stage_with_assistant(
        &mut db,
        session,
        &params.client_user_message_id,
        &super::user_input::input_identity_sha256(params)?,
        &projects,
        assistant.as_ref(),
        &params.input,
    )?;
    Ok(!refs.is_empty())
}

/// Never create the database in response to a legacy message, a service
/// message or a read. Matching the registered digest prevents ID aliasing.
pub(super) fn message_refs(
    session: &str,
    params: &super::user_input::UserInputSubmitParams,
) -> anyhow::Result<Vec<Value>> {
    if !params.input.iter().any(|p| p["type"] == "localImage") {
        return Ok(vec![]);
    }
    let identity = super::user_input::user_input_repository()?
        .owner_instruction_delivery(session, &params.client_user_message_id)?;
    let Some(identity) = identity.filter(|f| f.owner_image_source) else {
        return Ok(Vec::new());
    };
    let digest = super::user_input::input_identity_sha256(params)?;
    ensure!(identity.canonical_sha256 == digest, AttachmentMessageConflict);
    let path = directory()?.join("images.sqlite3");
    if !path.try_exists()? {
        return Ok(vec![]);
    }
    let db =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(10))?;
    input_refs(&db, session, &params.client_user_message_id, &digest, identity.owner_image_merge.as_deref())
}

pub(super) fn received_image_path(path: &str) -> Option<(&str, &str)> {
    path.strip_prefix("/v2/sessions/")?.split_once("/received-images/")
        .filter(|(session,image)| !session.is_empty() && !session.contains('/') && !image.contains('/'))
}

pub(super) fn received_image(session: &str, id: &str) -> anyhow::Result<Option<(&'static str, Vec<u8>)>> {
    if !uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == id) { return Ok(None); }
    let parent = directory()?;
    let path = parent.join("images.sqlite3");
    if !path.try_exists()? { return Ok(None); }
    let db = rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let modes: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='image_message_modes' AND type='table')", [], |r| r.get(0))?;
    if !modes { return Ok(None); }
    let reference = format!("cutex:attachment/{id}");
    let mut q = db.prepare("SELECT sender,message FROM image_message_modes WHERE recipient=?1 AND images=1
        AND EXISTS(SELECT 1 FROM json_each(refs) WHERE value=?2)")?;
    let candidates = q.query_map(rusqlite::params![session,reference], |r| Ok((r.get::<_,String>(0)?, r.get::<_,String>(1)?)))?;
    for candidate in candidates {
        let (sender, message) = candidate?;
        if let Some(image) = confirmed_ask_image(&db, session, &sender, &message, &reference)? {
            return read_received_snapshot(&parent, session, &image);
        }
        let repo = super::agent_bus_state::agent_bus_message_repository()?;
        let source = repo.source_id_for_native(session,&message)?;
        let record = repo.snapshot_by_message_id(source.as_deref().unwrap_or(&message))?;
        let pinned = record.as_ref().and_then(|record| record.external_input.as_ref())
            .filter(|e| e.owner_id==session && e.version==3 && e.message.source.id==sender && e.message.id==message)
            .map(|e|e.semantic_sha256.clone());
        if let Some(image) = claude_received_image(&db,session,&sender,&message,&reference,pinned.as_deref())? {
            return read_received_snapshot(&parent,session,&image);
        }
        let Some(record) = record else { continue };
        let (Some(envelope), Some(receipt)) = (record.external_input, record.external_input_receipt) else { continue };
        if record.state != "delivered" || envelope.version != 3 || envelope.owner_id != session ||
            envelope.message.source.id != sender || envelope.message.id != message ||
            receipt.owner_id != session || receipt.message_id != message || receipt.semantic_sha256 != envelope.semantic_sha256 {
            continue;
        }
        if let Some(image) = envelope.message.images.iter().find(|image| image.attachment_ref == reference) {
            return read_received_snapshot(&parent, session, image);
        }
    }
    Ok(None)
}

fn claude_received_image(db: &rusqlite::Connection, session: &str, sender: &str, message: &str,
    reference: &str, bus_digest: Option<&str>) -> anyhow::Result<Option<crate::app_server::external_input::ExternalImage>> {
    use crate::app_server::external_input::{Envelope,Receipt};
    use rusqlite::OptionalExtension;
    let directory = crate::session::store::load_cutex_session_store_shared()?;
    let Some(adapter) = directory.sessions.get(session).and_then(|record|record.claude_session.as_ref()) else { return Ok(None) };
    let path = adapter.state_dir.join("state.sqlite3");
    if !path.is_file() { return Ok(None); }
    let adapter_db = rusqlite::Connection::open_with_flags(path,rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let supported: bool = adapter_db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='external_inputs')",[],|r|r.get(0))?;
    if !supported { return Ok(None); }
    let row: Option<(String,String)> = adapter_db.query_row("SELECT envelope,receipt FROM external_inputs WHERE
        thread_id=?1 AND message_id=?2 AND receipt IS NOT NULL",rusqlite::params![adapter.thread_id,message],
        |r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((envelope,receipt)) = row else { return Ok(None) };
    let e: Envelope = serde_json::from_str(&envelope)?;
    let r: Receipt = serde_json::from_str(&receipt)?;
    if e.validate().is_err() || e.version!=3 || e.owner_id!=session || e.thread_id!=adapter.thread_id ||
        e.message.id!=message || e.message.source.id!=sender || r.schema!="codex.external-input-receipt.v1" ||
        r.owner_id!=session || r.thread_id!=e.thread_id || r.message_id!=message || r.turn_id.is_empty() ||
        r.semantic_sha256!=e.semantic_sha256 || r.receipt_id!=r.digest_id() { return Ok(None); }
    if bus_digest != Some(e.semantic_sha256.as_str()) {
        let available:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='image_ask_receipts')",[],|r|r.get(0))?;
        if !available { return Ok(None); }
        let pinned:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM image_ask_receipts WHERE recipient=?1 AND sender=?2 AND message=?3 AND version=3 AND digest=?4)",
            rusqlite::params![session,sender,message,e.semantic_sha256],|r|r.get(0))?;
        if !pinned { return Ok(None); }
    }
    Ok(e.message.images.into_iter().find(|image|image.attachment_ref==reference))
}

fn confirmed_ask_image(db: &rusqlite::Connection, recipient: &str, sender: &str, message: &str, reference: &str)
    -> anyhow::Result<Option<crate::app_server::external_input::ExternalImage>> {
    use rusqlite::OptionalExtension;
    let available: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='image_ask_history')", [], |r| r.get(0))?;
    if !available { return Ok(None); }
    let descriptor: Option<String> = db.query_row("SELECT value FROM image_ask_history, json_each(images)
        WHERE recipient=?1 AND sender=?2 AND message=?3 AND persisted=1 AND json_extract(value,'$.attachmentRef')=?4",
        rusqlite::params![recipient,sender,message,reference], |r| r.get(0)).optional()?;
    Ok(descriptor.map(|body|serde_json::from_str(&body)).transpose()?)
}

/// Called only with a runtime response already validated for its binding and exact keys.
pub fn observe_image_status(status: &crate::app_server::external_input::Status) -> anyhow::Result<()> {
    let Some(receipt) = &status.receipt else { return Ok(()) };
    if status.delivery_state != crate::app_server::external_input::DeliveryState::ContextPersisted { return Ok(()); }
    let path = directory()?.join("images.sqlite3");
    if !path.try_exists()? { return Ok(()); }
    let db = rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let available: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='image_ask_history')", [], |r| r.get(0))?;
    if available {
        db.execute("UPDATE image_ask_history SET persisted=1 WHERE recipient=?1 AND thread=?2 AND message=?3 AND digest=?4 AND persisted=0",
            rusqlite::params![receipt.owner_id,receipt.thread_id,receipt.message_id,receipt.semantic_sha256])?;
    }
    Ok(())
}

fn read_received_snapshot(parent: &Path, session: &str, image: &crate::app_server::external_input::ExternalImage)
    -> anyhow::Result<Option<(&'static str, Vec<u8>)>> {
    let Some(&(mime, ext)) = SUPPORTED_TYPES.iter().find(|(mime, _)| *mime == image.mime) else { return Ok(None) };
    if image.size > MAX_IMAGE_BYTES as u64 || image.sha256.len() != 64 ||
        !image.sha256.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) { return Ok(None); }
    let root = parent.join("recipients").join(crate::asks::sha256_hex(session.as_bytes()));
    let path = root.join(format!("{}.{ext}", image.sha256));
    if path != image.local_path { return Ok(None); }
    let Ok(file) = File::open(path) else { return Ok(None) };
    if !file.metadata()?.is_file() || file.metadata()?.len() != image.size { return Ok(None); }
    let mut bytes = Vec::with_capacity(image.size as usize);
    file.take(image.size + 1).read_to_end(&mut bytes)?;
    Ok((bytes.len() as u64 == image.size && bytes_match(mime,&bytes) &&
        crate::asks::sha256_hex(&bytes) == image.sha256).then_some((mime,bytes)))
}

pub(super) fn annotate_history(session: &str, native: &mut Value) -> anyhow::Result<()> {
    let thread_id = native.pointer("/result/thread/id").and_then(Value::as_str).map(str::to_owned);
    let Some(turns) = native.pointer_mut("/result/thread/turns").and_then(Value::as_array_mut) else {
        return Ok(());
    };
    let path = directory()?.join("images.sqlite3");
    if !path.try_exists()? { return Ok(()); }
    let db = rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let present: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='owner_image_snapshots' AND type='table')", [], |r|r.get(0))?;
    if !present { return Ok(()); }
    let mut has_snapshots = db.prepare_cached(if has_merge_table(&db)? {
        "SELECT EXISTS(SELECT 1 FROM owner_image_snapshots WHERE session=?1 AND message=?2
         UNION ALL SELECT 1 FROM owner_image_merge WHERE session=?1 AND message=?2)"
    } else {
        "SELECT EXISTS(SELECT 1 FROM owner_image_snapshots WHERE session=?1 AND message=?2)"
    })?;
    for turn in turns {
        let turn_id = turn.get("id").and_then(Value::as_str).map(str::to_owned);
        let Some(items) = turn.get_mut("items").and_then(Value::as_array_mut) else { continue };
        for item in items {
            if item["type"] != "userMessage" { continue; }
            let Some(client_id) = item["clientId"].as_str() else { continue };
            let has_images: bool = has_snapshots.query_row(rusqlite::params![session,client_id], |row| row.get(0))?;
            if !has_images { continue; }
            let Some(fact) = super::user_input::user_input_repository()?
                .owner_instruction_delivery(session, client_id)? else { continue };
            if !fact.owner_image_source || !matches!(fact.delivery,
                Some(super::user_input::InputDelivery::Accepted { thread_id: ref thread, turn_id: ref bound, .. })
                if thread_id.as_ref() == Some(thread) && bound.as_ref().is_none_or(|id| turn_id.as_ref()==Some(id))) {
                continue;
            }
            let refs = match input_refs(&db, session, client_id, &fact.canonical_sha256, fact.owner_image_merge.as_deref()) {
                Err(error) if error.is::<AttachmentMessageConflict>() => continue,
                result => result?,
            };
            if !refs.is_empty() { item["attachmentRefs"] = serde_json::json!(refs); }
        }
    }
    Ok(())
}

fn accepted_image_binding(
    db: &rusqlite::Connection, session: &str, ref_id: &str, message: &str, digest: &str,
) -> anyhow::Result<bool> {
    use super::user_input::{user_input_repository, InputDelivery};
    let repo = user_input_repository()?;
    let accepted = |message: &str, digest: &str, binding: Option<&str>| -> anyhow::Result<bool> {
        Ok(repo.owner_instruction_delivery(session, message)?.is_some_and(|fact| {
            fact.owner_image_source && fact.canonical_sha256 == digest && fact.owner_image_merge.as_deref() == binding
                && matches!(fact.delivery, Some(InputDelivery::Accepted { .. }))
        }))
    };
    if accepted(message, digest, None)? {
        return Ok(true);
    }
    if !has_merge_table(db)? {
        return Ok(false);
    }
    let mut query = db.prepare_cached("SELECT DISTINCT message,input_digest,binding FROM owner_image_merge WHERE session=?1 AND ref_id=?2")?;
    let mut rows = query.query(rusqlite::params![session,ref_id])?;
    while let Some(row) = rows.next()? {
        if accepted(row.get_ref(0)?.as_str()?, row.get_ref(1)?.as_str()?, Some(row.get_ref(2)?.as_str()?))? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Verify original ingress, native acceptance, the current Director seat
/// and recipient membership, both at tool admission and at delivery.
pub fn authorized_images(sender: &str, recipient: &str, refs: &[String]) -> anyhow::Result<()> {
    use rusqlite::OptionalExtension;
    let denied = || anyhow::anyhow!("attachmentForwardDenied");
    if refs.is_empty() {
        return Ok(());
    }
    ensure!(
        refs.len() <= MAX_IMAGES && sender != recipient,
        "attachmentForwardDenied"
    );
    let authority = crate::memory::load_agent_management_directory()?;
    let project = crate::memory::project_for_session(&authority, recipient).ok_or_else(denied)?;
    if let Some(seat) = authority
        .projects
        .get(&project)
        .filter(|p| p.authorized_director_session.as_str() == recipient)
    {
        let pa = crate::personal_assistants::Store::bound_session_for_listing(sender)
            .map_err(|_| denied())?;
        pa.requestable(project.as_str()).map_err(|_| denied())?;
        let db = rusqlite::Connection::open_with_flags(
            directory()?.join("images.sqlite3"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .map_err(|_| denied())?;
        let mut seen = std::collections::HashSet::new();
        for reference in refs {
            ensure!(seen.insert(reference), "attachmentForwardDenied");
            let snapshot = assistant_snapshot(sender, &pa, reference)?;
            let eligible: bool = db
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM owner_image_pa_project WHERE
                session=?1 AND message=?2 AND project=?3 AND seat=?4 AND epoch=?5)",
                    rusqlite::params![
                        sender,
                        snapshot.message_id,
                        project.as_str(),
                        recipient,
                        i64::try_from(seat.authority_epoch)?
                    ],
                    |r| r.get(0),
                )
                .map_err(|_| denied())?;
            ensure!(eligible, "attachmentForwardDenied");
        }
        return Ok(());
    }
    ensure!(
        authority
            .projects
            .get(&project)
            .is_some_and(|p| p.authorized_director_session.as_str() == sender),
        "attachmentForwardDenied"
    );
    let path = directory()?.join("images.sqlite3");
    ensure!(path.try_exists()?, "attachmentForwardDenied");
    let db =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(std::time::Duration::from_secs(10))?;
    let mut seen = std::collections::HashSet::new();
    for reference in refs {
        let id = reference
            .strip_prefix("cutex:attachment/")
            .ok_or_else(denied)?;
        ensure!(
            uuid::Uuid::parse_str(id).is_ok_and(|uuid| uuid.to_string() == id) && seen.insert(id),
            "attachmentForwardDenied"
        );
        let (message,digest): (String,String) = db.query_row(
            "SELECT s.message,s.input_digest FROM owner_image_snapshots s JOIN owner_image_project p
                ON p.session=s.session AND p.message=s.message
                WHERE s.ref_id=?1 AND s.session=?2 AND p.project=?3",
            rusqlite::params![id,sender,project.as_str()],|r|Ok((r.get(0)?,r.get(1)?))
        ).optional()?.ok_or_else(denied)?;
        ensure!(
            accepted_image_binding(&db, sender, id, &message, &digest)?,
            "attachmentForwardDenied"
        );
    }
    Ok(())
}

/// Construct the runtime transport projection only after resolving the
/// authenticated sender and exact recipient. Paths never enter the task text.
pub(crate) struct AssistantSnapshot {
    pub message_id: String,
    pub mime: String,
    pub bytes: Vec<u8>,
    pub contact_scope: Vec<Value>,
    pub remote_seats: Vec<Value>,
}

/// Proves the original owner input only. PA destination and file-grant
/// checks are additional conditions before bytes can leave this host.
pub(crate) fn assistant_snapshot(
    sender: &str,
    assistant: &crate::personal_assistants::Assistant,
    reference: &str,
) -> anyhow::Result<AssistantSnapshot> {
    use rusqlite::OptionalExtension;
    let denied = || crate::personal_assistants::fault("attachmentForwardDenied");
    ensure!(
        assistant.session_id.as_deref() == Some(sender) && assistant.require_active().is_ok(),
        denied()
    );
    let id = reference
        .strip_prefix("cutex:attachment/")
        .ok_or_else(denied)?;
    ensure!(
        uuid::Uuid::parse_str(id).is_ok_and(|v| v.to_string() == id),
        denied()
    );
    let path = directory()?.join("images.sqlite3");
    match std::fs::metadata(&path) {
        Ok(meta) => ensure!(meta.is_file(), denied()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Err(denied()),
        Err(error) => return Err(error.into()),
    }
    let db =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let has_table: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='owner_image_assistant')", [], |r| r.get(0))?;
    ensure!(has_table, denied());
    let (message_id, digest, mime, bytes): (String, String, String, Vec<u8>) = db
        .query_row(
            "SELECT s.message,s.input_digest,s.mime,s.bytes FROM owner_image_snapshots s
         JOIN owner_image_assistant a ON a.session=s.session AND a.message=s.message
         WHERE s.session=?1 AND s.ref_id=?2 AND a.assistant=?3 AND a.home=?4 AND a.revision=?5",
            rusqlite::params![
                sender,
                id,
                assistant.id,
                assistant.config.home_instance_id,
                i64::try_from(assistant.revision)?
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?
        .ok_or_else(denied)?;
    ensure!(
        accepted_image_binding(&db, sender, id, &message_id, &digest)?,
        denied()
    );
    let scope: String = db
        .query_row(
            "SELECT contacts FROM owner_image_contact_scope WHERE session=?1 AND message=?2",
            rusqlite::params![sender, message_id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(denied)?;
    let raw:String=db.query_row("SELECT seats FROM owner_image_remote_scope WHERE session=?1 AND message=?2",
        rusqlite::params![sender,message_id],|r|r.get(0))?;
    Ok(AssistantSnapshot {
        message_id,
        mime,
        bytes,
        contact_scope: serde_json::from_str(&scope)?,
        remote_seats: serde_json::from_str(&raw)?,
    })
}

pub(crate) fn runtime_images(
    sender: &str,
    recipient: &str,
    refs: &[String],
) -> anyhow::Result<Vec<Value>> {
    authorized_images(sender, recipient, refs)?;
    materialize(sender, recipient, refs)
}

fn materialize(sender: &str, recipient: &str, refs: &[String]) -> anyhow::Result<Vec<Value>> {
    use sha2::{Digest, Sha256};
    if refs.is_empty() {
        return Ok(Vec::new());
    }
    let db = rusqlite::Connection::open_with_flags(
        directory()?.join("images.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let root = crate::launch::stock::ExternalInputBinding::image_snapshot_root(recipient)?;
    let mut images = Vec::with_capacity(refs.len());
    for reference in refs {
        let id = reference
            .strip_prefix("cutex:attachment/")
            .context("attachmentForwardDenied")?;
        let (message, mime, bytes): (String, String, Vec<u8>) = db.query_row(
            "SELECT message,mime,bytes FROM owner_image_snapshots WHERE session=?1 AND ref_id=?2",
            rusqlite::params![sender, id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let (_, ext) = SUPPORTED_TYPES
            .iter()
            .find(|(m, _)| *m == mime)
            .context("attachmentUnavailable")?;
        ensure!(
            bytes.len() <= MAX_IMAGE_BYTES && bytes_match(&mime, &bytes),
            "attachmentUnavailable"
        );
        let digest = format!("{:x}", Sha256::digest(&bytes));
        let path = root.join(format!("{digest}.{ext}"));
        // Atomic publication protects readers that are processing an earlier
        // delivery of the same file. A matching existing copy is immutable.
        if !path.try_exists()? {
            crate::config::atomic::write_private_bytes_atomic(&path, &bytes)?;
        }
        images.push(serde_json::json!({
            "attachmentRef":reference,"mime":mime,"size":bytes.len(),"sha256":digest,"localPath":path,
            "origin":{"kind":"owner","sessionId":sender,"messageId":message}
        }));
    }
    Ok(images)
}

pub fn project_to_envelope(
    e: &mut crate::app_server::external_input::Envelope,
    refs: &[String],
    capability: crate::app_server::external_input::ImageCapability,
) -> anyhow::Result<()> {
    use crate::app_server::external_input::{Delivery, SourceKind};
    if refs.is_empty() {
        return Ok(());
    }
    ensure!(
        e.message.source.kind == SourceKind::Agent,
        "attachmentForwardDenied"
    );
    authorized_images(&e.message.source.id, &e.owner_id, refs)?;
    let (images, reason) = pin_image_mode(&mut open_database(&directory()?)?, e, refs, capability)?;
    if e.message.delivery == Delivery::Soon {
        e.message.delivery = Delivery::AfterTurn;
    }
    if images {
        let descriptors = runtime_images(&e.message.source.id, &e.owner_id, refs)?;
        e.message.images = descriptors
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<_, _>>()?;
        e.version = 3;
    } else {
        append_pinned_fallback(&mut e.message.text, refs, reason.as_deref());
    }
    Ok(())
}

fn pin_image_mode(
    db: &mut rusqlite::Connection,
    e: &crate::app_server::external_input::Envelope,
    refs: &[String],
    capability: crate::app_server::external_input::ImageCapability,
) -> anyhow::Result<(bool, Option<String>)> {
    let tx = crate::platform::lock_accounting::runtime::Immediate::begin(db, "owner_image")?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS image_message_modes(recipient TEXT NOT NULL,
        sender TEXT NOT NULL, message TEXT NOT NULL, refs TEXT NOT NULL, images INTEGER NOT NULL,
        PRIMARY KEY(recipient,sender,message)) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS image_message_reasons(recipient TEXT NOT NULL,
        sender TEXT NOT NULL, message TEXT NOT NULL, reason TEXT NOT NULL,
        PRIMARY KEY(recipient,sender,message)) WITHOUT ROWID;",
    )?;
    let list = serde_json::to_string(refs)?;
    let reason = capability.reason_code();
    let inserted = tx.execute(
        "INSERT INTO image_message_modes VALUES(?1,?2,?3,?4,?5) ON CONFLICT DO NOTHING",
        rusqlite::params![e.owner_id, e.message.source.id, e.message.id, list, reason.is_none()],
    )?;
    if let Some(reason) = reason.filter(|_| inserted == 1) {
        tx.execute(
            "INSERT INTO image_message_reasons VALUES(?1,?2,?3,?4)",
            // Pin the template with the reason on first projection. Older rows
            // contain a bare reason (or no reason) and keep their exact digest.
            rusqlite::params![e.owner_id, e.message.source.id, e.message.id, format!("v2:{reason}")],
        )?;
    }
    let (previous, images, reason): (String, bool, Option<String>) = tx.query_row(
        "SELECT m.refs,m.images,r.reason FROM image_message_modes m LEFT JOIN image_message_reasons r
         USING(recipient,sender,message) WHERE m.recipient=?1 AND m.sender=?2 AND m.message=?3",
        rusqlite::params![e.owner_id, e.message.source.id, e.message.id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    ensure!(previous == list, "attachmentMessageConflict");
    tx.commit()?;
    Ok((images, reason))
}

/// A4 and legacy Claude transports do not have an image-mode ledger. Use
/// the durable message metadata rather than the currently installed version.
pub fn append_transport_fallback(text: &mut String, meta: &super::agent_bus_state::AgentBusMessageMeta) {
    let pinned = meta.image_fallback_v2.then_some("v2:runtime-no-images");
    append_pinned_fallback(text, &meta.facts.owner_image_refs, pinned);
}

#[test]
fn legacy_transport_replays_using_the_recorded_template() {
    use super::agent_bus_state::AgentBusMessageMeta;
    let mut meta: AgentBusMessageMeta = serde_json::from_value(serde_json::json!({
        "facts": {"ownerImageRefs":["cutex:attachment/example"]}
    })).unwrap();
    let mut text = "正文".to_string();
    append_transport_fallback(&mut text, &meta);
    assert_eq!(text, "正文\n附件：cutex:attachment/example（此模型无法看图）");
    meta.image_fallback_v2 = true;
    let current = serde_json::from_value(serde_json::to_value(&meta).unwrap()).unwrap();
    let mut text = "正文".to_string();
    append_transport_fallback(&mut text, &current);
    assert_eq!(text, "正文\n[image_unavailable reason=runtime-no-images] Attachment: cutex:attachment/example");
}

fn append_pinned_fallback(text: &mut String, refs: &[String], pinned: Option<&str>) {
    let reason = pinned.unwrap_or("此模型无法看图");
    for reference in refs {
        if let Some(code) = reason.strip_prefix("v2:") {
            text.push_str(&format!("\n[image_unavailable reason={code}] Attachment: {reference}"));
        } else {
            // Legacy projections are part of already accepted receipt digests.
            text.push_str(&format!("\n附件：{reference}（{reason}）"));
        }
    }
}
/// Only project a registered owner image when the transport item still
/// names the corresponding original input. Queue edits retain their own
/// input and ordinary message identities are never rewritten.
pub fn project_owner_input(
    command: &super::user_input::UserInputSubmitCommand,
    mut body: Value,
) -> anyhow::Result<Value> {
    let session = &command.cutex_session_id;
    let metadata = message_refs(session, &command.params)?;
    if metadata.is_empty() {
        return Ok(body);
    }
    let Some(parts) = body["input"].as_array_mut() else {
        return Ok(body);
    };
    let mut pos = 0usize;
    for item in metadata {
        let index = item["inputIndex"]
            .as_u64()
            .context("invalid owner image index")? as usize;
        let original = command
            .params
            .input
            .get(index)
            .context("invalid owner image index")?;
        let Some(offset) = parts[pos..].iter().position(|p| p == original) else {
            continue;
        };
        pos += offset;
        let reference = item["ref"]
            .as_str()
            .context("invalid owner image reference")?;
        let descriptors = materialize(session, session, &[reference.to_owned()])?;
        parts[pos]["path"] = descriptors[0]["localPath"].clone();
        parts.insert(
            pos + 1,
            serde_json::json!({"type":"text","text":format!("[image_reference] Attachment: {reference}")}),
        );
        pos += 2;
    }
    Ok(body)
}

/// Source deletion invalidates all new forwards. Recipient materializations
/// live in separate private directories so accepted images survive deletion
/// of the source, and are reclaimed when their own recipient is deleted.
pub(super) fn remove_session(session: &str) -> anyhow::Result<()> {
    crate::personal_assistants::communications::remove_recipient_images(session)?;
    remove_session_in(&directory()?, session)
}
fn remove_session_in(parent: &Path, session: &str) -> anyhow::Result<()> {
    use sha2::{Digest, Sha256};
    if !parent.try_exists()? {
        return Ok(());
    }
    if parent.join("images.sqlite3").try_exists()? {
        let mut db = open_database(&parent)?;
        let tx = crate::platform::lock_accounting::runtime::Immediate::begin(&mut db, "owner_image_maintenance")?;
        for (table, stmt) in [
            ("owner_image_merge", "DELETE FROM owner_image_merge WHERE session=?1"),
            ("owner_image_remote_scope","DELETE FROM owner_image_remote_scope WHERE session=?1"),
            (
                "owner_image_pa_project",
                "DELETE FROM owner_image_pa_project WHERE session=?1",
            ),
            (
                "owner_image_contact_scope",
                "DELETE FROM owner_image_contact_scope WHERE session=?1",
            ),
            (
                "owner_image_assistant",
                "DELETE FROM owner_image_assistant WHERE session=?1",
            ),
            (
                "owner_image_snapshots",
                "DELETE FROM owner_image_snapshots WHERE session=?1",
            ),
            (
                "owner_image_project",
                "DELETE FROM owner_image_project WHERE session=?1",
            ),
            (
                "image_ask_history",
                "DELETE FROM image_ask_history WHERE recipient=?1",
            ),
            (
                "image_ask_receipts",
                "DELETE FROM image_ask_receipts WHERE recipient=?1",
            ),
            (
                "image_message_modes",
                "DELETE FROM image_message_modes WHERE recipient=?1",
            ),
            (
                "image_message_reasons",
                "DELETE FROM image_message_reasons WHERE recipient=?1",
            ),
        ] {
            let present: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
                [table],
                |r| r.get(0),
            )?;
            if present {
                tx.execute(stmt, [session])?;
            }
        }
        tx.commit()?;
    }
    let root = parent
        .join("recipients")
        .join(format!("{:x}", Sha256::digest(session.as_bytes())));
    match checked_operation!(BulkDelete, std::fs::remove_dir_all(root)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod lifetime_tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn image_fallback_pins_reason_and_preserves_legacy_mode() {
        use crate::app_server::external_input::{Delivery, Envelope, ImageCapability, Message, Source, SourceKind};
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        let mut envelope = Envelope {
            version: 2,
            owner_id: "recipient".into(),
            thread_id: "thread".into(),
            runtime_generation: 1,
            message: Message {
                id: "new".into(),
                source: Source { kind: SourceKind::Agent, id: "sender".into() },
                event_type: "message".into(),
                text: "brief".into(),
                delivery: Delivery::AfterTurn,
                images: Vec::new(),
            },
            view: None,
            semantic_sha256: String::new(),
        };
        let refs = ["cutex:attachment/example".into()];
        let unknown = pin_image_mode(&mut db, &envelope, &refs, ImageCapability::Unknown).unwrap();
        assert_eq!(unknown, (false, Some("v2:image-capability-unknown".into())));
        assert_eq!(
            pin_image_mode(&mut db, &envelope, &refs, ImageCapability::Supported).unwrap(),
            unknown
        );
        let mut text = envelope.message.text.clone();
        append_pinned_fallback(&mut text, &refs, unknown.1.as_deref());
        assert_eq!(text, "brief\n[image_unavailable reason=image-capability-unknown] Attachment: cutex:attachment/example");
        db.execute("UPDATE image_message_reasons SET reason='image-capability-unknown'", []).unwrap();
        let old = pin_image_mode(&mut db, &envelope, &refs, ImageCapability::Supported).unwrap();
        let mut old_text = envelope.message.text.clone();
        append_pinned_fallback(&mut old_text, &refs, old.1.as_deref());
        assert_eq!(old_text, "brief\n附件：cutex:attachment/example（image-capability-unknown）");

        envelope.message.id = "old".into();
        db.execute(
            "INSERT INTO image_message_modes VALUES('recipient','sender','old',?1,0)",
            [serde_json::to_string(&refs).unwrap()],
        ).unwrap();
        let old = pin_image_mode(&mut db, &envelope, &refs, ImageCapability::Unknown).unwrap();
        assert_eq!(old, (false, None));
        let mut oldest = envelope.message.text.clone();
        append_pinned_fallback(&mut oldest, &refs, old.1.as_deref());
        assert_eq!(oldest, "brief\n附件：cutex:attachment/example（此模型无法看图）");
    }

    #[test]
    fn deleting_source_preserves_the_recipient_copy_until_its_own_deletion() {
        let parent = std::env::temp_dir().join(format!("cutex-images-{}", uuid::Uuid::new_v4()));
        let mut db = open_database(&parent).unwrap();
        let file = parent.join("input.gif");
        std::fs::write(&file, b"GIF89aimage").unwrap();
        let input = [serde_json::json!({"type":"localImage","path":file})];
        stage(&mut db, "source", "m", "d", &["project".into()], &input).unwrap();
        for owner in ["source", "recipient"] {
            let root = parent
                .join("recipients")
                .join(format!("{:x}", Sha256::digest(owner.as_bytes())));
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join("kept.gif"), b"GIF89aimage").unwrap();
        }
        remove_session_in(&parent, "source").unwrap();
        assert!(existing(&db, "source", "m", "d").unwrap().is_empty());
        let recipient = parent
            .join("recipients")
            .join(format!("{:x}", Sha256::digest(b"recipient")))
            .join("kept.gif");
        assert_eq!(std::fs::read(&recipient).unwrap(), b"GIF89aimage");
        remove_session_in(&parent, "recipient").unwrap();
        assert!(!recipient.exists());
        drop(db);
        std::fs::remove_dir_all(parent).unwrap();
    }
}

/// Pin the external status key before the native request. A status lookup
/// reads only this key and never needs to re-open the original owner image.
pub(crate) fn pin_ask_key(e: &crate::app_server::external_input::Envelope) -> anyhow::Result<()> {
    let db = open_database(&directory()?)?;
    db.execute_batch("CREATE TABLE IF NOT EXISTS image_ask_receipts(
        recipient TEXT NOT NULL, sender TEXT NOT NULL, message TEXT NOT NULL,
        version INTEGER NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(recipient,sender,message)) WITHOUT ROWID")?;
    db.execute(
        "INSERT INTO image_ask_receipts VALUES (?1,?2,?3,?4,?5) ON CONFLICT DO NOTHING",
        rusqlite::params![
            e.owner_id,
            e.message.source.id,
            e.message.id,
            e.version,
            e.semantic_sha256
        ],
    )?;
    let exact: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM image_ask_receipts WHERE recipient=?1 AND sender=?2
        AND message=?3 AND version=?4 AND digest=?5)",
        rusqlite::params![
            e.owner_id,
            e.message.source.id,
            e.message.id,
            e.version,
            e.semantic_sha256
        ],
        |r| r.get(0),
    )?;
    ensure!(exact, "attachmentMessageConflict");
    if e.version == 3 {
        db.execute_batch("CREATE TABLE IF NOT EXISTS image_ask_history(
            recipient TEXT NOT NULL,sender TEXT NOT NULL,message TEXT NOT NULL,thread TEXT NOT NULL,
            digest TEXT NOT NULL,images TEXT NOT NULL,persisted INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(recipient,sender,message)) WITHOUT ROWID")?;
        db.execute("INSERT INTO image_ask_history(recipient,sender,message,thread,digest,images)
            VALUES(?1,?2,?3,?4,?5,?6) ON CONFLICT DO NOTHING",
            rusqlite::params![e.owner_id,e.message.source.id,e.message.id,e.thread_id,e.semantic_sha256,serde_json::to_string(&e.message.images)?])?;
    }
    Ok(())
}

pub fn ask_key(
    recipient: &str,
    submission: &crate::asks::scheduler::Submission,
) -> anyhow::Result<Option<(u32, crate::app_server::external_input::MessageKey)>> {
    use rusqlite::OptionalExtension;
    if submission
        .view
        .as_ref()
        .and_then(|v| v.pointer("/data/ownerImageRefs"))
        .is_none()
    {
        return Ok(None);
    }
    let Some(sender) = submission.source_agent.as_ref() else {
        return Ok(None);
    };
    let path = directory()?.join("images.sqlite3");
    if !path.try_exists()? {
        return Ok(None);
    }
    let db =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let present:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='image_ask_receipts' AND type='table')",[],|r|r.get(0))?;
    if !present {
        return Ok(None);
    }
    Ok(db.query_row("SELECT version,digest FROM image_ask_receipts WHERE recipient=?1 AND sender=?2 AND message=?3",
        rusqlite::params![recipient,sender,submission.message_id],|r|Ok((r.get(0)?,crate::app_server::external_input::MessageKey{
            message_id:submission.message_id.clone(),semantic_sha256:r.get(1)?
        }))).optional()?)
}
