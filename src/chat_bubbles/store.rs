use std::{
    collections::{BTreeMap, BTreeSet},
    io::{ErrorKind, Read},
};

use anyhow::{ensure, Result};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use semver::Version;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{files::Repository, validation};
use crate::{
    management::{instance, users},
    personal_assistants::Store,
};

const MIGRATION: &str = include_str!("schema.sql");
const MIGRATION_SHA256: &str = "4fdb785cbcf1cb077d679a77ccb1ac9cbbe19ea5b350a065e454ac42a0639c0d";
const UPLOADER_PACKS: i64 = 50;
const UPLOADER_BYTES: i64 = 200 * 1024 * 1024;
const HOST_BYTES: i64 = 1024 * 1024 * 1024;
pub(crate) const LIST_LIMIT: usize = 128;

#[derive(Debug)]
pub(crate) struct BubbleError {
    pub status: u16,
    pub code: &'static str,
    pub details: Value,
}

impl std::fmt::Display for BubbleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code)
    }
}
impl std::error::Error for BubbleError {}

pub(crate) fn error(status: u16, code: &'static str) -> anyhow::Error {
    BubbleError {
        status,
        code,
        details: json!({}),
    }
    .into()
}

pub(crate) fn storage_error(fault: anyhow::Error) -> anyhow::Error {
    use rusqlite::ErrorCode;
    for cause in fault.chain() {
        if cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.kind() == ErrorKind::StorageFull)
        {
            return error(507, "bubble_disk_full");
        }
        if let Some(code) = cause
            .downcast_ref::<rusqlite::Error>()
            .and_then(rusqlite::Error::sqlite_error_code)
        {
            match code {
                ErrorCode::DiskFull => return error(507, "bubble_disk_full"),
                ErrorCode::ConstraintViolation => return error(409, "bubble_storage_conflict"),
                _ => {}
            }
        }
    }
    fault
}

fn missing() -> anyhow::Error {
    error(404, "bubble_not_found")
}

pub(crate) fn valid_sha(sha: &str) -> bool {
    sha.len() == 64
        && sha
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

pub(crate) fn install_schema(conn: &mut Connection) -> Result<()> {
    install_library(conn)?;
    super::colors::install(conn)
}

fn install_library(conn: &mut Connection) -> Result<()> {
    if conn.table_exists(None, "cutex_chat_bubble_migration")? {
        return check_schema(conn);
    }
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if !tx.table_exists(None, "cutex_chat_bubble_migration")? {
        ensure!(
            format!("{:x}", Sha256::digest(MIGRATION)) == MIGRATION_SHA256,
            "chat bubble schema checksum mismatch"
        );
        tx.execute_batch(MIGRATION)?;
        tx.execute(
            "INSERT INTO cutex_chat_bubble_migration(version,sha256) VALUES (1,?1)",
            [MIGRATION_SHA256],
        )?;
    }
    check_schema(&tx)?;
    tx.commit()?;
    Ok(())
}

fn check_schema(conn: &Connection) -> Result<()> {
    let sha: String = conn.query_row(
        "SELECT sha256 FROM cutex_chat_bubble_migration WHERE version=1",
        [],
        |row| row.get(0),
    )?;
    ensure!(
        sha == MIGRATION_SHA256,
        "chat bubble migration checksum mismatch"
    );
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub id: String,
    pub sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Appearance {
    pub id: String,
    pub chat_bubble: Option<Selection>,
    pub chat_bubble_enabled: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Usage {
    kind: &'static str,
    id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Item {
    id: String,
    version: String,
    name: Value,
    sha256: String,
    format_version: u32,
    uploaded_by: String,
    added_at: String,
    animated: bool,
    bytes: u32,
    used_by: Vec<Usage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    newer_version: Option<NewerVersion>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct NewerVersion {
    version: String,
    sha256: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Page {
    bubbles: Vec<Item>,
    next_cursor: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Upload {
    pub id: String,
    pub version: String,
    pub sha256: String,
    #[serde(skip)]
    pub created: bool,
}

pub(super) fn pack_identity(conn: &Connection, sha256: &str) -> Result<Option<(String, String, String)>> {
    Ok(conn
        .query_row(
            "SELECT id,version,uploaded_by FROM cutex_chat_bubble_packs WHERE sha256=?1",
            [sha256],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?)
}

fn validate_selection(conn: &Connection, selection: &Selection) -> Result<()> {
    if !valid_sha(&selection.sha256) || !validation::valid_id(&selection.id) {
        return Err(error(400, "invalid_bubble_selection"));
    }
    let (id, _, _) = pack_identity(conn, &selection.sha256)?.ok_or_else(missing)?;
    if id != selection.id {
        return Err(error(400, "invalid_bubble_selection"));
    }
    Ok(())
}

fn assistants_selecting(conn: &Connection, sha: &str) -> Result<Vec<String>> {
    let mut query = conn.prepare("SELECT assistant_id FROM cutex_chat_bubble_assistants WHERE sha256=?1 ORDER BY assistant_id")?;
    let ids = query
        .query_map([sha], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(ids)
}

fn usage(
    conn: &Connection,
    shas: &str,
    active_users: &BTreeSet<String>,
) -> Result<BTreeMap<String, Vec<Usage>>> {
    let mut query = conn.prepare(
        "SELECT sha256,user_id,0 FROM cutex_chat_bubble_users WHERE sha256 IN (SELECT value FROM json_each(?1))
         UNION ALL SELECT sha256,assistant_id,1 FROM cutex_chat_bubble_assistants WHERE sha256 IN (SELECT value FROM json_each(?1))
         ORDER BY 1,3,2",
    )?;
    let mut rows = query.query([shas])?;
    let mut used: BTreeMap<String, Vec<Usage>> = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(1)?;
        let assistant: bool = row.get(2)?;
        if assistant || active_users.contains(&id) {
            let kind = if assistant {
                "personalAssistant"
            } else {
                "user"
            };
            used.entry(row.get(0)?)
                .or_default()
                .push(Usage { kind, id });
        }
    }
    Ok(used)
}

fn restrict_usage(items: &mut Vec<Usage>, viewer: &str) {
    if viewer != users::OWNER {
        items.retain(|item| item.kind == "user" && item.id == viewer);
    }
}

pub(crate) fn list(
    store: &Store,
    viewer: &str,
    active_users: &BTreeSet<String>,
    after: &str,
    limit: usize,
) -> Result<Page> {
    if (!after.is_empty() && !valid_sha(after)) || !(1..=LIST_LIMIT).contains(&limit) {
        return Err(error(400, "bubble_list_page_invalid"));
    }
    let mut conn = store.connection()?;
    let tx = conn.transaction()?;
    let mut query = tx.prepare(
        "SELECT id,version,name,sha256,uploaded_by,added_at,animated,bytes FROM cutex_chat_bubble_packs WHERE sha256>?1 ORDER BY sha256 LIMIT ?2",
    )?;
    let rows = query.query_map(params![after, limit as u32 + 1], |r| {
        Ok((
            r.get::<_, String>(2)?,
            Item {
                id: r.get(0)?,
                version: r.get(1)?,
                name: Value::Null,
                sha256: r.get(3)?,
                format_version: 1,
                uploaded_by: r.get(4)?,
                added_at: r.get(5)?,
                animated: r.get(6)?,
                bytes: r.get(7)?,
                used_by: Vec::new(),
                newer_version: None,
            },
        ))
    })?;
    let mut bubbles = rows
        .map(|row| {
            let (name, mut item) = row?;
            item.name = serde_json::from_str(&name)?;
            Ok(item)
        })
        .collect::<Result<Vec<_>>>()?;
    let next_cursor = if bubbles.len() > limit {
        bubbles.pop();
        bubbles.last().map(|item| item.sha256.clone())
    } else {
        None
    };
    let shas = serde_json::to_string(
        &bubbles
            .iter()
            .map(|item| item.sha256.as_str())
            .collect::<Vec<_>>(),
    )?;
    let mut used = usage(&tx, &shas, active_users)?;
    let mut latest = latest_versions(&tx, &shas)?;
    for item in &mut bubbles {
        item.used_by = used.remove(&item.sha256).unwrap_or_default();
        restrict_usage(&mut item.used_by, viewer);
        item.newer_version = latest
            .remove(&item.sha256)
            .filter(|newest| newest.sha256 != item.sha256);
    }
    Ok(Page {
        bubbles,
        next_cursor,
    })
}

fn latest_versions(conn: &Connection, shas: &str) -> Result<BTreeMap<String, NewerVersion>> {
    let mut query = conn.prepare(
        "SELECT old.sha256,new.version,new.sha256
         FROM cutex_chat_bubble_packs old JOIN cutex_chat_bubble_packs new
         ON new.uploaded_by=old.uploaded_by AND new.id=old.id WHERE old.sha256 IN (SELECT value FROM json_each(?1))",
    )?;
    let mut rows = query.query([shas])?;
    let mut latest = BTreeMap::<String, (Version, String)>::new();
    while let Some(row) = rows.next()? {
        let old: String = row.get(0)?;
        let version = Version::parse(&row.get::<_, String>(1)?)?;
        if latest
            .get(&old)
            .is_none_or(|(current, _)| version.cmp_precedence(current).is_gt())
        {
            latest.insert(old, (version, row.get(2)?));
        }
    }
    Ok(latest
        .into_iter()
        .map(|(old, (version, sha256))| {
            (
                old,
                NewerVersion {
                    version: version.to_string(),
                    sha256,
                },
            )
        })
        .collect())
}

pub(crate) fn get(store: &Store, sha: &str, with_body: bool) -> Result<(usize, Option<Vec<u8>>)> {
    if !valid_sha(sha) {
        return Err(missing());
    }
    let files = with_body
        .then(|| Repository::read_lock(store.bubble_pack_root()))
        .transpose()?;
    let size: u32 = store
        .connection()?
        .query_row(
            "SELECT bytes FROM cutex_chat_bubble_packs WHERE sha256=?1",
            [sha],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    let bytes = if let Some(files) = files {
        let file = files.open(sha)?;
        drop(files);
        let mut bytes = Vec::with_capacity(size as usize);
        file.take(u64::from(size) + 1).read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() == size as usize,
            "bubble archive size differs from metadata"
        );
        Some(bytes)
    } else {
        None
    };
    Ok((size as usize, bytes))
}

pub(crate) fn upload(
    store: &Store,
    uploader: &str,
    expected_sha: Option<&str>,
    bytes: &[u8],
) -> Result<Upload> {
    let manifest = validation::validate(bytes)
        .map_err(|invalid| error(if invalid.0 == "too_big" { 413 } else { 400 }, invalid.0))?;
    let sha256 = format!("{:x}", Sha256::digest(bytes));
    if expected_sha.is_some_and(|expected| expected != sha256) {
        return Err(error(400, "bubble_sha_mismatch"));
    }
    let files = Repository::lock(store.bubble_pack_root())?;
    let mut conn = store.connection()?;
    recover_files(&files, &conn)?;
    if let Some((id, version, _)) = pack_identity(&conn, &sha256)? {
        return Ok(Upload {
            id,
            version,
            sha256,
            created: false,
        });
    }

    let earlier = earlier_versions(&conn, uploader, &manifest)?;
    let result = (|| {
        files.stage(&sha256, bytes)?;
        insert_pack(
            &mut conn,
            uploader,
            &manifest,
            &sha256,
            bytes.len(),
            &earlier,
        )
    })();
    recover_after_write(&files, &conn);
    drop(files);
    let (user_changed, assistants) = result?;
    if store.publish_events() {
        publish_library();
        if user_changed {
            publish_user(uploader);
        }
        for assistant_id in assistants {
            publish_assistant(&assistant_id);
            crate::management::v2::documents::publish_host_event(
                crate::personal_assistants::CHANGED_EVENT,
                json!({"assistantId": assistant_id, "areas": ["assistant"]}),
            );
        }
    }
    Ok(Upload {
        id: manifest.id,
        version: manifest.version.to_string(),
        sha256,
        created: true,
    })
}

fn earlier_versions(
    conn: &Connection,
    uploader: &str,
    manifest: &validation::Validated,
) -> Result<Vec<String>> {
    let mut query = conn.prepare(
        "SELECT sha256,version FROM cutex_chat_bubble_packs WHERE uploaded_by=?1 AND id=?2",
    )?;
    let mut rows = query.query(params![uploader, manifest.id])?;
    let mut earlier = Vec::new();
    while let Some(row) = rows.next()? {
        match Version::parse(&row.get::<_, String>(1)?)?.cmp_precedence(&manifest.version) {
            std::cmp::Ordering::Equal => return Err(error(409, "bubble_version_conflict")),
            std::cmp::Ordering::Less => earlier.push(row.get(0)?),
            std::cmp::Ordering::Greater => {}
        }
    }
    Ok(earlier)
}

fn insert_pack(
    conn: &mut Connection,
    uploader: &str,
    manifest: &validation::Validated,
    sha: &str,
    bytes: usize,
    earlier: &[String],
) -> Result<(bool, Vec<String>)> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let at = instance::now_utc();
    tx.execute(
        "INSERT INTO cutex_chat_bubble_packs (sha256,id,version,name,uploaded_by,added_at,animated,bytes)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        params![sha, manifest.id, manifest.version.to_string(), serde_json::to_string(&manifest.name)?,
            uploader, at, manifest.animated, bytes as u32],
    )?;
    let mut user_changed = false;
    let mut assistants = Vec::new();
    for old_sha in earlier {
        user_changed |= tx.execute(
            "UPDATE cutex_chat_bubble_users SET sha256=?1 WHERE sha256=?2 AND user_id=?3",
            params![sha, old_sha, uploader],
        )? != 0;
        if uploader == users::OWNER {
            migrate_assistants(&tx, old_sha, sha, &at, &mut assistants)?;
        }
        retire_unused(&tx, old_sha)?;
    }
    if let Some(quota) = exceeded_quota(&tx, uploader)? {
        tx.rollback()?;
        return Err(quota.refusal(conn, uploader)?);
    }
    tx.commit()?;
    Ok((user_changed, assistants))
}

fn migrate_assistants(
    tx: &Transaction<'_>,
    old_sha: &str,
    sha: &str,
    at: &str,
    changed: &mut Vec<String>,
) -> Result<()> {
    for id in assistants_selecting(tx, old_sha)? {
        Store::record_bubble_upgrade(tx, &id, old_sha, sha, at)?;
        changed.push(id);
    }
    tx.execute(
        "UPDATE cutex_chat_bubble_assistants SET sha256=?1 WHERE sha256=?2",
        params![sha, old_sha],
    )?;
    Ok(())
}

#[derive(Clone, Copy)]
enum Quota {
    Uploader,
    Host,
}

impl Quota {
    fn refusal(self, conn: &Connection, uploader: &str) -> Result<anyhow::Error> {
        let (code, limit_packs, limit_bytes, (packs, bytes)) = match self {
            Self::Uploader => (
                "bubble_uploader_quota_exceeded", Some(UPLOADER_PACKS), UPLOADER_BYTES,
                uploader_usage(conn, uploader)?,
            ),
            Self::Host => (
                "bubble_host_quota_exceeded", None, HOST_BYTES,
                conn.query_row(
                    "SELECT (SELECT count(*) FROM cutex_chat_bubble_packs),stored_bytes FROM cutex_chat_bubble_migration WHERE version=1",
                    [], |row| Ok((row.get(0)?, row.get(1)?)),
                )?,
            ),
        };
        Ok(BubbleError {
            status: 409,
            code,
            details: json!({
                "limit": {"packs": limit_packs, "bytes": limit_bytes},
                "usage": {"packs": packs, "bytes": bytes},
            }),
        }
        .into())
    }
}

fn uploader_usage(conn: &Connection, uploader: &str) -> Result<(i64, i64)> {
    Ok(conn.query_row(
        "SELECT count(*),coalesce(sum(bytes),0) FROM cutex_chat_bubble_packs WHERE uploaded_by=?1",
        [uploader],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?)
}

fn exceeded_quota(conn: &Connection, uploader: &str) -> Result<Option<Quota>> {
    let (count, bytes) = uploader_usage(conn, uploader)?;
    if count > UPLOADER_PACKS || bytes > UPLOADER_BYTES {
        return Ok(Some(Quota::Uploader));
    }
    let bytes: i64 = conn.query_row(
        "SELECT stored_bytes FROM cutex_chat_bubble_migration WHERE version=1",
        [],
        |row| row.get(0),
    )?;
    Ok((bytes > HOST_BYTES).then_some(Quota::Host))
}

fn retire_unused(conn: &Connection, sha: &str) -> Result<bool> {
    let removed = conn.execute(
        "DELETE FROM cutex_chat_bubble_packs WHERE sha256=?1
         AND NOT EXISTS(SELECT 1 FROM cutex_chat_bubble_users WHERE sha256=?1)
         AND NOT EXISTS(SELECT 1 FROM cutex_chat_bubble_assistants WHERE sha256=?1)",
        [sha],
    )? != 0;
    if removed {
        queue_removal(conn, sha)?;
    }
    Ok(removed)
}

fn queue_removal(conn: &Connection, sha: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO cutex_chat_bubble_removals(sha256) VALUES (?1)",
        [sha],
    )?;
    Ok(())
}

fn retire_if_superseded(conn: &Connection, sha: &str) -> Result<bool> {
    let shas = serde_json::to_string(&[sha])?;
    if latest_versions(conn, &shas)?
        .get(sha)
        .is_some_and(|newest| newest.sha256 != sha)
    {
        return retire_unused(conn, sha);
    }
    Ok(false)
}

fn recover_files(files: &Repository, conn: &Connection) -> Result<()> {
    files.remove_staging()?;
    if let Some(sha) = files.pending()? {
        if pack_identity(conn, &sha)?.is_none() {
            files.remove(&sha)?;
        }
        files.clear_pending()?;
    }
    loop {
        let mut query =
            conn.prepare("SELECT sha256 FROM cutex_chat_bubble_removals ORDER BY sha256 LIMIT 64")?;
        let shas = query
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(query);
        if shas.is_empty() {
            return Ok(());
        }
        for sha in shas {
            if pack_identity(conn, &sha)?.is_none() {
                files.remove(&sha)?;
            }
            conn.execute(
                "DELETE FROM cutex_chat_bubble_removals WHERE sha256=?1",
                [&sha],
            )?;
        }
    }
}

fn recover_after_write(files: &Repository, conn: &Connection) {
    if let Err(fault) = recover_files(files, conn) {
        eprintln!("Chat bubble file cleanup will retry: {fault:#}");
    }
}

pub(crate) fn delete(
    store: &Store,
    viewer: &str,
    sha: &str,
    users: &BTreeSet<String>,
) -> Result<()> {
    if !valid_sha(sha) {
        return Err(missing());
    }
    let files = Repository::lock(store.bubble_pack_root())?;
    let mut conn = store.connection()?;
    recover_files(&files, &conn)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (_, _, uploader) = pack_identity(&tx, sha)?.ok_or_else(missing)?;
    if viewer != users::OWNER && viewer != uploader {
        return Err(error(403, "bubble_delete_forbidden"));
    }
    let shas = serde_json::to_string(&[sha])?;
    let mut used_by = usage(&tx, &shas, users)?.remove(sha).unwrap_or_default();
    if !used_by.is_empty() {
        restrict_usage(&mut used_by, viewer);
        return Err(BubbleError {
            status: 409,
            code: "bubble_in_use",
            details: json!({"usedBy":used_by}),
        }
        .into());
    }
    tx.execute("DELETE FROM cutex_chat_bubble_packs WHERE sha256=?1", [sha])?;
    queue_removal(&tx, sha)?;
    tx.commit()?;
    recover_after_write(&files, &conn);
    drop(files);
    if store.publish_events() {
        publish_library();
    }
    Ok(())
}

fn read_user_appearance(conn: &Connection, subject: &str) -> Result<Appearance> {
    let item = conn
        .query_row(
            "SELECT u.enabled,p.id,p.sha256
         FROM cutex_chat_bubble_users u
         LEFT JOIN cutex_chat_bubble_packs p ON p.sha256=u.sha256 WHERE u.user_id=?1",
            [subject],
            |r| {
                Ok((
                    r.get::<_, bool>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .optional()?;
    let (enabled, id, sha) = item.unwrap_or((true, None, None));
    let chat_bubble = id.zip(sha).map(|(id, sha256)| Selection { id, sha256 });
    Ok(Appearance {
        id: subject.into(),
        chat_bubble,
        chat_bubble_enabled: enabled,
    })
}

pub(crate) fn user_appearance(store: &Store, subject: &str) -> Result<Appearance> {
    read_user_appearance(&store.connection()?, subject)
}

pub(crate) fn profile_appearances<'a>(
    subjects: impl IntoIterator<Item = &'a str>,
) -> Result<BTreeMap<String, Appearance>> {
    if !Store::present()? {
        return Ok(BTreeMap::new());
    }
    let store = Store::open_default()?;
    let conn = store.connection()?;
    subjects
        .into_iter()
        .map(|subject| Ok((subject.to_owned(), read_user_appearance(&conn, subject)?)))
        .collect()
}

pub(crate) fn remove_profile_appearance(subject: &str) -> Result<()> {
    if !Store::present()? {
        return Ok(());
    }
    let store = Store::open_default()?;
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let previous = read_user_appearance(&tx, subject)?.chat_bubble;
    tx.execute(
        "DELETE FROM cutex_chat_bubble_users WHERE user_id=?1",
        [subject],
    )?;
    super::colors::forget_viewer(&tx, subject)?;
    let retired = if let Some(previous) = previous {
        retire_if_superseded(&tx, &previous.sha256)?
    } else {
        false
    };
    tx.commit()?;
    if retired {
        finish_retirement(&store);
    }
    Ok(())
}

pub(crate) fn set_user(
    store: &Store,
    subject: &str,
    selection: Option<Option<Selection>>,
    enabled: Option<bool>,
) -> Result<Appearance> {
    let mut conn = store.connection()?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let before = read_user_appearance(&tx, subject)?;
    let chat_bubble = selection.unwrap_or_else(|| before.chat_bubble.clone());
    if let Some(ref selection) = chat_bubble {
        validate_selection(&tx, selection)?;
    }
    let next = Appearance {
        id: before.id.clone(),
        chat_bubble,
        chat_bubble_enabled: enabled.unwrap_or(before.chat_bubble_enabled),
    };
    let mut retired = false;
    if next != before {
        tx.execute(
            "INSERT INTO cutex_chat_bubble_users(user_id,sha256,enabled) VALUES (?1,?2,?3)
             ON CONFLICT(user_id) DO UPDATE SET sha256=excluded.sha256,enabled=excluded.enabled",
            params![
                subject,
                next.chat_bubble.as_ref().map(|bubble| &bubble.sha256),
                next.chat_bubble_enabled
            ],
        )?;
        if let Some(old) = &before.chat_bubble {
            if next.chat_bubble.as_ref() != Some(old) {
                retired = retire_if_superseded(&tx, &old.sha256)?;
            }
        }
    }
    tx.commit()?;
    if retired {
        finish_retirement(store);
    }
    if next != before && store.publish_events() {
        publish_user(subject);
    }
    Ok(next)
}

fn publish_user(user_id: &str) {
    crate::management::v2::documents::publish_host_event(
        CHANGED_EVENT,
        json!({"area": "user", "userId": user_id}),
    );
    crate::management::v2::documents::publish_host_event(
        crate::peers::profiles::USERS_CHANGED,
        json!({"userId": user_id, "reason": "chatBubble"}),
    );
}

pub(crate) const CHANGED_EVENT: &str = "cutex/chatBubbles/changed";

fn publish_library() {
    crate::management::v2::documents::publish_host_event(CHANGED_EVENT, json!({"area": "library"}));
}

pub(crate) fn publish_assistant(assistant_id: &str) {
    crate::management::v2::documents::publish_host_event(
        CHANGED_EVENT,
        json!({"area": "personalAssistant", "assistantId": assistant_id}),
    );
}

pub(crate) fn set_assistant(
    conn: &Connection,
    id: &str,
    selection: Option<&Selection>,
) -> Result<bool> {
    let previous: Option<String> = conn
        .query_row(
            "SELECT sha256 FROM cutex_chat_bubble_assistants WHERE assistant_id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(selection) = selection {
        validate_selection(conn, selection)?;
        conn.execute(
            "INSERT INTO cutex_chat_bubble_assistants(assistant_id,sha256) VALUES (?1,?2)
             ON CONFLICT(assistant_id) DO UPDATE SET sha256=excluded.sha256",
            params![id, selection.sha256],
        )?;
    } else {
        conn.execute(
            "DELETE FROM cutex_chat_bubble_assistants WHERE assistant_id=?1",
            [id],
        )?;
    }
    if let Some(previous) = previous {
        if selection.is_none_or(|next| next.sha256 != previous) {
            return retire_if_superseded(conn, &previous);
        }
    }
    Ok(false)
}

pub(crate) fn finish_retirement(store: &Store) {
    match Repository::lock(store.bubble_pack_root())
        .and_then(|files| recover_files(&files, &store.connection()?))
    {
        Ok(()) => {}
        Err(fault) => eprintln!("Chat bubble file cleanup will retry: {fault:#}"),
    }
    if store.publish_events() {
        publish_library();
    }
}

/// Run recovery once at Management startup, then rescan for versions that
/// became unused outside the normal assignment paths, including on rollback.
pub(crate) fn start_sweeper() -> Result<()> {
    use std::{thread, time::Duration};

    thread::Builder::new()
        .name("chat-bubble-sweep".into())
        .spawn(|| {
            let mut cursor = String::new();
            loop {
                let result = (|| -> Result<()> {
                    if !Store::default_root()?.join("chat-bubbles").is_dir() {
                        return Ok(());
                    }
                    let store = Store::open_default()?;
                    while let Some(next) = sweep_page(&store, &cursor)? {
                        cursor = next;
                        thread::sleep(Duration::from_millis(250));
                    }
                    cursor.clear();
                    Ok(())
                })();
                if let Err(fault) = result {
                    if !fault
                        .downcast_ref::<BubbleError>()
                        .is_some_and(|fault| fault.code == "bubble_library_busy")
                    {
                        eprintln!("Chat bubble retirement sweep will retry: {fault:#}");
                    }
                }
                thread::sleep(Duration::from_secs(60));
            }
        })?;
    Ok(())
}

pub(super) fn sweep_page(store: &Store, after: &str) -> Result<Option<String>> {
    const PAGE: usize = 64;

    let files = Repository::lock(store.bubble_pack_root())?;
    let mut conn = store.connection()?;
    recover_files(&files, &conn)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let shas = {
        let mut query = tx.prepare(
            "SELECT sha256 FROM cutex_chat_bubble_packs WHERE sha256>?1 ORDER BY sha256 LIMIT ?2",
        )?;
        let shas = query
            .query_map(params![after, PAGE as u32], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        shas
    };
    let latest = latest_versions(&tx, &serde_json::to_string(&shas)?)?;
    let mut retired = false;
    for (sha, newest) in latest {
        if sha != newest.sha256 {
            retired |= retire_unused(&tx, &sha)?;
        }
    }
    tx.commit()?;
    if retired {
        recover_after_write(&files, &conn);
    }
    drop(files);
    if retired && store.publish_events() {
        publish_library();
    }
    Ok(if shas.len() == PAGE {
        shas.last().cloned()
    } else {
        None
    })
}

pub(crate) fn assistant_selection(store: &Store, id: &str) -> Result<Option<Selection>> {
    Ok(store
        .connection()?
        .query_row(
            "SELECT p.id,p.sha256
         FROM cutex_chat_bubble_assistants a
         JOIN cutex_chat_bubble_packs p ON p.sha256=a.sha256 WHERE a.assistant_id=?1",
            [id],
            |r| {
                Ok(Selection {
                    id: r.get(0)?,
                    sha256: r.get(1)?,
                })
            },
        )
        .optional()?)
}

#[cfg(test)]
mod storage_tests {
    use super::*;

    #[test]
    fn storage_failures_receive_non_retryable_statuses() {
        let sqlite =
            |code| rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None).into();
        for (fault, expected) in [
            (
                std::io::Error::from(ErrorKind::StorageFull).into(),
                (507, "bubble_disk_full"),
            ),
            (
                sqlite(rusqlite::ffi::SQLITE_FULL),
                (507, "bubble_disk_full"),
            ),
            (
                sqlite(rusqlite::ffi::SQLITE_CONSTRAINT),
                (409, "bubble_storage_conflict"),
            ),
        ] {
            let mapped = storage_error(fault);
            let mapped = mapped.downcast_ref::<BubbleError>().unwrap();
            assert_eq!((mapped.status, mapped.code), expected);
        }
    }

    #[test]
    fn host_byte_cap_uses_the_transactional_total() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE pa_assistants (id TEXT PRIMARY KEY)")
            .unwrap();
        install_schema(&mut conn).unwrap();
        conn.execute(
            "UPDATE cutex_chat_bubble_migration SET stored_bytes=?1 WHERE version=1",
            [HOST_BYTES],
        )
        .unwrap();
        assert!(exceeded_quota(&conn, users::OWNER).unwrap().is_none());
        conn.execute("INSERT INTO cutex_chat_bubble_packs VALUES ('fixture','fixture','1.0.0','{}','owner','fixture',0,1)", []).unwrap();
        assert!(matches!(
            exceeded_quota(&conn, users::OWNER).unwrap(),
            Some(Quota::Host)
        ));
    }
}
