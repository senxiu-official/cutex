//! Owner-only browser directory. Row updates, revision and durable receipts share a transaction.
use super::model::{
    Color, Cursor, Entry, Field, Look, Mutation, OwnerProof, PagePosition, Stamp, SyncReply,
    SyncRequest, WireEntry, DEFAULT_ID, MAX_ACTIVE, MAX_CLOCK_JUMP, MAX_COUNTER, MAX_ENTRIES,
    PAGE_SIZE,
};
use crate::peers::store::Peer;
use crate::store::{db::StoreDb, domain::BROWSER_IDENTITIES};
use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc};

const SCHEMA: &str = "
CREATE TABLE directory (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    proof BLOB,
    enabled INTEGER NOT NULL,
    revision INTEGER NOT NULL,
    clock INTEGER NOT NULL
);
INSERT INTO directory VALUES (1, NULL, 1, 0, 0);
CREATE TABLE identities (
    id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL,
    deleted INTEGER NOT NULL,
    data BLOB NOT NULL
);
CREATE TABLE desktop_mutations (
    seq INTEGER PRIMARY KEY,
    id TEXT UNIQUE NOT NULL,
    digest BLOB NOT NULL
);
CREATE TABLE peer_receipts (
    instance_id TEXT PRIMARY KEY,
    pairing_digest TEXT NOT NULL,
    received_epoch TEXT,
    received_revision INTEGER,
    confirmed_revision INTEGER,
    confirmed_at TEXT,
    remote_state TEXT
);
PRAGMA user_version = 1;
";

const SCHEMA_V2: &str = "
ALTER TABLE directory ADD COLUMN snapshot_id TEXT NOT NULL DEFAULT '';
ALTER TABLE identities ADD COLUMN remote_delete INTEGER NOT NULL DEFAULT 1;
ALTER TABLE peer_receipts ADD COLUMN confirmed_epoch TEXT;
ALTER TABLE peer_receipts ADD COLUMN received_page BLOB;
PRAGMA user_version = 2;
";

#[derive(Default, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct View {
    desktop_registered: bool,
    sync_enabled: bool,
    revision: i64,
    identities: Vec<IdentityView>,
    deleted: Vec<DeletedView>,
    peers: Vec<PeerView>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct IdentityView {
    id: String,
    name: String,
    color: Option<Color>,
    #[serde(skip_serializing_if = "Option::is_none")]
    look: Option<Look>,
    revision: i64,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DeletedView {
    id: String,
    revision: i64,
    requires_local_cleanup_confirmation: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct PeerView {
    instance_id: String,
    label: String,
    state: &'static str,
    confirmed_revision: Option<i64>,
    confirmed_at: Option<String>,
}

#[derive(Debug)]
pub(crate) struct Fault(pub u16, pub &'static str);

impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.1)
    }
}
impl std::error::Error for Fault {}

#[derive(Debug)]
struct Meta {
    proof: Option<OwnerProof>,
    enabled: bool,
    revision: i64,
    clock: i64,
    snapshot_id: String,
}

impl Meta {
    fn load(sql: &Connection) -> Result<Self> {
        let (proof, enabled, revision, clock, snapshot_id): (Option<Vec<u8>>, _, _, _, _) = sql
            .query_row(
            "SELECT proof, enabled, revision, clock, snapshot_id FROM directory WHERE singleton=1",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )?;
        let proof = proof.as_deref().map(serde_json::from_slice).transpose()?;
        Ok(Self {
            proof,
            enabled,
            revision,
            clock,
            snapshot_id,
        })
    }

    fn save(&self, sql: &Connection) -> Result<()> {
        sql.execute(
            "UPDATE directory SET proof=?1, enabled=?2, revision=?3, clock=?4, snapshot_id=?5",
            params![
                self.proof.as_ref().map(serde_json::to_vec).transpose()?,
                self.enabled,
                self.revision,
                self.clock,
                self.snapshot_id
            ],
        )?;
        Ok(())
    }

    fn active(&self) -> bool {
        self.proof.is_some() && self.enabled
    }

    fn bump(&mut self) -> Result<()> {
        self.revision = increment(self.revision)?;
        self.snapshot_id = uuid::Uuid::new_v4().simple().to_string();
        Ok(())
    }

    fn cursor(&self) -> Cursor {
        Cursor {
            epoch: self.snapshot_id.clone(),
            revision: self.revision,
        }
    }
}

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
struct Progress {
    position: PagePosition,
    clock_ceiling: i64,
    clock_rejected: bool,
    complete: bool,
}

#[derive(Clone, Default, PartialEq, Eq)]
struct Receipt {
    received: Option<Cursor>,
    progress: Option<Progress>,
    confirmed_epoch: Option<String>,
    confirmed_revision: Option<i64>,
    confirmed_at: Option<String>,
    remote_state: Option<String>,
}

impl Receipt {
    fn load(sql: &Connection, peer: &Peer) -> Result<Self> {
        Ok(sql.query_row(
            "SELECT received_epoch, received_revision, confirmed_revision, confirmed_at, remote_state,
                    confirmed_epoch, received_page
             FROM peer_receipts WHERE instance_id=?1 AND pairing_digest=?2",
            params![peer.peer_id, peer.inbound_token_sha256],
            |row| {
                let epoch: Option<String> = row.get(0)?;
                let revision: Option<i64> = row.get(1)?;
                let received = epoch.zip(revision).map(|(epoch, revision)| Cursor { epoch, revision });
                Ok((Self {
                    received,
                    confirmed_revision: row.get(2)?,
                    confirmed_at: row.get(3)?,
                    remote_state: row.get(4)?,
                    confirmed_epoch: row.get(5)?,
                    progress: None,
                }, row.get::<_, Option<Vec<u8>>>(6)?))
            },
        ).optional()?.map(|(mut receipt, progress)| -> Result<Self> {
            receipt.progress = progress.as_deref().map(serde_json::from_slice).transpose()?;
            Ok(receipt)
        }).transpose()?.unwrap_or_default())
    }

    fn save(&self, sql: &Connection, peer: &Peer) -> Result<()> {
        sql.execute(
            "INSERT INTO peer_receipts (instance_id,pairing_digest,received_epoch,received_revision,
                 confirmed_revision,confirmed_at,remote_state,confirmed_epoch,received_page)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(instance_id) DO UPDATE SET pairing_digest=excluded.pairing_digest,
               received_epoch=excluded.received_epoch, received_revision=excluded.received_revision,
               confirmed_revision=excluded.confirmed_revision, confirmed_at=excluded.confirmed_at,
               remote_state=excluded.remote_state, confirmed_epoch=excluded.confirmed_epoch,
               received_page=excluded.received_page",
            params![
                peer.peer_id,
                peer.inbound_token_sha256,
                self.received.as_ref().map(|c| c.epoch.as_str()),
                self.received.as_ref().map(|c| c.revision),
                self.confirmed_revision,
                self.confirmed_at,
                self.remote_state,
                self.confirmed_epoch,
                self.progress.as_ref().map(serde_json::to_vec).transpose()?
            ],
        )?;
        Ok(())
    }
}

pub(crate) struct Store(Arc<StoreDb>);

impl Store {
    pub fn existing(home: &Path) -> Result<Option<Self>> {
        if home.join(BROWSER_IDENTITIES.path).try_exists()? {
            Self::open(home).map(Some)
        } else {
            Ok(None)
        }
    }

    pub fn open(home: &Path) -> Result<Self> {
        let path = home.join(BROWSER_IDENTITIES.path);
        if !path.try_exists()? {
            crate::management::client_tokens::ensure_private_dir(
                path.parent().context("browser identity store directory")?,
            )?;
        }
        let db = StoreDb::open(&BROWSER_IDENTITIES, home)?;
        let version =
            |sql: &Connection| sql.pragma_query_value(None, "user_version", |r| r.get::<_, u32>(0));
        if db.read(|tx| Ok(version(tx.sql())?))? != 2 {
            db.write(|tx| {
                let sql = tx.sql();
                let old = version(sql)?;
                match old {
                    0 => sql.execute_batch(SCHEMA)?,
                    1 | 2 => {}
                    _ => anyhow::bail!("unsupported browser identity store version"),
                }
                if old < 2 {
                    sql.execute_batch(SCHEMA_V2)?;
                    sql.execute(
                        "UPDATE directory SET snapshot_id=?1 WHERE singleton=1",
                        [uuid::Uuid::new_v4().simple().to_string()],
                    )?;
                }
                Ok(())
            })?;
        }
        Ok(Self(db))
    }

    pub fn empty() -> View {
        View {
            sync_enabled: true,
            ..View::default()
        }
    }

    pub fn register_desktop(&self, proof: OwnerProof) -> Result<()> {
        self.settings(Some(proof), None)
    }

    pub fn set_sync(&self, enabled: bool) -> Result<()> {
        self.settings(None, Some(enabled))
    }

    fn settings(&self, proof: Option<OwnerProof>, enabled: Option<bool>) -> Result<()> {
        self.0.write(|tx| {
            let sql = tx.sql();
            let mut meta = Meta::load(sql)?;
            let next_enabled = enabled.unwrap_or(meta.enabled);
            let proof = proof.or_else(|| meta.proof.clone());
            if proof != meta.proof || next_enabled != meta.enabled {
                meta.proof = proof;
                meta.enabled = next_enabled;
                meta.bump()?;
                meta.save(sql)?;
            }
            Ok(())
        })
    }

    pub fn view(&self, peers: &[(Peer, bool)]) -> Result<View> {
        self.0.read(|tx| {
            let sql = tx.sql();
            let meta = Meta::load(sql)?;
            let mut view = View {
                desktop_registered: meta.proof.is_some(),
                sync_enabled: meta.enabled,
                revision: meta.revision,
                ..View::default()
            };
            let mut after = String::new();
            loop {
                let page = entries(sql, &after, PAGE_SIZE)?;
                let Some(last) = page.last() else {
                    break;
                };
                after.clone_from(&last.id);
                for row in page {
                    match row.data {
                        Entry::Deleted => view.deleted.push(DeletedView {
                            id: row.id,
                            revision: row.revision,
                            requires_local_cleanup_confirmation: row.remote_delete,
                        }),
                        Entry::Present { name, color, look } => {
                            view.identities.push(IdentityView {
                                id: row.id,
                                name: name.value,
                                color: color.map(|field| field.value),
                                look: look.map(|field| field.value),
                                revision: row.revision,
                            })
                        }
                    }
                }
            }
            for (peer, known_owner) in peers {
                let receipt = Receipt::load(sql, peer)?;
                if !known_owner && receipt.received.is_none() && receipt.progress.is_none() {
                    continue;
                }
                let state = if !peer.enabled || peer.status == "removedByPeer" || !meta.enabled {
                    "disabled"
                } else if peer.pending_until.is_some() || peer.status != "online" {
                    "offline"
                } else if !super::capable(peer) {
                    "unsupported"
                } else {
                    match receipt.remote_state.as_deref() {
                        Some("disabled") => "disabled",
                        Some("needsDesktop") => "needsDesktop",
                        Some("limit") => "limit",
                        Some("clock") => "clock",
                        Some("error") => "error",
                        _ if receipt.confirmed_epoch.as_deref()
                            == Some(meta.snapshot_id.as_str())
                            && receipt.confirmed_revision == Some(meta.revision) =>
                        {
                            "synced"
                        }
                        _ => "pending",
                    }
                };
                view.peers.push(PeerView {
                    instance_id: peer.peer_id.clone(),
                    label: peer.label.clone(),
                    state,
                    confirmed_revision: receipt.confirmed_revision,
                    confirmed_at: receipt.confirmed_at,
                });
            }
            Ok(view)
        })
    }

    pub fn mutate(&self, local_id: &str, mutation: Mutation) -> Result<()> {
        if !mutation.valid() {
            return Err(Fault(400, "invalid_request").into());
        }
        let digest = Sha256::digest(serde_json::to_vec(&mutation)?);
        let (mutation_id, id, expected_revision) = mutation.fields();
        self.0.write(|tx| {
            let sql = tx.sql();
            let mut meta = Meta::load(sql)?;
            if meta.proof.is_none() {
                return Err(Fault(409, "browser_identity_desktop_unregistered").into());
            }
            let recorded: Option<Vec<u8>> = sql
                .query_row(
                    "SELECT digest FROM desktop_mutations WHERE id=?1",
                    [mutation_id],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(recorded) = recorded {
                return if recorded.as_slice() == &digest[..] {
                    Ok(())
                } else {
                    Err(Fault(409, "mutation_conflict").into())
                };
            }
            let current = get(sql, id)?;
            if matches!(current.as_ref(), Some((_, Entry::Deleted))) {
                return Err(Fault(409, "identity_deleted").into());
            }
            if current.as_ref().map_or(0, |(revision, _)| *revision) != expected_revision {
                return Err(Fault(409, "revision_conflict").into());
            }

            let before = current.map(|(_, entry)| entry);
            let after = edit(before.clone(), &mutation, &mut meta, local_id)?;
            if before.as_ref() != Some(&after) {
                if matches!(mutation, Mutation::Create { .. }) && !has_create_capacity(sql)? {
                    return Err(Fault(409, "browser_identity_limit").into());
                }
                put(sql, &mut meta, id, &after, false)?;
                meta.save(sql)?;
            }
            sql.execute(
                "INSERT INTO desktop_mutations(id,digest) VALUES (?1,?2)",
                params![mutation_id, &digest[..]],
            )?;
            sql.execute(
                "DELETE FROM desktop_mutations WHERE seq <= last_insert_rowid() - 4096",
                [],
            )?;
            Ok(())
        })
    }

    pub(super) fn poll_request(&self, peer: &Peer) -> Result<Option<SyncRequest>> {
        self.0.read(|tx| {
            let sql = tx.sql();
            let meta = Meta::load(sql)?;
            if !meta.enabled {
                return Ok(None);
            }
            let Some(owner) = meta.proof else {
                return Ok(None);
            };
            let receipt = Receipt::load(sql, peer)?;
            Ok(Some(SyncRequest {
                owner,
                known: receipt.received,
                page: receipt
                    .progress
                    .filter(|progress| !progress.complete)
                    .map(|progress| progress.position),
            }))
        })
    }

    pub(super) fn serve(
        &self,
        peer: &Peer,
        request: SyncRequest,
        owner_keys: &[String],
    ) -> Result<SyncReply> {
        self.0.write(|tx| {
            let sql = tx.sql();
            let meta = Meta::load(sql)?;
            let cursor = meta.cursor();
            let Some(owner) = meta
                .proof
                .filter(|proof| owner_keys.contains(&proof.public_key))
            else {
                return Ok(SyncReply::NeedsDesktop);
            };
            if !meta.enabled {
                return Ok(SyncReply::Disabled);
            }
            if request.known.as_ref() == Some(&cursor) {
                let mut receipt = Receipt::load(sql, peer)?;
                if receipt.confirmed_epoch.as_deref() != Some(cursor.epoch.as_str()) {
                    receipt.confirmed_epoch = Some(cursor.epoch.clone());
                    receipt.confirmed_revision = Some(cursor.revision);
                    receipt.confirmed_at = Some(crate::peers::now());
                    receipt.save(sql, peer)?;
                }
                return Ok(SyncReply::Active {
                    owner,
                    cursor,
                    entries: None,
                    next_after: None,
                });
            }
            let after = request
                .page
                .as_ref()
                .filter(|page| page.cursor == cursor)
                .map_or("", |page| page.after.as_str());
            let mut page = entries(sql, after, PAGE_SIZE + 1)?;
            let next_after = if page.len() > PAGE_SIZE {
                page.pop();
                page.last().map(|entry| entry.id.clone())
            } else {
                None
            };
            let entries = Some(
                page.into_iter()
                    .map(|row| WireEntry {
                        id: row.id,
                        data: row.data,
                    })
                    .collect(),
            );
            Ok(SyncReply::Active {
                owner,
                cursor,
                entries,
                next_after,
            })
        })
    }

    pub(super) fn accept(
        &self,
        peer: &Peer,
        local_proof: &OwnerProof,
        reply: SyncReply,
    ) -> Result<bool> {
        let (more, diagnostic) = self.0.write(|tx| {
            let sql = tx.sql();
            let mut meta = Meta::load(sql)?;
            if !meta.active() || meta.proof.as_ref() != Some(local_proof) {
                return Ok((false, None));
            }
            let before = Receipt::load(sql, peer)?;
            let mut receipt = before.clone();
            match reply {
                SyncReply::NeedsDesktop => {
                    receipt.progress = None;
                    receipt.remote_state = Some("needsDesktop".into());
                }
                SyncReply::Disabled => {
                    receipt.progress = None;
                    receipt.remote_state = Some("disabled".into());
                }
                SyncReply::Active {
                    cursor,
                    entries,
                    next_after,
                    ..
                } => {
                    apply_snapshot(sql, &mut meta, &mut receipt, cursor, entries, next_after)?;
                }
            }
            if receipt != before {
                receipt.save(sql, peer)?;
            }
            let diagnostic = match receipt.remote_state.as_deref() {
                Some("limit") if receipt.remote_state != before.remote_state => Some("limit"),
                Some("clock") if receipt.remote_state != before.remote_state => Some("clock"),
                _ => None,
            };
            Ok((
                receipt.progress.is_some_and(|progress| !progress.complete),
                diagnostic,
            ))
        })?;
        if let Some(diagnostic) = diagnostic {
            super::peer::log_fault(peer, diagnostic);
        }
        Ok(more)
    }

    pub(super) fn note_fault(&self, peer: &Peer) -> Result<bool> {
        self.0.write(|tx| {
            let sql = tx.sql();
            if !Meta::load(sql)?.active() {
                return Ok(false);
            }
            let mut receipt = Receipt::load(sql, peer)?;
            if receipt.remote_state.as_deref() == Some("error") {
                return Ok(false);
            }
            receipt.remote_state = Some("error".into());
            receipt.save(sql, peer)?;
            Ok(true)
        })
    }
}

fn increment(revision: i64) -> Result<i64> {
    if revision >= MAX_COUNTER {
        return Err(Fault(409, "browser_identity_revision_exhausted").into());
    }
    Ok(revision + 1)
}

fn get(sql: &Connection, id: &str) -> Result<Option<(i64, Entry)>> {
    let row: Option<(i64, Vec<u8>)> = sql
        .query_row(
            "SELECT revision, data FROM identities WHERE id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    row.map(|(revision, data)| Ok((revision, serde_json::from_slice(&data)?)))
        .transpose()
}

struct DirectoryRow {
    id: String,
    revision: i64,
    data: Entry,
    remote_delete: bool,
}

fn entries(sql: &Connection, after: &str, limit: usize) -> Result<Vec<DirectoryRow>> {
    let mut statement = sql.prepare(
        "SELECT id, revision, data, remote_delete FROM identities WHERE id>?1 ORDER BY id LIMIT ?2",
    )?;
    let mut rows = statement.query(params![after, limit as i64])?;
    let mut page = Vec::new();
    while let Some(row) = rows.next()? {
        let data: Vec<u8> = row.get(2)?;
        page.push(DirectoryRow {
            id: row.get(0)?,
            revision: row.get(1)?,
            data: serde_json::from_slice(&data)?,
            remote_delete: row.get(3)?,
        });
    }
    Ok(page)
}

fn put(sql: &Connection, meta: &mut Meta, id: &str, entry: &Entry, remote: bool) -> Result<()> {
    meta.bump()?;
    let deleted = matches!(entry, Entry::Deleted);
    sql.execute(
        "INSERT INTO identities (id,revision,deleted,data,remote_delete) VALUES (?1,?2,?3,?4,?5)
         ON CONFLICT(id) DO UPDATE SET revision=excluded.revision, deleted=excluded.deleted,
            data=excluded.data, remote_delete=excluded.remote_delete",
        params![
            id,
            meta.revision,
            deleted,
            serde_json::to_vec(entry)?,
            deleted && remote
        ],
    )?;
    Ok(())
}

fn counts(sql: &Connection) -> Result<(i64, i64)> {
    Ok(sql.query_row(
        "SELECT count(*), count(CASE WHEN deleted=0 THEN 1 END) FROM identities",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?)
}

fn has_create_capacity(sql: &Connection) -> Result<bool> {
    let (total, active) = counts(sql)?;
    Ok(total < MAX_ENTRIES as i64 && active < MAX_ACTIVE as i64)
}

fn replicated_limit_state(sql: &Connection) -> Result<Option<String>> {
    let (total, active) = counts(sql)?;
    Ok((total > MAX_ENTRIES as i64 || active > MAX_ACTIVE as i64).then(|| "limit".into()))
}

fn edit(
    before: Option<Entry>,
    mutation: &Mutation,
    meta: &mut Meta,
    local_id: &str,
) -> Result<Entry> {
    let (_, id, _) = mutation.fields();
    if let Mutation::Delete { .. } = mutation {
        if id == DEFAULT_ID {
            return Err(Fault(409, "default_identity").into());
        }
        return Ok(Entry::Deleted);
    }
    let (name, color, look) = match mutation {
        Mutation::Create {
            name, color, look, ..
        } => (Some(name), Some(color), look.as_ref()),
        Mutation::Update {
            name, color, look, ..
        } => {
            if before.is_none() && id != DEFAULT_ID {
                return Err(Fault(404, "browser_identity_not_found").into());
            }
            (name.as_ref(), color.as_ref(), look.as_ref())
        }
        Mutation::Delete { .. } => unreachable!(),
    };
    let (original_name, original_color, original_look) = match before {
        Some(Entry::Present { name, color, look }) => (Some(name), color, look),
        _ => (None, None, None),
    };
    let name = changed_field(name, original_name.as_ref());
    let color = changed_field(color, original_color.as_ref());
    let look = changed_field(look, original_look.as_ref());
    if name.is_some() || color.is_some() || look.is_some() {
        meta.clock = increment(meta.clock)?;
    }
    let stamp = Stamp {
        clock: meta.clock,
        instance_id: local_id.into(),
    };
    let name = saved_field(name, original_name, &stamp)
        .ok_or(Fault(400, "browser_identity_name_required"))?;
    Ok(Entry::Present {
        name,
        color: saved_field(color, original_color, &stamp),
        look: saved_field(look, original_look, &stamp),
    })
}

fn changed_field<'a, T: PartialEq>(
    new: Option<&'a T>,
    original: Option<&Field<T>>,
) -> Option<&'a T> {
    new.filter(|value| original.is_none_or(|old| &old.value != *value))
}

fn saved_field<T: Clone>(
    new: Option<&T>,
    original: Option<Field<T>>,
    stamp: &Stamp,
) -> Option<Field<T>> {
    new.map(|value| Field {
        value: value.clone(),
        stamp: stamp.clone(),
    })
    .or(original)
}

fn apply_snapshot(
    sql: &Connection,
    meta: &mut Meta,
    receipt: &mut Receipt,
    cursor: Cursor,
    rows: Option<Vec<WireEntry>>,
    next_after: Option<String>,
) -> Result<()> {
    let invalid = || Fault(400, "peer_protocol_error");
    if !cursor.valid() {
        return Err(invalid().into());
    }
    if receipt.received.as_ref() == Some(&cursor) {
        if rows.is_some() || next_after.is_some() {
            return Err(invalid().into());
        }
        receipt.progress = None;
        receipt.remote_state = replicated_limit_state(sql)?;
        return Ok(());
    }

    let mut progress = receipt
        .progress
        .take()
        .filter(|progress| progress.position.cursor == cursor)
        .unwrap_or_else(|| Progress {
            position: PagePosition {
                cursor: cursor.clone(),
                after: String::new(),
            },
            clock_ceiling: meta
                .clock
                .saturating_add(MAX_CLOCK_JUMP)
                .min(MAX_COUNTER - 1),
            clock_rejected: false,
            complete: false,
        });
    if progress.complete {
        receipt.remote_state = Some("clock".into());
        receipt.progress = Some(progress);
        return Ok(());
    }
    let rows = rows.ok_or_else(invalid)?;
    let mut previous_id = progress.position.after.as_str();
    for row in &rows {
        if !row.data.valid(&row.id) || row.id.as_str() <= previous_id {
            return Err(invalid().into());
        }
        previous_id = row.id.as_str();
    }
    if rows.len() > PAGE_SIZE
        || (rows.is_empty() && !progress.position.after.is_empty())
        || next_after
            .as_deref()
            .is_some_and(|after| rows.len() != PAGE_SIZE || after != previous_id)
    {
        return Err(invalid().into());
    }
    let after = previous_id.to_string();
    let before_meta = (meta.revision, meta.clock);
    for WireEntry { id, data } in rows {
        let before = get(sql, &id)?.map(|(_, row)| row);
        if matches!(before, Some(Entry::Deleted)) {
            continue;
        }
        let clock = data.clock();
        if clock > progress.clock_ceiling {
            progress.clock_rejected = true;
            continue;
        }
        meta.clock = meta.clock.max(clock);
        let merged = match &before {
            Some(old) => old.clone().merge(data),
            None => data,
        };
        if before.as_ref() != Some(&merged) {
            put(sql, meta, &id, &merged, true)?;
        }
    }
    if (meta.revision, meta.clock) != before_meta {
        meta.save(sql)?;
    }
    receipt.remote_state = if progress.clock_rejected {
        Some("clock".into())
    } else {
        replicated_limit_state(sql)?
    };

    if next_after.is_some() || progress.clock_rejected {
        progress.position.after = after;
        progress.complete = next_after.is_none();
        receipt.progress = Some(progress);
    } else {
        receipt.received = Some(cursor);
    }
    Ok(())
}
