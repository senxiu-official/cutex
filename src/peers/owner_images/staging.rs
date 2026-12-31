//! A reservation owns all of its chunks. Removing a reservation frees its
//! chunks in the same transaction, including after a process restart.
use super::{Manifest, CHUNK_BYTES, STAGING_BYTES};
use anyhow::{ensure, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

const SCHEMA: &str = "
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS image_reservations (
    digest TEXT PRIMARY KEY, peer TEXT NOT NULL, epoch TEXT NOT NULL,
    delivery TEXT NOT NULL, reserved INTEGER NOT NULL, created INTEGER NOT NULL,
    touched INTEGER NOT NULL, UNIQUE(peer,epoch,delivery)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS image_chunks (
    digest TEXT NOT NULL REFERENCES image_reservations(digest) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL, offset INTEGER NOT NULL, bytes BLOB NOT NULL,
    PRIMARY KEY(digest,ordinal,offset)
) WITHOUT ROWID;";

fn reserved_bytes(db: &Connection) -> Result<u64> {
    let mut page = db.prepare_cached(
        "SELECT coalesce(sum(reserved),0),max(digest) FROM (
         SELECT reserved,digest FROM image_reservations WHERE digest>?1 ORDER BY digest LIMIT 128)",
    )?;
    let mut after = String::new();
    let mut total = 0u64;
    loop {
        let (bytes, next): (i64, Option<String>) =
            page.query_row([&after], |r| Ok((r.get(0)?, r.get(1)?)))?;
        let Some(next) = next else { return Ok(total) };
        total = total.saturating_add(u64::try_from(bytes)?);
        after = next;
    }
}

fn expire(db: &Connection, now: i64) -> Result<()> {
    db.execute(
        "DELETE FROM image_reservations WHERE touched<=?1",
        [now.saturating_sub(900)],
    )?;
    Ok(())
}

pub(crate) fn collect_expired(db: &Connection, now: i64) -> Result<()> {
    let present:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='image_reservations')",[],|r|r.get(0))?;
    if present {
        db.pragma_update(None, "foreign_keys", "ON")?;
        expire(db, now)?;
    }
    Ok(())
}

pub(crate) fn reserve(
    db: &mut Connection,
    manifest: &Manifest,
    peer: &str,
    local: &str,
    epoch: &str,
    now: i64,
) -> Result<String> {
    let (tx, digest) = prepare_reservation(db, manifest, peer, local, epoch, now)?;
    tx.commit()?;
    Ok(digest)
}

/// Keep expiry, reservation and any subsequent chunk reads in one snapshot.
/// The caller decides whether the reservation may be published.
pub(crate) fn prepare_reservation<'a>(
    db: &'a mut Connection,
    manifest: &Manifest,
    peer: &str,
    local: &str,
    epoch: &str,
    now: i64,
) -> Result<(rusqlite::Transaction<'a>, String)> {
    let size = manifest
        .validate(peer, local, epoch)
        .map_err(|e| anyhow::anyhow!(e.code))?;
    let digest = manifest.digest().map_err(|e| anyhow::anyhow!(e.code))?;
    db.execute_batch(SCHEMA)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    expire(&tx, now)?;
    let prior: Option<String> = tx
        .query_row(
            "SELECT digest FROM image_reservations WHERE peer=?1 AND epoch=?2 AND delivery=?3",
            params![peer, epoch, manifest.delivery_id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(prior) = prior {
        ensure!(prior == digest, "attachmentMessageConflict");
    } else {
        ensure!(
            reserved_bytes(&tx)?.saturating_add(size) <= STAGING_BYTES,
            "attachmentStagingBusy"
        );
        tx.execute(
            "INSERT INTO image_reservations VALUES(?1,?2,?3,?4,?5,?6,?6)",
            params![
                digest,
                peer,
                epoch,
                manifest.delivery_id,
                i64::try_from(size)?,
                now
            ],
        )?;
    }
    Ok((tx, digest))
}

pub(crate) fn put_chunk(
    db: &mut Connection,
    manifest: &Manifest,
    ordinal: usize,
    offset: u64,
    bytes: &[u8],
    now: i64,
) -> Result<()> {
    let image = manifest
        .images
        .get(ordinal)
        .context("invalid_image_chunk")?;
    ensure!(
        offset < image.size && offset % CHUNK_BYTES as u64 == 0,
        "invalid_image_chunk"
    );
    let expected = (image.size - offset).min(CHUNK_BYTES as u64);
    let offset = i64::try_from(offset)?;
    ensure!(bytes.len() as u64 == expected, "invalid_image_chunk");
    let digest = manifest.digest().map_err(|e| anyhow::anyhow!(e.code))?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    expire(&tx, now)?;
    let present: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM image_reservations WHERE digest=?1)",
        [&digest],
        |r| r.get(0),
    )?;
    ensure!(present, "attachmentTransferExpired");
    let inserted = tx.execute(
        "INSERT INTO image_chunks VALUES(?1,?2,?3,?4) ON CONFLICT DO NOTHING",
        params![digest, ordinal as i64, offset, bytes],
    )?;
    if inserted == 0 {
        let same: bool = tx.query_row(
            "SELECT bytes=?4 FROM image_chunks WHERE digest=?1 AND ordinal=?2 AND offset=?3",
            params![digest, ordinal as i64, offset, bytes],
            |r| r.get(0),
        )?;
        ensure!(same, "attachmentMessageConflict");
    } else {
        tx.execute(
            "UPDATE image_reservations SET touched=?2 WHERE digest=?1",
            params![digest, now],
        )?;
    }
    tx.commit()?;
    Ok(())
}

pub(crate) fn next_missing(db: &Connection, manifest: &Manifest) -> Result<Option<(usize, u64)>> {
    let digest = manifest.digest().map_err(|e| anyhow::anyhow!(e.code))?;
    let mut statement = db.prepare(
        "SELECT offset FROM image_chunks WHERE digest=?1 AND ordinal=?2 ORDER BY offset",
    )?;
    for (ordinal, image) in manifest.images.iter().enumerate() {
        let mut offset = 0;
        for present in
            statement.query_map(params![digest, ordinal as i64], |r| r.get::<_, i64>(0))?
        {
            if u64::try_from(present?)? != offset {
                break;
            }
            offset += (image.size - offset).min(CHUNK_BYTES as u64);
        }
        if offset < image.size {
            return Ok(Some((ordinal, offset)));
        }
    }
    Ok(None)
}

pub(crate) fn verified_bytes(
    db: &Connection,
    manifest: &Manifest,
    ordinal: usize,
    now: i64,
) -> Result<Vec<u8>> {
    let image = manifest
        .images
        .get(ordinal)
        .context("invalid_image_chunk")?;
    ensure!(image.size <= super::IMAGE_BYTES, "invalid_image_manifest");
    let digest = manifest.digest().map_err(|e| anyhow::anyhow!(e.code))?;
    let mut query = db.prepare(
        "SELECT c.offset,c.bytes FROM image_reservations r JOIN image_chunks c USING(digest) WHERE c.digest=?1
         AND c.ordinal=?2 AND r.touched>?3 ORDER BY c.offset",
    )?;
    let mut rows = query.query(params![
        digest,
        ordinal as i64,
        now.saturating_sub(900)
    ])?;
    let mut bytes = Vec::with_capacity(image.size as usize);
    while let Some(row) = rows.next()? {
        let offset = usize::try_from(row.get::<_, i64>(0)?)?;
        let chunk = row.get_ref(1)?.as_blob()?;
        ensure!(
            offset == bytes.len() && chunk.len() <= image.size as usize - bytes.len(),
            "attachmentIncomplete"
        );
        bytes.extend_from_slice(chunk);
    }
    ensure!(bytes.len() as u64 == image.size, "attachmentIncomplete");
    ensure!(
        crate::asks::sha256_hex(&bytes) == image.sha256
            && crate::management::v2::attachments::bytes_match(&image.mime, &bytes),
        "attachmentUnavailable"
    );
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn manifest(bytes: &[u8]) -> Manifest {
        serde_json::from_value(json!({
            "version":2,"pairEpoch":"p","sourceHostId":"source-host","targetHostId":"target-host",
            "actionId":"action","routeKind":"tell","deliveryId":"delivery","deliveryMode":"passive",
            "senderSessionId":"a","recipientSessionId":"b",
            "authority":{"kind":"assistantDirector","assistantId":"pa","projectHostId":"target-host","projectId":"project","seatEpoch":1,"grantRevision":1},
            "images":[{"attachmentRef":format!("cutex:attachment/{}",uuid::Uuid::new_v4()),
                "sourceOwnerSessionId":"a","sourceOwnerMessageId":"owner","mime":"image/gif","size":bytes.len(),
                "sha256":crate::asks::sha256_hex(bytes)}]
        })).unwrap()
    }

    #[test]
    fn chunk_retry_conflict_and_expiry() {
        let mut db = Connection::open_in_memory().unwrap();
        let mut bytes = vec![0; CHUNK_BYTES + 5];
        bytes[..6].copy_from_slice(b"GIF89a");
        let m = manifest(&bytes);
        reserve(&mut db, &m, "source-host", "target-host", "p", 1).unwrap();
        put_chunk(&mut db, &m, 0, CHUNK_BYTES as u64, &bytes[CHUNK_BYTES..], 2).unwrap();
        assert!(verified_bytes(&db, &m, 0, 3).is_err());
        put_chunk(&mut db, &m, 0, 0, &bytes[..CHUNK_BYTES], 4).unwrap();
        put_chunk(&mut db, &m, 0, 0, &bytes[..CHUNK_BYTES], 5).unwrap();
        let mut altered = bytes[..CHUNK_BYTES].to_vec();
        altered[0] ^= 1;
        assert!(put_chunk(&mut db, &m, 0, 0, &altered, 6).is_err());
        assert_eq!(verified_bytes(&db, &m, 0, 7).unwrap(), bytes);
        expire(&db, 904).unwrap();
        assert_eq!(
            db.query_row("SELECT COUNT(*) FROM image_chunks", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn advancing_image_transfer_remains_readable_past_two_hours() {
        let mut db = Connection::open_in_memory().unwrap();
        let mut bytes = vec![42; 11 * CHUNK_BYTES];
        bytes[..6].copy_from_slice(b"GIF89a");
        let m = manifest(&bytes);
        reserve(&mut db, &m, "source-host", "target-host", "p", 0).unwrap();
        for (n, chunk) in bytes.chunks(CHUNK_BYTES).enumerate() {
            let now = (n as i64 + 1) * 800;
            reserve(&mut db, &m, "source-host", "target-host", "p", now).unwrap();
            put_chunk(&mut db, &m, 0, (n * CHUNK_BYTES) as u64, chunk, now).unwrap();
        }
        assert_eq!(verified_bytes(&db, &m, 0, 8801).unwrap(), bytes);
        put_chunk(&mut db, &m, 0, 0, &bytes[..CHUNK_BYTES], 9600).unwrap();
        assert!(verified_bytes(&db, &m, 0, 9700).is_err());
        collect_expired(&db, 9700).unwrap();
        assert_eq!(next_missing(&db, &m).unwrap(), Some((0, 0)));
    }

    #[test]
    fn expired_partial_transfer_restarts_and_reassembles_exact_bytes() {
        let mut db = Connection::open_in_memory().unwrap();
        let mut bytes = vec![42; CHUNK_BYTES + 1];
        bytes[..6].copy_from_slice(b"GIF89a");
        let m = manifest(&bytes);
        reserve(&mut db, &m, "source-host", "target-host", "p", 1).unwrap();
        put_chunk(&mut db, &m, 0, 0, &bytes[..CHUNK_BYTES], 2).unwrap();
        assert_eq!(next_missing(&db, &m).unwrap(), Some((0, CHUNK_BYTES as u64)));
        assert_eq!(put_chunk(&mut db, &m, 0, CHUNK_BYTES as u64, &bytes[CHUNK_BYTES..], 902)
            .unwrap_err().to_string(), "attachmentTransferExpired");
        reserve(&mut db, &m, "source-host", "target-host", "p", 903).unwrap();
        assert_eq!(next_missing(&db, &m).unwrap(), Some((0, 0)));
        put_chunk(&mut db, &m, 0, 0, &bytes[..CHUNK_BYTES], 904).unwrap();
        put_chunk(&mut db, &m, 0, CHUNK_BYTES as u64, &bytes[CHUNK_BYTES..], 905).unwrap();
        assert_eq!(next_missing(&db, &m).unwrap(), None);
        assert_eq!(verified_bytes(&db, &m, 0, 906).unwrap(), bytes);
    }

    #[test]
    fn reserved_total_counts_declared_bytes_and_requires_current_pair() {
        let mut db = Connection::open_in_memory().unwrap();
        let mut m = manifest(b"GIF89a");
        assert!(reserve(&mut db, &m, "source-host", "target-host", "replaced", 1).is_err());
        m.images[0].size = 8 * 1024 * 1024;
        for _ in 1..8 {
            let mut image = m.images[0].clone();
            image.attachment_ref = format!("cutex:attachment/{}", uuid::Uuid::new_v4());
            m.images.push(image);
        }
        reserve(&mut db, &m, "source-host", "target-host", "p", 1).unwrap();
        m.delivery_id = "two".into();
        reserve(&mut db, &m, "source-host", "target-host", "p", 1).unwrap();
        m.delivery_id = "three".into();
        assert_eq!(
            reserve(&mut db, &m, "source-host", "target-host", "p", 1)
                .unwrap_err()
                .to_string(),
            "attachmentStagingBusy"
        );
        reserve(&mut db, &m, "source-host", "target-host", "p", 902).unwrap();
    }
}
