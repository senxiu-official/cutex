//! Offline upgrade reads. Path ownership and the upgrade lease are checked
//! by the caller before entering this repository.
use std::{fs::File, io::Read, path::Path};

use anyhow::{ensure, Result};
use rusqlite::{Connection, OpenFlags};
use serde::de::DeserializeOwned;

pub(crate) const ALIAS_BYTES: usize = 16 * 1024;
pub(crate) const STARTUP_BYTES: usize = 64 * 1024 - 1;
// A previous-release receipt is the JSON value of a single field from the
// installation record, which Layout::read_install caps at 1 MiB.
pub(crate) const PREVIOUS_BYTES: usize = 1024 * 1024;

pub(crate) fn receipt<T: DeserializeOwned>(path: &Path, limit: usize) -> Result<T> {
    decode(File::open(path)?, limit)
}

fn decode<T: DeserializeOwned>(reader: impl Read, limit: usize) -> Result<T> {
    let mut bytes = Vec::new();
    reader.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= limit, "oversized upgrade receipt");
    Ok(serde_json::from_slice(&bytes)?)
}

// Even builds without the optional dispatcher must observe its existing
// attempts before switching programs. Never initialize or migrate the DB.
pub(crate) fn external_attempts_active(path: &Path) -> Result<bool> {
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    db.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF")?;
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM attempts WHERE state IN ('queued','running','cancelling'))",
        [],
        |row| row.get(0),
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receipts_accept_the_limit_but_never_a_truncated_valid_prefix() {
        for limit in [ALIAS_BYTES, STARTUP_BYTES, PREVIOUS_BYTES] {
            let mut bytes = b"null".to_vec();
            bytes.resize(limit, b' ');
            assert_eq!(decode::<Option<String>>(&bytes[..], limit).unwrap(), None);
            bytes.push(b' ');
            assert!(decode::<Option<String>>(&bytes[..], limit).is_err());
        }
        assert!(decode::<Option<String>>(&b"null false"[..], ALIAS_BYTES).is_err());
    }
}
