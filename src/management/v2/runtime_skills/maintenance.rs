use crate::platform::lock_accounting::checked_operation;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::{
    blocked, catalog::HostRoots, digest, display, io, old_digest, package, Receipt, Result, Runtime,
};

fn present(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io(error)),
    }
}

fn remove_directory(path: &Path) -> Result<()> {
    if present(path)? {
        package::plain_dir(path)?;
        checked_operation!(BulkDelete, fs::remove_dir_all(path)).map_err(io)?;
    }
    Ok(())
}

pub(super) fn keep_backup(
    receipts: &Path,
    destination: &Path,
    bundle: &package::Package,
) -> Result<PathBuf> {
    package::plain_dir(receipts)?;
    let root = receipts.join("backups");
    crate::profiles::materialize::create_private_dir_all(&root).map_err(io)?;
    package::plain_dir(&root)?;
    let key = digest(display(destination).as_bytes());
    let saved = root.join(&key);
    let incoming = root.join(format!(".incoming-{key}"));
    let previous = root.join(format!(".previous-{key}"));
    // Rotating directories inside the backup registry stays on its filesystem,
    // including when the runtime skills and the daemon home are on different disks.
    remove_directory(&incoming)?;
    if old_digest(&saved)?.as_ref() != Some(&bundle.digest) {
        bundle.write_to(&incoming)?;
        if present(&saved)? {
            remove_directory(&previous)?;
            fs::rename(&saved, &previous).map_err(io)?;
        }
        if let Err(error) = fs::rename(&incoming, &saved) {
            if present(&previous)? {
                fs::rename(&previous, &saved).map_err(io)?;
            }
            return Err(io(error));
        }
    }
    remove_directory(&previous)?;
    Ok(saved)
}

fn digest_key(name: &str) -> bool {
    name.len() == 64
        && name
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

// A crash between the two directory renames can leave only .previous-
// at the old backup location. Restore it until the pending receipt is retried.
fn recover_backups(root: &Path) -> Result<()> {
    if !present(root)? {
        return Ok(());
    }
    package::plain_dir(root)?;
    for entry in checked_operation!(DirectoryScan, fs::read_dir(root)).map_err(io)? {
        let entry = entry.map_err(io)?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let path = entry.path();
        if let Some(key) = name
            .strip_prefix(".previous-")
            .filter(|key| digest_key(key))
        {
            package::plain_dir(&path)?;
            let saved = root.join(key);
            if present(&saved)? {
                package::plain_dir(&saved)?;
                remove_directory(&path)?;
            } else {
                fs::rename(path, saved).map_err(io)?;
            }
        } else if name.strip_prefix(".incoming-").is_some_and(digest_key) {
            remove_directory(&path)?;
        }
    }
    Ok(())
}

fn receipt(path: &Path) -> Result<Receipt> {
    let meta = fs::symlink_metadata(path).map_err(io)?;
    if !meta.is_file() || package::linked(&meta) || meta.len() > 64 * 1024 {
        return Err(blocked("invalid skill copy receipt"));
    }
    serde_json::from_slice(&fs::read(path).map_err(io)?).map_err(io)
}

pub(super) fn sweep(roots: &HostRoots, receipts: &Path) -> Result<()> {
    if present(receipts)? {
        package::plain_dir(receipts)?;
        recover_backups(&receipts.join("backups"))?;
    }
    for runtime in [Runtime::Codex, Runtime::Claude] {
        let Ok(root) = roots.destination(runtime) else {
            continue;
        };
        if !present(&root)? {
            continue;
        }
        for entry in checked_operation!(DirectoryScan, fs::read_dir(&root)).map_err(io)? {
            let entry = entry.map_err(io)?;
            let name = entry.file_name();
            let Some(key) = name
                .to_str()
                .and_then(|s| s.strip_prefix(".cutex-skill-copy-"))
                .filter(|s| digest_key(s))
            else {
                continue;
            };
            let stage = entry.path();
            if package::plain_dir(&stage).is_err() {
                continue;
            }
            let record = receipts.join(format!("{key}.json"));
            if present(&record)? {
                let r = receipt(&record)?;
                if r.complete
                    && r.destination.parent() == Some(root.as_path())
                    && (r.backup_path.is_some() || !present(&stage.join("old"))?)
                {
                    remove_directory(&stage)?;
                }
            } else {
                // Before the first receipt the writer can only have created new/.
                // Old/ may be the only surviving copy after a damaged receipt.
                let mut orphan = true;
                for item in checked_operation!(DirectoryScan, fs::read_dir(&stage)).map_err(io)? {
                    let item = item.map_err(io)?;
                    if item.file_name() != "new" || package::plain_dir(&item.path()).is_err() {
                        orphan = false;
                        break;
                    }
                }
                if orphan {
                    remove_directory(&stage)?;
                }
            }
        }
    }
    if !present(receipts)? {
        return Ok(());
    }
    for entry in checked_operation!(DirectoryScan, fs::read_dir(receipts)).map_err(io)? {
        let entry = entry.map_err(io)?;
        let name = entry.file_name();
        if !name
            .to_str()
            .and_then(|s| s.strip_suffix(".json"))
            .is_some_and(digest_key)
        {
            continue;
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path).map_err(io)?;
        if meta.is_file()
            && !package::linked(&meta)
            && meta.modified().map_err(io)?.elapsed().unwrap_or_default()
                > Duration::from_secs(30 * 86400)
            && receipt(&path)?.complete
        {
            fs::remove_file(path).map_err(io)?;
        }
    }
    Ok(())
}
