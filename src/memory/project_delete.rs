//! Inventory and removal for the managed memory of a deleted project.
use super::*;
use crate::role_revision::Sha256 as ContentHash;
use serde::Deserialize;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct Inventory {
    pub files: BTreeMap<String, FileStamp>,
    pub unmanaged_entries: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct FileStamp {
    pub bytes: u64,
    pub digest: ContentHash,
}

pub(super) fn redirected(metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return true;
        }
    }
    metadata.file_type().is_symlink()
}

/// Refuse directory aliases anywhere in the managed part of the path. This
/// path is derived from the project ID and never comes from the delete request.
fn checked_directory(project_id: &ProjectId) -> anyhow::Result<Option<PathBuf>> {
    let root = projects_root()?;
    let dir = legacy_project_memory_dir(project_id)?;
    for component in [&root, dir.parent().context("missing memory parent")?, &dir] {
        let metadata = match fs::symlink_metadata(component) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        anyhow::ensure!(
            metadata.is_dir() && !redirected(&metadata),
            "managed memory directory is redirected: {}",
            component.display()
        );
    }
    Ok(Some(dir))
}

/// Read the approved memory files only. Other directory entries remain
/// untouched and can be reported as blockers before accepting the action.
fn inventory_at(dir: &Path) -> anyhow::Result<Inventory> {
    let mut result = Inventory::default();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let metadata = fs::symlink_metadata(entry.path())?;
        let owned = MemoryFileName::parse(&name).is_ok()
            || is_index_companion(&name)
            || name == index::BACKUP;
        if is_regular(&metadata) && name == ".memory.lock" {
            continue;
        }
        if !owned || !is_regular(&metadata) {
            result.unmanaged_entries.push(name);
            continue;
        }
        let mut file = open_without_following_links(&entry.path())?;
        anyhow::ensure!(is_regular(&file.metadata()?), "memory file changed type");
        let mut hash = Sha256::new();
        let bytes = io::copy(&mut file, &mut hash)?;
        result.files.insert(
            name,
            FileStamp {
                bytes,
                digest: ContentHash::new(hex(&hash.finalize())).expect("valid SHA-256"),
            },
        );
    }
    result.unmanaged_entries.sort();
    Ok(result)
}

pub(crate) fn inventory(project_id: &ProjectId) -> anyhow::Result<Inventory> {
    match checked_directory(project_id)? {
        Some(dir) => inventory_at(&dir),
        None => Ok(Inventory::default()),
    }
}

/// Delete only the approved files. Missing files are expected on retry after
/// a partial disk failure. A nonempty directory is never recursively removed.
pub(crate) fn remove(
    project_id: &ProjectId,
    approved: &Inventory,
    retained_local_paths: &[PathBuf],
) -> anyhow::Result<()> {
    let Some(dir) = checked_directory(project_id)? else {
        return history::purge(project_id);
    };
    let canonical = dir.canonicalize()?;
    for retained in retained_local_paths {
        // Also check the lexical path when a retained workspace was relocated
        // since preview and has no file-system entry at its old location.
        let retained = retained.canonicalize().unwrap_or_else(|_| retained.clone());
        anyhow::ensure!(
            !canonical.starts_with(&retained) && !retained.starts_with(&canonical),
            "managed memory overlaps a retained directory: {}",
            retained.display()
        );
    }
    let current = inventory_at(&dir)?;
    anyhow::ensure!(
        current.unmanaged_entries.is_empty(),
        "unmanaged entries in project memory"
    );
    let store = MemoryStore::new(&dir);
    let lock = store.write_lock()?;
    anyhow::ensure!(
        checked_directory(project_id)?.as_deref() == Some(dir.as_path())
            && dir.canonicalize()? == canonical,
        "managed memory directory changed while reserving deletion"
    );
    let current = inventory_at(&dir)?;
    anyhow::ensure!(
        current.unmanaged_entries.is_empty()
            && current
                .files
                .iter()
                .all(|(name, stamp)| approved.files.get(name) == Some(stamp)),
        "project memory changed after confirmation"
    );
    use crate::management::v2::project_delete::unlink_project_memory_entry;
    for name in current.files.keys() {
        unlink_project_memory_entry(project_id, Some(name))?;
    }
    drop(lock);
    unlink_project_memory_entry(project_id, Some(".memory.lock"))?;
    unlink_project_memory_entry(project_id, None)?;
    history::purge(project_id)?;
    Ok(())
}
