//! Small text-file helpers used by profile/config materialization.
//!
//! Every caller writes a credential or a Codex config (`auth.json`,
//! `config.toml`, a profile's `models.json` / status items, the active
//! `~/.codex` copies), so writes go through the atomic helper and are
//! owner-private: the temp file is created 0600 (Unix) / with a protected
//! owner-only DACL (Windows) before a byte is written, synced, then renamed
//! over the target. A crash or a full disk leaves the old file whole, and a
//! secret never exists with wider permissions.

use std::fs;
use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;

use crate::config::atomic::write_private_bytes_atomic;

pub fn read_optional_text(path: &Path) -> anyhow::Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(data) => Ok(Some(data)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).with_context(|| format!("Failed to read file: {}", path.display())),
    }
}

/// Coordinate Cutex-owned writers of the same config, including across processes.
pub(crate) fn lock_codex_config(path: &Path) -> anyhow::Result<fs::File> {
    let target = replace_target(path);
    let parent = target.parent().context("Codex config has no parent directory")?;
    fs::create_dir_all(parent)?;
    let lock = crate::platform::file_lock::open_private(&target.with_extension("toml.cutex-write.lock"), true)?;
    fs2::FileExt::lock_exclusive(&lock)?;
    Ok(lock)
}

pub(crate) fn audit_codex_config_write(source: &str, path: &Path) {
    eprintln!("cutex-codex-config-write {}", serde_json::json!({
        "source": source, "path": path.display().to_string(), "timestamp": chrono::Utc::now().to_rfc3339(),
    }));
}

pub(crate) fn update_codex_config(
    path: &Path,
    source: &str,
    merge: impl Fn(Option<&str>) -> anyhow::Result<Option<String>>,
) -> anyhow::Result<()> {
    for _ in 0..4 {
        let target = replace_target(path);
        let _lock = lock_codex_config(&target)?;
        let previous = read_optional_text(&target)?;
        let next = merge(previous.as_deref())?;
        if next == previous {
            return Ok(());
        }
        let still_current = || Ok(replace_target(path) == target && read_optional_text(&target)? == previous);
        let written = match &next {
            Some(text) => super::atomic::write_private_bytes_if_current(&target, text.as_bytes(), still_current)?,
            None if still_current()? => {
                write_optional_text(path, None)?;
                true
            }
            None => false,
        };
        if written {
            audit_codex_config_write(source, path);
            return Ok(());
        }
    }
    anyhow::bail!("Codex configuration kept changing: {}", path.display())
}

pub fn write_optional_text(path: &Path, contents: Option<&str>) -> anyhow::Result<()> {
    match contents {
        Some(text) => {
            let target = replace_target(path);
            write_private_bytes_atomic(&target, text.as_bytes())
                .with_context(|| format!("Failed to write file: {}", path.display()))?;
        }
        None => {
            if path.exists() {
                fs::remove_file(path)
                    .with_context(|| format!("Failed to remove file: {}", path.display()))?;
            }
        }
    }

    Ok(())
}

pub fn write_optional_text_if_changed(path: &Path, contents: Option<&str>) -> anyhow::Result<()> {
    let existing = read_optional_text(path)?;
    let next = contents.map(str::to_string);
    if existing == next {
        return Ok(());
    }

    write_optional_text(path, contents)
}

/// The in-place write this replaced followed a symlink (e.g. a dotfiles-managed
/// `~/.codex/config.toml`); replace the link's target so the link survives.
/// A dangling link falls back to the link path itself.
fn replace_target(path: &Path) -> PathBuf {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
        }
        _ => path.to_path_buf(),
    }
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
