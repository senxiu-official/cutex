use crate::platform::lock_accounting::checked_operation;
use std::collections::BTreeSet;
use std::fs::{self, File, Metadata};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{blocked, io, Result};

const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_MARKDOWN: usize = 48 * 1024;
const MAX_ENTRIES: usize = 2000;
const MAX_DEPTH: usize = 16;

pub(super) struct Package {
    pub name: String,
    pub files: Vec<Entry>,
    dirs: Vec<PathBuf>,
    pub digest: String,
    pub frontmatter: Vec<Value>,
    pub warnings: Vec<String>,
    pub blocked: bool,
}

pub(super) struct Entry {
    pub relative: PathBuf,
    pub bytes: Vec<u8>,
    pub script: bool,
    executable: bool,
}

pub(super) fn linked(meta: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        // Includes junctions and other Windows reparse points.
        meta.file_attributes() & 0x400 != 0 || meta.file_type().is_symlink()
    }
    #[cfg(not(windows))]
    {
        meta.file_type().is_symlink()
    }
}

pub(super) fn plain_dir(path: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(path).map_err(io)?;
    if !meta.is_dir() || linked(&meta) {
        return Err(blocked("a skill directory is not a plain directory"));
    }
    Ok(())
}

pub(super) fn portable_name(name: &str) -> bool {
    name.len() <= 64
        && name.split('-').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
        })
        && portable_segment(name)
}

fn portable_segment(name: &str) -> bool {
    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    let suffix = stem
        .strip_prefix("COM")
        .or_else(|| stem.strip_prefix("LPT"));
    !name.is_empty()
        && !name.ends_with(['.', ' '])
        && !name.contains(['<', '>', ':', '"', '/', '\\', '|', '?', '*'])
        && !name.chars().any(char::is_control)
        && !matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        && !suffix.is_some_and(|suffix| {
            matches!(
                suffix,
                "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
}

fn file(path: &Path, max: usize) -> Result<(Vec<u8>, bool)> {
    let before = fs::symlink_metadata(path).map_err(io)?;
    if linked(&before) || !before.is_file() {
        return Err(blocked("skill includes a symlink or special file"));
    }
    #[cfg(windows)]
    let handle = {
        use std::os::windows::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .read(true)
            .custom_flags(0x0020_0000)
            .open(path)
    };
    #[cfg(unix)]
    let handle = {
        use std::os::unix::fs::OpenOptionsExt;
        fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
    };
    #[cfg(not(any(windows, unix)))]
    let handle = File::open(path);
    let handle = handle.map_err(io)?;
    let meta = handle.metadata().map_err(io)?;
    if linked(&meta) || !meta.is_file() {
        return Err(blocked("skill includes a symlink or special file"));
    }
    #[cfg(unix)]
    let links = {
        use std::os::unix::fs::MetadataExt;
        meta.nlink()
    };
    #[cfg(windows)]
    let links = {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
        };
        let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        if unsafe { GetFileInformationByHandle(handle.as_raw_handle(), &mut info) } == 0 {
            return Err(io(std::io::Error::last_os_error()));
        }
        info.nNumberOfLinks as u64
    };
    #[cfg(any(unix, windows))]
    if links != 1 {
        return Err(blocked("skill contains a file with multiple hard links"));
    }
    if meta.len() > max as u64 {
        return Err(blocked("skill exceeds its file or bundle size limit"));
    }
    #[cfg(unix)]
    let executable = {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    };
    #[cfg(not(unix))]
    let executable = false;
    let mut bytes = Vec::new();
    handle
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(io)?;
    if bytes.len() > max {
        return Err(blocked("skill exceeds its file or bundle size limit"));
    }
    Ok((bytes, executable))
}

pub(super) fn metadata(path: &Path) -> Result<(String, String, Vec<String>)> {
    let (bytes, _) = file(path, MAX_MARKDOWN)?;
    let text = std::str::from_utf8(&bytes).map_err(|_| blocked("SKILL.md is not UTF-8"))?;
    Ok(fields(text))
}

fn fields(text: &str) -> (String, String, Vec<String>) {
    let mut lines = text.trim_start_matches('\u{feff}').lines();
    let mut keys = Vec::new();
    let mut name = String::new();
    let mut description = String::new();
    if lines.next() != Some("---") {
        return (name, description, keys);
    }
    for line in lines {
        if line == "---" {
            return (name, description, keys);
        }
        if line.starts_with(char::is_whitespace) || line.starts_with('#') || line.is_empty() {
            continue;
        }
        let Some((key, value)) = line.split_once(':') else {
            keys.push("(unrecognized frontmatter)".into());
            continue;
        };
        let key = key.trim();
        let value = value.trim().trim_matches(['\'', '"']);
        match key {
            "name" => name = value.into(),
            "description" => description = value.into(),
            _ => {}
        }
        keys.push(key.into());
    }
    keys.push("(unclosed frontmatter)".into());
    (name, description, keys)
}

pub(super) fn review_fields(keys: &[String]) -> Vec<&str> {
    keys.iter()
        .filter(|key| {
            !matches!(
                key.as_str(),
                "name" | "description" | "license" | "compatibility" | "metadata"
            )
        })
        .map(String::as_str)
        .collect()
}

fn script(relative: &Path, bytes: &[u8], executable: bool) -> bool {
    executable
        || bytes.starts_with(b"#!")
        || bytes.starts_with(b"MZ")
        || bytes.starts_with(b"\x7fELF")
        || relative
            .components()
            .any(|part| part.as_os_str().eq_ignore_ascii_case("scripts"))
        || relative
            .extension()
            .and_then(|part| part.to_str())
            .is_some_and(|ext| {
                matches!(
                    ext.to_ascii_lowercase().as_str(),
                    "bat"
                        | "cmd"
                        | "com"
                        | "dll"
                        | "exe"
                        | "jar"
                        | "js"
                        | "mjs"
                        | "cjs"
                        | "ps1"
                        | "psm1"
                        | "py"
                        | "rb"
                        | "sh"
                        | "bash"
                        | "zsh"
                        | "ts"
                        | "vbs"
                        | "wasm"
                )
            })
}

impl Package {
    pub fn read(root: &Path) -> Result<Self> {
        plain_dir(root)?;
        let mut files = Vec::new();
        let mut dirs = Vec::new();
        let mut todo = vec![(PathBuf::new(), 0usize)];
        let mut remaining = MAX_BYTES;
        let mut count = 0;
        let mut seen = BTreeSet::new();
        while let Some((relative, depth)) = todo.pop() {
            if depth > MAX_DEPTH {
                return Err(blocked("skill directory is too deep"));
            }
            let current = root.join(&relative);
            plain_dir(&current)?;
            for entry in checked_operation!(DirectoryScan, fs::read_dir(&current)).map_err(io)? {
                let entry = entry.map_err(io)?;
                let name = entry.file_name();
                let name = name
                    .to_str()
                    .filter(|name| portable_segment(name))
                    .ok_or_else(|| blocked("skill includes a nonportable path"))?;
                if matches!(
                    name.to_ascii_lowercase().as_str(),
                    ".env" | ".git" | ".mcp.json" | "mcp.json" | "settings.local.json"
                ) || name.starts_with(".env.")
                    || name.ends_with(".pem")
                    || name.ends_with(".key")
                {
                    return Err(blocked(
                        "skill includes a credential or runtime configuration file",
                    ));
                }
                let relative = relative.join(name);
                count += 1;
                if count > MAX_ENTRIES {
                    return Err(blocked("skill has too many entries"));
                }
                if !seen.insert(relative.to_string_lossy().to_lowercase()) {
                    return Err(blocked("skill has paths that differ only in case"));
                }
                let meta = fs::symlink_metadata(entry.path()).map_err(io)?;
                if linked(&meta) {
                    return Err(blocked("skill includes a symlink or reparse point"));
                }
                if meta.is_dir() {
                    dirs.push(relative.clone());
                    todo.push((relative, depth + 1));
                } else {
                    if !meta.is_file() {
                        return Err(blocked("skill includes a special file"));
                    }
                    let max = if relative == Path::new("SKILL.md") {
                        remaining.min(MAX_MARKDOWN)
                    } else {
                        remaining
                    };
                    let (bytes, executable) = file(&entry.path(), max)?;
                    remaining -= bytes.len();
                    files.push(Entry {
                        script: script(&relative, &bytes, executable),
                        relative,
                        bytes,
                        executable,
                    });
                }
            }
        }
        let markdown = files
            .iter()
            .find(|file| file.relative == Path::new("SKILL.md"))
            .ok_or_else(|| blocked("skill folder has no SKILL.md"))?;
        let text =
            std::str::from_utf8(&markdown.bytes).map_err(|_| blocked("SKILL.md is not UTF-8"))?;
        let (name, description, keys) = fields(text);
        let review = review_fields(&keys);
        let mut warnings = Vec::new();
        let mut blocked = !review.is_empty();
        if blocked {
            warnings
                .push("runtime-specific frontmatter needs manual adaptation before copying".into());
        }
        if !portable_name(&name)
            || description.is_empty()
            || keys.iter().filter(|key| *key == "name").count() != 1
            || keys.iter().filter(|key| *key == "description").count() != 1
        {
            blocked = true;
            warnings.push("SKILL.md needs a portable name and description".into());
        }
        if files.iter().any(|file| file.script) {
            warnings.push("this skill contains scripts or executable files".into());
        }
        if text.contains("!\u{60}")
            || text.contains("!$\u{60}")
            || text.contains("$ARGUMENTS")
            || text.contains("${CLAUDE_")
        {
            blocked = true;
            warnings.push("skill body uses runtime-specific invocation syntax".into());
        }
        if files
            .iter()
            .any(|file| file.relative == Path::new("agents/openai.yaml"))
        {
            blocked = true;
            warnings.push("Codex agent metadata needs manual adaptation before copying".into());
        }
        let frontmatter = keys.iter().map(|key| json!({
            "key": key, "change": if review.contains(&key.as_str()) { "review" } else { "preserve" }
        })).collect();
        files.sort_by(|a, b| a.relative.cmp(&b.relative));
        dirs.sort();
        let mut digest = Sha256::new();
        for dir in &dirs {
            hash_item(&mut digest, b"d", dir, &[]);
        }
        for file in &files {
            hash_item(
                &mut digest,
                if file.executable { b"x" } else { b"f" },
                &file.relative,
                &file.bytes,
            );
        }
        Ok(Self {
            name,
            files,
            dirs,
            digest: format!("{:x}", digest.finalize()),
            frontmatter,
            warnings,
            blocked,
        })
    }

    pub fn write_to(&self, root: &Path) -> Result<()> {
        fs::create_dir(root).map_err(io)?;
        for dir in &self.dirs {
            fs::create_dir(root.join(dir)).map_err(io)?;
        }
        for entry in &self.files {
            let path = root.join(&entry.relative);
            let mut file = File::options()
                .write(true)
                .create_new(true)
                .open(path)
                .map_err(io)?;
            file.write_all(&entry.bytes).map_err(io)?;
            #[cfg(unix)]
            if entry.executable {
                use std::os::unix::fs::PermissionsExt;
                file.set_permissions(fs::Permissions::from_mode(0o700))
                    .map_err(io)?;
            }
            file.sync_all().map_err(io)?;
        }
        Ok(())
    }
}

fn hash_item(digest: &mut Sha256, kind: &[u8], path: &Path, bytes: &[u8]) {
    let path = path.to_string_lossy();
    digest.update(kind);
    digest.update((path.len() as u64).to_le_bytes());
    digest.update(path.as_bytes());
    digest.update((bytes.len() as u64).to_le_bytes());
    digest.update(bytes);
}
