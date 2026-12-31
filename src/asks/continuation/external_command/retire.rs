//! Retire a completed operation after its result has been committed to AskStore.
//! No directory scan, age-based purge or recursive removal. Keep a create-only
//! fence so a restored snapshot cannot authorize a second command.
use super::{binding, directory, read_json, Check, Context, Receipt, Spec, Value, IO};
use std::{fs, path::Path};

pub(super) fn check_fence(dir: &Path) -> Check<()> {
    match dir.with_extension("done").symlink_metadata() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        _ => Err(IO),
    }
}

pub(in crate::asks::continuation) fn retire(ctx: &Context, spec: &Spec, baseline: &Value) {
    if let (Ok(dir), Ok(expected)) = (directory(ctx), binding(ctx, spec, baseline)) {
        // Cleanup is best effort. It must never alter a completed outcome.
        let _ = retire_in(&dir, &expected);
    }
}

fn real_dir(path: &Path) -> bool {
    let Ok(info) = path.symlink_metadata() else {
        return false;
    };
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if info.file_attributes() & 0x400 != 0 {
            return false;
        }
    }
    info.is_dir()
}

pub(super) fn retire_in(dir: &Path, expected: &str) -> Check<()> {
    let parent = dir.parent().ok_or(IO)?;
    if !real_dir(parent) || !real_dir(dir) {
        return Err(IO);
    }
    let start = dir.join("start.json");
    let result = dir.join("result.json");
    if read_json::<String>(&start).as_deref() != Some(expected)
        || !read_json::<Receipt>(&result).is_some_and(|r| r.binding == expected)
    {
        return Err(IO);
    }
    let mut tree = false;
    for entry in fs::read_dir(dir).map_err(|_| IO)? {
        let entry = entry.map_err(|_| IO)?;
        if !entry.file_type().map_err(|_| IO)?.is_file() {
            return Err(IO);
        }
        match entry.file_name().to_str() {
            Some("start.json" | "result.json") => {}
            Some("tree.json") if cfg!(target_os = "linux") => tree = true,
            _ => return Err(IO),
        }
    }
    let fence = fs::File::create_new(dir.with_extension("done")).map_err(|_| IO)?;
    fence.sync_all().map_err(|_| IO)?;
    #[cfg(unix)]
    fs::File::open(parent)
        .and_then(|p| p.sync_all())
        .map_err(|_| IO)?;
    fs::remove_file(result).map_err(|_| IO)?;
    if tree {
        fs::remove_file(dir.join("tree.json")).map_err(|_| IO)?;
    }
    fs::remove_file(start).map_err(|_| IO)?;
    fs::remove_dir(dir).map_err(|_| IO)
}
