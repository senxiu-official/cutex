//! Stream a private workspace between checked directory handles.
use super::{file_identity, leaf, snapshot, snapshot_with_volume, Dir, Entry, Kind};
use anyhow::{ensure, Context};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
    sync::Arc,
};

#[derive(Default)]
pub(in crate::management::v2) struct Size {
    pub bytes: u64,
    pub files: u64,
}

fn volume(dir: &Dir) -> anyhow::Result<u64> {
    #[cfg(unix)]
    {
        Ok(file_identity(&dir.file)?.0)
    }
    #[cfg(windows)]
    {
        Ok(crate::platform::private_fs::identity(&dir.file)?.volume)
    }
}

#[derive(Default)]
struct SnapshotBuilder {
    digest: Sha256,
    entries: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::management::v2) struct SourceSnapshot {
    digest: [u8; 32],
    pub entries: u64,
}

impl SnapshotBuilder {
    fn add(&mut self, name: &std::ffi::OsStr, depth: usize, entry: &Entry) -> anyhow::Result<()> {
        leaf(name)?;
        let name = name.to_str().context("workspace name is not Unicode")?;
        self.digest.update((depth as u64).to_le_bytes());
        self.digest.update((name.len() as u64).to_le_bytes());
        self.digest.update(name);
        self.digest.update(entry.identity.0.to_le_bytes());
        self.digest.update(entry.identity.1.to_le_bytes());
        self.digest.update(entry.mtime_ns.to_le_bytes());
        self.digest.update(entry.bytes.to_le_bytes());
        self.digest.update(entry.kind.as_bytes());
        self.entries += 1;
        Ok(())
    }

    fn finish(self) -> SourceSnapshot {
        SourceSnapshot { digest: self.digest.finalize().into(), entries: self.entries }
    }
}

fn measure_dir(dir: &Arc<Dir>, device: u64, depth: usize, size: &mut Size) -> anyhow::Result<()> {
    ensure!(depth <= 128, "workspace directory nesting exceeds 128");
    for name in dir.entries()? {
        leaf(&name)?;
        let (entry, volume) = snapshot_with_volume(dir, &name)?;
        ensure!(
            volume == device,
            "workspace contains a nested volume"
        );
        match dir.kind(&name)? {
            Kind::Directory => {
                let child = dir.directory(&name)?;
                ensure!(
                    file_identity(&child.file)? == entry.identity,
                    "workspace changed during inspection"
                );
                measure_dir(&child, device, depth + 1, size)?;
            }
            Kind::File => {
                ensure!(
                    name != ".git",
                    "workspace references a separate git directory"
                );
                let file = dir.read_file(&name)?;
                regular_file(&file, &entry)?;
                size.bytes = size
                    .bytes
                    .checked_add(entry.bytes)
                    .context("workspace size overflow")?;
                size.files += 1;
            }
            Kind::Link | Kind::Other => {
                anyhow::bail!("workspace contains a link, reparse point or special file")
            }
        }
    }
    Ok(())
}

pub(in crate::management::v2) fn measure(
    path: &Path,
    expected: (u64, u64),
) -> anyhow::Result<Size> {
    let dir = Dir::absolute(path)?;
    ensure!(
        file_identity(&dir.file)? == expected,
        "workspace identity changed"
    );
    let mut size = Size::default();
    measure_dir(&dir, volume(&dir)?, 0, &mut size)?;
    Ok(size)
}

fn regular_file(file: &File, entry: &Entry) -> anyhow::Result<()> {
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && file_identity(file)? == entry.identity,
        "workspace file identity changed"
    );
    super::require_single_data_file(file, &metadata)?;
    Ok(())
}

fn hash(
    mut file: &File,
    mut output: Option<&mut File>,
    buffer: &mut [u8],
    check: &mut dyn FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<[u8; 32]> {
    let mut digest = Sha256::new();
    loop {
        check()?;
        let bytes = file.read(buffer)?;
        if bytes == 0 {
            return Ok(digest.finalize().into());
        }
        digest.update(&buffer[..bytes]);
        if let Some(writer) = output.as_mut() {
            writer.write_all(&buffer[..bytes])?;
        }
    }
}

fn copy_dir(
    source: &Arc<Dir>,
    target: &Arc<Dir>,
    device: u64,
    depth: usize,
    buffer: &mut [u8],
    check: &mut dyn FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    check()?;
    ensure!(depth <= 128, "workspace directory nesting exceeds 128");
    let mut before = source.entries()?;
    before.sort_unstable();
    for name in &before {
        check()?;
        leaf(name)?;
        let (entry, volume) = snapshot_with_volume(source, name)?;
        ensure!(
            volume == device,
            "workspace contains a nested volume"
        );
        match source.kind(name)? {
            Kind::Directory => {
                let child = source.directory(name)?;
                ensure!(
                    file_identity(&child.file)? == entry.identity,
                    "workspace directory identity changed"
                );
                let to = target.new_directory(name)?;
                copy_dir(&child, &to, device, depth + 1, buffer, check)?;
            }
            Kind::File => {
                ensure!(
                    name != ".git",
                    "workspace references a separate git directory"
                );
                let file = source.read_file(name)?;
                regular_file(&file, &entry)?;
                let mut to = target.create_file(name)?;
                let digest = hash(&file, Some(&mut to), buffer, check)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let mode = file.metadata()?.permissions().mode();
                    to.set_permissions(std::fs::Permissions::from_mode(0o600 | (mode & 0o100)))?;
                }
                to.sync_all()?;
                drop(to);
                ensure!(
                    hash(&target.read_file(name)?, None, buffer, check)? == digest,
                    "workspace copy hash mismatch"
                );
            }
            Kind::Link | Kind::Other => {
                anyhow::bail!("workspace contains a link, reparse point or special file")
            }
        }
        ensure!(
            snapshot(source, name)? == entry,
            "workspace changed while copying"
        );
    }
    let mut after = source.entries()?;
    after.sort_unstable();
    ensure!(before == after, "workspace contents changed while copying");
    target.sync()?;
    Ok(())
}

pub(in crate::management::v2) fn copy_verified(
    source: &Path,
    source_identity: (u64, u64),
    target: &Path,
    target_identity: (u64, u64),
    check: &mut dyn FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let from = Dir::absolute(source)?;
    let to = Dir::absolute(target)?;
    ensure!(
        file_identity(&from.file)? == source_identity
            && file_identity(&to.file)? == target_identity,
        "workspace source or destination identity changed"
    );
    ensure!(
        to.entries()?.is_empty(),
        "workspace migration destination is not empty"
    );
    let mut buffer = vec![0; 1024 * 1024];
    copy_dir(&from, &to, volume(&from)?, 0, &mut buffer, check)?;
    ensure!(
        file_identity(&Dir::absolute(source)?.file)? == source_identity
            && file_identity(&Dir::absolute(target)?.file)? == target_identity,
        "workspace source or destination changed"
    );
    Ok(())
}

fn compare_dir(
    source: &Arc<Dir>,
    target: &Arc<Dir>,
    devices: (u64, u64),
    depth: usize,
    buffer: &mut [u8],
    check: &mut dyn FnMut() -> anyhow::Result<()>,
    source_snapshot: &mut SnapshotBuilder,
) -> anyhow::Result<()> {
    check()?;
    ensure!(depth <= 128, "workspace directory nesting exceeds 128");
    let mut names = source.entries()?;
    let mut copied = target.entries()?;
    names.sort_unstable();
    copied.sort_unstable();
    ensure!(names == copied, "workspace copy names changed");
    for name in names {
        check()?;
        let (from, from_volume) = snapshot_with_volume(source, &name)?;
        let (to, to_volume) = snapshot_with_volume(target, &name)?;
        source_snapshot.add(&name, depth, &from)?;
        ensure!(
            (from_volume, to_volume) == devices && from.kind == to.kind,
            "workspace copy type or volume changed"
        );
        match source.kind(&name)? {
            Kind::Directory => {
                let from_dir = source.directory(&name)?;
                let to_dir = target.directory(&name)?;
                ensure!(
                    file_identity(&from_dir.file)? == from.identity
                        && file_identity(&to_dir.file)? == to.identity,
                    "workspace copy directory changed"
                );
                compare_dir(&from_dir, &to_dir, devices, depth + 1, buffer, check, source_snapshot)?;
            }
            Kind::File => {
                let from_file = source.read_file(&name)?;
                let to_file = target.read_file(&name)?;
                regular_file(&from_file, &from)?;
                regular_file(&to_file, &to)?;
                ensure!(
                    from.bytes == to.bytes
                        && hash(&from_file, None, buffer, check)? == hash(&to_file, None, buffer, check)?,
                    "workspace copy hash mismatch"
                );
            }
            Kind::Link | Kind::Other => {
                anyhow::bail!("workspace contains a link, reparse point or special file")
            }
        }
        ensure!(
            snapshot(source, &name)? == from && snapshot(target, &name)? == to,
            "workspace changed while validating the copy"
        );
    }
    Ok(())
}

pub(in crate::management::v2) fn verify_copy(
    source: &Path,
    source_identity: (u64, u64),
    target: &Path,
    target_identity: (u64, u64),
    check: &mut dyn FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<SourceSnapshot> {
    let from = Dir::absolute(source)?;
    let to = Dir::absolute(target)?;
    ensure!(
        file_identity(&from.file)? == source_identity
            && file_identity(&to.file)? == target_identity,
        "workspace source or destination identity changed"
    );
    let mut source_snapshot = SnapshotBuilder::default();
    compare_dir(
        &from,
        &to,
        (volume(&from)?, volume(&to)?),
        0,
        &mut vec![0; 1024 * 1024],
        check,
        &mut source_snapshot,
    )?;
    Ok(source_snapshot.finish())
}

pub(in crate::management::v2) fn source_snapshot(
    source: &Path,
    expected: (u64, u64),
    check: &mut dyn FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<SourceSnapshot> {
    fn walk(
        dir: &Arc<Dir>,
        depth: usize,
        builder: &mut SnapshotBuilder,
        check: &mut dyn FnMut() -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        check()?;
        ensure!(depth <= 128, "workspace directory nesting exceeds 128");
        let mut names = dir.entries()?;
        names.sort_unstable();
        for name in names {
            check()?;
            let entry = snapshot(dir, &name)?;
            builder.add(&name, depth, &entry)?;
            if entry.kind == "directory" {
                let child = dir.directory(&name)?;
                ensure!(file_identity(&child.file)? == entry.identity, "workspace directory changed");
                walk(&child, depth + 1, builder, check)?;
                ensure!(snapshot(dir, &name)? == entry, "workspace directory changed");
            }
        }
        check()
    }

    let dir = Dir::absolute(source)?;
    ensure!(file_identity(&dir.file)? == expected, "workspace source changed");
    let mut builder = SnapshotBuilder::default();
    walk(&dir, 0, &mut builder, check)?;
    ensure!(file_identity(&Dir::absolute(source)?.file)? == expected, "workspace source changed");
    Ok(builder.finish())
}
