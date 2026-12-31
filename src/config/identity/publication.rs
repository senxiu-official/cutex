//! Read the stable part of the journal without opening an upgrade repository.
//! Only a caller that already holds the journal lease may publish its reserved ID.
use super::*;
use std::io::Write;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Index {
    schema_version: u32,
    #[serde(rename = "generation")]
    _generation: u64,
    default_binding: Option<Binding>,
    legacy_data_link: Option<(Root, String)>,
    pending: Option<Pending>,
}

#[derive(Deserialize)]
struct Pending {
    run: RunRef,
}

fn registry(user: &Path, create: bool) -> Result<Option<PathBuf>> {
    absolute(user)?;
    let mut path = user.to_owned();
    for part in [REGISTRY_NAME, "v1"] {
        path.push(part);
        super::super::paths::ensure_not_real_state(&path)?;
        let meta = match fs::symlink_metadata(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if !create {
                    return Ok(None);
                }
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    match fs::DirBuilder::new().mode(0o700).create(&path) {
                        Ok(()) => (),
                        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
                        Err(e) => return Err(e.into()),
                    }
                }
                #[cfg(windows)]
                match crate::platform::private_fs::create_private_directory(&path) {
                    Ok(()) => (),
                    Err(e) if e.io_kind() == io::ErrorKind::AlreadyExists => (),
                    Err(e) => return Err(e.into()),
                }
                fs::symlink_metadata(&path)?
            }
            other => other?,
        };
        ensure!(
            !linked(&meta) && meta.is_dir(),
            "invalid registry directory"
        );
        crate::config::instance::verify_private_home(&path)?;
    }
    Ok(Some(path))
}

/// Locations are hints only. The resolver checks the physical directory
/// and permanent ID before using either binding.
pub fn projection(user_home: &Path) -> Result<(Option<Binding>, Option<RunRef>)> {
    let (binding, pending, _) = projection_with_link(user_home)?;
    Ok((binding, pending))
}

pub(super) fn projection_with_link(
    user_home: &Path,
) -> Result<(Option<Binding>, Option<RunRef>, Option<(Root, String)>)> {
    let Some(dir) = registry(user_home, false)? else {
        return Ok((None, None, None));
    };
    let Some(raw) = read_regular(&dir.join("identity.json"), 4 * 1024 * 1024)? else {
        return Ok((None, None, None));
    };
    let index: Index = serde_json::from_slice(&raw).context("invalid identity registry")?;
    ensure!(
        index.schema_version == 1,
        "unsupported identity registry version"
    );
    if let Some(b) = &index.default_binding {
        ensure!(b.scope == Scope::Default, "invalid default binding");
    }
    #[cfg(target_os = "linux")]
    let index = {
        let mut index = index;
        if let Some(b) = &mut index.default_binding {
            b.project_recorded();
        }
        if let Some(b) = index.pending.as_mut().and_then(|p| p.run.binding.as_mut()) {
            b.project_recorded();
        }
        if let Some((root, _)) = &mut index.legacy_data_link {
            root.project_recorded();
        }
        index
    };
    Ok((
        index.default_binding,
        index.pending.map(|p| p.run),
        index.legacy_data_link,
    ))
}

fn lock_registry(dir: &Path) -> Result<fs::File> {
    let path = dir.join("identity.lock");
    #[cfg(unix)]
    let lock = {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path)?;
        let meta = file.metadata()?;
        // SAFETY: geteuid has no preconditions.
        ensure!(
            meta.is_file()
                && meta.nlink() == 1
                && meta.uid() == unsafe { libc::geteuid() }
                && meta.mode() & 0o077 == 0,
            "unsafe identity lock"
        );
        file
    };
    #[cfg(windows)]
    let lock = crate::platform::private_fs::open_registry_lock(&path)
        .map_err(|e| anyhow::anyhow!("cannot open identity lock: {e:?}"))?;
    fs2::FileExt::lock_exclusive(&lock)?;
    Ok(lock)
}

fn create_private_file(path: &Path) -> Result<fs::File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        Ok(fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?)
    }
    #[cfg(windows)]
    crate::platform::private_fs::create_new_private_file(path)
        .map_err(|e| anyhow::anyhow!("cannot create private instance marker: {e:?}"))
}

/// The caller owns the migration/first-use lease and the directory, and
/// recorded the ID before this step. Never replace an existing marker.
pub fn publish_instance_id(data: &Root, reserved: &str) -> Result<()> {
    ensure!(
        crate::management::instance::valid(reserved) && !reserved.starts_with("ci-tmp-"),
        "invalid reserved instance ID"
    );
    ensure!(Root::open(&data.path)? == *data, "data directory changed");
    if let Some(existing) = read_instance_id(&data.path)? {
        ensure!(existing == reserved, "instance ID conflict");
        return Ok(());
    }
    let destination = data.path.join("instance-id");
    let stage = data.path.join(format!(
        ".instance-id-{}.tmp",
        uuid::Uuid::new_v4().simple()
    ));
    let mut file = create_private_file(&stage)?;
    let result = (|| -> Result<()> {
        writeln!(file, "{reserved}")?;
        file.sync_all()?;
        drop(file);
        ensure!(Root::open(&data.path)? == *data, "data directory changed");
        // Atomic, no-clobber publication, including across legacy processes.
        match fs::hard_link(&stage, &destination) {
            Ok(()) => (),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
            Err(e) => return Err(e.into()),
        }
        super::super::atomic::sync_parent_dir_after_atomic_replace(&destination)?;
        ensure!(
            read_instance_id(&data.path)?.as_deref() == Some(reserved),
            "instance ID conflict"
        );
        Ok(())
    })();
    let cleanup = fs::remove_file(&stage);
    result?;
    cleanup?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct Reservation {
    data: Root,
    id: String,
}

fn reservation_path(dir: &Path, root: &Root) -> PathBuf {
    let key = match root.id {
        FileId::Unix { dev, ino } => format!("{dev:x}-{ino:x}"),
        FileId::Windows { volume, id } => format!("{volume:x}-{:x}", u128::from_le_bytes(id)),
    };
    dir.join(format!("first-{key}.json"))
}

// Older names contain the original dev. Under the identity lock, recover a
// unique same-path intent only with its original filename and physical proof.
// Do not allocate another ID if the interrupted reservation is ambiguous.
#[cfg(target_os = "linux")]
fn pending_reservation(dir: &Path, root: &Root) -> Result<PathBuf> {
    let current = reservation_path(dir, root);
    let mut found = None;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.starts_with("first-") || !name.ends_with(".json") {
            continue;
        }
        let path = entry.path();
        let raw = read_regular(&path, 64 * 1024)?.context("instance reservation disappeared")?;
        let intent: Reservation = serde_json::from_slice(&raw)?;
        if intent.data.path == root.path || path == current {
            ensure!(
                found.is_none()
                    && path == reservation_path(dir, &intent.data)
                    && intent.data.recorded_as(root),
                "instance reservation conflict"
            );
            found = Some(path);
        }
    }
    Ok(found.unwrap_or(current))
}

/// Explicit first use (including independent instance init). Upgrade
/// discovery never calls this function. Already bound daemons do not wait
/// for their parent runner's lease.
pub fn ensure_instance_id(user_home: &Path, data: &Path) -> Result<String> {
    absolute(data)?;
    let default = matches!(
        crate::config::instance::select_home(Some(data.as_os_str()), Some(user_home))?,
        crate::config::instance::Selection::Default
    );
    if default {
        let selected = default_data_root(user_home)?;
        ensure!(
            selected == data || same_root(&selected, data)?,
            "instance selection changed"
        );
    }
    if data.try_exists()? {
        if let Some(id) = read_instance_id(data)? {
            return Ok(id);
        }
    }
    let dir = registry(user_home, true)?.context("missing identity registry")?;
    let _lock = lock_registry(&dir)?;
    ensure_under_lock(user_home, data, &dir, default, false, None)
}

/// For the journal's default first-use path only. Its guard must hold and
/// validate identity.lock and recheck service absence before calling. Do not
/// take a second lock here or bind an unmanaged instance to an installation.
pub(crate) fn ensure_default_under_lock(user_home: &Path, data: &Path) -> Result<String> {
    ensure_manual_under_lock(user_home, data, None)
}

pub(crate) fn ensure_manual_under_lock(user_home: &Path, data: &Path, seed: Option<&Root>) -> Result<String> {
    absolute(data)?;
    ensure!(
        crate::config::instance::select_home(Some(data.as_os_str()), Some(user_home))?
            == crate::config::instance::Selection::Default,
        "not a default instance"
    );
    let dir = registry(user_home, false)?.context("missing identity registry")?;
    let lock = fs::symlink_metadata(dir.join("identity.lock"))?;
    ensure!(lock.is_file() && !linked(&lock), "invalid identity lock");
    ensure_under_lock(user_home, data, &dir, true, seed.is_none(), seed)
}

fn ensure_under_lock(
    user_home: &Path,
    data: &Path,
    dir: &Path,
    default: bool,
    fresh: bool,
    seed: Option<&Root>,
) -> Result<String> {
    let (bound, pending) = projection(user_home)?;
    if default {
        let selected = default_data_root(user_home)?;
        ensure!(
            selected == data || same_root(&selected, data)?,
            "instance selection changed"
        );
        ensure!(
            pending.is_none() && bound.is_none(),
            "managed instance requires recovery"
        );
    }
    // Never recreate a pre-existing manual setup that disappeared under
    // the lock. The ID must be published on the exact root we inspected.
    if seed.is_none() && (fresh || !data.try_exists()?) {
        ensure!(
            default && data.parent() == Some(user_home),
            "instance not initialized"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().mode(0o700).create(data)?;
        }
        #[cfg(windows)]
        crate::platform::private_fs::create_private_directory(data)?;
    }
    let root = Root::open(data)?;
    if let Some(expected) = seed {
        ensure!(root == *expected, "manual installation path changed");
        check_manual_seed(user_home, &root)?;
    }
    if fresh {
        ensure!(
            root.path == Root::open(user_home)?.path.join(DATA_NAME)
                && !linked(&fs::symlink_metadata(data)?)
                && fs::read_dir(data)?.next().transpose()?.is_none(),
            "new default directory changed"
        );
    }
    if let Some(id) = read_instance_id(&root.path)? {
        return Ok(id);
    }
    #[cfg(target_os = "linux")]
    let path = pending_reservation(dir, &root)?;
    #[cfg(not(target_os = "linux"))]
    let path = reservation_path(dir, &root);
    let intent = match read_regular(&path, 64 * 1024)? {
        Some(bytes) => serde_json::from_slice::<Reservation>(&bytes)?,
        None => {
            ensure!(
                path == reservation_path(dir, &root),
                "instance reservation disappeared"
            );
            let intent = Reservation {
                data: root.clone(),
                id: format!("ci-{}", uuid::Uuid::new_v4().simple()),
            };
            crate::config::atomic::write_private_pretty_json_atomic(
                &path,
                &intent,
                "instance reservation",
            )?;
            intent
        }
    };
    ensure!(
        intent.data.recorded_as(&root) && path == reservation_path(dir, &intent.data),
        "instance reservation conflict"
    );
    if seed.is_some() {
        check_manual_seed(user_home, &root)?;
    }
    publish_instance_id(&root, &intent.id)?;
    fs::remove_file(path)?;
    Ok(intent.id)
}

// Only the explicit manual installer may recognize the guide's pre-created
// default directory. Neither ordinary startup nor upgrade uses this rule.
pub(crate) fn check_manual_seed(user: &Path, root: &Root) -> Result<()> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Seed {
        agent_bus_enabled: bool,
        agent_bus_token: String,
        management_api_token: String,
    }
    let home = Root::open(user)?;
    let data = &root.path;
    ensure!(Root::open(data)? == *root && data.parent() == Some(home.path.as_path())
        && [DATA_NAME, LEGACY_DATA_NAME].iter().any(|name| home.path.join(name) == *data),
        "manual install requires a physical default directory");
    for name in [DATA_NAME, LEGACY_DATA_NAME, ".codez-cli", ".codex-codez"] {
        let path = home.path.join(name);
        ensure!(path == *data || fs::symlink_metadata(path)
            .is_err_and(|e| e.kind() == io::ErrorKind::NotFound), "another instance path exists");
    }
    fn ordinary(path: &Path, dir: bool) -> Result<()> {
        let meta = fs::symlink_metadata(path)?;
        ensure!(!linked(&meta) && if dir { meta.is_dir() } else { meta.is_file() },
            "unsafe manual setup path");
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            ensure!(private_write_path_ok(path, &meta) && (dir || meta.nlink() == 1),
                "unsafe manual setup permissions");
        }
        Ok(())
    }
    ordinary(data, true)?;
    for entry in fs::read_dir(data)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_name() == "config.json" {
            ordinary(&path, false)?;
            let bytes = read_regular(&path, 16 * 1024)?.context("manual config disappeared")?;
            let seed = serde_json::from_slice::<Seed>(&bytes)
                .map_err(|_| anyhow::anyhow!("existing instance needs identity recovery"))?;
            ensure!(seed.agent_bus_enabled && !seed.agent_bus_token.trim().is_empty()
                && !seed.management_api_token.trim().is_empty(), "invalid manual setup");
        } else if entry.file_name() == "codex-home" {
            ordinary(&path, true)?;
            for file in fs::read_dir(&path)? {
                let file = file?;
                ensure!(file.file_name() == "config.toml", "existing Codex state");
                ordinary(&file.path(), false)?;
                ensure!(read_regular(&file.path(), 0)?.is_some(), "missing setup placeholder");
            }
        } else {
            anyhow::bail!("existing instance needs identity recovery");
        }
    }
    ensure!(Root::open(data)? == *root, "manual setup directory changed");
    Ok(())
}
