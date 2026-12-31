//! One durable publication per transition. The lock inode is never replaced.
use super::*;
use crate::config::identity::{registry_root, FileId};
use std::fs::{self, File};
use std::io::{self, Read};

const INDEX: &str = "identity.json";
const LOCK: &str = "identity.lock";
const MAX_INDEX: usize = 4 * 1024 * 1024;

pub(super) fn directory(path: &Path, create: bool) -> Result<bool> {
    #[cfg(unix)]
    let mut fresh = false;
    #[cfg(unix)]
    if create {
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(path) {
            Ok(()) => fresh = true,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
            Err(e) => return Err(e.into()),
        }
    }
    #[cfg(windows)]
    if create {
        match crate::platform::private_fs::create_private_directory(path) {
            Ok(()) => (),
            Err(e) if e.io_kind() == io::ErrorKind::AlreadyExists => (),
            Err(e) => return Err(e.into()),
        }
    }
    let meta = match fs::symlink_metadata(path) {
        Err(e) if !create && e.kind() == io::ErrorKind::NotFound => return Ok(false),
        result => result?,
    };
    ensure!(
        meta.is_dir() && !meta.is_symlink(),
        "invalid registry directory"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(
            meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o777 == 0o700,
            "registry directory is not private"
        );
        if fresh {
            crate::config::atomic::sync_parent_dir_after_atomic_replace(path)?;
        }
    }
    #[cfg(windows)]
    crate::platform::private_fs::open_validated_directory(path)?;
    Ok(true)
}

fn root(home: &Path, create: bool) -> Result<Option<Root>> {
    let home = Root::open(home)?;
    #[cfg(unix)]
    {
        let meta = fs::metadata(&home.path)?;
        ensure!(
            crate::config::identity::private_write_path_ok(&home.path, &meta),
            "untrusted registry parent"
        );
    }
    let path = registry_root(&home.path);
    if !directory(path.parent().unwrap(), create)? || !directory(&path, create)? {
        return Ok(None);
    }
    Ok(Some(Root::open(&path)?))
}

pub(super) fn file_id(file: &File) -> Result<FileId> {
    let m = file.metadata()?;
    ensure!(m.is_file(), "invalid registry object");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(
            m.nlink() == 1 && m.uid() == unsafe { libc::geteuid() } && m.mode() & 0o777 == 0o600,
            "registry file is not private"
        );
        Ok(FileId::Unix {
            dev: m.dev(),
            ino: m.ino(),
        })
    }
    #[cfg(windows)]
    {
        use crate::platform::private_fs;
        private_fs::validate_private_file(file)?;
        let actual = private_fs::identity(file)?;
        Ok(FileId::Windows {
            volume: actual.volume,
            id: actual.file_id,
        })
    }
}

pub(super) fn open(path: &Path, lock: bool) -> Result<Option<File>> {
    #[cfg(windows)]
    if lock {
        return Ok(Some(crate::platform::private_fs::open_registry_lock(path)?));
    }
    let mut opts = fs::OpenOptions::new();
    opts.read(true).write(lock);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.create(lock)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::*;
        opts.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = match opts.open(path) {
        Err(e) if !lock && e.kind() == io::ErrorKind::NotFound => return Ok(None),
        other => other?,
    };
    file_id(&file)?;
    Ok(Some(file))
}

fn load(root: &Root) -> Result<Index> {
    let Some(file) = open(&root.path.join(INDEX), false)? else {
        return Ok(Index::empty());
    };
    let mut bytes = Vec::new();
    file.take(MAX_INDEX as u64 + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= MAX_INDEX, "oversized identity index");
    let index: Index = serde_json::from_slice(&bytes).context("invalid identity index")?;
    ensure!(
        index.schema_version == 1 && index.generation > 0,
        "unsupported identity index"
    );
    index.validate()?;
    Ok(index)
}

pub(super) fn recorded(home: &Path) -> Result<Index> {
    match root(home, false)? {
        Some(root) => load(&root),
        None => Ok(Index::empty()),
    }
}

impl Index {
    // Only active roots are interpreted against today's mounts. Historical
    // operations, sealed receipt targets and lock identities remain untouched.
    pub(super) fn projected(self) -> Result<Self> {
        #[cfg(target_os = "linux")]
        {
            let mut index = self;
            if let Some(b) = &mut index.default_binding {
                b.project_recorded();
            }
            if let Some((root, _)) = &mut index.legacy_data_link {
                root.project_recorded();
            }
            if let Some(parent) = &mut index.retained_parent {
                parent.project_recorded();
            }
            if let Some(p) = &mut index.pending {
                if let Some(b) = &mut p.run.binding {
                    b.project_recorded();
                }
                p.data_parent.project_recorded();
                for r in p.install_parent.iter_mut().chain(&mut p.install_root) {
                    r.project_recorded();
                }
            }
            index.validate()?;
            Ok(index)
        }
        #[cfg(not(target_os = "linux"))]
        Ok(self)
    }
}

pub(super) fn read(home: &Path) -> Result<Index> {
    recorded(home)?.projected()
}

pub(super) struct Guard {
    home: PathBuf,
    root: Root,
    lock: File,
    id: FileId,
    // Until the next durable publication, also compare the exact pre-projection
    // journal. A second writer cannot hide a change by projecting to the same id.
    recorded: Option<Box<Index>>,
    pub index: Index,
}

impl Guard {
    pub fn acquire(home: &Path) -> Result<Option<Self>> {
        let root = root(home, true)?.context("missing registry")?;
        let lock = open(&root.path.join(LOCK), true)?.context("missing registry lock")?;
        match fs2::FileExt::try_lock_exclusive(&lock) {
            Ok(()) => (),
            Err(e) if e.raw_os_error() == fs2::lock_contended_error().raw_os_error() => {
                return Ok(None)
            }
            Err(e) => return Err(e.into()),
        }
        let id = file_id(&lock)?;
        let raw = load(&root)?;
        let index = raw.clone().projected()?;
        let recorded = (raw != index).then(|| Box::new(raw));
        let guard = Self {
            home: home.to_path_buf(),
            root,
            lock,
            id,
            recorded,
            index,
        };
        guard.verify()?;
        Ok(Some(guard))
    }

    pub(super) fn check_writer(&self, binding: &Binding) -> Result<()> {
        crate::config::identity::check_default_writer(
            &self.home,
            self.index.legacy_data_link.as_ref(),
            binding,
        )
    }

    pub fn verify(&self) -> Result<()> {
        ensure!(
            root(&self.home, false)?.as_ref() == Some(&self.root),
            "registry root changed"
        );
        let current = open(&self.root.path.join(LOCK), false)?.context("lost identity lock")?;
        ensure!(
            file_id(&self.lock)? == self.id && file_id(&current)? == self.id,
            "identity lock changed"
        );
        let raw = load(&self.root)?;
        ensure!(
            &raw == self.recorded.as_deref().unwrap_or(&self.index),
            "identity generation changed"
        );
        if self.recorded.is_some() {
            ensure!(
                raw.projected()? == self.index,
                "registered physical roots changed under lock"
            );
        }
        Ok(())
    }

    pub fn update(&mut self, change: impl FnOnce(&mut Index) -> Result<()>) -> Result<()> {
        self.update_checked(change, || Ok(()))
    }

    /// Recheck external repair evidence after staging, just before publishing.
    pub(super) fn update_checked(
        &mut self,
        change: impl FnOnce(&mut Index) -> Result<()>,
        check: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let mut next = self.index.clone();
        change(&mut next)?;
        next.validate()?;
        next.generation = self
            .index
            .generation
            .checked_add(1)
            .context("identity generation exhausted")?;
        let bytes = serde_json::to_vec(&next)?;
        ensure!(bytes.len() <= MAX_INDEX, "oversized identity index");
        self.verify()?;
        let published = crate::config::atomic::write_private_bytes_if_current(
            &self.root.path.join(INDEX),
            &bytes,
            || {
                self.verify()?;
                check()?;
                Ok(true)
            },
        )?;
        ensure!(
            published && load(&self.root)? == next,
            "identity publication failed verification"
        );
        self.recorded = None;
        self.index = next;
        Ok(())
    }
}

fn prepared_file(root: &Root, run_id: &str, create: bool) -> Result<PathBuf> {
    let operations = root.path.join("operations");
    ensure!(
        directory(&operations, create)?,
        "missing operations directory"
    );
    // No interpolation of public or controller-specific run IDs.
    let dir = operations.join(digest(run_id));
    ensure!(directory(&dir, create)?, "missing operation evidence");
    Ok(dir.join("prepared.json"))
}

pub(super) fn prepare(guard: &Guard, run_id: &str, bytes: &[u8]) -> Result<String> {
    guard.verify()?;
    let path = prepared_file(&guard.root, run_id, true)?;
    ensure!(bytes.len() <= 64 * 1024, "oversized reservation");
    if let Some(file) = open(&path, false)? {
        let mut old = Vec::new();
        file.take(65537).read_to_end(&mut old)?;
        ensure!(old == bytes, "conflicting reservation");
    } else {
        ensure!(
            crate::config::atomic::write_private_bytes_if_current(&path, bytes, || {
                guard.verify()?;
                Ok(open(&path, false)?.is_none())
            })?,
            "concurrent reservation"
        );
    }
    let expected = digest(bytes);
    ensure!(
        load_prepared(&guard.root, run_id, &expected)? == bytes,
        "reservation readback failed"
    );
    Ok(expected)
}

fn load_prepared(root: &Root, run_id: &str, expected: &str) -> Result<Vec<u8>> {
    let path = prepared_file(root, run_id, false)?;
    let file = open(&path, false)?.context("missing reservation")?;
    let mut bytes = Vec::new();
    file.take(65537).read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= 65536 && digest(&bytes) == expected,
        "invalid reservation"
    );
    Ok(bytes)
}

pub(super) fn prepared(home: &Path, run_id: &str, expected: &str) -> Result<Vec<u8>> {
    load_prepared(
        &root(home, false)?.context("registry missing")?,
        run_id,
        expected,
    )
}

#[cfg(all(test, unix))]
#[test]
fn home_uses_shared_write_policy_but_registry_remains_private() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let path = std::env::temp_dir().join(format!("registry-permissions-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&path)?;
    let mode = |n| fs::set_permissions(&path, fs::Permissions::from_mode(n));
    mode(0o777)?;
    assert!(root(&path, true).is_err());
    assert!(!registry_root(&path).exists());
    mode(0o775)?;
    let ok = crate::config::identity::private_write_path_ok(&path, &fs::metadata(&path)?);
    assert_eq!(root(&path, false).is_ok(), ok);
    mode(0o755)?;
    let registry = root(&path, true)?.unwrap();
    assert_eq!(
        fs::metadata(&registry.path)?.permissions().mode() & 0o777,
        0o700
    );
    fs::set_permissions(&registry.path, fs::Permissions::from_mode(0o770))?;
    assert!(root(&path, false).is_err());
    fs::remove_dir_all(path)?;
    Ok(())
}
