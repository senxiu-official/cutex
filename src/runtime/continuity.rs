//! Read-only comparison of an upgrade's frozen session bindings. Callers supply
//! the snapshot and hold the runtime reference fence across the comparison.
//! Fingerprinting never consults defaults, accounts, sockets or live processes.
//! The separate writer checks also inspect process occurrence evidence.
use crate::launch::{
    job_mcp::JobMcpDescriptor,
    stock::{StockBundle, VerifiedFile},
};
use crate::session::model::CutexSessionRecord;
use anyhow::{ensure, Result};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};

// Only the validated session identifier and a fixed reason reach upgrade logs.
// In particular, do not chain raw paths, launch arguments or record contents.
#[derive(Debug)]
struct SessionFailure(String);

impl std::fmt::Display for SessionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SessionFailure {}

fn session_error(id: &str, reason: &'static str) -> anyhow::Error {
    let id = if !id.is_empty()
        && id.len() <= 256
        && !id
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '/' | '\\'))
    {
        id
    } else {
        "<invalid>"
    };
    SessionFailure(format!("runtime continuity for session {id}: {reason}")).into()
}

#[derive(serde::Serialize, PartialEq, Eq)]
struct Object {
    #[serde(skip)]
    session: String,
    target: PathBuf,
    identity: (u64, u64),
    // Homes and workspaces have mutable contents. Bind the directory only.
    digest: Option<String>,
}

fn identity(file: &File) -> Result<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = file.metadata()?;
        Ok((meta.dev(), meta.ino()))
    }
    #[cfg(windows)]
    {
        crate::platform::private_fs::identity(file)
            .map(|id| id.publication_key())
            .map_err(|_| anyhow::anyhow!("runtime identity unavailable"))
    }
    #[cfg(not(any(unix, windows)))]
    anyhow::bail!("unsupported runtime identity")
}

fn open(path: &Path, directory: bool) -> Result<File> {
    let metadata = path.metadata()?;
    ensure!(
        if directory {
            metadata.is_dir()
        } else {
            metadata.is_file()
        },
        "invalid runtime object"
    );
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    if directory {
        use std::os::windows::fs::OpenOptionsExt;
        options.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_BACKUP_SEMANTICS);
    }
    let file = options.open(path)?;
    let meta = file.metadata()?;
    ensure!(
        if directory {
            meta.is_dir()
        } else {
            meta.is_file()
        },
        "runtime object changed type"
    );
    Ok(file)
}

fn manifest(path: &Path, expected: &str) -> Result<StockBundle> {
    ensure!(path.is_absolute(), "relative bundle manifest");
    let mut bytes = Vec::new();
    open(&path.canonicalize()?, false)?
        .take(1024 * 1024)
        .read_to_end(&mut bytes)?;
    ensure!(
        crate::role_revision::sha256_bytes(&bytes).as_str() == expected,
        "invalid pinned manifest"
    );
    Ok(serde_json::from_slice(&bytes)?)
}

#[derive(Default)]
struct Inventory {
    session: String,
    objects: BTreeMap<PathBuf, Object>,
    missing: BTreeMap<PathBuf, String>,
    bundles: BTreeSet<PathBuf>,
}

impl Inventory {
    fn capture(&mut self, path: &Path, directory: bool) -> Result<&Object> {
        ensure!(path.is_absolute(), "relative runtime reference");
        ensure!(
            !self.missing.contains_key(path),
            "runtime reference appeared"
        );
        if !self.objects.contains_key(path) {
            let target = path.canonicalize()?;
            let mut file = open(&target, directory)?;
            let id = identity(&file)?;
            let digest = if directory {
                None
            } else {
                let before = file.metadata()?;
                let mut hash = Sha256::new();
                let size = std::io::copy(&mut file, &mut hash)?;
                let after = file.metadata()?;
                ensure!(
                    before.len() == size
                        && after.len() == size
                        && before.modified()? == after.modified()?,
                    "runtime changed during hashing"
                );
                Some(format!("{:x}", hash.finalize()))
            };
            self.objects.insert(
                path.into(),
                Object {
                    session: self.session.clone(),
                    target,
                    identity: id,
                    digest,
                },
            );
        }
        let object = &self.objects[path];
        ensure!(
            directory == object.digest.is_none(),
            "conflicting runtime reference"
        );
        Ok(object)
    }

    fn directory(&mut self, path: &Path) -> Result<()> {
        self.capture(path, true)?;
        Ok(())
    }

    // Missing worktrees are normal for historical sessions. Only ENOENT
    // from inspecting the path itself permits absence, never a wrong type,
    // an unreadable directory or a dangling final link.
    fn optional_directory(&mut self, path: &Path) -> Result<bool> {
        ensure!(path.is_absolute(), "relative runtime directory");
        match path.symlink_metadata() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                ensure!(
                    !self.objects.contains_key(path),
                    "runtime directory disappeared"
                );
                self.missing
                    .entry(path.into())
                    .or_insert_with(|| self.session.clone());
                Ok(false)
            }
            other => {
                other?;
                self.directory(path)?;
                Ok(true)
            }
        }
    }

    fn state(&mut self, path: &Path, record: &CutexSessionRecord) -> Result<bool> {
        if crate::session::archive::record_has_runtime_claim(record) {
            self.directory(path)?;
            return Ok(true);
        }
        self.optional_directory(path)
    }

    fn verified(&mut self, file: &VerifiedFile) -> Result<()> {
        let object = self.capture(&file.path, false)?;
        ensure!(
            object.digest.as_deref() == Some(file.sha256.as_str()),
            "pinned runtime content changed"
        );
        Ok(())
    }

    fn native(&mut self, contract: &crate::agent_management::ExplicitLaunchContract) -> Result<()> {
        self.directory(&contract.native_home)?;
        let path = &contract.bundle_manifest;
        let object = self.capture(path, false)?;
        let expected = contract.bundle_sha256.as_str();
        ensure!(
            object.digest.as_deref() == Some(expected),
            "pinned manifest changed"
        );
        if !self.bundles.contains(path) {
            let bundle = manifest(path, expected)?;
            for file in [
                &bundle.executable,
                &bundle.code_mode_host,
                &bundle.facade,
                &bundle.schema,
            ]
            .into_iter()
            .chain(bundle.cli.iter())
            {
                self.verified(file)?;
            }
            // The manifest binds shared_config's path, never read mutable config.
            self.bundles.insert(path.clone());
        }
        Ok(())
    }

    fn claude(&mut self, d: &super::claude::ClaudeDeployment) -> Result<()> {
        self.directory(&d.claude_home)?;
        self.directory(&d.adapter_source)?;
        for path in [
            &d.python,
            &d.claude_cli,
            &d.tui_binary,
            &d.adapter_source.join("src/cute_claude/__main__.py"),
            &d.adapter_source.join("scripts/connect_tui.py"),
        ] {
            self.capture(path, false)?;
        }
        Ok(())
    }

    fn recheck(&self) -> Result<()> {
        for (path, object) in &self.objects {
            let unchanged = || -> Result<bool> {
                Ok(path.canonicalize()? == object.target
                    && identity(&open(&object.target, object.digest.is_none())?)?
                        == object.identity)
            };
            if !unchanged().unwrap_or(false) {
                return Err(session_error(
                    &object.session,
                    "runtime reference changed during inventory",
                ));
            }
        }
        for (path, session) in &self.missing {
            if !matches!(path.symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
            {
                return Err(session_error(
                    session,
                    "missing directory changed during inventory",
                ));
            }
        }
        Ok(())
    }
}

/// Deterministic SHA-256. Excludes daemon occurrences, revision counters and
/// timestamps that change on restart. This does not replace launch validation.
pub fn fingerprint(
    records: &[CutexSessionRecord],
    job: Option<&JobMcpDescriptor>,
) -> Result<String> {
    snapshot(records, job.into_iter().map(|job| ("", job)))
}

fn snapshot<'a>(
    records: &[CutexSessionRecord],
    jobs: impl Iterator<Item = (&'a str, &'a JobMcpDescriptor)>,
) -> Result<String> {
    let mut inventory = Inventory::default();
    let mut sessions = BTreeMap::new();
    for r in records {
        inventory.session.clone_from(&r.cutex_session_id);
        let failure = |reason| session_error(&r.cutex_session_id, reason);
        for path in std::iter::once(&r.cwd).chain(r.managed_cwd.iter()) {
            inventory
                .optional_directory(Path::new(path))
                .map_err(|_| failure("invalid work directory"))?;
        }
        if let Some(contract) = &r.explicit_launch {
            inventory
                .native(contract)
                .map_err(|_| failure("invalid native pin"))?;
        }
        let claude = if let Some(c) = &r.claude_session {
            let d = &c.deployment;
            let present = inventory
                .state(&c.state_dir, r)
                .map_err(|_| failure("invalid Claude state directory"))?;
            inventory
                .claude(d)
                .map_err(|_| failure("invalid Claude pin"))?;
            if present {
                if let Some(pending) = super::claude_pin::pending_reference(&c.state_dir)
                    .map_err(|_| failure("invalid pending Claude pin"))?
                {
                    inventory
                        .capture(&c.state_dir.join(super::claude_pin::PENDING_FILE), false)
                        .map_err(|_| failure("invalid pending Claude pin"))?;
                    if pending.previous == *d {
                        inventory
                            .claude(&pending.deployment)
                            .map_err(|_| failure("invalid pending Claude deployment"))?;
                    }
                }
            }
            Some((
                d,
                &c.state_dir,
                &c.thread_id,
                &c.native_session_id,
                &c.model,
                &c.effort,
                c.allow_write,
                c.allow_exec,
                c.write_explicit,
                c.exec_explicit,
                &c.initial_permission_mode,
            ))
        } else {
            None
        };
        if let Some(acp) = &r.dsh_session {
            inventory
                .state(&acp.state_dir, r)
                .map_err(|_| failure("invalid ACP state directory"))?;
            inventory
                .directory(&acp.install_root)
                .map_err(|_| failure("invalid ACP install root"))?;
            for path in [&acp.node, &acp.adapter, &acp.dsh_cli]
                .into_iter()
                .chain(acp.kimi.as_ref().and_then(|k| k.rg.as_ref()))
            {
                inventory
                    .capture(path, false)
                    .map_err(|_| failure("invalid ACP pin"))?;
            }
            // patch is a profile/config or account location. Only its path
            // belongs to the pin, as recorded in DshSession below.
        }
        let selection = (
            (
                &r.host_id,
                &r.runtime_backend,
                &r.codex_session_id,
                &r.cwd,
                &r.managed_cwd,
                &r.profile,
                &r.profile_binding,
                &r.provider_family,
                &r.runtime_temp_root_id,
            ),
            (
                &r.registration_class,
                &r.agent_enabled,
                &r.agent_groups,
                &r.permission_defaults,
                &r.approval_policy,
                &r.approvals_reviewer,
                &r.sandbox_mode,
                &r.sandbox_network_access,
                &r.sandbox_writable_roots,
                &r.model_defaults,
                &r.reasoning_defaults,
            ),
            (&r.explicit_launch, claude, &r.dsh_session),
        );
        if sessions.insert(&r.cutex_session_id, selection).is_some() {
            return Err(failure("duplicate runtime session"));
        }
    }
    let mut job = BTreeMap::new();
    for (session, j) in jobs {
        inventory.session = session.into();
        for file in [&j.adapter, &j.launcher] {
            inventory
                .verified(file)
                .map_err(|_| session_error(session, "invalid Job Service pin"))?;
        }
        job.insert(
            session,
            (
                j.version,
                &j.adapter,
                &j.launcher,
                &j.endpoint,
                &j.api_token_file,
                &j.grant_key_file,
            ),
        );
    }
    inventory.recheck()?;
    let mut hash = Sha256::new();
    serde_json::to_writer(
        &mut hash,
        &("runtime-bindings-v1", sessions, job, inventory.objects),
    )?;
    // Preserve the v1 fingerprint of inventories without missing directories.
    if !inventory.missing.is_empty() {
        serde_json::to_writer(
            &mut hash,
            &(
                "missing-directories-v1",
                inventory.missing.keys().collect::<Vec<_>>(),
            ),
        )?;
    }
    Ok(format!("{:x}", hash.finalize()))
}

mod store;
mod writers;
pub use store::{fingerprint_for_home, preflight_for_home};
pub use writers::require_stopped_writers;

#[cfg(test)]
mod tests;
