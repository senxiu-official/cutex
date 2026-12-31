//! Immutable native artifact copies for future bundles. Never edits existing pins.
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context};
use serde::Serialize;
use sha2::{Digest, Sha256};

use super::local_deployment::LocalDeployment;
use super::stock::{StockBundle, VerifiedFile};

pub fn root() -> anyhow::Result<PathBuf> {
    Ok(crate::config::paths::runtime_dir()?.join("native"))
}

/// Read-only classification, including Windows ordinary/verbatim aliases.
pub fn is_inside(path: &Path, root: &Path) -> bool {
    match (path.canonicalize(), root.canonicalize()) {
        (Ok(path), Ok(root)) => path.starts_with(root),
        _ => {
            path.is_absolute()
                && !path
                    .components()
                    .any(|c| matches!(c, std::path::Component::ParentDir))
                && path.starts_with(root)
        }
    }
}

fn artifacts(bundle: &StockBundle) -> Vec<(&'static str, &VerifiedFile)> {
    let mut files = vec![
        ("executable", &bundle.executable),
        ("code_mode_host", &bundle.code_mode_host),
        ("facade", &bundle.facade),
        ("schema", &bundle.schema),
    ];
    if let Some(cli) = &bundle.cli {
        files.push(("cli", cli));
    }
    files
}

fn filename(role: &str, file: &VerifiedFile) -> String {
    if role == "schema" {
        return "codex_app_server_protocol.schemas.json".into();
    }
    let suffix = if file
        .path
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("exe"))
    {
        ".exe"
    } else {
        ""
    };
    let stem = match role {
        "executable" => "codex-app-server",
        "cli" => "codex",
        "code_mode_host" => "codex-code-mode-host",
        "facade" => "cutex-mcp",
        _ => unreachable!(),
    };
    format!("{stem}{suffix}")
}

fn replace_paths(bundle: &mut StockBundle, directory: &Path) -> anyhow::Result<()> {
    let path = |role, file: &VerifiedFile| directory.join(filename(role, file)).canonicalize();
    bundle.executable.path = path("executable", &bundle.executable)?;
    bundle.code_mode_host.path = path("code_mode_host", &bundle.code_mode_host)?;
    bundle.facade.path = path("facade", &bundle.facade)?;
    bundle.schema.path = path("schema", &bundle.schema)?;
    if let Some(cli) = &mut bundle.cli {
        cli.path = path("cli", cli)?;
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagedStatus {
    pub managed: bool,
    pub bundle_manifest: PathBuf,
    pub managed_root: PathBuf,
    pub artifacts: Vec<ArtifactStatus>,
    pub registry_metadata_available: bool,
    pub known_version_paths_recorded: Option<bool>,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactStatus {
    pub role: String,
    pub path: PathBuf,
    pub sha256: String,
    pub managed: bool,
}

/// Does not create directories, select defaults, read auth/config or spawn anything.
pub fn status(deployment: &LocalDeployment) -> anyhow::Result<ManagedStatus> {
    let bundle: StockBundle = serde_json::from_slice(&fs::read(&deployment.bundle_manifest)?)?;
    let root = root()?;
    let mut entries = Vec::new();
    for (role, file) in artifacts(&bundle) {
        file.validate()?;
        entries.push(ArtifactStatus {
            role: role.into(),
            path: file.path.clone(),
            sha256: file.sha256.as_str().into(),
            managed: is_inside(&file.path, &root),
        });
    }
    // This status reports persisted aliases, independent of release labels
    // available only in the registry's display view.
    let registry = super::version_registry::registry_path()
        .ok().and_then(|path| super::version_registry::load(&path).ok().flatten());
    let recorded: Vec<bool> = registry
        .as_ref()
        .map(|registry| {
            std::iter::once(&bundle.executable)
                .chain(bundle.cli.iter())
                .filter_map(|file| {
                    let version = registry.runtime_version(file.sha256.as_str())?;
                    Some(
                        file.path
                            .to_str()
                            .and_then(|path| registry.runtime_paths.get(path))
                            .is_some_and(|record| record.version == version),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(ManagedStatus {
        managed: entries.iter().all(|e| e.managed),
        bundle_manifest: deployment.bundle_manifest.clone(),
        managed_root: root,
        artifacts: entries,
        registry_metadata_available: registry.is_some(),
        known_version_paths_recorded: (!recorded.is_empty())
            .then(|| recorded.iter().all(|recorded| *recorded)),
    })
}

/// Copy public artifacts and produce a new immutable template; no deployment or
/// session file is changed. Shared config/auth/native_home are deliberately not copied.
pub fn copy(deployment: &LocalDeployment) -> anyhow::Result<LocalDeployment> {
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    deployment.check_instance_paths()?;
    let original: StockBundle = serde_json::from_slice(&fs::read(&deployment.bundle_manifest)
        .with_context(|| super::LaunchPath::new(&deployment.bundle_manifest, "selected_native_manifest"))?)?;
    ensure!(
        original.soon_ingress(),
        "managed copy requires a compatible native bundle"
    );
    for (_, file) in artifacts(&original) {
        file.validate().with_context(|| super::LaunchPath::new(&file.path, "selected_native_manifest_artifact"))?;
    }
    let registry_path = super::version_registry::registry_path()?;
    let root = root()?;
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&root)?;
    let root = root.canonicalize()?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join(".copy.lock"))?;
    fs2::FileExt::lock_exclusive(&lock)?;
    // Version metadata is not launch authority. Preserve unreadable/malformed
    // registry bytes and keep the runtime usable with an unknown version.
    let before_bytes = fs::read(&registry_path).ok();
    let mut registry = super::version_registry::load(&registry_path).ok().flatten();
    let version = registry
        .as_ref()
        .and_then(|r| r.runtime_version(original.executable.sha256.as_str()))
        .map(str::to_owned);
    let label: String = version
        .as_deref()
        .unwrap_or("unknown")
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let identity = serde_json::to_vec(&(
        original.version,
        &original.upstream_commit,
        &original.native_patch_commit,
        artifacts(&original)
            .iter()
            .map(|(role, file)| (*role, file.sha256.as_str()))
            .collect::<Vec<_>>(),
    ))?;
    let directory = root.join(format!("{label}-{:x}", Sha256::digest(&identity)));
    if !directory.try_exists()? {
        let staging = root.join(format!(".copy-{}", uuid::Uuid::new_v4()));
        let mut stage_builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            stage_builder.mode(0o700);
        }
        stage_builder.create(&staging)?;
        for (role, file) in artifacts(&original) {
            let destination = staging.join(filename(role, file));
            let mut source = fs::File::open(&file.path)
                .with_context(|| super::LaunchPath::new(&file.path, "selected_native_manifest_artifact"))?;
            let mut target = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&destination)?;
            std::io::copy(&mut source, &mut target)?;
            target.sync_all()?;
            drop(target);
            fs::set_permissions(&destination, source.metadata()?.permissions())?;
            ensure!(
                crate::agent_management::file_sha256(&destination)? == file.sha256,
                "native artifact changed during copy: {role}"
            );
        }
        // The lock serializes copy publishers; never overwrite a published directory.
        ensure!(
            !directory.try_exists()?,
            "managed native destination appeared during copy"
        );
        #[cfg(unix)]
        fs::File::open(&staging)?.sync_all()?;
        fs::rename(&staging, &directory)?;
        #[cfg(unix)]
        fs::File::open(&root)?.sync_all()?;
    }
    ensure!(
        !fs::symlink_metadata(&directory)?.file_type().is_symlink(),
        "managed native directory is a symlink"
    );
    let mut managed = original.clone();
    replace_paths(&mut managed, &directory)?;
    for (_, file) in artifacts(&managed) {
        ensure!(
            is_inside(&file.path, &directory),
            "managed artifact escapes its directory"
        );
        file.validate()
            .context("existing managed native copy is corrupt; refusing overwrite")?;
    }
    let bytes = serde_json::to_vec_pretty(&managed)?;
    let manifests = root.join("bundles");
    fs::create_dir_all(&manifests)?;
    let manifest = manifests.join(format!("{:x}.json", Sha256::digest(&bytes)));
    if manifest.try_exists()? {
        ensure!(
            fs::read(&manifest)? == bytes,
            "managed native template changed; refusing overwrite"
        );
    } else {
        crate::config::atomic::write_private_bytes_atomic(&manifest, &bytes)?;
    }
    // Version labels remain evidence-based: never guess an unknown SHA's version
    // from registry.latest. Registered bytes gain both original and managed paths.
    if let Some(registry) = &mut registry {
        for (old, new) in std::iter::once((&original.executable, &managed.executable))
            .chain(original.cli.iter().zip(managed.cli.iter()))
        {
            // Frontend-only updates are supported: the CLI's version belongs
            // to its own SHA, never the backend or registry.latest.
            let Some(record) = registry.runtime_artifacts.get(old.sha256.as_str()).cloned() else {
                continue;
            };
            for path in [&old.path, &new.path] {
                let key = path
                    .to_str()
                    .context("native path is not UTF-8")?
                    .to_owned();
                // Do not repair contradictory historical display metadata as
                // part of runtime creation. Status reports missing aliases.
                registry
                    .runtime_paths
                    .entry(key)
                    .or_insert_with(|| record.clone());
            }
        }
        let bytes = serde_json::to_vec_pretty(registry)?;
        let record_paths = || -> anyhow::Result<()> {
            let _registry_write = super::version_registry::lock_writer(&registry_path)?;
            let current = fs::read(&registry_path).ok();
            if bytes.len() <= 64 * 1024
                && current == before_bytes
                && before_bytes.as_ref().is_some_and(|bytes| {
                    serde_json::from_slice::<super::version_registry::NativeVersionRegistry>(bytes)
                        .ok().as_ref() != Some(&*registry)
                })
            {
                crate::config::atomic::write_private_bytes_atomic(&registry_path, &bytes)?;
            }
            Ok(())
        };
        if let Err(error) = record_paths() {
                eprintln!("native version display aliases could not be recorded: {error}");
        }
    }
    Ok(LocalDeployment {
        native_home: deployment.native_home.clone(),
        bundle_manifest: manifest.canonicalize()?,
        job_mcp: deployment.job_mcp.clone(),
    })
}

/// Explicit kit/owner operation. Only the new default is selected; old bundles
/// and all session pins remain byte-identical and their source paths remain valid.
pub fn manage_selected() -> anyhow::Result<ManagedStatus> {
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    let path = crate::config::paths::runtime_dir()?.join("light/deployment.json");
    let before = fs::read(&path)?;
    let selected: LocalDeployment = serde_json::from_slice(&before)?;
    let managed = copy(&selected)?;
    select_if_unchanged(&managed, &before)?;
    status(&managed)
}

/// Backfill the active managed selection on Management startup and after
/// independent install. Probe only artifacts whose version is still unknown.
pub fn backfill_selected_versions() -> anyhow::Result<()> {
    let Some(selected) = LocalDeployment::selected()? else { return Ok(()) };
    let bundle: StockBundle = serde_json::from_slice(&fs::read(&selected.bundle_manifest)?)?;
    backfill_bundle_versions(&bundle, &selected.native_home, Some(&selected))
}

/// Also reconcile managed bundles pinned by existing agents. Pin evidence
/// authenticates the immutable manifest, and never advances the current default.
pub fn backfill_installed_versions() -> anyhow::Result<()> {
    use std::collections::HashSet;
    if let Err(error) = backfill_selected_versions() {
        eprintln!("selected Native version backfill unavailable: {error:#}");
    }
    let managed = root()?;
    // The runtime reference projection marks only retired sessions as archived.
    // It keeps launch pins without loading transcripts or the complete session store.
    let path = crate::session::store::cutex_sessions_path()?;
    let references = crate::session::store::runtime_references_at(&path)?;
    let mut seen = HashSet::new();
    for pin in references.values().filter(|record| !record.archived)
        .filter_map(|record| record.explicit_launch.as_ref())
    {
        if !seen.insert((&pin.bundle_manifest, &pin.bundle_sha256))
            || !is_inside(&pin.bundle_manifest, &managed)
        {
            continue;
        }
        let result = (|| -> anyhow::Result<()> {
            pin.validate()?;
            let bytes = fs::read(&pin.bundle_manifest)?;
            ensure!(crate::role_revision::sha256_bytes(&bytes) == pin.bundle_sha256,
                "pinned Native bundle changed during backfill");
            let bundle = serde_json::from_slice(&bytes)?;
            backfill_bundle_versions(&bundle, &pin.native_home, None)
        })();
        if let Err(error) = result {
            eprintln!("pinned Native version backfill unavailable: {error:#}");
        }
    }
    Ok(())
}

fn backfill_bundle_versions(
    bundle: &StockBundle,
    native_home: &Path,
    selected: Option<&LocalDeployment>,
) -> anyhow::Result<()> {
    use super::version_registry;
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    let managed = root()?;
    let server = &bundle.executable;
    let cli = bundle.cli.as_ref();
    if !is_inside(&server.path, &managed) || cli.is_some_and(|file| !is_inside(&file.path, &managed)) {
        return Ok(());
    }
    let registry_path = version_registry::registry_path()?;
    let disk = version_registry::load(&registry_path)?;
    if disk.as_ref().is_some_and(|registry| {
        let recorded = |file: &VerifiedFile, latest: &version_registry::NativeVersionRecord| {
            registry.runtime_artifacts.get(file.sha256.as_str()).is_some_and(|record| {
                (selected.is_none() || record == latest)
                    && file.path.to_str().and_then(|path| registry.runtime_paths.get(path)) == Some(record)
            })
        };
        recorded(server, &registry.latest_runtime)
            && cli.is_none_or(|file| recorded(file, &registry.latest_cli))
    }) {
        return Ok(());
    }
    let known = version_registry::load_relaxed();
    let version_for = |file: &VerifiedFile| -> anyhow::Result<_> {
        let stamp = file.launch_stamp()?;
        file.validate()?;
        let version = known.as_ref().and_then(|registry| registry.runtime_version(file.sha256.as_str()))
            .map(str::to_owned).map_or_else(|| crate::profiles::native_models::native_version(file, native_home), Ok)?;
        semver::Version::parse(&version).context("Native did not report a semantic version")?;
        file.require_launch_stamp(&stamp)?;
        Ok((version, stamp))
    };
    let (server_version, server_stamp) = version_for(server)?;
    let cli_version = cli.and_then(|file| match version_for(file) {
        Ok((version, stamp)) => Some((file, version, stamp)),
        Err(error) => {
            eprintln!("native CLI version registration unavailable: {error:#}");
            None
        }
    });
    // The probe runs outside the selection lock. A concurrent install owns the
    // newer selection and its latest labels.
    let _selection = selected.map(|_| selection_lock()).transpose()?;
    if selected.is_some() && LocalDeployment::selected()?.as_ref() != selected {
        return Ok(());
    }
    server.require_launch_stamp(&server_stamp)?;
    if let Some((file, _, stamp)) = &cli_version {
        file.require_launch_stamp(stamp)?;
    }
    version_registry::record_bundle(
        (server, &server_version),
        cli_version.as_ref().map(|(file, version, _)| (*file, version.as_str())),
        selected.is_some(),
    )
}

/// Bootstrap runs the verified managed bundle. Compare the active selection
/// to the original selection, since copying can rewrite every artifact path.
pub fn verify_bootstrap_selection(
    selected: &LocalDeployment,
    managed: &LocalDeployment,
    bundle: &StockBundle,
) -> anyhow::Result<()> {
    let current = LocalDeployment::require_selected()?;
    if &current == selected || &current == managed {
        return Ok(());
    }
    let same_context = current.native_home.canonicalize()? == selected.native_home.canonicalize()?
        && current.job_mcp == selected.job_mcp;
    if same_context {
        let alternate: StockBundle = serde_json::from_slice(&fs::read(&current.bundle_manifest)
            .with_context(|| super::LaunchPath::new(&current.bundle_manifest, "selected_native_manifest"))?)?;
        if bundle.version == alternate.version
            && bundle.upstream_commit == alternate.upstream_commit
            && bundle.native_patch_commit == alternate.native_patch_commit
            && (bundle.shared_config.path == alternate.shared_config.path
                || bundle.shared_config.path.canonicalize().is_ok_and(|path| {
                    alternate.shared_config.path.canonicalize().is_ok_and(|alternate| path == alternate)
                }))
            && bundle.launch_config_sha256 == alternate.launch_config_sha256
            && artifacts(bundle).iter().map(|(role, file)| (*role, &file.sha256))
                .eq(artifacts(&alternate).iter().map(|(role, file)| (*role, &file.sha256)))
        {
            for (_, file) in artifacts(&alternate) {
                file.validate().with_context(|| super::LaunchPath::new(&file.path, "selected_native_manifest_artifact"))?;
            }
            return Ok(());
        }
    }
    anyhow::bail!("local deployment changed while preparing native arguments")
}

fn selection_lock() -> anyhow::Result<fs::File> {
    let root = root()?;
    fs::create_dir_all(&root)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join(".selection.lock"))?;
    fs2::FileExt::lock_exclusive(&lock)?;
    Ok(lock)
}

pub(crate) fn select_default(deployment: &LocalDeployment) -> anyhow::Result<()> {
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    let bundle: StockBundle = serde_json::from_slice(&fs::read(&deployment.bundle_manifest)?)?;
    for (_, file) in artifacts(&bundle) { file.validate()?; }
    let _guard = selection_lock()?;
    crate::config::atomic::write_private_pretty_json_atomic(
        &crate::config::paths::runtime_dir()?.join("light/deployment.json"),
        deployment,
        "native runtime selection",
    )
}

fn select_if_unchanged(managed: &LocalDeployment, before: &[u8]) -> anyhow::Result<()> {
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    let _guard = selection_lock()?;
    let path = crate::config::paths::runtime_dir()?.join("light/deployment.json");
    ensure!(
        fs::read(&path)? == before,
        "native selection changed during managed copy"
    );
    let selected: LocalDeployment = serde_json::from_slice(before)?;
    if managed.bundle_manifest != selected.bundle_manifest {
        crate::config::atomic::write_private_pretty_json_atomic(
            &path,
            managed,
            "managed native selection",
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
