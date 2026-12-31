//! Switching what runs (RFC §4.2 swap, §5.1).
//!
//! - [`activate`]: the services' executable: Linux `current` link, Windows
//!   `bin\cutex.exe` / `bin\cutex-mcp.exe` rename swap; the install record
//!   keeps `previousRelease`.
//! - [`select_runtime`] (full mode): a v4 bundle manifest in
//!   `releases/<r>/manifests/default.json` (new native and / or this release's
//!   facade, the host's native home config), selected for NEW agents with the
//!   same `LocalDeployment::install` as `cutex human install-runtime`
//!   (native home and job MCP descriptor kept). Existing agents keep their
//!   pinned bundle until a runtime-package run moves them.
//! - [`register_native`]: native version registry entries (display only).

use std::path::{Path, PathBuf};

use anyhow::{ensure, Context};

use super::layout::Layout;
use super::manifest::ReleaseManifest;
use super::program_pair::ProgramPair;
use super::stage::{NATIVE_APP_SERVER, NATIVE_CLI, NATIVE_CODE_MODE_HOST, NATIVE_SCHEMA};
use crate::launch::stock::{StockBundle, VerifiedFile};

/// Canonical spelling for bundle paths (no verbatim prefix on Windows).
fn canonical(path: &Path) -> anyhow::Result<PathBuf> {
    let resolved = path.canonicalize().with_context(|| format!("resolve {}", path.display()))?;
    Ok(PathBuf::from(crate::agent_management::strip_verbatim_prefix(&resolved.to_string_lossy())))
}

fn verified(path: &Path) -> anyhow::Result<VerifiedFile> {
    let path = canonical(path)?;
    Ok(VerifiedFile { sha256: crate::agent_management::file_sha256(&path)?, path })
}

/// Point the services at `release`. Returns the release that ran before.
pub fn activate(layout: &Layout, release: &str) -> anyhow::Result<String> {
    super::layout::ensure_label(release, "release")?;
    let mut record = layout.read_install()?;
    #[cfg(windows)]
    let before = record.clone();
    let previous = layout.active_release().unwrap_or_else(|_| record.active_release.clone());
    #[cfg(windows)]
    let swap = windows_bin::replace(layout, &previous, release)?;
    #[cfg(unix)]
    super::program_pair::point_current(layout, release)?;
    if previous != release {
        record.previous_release = Some(previous.clone());
    }
    record.active_release = release.to_string();
    #[cfg(windows)]
    {
        if let Err(error) = layout.write_install(&record) {
            if layout.read_install().is_ok_and(|actual| actual == before) {
                swap.restore().with_context(|| format!("install record failed ({error:#}); restore the old program pair"))?;
            }
            return Err(error);
        }
        swap.discard_backups();
    }
    #[cfg(not(windows))]
    layout.write_install(&record)?;
    Ok(previous)
}

#[cfg(windows)]
pub(super) fn verify_pre_activation_bin(layout: &Layout, from: &str, to: &str) -> anyhow::Result<()> {
    windows_bin::check_main_slot(&layout.bin_dir(), ProgramPair::for_release(from)?, ProgramPair::for_release(to)?)
}

#[cfg(any(windows, all(test, unix)))]
mod windows_bin {
    use super::*;
    use crate::upgrade::{integrity, layout, manifest, program_pair::{require_directory, require_regular_file}};

    struct Member {
        destination: PathBuf,
        backup: Option<PathBuf>,
        copied_hash: Option<String>,
    }

    #[derive(Default)]
    pub(super) struct BinSwap {
        members: Vec<Member>,
    }

    impl BinSwap {
        fn copy(&mut self, source: &Path, destination: PathBuf, hash: &str) -> anyhow::Result<()> {
            let backup = if let Some(name) = require_if_present(&destination)? {
                let backup = destination.with_file_name(format!("{name}.old-{}", uuid::Uuid::new_v4().simple()));
                ensure!(require_if_present(&backup)?.is_none(), "backend program backup already exists");
                std::fs::rename(&destination, &backup).context("move current backend program aside")?;
                Some(backup)
            } else {
                None
            };
            self.members.push(Member { destination, backup, copied_hash: None });
            let member = self.members.last_mut().expect("tracked program replacement");
            layout::copy_file_atomic(source, &member.destination)?;
            member.copied_hash = Some(hash.into());
            Ok(())
        }

        pub(super) fn restore(self) -> anyhow::Result<()> {
            for member in self.members.into_iter().rev() {
                if let Some(hash) = member.copied_hash {
                    require_regular_file(&member.destination)?;
                    ensure!(manifest::file_sha256_hex(&member.destination)? == hash,
                        "backend program changed during swap recovery");
                    std::fs::remove_file(&member.destination).context("remove newly copied backend program")?;
                }
                if let Some(backup) = member.backup {
                    ensure!(require_if_present(&member.destination)?.is_none(), "backend program destination reappeared during swap recovery");
                    std::fs::rename(backup, member.destination).context("restore original backend program")?;
                }
            }
            Ok(())
        }

        pub(super) fn discard_backups(self) {
            for backup in self.members.into_iter().filter_map(|member| member.backup) {
                let _ = std::fs::remove_file(backup);
            }
        }
    }

    fn require_if_present(path: &Path) -> anyhow::Result<Option<&str>> {
        match std::fs::symlink_metadata(path) {
            Ok(_) => {
                require_regular_file(path)?;
                Ok(Some(path.file_name().and_then(|name| name.to_str()).context("invalid backend program name")?))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error).context("inspect Windows backend program destination"),
        }
    }

    #[cfg(windows)]
    fn same_file(first: &Path, second: &Path) -> anyhow::Result<bool> {
        use crate::platform::private_fs::identity;
        Ok(identity(&std::fs::File::open(first)?)? == identity(&std::fs::File::open(second)?)?)
    }

    #[cfg(unix)]
    fn same_file(first: &Path, second: &Path) -> anyhow::Result<bool> {
        use std::os::unix::fs::MetadataExt;
        let first = std::fs::metadata(first)?;
        let second = std::fs::metadata(second)?;
        Ok((first.dev(), first.ino()) == (second.dev(), second.ino()))
    }

    // The predecessor pair can still verify after copying just the renamed
    // main program. Only an empty slot or a pre-existing alias is untouched.
    pub(super) fn check_main_slot(bin: &Path, before: ProgramPair, target: ProgramPair) -> anyhow::Result<()> {
        let new_main = bin.join(target.main_name());
        if target != before && require_if_present(&new_main)?.is_some() {
            ensure!(same_file(&new_main, &bin.join(before.main_name()))?,
                "new backend program name is occupied by a different Windows file");
        }
        Ok(())
    }

    pub(super) fn replace(layout: &Layout, previous: &str, release: &str) -> anyhow::Result<BinSwap> {
        let before = ProgramPair::for_release(previous)?;
        let target = ProgramPair::for_release(release)?;
        let old_hashes = integrity::read(layout, previous).context("current backend program pair is unrecorded")?.files;
        let target_record = integrity::read(layout, release).context("target backend program pair is unrecorded")?;
        let target_hashes = integrity::file_hashes(layout, release)?;
        ensure!(target_record.files == target_hashes, "target backend program pair changed since verification");

        let bin = layout.bin_dir();
        require_directory(&bin)?;
        #[cfg(windows)]
        crate::upgrade::stage::space::require_bin_copy_space(&bin, &layout.release_dir(release), target)?;
        for name in before.names() {
            let path = bin.join(name);
            require_regular_file(&path)?;
            ensure!(old_hashes.get(name) == Some(&manifest::file_sha256_hex(&path)?),
                "current Windows backend program {name} does not match its release record");
        }
        check_main_slot(&bin, before, target)?;

        let mut swap = BinSwap::default();
        for name in target.names() {
            if let Err(error) = swap.copy(&layout.release_dir(release).join(name), bin.join(name), &target_hashes[name]) {
                swap.restore().with_context(|| format!("program swap failed ({error:#}); restore the old program pair"))?;
                return Err(error);
            }
        }
        Ok(swap)
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::upgrade::stage::fixtures::temp;

        #[test]
        fn renamed_main_copy_is_not_an_untouched_windows_pair() {
            let bin = temp("interrupted-main");
            let before = ProgramPair::for_release("0.3.0").unwrap();
            let target = ProgramPair::for_release("0.3.1").unwrap();
            let original = bin.join(before.main_name());
            let new_main = bin.join(target.main_name());
            std::fs::write(&original, b"original").unwrap();
            check_main_slot(&bin, before, target).unwrap();
            std::fs::hard_link(&original, &new_main).unwrap();
            check_main_slot(&bin, before, target).unwrap();
            std::fs::rename(&new_main, bin.join("old-alias")).unwrap();
            std::fs::write(&new_main, b"target").unwrap();
            assert!(check_main_slot(&bin, before, target).is_err());
            std::fs::remove_dir_all(bin).unwrap();
        }

        #[test]
        fn a_failed_second_copy_restores_both_original_members() {
            let dir = temp("pair-revert");
            let main = dir.join("main");
            let facade = dir.join("facade");
            let source = dir.join("source");
            std::fs::write(&main, b"old main").unwrap();
            std::fs::write(&facade, b"old facade").unwrap();
            std::fs::write(&source, b"new main").unwrap();
            let mut swap = BinSwap::default();
            swap.copy(&source, main.clone(), &manifest::sha256_hex(b"new main")).unwrap();
            assert!(swap.copy(&dir.join("missing"), facade.clone(), "missing").is_err());
            swap.restore().unwrap();
            assert_eq!(std::fs::read(main).unwrap(), b"old main");
            assert_eq!(std::fs::read(facade).unwrap(), b"old facade");
            std::fs::remove_dir_all(dir).unwrap();
        }
    }
}

/// Native files to pin: the release's native (`natives/<version>`) or the
/// currently selected bundle's.
struct NativeFiles {
    executable: VerifiedFile,
    cli: Option<VerifiedFile>,
    code_mode_host: VerifiedFile,
    schema: VerifiedFile,
    upstream_commit: String,
    native_patch_commit: Option<String>,
}

fn native_from_dir(dir: &Path, commit: &str, patch: Option<&str>) -> anyhow::Result<NativeFiles> {
    Ok(NativeFiles {
        executable: verified(&dir.join(NATIVE_APP_SERVER))?,
        cli: dir.join(NATIVE_CLI).is_file().then(|| verified(&dir.join(NATIVE_CLI))).transpose()?,
        code_mode_host: verified(&dir.join(NATIVE_CODE_MODE_HOST))?,
        schema: verified(&dir.join(NATIVE_SCHEMA))?,
        upstream_commit: commit.to_string(),
        native_patch_commit: patch.map(str::to_string),
    })
}

fn native_from_bundle(bundle: &StockBundle) -> NativeFiles {
    NativeFiles {
        executable: bundle.executable.clone(),
        cli: bundle.cli.clone(),
        code_mode_host: bundle.code_mode_host.clone(),
        schema: bundle.schema.clone(),
        upstream_commit: bundle.upstream_commit.clone(),
        native_patch_commit: bundle.native_patch_commit.clone(),
    }
}

/// The native home new agents start from (kept across upgrades); its
/// `config.toml` is pinned as the bundle's shared config (created empty on
/// a fresh install).
fn native_home(selected: Option<&crate::launch::local_deployment::LocalDeployment>) -> anyhow::Result<PathBuf> {
    let home = match selected {
        Some(deployment) => deployment.native_home.clone(),
        None => crate::config::paths::host_codex_home_dir()?,
    };
    if !home.is_dir() {
        std::fs::create_dir_all(&home)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    let config = home.join("config.toml");
    if !config.is_file() {
        std::fs::write(&config, b"")?;
    }
    canonical(&home)
}

/// Write `releases/<release>/manifests/default.json`; returns its path.
fn write_bundle(layout: &Layout, release: &str, native: NativeFiles, home: &Path) -> anyhow::Result<PathBuf> {
    let pair = ProgramPair::for_release(release)?;
    let bundle = StockBundle {
        version: 4,
        upstream_commit: native.upstream_commit,
        native_patch_commit: native.native_patch_commit,
        executable: native.executable,
        cli: native.cli,
        code_mode_host: native.code_mode_host,
        facade: verified(&layout.release_dir(release).join(pair.facade_name()))?,
        schema: native.schema,
        shared_config: verified(&home.join("config.toml"))?,
        launch_config_sha256: None,
    };
    let path = layout.release_dir(release).join("manifests").join("default.json");
    crate::config::atomic::write_pretty_json_atomic(&path, &bundle, "runtime bundle manifest")?;
    canonical(&path)
}

/// Full mode: select this release's runtime package for new agents.
/// Returns false when there is nothing to select (no native anywhere).
pub fn select_runtime(layout: &Layout, release: &str, manifest: &ReleaseManifest) -> anyhow::Result<bool> {
    let _runtime_reference = crate::runtime::reference_guard::acquire_shared()?;
    use crate::launch::local_deployment::LocalDeployment;
    let selected = LocalDeployment::selected()?;
    let native = match &manifest.native {
        Some(part) => {
            let dir = layout.native_dir(&part.version);
            ensure!(dir.join(NATIVE_APP_SERVER).is_file(), "native {} is not staged", part.version);
            native_from_dir(&dir, &part.commit, part.native_patch_commit.as_deref())?
        }
        None => match &selected {
            Some(deployment) => {
                let bundle: StockBundle = serde_json::from_slice(&std::fs::read(&deployment.bundle_manifest)?)
                    .context("selected runtime bundle unreadable")?;
                native_from_bundle(&bundle)
            }
            None => return Ok(false),
        },
    };
    let home = native_home(selected.as_ref())?;
    let manifest_path = write_bundle(layout, release, native, &home)?;
    LocalDeployment {
        native_home: home,
        bundle_manifest: manifest_path,
        job_mcp: selected.and_then(|deployment| deployment.job_mcp),
    }
    .install()?;
    if let Some(part) = &manifest.native {
        register_native(&part.version, &layout.native_dir(&part.version))?;
    }
    Ok(true)
}

/// Record `version` for the staged native files in the version registry
/// and make it the latest (display metadata; a failure is not fatal for
/// launches, but the caller reports it).
pub fn register_native(version: &str, dir: &Path) -> anyhow::Result<()> {
    use crate::launch::version_registry::{NativeVersionRecord, NativeVersionRegistry, REGISTRY_SCHEMA};
    let path = crate::launch::version_registry::registry_path()?;
    let _lock = crate::launch::version_registry::lock_writer(&path)?;
    let record = NativeVersionRecord {
        version: version.to_string(),
        recorded_at: chrono::Utc::now().format("%Y-%m-%dT%H:%M%:z").to_string(),
    };
    let mut registry = crate::launch::version_registry::load(&path).ok().flatten().unwrap_or_else(|| NativeVersionRegistry {
        schema: REGISTRY_SCHEMA.into(),
        latest_cli: record.clone(),
        latest_runtime: record.clone(),
        runtime_artifacts: Default::default(),
        runtime_paths: Default::default(),
    });
    let server = canonical(&dir.join(NATIVE_APP_SERVER))?;
    registry.runtime_artifacts.insert(super::manifest::file_sha256_hex(&server)?, record.clone());
    registry.runtime_paths.insert(server.to_string_lossy().into_owned(), record.clone());
    registry.latest_runtime = record.clone();
    if dir.join(NATIVE_CLI).is_file() {
        registry.latest_cli = record;
    }
    crate::config::atomic::write_private_pretty_json_atomic(&path, &registry, "native version registry")
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::upgrade::layout::{CUTEX_EXE, FACADE_EXE};
    use crate::upgrade::stage::fixtures::installed_layout;

    #[test]
    fn renamed_release_switches_and_rolls_back_without_old_name_in_archive() {
        use crate::upgrade::{minisign::test_key::TestKey, source::Source, stage::{self, fixtures::{publish, temp}}};
        let layout = installed_layout("0.3.0", 40);
        let root = temp("swap-rename");
        let key = TestKey::new(1);
        publish(&root, &key, "0.3.1", 41, None, |_| {});
        let source = Source::Dir { root: root.clone() };
        let keys = [key.public()];
        assert!(stage::stage(&layout, &source, &keys, "release", "0.3.1", &Default::default()).unwrap().preflight_ok);
        let new = ProgramPair::for_release("0.3.1").unwrap();
        let old = ProgramPair::for_release("0.3.0").unwrap();

        assert_eq!(activate(&layout, "0.3.1").unwrap(), "0.3.0");
        assert!(layout.current_link().join(new.main_name()).is_file());
        assert!(!layout.current_link().join(old.main_name()).exists());
        assert_eq!(activate(&layout, "0.3.0").unwrap(), "0.3.1");
        assert!(layout.current_link().join(old.main_name()).is_file());

        // Exercise the Windows swap sequence on this host, with the same
        // hard-link relationship managed by the command-alias installer.
        let bin = layout.bin_dir();
        std::fs::create_dir(&bin).unwrap();
        for name in old.names() {
            std::fs::copy(layout.release_dir("0.3.0").join(name), bin.join(name)).unwrap();
        }
        let old_main = bin.join(old.main_name());
        let new_main = bin.join(new.main_name());
        std::fs::copy(&old_main, &new_main).unwrap();
        assert!(windows_bin::replace(&layout, "0.3.0", "0.3.1").is_err());
        assert_eq!(std::fs::read(&new_main).unwrap(), std::fs::read(&old_main).unwrap());
        std::fs::remove_file(&new_main).unwrap();
        std::fs::hard_link(&old_main, &new_main).unwrap();
        let swap = windows_bin::replace(&layout, "0.3.0", "0.3.1").unwrap();
        assert_ne!(std::fs::read(&new_main).unwrap(), std::fs::read(&old_main).unwrap());
        swap.restore().unwrap();
        assert_eq!(std::fs::read(&new_main).unwrap(), std::fs::read(&old_main).unwrap());
        windows_bin::replace(&layout, "0.3.0", "0.3.1").unwrap().discard_backups();
        std::fs::remove_file(&old_main).unwrap();
        std::fs::hard_link(&new_main, &old_main).unwrap();
        windows_bin::replace(&layout, "0.3.1", "0.3.0").unwrap().discard_backups();
        assert_eq!(std::fs::read(&old_main).unwrap(), std::fs::read(layout.release_dir("0.3.0").join(old.main_name())).unwrap());
        for path in [layout.base, root] {
            std::fs::remove_dir_all(path).unwrap();
        }
    }

    #[test]
    fn activate_switches_current_and_records_previous() {
        let layout = installed_layout("r239", 40);
        let other = installed_layout("r240", 41);
        // Install r240 next to r239 in the same base.
        std::fs::create_dir_all(layout.release_dir("r240")).unwrap();
        for exe in [CUTEX_EXE, FACADE_EXE] {
            std::fs::copy(other.release_dir("r240").join(exe), layout.release_dir("r240").join(exe)).unwrap();
        }
        assert_eq!(activate(&layout, "r240").unwrap(), "r239");
        assert_eq!(layout.active_release().unwrap(), "r240");
        let record = layout.read_install().unwrap();
        assert_eq!((record.active_release.as_str(), record.previous_release.as_deref()), ("r240", Some("r239")));
        assert_eq!(activate(&layout, "r239").unwrap(), "r240");
        assert_eq!(layout.read_install().unwrap().previous_release.as_deref(), Some("r240"));
        assert!(activate(&layout, "r999").is_err());
        std::fs::remove_dir_all(&layout.base).unwrap();
        std::fs::remove_dir_all(&other.base).unwrap();
    }

    #[test]
    fn generated_bundle_passes_the_stock_reference_checks() {
        let layout = installed_layout("r240", 41);
        let dir = layout.native_dir("0.162.1-r53");
        std::fs::create_dir_all(&dir).unwrap();
        for (file, data) in [(NATIVE_APP_SERVER, "srv"), (NATIVE_CLI, "cli"), (NATIVE_CODE_MODE_HOST, "host"), (NATIVE_SCHEMA, "{}")] {
            std::fs::write(dir.join(file), data).unwrap();
        }
        let home = layout.base.join("native-home");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::write(home.join("config.toml"), "model = \"x\"\n").unwrap();
        let home = canonical(&home).unwrap();
        let native = native_from_dir(&dir, "a956835d020762cb2b570053af06f643a11c0ecc", None).unwrap();
        let path = write_bundle(&layout, "r240", native, &home).unwrap();
        let digest = crate::agent_management::file_sha256(&path).unwrap();
        let bundle = StockBundle::load_references(&home, &path, &digest).unwrap();
        assert_eq!(bundle.version, 4);
        assert!(bundle.soon_ingress());
        assert!(bundle.facade.path.ends_with("releases/r240/cutex-mcp"));
        assert!(bundle.executable.path.ends_with("natives/0.162.1-r53/codex-app-server"));
        std::fs::remove_dir_all(&layout.base).unwrap();
    }
}
