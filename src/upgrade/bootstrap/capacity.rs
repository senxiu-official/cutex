//! Check the actual destination directories again after download and before activation.
use super::*;
use crate::upgrade::{program_pair::ProgramPair, service_identity, stage::space};

pub(super) type Require<'a> = &'a dyn Fn(&Path, u64) -> Result<u64>;

fn add(need: u64, bytes: u64) -> Result<u64> {
    need.checked_add(bytes)
        .ok_or_else(|| stage::upgrade_error(409, "disk_space_unverified", "新装所需空间计算溢出"))
}

pub(super) fn download_budget(size: u64) -> Result<u64> {
    // Keep room for the downloaded archive as well as unpacking and installation.
    add(space::staging_budget(&[size])?, size)
}

fn copy_budget(opts: &InstallOptions) -> Result<u64> {
    let pair = ProgramPair::for_release(&opts.release)?;
    pair.verify(&opts.source_dir)?;
    let mut need = space::staging_budget(&[])?;
    for name in pair.names() {
        let bytes = fs::symlink_metadata(opts.source_dir.join(name))?.len();
        need = add(need, bytes)?;
        // On Windows service install also copies both executables into bin.
        #[cfg(windows)]
        {
            need = add(need, bytes)?;
        }
    }
    for name in [
        MANIFEST_FILE,
        "manifest.json.minisig",
        "release-receipt.json",
    ] {
        let path = opts.source_dir.join(name);
        if ordinary(&path, false)? {
            need = add(need, fs::symlink_metadata(path)?.len())?;
        }
    }
    Ok(need)
}

pub(super) fn destinations(
    layout: &Layout,
    homes: &FreshHomes<'_>,
    plan: Option<&InstallOptions>,
    require: Require<'_>,
) -> Result<()> {
    let spare = space::staging_budget(&[])?;
    let (release, need) = match plan {
        Some(opts) => (opts.release.clone(), copy_budget(opts)?),
        None => (layout.read_install()?.active_release, spare),
    };
    require(&layout.release_dir(&release), need)?;
    #[cfg(windows)]
    require(&layout.bin_dir(), need)?;
    // A data root, the service files and the per-user commands can be on
    // different volumes from each other and from the installation.
    require(&layout.upgrade_dir(), spare)?;
    require(homes.active, spare)?;
    require(&crate::config::identity::registry_root(homes.user), spare)?;
    #[cfg(target_os = "linux")]
    {
        let units = match plan {
            Some(opts) => match &opts.unit_dir {
                Some(dir) => dir.clone(),
                None => service_identity::default_dir()?,
            },
            None => service_identity::recorded_dir(&layout.read_install()?)?,
        };
        require(&units, spare)?;
        if crate::upgrade::aliases::optional_bin_available(homes.user)? {
            require(&homes.user.join(".local/bin"), spare)?;
        }
    }
    #[cfg(windows)]
    {
        // The data reservation is already physical. Check the profile's
        // volume without passing a profile junction to require_directory.
        let user = crate::upgrade::layout::windows::default_parent(homes.user)?;
        require(&user, spare)?;
        #[cfg(not(test))]
        let system = std::env::var_os("SystemRoot")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
            .context("无法确定 Windows 任务所在卷")?;
        #[cfg(test)]
        let system = user.join("Windows");
        require(&system, spare)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn budgets_reject_multiplication_and_addition_overflow() {
        let spare = space::staging_budget(&[]).unwrap();
        assert_eq!(download_budget(10).unwrap(), spare + 50);
        let size = (u64::MAX - spare) / 5 + 1;
        for error in [
            download_budget(u64::MAX),
            download_budget(size),
            add(u64::MAX, 1),
        ] {
            assert_eq!(
                error
                    .unwrap_err()
                    .downcast_ref::<stage::UpgradeError>()
                    .unwrap()
                    .code,
                "disk_space_unverified"
            );
        }
    }
}
