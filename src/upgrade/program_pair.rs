//! Backend executable names for releases admitted by the upgrade path.

use std::path::Path;

use anyhow::{ensure, Context};

const LEGACY_MAIN: &str = "cutex";
const RENAMED_MAIN: &str = "tethys-une-core";
const FACADE: &str = "cutex-mcp";
// From 0.3.2 onward only the main executable changes (0.3.1 shipped the
// systemd fix without the rename). The MCP name stays fixed, and historical
// non-product release identifiers keep their layout.
const FIRST_RENAMED: (u64, u64, u64) = (0, 3, 2);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProgramPair {
    main: &'static str,
    facade: &'static str,
}

impl ProgramPair {
    /// The caller supplies the release from a verified manifest or the
    /// managed installation record. Directory contents never pick the name.
    pub fn for_release(release: &str) -> anyhow::Result<Self> {
        Self::for_platform(release, cfg!(windows))
    }

    fn for_platform(release: &str, windows: bool) -> anyhow::Result<Self> {
        super::manifest::check_release_label(release)?;
        let product_version = release.strip_prefix('v').unwrap_or(release);
        let renamed = if product_version.contains('.')
            && product_version
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_digit)
        {
            let version = semver::Version::parse(product_version)
                .with_context(|| format!("invalid backend product version {release}"))?;
            let renamed = (version.major, version.minor, version.patch) >= FIRST_RENAMED;
            // Keep legacy v-prefixed identifiers readable without treating
            // a repository tag as a new product release identifier.
            ensure!(
                !renamed || product_version == release,
                "invalid backend product version {release}"
            );
            renamed
        } else {
            false
        };
        let main = match (renamed, windows) {
            (false, false) => LEGACY_MAIN,
            (false, true) => "cutex.exe",
            (true, false) => RENAMED_MAIN,
            (true, true) => "tethys-une-core.exe",
        };
        Ok(Self {
            main,
            facade: if windows { "cutex-mcp.exe" } else { FACADE },
        })
    }

    pub(crate) fn is_renamed(self) -> bool {
        self.main.strip_suffix(".exe").unwrap_or(self.main) == RENAMED_MAIN
    }

    pub fn main_name(self) -> &'static str {
        self.main
    }

    pub fn facade_name(self) -> &'static str {
        self.facade
    }

    pub(crate) fn names(self) -> [&'static str; 2] {
        [self.main, self.facade]
    }

    /// Validate a release directory, not the installed command-alias directory.
    pub fn verify(self, dir: &Path) -> anyhow::Result<()> {
        require_directory(dir)?;
        let entries = std::fs::read_dir(dir)
            .with_context(|| format!("read backend release directory {}", dir.display()))?;
        let mut names = Vec::new();
        for entry in entries {
            let entry = entry?;
            if let Ok(name) = entry.file_name().into_string() {
                if program_name(&name) {
                    names.push(name);
                }
            }
        }
        self.verify_names(names.iter().map(String::as_str))?;
        for name in self.names() {
            require_regular_file(&dir.join(name))?;
        }
        Ok(())
    }

    /// Check the archive entries as well as the extracted names. An unpacker
    /// may collapse repeated entries or OS aliases onto one output path.
    pub(crate) fn verify_archive(self, entries: &[super::archive::Entry]) -> anyhow::Result<()> {
        self.verify_names(entries.iter().map(|entry| entry.path.as_str()))
    }

    fn verify_names<'a>(self, names: impl IntoIterator<Item = &'a str>) -> anyhow::Result<()> {
        let mut counts = [0u8; 2];
        for name in names.into_iter().filter(|name| program_name(name)) {
            let index = self
                .names()
                .iter()
                .position(|expected| *expected == name)
                .with_context(|| {
                    format!(
                        "unexpected backend program {name:?}, expected {} and {}",
                        self.main, self.facade
                    )
                })?;
            ensure!(counts[index] == 0, "duplicate backend program {name:?}");
            counts[index] += 1;
        }
        for (name, count) in self.names().into_iter().zip(counts) {
            ensure!(count == 1, "missing backend program {name:?}");
        }
        Ok(())
    }
}

fn program_name(name: &str) -> bool {
    let name = name.trim_end_matches(['.', ' ']).to_ascii_lowercase();
    let stem = name.strip_suffix(".exe").unwrap_or(&name);
    matches!(stem, LEGACY_MAIN | RENAMED_MAIN | FACADE)
}

pub(crate) fn require_regular_file(path: &Path) -> anyhow::Result<()> {
    let metadata = std::fs::symlink_metadata(path)
        .with_context(|| format!("inspect backend program {}", path.display()))?;
    ensure!(
        metadata.is_file(),
        "backend program {} must be a regular file",
        path.display()
    );
    require_no_reparse_point(path, &metadata)
}

pub(crate) fn require_directory(path: &Path) -> anyhow::Result<()> {
    let metadata = std::fs::symlink_metadata(path)
        .with_context(|| format!("inspect backend directory {}", path.display()))?;
    ensure!(
        metadata.is_dir(),
        "backend directory {} must be a regular directory",
        path.display()
    );
    require_no_reparse_point(path, &metadata)
}

fn require_no_reparse_point(_path: &Path, _metadata: &std::fs::Metadata) -> anyhow::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
        ensure!(
            _metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0,
            "backend path {} must not be a reparse point",
            _path.display()
        );
    }
    Ok(())
}

/// Select a verified release directory while keeping both release directories intact.
#[cfg(unix)]
pub(crate) fn point_current(layout: &super::layout::Layout, release: &str) -> anyhow::Result<()> {
    ProgramPair::for_release(release)?.verify(&layout.release_dir(release))?;
    let target = Path::new("releases").join(release);
    let temp = layout
        .base
        .join(format!(".current-{}", uuid::Uuid::new_v4().simple()));
    std::os::unix::fs::symlink(target, &temp).context("create backend selector")?;
    if let Err(error) = std::fs::rename(&temp, layout.current_link()) {
        let _ = std::fs::remove_file(&temp);
        return Err(error).context("switch backend selector");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn release_directory_cannot_be_a_link_to_another_pair() {
        let root = crate::upgrade::stage::fixtures::temp("linked-pair");
        let actual = root.join("real");
        std::fs::create_dir(&actual).unwrap();
        let pair = ProgramPair::for_release("0.3.2").unwrap();
        for name in pair.names() {
            std::fs::write(actual.join(name), b"synthetic").unwrap();
        }
        let linked = root.join("linked");
        std::os::unix::fs::symlink(&actual, &linked).unwrap();
        pair.verify(&actual).unwrap();
        assert!(pair.verify(&linked).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn version_selects_the_program_pair_on_both_platforms() {
        for legacy in [
            "0.2.9",
            "0.3.0",
            "v0.3.0",
            "0.3.1",
            "v0.3.1",
            "r362",
            "dev-5f30a7c",
        ] {
            assert_eq!(
                ProgramPair::for_platform(legacy, false).unwrap().names(),
                ["cutex", "cutex-mcp"]
            );
            assert_eq!(
                ProgramPair::for_platform(legacy, true).unwrap().names(),
                ["cutex.exe", "cutex-mcp.exe"]
            );
        }
        for release in ["0.3.2", "0.3.3", "0.3.10", "0.4.0", "1.0.0"] {
            let unix = ProgramPair::for_platform(release, false).unwrap();
            let windows = ProgramPair::for_platform(release, true).unwrap();
            assert_eq!(unix.names(), ["tethys-une-core", "cutex-mcp"]);
            assert_eq!(windows.names(), ["tethys-une-core.exe", "cutex-mcp.exe"]);
            assert!(unix.is_renamed() && windows.is_renamed());
            assert!(unix.verify_names(["cutex", "cutex-mcp"]).is_err());
            assert!(windows
                .verify_names([windows.main_name(), windows.facade_name(), "cutex.exe"])
                .is_err());
        }
        for unsupported in [
            "v0.3.2",
            "0.3.1-rc1",
            "0.3.2-rc1",
            "0.4.0-rc1",
            "0.03.2",
            "0.3.2.1",
            "../0.3.2",
        ] {
            assert!(
                ProgramPair::for_platform(unsupported, false).is_err(),
                "{unsupported}"
            );
        }
    }

    #[test]
    fn later_releases_still_require_signed_archive_evidence() {
        use crate::upgrade::{integrity, stage::fixtures::installed_layout};

        for release in ["0.3.0", "0.3.1", "0.3.2", "0.4.0"] {
            // The fixture has matching program hashes but a service-install
            // receipt, without a signed manifest or archive digest.
            let layout = installed_layout(release, 41);
            let result = integrity::verify_executable_path(&layout, &[], release);
            if matches!(release, "0.3.0" | "0.3.1") {
                assert_eq!(result.unwrap(), layout.release_executable(release));
            } else {
                let error = result.unwrap_err();
                assert!(format!("{error:#}").contains("no trusted program layout"));
            }
            std::fs::remove_dir_all(layout.base).unwrap();
        }
    }

    #[test]
    fn archive_names_cannot_supply_a_fallback_or_ambiguous_pair() {
        let pair = ProgramPair::for_platform("0.3.2", true).unwrap();
        for extra in [
            "cutex.exe",
            "tethys-une-core.exe",
            "CUTEX-MCP.EXE",
            "cutex-mcp.exe.",
            "cutex-mcp",
        ] {
            assert!(
                pair.verify_names([pair.main_name(), pair.facade_name(), extra])
                    .is_err(),
                "{extra}"
            );
        }
        assert!(pair.verify_names(["cutex.exe", "cutex-mcp.exe"]).is_err());
        assert!(pair.verify_names(["tethys-une-core.exe"]).is_err());
        pair.verify_names([pair.main_name(), pair.facade_name(), "licenses/README"])
            .unwrap();
    }
}
