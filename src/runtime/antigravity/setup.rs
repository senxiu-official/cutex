//! Shared host discovery for explicit owner setup and component preparation.
//! No process is launched by the discovery read.
use super::*;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(transparent)]
pub(crate) struct Paths(BTreeMap<String, PathBuf>);

impl Paths {
    pub(crate) fn validate(&self) -> Result<()> {
        for (key, path) in &self.0 {
            ensure!(
                matches!(key.as_str(), "agy" | "node" | "npmPackages"),
                "unknown Antigravity dependency {key}"
            );
            ensure!(
                path.is_absolute() && !path.to_string_lossy().chars().any(char::is_control),
                "{key} must be an absolute host path"
            );
        }
        Ok(())
    }

    pub(crate) fn save(&self) -> Result<()> {
        self.validate()?;
        crate::config::atomic::write_private_pretty_json_atomic(
            &state_path("setup-paths.json")?,
            self,
            "Antigravity dependency paths",
        )
    }

    fn load() -> Result<Self> {
        match std::fs::read(state_path("setup-paths.json")?) {
            Ok(bytes) => {
                let config: Self = serde_json::from_slice(&bytes)?;
                config.validate()?;
                Ok(config)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e.into()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Candidates {
    pub cli: Option<PathBuf>,
    pub node: Option<PathBuf>,
    pub packages: Option<PathBuf>,
    pub selected: bool,
    // Detection results are only hints. A replaced file must invalidate the
    // hint even when the user keeps the same configured path.
    stamps: [Option<Stamp>; 3],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Stamp {
    path: PathBuf,
    size: u64,
    modified: std::time::SystemTime,
}

impl Stamp {
    fn read(path: &Path) -> Option<Self> {
        let path = path.canonicalize().ok()?;
        let meta = path.metadata().ok()?;
        Some(Self {
            path,
            size: meta.len(),
            modified: meta.modified().ok()?,
        })
    }
}

/// Associate the external path with the digest selected after a successful
/// probe. Only used for display, never to authorize execution.
pub(super) fn remember_source(source: &Path, cli: &OfficialCli) -> Result<()> {
    if source != cli.executable {
        let hint = (cli.sha256.clone(), Stamp::read(source));
        crate::config::atomic::write_private_pretty_json_atomic(
            &state_path("source-observation.json")?,
            &hint,
            "Antigravity source observation",
        )?;
    }
    Ok(())
}

fn same_source(stamp: &Stamp, cli: &OfficialCli) -> bool {
    if stamp.path == cli.executable {
        return true;
    }
    std::fs::read(state_path("source-observation.json").unwrap_or_default())
        .ok()
        .and_then(|raw| serde_json::from_slice::<(String, Stamp)>(&raw).ok())
        .is_some_and(|(digest, observed)| digest == cli.sha256 && observed == *stamp)
}

fn path_candidate(executable: &str) -> Option<PathBuf> {
    std::env::split_paths(&std::env::var_os("PATH")?)
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join(format!("{executable}{}", std::env::consts::EXE_SUFFIX)))
        .find(|exe| exe.is_file())
}

fn vendor_path() -> Option<PathBuf> {
    #[cfg(windows)]
    let known = std::env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .or_else(dirs::data_local_dir)?
        .join("agy/bin/agy.exe");
    #[cfg(not(windows))]
    let known = dirs::home_dir()?.join(".local/bin/agy");
    known.is_file().then_some(known)
}

impl Candidates {
    pub(crate) fn current() -> Result<Self> {
        let paths = Paths::load()?;
        let deployment = Deployment::read().ok();
        let configured = |key: &str, var| {
            paths
                .0
                .get(key)
                .cloned()
                .or_else(|| crate::config::env::var_os(var).map(PathBuf::from))
        };
        let cli = configured("agy", CLI_ENV)
            .or_else(|| {
                deployment
                    .as_ref()
                    .map(|d| d.cli.executable.clone())
                    .filter(|p| p.is_file())
            })
            .or_else(vendor_path)
            .or_else(|| path_candidate("agy"));
        let node = configured("node", NODE_ENV)
            .or_else(|| {
                deployment
                    .as_ref()
                    .map(|d| d.node.clone())
                    .filter(|p| p.is_file())
            })
            .or_else(|| path_candidate("node"));
        let packages = configured("npmPackages", MODULES_ENV)
            .or_else(|| deployment.as_ref().map(|d| d.node_root.clone()))
            .or_else(|| {
                node.as_deref().and_then(Path::parent).and_then(|dir| {
                    [dir.to_owned(), dir.join("../lib")]
                        .into_iter()
                        .find(|p| p.join("node_modules/ws/package.json").is_file())
                })
            });
        let stamps = [
            cli.as_deref().and_then(Stamp::read),
            node.as_deref().and_then(Stamp::read),
            packages
                .as_ref()
                .and_then(|p| Stamp::read(&p.join("node_modules/ws/package.json"))),
        ];
        let selected = deployment.is_some_and(|d| {
            d.cli.executable.is_file()
                && (cli.as_ref() == Some(&d.cli.executable)
                    || stamps[0].as_ref().is_some_and(|s| same_source(s, &d.cli)))
                && stamps[1].as_ref().is_some_and(|s| s.path == d.node)
                && packages
                    .as_ref()
                    .and_then(|p| p.canonicalize().ok())
                    .as_ref()
                    == Some(&d.node_root)
        });
        Ok(Self {
            cli,
            node,
            packages,
            selected,
            stamps,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_absolute_dependency_paths_are_accepted() {
        for bad in [
            r#"{"node":"node"}"#,
            r#"{"agy":""}"#,
            r#"{"npmPackages":null}"#,
            r#"{"tool":"ignored"}"#,
            r#"{"agy":"../agy"}"#,
        ] {
            assert!(
                serde_json::from_str::<Paths>(bad).map_or(true, |paths| paths.validate().is_err()),
                "{bad}"
            );
        }
        let valid = Paths(BTreeMap::from([(
            "agy".to_owned(),
            std::env::current_exe().unwrap(),
        )]));
        valid.validate().unwrap();
        Paths::default().validate().unwrap();
    }
}
