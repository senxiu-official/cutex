//! The component-dependent part of an ACP session's frozen launch binding.
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context};
use serde::{Deserialize, Serialize};

use super::dsh::{AcpFlavor, DshSession};
use crate::session::model::CutexSessionRecord;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Pin {
    node: PathBuf,
    adapter: PathBuf,
    cli: PathBuf,
    install_root: PathBuf,
    version: String,
    rg: Option<PathBuf>,
}

#[derive(Debug)]
pub(crate) struct PinConflict;

impl std::fmt::Display for PinConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("offline session changed before repin")
    }
}
impl std::error::Error for PinConflict {}

impl Pin {
    pub(crate) fn current(session: &DshSession) -> Self {
        Self {
            node: session.node.clone(),
            adapter: session.adapter.clone(),
            cli: session.dsh_cli.clone(),
            install_root: session.install_root.clone(),
            version: session.deployment_version.clone(),
            rg: session.kimi.as_ref().and_then(|options| options.rg.clone()),
        }
    }

    pub(crate) fn selected(flavor: AcpFlavor) -> anyhow::Result<Self> {
        let pin = match flavor {
            AcpFlavor::Antigravity => {
                let selected = super::antigravity::Deployment::read()?;
                selected.validate_install()?;
                Self {
                    node: selected.node,
                    adapter: selected.adapter,
                    cli: selected.cli.executable,
                    install_root: selected.node_root,
                    version: selected.adapter_version,
                    rg: None,
                }
            }
            AcpFlavor::Kimi => {
                let selected = super::kimi::KimiDeployment::read()?;
                Self {
                    node: selected.node,
                    adapter: selected.adapter,
                    cli: selected.kimi_cli,
                    install_root: selected.install_root,
                    version: selected.version,
                    rg: selected.rg,
                }
            }
            AcpFlavor::Dsh => {
                let selected = super::dsh::DshDeployment::read()?;
                Self {
                    node: selected.node,
                    adapter: selected.adapter,
                    cli: selected.dsh_cli,
                    install_root: selected.install_root,
                    version: selected.version,
                    rg: None,
                }
            }
        };
        ensure!(
            !pin.missing() && pin.install_root.is_dir(),
            "selected ACP runtime files are missing"
        );
        Ok(pin)
    }

    pub(crate) fn verify(&self, flavor: AcpFlavor) -> anyhow::Result<()> {
        let node = self.node.clone();
        let adapter = self.adapter.clone();
        let install_root = self.install_root.clone();
        let version = self.version.clone();
        match flavor {
            AcpFlavor::Antigravity => super::antigravity::Deployment {
                node,
                adapter,
                node_root: install_root,
                cli: super::antigravity::OfficialCli::pinned(self.cli.clone())?,
                adapter_version: version,
            }
            .verify(),
            AcpFlavor::Kimi => super::kimi::KimiDeployment {
                node,
                adapter,
                install_root,
                version,
                kimi_cli: self.cli.clone(),
                rg: self.rg.clone(),
            }
            .validate(),
            AcpFlavor::Dsh => super::dsh::DshDeployment {
                node,
                adapter,
                install_root,
                version,
                dsh_cli: self.cli.clone(),
            }
            .validate(),
        }
    }

    pub(crate) fn release(&self, flavor: AcpFlavor) -> String {
        if flavor == AcpFlavor::Antigravity {
            return self.version.clone();
        }
        component_release(&self.adapter, flavor.runtime_name())
            .unwrap_or_else(|| self.version.clone())
    }

    pub(crate) fn adapter(&self) -> &Path {
        &self.adapter
    }

    pub(crate) fn missing(&self) -> bool {
        !self.adapter.is_file() || !self.cli.is_file() || !self.node.is_file()
    }

    pub(crate) fn check(&self, session: &DshSession) -> anyhow::Result<()> {
        let prefix = match session.flavor {
            AcpFlavor::Antigravity => "antigravity-r",
            AcpFlavor::Kimi => "kimi-r",
            AcpFlavor::Dsh => "dsh-r",
        };
        let release = self.release(session.flavor);
        ensure!(
            !release.starts_with(prefix) || crate::components::adapter_round(&release, prefix).is_some(),
            "unsupported ACP adapter release label {release}",
        );
        if session.flavor != AcpFlavor::Antigravity {
            // The upstream CLI owns the native session log. A change to its
            // version needs a verified migration, even if both adapters work.
            ensure!(
                self.version == session.deployment_version,
                "native CLI version would change"
            );
        }
        ensure!(
            session.flavor != AcpFlavor::Kimi || session.kimi.is_some(),
            "missing Kimi launch options"
        );
        Ok(())
    }

    pub(crate) fn commit(&self, expected: &CutexSessionRecord) -> anyhow::Result<()> {
        let path = crate::session::store::cutex_sessions_path()?;
        crate::session::store::with_locked_session_rows(&path, |rows| {
            let row = rows
                .session_mut(&expected.cutex_session_id)
                .context("session disappeared")?;
            if row != expected || row.app_server_runtime.is_some() {
                return Err(PinConflict.into());
            }
            let session = row.dsh_session.as_mut().context("ACP binding missing")?;
            self.check(session)?;
            session.node = self.node.clone();
            session.adapter = self.adapter.clone();
            session.dsh_cli = self.cli.clone();
            session.install_root = self.install_root.clone();
            session.deployment_version = self.version.clone();
            if let Some(options) = session.kimi.as_mut() {
                options.rg = self.rg.clone();
            }
            row.updated_at = chrono::Utc::now().to_rfc3339();
            rows.commit().map(drop)
        })
    }
}

fn component_release(adapter: &Path, flavor: &str) -> Option<String> {
    let root = adapter.parent()?.parent()?;
    let info: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("component.json")).ok()?).ok()?;
    if info["name"] != format!("{flavor}-runtime") {
        return None;
    }
    let release = info["version"].as_str()?;
    let folder = root.file_name()?.to_str()?;
    if folder
        .strip_prefix(release)
        .and_then(|suffix| suffix.strip_prefix("-source-"))
        .is_some_and(|suffix| {
            suffix.len() == 12 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
        })
    {
        return Some(folder.to_owned());
    }
    Some(release.to_owned())
}
