//! Source-only Antigravity adapter. The Google CLI is always installed by its owner.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context as _};
use serde_json::{json, Value};

use super::{states, Context, Entry, Handler, Metadata};
use crate::runtime::antigravity::{self as agy, Deployment, OfficialCli};
use crate::upgrade::layout::Layout;

const OWNED: &[&str] = &[
    "component.json",
    "LICENSE",
    "NOTICE",
    "src/server.mjs",
    "src/probe.mjs",
];
const SHARED: &[&str] = &[
    "server.mjs",
    "runtime.mjs",
    "rpc.mjs",
    "history-reader.mjs",
    "redaction.mjs",
    "store.mjs",
    "projection.mjs",
    "toolItems.mjs",
    "delivery.mjs",
    "wire.mjs",
];

pub struct AntigravityRuntime {
    metadata: Metadata,
}

impl Default for AntigravityRuntime {
    fn default() -> Self {
        Self {
            metadata: Metadata::parse(include_str!(
                "../../components/antigravity-runtime/component.json"
            )),
        }
    }
}

pub fn verify_payload(adapter: &Path) -> anyhow::Result<()> {
    let dir = adapter
        .parent()
        .and_then(Path::parent)
        .context("invalid Antigravity adapter path")?;
    ensure!(
        adapter == dir.join("src/server.mjs"),
        "invalid Antigravity adapter entry"
    );
    let receipt = super::read_receipt(dir).context("Antigravity component receipt missing")?;
    ensure!(
        receipt.name == agy::COMPONENT
            && agy::valid_adapter_version(&receipt.version)
            && dir.file_name().and_then(|name| name.to_str()) == Some(receipt.version.as_str()),
        "Antigravity receipt identity mismatch"
    );
    for file in OWNED {
        super::verify_file(dir, file)?;
    }
    for file in SHARED {
        super::verify_file(dir, &format!("src/shared/{file}"))?;
    }
    Ok(())
}

fn deployment(ctx: &Context<'_>) -> anyhow::Result<Deployment> {
    let executable = std::env::var_os(agy::CLI_ENV)
        .map(PathBuf::from)
        .context("Set CUTEX_ANTIGRAVITY_CLI to the official agy executable on this host")?;
    let node = std::env::var_os(agy::NODE_ENV)
        .map(PathBuf::from)
        .context("Set CUTEX_ANTIGRAVITY_NODE to Node 24.9 or later in the Node 24 series")?;
    let node_root = std::env::var_os(agy::MODULES_ENV)
        .map(PathBuf::from)
        .context("Set CUTEX_ANTIGRAVITY_NODE_ROOT to the external npm prefix with ws 8.22.0")?;
    ensure!(
        node.is_absolute() && node.is_file(),
        "Antigravity Node path must be absolute"
    );
    let version = ctx.exec.run(
        node.to_str().context("Node path must be Unicode")?,
        &["--version".into()],
    )?;
    ensure!(
        super::dsh_runtime::node_version_ready(version.trim()),
        "Antigravity requires Node 24.9 or later in the Node 24 series"
    );
    let adapter = ctx.dir.join("src/server.mjs");
    verify_payload(&adapter)?;
    let bound = Deployment {
        node: node.canonicalize()?,
        node_root: node_root.canonicalize()?,
        adapter,
        cli: OfficialCli::bind(&executable)?,
        adapter_version: ctx.version.clone(),
    };
    bound.validate_install()?;
    Ok(bound)
}

impl Handler for AntigravityRuntime {
    fn metadata(&self) -> &Metadata {
        &self.metadata
    }
    fn required_files(&self) -> &'static [&'static str] {
        OWNED
    }

    fn from_source(&self, source: &Path, dest: &Path) -> anyhow::Result<()> {
        ensure!(
            source.is_absolute() && dest.is_absolute() && !dest.starts_with(source),
            "Antigravity source and install directory must be separate absolute paths"
        );
        let component = source.join("components/antigravity-runtime");
        let shared = source.join("components/kimi-runtime/src");
        std::fs::create_dir_all(dest.join("src/shared"))?;
        ensure!(
            component.is_dir() && shared.is_dir(),
            "an explicit cutex source checkout is required"
        );
        super::dsh_runtime::same_component_version(&component, &self.metadata)?;
        for file in OWNED {
            super::dsh_runtime::copy_file(&component.join(file), &dest.join(file))?;
        }
        for file in SHARED {
            super::dsh_runtime::copy_file(&shared.join(file), &dest.join("src/shared").join(file))?;
        }
        Ok(())
    }

    fn external(&self, _: &Layout) -> bool {
        false
    }
    fn configured_by_hand(&self) -> bool {
        agy::Deployment::read().is_ok()
    }

    fn prepare(&self, ctx: &Context<'_>) -> anyhow::Result<Value> {
        if ctx.dry_run {
            return Ok(json!({"dryRun":true}));
        }
        Ok(match deployment(ctx) {
            Ok(_) => json!({"prepared":true}),
            Err(error) => json!({"prepared":false, "needsUser":[error.to_string()]}),
        })
    }

    fn select(&self, ctx: &Context<'_>) -> anyhow::Result<Value> {
        if ctx.dry_run {
            return Ok(json!({"selected":false,"dryRun":true}));
        }
        let _reference = crate::runtime::reference_guard::acquire_shared()?;
        let selected = deployment(ctx)?;
        selected.install()?;
        Ok(json!({"selected":true,"antigravity":{"version":selected.cli.version}}))
    }

    fn deselect(&self, ctx: &Context<'_>, _: bool) -> anyhow::Result<Vec<String>> {
        if !ctx.dry_run
            && Deployment::read()
                .is_ok_and(|deployment| deployment.adapter == ctx.dir.join("src/server.mjs"))
        {
            std::fs::remove_file(agy::deployment_path()?)?;
        }
        Ok(vec![
            "Unselect Antigravity for new agents; existing pins stay.".into(),
        ])
    }

    fn probe(&self, layout: &Layout, entry: &Entry) -> Value {
        let adapter =
            super::version_dir(layout, agy::COMPONENT, &entry.selected).join("src/server.mjs");
        let selected = Deployment::read().ok().filter(|deployment| {
            deployment.adapter == adapter && deployment.cli.executable.is_file()
        });
        if let Some(deployment) = selected {
            json!({"state":states::READY, "antigravity":{"version":deployment.cli.version}})
        } else {
            json!({"state":states::NEEDS_USER, "needsUser":[
                "Configure the absolute official Antigravity CLI path and the Node 24 / ws prerequisites, then install again."
            ]})
        }
    }

    fn pins(&self, layout: &Layout) -> BTreeMap<String, usize> {
        self.pins_checked(layout).unwrap_or_default()
    }

    fn pins_checked(&self, _: &Layout) -> anyhow::Result<BTreeMap<String, usize>> {
        let path = crate::session::store::cutex_sessions_path()?;
        // The reference projection includes retired sessions with durable pins.
        let references = crate::session::store::runtime_references_at(&path)
            .context("cannot read durable Antigravity pins; refusing to prune")?;
        let mut result = BTreeMap::new();
        for session in references.into_values().filter_map(|row| row.dsh_session) {
            if session.flavor == crate::runtime::dsh::AcpFlavor::Antigravity {
                *result
                    .entry(session.deployment_version.clone())
                    .or_default() += 1;
            }
        }
        Ok(result)
    }

    fn restart_gate(&self, _: &Layout) -> Result<(), String> {
        Ok(())
    }
}
