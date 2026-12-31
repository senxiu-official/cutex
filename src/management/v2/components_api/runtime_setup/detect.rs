use super::{view, *};
use crate::runtime::antigravity as agy;
use crate::upgrade::service::Exec;
use agy::setup::Candidates;

const AGY_GUIDE: &str = "https://antigravity.google/docs/cli/tutorial/";
static AGY_PROBE: Mutex<Option<(Candidates, Vec<Value>)>> = Mutex::new(None);

fn rows(paths: &Candidates, exec: Option<&dyn Exec>) -> Vec<Value> {
    [
        ("agy", paths.cli.as_deref(), Some(AGY_GUIDE)),
        ("node", paths.node.as_deref(), None),
        ("npmPackages", paths.packages.as_deref(), None),
    ]
    .into_iter()
    .map(|(id, path, url)| {
        let (status, message) = if let Some(p) = path.filter(|p| {
            p.is_absolute()
                && if id == "npmPackages" {
                    p.is_dir()
                } else {
                    p.is_file()
                }
        }) {
            if let Some(exec) = exec {
                let result = match id {
                    "agy" => agy::OfficialCli::bind(p).map(|_| ()),
                    "node" => (|| -> anyhow::Result<()> {
                        let node = p
                            .to_str()
                            .ok_or_else(|| anyhow::anyhow!("invalid Node path"))?;
                        let version = exec.run(node, &["--version".into()])?;
                        anyhow::ensure!(
                            components::dsh_runtime::node_version_ready(version.trim()),
                            "Antigravity requires Node 24.9 or later in the Node 24 series"
                        );
                        Ok(())
                    })(),
                    _ => agy::Deployment::validate_node_root(p),
                };
                match result {
                    Ok(()) => ("ready", None),
                    Err(e) => ("incompatible", Some(format!("{e:#}"))),
                }
            } else {
                (if paths.selected { "ready" } else { "unchecked" }, None)
            }
        } else {
            (
                "missing",
                Some(
                    match id {
                        "agy" => "Google Antigravity CLI (agy) not found",
                        "node" => "Node 24.9 or later in the Node 24 series not found",
                        _ => "npm prefix containing ws 8.22.0 not found",
                    }
                    .to_owned(),
                ),
            )
        };
        let mut row = view::dependency(id, status, url);
        row["path"] = json!(path);
        row["message"] = json!(message);
        row
    })
    .collect()
}

/// Report selection and probe rows from the same candidate snapshot.
pub(super) fn antigravity_dependencies() -> (Vec<Value>, bool) {
    let paths = match Candidates::current() {
        Ok(paths) => paths,
        Err(error) => {
            let mut row = view::dependency("agy", "incompatible", Some(AGY_GUIDE));
            row["message"] = json!(format!("{error:#}"));
            return (vec![row], false);
        }
    };
    if let Ok(slot) = AGY_PROBE.lock() {
        if let Some((cached, rows)) = slot.as_ref() {
            if cached == &paths {
                return (rows.clone(), paths.selected);
            }
        }
    }
    (rows(&paths, None), paths.selected)
}

fn probe_antigravity(exec: &dyn Exec) -> anyhow::Result<Vec<Value>> {
    let paths = Candidates::current()?;
    let result = rows(&paths, Some(exec));
    if let Ok(mut slot) = AGY_PROBE.lock() {
        *slot = Some((paths, result.clone()));
    }
    Ok(result)
}

pub(in crate::management::v2::components_api) fn validate_detection(
    layout: Option<&Layout>,
    keys: &[PublicKey],
    name: &str,
) -> anyhow::Result<()> {
    if !layout.is_some_and(|layout| components::kit_layout::managed(layout, keys)) {
        return Err(unmanaged());
    }
    if !matches!(name, "dsh-runtime" | "kimi-runtime" | "antigravity-runtime") {
        return Err(upgrade_error(
            400,
            "invalid_request",
            "this component has no external dependency probe",
        ));
    }
    if !components::handler(name)?.metadata().supported_here() {
        return Err(upgrade_error(
            409,
            "runtime_platform_unsupported",
            "this runtime is not supported on the host platform",
        ));
    }
    Ok(())
}

pub(in crate::management::v2::components_api) fn detect(
    layout: &Layout,
    keys: &[PublicKey],
    name: &str,
    snapshot: Option<&Snapshot>,
    paths: Option<agy::setup::Paths>,
) -> anyhow::Result<Value> {
    let exec = components::external_runtime::RealExec;
    let dependencies = if name == "antigravity-runtime" {
        if let Some(paths) = paths {
            paths.save()?;
        }
        probe_antigravity(&exec)?
    } else {
        let catalog = snapshot
            .map(|snapshot| snapshot.catalog(layout, keys))
            .transpose()?;
        let contract = view::adapter_contract(layout, keys, catalog.as_ref(), name, None).map_err(
            |error| upgrade_error(409, "component_external_unavailable", format!("{error:#}")),
        )?;
        components::external_runtime::check(layout, name, &contract, &exec)?;
        view::adapter_dependencies(layout, keys, catalog.as_ref(), name, None)
    };
    let ready = dependencies
        .iter()
        .all(|dependency| dependency["status"] == "ready");
    Ok(
        json!({"result":{"outcome":if ready {"ready"} else {"needsUser"},"dependencies":dependencies}}),
    )
}
