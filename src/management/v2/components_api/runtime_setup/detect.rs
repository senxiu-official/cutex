use super::{view, *};
use crate::runtime::antigravity as agy;
use crate::upgrade::service::Exec;
use std::path::PathBuf;

const AGY_GUIDE: &str = "https://antigravity.google/docs/cli/tutorial/";

#[derive(PartialEq, Eq)]
struct AgyPaths {
    cli: Option<PathBuf>,
    node: Option<PathBuf>,
    packages: Option<PathBuf>,
    bound_cli: bool,
    selected: bool,
}

impl AgyPaths {
    fn current() -> Self {
        let deployment = agy::Deployment::read().ok();
        let configured = |variable| {
            std::env::var_os(variable)
                .map(PathBuf::from)
                .filter(|p| p.is_absolute())
        };
        let cli = configured(agy::CLI_ENV)
            .or_else(|| deployment.as_ref().map(|d| d.cli.executable.clone()));
        let bound_cli = cli.is_some();
        Self {
            cli: cli
                .or_else(|| dirs::data_local_dir().map(|dir| dir.join("agy/bin/agy.exe")))
                .filter(|p| p.is_file()),
            node: configured(agy::NODE_ENV)
                .or_else(|| deployment.as_ref().map(|d| d.node.clone()))
                .filter(|p| p.is_file()),
            packages: configured(agy::MODULES_ENV)
                .or_else(|| deployment.as_ref().map(|d| d.node_root.clone()))
                .filter(|p| p.is_dir()),
            bound_cli,
            selected: deployment.is_some(),
        }
    }

    fn rows(&self, states: [&str; 3]) -> Vec<Value> {
        [
            (&self.cli, "agy", Some(AGY_GUIDE)),
            (&self.node, "node", None),
            (&self.packages, "npmPackages", None),
        ]
        .into_iter()
        .zip(states)
        .map(|((path, id, url), status)| {
            view::dependency(id, if path.is_some() { status } else { "missing" }, url)
        })
        .collect()
    }
}

static AGY_PROBE: Mutex<Option<(AgyPaths, [&'static str; 3])>> = Mutex::new(None);

pub(super) fn antigravity_dependencies() -> Vec<Value> {
    let paths = AgyPaths::current();
    let states = AGY_PROBE
        .lock()
        .ok()
        .and_then(|probe| {
            let (checked, states) = probe.as_ref()?;
            (checked == &paths).then_some(*states)
        })
        .unwrap_or([if paths.selected { "ready" } else { "unchecked" }; 3]);
    paths.rows(states)
}

fn probe_antigravity(exec: &dyn Exec) -> Vec<Value> {
    let paths = AgyPaths::current();
    let status = |ok| if ok { "ready" } else { "incompatible" };
    let states = [
        if paths.bound_cli {
            status(
                paths
                    .cli
                    .as_ref()
                    .is_some_and(|path| agy::OfficialCli::bind(path).is_ok()),
            )
        } else {
            // Discovery of the vendor's conventional install path does not bind it.
            "unchecked"
        },
        status(
            paths
                .node
                .as_ref()
                .and_then(|path| path.to_str())
                .and_then(|path| exec.run(path, &["--version".into()]).ok())
                .is_some_and(|version| components::dsh_runtime::node_version_ready(version.trim())),
        ),
        status(
            paths
                .packages
                .as_ref()
                .is_some_and(|path| agy::Deployment::validate_node_root(path).is_ok()),
        ),
    ];
    let rows = paths.rows(states);
    if let Ok(mut slot) = AGY_PROBE.lock() {
        *slot = Some((paths, states));
    }
    rows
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
) -> anyhow::Result<Value> {
    let exec = components::external_runtime::RealExec;
    let dependencies = if name == "antigravity-runtime" {
        probe_antigravity(&exec)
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
