use super::*;
use crate::launch::{local_deployment::LocalDeployment, stock::StockBundle, version_registry};

pub(super) fn listing(
    layout: Option<&Layout>,
    keys: &[PublicKey],
    choice: Option<&Choice>,
) -> anyhow::Result<Value> {
    let (snapshot, index_operation) = layout
        .map(|layout| public_state(layout))
        .transpose()?
        .unwrap_or_default();
    let catalog = match (layout, &snapshot) {
        (Some(layout), Some(snapshot)) => snapshot.catalog(layout, keys).ok(),
        _ => None,
    };
    let index_status = if catalog.is_some() {
        "ready"
    } else if snapshot.is_some()
        || index_operation
            .as_ref()
            .is_some_and(|op| op["state"] == "failed")
    {
        "unavailable"
    } else {
        "notChecked"
    };
    let operation = operation();
    let components = RUNTIMES
        .iter()
        .map(|&(_, name, kinds)| {
            component(
                layout,
                keys,
                catalog.as_ref(),
                index_status,
                operation.as_ref(),
                name,
                kinds,
            )
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let selected_requirement = choice.map(|choice| requirement(choice, &components));
    let account_choices = [
        NewProfileKind::Chatgpt,
        NewProfileKind::Claude,
        NewProfileKind::Antigravity,
        NewProfileKind::Kimi,
    ]
    .into_iter()
    .map(|kind| Choice {
        kind,
        provider: None,
        runtime: recommended_runtime(kind).into(),
        preset_id: None,
    });
    let key_choices = crate::profiles::providers::API_KEY_PRESETS
        .iter()
        .map(|preset| Choice {
            kind: NewProfileKind::ApiKey,
            provider: Some(preset.provider_id.into()),
            runtime: "codex".into(),
            preset_id: Some(preset.id),
        });
    let requirements: Vec<_> = account_choices
        .chain(key_choices)
        .map(|choice| requirement(&choice, &components))
        .collect();
    Ok(
        json!({"contractVersion":1,"platform":crate::upgrade::manifest::platform_key(),"managed":layout.is_some(),
        "index":{"status":index_status,"channel":snapshot.as_ref().map(|s|&s.channel),"sequence":snapshot.as_ref().map(|s|s.sequence)},
        "indexOperation":index_operation,"operation":operation,"components":components,"requirement":selected_requirement,"requirements":requirements}),
    )
}

fn native_selection() -> Option<Option<String>> {
    let deployment = LocalDeployment::selected().ok().flatten()?;
    let bundle: StockBundle =
        serde_json::from_slice(&std::fs::read(deployment.bundle_manifest).ok()?).ok()?;
    if !bundle.soon_ingress()
        || !bundle.executable.path.is_file()
        || !deployment.native_home.is_dir()
    {
        return None;
    }
    Some(version_registry::load_relaxed().and_then(|registry| {
        registry
            .runtime_version(bundle.executable.sha256.as_str())
            .map(str::to_owned)
    }))
}

fn component(
    layout: Option<&Layout>,
    keys: &[PublicKey],
    catalog: Option<&Catalog>,
    index_status: &str,
    operation: Option<&Value>,
    name: &str,
    kinds: &[&str],
) -> anyhow::Result<Value> {
    let (supported, installed, selected, mut state) = if name == "native" {
        let selection = native_selection();
        (
            cfg!(any(windows, target_os = "linux", target_os = "macos")),
            selection.is_some(),
            json!(selection.clone().flatten()),
            if selection.is_some() {
                "ready"
            } else {
                "missing"
            }
            .to_owned(),
        )
    } else {
        let handler = components::handler(name)?;
        let status = components::status_of(layout, keys, handler.as_ref(), operation);
        let mut selected = status["selected"].clone();
        let mut installed = selected.is_string();
        let mut state = status["state"].as_str().unwrap_or("missing").to_owned();
        if !installed
            && name == "claude-runtime"
            && crate::runtime::claude::deployment_path().is_ok_and(|path| path.is_file())
        {
            installed = true;
            state = "external".into();
        }
        if !installed && name == "antigravity-runtime" {
            if let Ok(deployment) = crate::runtime::antigravity::Deployment::read() {
                installed = deployment.adapter.is_file();
                if installed {
                    selected = json!(deployment.adapter_version);
                    state = "external".into();
                }
            }
        }
        (
            handler.metadata().supported_here(),
            installed,
            selected,
            state,
        )
    };
    if installed && state == "external" {
        state = "ready".into();
    }
    let platform = crate::upgrade::manifest::platform_key();
    let index_component = catalog.and_then(|catalog| catalog.component(name));
    let versions: Vec<Value> = index_component
        .into_iter()
        .flat_map(|component| &component.releases)
        .filter_map(|release| {
            let asset = release.platforms.get(&platform)?;
            let installable = name != "native"
                && supported
                && catalog.is_some_and(|catalog| catalog.resolve(name, &release.version).is_ok());
            let installed = layout.is_some_and(|layout| {
                components::read_receipt(&components::version_dir(layout, name, &release.version))
                    .is_some_and(|receipt| receipt.archive_sha256.as_deref() == Some(&asset.sha256))
            });
            Some(
                json!({"version":release.version,"sizeBytes":asset.size,"installed":installed,
                "signatureStatus":"indexVerified","installable":installable}),
            )
        })
        .collect();
    let installable = versions
        .iter()
        .any(|version| version["installable"] == true);
    let recommended = index_component
        .and_then(|component| component.recommended.as_deref())
        .filter(|recommended| {
            versions
                .iter()
                .any(|version| version["version"] == *recommended && version["installable"] == true)
        });
    let reason = if !supported {
        Some("runtime_platform_unsupported")
    } else if installable {
        None
    } else if layout.is_none() {
        Some("unmanaged_install")
    } else if name == "native" {
        Some("component_requires_cutex_update")
    } else if index_status == "notChecked" {
        Some("component_index_not_checked")
    } else if index_status == "unavailable" {
        Some("component_index_unavailable")
    } else if name == "claude-runtime" && matches!(platform.as_str(), "windows-x64" | "linux-x64") {
        Some("component_requires_cutex_update")
    } else if name == "claude-runtime" {
        Some("component_platform_not_offered")
    } else {
        Some("component_not_offered")
    };
    let dependencies = match name {
        "antigravity-runtime" if supported => super::detect::antigravity_dependencies(),
        "kimi-runtime" | "dsh-runtime" if supported => layout
            .map(|layout| adapter_dependencies(layout, keys, catalog, name, recommended))
            .unwrap_or_default(),
        _ => Vec::new(),
    };
    Ok(
        json!({"name":name,"supported":supported,"installed":installed,"selectedVersion":selected,"recommendedVersion":recommended,
        "state":state,"installable":installable,"reasonCode":reason,"profileKinds":kinds,"dependencies":dependencies,"versions":versions}),
    )
}

pub(super) fn dependency(id: &str, status: &str, url: Option<&str>) -> Value {
    let reason = match status {
        "missing" => Some("external_dependency_missing"),
        "incompatible" => Some("external_dependency_incompatible"),
        "unchecked" => Some("external_dependency_unchecked"),
        _ => None,
    };
    json!({"id":id,"status":status,"reasonCode":reason,"instructionsUrl":url})
}

pub(super) fn adapter_contract(
    layout: &Layout,
    keys: &[PublicKey],
    catalog: Option<&Catalog>,
    name: &str,
    recommended: Option<&str>,
) -> anyhow::Result<components::external_runtime::ExternalRuntime> {
    let offered_contract = catalog
        .and_then(|catalog| {
            let component = catalog.component(name)?;
            recommended
                .or(component.recommended.as_deref())
                .into_iter()
                .chain(
                    component
                        .releases
                        .iter()
                        .map(|release| release.version.as_str()),
                )
                .find_map(|version| catalog.resolve(name, version).ok())
        })
        .and_then(|resolved| resolved.release?.external_runtime)
        .map(serde_json::from_value)
        .transpose()?;
    offered_contract.map_or_else(|| components::external_contract(layout, keys, name), Ok)
}

pub(super) fn adapter_dependencies(
    layout: &Layout,
    keys: &[PublicKey],
    catalog: Option<&Catalog>,
    name: &str,
    recommended: Option<&str>,
) -> Vec<Value> {
    let contract = adapter_contract(layout, keys, catalog, name, recommended).ok();
    let view = contract
        .as_ref()
        .and_then(|contract| components::external_runtime::view(layout, name, contract).ok())
        .unwrap_or(Value::Null);
    let probe = |id: &str, field: &str, has_issue: fn(&str) -> bool| {
        let issue = view["issues"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|entry| entry["code"].as_str())
            .find(|code| has_issue(code));
        let status = match issue {
            Some(code) if code.ends_with("_missing") => "missing",
            Some(_) => "incompatible",
            None if !view.is_null() && view[field].is_null() => "missing",
            None if view["checkedAt"].is_null() => "unchecked",
            None => "ready",
        };
        dependency(id, status, None)
    };
    let mut dependencies = vec![
        probe("node", "node", |code| {
            code.starts_with("node_") || code.ends_with("_node")
        }),
        probe("npmPackages", "root", |code| {
            code.starts_with("external_root_")
                || code.starts_with("upstream_")
                || code == "kimi_pty_unavailable"
        }),
    ];
    if contract.as_ref().is_some_and(|contract| contract.checks.rg) {
        dependencies.push(probe("rg", "rg", |code| code.starts_with("rg_")));
    }
    dependencies
}

fn requirement(choice: &Choice, components: &[Value]) -> Value {
    let compatible = choice.compatible();
    let name = RUNTIMES
        .iter()
        .find(|row| row.0 == choice.runtime)
        .unwrap()
        .1;
    let component = components.iter().find(|row| row["name"] == name).unwrap();
    let supported = compatible && component["supported"] == true;
    let mut issues = Vec::new();
    if !compatible {
        issues.push(json!({"code":"runtime_profile_unsupported"}));
    } else if !supported {
        issues.push(json!({"code":"runtime_platform_unsupported"}));
    } else {
        if component["installed"] != true {
            issues.push(json!({"code":"component_missing"}));
            if let Some(reason) = component["reasonCode"].as_str() {
                issues.push(json!({"code":reason}));
            }
        } else if component["state"] != "ready" {
            issues.push(json!({"code":"component_not_ready"}));
        }
        for dep in component["dependencies"].as_array().into_iter().flatten() {
            if let Some(reason) = dep["reasonCode"].as_str() {
                issues.push(json!({"code":reason,"dependency":dep["id"]}));
            }
        }
    }
    let status = if !supported {
        "unsupported"
    } else if issues.is_empty() {
        "ready"
    } else {
        "setupRequired"
    };
    json!({"profileKind":choice.kind.as_str(),"provider":choice.provider,"runtime":choice.runtime,
        "presetId":choice.preset_id,"recommendedRuntime":recommended_runtime(choice.kind),"canCreateProfile":compatible,
        "component":compatible.then_some(name),"status":status,"issues":issues})
}
