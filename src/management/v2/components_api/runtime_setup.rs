//! Owner-only runtime selection and installation for a Profile that has not been created.
use super::*;
use crate::components::index::public_runtime::{self, Catalog, Snapshot};
use crate::profiles::lifecycle::NewProfileKind;
use crate::upgrade::minisign::PublicKey;
use crate::upgrade::stage::upgrade_error;

const ROOT: &str = "/v2/components/runtime-setup";
const REFRESH: &str = "/v2/components/runtime-setup/refresh";
const INSTALL: &str = "/v2/components/runtime-setup/install";
const DETECT: &str = "/v2/components/runtime-setup/detect";

#[derive(Default)]
struct PublicState {
    base: Option<std::path::PathBuf>,
    snapshot: Option<Snapshot>,
    operation: Option<Value>,
}

static PUBLIC: Mutex<PublicState> = Mutex::new(PublicState {
    base: None,
    snapshot: None,
    operation: None,
});

const RUNTIMES: [(&str, &str, &[&str]); 5] = [
    ("codex", "native", &["chatgpt", "apiKey"]),
    ("claude", "claude-runtime", &["claude"]),
    ("dsh", "dsh-runtime", &["dsh", "apiKey"]),
    ("kimi", "kimi-runtime", &["kimi", "apiKey"]),
    ("antigravity", "antigravity-runtime", &["antigravity"]),
];

pub(super) fn is_path(path: &str) -> bool {
    matches!(path, ROOT | REFRESH | INSTALL | DETECT)
}

#[derive(Debug)]
struct Choice {
    kind: NewProfileKind,
    provider: Option<String>,
    runtime: String,
    preset_id: Option<&'static str>,
}

fn choice(query: &str) -> anyhow::Result<Option<Choice>> {
    use anyhow::{Context, bail, ensure};
    if query.is_empty() {
        return Ok(None);
    }
    let mut args = std::collections::BTreeMap::new();
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        ensure!(
            matches!(key.as_ref(), "profileKind" | "provider" | "runtime"),
            "unknown runtime setup query field"
        );
        ensure!(
            args.insert(key.into_owned(), value.into_owned()).is_none(),
            "duplicate runtime setup query field"
        );
    }
    let kind = args
        .remove("profileKind")
        .as_deref()
        .and_then(NewProfileKind::parse)
        .context("valid profileKind required")?;
    let provider = args.remove("provider");
    if provider
        .as_deref()
        .is_some_and(|value| !crate::upgrade::layout::valid_label(value))
    {
        bail!("invalid provider");
    }
    let runtime = args
        .remove("runtime")
        .unwrap_or_else(|| recommended_runtime(kind).into());
    ensure!(
        RUNTIMES.iter().any(|row| row.0 == runtime),
        "invalid runtime"
    );
    let preset_id = (kind == NewProfileKind::ApiKey)
        .then(|| {
            use crate::profiles::providers::{API_KEY_PRESETS, find_preset};
            let provider = provider.as_deref().unwrap_or("custom");
            find_preset(provider)
                .or_else(|| {
                    API_KEY_PRESETS
                        .iter()
                        .find(|preset| preset.provider_id == provider)
                })
                .map(|preset| preset.id)
        })
        .flatten();
    Ok(Some(Choice {
        kind,
        provider,
        runtime,
        preset_id,
    }))
}

fn recommended_runtime(kind: NewProfileKind) -> &'static str {
    match kind {
        NewProfileKind::Chatgpt | NewProfileKind::ApiKey => "codex",
        _ => kind.as_str(),
    }
}

impl Choice {
    fn compatible(&self) -> bool {
        use NewProfileKind::*;
        let provider = self.provider.as_deref().unwrap_or_default();
        match (self.kind, self.runtime.as_str()) {
            (Chatgpt, "codex")
            | (Claude, "claude")
            | (Dsh, "dsh")
            | (Kimi, "kimi")
            | (Antigravity, "antigravity") => true,
            (ApiKey, "codex") => self.preset_id.is_some(),
            (ApiKey, "dsh") => crate::profiles::deepseek::is_deepseek_provider(provider),
            (ApiKey, "kimi") => crate::profiles::kimi::is_kimi_provider(provider),
            _ => false,
        }
    }
}

fn public_state(layout: &Layout) -> anyhow::Result<(Option<Snapshot>, Option<Value>)> {
    let state = PUBLIC
        .lock()
        .map_err(|_| anyhow::anyhow!("public component index lock poisoned"))?;
    Ok(if state.base.as_ref() == Some(&layout.base) {
        (state.snapshot.clone(), state.operation.clone())
    } else {
        (None, None)
    })
}

fn start_refresh(layout: Layout, keys: Vec<PublicKey>) -> anyhow::Result<Value> {
    let accepted = json!({"id":format!("rsi-{}",uuid::Uuid::new_v4().simple()),"name":null,"action":"indexCheck",
        "state":"running","step":"fetch","error":null,"startedAt":now()});
    {
        let mut state = PUBLIC
            .lock()
            .map_err(|_| anyhow::anyhow!("public component index lock poisoned"))?;
        if let Some(active) = state
            .operation
            .as_ref()
            .filter(|op| op["state"] == "running")
        {
            if state.base.as_ref() == Some(&layout.base) {
                return Ok(active.clone());
            }
            return Err(upgrade_error(
                409,
                "component_index_busy",
                "public component index refresh is running",
            ));
        }
        *state = PublicState {
            base: Some(layout.base.clone()),
            snapshot: None,
            operation: Some(accepted.clone()),
        };
    }
    publish_index_operation(&accepted);
    let work = accepted.clone();
    let thread = std::thread::Builder::new()
        .name("cutex-public-runtime-index".into())
        .spawn(move || {
            finish_refresh(work, public_runtime::refresh(&layout, &keys));
        });
    if let Err(error) = thread {
        finish_refresh(accepted, Err(anyhow::anyhow!("{error}")));
        return Err(error.into());
    }
    Ok(accepted)
}

fn finish_refresh(mut op: Value, result: anyhow::Result<Snapshot>) {
    op["finishedAt"] = json!(now());
    let snapshot = match result {
        Ok(snapshot) => {
            op["state"] = json!("done");
            op["result"] = json!({"channel":snapshot.channel,"sequence":snapshot.sequence});
            Some(snapshot)
        }
        Err(error) => {
            op["state"] = json!("failed");
            op["errorCode"] = json!(
                error
                    .downcast_ref::<UpgradeError>()
                    .map_or("component_index_unavailable", |error| error.code)
            );
            op["error"] = json!(format!("{error:#}"));
            None
        }
    };
    if let Ok(mut state) = PUBLIC.lock() {
        state.snapshot = snapshot;
        state.operation = Some(op.clone());
    }
    publish_index_operation(&op);
}

fn publish_index_operation(operation: &Value) {
    crate::management::v2::documents::publish_host_event(
        components::index::UPDATED_EVENT,
        json!({
            "name":null,"source":"publicRuntimeSetup","operation":operation,
            "channel":operation["result"]["channel"],"sequence":operation["result"]["sequence"],
            "stale":operation["state"] == "failed","staleReason":operation["error"],
        }),
    );
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicInstall {
    name: String,
    version: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DetectRequest {
    name: String,
}

fn install_request(bytes: &[u8]) -> anyhow::Result<PublicInstall> {
    let request: PublicInstall = serde_json::from_slice(bytes)?;
    anyhow::ensure!(
        RUNTIMES.iter().any(|row| row.1 == request.name)
            && crate::upgrade::layout::valid_label(&request.version),
        "invalid component name or version"
    );
    Ok(request)
}

pub(super) fn handle(
    stream: &mut TcpStream,
    request: &SimpleHttpRequest,
    path: &str,
) -> anyhow::Result<()> {
    let expected = if path == ROOT { "GET" } else { "POST" };
    if request.method != expected {
        return error(
            stream,
            405,
            "method_not_allowed",
            "method not allowed on this runtime setup route",
            json!({}),
        );
    }
    let query = request.path.split_once('?').map_or("", |(_, query)| query);
    let keys = crate::upgrade::keys::trusted_keys();
    let layout = components::kit_layout::detect()
        .filter(|layout| components::kit_layout::managed(layout, &keys));
    if path == ROOT {
        let choice = match choice(query) {
            Ok(choice) => choice,
            Err(e) => return error(stream, 400, "invalid_request", &e.to_string(), json!({})),
        };
        return match listing(layout.as_ref(), &keys, choice.as_ref()) {
            Ok(body) => write_json_response(stream, 200, "OK", &body),
            Err(e) => failure(stream, &e),
        };
    }
    if !query.is_empty() {
        return error(
            stream,
            400,
            "invalid_request",
            "runtime setup actions do not accept query parameters",
            json!({}),
        );
    }
    let result = if path == REFRESH {
        match empty_body(&request.body) {
            Err(message) => return error(stream, 400, "invalid_request", &message, json!({})),
            Ok(()) => layout
                .ok_or_else(unmanaged)
                .and_then(|layout| start_refresh(layout, keys)),
        }
    } else if path == DETECT {
        let task: DetectRequest = match serde_json::from_slice(&request.body) {
            Ok(task) => task,
            Err(e) => return error(stream, 400, "invalid_request", &e.to_string(), json!({})),
        };
        layout.ok_or_else(unmanaged).and_then(|layout| {
            let snapshot = public_state(&layout)?.0;
            start_request_with_index(
                Some(layout),
                &task.name,
                Action::Detect,
                None,
                None,
                snapshot,
            )
        })
    } else {
        let install = match install_request(&request.body) {
            Ok(install) => install,
            Err(e) => return error(stream, 400, "invalid_request", &e.to_string(), json!({})),
        };
        layout.ok_or_else(unmanaged).and_then(|layout| {
            let snapshot = public_state(&layout)?.0.ok_or_else(|| {
                upgrade_error(
                    409,
                    "component_index_not_checked",
                    "refresh the public component index first",
                )
            })?;
            if install.name == "native" {
                return Err(upgrade_error(
                    409,
                    "component_requires_cutex_update",
                    "Native is installed by the backend release or managed kit",
                ));
            }
            start_request_with_index(
                Some(layout),
                &install.name,
                Action::Install,
                Some(install.version),
                None,
                Some(snapshot),
            )
        })
    };
    match result {
        Ok(op) => write_json_response(stream, 202, "Accepted", &json!({"operation":op})),
        Err(e) => failure(stream, &e),
    }
}

fn unmanaged() -> anyhow::Error {
    upgrade_error(
        409,
        "unmanaged_install",
        "runtime installation needs a managed Cutex install",
    )
}

mod view;
use view::listing;
mod detect;
pub(super) use detect::{detect, validate_detection};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_classifies_profile_and_provider_without_a_credential() {
        let deepseek = choice("profileKind=apiKey&provider=deepseek&runtime=dsh")
            .unwrap()
            .unwrap();
        assert!(deepseek.compatible());
        assert!(
            !choice("profileKind=chatgpt&runtime=dsh")
                .unwrap()
                .unwrap()
                .compatible()
        );
        assert!(choice("profileKind=apiKey&provider=deepseek&provider=moonshot").is_err());
        assert!(choice("profileKind=apiKey&runtime=unknown").is_err());
        let setup = listing(None, &[], Some(&deepseek)).unwrap();
        assert_eq!(setup["requirement"]["component"], "dsh-runtime");
        assert_ne!(setup["requirement"]["status"], "ready");
        let schema: Value =
            serde_json::from_str(include_str!("../schema/export/runtime-setup-v1.json")).unwrap();
        assert!(
            jsonschema::validator_for(&schema).unwrap().is_valid(&setup),
            "{setup}"
        );
    }

    #[test]
    fn setup_install_api_accepts_only_name_and_version() {
        assert!(install_request(br#"{"name":"kimi-runtime","version":"kimi-r5"}"#).is_ok());
        for payload in [
            br#"{"name":"kimi-runtime","version":"kimi-r5","url":"https://example.org"}"#
                .as_slice(),
            br#"{"name":"kimi-runtime","version":"/tmp/release"}"#,
            br#"{"name":"job-service","version":"v1"}"#,
            br#"{"name":"kimi-runtime"}"#,
        ] {
            assert!(install_request(payload).is_err());
        }
    }

    #[test]
    fn runtime_setup_batch_covers_subscriptions_and_presets_without_dsh() {
        use crate::profiles::{
            lifecycle::{NewProfile, create_profile},
            providers::API_KEY_PRESETS,
        };
        let _home = crate::profiles::lifecycle::tests::TestHome::new();
        let setup = listing(None, &[], None).unwrap();
        let rows = setup["requirements"].as_array().unwrap();
        assert_eq!(rows.len(), 4 + API_KEY_PRESETS.len());
        assert!(rows.iter().all(|row| row["recommendedRuntime"] != "dsh"));
        assert!(
            rows.iter()
                .any(|row| row["presetId"] == "gemini" && row["recommendedRuntime"] == "codex")
        );
        assert!(
            rows.iter().any(|row| row["profileKind"] == "antigravity"
                && row["recommendedRuntime"] == "antigravity")
        );
        let claude = rows
            .iter()
            .find(|row| row["profileKind"] == "claude")
            .unwrap();
        assert_eq!(claude["status"], "setupRequired");
        assert_eq!(claude["canCreateProfile"], true);
        assert!(
            create_profile(&NewProfile {
                name: "Setup Later".into(),
                kind: NewProfileKind::Claude,
                preset: None,
                base_url: None,
                model: None,
                api_key: None
            })
            .is_ok()
        );
        assert!(
            !choice("profileKind=apiKey&provider=unknown")
                .unwrap()
                .unwrap()
                .compatible()
        );
        assert!(
            serde_json::from_slice::<DetectRequest>(br#"{"name":"kimi-runtime","path":"/tmp"}"#)
                .is_err()
        );
        let presets = crate::profiles::providers::presets_json();
        let deepseek = presets
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "deepseek")
            .unwrap();
        assert_eq!(
            deepseek["protocolCompatibility"],
            json!({"openaiCompatible":true,"anthropicCompatible":true})
        );
    }
}
