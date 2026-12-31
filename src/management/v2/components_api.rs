//! `/v2/components` (capability `components`; contract components/README.md).
//! Owner only (access.rs + root credential in server.rs). The work lives in
//! `crate::components`; this module maps it to HTTP.
//!
//! - `GET /v2/components`: `{managed, installFrom, components: [...], operation}`.
//! - `POST /v2/components/{name}/install`: empty legacy request or `{version}`.
//!   `/remove` and `/check` take an empty object; `/configure` takes the
//!   typed external-root patch. Refusals a dry run can see (unmanaged, unknown, external,
//!   not in the release, in use, busy) answer synchronously; otherwise 202
//!   `{operation}` and the work runs on a background thread holding
//!   `upgrade.lock` (409 `upgrade_blocked` while an upgrade run or another
//!   component operation holds it). Progress: host event
//!   `cutex/components/updated` and `operation` in GET.
//!   Source installs and `--force` removal are CLI-only.
//! - `/index/check` refreshes independently, with `indexOperation` and the
//!   additive `cutex/components/indexUpdated` event. GET never runs a probe.

use std::net::TcpStream;
use std::sync::Mutex;

use serde_json::{json, Value};

use crate::components::{self, InstallRequest, Lock};
use crate::http::server::{write_json_response, SimpleHttpRequest};
use crate::upgrade::layout::Layout;
use crate::upgrade::stage::UpgradeError;
use crate::upgrade::state::OperationLock;

mod runtime_setup;

pub const PATH: &str = "/v2/components";

/// The last operation this daemon started (kept until the next one).
static OPERATION: Mutex<Option<Value>> = Mutex::new(None);
static INDEX_OPERATION: Mutex<Option<Value>> = Mutex::new(None);

pub fn is_path(path: &str) -> bool {
    path == PATH || path.starts_with("/v2/components/")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Install,
    Remove,
    Check,
    Configure,
    Detect,
    /// Runtime setup only: remove the one selected version nothing else keeps.
    Uninstall,
}

impl Action {
    fn as_str(self) -> &'static str {
        match self {
            Action::Install => "install",
            Action::Remove => "remove",
            Action::Check => "check",
            Action::Configure => "configure",
            Action::Detect => "detect",
            Action::Uninstall => "uninstall",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    List,
    IndexCheck,
    Act(String, Action),
}

/// `Err(true)` = known path, wrong method.
pub fn parse_route(method: &str, path: &str) -> Result<Route, bool> {
    let tail = path.strip_prefix(PATH).ok_or(false)?;
    if tail.is_empty() {
        return if method == "GET" {
            Ok(Route::List)
        } else {
            Err(true)
        };
    }
    if tail == "/index/check" {
        return if method == "POST" {
            Ok(Route::IndexCheck)
        } else {
            Err(true)
        };
    }
    let rest = tail.strip_prefix('/').ok_or(false)?;
    let (name, action) = rest.split_once('/').ok_or(false)?;
    let action = match action {
        "install" => Action::Install,
        "remove" => Action::Remove,
        "check" => Action::Check,
        "configure" => Action::Configure,
        _ => return Err(false),
    };
    if !crate::upgrade::layout::valid_label(name) {
        return Err(false);
    }
    if method == "POST" {
        Ok(Route::Act(name.to_string(), action))
    } else {
        Err(true)
    }
}

/// The body must be empty (whitespace) or `{}`.
pub fn empty_body(body: &[u8]) -> Result<(), String> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(());
    }
    match serde_json::from_slice::<Value>(body) {
        Ok(Value::Object(object)) if object.is_empty() => Ok(()),
        Ok(Value::Object(object)) => Err(format!(
            "unsupported field: {}",
            object.keys().next().expect("non-empty")
        )),
        Ok(_) => Err("the body must be empty or {}".into()),
        Err(error) => Err(format!("invalid JSON body: {error}")),
    }
}

fn install_version(body: &[u8]) -> Result<Option<String>, String> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    let value: Value =
        serde_json::from_slice(body).map_err(|e| format!("invalid JSON body: {e}"))?;
    let object = value.as_object().ok_or("the body must be an object")?;
    if object.is_empty() {
        return Ok(None);
    }
    if object.len() != 1 || !object.contains_key("version") {
        return Err("only version is supported".into());
    }
    let version = object["version"]
        .as_str()
        .filter(|v| crate::upgrade::layout::valid_label(v))
        .ok_or("version must be a valid component label")?;
    Ok(Some(version.into()))
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        501 => "Not Implemented",
        _ => "Service Unavailable",
    }
}

fn error(
    stream: &mut TcpStream,
    status: u16,
    code: &str,
    message: &str,
    details: Value,
) -> anyhow::Result<()> {
    super::server::write_v2_error(
        stream,
        status,
        reason_phrase(status),
        code,
        message,
        status >= 500,
        details,
    )
}

fn failure(stream: &mut TcpStream, failure: &anyhow::Error) -> anyhow::Result<()> {
    match failure.downcast_ref::<UpgradeError>() {
        Some(e) => error(stream, e.status, e.code, &e.message, e.details.clone()),
        None => error(
            stream,
            503,
            "component_unavailable",
            &format!("{failure:#}"),
            json!({}),
        ),
    }
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn operation() -> Option<Value> {
    OPERATION.lock().ok().and_then(|op| op.clone())
}

fn component_state(name: &str) -> Value {
    let Ok(handler) = components::handler(name) else {
        return Value::Null;
    };
    let layout = components::kit_layout::detect();
    components::status_of(
        layout.as_ref(),
        &crate::upgrade::keys::trusted_keys(),
        handler.as_ref(),
        operation().as_ref(),
    )["state"]
        .clone()
}

/// Store the operation and publish `{name, reason: operation, state, operation}`.
fn set_operation(value: Value) {
    if let Ok(mut op) = OPERATION.lock() {
        *op = Some(value.clone());
    }
    let name = value["name"].as_str().unwrap_or_default().to_string();
    components::publish(components::event_params(
        &name,
        "operation",
        &component_state(&name),
        Some(&value),
    ));
}

/// `crate::components` progress hook: the running operation's `step`.
fn on_step(step: &str) {
    let Some(mut op) = operation() else { return };
    if op["state"] != "running" || op["step"] == step {
        return;
    }
    op["step"] = json!(step);
    set_operation(op);
}

fn on_download(downloaded: u64, total: u64) {
    let changed = OPERATION.lock().ok().and_then(|mut slot| {
        let op = slot.as_mut()?;
        if op["state"] != "running" || op["action"] != "install" || op["step"] != "download"
            || (op["downloadedBytes"] == downloaded && op["totalBytes"] == total) { return None; }
        op["downloadedBytes"] = json!(downloaded);
        op["totalBytes"] = json!(total);
        Some(op.clone())
    });
    if let Some(op) = changed {
        components::publish(components::event_params(op["name"].as_str().unwrap_or_default(),
            "operation", &json!("installing"), Some(&op)));
    }
}

/// Dry run (synchronous refusals), take `upgrade.lock`, then run on a thread.
pub fn start(layout: Option<Layout>, name: &str, action: Action) -> anyhow::Result<Value> {
    start_version(layout, name, action, None)
}

fn start_version(
    layout: Option<Layout>,
    name: &str,
    action: Action,
    version: Option<String>,
) -> anyhow::Result<Value> {
    start_request(layout, name, action, version, None)
}
fn start_request(
    layout: Option<Layout>,
    name: &str,
    action: Action,
    version: Option<String>,
    configure: Option<components::external_runtime::ConfigureRequest>,
) -> anyhow::Result<Value> {
    start_request_with_index(layout, name, action, version, configure, None, None)
}

fn start_request_with_index(
    layout: Option<Layout>,
    name: &str,
    action: Action,
    version: Option<String>,
    configure: Option<components::external_runtime::ConfigureRequest>,
    public: Option<components::index::public_runtime::Snapshot>,
    paths: Option<crate::runtime::antigravity::setup::Paths>,
) -> anyhow::Result<Value> {
    let keys = crate::upgrade::keys::trusted_keys();
    let exec = components::real_exec(name);
    match action {
        Action::Install => {
            let request = InstallRequest { dry_run: true, version: version.clone(), ..Default::default() };
            if let Some(snapshot) = &public {
                components::install_public(layout.as_ref(), &keys, name, &request, &exec, snapshot)?;
            } else {
                components::install(layout.as_ref(), &keys, name, &request, &exec, Lock::Held)?;
            }
        }
        Action::Remove => {
            components::remove(layout.as_ref(), &keys, name, false, true, &exec, Lock::Held)?;
        }
        Action::Check | Action::Configure => {
            components::handler(name)?;
            let layout = layout
                .as_ref()
                .filter(|l| components::kit_layout::managed(l, &keys))
                .ok_or_else(|| {
                    crate::upgrade::stage::upgrade_error(
                        409,
                        "unmanaged_install",
                        "external configuration needs a managed install",
                    )
                })?;
            components::external_contract(layout, &keys, name).map_err(|e| {
                crate::upgrade::stage::upgrade_error(
                    409,
                    "component_external_unavailable",
                    format!("{e:#}"),
                )
            })?;
        }
        Action::Detect => runtime_setup::validate_detection(layout.as_ref(), &keys, name)?,
        Action::Uninstall => {
            let (kind, dir) =
                runtime_setup::uninstall_target(layout.as_ref(), &keys, name, version.as_deref())?;
            crate::management::v2::runtime_prune::uninstall_component(kind, &dir, None)?;
        }
    }
    let layout = layout.expect("the dry run refuses unmanaged hosts");
    let Some(lock) = OperationLock::try_acquire(&layout)? else {
        if public.is_some() || action == Action::Uninstall {
            if let Some(active) = operation().filter(|op| {
                op["state"] == "running" && op["source"] == "publicRuntimeSetup"
                    && op["name"] == name && op["version"] == json!(version) && op["action"] == action.as_str()
            }) {
                return Ok(active);
            }
        }
        return Err(crate::upgrade::stage::blocked(
            "run_in_progress",
            "a backend upgrade or another component operation is running",
        ));
    };
    let id = format!("cop-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    let mut op = json!({ "id": id, "name": name, "action": action.as_str(), "state": "running", "step": null, "error": null, "startedAt": now() });
    if public.is_some() || action == Action::Uninstall {
        op["version"] = json!(version);
        op["source"] = json!("publicRuntimeSetup");
    }
    if action == Action::Install && public.is_some() {
        op["downloadedBytes"] = Value::Null;
        op["totalBytes"] = Value::Null;
    }
    set_operation(op.clone());
    let starting = op.clone();
    let thread_name = name.to_string();
    let thread = std::thread::Builder::new()
        .name("cutex-component-op".into())
        .spawn(move || {
            let _lock = lock;
            let keys = crate::upgrade::keys::trusted_keys();
            let exec = components::real_exec(&thread_name);
            components::set_progress_hook(Some(on_step));
            if action == Action::Install && public.is_some() { components::set_download_progress_hook(Some(on_download)); }
            let result = match action {
                Action::Install => {
                    let request = InstallRequest { version, ..Default::default() };
                    if let Some(snapshot) = &public {
                        components::install_public(Some(&layout), &keys, &thread_name, &request, &exec, snapshot)
                    } else {
                        components::install(Some(&layout), &keys, &thread_name, &request, &exec, Lock::Held)
                    }
                }
                Action::Remove => components::remove(
                    Some(&layout),
                    &keys,
                    &thread_name,
                    false,
                    false,
                    &exec,
                    Lock::Held,
                ),
                Action::Check | Action::Configure => {
                    external_action(&layout, &keys, &thread_name, configure)
                }
                Action::Detect => {
                    on_step("detect");
                    runtime_setup::detect(&layout, &keys, &thread_name, public.as_ref(), paths)
                }
                Action::Uninstall => {
                    on_step("uninstall");
                    runtime_setup::uninstall(&layout, &keys, &thread_name, version.as_deref(), &exec)
                }
            };
            components::set_progress_hook(None);
            components::set_download_progress_hook(None);
            let mut done = operation().filter(|o| o["id"] == op["id"]).unwrap_or(op);
            done["finishedAt"] = json!(now());
            match result {
                Ok(out) => {
                    done["state"] = json!("done");
                    if let Some(result) = out.get("result") {
                        done["result"] = result.clone();
                    }
                }
                Err(error) => {
                    done["state"] = json!("failed");
                    let code = error
                        .downcast_ref::<UpgradeError>()
                        .map_or("component_failed", |e| e.code);
                    done["error"] = json!(format!("{error:#}"));
                    done["errorCode"] = json!(code);
                }
            }
            set_operation(done);
        });
    if let Err(error) = thread {
        let mut failed = starting;
        failed["state"] = json!("failed");
        failed["error"] = json!(error.to_string());
        failed["errorCode"] = json!("component_failed");
        failed["finishedAt"] = json!(now());
        set_operation(failed);
        return Err(error.into());
    }
    Ok(starting)
}

fn external_action(
    layout: &Layout,
    keys: &[crate::upgrade::minisign::PublicKey],
    name: &str,
    request: Option<components::external_runtime::ConfigureRequest>,
) -> anyhow::Result<Value> {
    let exec = components::external_runtime::RealExec;
    components::check_external(Some(layout), keys, name, request, &exec, Lock::Held)
}

fn index_operation() -> Option<Value> {
    INDEX_OPERATION.lock().ok().and_then(|op| op.clone())
}
fn set_index_operation(op: Value, view: Value) {
    if let Ok(mut current) = INDEX_OPERATION.lock() {
        *current = Some(op.clone());
    }
    let mut event = view;
    event["operation"] = op;
    crate::management::v2::documents::publish_host_event(components::index::UPDATED_EVENT, event);
}

/// Refresh is independent of upgrade.lock and never overwrites install progress.
fn start_index(layout: Option<Layout>) -> anyhow::Result<Value> {
    start_index_keys(layout, crate::upgrade::keys::trusted_keys())
}
fn start_index_keys(
    layout: Option<Layout>,
    keys: Vec<crate::upgrade::minisign::PublicKey>,
) -> anyhow::Result<Value> {
    let layout = layout
        .filter(|l| components::kit_layout::managed(l, &keys))
        .ok_or_else(|| {
            crate::upgrade::stage::upgrade_error(
                409,
                "unmanaged_install",
                "component index needs a managed install",
            )
        })?;
    let policy = components::index::Policy::load(&layout)?;
    policy.source(&layout)?;
    let op = json!({"id":format!("cio-{}",uuid::Uuid::new_v4().simple()),"name":null,"action":"indexCheck","state":"running","step":"fetch","error":null,"startedAt":now()});
    {
        let mut slot = INDEX_OPERATION
            .lock()
            .map_err(|_| anyhow::anyhow!("component index operation lock poisoned"))?;
        if slot.as_ref().is_some_and(|v| v["state"] == "running") {
            return Err(crate::upgrade::stage::upgrade_error(
                409,
                "component_index_busy",
                "component index refresh is running",
            ));
        }
        *slot = Some(op.clone());
    }
    let event = json!({"channel":policy.channel,"sequence":null,"stale":false,"staleReason":null});
    set_index_operation(op.clone(), event.clone());
    let accepted = op.clone();
    let spawn=std::thread::Builder::new().name("cutex-component-index".into()).spawn(move || {
        let result=components::index::refresh(&layout,&keys);
        let mut done=op;
        done["finishedAt"]=json!(now());
        let view=match result {
            Ok(view)=>{done["state"]=json!("done");view},
            Err(error)=>{
                done["state"]=json!("failed");done["error"]=json!(format!("{error:#}"));
                done["errorCode"]=json!(error.downcast_ref::<UpgradeError>().map_or("component_index_failed",|e|e.code));
                json!({"channel":policy.channel,"sequence":null,"stale":true,"staleReason":format!("{error:#}")})
            }
        };
        set_index_operation(done,view);
    });
    if let Err(error) = spawn {
        let mut failed = accepted;
        failed["state"] = json!("failed");
        failed["error"] = json!(error.to_string());
        set_index_operation(failed, event);
        return Err(error.into());
    }
    Ok(accepted)
}

/// Management start: one `startup` event per component.
pub fn announce_startup(layout: &Layout) {
    let keys = crate::upgrade::keys::trusted_keys();
    for handler in components::handlers() {
        let _ = components::refresh_health(layout, handler.as_ref());
        let status = components::status_of(Some(layout), &keys, handler.as_ref(), None);
        components::publish(components::event_params(
            &handler.metadata().name,
            "startup",
            &status["state"],
            None,
        ));
    }
}

pub fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    let path = request.path.split('?').next().unwrap_or(&request.path);
    if runtime_setup::is_path(path) {
        return runtime_setup::handle(stream, request, path);
    }
    let route = match parse_route(&request.method, path) {
        Ok(route) => route,
        Err(true) => {
            return error(
                stream,
                405,
                "method_not_allowed",
                "method not allowed on this components route",
                json!({}),
            )
        }
        Err(false) => {
            return error(
                stream,
                404,
                "route_not_found",
                "management v2 route not found",
                json!({ "path": path }),
            )
        }
    };
    let layout = components::kit_layout::detect();
    match route {
        Route::List => {
            let mut body = components::list(
                layout.as_ref(),
                &crate::upgrade::keys::trusted_keys(),
                operation().as_ref(),
            );
            body["indexOperation"] = json!(index_operation());
            write_json_response(stream, 200, "OK", &body)
        }
        Route::IndexCheck => {
            if let Err(message) = empty_body(&request.body) {
                return error(stream, 400, "invalid_request", &message, json!({}));
            }
            match start_index(layout) {
                Ok(op) => write_json_response(stream, 202, "Accepted", &json!({"operation":op})),
                Err(e) => failure(stream, &e),
            }
        }
        Route::Act(name, action) => {
            let configure = if action == Action::Configure {
                let parsed = if request.body.iter().all(u8::is_ascii_whitespace) {
                    Ok(components::external_runtime::ConfigureRequest::default())
                } else {
                    serde_json::from_slice(&request.body)
                };
                match parsed {
                    Ok(value) => Some(value),
                    Err(e) => {
                        return error(
                            stream,
                            400,
                            "invalid_request",
                            &format!("invalid external configuration: {e}"),
                            json!({}),
                        )
                    }
                }
            } else {
                None
            };
            let version = match action {
                Action::Install => install_version(&request.body),
                Action::Remove | Action::Check => empty_body(&request.body).map(|_| None),
                Action::Configure | Action::Detect | Action::Uninstall => Ok(None),
            };
            let version = match version {
                Ok(v) => v,
                Err(message) => return error(stream, 400, "invalid_request", &message, json!({})),
            };
            match start_request(layout, &name, action, version, configure) {
                Ok(op) => write_json_response(stream, 202, "Accepted", &json!({ "operation": op })),
                Err(e) => failure(stream, &e),
            }
        }
    }
}

/// Management's watcher: apply deferred restarts once their gate opens.
pub fn settle(layout: &Layout) {
    if components::load_state(layout).is_empty() {
        return;
    }
    components::settle_pending(layout, &crate::upgrade::service::RealExec);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_and_bodies() {
        assert_eq!(parse_route("GET", "/v2/components"), Ok(Route::List));
        assert_eq!(parse_route("POST", "/v2/components"), Err(true));
        assert_eq!(
            parse_route("POST", "/v2/components/job-service/install"),
            Ok(Route::Act("job-service".into(), Action::Install))
        );
        assert_eq!(
            parse_route("POST", "/v2/components/job-service/remove"),
            Ok(Route::Act("job-service".into(), Action::Remove))
        );
        assert_eq!(
            parse_route("GET", "/v2/components/job-service/install"),
            Err(true)
        );
        assert_eq!(
            parse_route("POST", "/v2/components/job-service/start"),
            Err(false)
        );
        assert_eq!(parse_route("POST", "/v2/components/../install"), Err(false));
        assert!(
            is_path("/v2/components")
                && is_path("/v2/components/x/install")
                && !is_path("/v2/componentsx")
        );
        assert!(empty_body(b"").is_ok() && empty_body(b" \n").is_ok() && empty_body(b"{}").is_ok());
        assert_eq!(
            empty_body(br#"{"force": true}"#).unwrap_err(),
            "unsupported field: force"
        );
        assert!(empty_body(b"[]").is_err() && empty_body(b"{").is_err());
        assert_eq!(
            parse_route("POST", "/v2/components/index/check"),
            Ok(Route::IndexCheck)
        );
        assert_eq!(parse_route("GET", "/v2/components/index/check"), Err(true));
        assert_eq!(
            install_version(br#"{"version":"dsh-r3"}"#).unwrap(),
            Some("dsh-r3".into())
        );
        assert_eq!(install_version(b"{}").unwrap(), None);
        for bad in [
            br#"{"version":"../bad"}"#.as_slice(),
            br#"{"version":null}"#,
            br#"{"version":"r3","force":true}"#,
            b"[]",
        ] {
            assert!(install_version(bad).is_err());
        }
    }

    #[test]
    fn unmanaged_hosts_are_refused_synchronously() {
        let error = start(None, "job-service", Action::Install).unwrap_err();
        let code = error.downcast_ref::<UpgradeError>().map(|e| e.code);
        let expected = if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            "unmanaged_install"
        } else {
            "component_unsupported_platform"
        };
        assert_eq!(code, Some(expected));
        let error = start(None, "no-such", Action::Remove).unwrap_err();
        assert_eq!(
            error.downcast_ref::<UpgradeError>().map(|e| e.code),
            Some("component_unknown")
        );
    }

    #[test]
    fn index_refresh_runs_while_upgrade_lock_is_held_and_keeps_component_operation() {
        use crate::upgrade::minisign::test_key::TestKey;
        use crate::upgrade::stage::fixtures::{installed_layout, temp};
        let layout = installed_layout("0.1.1", 50);
        let source = temp("index-api");
        let key = TestKey::new(101);
        let bytes = include_bytes!("../../../docs/contracts/component-index-v1.example.json");
        let tag = source.join("channel-components");
        std::fs::create_dir_all(&tag).unwrap();
        std::fs::write(tag.join("index.json"), bytes).unwrap();
        std::fs::write(
            tag.join("index.json.minisig"),
            key.sign(bytes, true, "fixture:index.json"),
        )
        .unwrap();
        components::index::Policy {
            policy: "componentIndex".into(),
            source: Some(source.display().to_string()),
            ..Default::default()
        }
        .save(&layout)
        .unwrap();
        let _upgrade = OperationLock::try_acquire(&layout).unwrap().unwrap();
        let old_operation = operation();
        let started = start_index_keys(Some(layout), vec![key.public()]).unwrap();
        assert_eq!(started["action"], "indexCheck");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let current = index_operation().unwrap();
            if current["state"] != "running" {
                assert_eq!(current["state"], "done", "{current}");
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "index refresh did not complete"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(
            operation(),
            old_operation,
            "index refresh must not clobber named component progress"
        );
    }
}
