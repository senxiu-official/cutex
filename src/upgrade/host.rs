//! The real [`Host`] for the runner: the local Management API (root
//! credential from this home's config), the install's service manager and
//! the files under `<base>` / the cutex home. Plus the post-commit package
//! follow-up ("after activation, idle, small batches", RFC §10.4).

use std::cell::RefCell;
use std::collections::BTreeSet;
use super::control::{transaction::Transaction, writers, SwitchPosition};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::Context;
use serde_json::{json, Value};

use super::layout::Layout;
use super::manifest::{Migration, MigrationClass};
use super::runner::{Host, Snapshot};
use super::service::{Exec, RealExec, ServiceControl, ServiceNames, SupervisorControl};
use super::state::{self, Busy, Run, State};

const HTTP_TIMEOUT: Duration = Duration::from_secs(20);
const SERVICE_TIMEOUT: Duration = Duration::from_secs(120);
const FOLLOW_UP_POLL: Duration = Duration::from_secs(60);
const FOLLOW_UP_LIMIT: Duration = Duration::from_secs(7 * 24 * 3600);

pub struct RealHost {
    layout: Layout,
    home: PathBuf,
    base_url: String,
    token: String,
    service_manager: String,
    instance_id: String,
    cancel_marker: PathBuf,
    transaction: RefCell<Option<Transaction>>,
    switching: Option<(String, String)>,
    fingerprint: RefCell<Option<String>>,
    fence: RefCell<Option<StoppedServices>>,
}

struct StoppedServices {
    workers: writers::Fence,
    group: super::service_identity::OwnedGroup,
    login: Option<LoginRestore>,
    resumed_predecessor: bool,
}

enum LoginRestore {
    Unix(Box<super::service_identity::LoginRestore>),
    #[cfg(windows)]
    Task(Box<super::supervisor::task::LoginRestore>),
}

fn verify_recovery_plan(run: &Run, run_id: &str, from: &str, selected: &str) -> anyhow::Result<()> {
    use state::{Phase, RunKind};
    let mut history = run.timeline.iter().rev();
    anyhow::ensure!(
        run.run_id == run_id
            && run.from_release == from
            && selected == from
            && run
                .error
                .as_ref()
                .is_some_and(|e| e.code == "continuity_failed")
            && run.phase == Phase::RollingBack
            && history
                .next()
                .is_some_and(|entry| entry.phase == Phase::RollingBack)
            && history.next().is_some_and(|previous| {
                matches!(previous.phase, Phase::Stopping | Phase::BackingUp)
                    || (run.kind == RunKind::Apply && previous.phase == Phase::Swapping)
            })
            && !history.any(|entry| matches!(
                entry.phase,
                Phase::Swapping | Phase::Starting | Phase::RollingBack
            )),
        super::runner::UnverifiedOriginalStop
    );
    Ok(())
}

// Reading the durable ID must not create or repair it. In particular, never
// use a process-global cached ID as evidence about a different selected home.
fn persisted_instance(home: &Path) -> anyhow::Result<String> {
    crate::config::identity::read_instance_id(home)?.context("missing persistent instance identity")
}

fn check_endpoint(instance: &str, manager: &str, host: &Value, capabilities: &Value) -> anyhow::Result<()> {
    anyhow::ensure!(host["instanceId"] == instance && capabilities["instanceId"] == instance,
        "management endpoint does not match the selected instance");
    anyhow::ensure!(host["serviceManager"]["kind"] == manager && host["serviceManager"]["managedInstall"] == true,
        "management endpoint does not match the managed controller");
    anyhow::ensure!(host["cutexBuild"].is_object() && host["cutexBuild"] == capabilities["cutexBuild"],
        "management build changed during discovery");
    anyhow::ensure!(capabilities["featureList"].is_array(), "missing capability list");
    Ok(())
}

impl RealHost {
    pub(super) fn connect(layout: &Layout, run: &Run, cancel_marker: PathBuf, tx: Transaction) -> anyhow::Result<Self> {
        let home = crate::config::paths::config_dir()?;
        tx.verify_host(&home, &persisted_instance(&home)?)?;
        anyhow::ensure!(matches!(crate::config::instance::selected()?, crate::config::instance::Selection::Default),
            "public upgrade requires the default instance");
        super::service_identity::verify(layout, &RealExec)?;
        super::aliases::preflight(layout)?;
        super::backup::preflight_space(&home, &layout.run_dir(&run.run_id).join("backup"))?;
        let mut host = Self::for_install(layout, cancel_marker)?;
        host.attach_transaction(tx)?;
        host.switching = Some((run.run_id.clone(), run.from_release.clone()));
        host.verify_binding(&run.from_release)?;
        super::aliases::snapshot_for_runner(layout, &run.run_id)?;
        Ok(host)
    }

    pub(super) fn resume_switch(
        &mut self,
        run: &Run,
        mut tx: Transaction,
        exec: &dyn Exec,
        position: SwitchPosition,
    ) -> anyhow::Result<()> {
        tx.verify_host(&self.home, &persisted_instance(&self.home)?)?;
        // The unpublished-CLI exception assumes the selector already moved
        // and previousRelease names the old CLI. Otherwise verify it in place.
        super::aliases::verify_rollback_receipt(
            &self.layout,
            &run.run_id,
            position == SwitchPosition::Target && run.phase == state::Phase::Swapping,
        )?;
        // A crash releases the writer locks. With the original services
        // still withdrawn we can reacquire them without issuing another stop.
        let workers = if position == SwitchPosition::Predecessor {
            let workers = writers::Fence::lock_workers(&self.home)?;
            workers.verify_runtime()?;
            Some(workers)
        } else {
            None
        };
        let fingerprint = crate::runtime::continuity::fingerprint_for_home(&self.home)?;
        let original = tx.recover_switch(&self.layout, run, &fingerprint, exec, position)?;
        if let Some(workers) = workers {
            let group = original.context("missing original service group")?;
            workers.verify()?;
            self.fence.replace(Some(StoppedServices {
                workers,
                group,
                login: None,
                resumed_predecessor: true,
            }));
        }
        self.attach_transaction(tx)?;
        self.switching = Some((run.run_id.clone(), run.from_release.clone()));
        self.fingerprint.replace(Some(fingerprint));
        Ok(())
    }

    pub(super) fn attach_transaction(&self, tx: Transaction) -> anyhow::Result<()> {
        tx.verify_host(&self.home, &self.instance_id)?;
        anyhow::ensure!(self.transaction.borrow().is_none(), "runner already attached");
        self.transaction.replace(Some(tx));
        Ok(())
    }

    pub(super) fn take_transaction(&self) -> anyhow::Result<Transaction> {
        self.transaction.take().context("missing runner transaction")
    }

    fn verify_lease(&self) -> anyhow::Result<()> {
        if let Some(tx) = self.transaction.borrow().as_ref() {
            tx.verify_host(&self.home, &persisted_instance(&self.home)?)?;
        }
        Ok(())
    }

    pub(super) fn instance_id(&self) -> anyhow::Result<String> {
        self.endpoint()?;
        Ok(self.instance_id.clone())
    }

    pub(super) fn for_install(layout: &Layout, cancel_marker: PathBuf) -> anyhow::Result<Self> {
        let config = crate::config::store::load_codez_config();
        let token = crate::management::service::management_root_credential(&config, None)
            .map_err(|e| anyhow::anyhow!("{e}"))?
            .to_string();
        let port = crate::management::service::management_port(&config);
        let record = layout.read_install()?;
        let home = crate::config::paths::config_dir()?;
        let instance_id = persisted_instance(&home)?;
        Ok(Self {
            layout: layout.clone(),
            home,
            base_url: crate::management::service::management_base_url(port),
            token,
            instance_id,
            service_manager: record.service_manager,
            cancel_marker,
            transaction: RefCell::new(None),
            switching: None,
            fingerprint: RefCell::new(None), fence: RefCell::new(None),
        })
    }

    fn http(&self, method: &str, path: &str, body: Option<&Value>) -> anyhow::Result<Value> {
        self.verify_lease()?;
        let bytes = body.map(serde_json::to_vec).transpose()?;
        crate::management::remote::management_http_json_with_timeout(
            &self.base_url,
            method,
            path,
            Some(&self.token),
            bytes.as_deref(),
            HTTP_TIMEOUT,
        )
    }

    fn sessions(&self) -> anyhow::Result<Vec<Value>> {
        let list = self.http("GET", "/v2/sessions?includeHidden=true", None)?;
        list["sessions"].as_array().cloned().context("missing management session list")
    }

    fn endpoint(&self) -> anyhow::Result<(Value, Value)> {
        anyhow::ensure!(persisted_instance(&self.home)? == self.instance_id, "installation instance changed");
        let host = self.http("GET", "/v2/host", None)?;
        let capabilities = self.http("GET", "/v2/capabilities", None)?;
        check_endpoint(&self.instance_id, &self.service_manager, &host, &capabilities)?;
        Ok((host, capabilities))
    }

    #[cfg(all(test, any(windows, target_os = "linux")))]
    pub(super) fn for_service_test(
        layout: &Layout,
        home: PathBuf,
        tx: Transaction,
        run: &Run,
    ) -> anyhow::Result<Self> {
        let host = Self {
            layout: layout.clone(),
            instance_id: persisted_instance(&home)?,
            home,
            base_url: String::new(),
            token: String::new(),
            service_manager: layout.read_install()?.service_manager,
            cancel_marker: PathBuf::new(),
            transaction: RefCell::new(None),
            switching: Some((run.run_id.clone(), run.from_release.clone())),
            fingerprint: RefCell::new(None),
            fence: RefCell::new(None),
        };
        host.attach_transaction(tx)?;
        Ok(host)
    }

    pub(super) fn stop_services_with(&self, exec: &dyn Exec) -> anyhow::Result<()> {
        self.verify_lease()?;
        let phase = State::try_load(&self.layout)?.run.context("missing upgrade run")?.phase;
        let initial = phase == state::Phase::Stopping;
        let group = match super::service_identity::verify(&self.layout, exec) {
            Ok(group) => group,
            #[cfg(unix)]
            Err(strict) if phase == state::Phase::RollingBack => {
                // There is no new writer to stop if the original pair is
                // still withdrawn. Re-establish the fence without issuing
                // a second stop against a predecessor unit.
                let transaction = self.transaction.borrow();
                let tx = transaction.as_ref().context("missing rollback transaction")?;
                let group = tx
                    .interrupted_rebind(&self.layout, exec, None)
                    .with_context(|| format!("cannot confirm withdrawn predecessor: {strict:#}"))?;
                let workers = writers::Fence::lock_workers(&self.home)?;
                workers.verify_runtime()?;
                anyhow::ensure!(
                    group == tx.interrupted_rebind(&self.layout, exec, None)?,
                    "withdrawn predecessor changed while fencing writers"
                );
                self.fence.replace(Some(StoppedServices { workers, group, login: None, resumed_predecessor: false }));
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        super::service_identity::recheck(&group, exec)?;
        let confirm = |login| -> anyhow::Result<()> {
            let group = super::service_identity::verify(&self.layout, exec)?;
            super::service_identity::verify_stopped(&self.layout, exec)?;
            let workers = writers::Fence::lock_workers(&self.home)?;
            // Automatic rollback may already have changed stores. Keep the
            // controller's login-only compensation in that case.
            if !initial {
                workers.verify_runtime()?;
            }
            super::service_identity::recheck(&group, exec)?;
            if initial {
                self.transaction
                    .borrow_mut()
                    .as_mut()
                    .context("missing stop transaction")?
                    .remember_stop(&self.layout, &group)?;
            }
            self.fence.replace(Some(StoppedServices {
                workers,
                group,
                login: if initial { login } else { None },
                resumed_predecessor: false,
            }));
            Ok(())
        };
        if matches!(
            self.service_manager.as_str(),
            super::service_manager::LAUNCHD | super::service_manager::SYSTEMD
        ) {
            anyhow::ensure!(
                self.control_names()? == *group.names(),
                "service names changed before stop"
            );
            super::service_identity::UnixControl {
                layout: &self.layout,
                exec,
            }
            .stop_confirmed(|proof| confirm(proof.map(Box::new).map(LoginRestore::Unix)))?;
        } else {
            // Task control handles errors during stop itself. After a successful
            // stop the same receipt still covers the final writer checks.
            #[cfg(not(windows))]
            anyhow::bail!("unsupported upgrade controller");
            #[cfg(windows)]
            {
                anyhow::ensure!(
                    self.service_manager == super::service_manager::SUPERVISOR
                        && self.control_names()? == *group.names(),
                    "supervisor changed before stop"
                );
                let proof = super::supervisor::task::stop_with_receipt(
                    &self.layout,
                    &group.names().task_name,
                    exec,
                    SERVICE_TIMEOUT,
                )?;
                if let Err(error) = confirm(proof.map(Box::new).map(LoginRestore::Task)) {
                    return match super::supervisor::task::restore_after_failed_stop(
                        &self.layout,
                        &group.names().task_name,
                        exec,
                    ) {
                        Ok(()) => Err(error),
                        Err(restore) => {
                            Err(error.context(format!("could not restore logon task after failed stop: {restore:#}")))
                        }
                    };
                }
            }
        }
        // Both platforms have completed withdrawal. A runtime inventory
        // failure now needs the original running state as well as login rights.
        if initial {
            self.fence
                .borrow()
                .as_ref()
                .context("missing stopped-writer proof")?
                .workers
                .verify_runtime()?;
        }
        Ok(())
    }

    // The fence is consumed immediately before start_all. A failed start
    // or a resumed operation therefore cannot exercise this authority.
    pub(super) fn restore_withdrawn_login_with(&self, run: &Run, exec: &dyn Exec) -> anyhow::Result<()> {
        let mut held = self.fence.borrow_mut();
        let Some(stopped) = held.as_mut() else { return Ok(()) };
        if stopped.login.is_none() {
            return Ok(());
        }
        let (run_id, from) = self.switching.as_ref().context("missing runner plan")?;
        verify_recovery_plan(run, run_id, from, &self.layout.verify_install()?.active_release)?;
        anyhow::ensure!(self.control_names()? == *stopped.group.names(), "service names changed");
        super::service_identity::recheck(&stopped.group, exec)?;
        super::service_identity::verify_stopped(&self.layout, exec)?;
        self.transaction
            .borrow()
            .as_ref()
            .context("missing stop transaction")?
            .verify_login_recovery(&self.layout, run)?;
        // The checks above are read-only. Once handed to the platform, even an
        // error can mean that enable took effect. Never put the proof back.
        let login = stopped.login.take().context("missing login recovery proof")?;
        match login {
            LoginRestore::Unix(proof) => proof.restore(exec),
            #[cfg(windows)]
            LoginRestore::Task(proof) => proof.restore(&self.layout, exec),
        }
    }

    pub(super) fn start_fenced_with(&self, exec: &dyn Exec, control: &dyn ServiceControl) -> anyhow::Result<()> {
        self.verify_fence_with(exec, true)?;
        self.fence.take();
        control.start_all()
    }

    fn verify_fence(&self) -> anyhow::Result<()> {
        self.verify_fence_with(&RealExec, false)
    }

    pub(super) fn verify_fence_with(&self, exec: &dyn Exec, starting: bool) -> anyhow::Result<()> {
        super::service_identity::verify_stopped(&self.layout, exec)?;
        let held = self.fence.borrow();
        let stopped = held.as_ref().context("missing stopped-writer proof")?;
        if stopped.resumed_predecessor {
            anyhow::ensure!(starting, "pre-activation recovery can only restart the original services");
            let transaction = self.transaction.borrow();
            let tx = transaction.as_ref().context("missing rollback transaction")?;
            anyhow::ensure!(
                stopped.group == tx.verify_original_start(&self.layout, exec)?,
                "withdrawn services changed before predecessor restart"
            );
        }
        #[cfg(unix)]
        if stopped.group.needs_rebind() {
            let transaction = self.transaction.borrow();
            let tx = transaction.as_ref().context("missing rollback transaction")?;
            let current = tx.interrupted_rebind(&self.layout, exec, starting.then_some(&stopped.group))?;
            anyhow::ensure!(
                starting || stopped.group == current,
                "withdrawn predecessor changed before rollback"
            );
        }
        stopped.workers.verify()
    }

    fn control_names(&self) -> anyhow::Result<ServiceNames> {
        // The active service definition can change during a switch or rollback.
        let record = self.layout.read_install()?;
        anyhow::ensure!(
            record.service_manager == self.service_manager,
            "installation controller changed"
        );
        let names = ServiceNames::checked(&record)?;
        self.verify_lease()?;
        Ok(names)
    }

    fn control(&self) -> anyhow::Result<Box<dyn ServiceControl + '_>> {
        let names = self.control_names()?;
        match self.service_manager.as_str() {
            super::service_manager::SUPERVISOR => Ok(Box::new(SupervisorControl {
                layout: &self.layout, timeout: SERVICE_TIMEOUT, task_name: names.task_name,
            })),
            super::service_manager::LAUNCHD | super::service_manager::SYSTEMD => {
                Ok(Box::new(super::service_identity::UnixControl { layout: &self.layout, exec: &RealExec }))
            }
            _ => anyhow::bail!("unsupported upgrade controller"),
        }
    }

    fn runtime_request(&self, id: &str, method: &str) -> anyhow::Result<()> {
        let session = self
            .sessions()?
            .into_iter()
            .find(|s| s["cutexSessionId"] == id)
            .with_context(|| format!("session {id} not found"))?;
        self.endpoint()?;
        if method.ends_with("online") && session_online(&session) { return Ok(()); }
        anyhow::ensure!(method.ends_with("online") || session_online(&session), "session already offline");
        let generation = session["runtime"]["runtimeGeneration"].as_u64().context("missing runtime generation")?;
        let mut params = json!({ "expectedRuntimeGeneration": generation,
            "reason": crate::agent_bus::operation_notices::UPGRADE_MAINTENANCE_REASON });
        if method.ends_with("online") {
            params["openVisibleTerminal"] = json!(false);
        }
        let path = format!("/v2/sessions/{}/cutex/requests", url_component(id));
        self.http(
            "POST",
            &path,
            Some(&json!({ "requestId": uuid::Uuid::new_v4().to_string(), "method": method, "params": params })),
        ).context(super::runner::UncertainRequest)?;
        Ok(())
    }

    fn wait_package_run(&self, run_id: &str) -> anyhow::Result<Value> {
        let deadline = Instant::now() + Duration::from_secs(3600);
        loop {
            let run = self.http("GET", &format!("/v2/runtime-packages/runs/{}", url_component(run_id)), None)?;
            if run["run"]["state"] != "running" {
                return Ok(run["run"].clone());
            }
            anyhow::ensure!(Instant::now() < deadline, "runtime package run {run_id} did not finish");
            std::thread::sleep(Duration::from_secs(2));
        }
    }

    /// Start a package run for `body` (`{"all": true}` / `{"agentIds": [...]}`);
    /// `None` when nothing was outdated.
    fn package_run(&self, body: Value) -> anyhow::Result<Option<String>> {
        let Some(run) = self.package_run_finished(body)? else { return Ok(None) };
        let id = run["runId"].as_str().unwrap_or_default();
        let failed = run["counts"]["failed"].as_u64().unwrap_or(0);
        anyhow::ensure!(failed == 0, "runtime package run {id}: {failed} agent(s) failed");
        Ok(Some(id.to_string()))
    }

    /// Start a package run for `body` and wait for it: the finished run, `None` when nothing was
    /// outdated. Failed items are in the run, not an error.
    fn package_run_finished(&self, body: Value) -> anyhow::Result<Option<Value>> {
        self.verify_binding(&self.layout.active_release()?)?;
        let bytes = serde_json::to_vec(&body)?;
        match crate::management::remote::management_http_json_with_timeout(
            &self.base_url,
            "POST",
            "/v2/runtime-packages/runs",
            Some(&self.token),
            Some(&bytes),
            HTTP_TIMEOUT,
        ) {
            Ok(response) => {
                let id = response["run"]["runId"].as_str().filter(|id| !id.is_empty())
                    .context(super::runner::UncertainRequest)?.to_string();
                let mut run = self.wait_package_run(&id).context(super::runner::UncertainRequest)?;
                if run["runId"].is_null() {
                    run["runId"] = json!(id);
                }
                Ok(Some(run))
            }
            Err(error) if format!("{error:#}").contains("nothing_to_upgrade") => Ok(None),
            Err(error) => Err(error.context(super::runner::UncertainRequest)),
        }
    }
}

fn url_component(text: &str) -> String {
    url::form_urlencoded::byte_serialize(text.as_bytes()).collect()
}

/// The rule runtime-package runs use (`AgentSnapshot::busy_reason`).
pub fn session_busy(session: &Value) -> Option<Busy> {
    let runtime = &session["runtime"];
    let status = runtime["status"].as_str();
    let online = status.is_some_and(|s| s != "offline");
    let thread = match &runtime["threadStatus"] {
        Value::Object(map) => map.get("type").and_then(Value::as_str).map(str::to_string),
        Value::String(text) => Some(text.clone()),
        _ => None,
    };
    let reason = if runtime["activeTurnId"].as_str().is_some_and(|t| !t.is_empty()) {
        "activeTurn"
    } else if runtime["pendingServerRequests"].as_array().is_some_and(|items| !items.is_empty()) {
        "pendingServerRequest"
    } else if online && !matches!(thread.as_deref(), None | Some("idle") | Some("notLoaded")) {
        "threadActive"
    } else {
        return None;
    };
    Some(Busy {
        reason: reason.into(),
        cutex_session_id: session["cutexSessionId"].as_str().map(str::to_string),
        name: session["displayName"].as_str().map(str::to_string),
        detail: runtime["activeTurnId"].as_str().map(|t| format!("turn {t}")),
    })
}

pub fn session_online(session: &Value) -> bool {
    session["runtime"]["status"].as_str().is_some_and(|s| s != "offline")
}

impl Host for RealHost {
    fn busy(&self) -> anyhow::Result<Vec<Busy>> {
        let mut busy: Vec<Busy> = self.sessions()?.iter().filter_map(session_busy).collect();
        if let Some(reason) = writers::busy(&self.home)? {
            busy.push(Busy { reason: reason.into(), cutex_session_id: None, name: None, detail: None });
        }
        let overview = self.http("GET", "/v2/runtime-packages", None)?;
        if let Some(id) = overview["activeRun"]["runId"].as_str() {
            busy.push(Busy { reason: "packageRun".into(), cutex_session_id: None, name: None, detail: Some(id.to_string()) });
        }
        Ok(busy)
    }

    fn snapshot(&self) -> anyhow::Result<Snapshot> {
        let (host, capabilities) = self.endpoint()?;
        let health = self.http("GET", "/v2/health", None)?;
        anyhow::ensure!(health["findings"].is_array(), "missing management health findings");
        Ok(Snapshot {
            release: host["cutexBuild"]["release"].as_str().map(str::to_string),
            commit: host["cutexBuild"]["commit"].as_str().map(str::to_string),
            features: capabilities["featureList"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            health_errors: health["findings"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|f| f["severity"] == "error")
                .filter_map(|f| f["code"].as_str().map(str::to_string))
                .collect(),
            online: self
                .sessions()?
                .iter()
                .filter(|s| session_online(s))
                .filter_map(|s| s["cutexSessionId"].as_str().map(str::to_string))
                .collect::<BTreeSet<_>>(),
        })
    }

    fn set_offline(&self, id: &str) -> anyhow::Result<()> {
        self.runtime_request(id, "cutex/runtime/offline")
    }

    fn set_online(&self, id: &str) -> anyhow::Result<()> {
        self.runtime_request(id, "cutex/runtime/online")
    }

    fn package_run_all(&self) -> anyhow::Result<Option<String>> {
        self.package_run(json!({ "all": true }))
    }

    fn revert_package_run(&self, run_id: &str) -> anyhow::Result<()> {
        let response = self.http("POST", &format!("/v2/runtime-packages/runs/{}/revert", url_component(run_id)), Some(&json!({})))?;
        if let Some(id) = response["run"]["runId"].as_str() {
            self.wait_package_run(id)?;
        }
        Ok(())
    }

    fn wait_ready(&self, timeout: Duration) -> anyhow::Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            match self.http("GET", "/v2/host", None) {
                Ok(_) => return Ok(()),
                Err(error) if Instant::now() >= deadline => return Err(error.context("management did not become ready")),
                Err(_) => std::thread::sleep(Duration::from_secs(1)),
            }
        }
    }

    fn preflight_continuity(&self) -> anyhow::Result<()> {
        self.verify_lease()?;
        crate::runtime::continuity::preflight_for_home(&self.home)
    }

    fn stop_services(&self) -> anyhow::Result<()> {
        self.stop_services_with(&RealExec)
    }

    fn restore_withdrawn_login(&self, run: &Run) -> anyhow::Result<()> {
        self.restore_withdrawn_login_with(run, &RealExec)
    }

    fn restore_unswitched(&self, from: &str) -> anyhow::Result<()> {
        self.verify_lease()?;
        let (run_id, original) = self.switching.as_ref().context("missing runner plan")?;
        let run = State::try_load(&self.layout)?
            .run
            .context("missing upgrade run")?;
        anyhow::ensure!(original == from, "runner source release changed");
        verify_recovery_plan(
            &run,
            run_id,
            from,
            &self.layout.verify_install()?.active_release,
        )?;
        super::integrity::verify_executable(&self.layout, &super::keys::trusted_keys(), from)?;
        let control = self.control()?;
        {
            let held = self.fence.borrow();
            let stopped = held.as_ref().context("missing stopped-writer proof")?;
            stopped.workers.verify_workers()?;
            super::service_identity::recheck(&stopped.group, &RealExec)?;
            super::service_identity::verify_stopped(&self.layout, &RealExec)?;
            #[cfg(windows)]
            {
                anyhow::ensure!(
                    !super::supervisor::running_checked(&self.layout)?,
                    "supervisor restarted"
                );
                super::supervisor::task::require_children_stopped(&self.layout)?;
            }
        }
        self.verify_lease()?;
        self.fence.take();
        control.start_all()
    }

    fn start_services(&self) -> anyhow::Result<()> {
        self.verify_lease()?;
        let active = self.layout.verify_install()?.active_release;
        super::integrity::verify_executable(&self.layout, &super::keys::trusted_keys(), &active)?;
        if let Some(fingerprint) = self.fingerprint.borrow().as_ref() {
            anyhow::ensure!(&crate::runtime::continuity::fingerprint_for_home(&self.home)? == fingerprint,
                "pinned runtime state changed before start");
        }
        let control = self.control()?;
        self.start_fenced_with(&RealExec, control.as_ref())
    }

    fn backup(&self, dir: &Path) -> anyhow::Result<()> {
        self.verify_lease()?;
        self.verify_fence()?;
        let fingerprint = crate::runtime::continuity::fingerprint_for_home(&self.home)
            .context(writers::ContinuityFailure)?;
        super::backup::backup(&self.home, dir)?;
        // Recheck before permitting the first compatibility export or switch.
        self.verify_fence()?;
        self.transaction
            .borrow_mut()
            .as_mut()
            .context("missing runner lease")?
            .snapshot(&fingerprint)?;
        self.fingerprint.replace(Some(fingerprint));
        Ok(())
    }

    fn activate(&self, release: &str) -> anyhow::Result<String> {
        self.verify_lease()?;
        self.verify_fence()?;
        let (run_id, from) = self.switching.as_ref().context("missing runner plan")?;
        let previous = self.layout.verify_install()?.active_release;
        let keys = super::keys::trusted_keys();
        for label in [previous.as_str(), release] {
            super::integrity::verify_executable(&self.layout, &keys, label)?;
        }
        if previous != release {
            super::swap::activate(&self.layout, release)?;
        }
        anyhow::ensure!(self.layout.verify_install()?.active_release == release, "selector switch failed");
        self.verify_lease()?;
        if release == from {
            super::aliases::rollback(&self.layout, run_id)?;
        } else {
            super::aliases::apply(&self.layout, run_id)?;
            super::aliases::verify(&self.layout)?;
        }
        Ok(previous)
    }

    fn select_components(&self, run_dir: &Path) -> Vec<String> {
        crate::components::select_for_release(
            &self.layout,
            &super::keys::trusted_keys(),
            &super::service::RealExec,
            &run_dir.join("components-state.before.json"),
        )
    }

    fn restore_components(&self, run_dir: &Path) -> Vec<String> {
        crate::components::restore_after_rollback(&self.layout, &super::service::RealExec, &run_dir.join("components-state.before.json"))
    }

    fn select_runtime(&self, release: &str) -> anyhow::Result<bool> {
        let keys = super::keys::trusted_keys();
        let manifest = super::stage::staged_manifest(&self.layout, &keys, release)?;
        super::swap::select_runtime(&self.layout, release, &manifest)
    }

    fn restore_selection(&self, backup: &Path, displaced: &Path) -> anyhow::Result<Vec<String>> {
        self.verify_lease()?;
        super::backup::verify_selection(backup, &self.home)?;
        super::backup::restore_selection(backup, &self.home, displaced)
    }

    fn move_aside(&self, store: &str, displaced: &Path) -> anyhow::Result<bool> {
        self.verify_lease()?;
        super::backup::move_aside(&self.home, store, displaced)
    }

    fn prepare_older_stores(&self, displaced: &Path, target: &str) -> anyhow::Result<Vec<String>> {
        super::older_stores::prepare(&self.home, displaced, rewrite_rollback_target(&self.layout, target))
    }

    fn rollback_prep(&self, target: &str, migrations: &[Migration]) -> anyhow::Result<Vec<String>> {
        // Refuse incompatible state before the runner stops services or backs up.
        // prepare_older_stores repeats the check after writers have stopped.
        super::older_stores::preflight_rollback(&self.home, rewrite_rollback_target(&self.layout, target))?;
        // No release so far ships a rollback-preparation step; a one-way
        // migration is the only known hazard.
        Ok(migrations
            .iter()
            .filter(|m| m.class == MigrationClass::OneWay)
            .map(|m| format!("migration {} ({}) is one-way", m.id, m.since))
            .collect())
    }

    fn cancel_requested(&self, _run_id: &str) -> bool {
        self.cancel_marker.exists()
    }

    fn verify_binding(&self, release: &str) -> anyhow::Result<()> {
        let (host, _) = self.endpoint()?;
        let build = Snapshot {
            release: host["cutexBuild"]["release"].as_str().map(str::to_owned),
            commit: host["cutexBuild"]["commit"].as_str().map(str::to_owned),
            ..Default::default()
        };
        anyhow::ensure!(build.runs_release(release), "unexpected active release at the management endpoint");
        Ok(())
    }

    fn record(&self, run: &Run) -> anyhow::Result<()> {
        if matches!(run.phase, state::Phase::Committed | state::Phase::RolledBack) {
            let expected = if run.phase == state::Phase::Committed {
                super::aliases::verify(&self.layout)?;
                &run.to_release
            } else {
                &run.from_release
            };
            self.verify_binding(expected)?;
            super::service_identity::verify(&self.layout, &RealExec)?;
        }
        self.transaction.borrow_mut().as_mut().context("missing runner transaction")?.record(&self.layout, run)?;
        eprintln!("tethys-une-core upgrade: {} {}", run.run_id, run.phase.as_str());
        Ok(())
    }

    fn sleep(&self, duration: Duration) {
        std::thread::sleep(duration);
    }

    fn now(&self) -> Instant {
        Instant::now()
    }
}

fn rewrite_rollback_target<'a>(layout: &Layout, target: &'a str) -> &'a str {
    if crate::management::v2::text_rewrite::uses_r297_template_format(layout, target) {
        "r297"
    } else {
        target
    }
}

/// Outdated agents of a `/v2/runtime-packages` overview this follow-up may still move: the ones
/// that did not fail in one of its earlier batches.
fn still_to_move<'a>(overview: &'a Value, failed: &'a BTreeSet<String>) -> impl Iterator<Item = &'a Value> + 'a {
    overview["agents"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(move |a| a["cutexSessionId"].as_str().is_some_and(|id| !failed.contains(id)))
}

/// Idle outdated agents to move next (at most `batch`), leaving out the ones that already failed
/// in this follow-up (they would fail again every round for a week).
pub fn next_batch(overview: &Value, batch: usize, failed: &BTreeSet<String>) -> Vec<String> {
    still_to_move(overview, failed)
        .filter(|a| a["busy"] != true)
        .filter_map(|a| a["cutexSessionId"].as_str().map(str::to_string))
        .take(batch.max(1))
        .collect()
}

/// The agents a finished package run failed to move.
fn failed_items(run: &Value) -> impl Iterator<Item = String> + '_ {
    run["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item["state"] == "failed")
        .filter_map(|item| item["cutexSessionId"].as_str().map(str::to_string))
}

/// After a committed full apply with `packageRun = after`: move idle
/// outdated agents in small batches until none is left (or another run
/// starts, or the follow-up is cleared / exceeds a week). Archived agents are
/// not listed (the overview leaves them out unless asked), and an agent that
/// failed once is not retried by this follow-up.
pub fn follow_up(layout: &Layout, host: &RealHost, upgrade_run_id: &str) {
    let started = Instant::now();
    let mut failed = BTreeSet::new();
    loop {
        let Ok(state) = State::try_load(layout) else { return };
        let active = state.follow_up.as_ref().is_some_and(|f| f.upgrade_run_id == upgrade_run_id && !f.done);
        let other_run = state.run.as_ref().is_some_and(|r| r.run_id != upgrade_run_id && !r.phase.terminal());
        if !active || other_run || started.elapsed() > FOLLOW_UP_LIMIT {
            return;
        }
        let Ok(settings) = state::Settings::try_load(layout) else { return };
        let batch_size = settings.package_run_batch;
        let outcome = (|| -> anyhow::Result<bool> {
            host.verify_binding(&layout.active_release()?)?;
            let overview = host.http("GET", "/v2/runtime-packages", None)?;
            if still_to_move(&overview, &failed).next().is_none() {
                return Ok(true);
            }
            if !overview["activeRun"].is_null() {
                return Ok(false);
            }
            let batch = next_batch(&overview, batch_size, &failed);
            if batch.is_empty() {
                return Ok(false);
            }
            let run = host.package_run_finished(json!({ "agentIds": batch }))?;
            let id = run.as_ref().and_then(|run| run["runId"].as_str().map(str::to_string));
            if let Some(run) = &run {
                let before = failed.len();
                failed.extend(failed_items(run));
                if failed.len() > before {
                    eprintln!("cutex upgrade: package follow-up: {} agent(s) failed and are not retried", failed.len() - before);
                }
            }
            let _ = State::update(layout, |state| {
                if let Some(f) = state.follow_up.as_mut().filter(|f| f.upgrade_run_id == upgrade_run_id) {
                    f.last_batch_at = Some(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
                    f.package_run_ids.extend(id);
                }
            });
            Ok(false)
        })();
        match outcome {
            Ok(true) => {
                let _ = State::update(layout, |state| {
                    if let Some(f) = state.follow_up.as_mut().filter(|f| f.upgrade_run_id == upgrade_run_id) {
                        f.done = true;
                    }
                });
                return;
            }
            Ok(false) => {}
            Err(error) => {
                eprintln!("cutex upgrade: package follow-up: {error:#}");
                if error.is::<super::runner::UncertainRequest>() { return; }
            }
        }
        std::thread::sleep(FOLLOW_UP_POLL);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_requires_the_same_unswitched_run_and_source() {
        use super::super::manifest::Mode;
        use super::super::state::{PackageRun, Phase, RunKind};
        for kind in [RunKind::Apply, RunKind::Rollback] {
            let mut run = Run::new(
                kind,
                "r1",
                "r2",
                Mode::Full,
                MigrationClass::ReloadSafe,
                60,
                PackageRun::None,
            );
            run.enter(Phase::Stopping, None);
            let id = run.run_id.clone();
            let attempt = |before: &Run| {
                let mut run = before.clone();
                run.fail(Phase::RollingBack, "continuity_failed", "inventory changed");
                run
            };
            let check = |before: &Run| verify_recovery_plan(&attempt(before), &id, "r1", "r1");
            assert!(check(&run).is_ok());
            assert!(verify_recovery_plan(&attempt(&run), "other", "r1", "r1").is_err());
            assert!(verify_recovery_plan(&attempt(&run), &id, "r1", "r2")
                .unwrap_err()
                .is::<super::super::runner::UnverifiedOriginalStop>());
            assert!(check(&attempt(&run)).is_err());
            run.enter(Phase::BackingUp, None);
            assert!(check(&run).is_ok());
            run.enter(Phase::Swapping, None);
            assert_eq!(check(&run).is_ok(), kind == RunKind::Apply);
            run.enter(Phase::Starting, None);
            assert!(check(&run).is_err());
            run.enter(Phase::Stopping, None);
            assert!(check(&run).is_err());
        }
    }

    #[test]
    fn r295_boundary_refuses_integration_before_the_runner_stops_services() {
        use super::super::manifest::{MigrationClass, Mode};
        use super::super::runner::{self, fake::FakeHost, Plan};
        use super::super::state::{PackageRun, Phase, RunKind};
        for target in ["r295", "0.2.5"] {
            let root = std::env::temp_dir().join(format!("integration-rollback-{}", uuid::Uuid::new_v4()));
            let home = root.join("home");
            let store = crate::services::store::ServiceStore::new(home.join("services"), "fixture");
            let request = serde_json::from_value(json!({
                "slug":"owner-feed", "runtime":"integration", "lifetime":"persistent"
            })).unwrap();
            store.register(request, &crate::services::store::Caller::Owner).unwrap();
            let before = std::fs::read(store.registry_path()).unwrap();
            let real = RealHost { layout: Layout::at(root.join("base")), home,
                base_url: "http://127.0.0.1:1".into(), token: String::new(), service_manager: "unused".into(),
                transaction: RefCell::new(None), switching: None, fingerprint: RefCell::new(None), fence: RefCell::new(None),
            instance_id: "ci-synthetic".into(), cancel_marker: root.join("cancel") };
            let mut host = FakeHost::new("r296");
            host.rollback_guard = Some(Box::new(move |target| real.rollback_prep(target, &[]).map(|_| ())));
            let plan = Plan { to_release: target.into(), to_commit: None, mode: Mode::Full,
                class: MigrationClass::RollbackSafe, migrations: Vec::new(),
                capabilities_added: Vec::new(), capabilities_removed: Vec::new(),
                package_run: PackageRun::After, max_wait: Duration::from_secs(1), ready_timeout: Duration::from_secs(1),
                run_dir: root.join("run"), selection_backup: None };
            let mut run = runner::new_run(RunKind::Rollback, "r296", &plan);
            runner::rollback(&mut run, &plan, &host).unwrap();
            assert_eq!(run.phase, Phase::Failed);
            let error = run.error.unwrap();
            assert_eq!(error.code, "rollback_hazard");
            assert!(error.message.contains("owner-feed") && error.message.contains("integration"), "{error:?}");
            let steps = host.steps();
            assert!(steps.iter().any(|step| step == "rollback_prep"));
            assert!(steps.iter().all(|step| !matches!(step.as_str(), "stop" | "backup" | "activate_old")));
            assert_eq!(std::fs::read(store.registry_path()).unwrap(), before);
            assert!(!root.join("base").exists());
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn worker_rollback_is_refused_by_production_pre_stop_check() {
        let root = std::env::temp_dir().join(format!("worker-rollback-pre-stop-{}", uuid::Uuid::new_v4()));
        let home = root.join("home");
        let store = crate::services::store::ServiceStore::new(home.join("services"), "fixture")
            .with_port_probe(|_| panic!("worker cannot allocate a port"));
        let request = serde_json::from_value(json!({
            "slug":"background", "runtime":"worker", "command":["unused-fixture"], "lifetime":"persistent"
        })).unwrap();
        store.register(request, &crate::services::store::Caller::Owner).unwrap();
        let before = std::fs::read(store.registry_path()).unwrap();
        let real = RealHost { layout: Layout::at(root.join("base")), home,
            base_url: "http://127.0.0.1:1".into(), token: String::new(), service_manager: "unused".into(),
            transaction: RefCell::new(None), switching: None, fingerprint: RefCell::new(None), fence: RefCell::new(None),
            instance_id: "ci-synthetic".into(), cancel_marker: root.join("cancel") };
        let error = real.rollback_prep("0.2.0", &[]).unwrap_err();
        assert!(error.to_string().contains("worker services"), "{error:#}");
        assert_eq!(std::fs::read(store.registry_path()).unwrap(), before);
        assert!(!root.join("base").exists(), "preflight must not create a run backup");
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn synthetic_failed_future_upgrade_rolls_back_through_production_store_preparation() {
        use super::super::runner::{self, fake::FakeHost, Plan};
        use super::super::manifest::Mode;
        use super::super::state::{PackageRun, Phase, RunKind};
        let root = std::env::temp_dir().join(format!("same-format-rollback-{}", uuid::Uuid::new_v4()));
        let home = root.join("home");
        let asks = crate::asks::store::AskStore::at_runtime(home.join("runtime"));
        asks.with_state(|state| { state.wait_cancel.insert("cutex.retained".into(), 7); }).unwrap();
        let database = home.join("runtime/management-v2").join(crate::management::v2::hot_store::DATABASE_FILE);
        let before = std::fs::read(&database).unwrap();
        let real = RealHost { layout: Layout::at(root.join("base")), home: home.clone(),
            base_url: "http://127.0.0.1:1".into(), token: String::new(), service_manager: "unused".into(),
            transaction: RefCell::new(None), switching: None, fingerprint: RefCell::new(None), fence: RefCell::new(None),
            instance_id: "ci-synthetic".into(), cancel_marker: root.join("cancel") };
        let mut host = FakeHost::new("0.2.0");
        host.fail_once.borrow_mut().insert("wait_ready");
        // Only service/API observations are simulated. The rollback preparation
        // is the production RealHost -> older_stores path over actual SQLite.
        host.prepare_stores = Some(Box::new(move |displaced, target| {
            assert_eq!(target, "0.2.0");
            real.prepare_older_stores(displaced, target)
        }));
        let plan = Plan { to_release: "999.0.0".into(), to_commit: None, mode: Mode::Full,
            class: MigrationClass::RollbackSafe, migrations: Vec::new(),
            capabilities_added: Vec::new(), capabilities_removed: Vec::new(),
            package_run: PackageRun::After, max_wait: Duration::from_secs(1), ready_timeout: Duration::from_secs(1),
            run_dir: root.join("run"), selection_backup: None };
        let mut run = runner::new_run(RunKind::Apply, "0.2.0", &plan);
        runner::apply(&mut run, &plan, &host).unwrap();
        assert_eq!(run.phase, Phase::RolledBack, "{:?}", run.needs_owner);
        assert_eq!(run.error.as_ref().unwrap().code, "not_ready");
        assert_eq!(*host.running.borrow(), "0.2.0");
        assert!(host.phases().contains(&Phase::RollingBack));
        let steps = host.steps();
        assert_eq!(steps.iter().filter(|s| *s == "wait_ready").count(), 2, "new daemon fails once; old daemon becomes ready");
        let prepare = steps.iter().position(|s| s == "prepare_older_stores").unwrap();
        assert!(steps[..prepare].iter().any(|s| s == "stop"));
        assert!(steps[prepare + 1..].iter().any(|s| s == "activate_old"));
        assert_eq!(std::fs::read(&database).unwrap(), before);
        assert!(!home.join("runtime/asks/asks-v1.json").exists(), "no legacy export");
        assert!(!plan.run_dir.join("displaced").exists());
        assert_eq!(asks.snapshot().unwrap().wait_cancel["cutex.retained"], 7);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn management_identity_is_persistent_and_consistent_across_reads() {
        let root = std::env::temp_dir().join(format!("runner-instance-{}", uuid::Uuid::new_v4()));
        assert!(persisted_instance(&root).is_err());
        assert!(!root.exists());
        std::fs::create_dir(&root).unwrap();
        let path = root.join("instance-id");
        std::fs::write(&path, "invalid").unwrap();
        assert!(persisted_instance(&root).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "invalid");
        std::fs::write(&path, "ci-selected\n").unwrap();
        let id = persisted_instance(&root).unwrap();
        let host = json!({"instanceId":id, "cutexBuild":{"release":"0.3.0"},
                         "serviceManager":{"kind":"systemd","managedInstall":true}});
        let mut caps = json!({"instanceId":id,"cutexBuild":host["cutexBuild"],"featureList":[]});
        check_endpoint(&id, "systemd", &host, &caps).unwrap();
        assert!(check_endpoint("ci-other", "systemd", &host, &caps).is_err());
        assert!(check_endpoint(&id, "runtime-host", &host, &caps).is_err());
        caps["cutexBuild"]["release"] = json!("0.3.1");
        assert!(check_endpoint(&id, "systemd", &host, &caps).is_err());
        caps["instanceId"] = json!("ci-other");
        caps["cutexBuild"] = host["cutexBuild"].clone();
        assert!(check_endpoint(&id, "systemd", &host, &caps).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn busy_rule_matches_runtime_packages() {
        let idle = json!({"cutexSessionId": "cutex.a", "runtime": {"status": "online", "threadStatus": {"type": "idle"}}});
        assert!(session_busy(&idle).is_none());
        assert!(session_online(&idle));
        let pending = json!({"runtime":{"status":"online","pendingServerRequests":[{}]}});
        assert_eq!(session_busy(&pending).unwrap().reason, "pendingServerRequest");
        let turn = json!({"cutexSessionId": "cutex.b", "displayName": "B", "runtime": {"status": "online", "activeTurnId": "t1"}});
        let busy = session_busy(&turn).unwrap();
        assert_eq!((busy.reason.as_str(), busy.name.as_deref()), ("activeTurn", Some("B")));
        let active = json!({"cutexSessionId": "cutex.c", "runtime": {"status": "online", "threadStatus": "active"}});
        assert_eq!(session_busy(&active).unwrap().reason, "threadActive");
        let offline = json!({"cutexSessionId": "cutex.d", "runtime": {"status": "offline", "threadStatus": "active"}});
        assert!(session_busy(&offline).is_none() && !session_online(&offline));
    }

    #[test]
    fn batches_take_idle_agents_only() {
        let overview = json!({"agents": [
            {"cutexSessionId": "cutex.a", "busy": false},
            {"cutexSessionId": "cutex.b", "busy": true},
            {"cutexSessionId": "cutex.c", "busy": false},
            {"cutexSessionId": "cutex.d", "busy": false},
        ]});
        let none = BTreeSet::new();
        assert_eq!(next_batch(&overview, 2, &none), vec!["cutex.a", "cutex.c"]);
        assert_eq!(next_batch(&json!({}), 2, &none), Vec::<String>::new());
    }

    #[test]
    fn follow_up_batches_skip_agents_that_failed_earlier_in_it() {
        let overview = json!({"agents": [
            {"cutexSessionId": "cutex.a", "busy": false},
            {"cutexSessionId": "cutex.b", "busy": false},
            {"cutexSessionId": "cutex.c", "busy": true},
        ]});
        let run = json!({"runId": "rpu-1", "items": [
            {"cutexSessionId": "cutex.a", "state": "failed"},
            {"cutexSessionId": "cutex.x", "state": "moved"},
            {"cutexSessionId": "cutex.y", "state": "skipped"},
        ]});
        let failed = failed_items(&run).collect::<BTreeSet<_>>();
        assert_eq!(failed, BTreeSet::from(["cutex.a".to_string()]));
        assert_eq!(next_batch(&overview, 5, &failed), vec!["cutex.b"]);
        // Only failed agents left (busy ones still count): the follow-up is done once those are gone too.
        assert_eq!(still_to_move(&overview, &failed).count(), 2);
        let only_failed = json!({"agents": [{"cutexSessionId": "cutex.a", "busy": false}]});
        assert_eq!(still_to_move(&only_failed, &failed).count(), 0);
        assert!(next_batch(&only_failed, 5, &failed).is_empty());
    }
}
