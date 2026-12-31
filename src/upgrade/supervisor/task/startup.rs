//! The upgrade runner holds the operation lease. Keep one immutable Windows
//! receipt under the same per-run startup store as the Unix controllers. A
//! rollback or retry must not capture the disabled intermediate state.
use super::*;
use crate::config::identity::Root;
use crate::store::upgrade::{receipt, STARTUP_BYTES};
use crate::upgrade::state::{Phase, State};
use crate::upgrade::supervisor::running_checked;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Saved {
    schema: String,
    run: String,
    from: String,
    to: String,
    install: Root,
    task: String,
    sid: String,
    definition: String,
    enabled: bool,
    running: bool,
}

impl Saved {
    fn read(layout: &Layout, task: &Observation, capture: bool) -> Result<Self> {
        regular(&layout.upgrade_dir(), true)?;
        regular(&layout.state_path(), false)?;
        let run = State::try_load(layout)?.run.context("missing supervisor upgrade run")?;
        ensure!(!run.phase.terminal(), "no active supervisor upgrade");
        let record = layout.read_install()?;
        ensure!(
            record.active_release == run.from_release || record.active_release == run.to_release,
            "supervisor release outside upgrade"
        );
        regular(&layout.runs_dir(), true)?;
        let dir = layout.run_dir(&run.run_id);
        regular(&dir, true)?;
        let path = dir.join("service-startup.json");
        let mut expected = Self {
            schema: "cutex/windows-service-startup/v1".into(),
            run: run.run_id,
            from: run.from_release,
            to: run.to_release,
            install: Root::open(&layout.base)?,
            task: task.name.clone(),
            sid: task.sid.clone(),
            definition: task.definition.clone(),
            enabled: task.enabled,
            running: task.running || running_checked(layout)?,
        };
        let publish =
            capture && matches!(fs::symlink_metadata(&path), Err(e) if e.kind() == std::io::ErrorKind::NotFound);
        if publish {
            ensure!(
                run.phase == Phase::Stopping && record.active_release == expected.from,
                "cannot reconstruct prior login authorization after switch"
            );
            crate::upgrade::service_identity::publish_new(&path, &serde_json::to_string(&expected)?)?;
        }
        regular(&path, false)?;
        let saved: Self = receipt(&path, STARTUP_BYTES)?;
        if !publish {
            expected.enabled = saved.enabled;
            expected.running = saved.running;
        }
        ensure!(
            saved == expected,
            "startup receipt belongs to another run, installation or task"
        );
        Ok(saved)
    }

    fn recheck(&self, layout: &Layout, exec: &dyn Exec) -> Result<Observation> {
        let current = verify(layout, &self.task, exec)?;
        ensure!(
            Self::read(layout, &current, false)? == *self,
            "supervisor startup receipt changed"
        );
        Ok(current)
    }

    fn restore_login(&self, layout: &Layout, exec: &dyn Exec) -> Result<()> {
        let task = self.recheck(layout, exec)?;
        if self.enabled {
            enable_and_start(layout, task, exec, false)?;
        } else {
            ensure!(!task.enabled, "unexpected login authorization during withdrawal");
        }
        Ok(())
    }
}

#[cfg(windows)]
pub(in crate::upgrade) fn verify_resume(layout: &Layout, name: &str, exec: &dyn Exec) -> Result<()> {
    let task = verify(layout, name, exec)?;
    let saved = Saved::read(layout, &task, false)?;
    ensure!(
        (saved.enabled || !task.enabled) && (saved.running || (!task.running && !running_checked(layout)?)),
        "unexpected supervisor authorization or startup"
    );
    Ok(())
}

#[cfg(windows)]
pub(in crate::upgrade) fn verify_withdrawal(layout: &Layout, task: &Observation) -> Result<()> {
    Saved::read(layout, task, false)?;
    ensure!(
        !task.enabled && !task.running && !running_checked(layout)?,
        "supervisor restarted or regained login authorization"
    );
    require_children_stopped(layout)
}

/// Only restore the authorization we withdrew. Never launch a second process
/// after a timeout or take over a task changed during the stop.
pub fn restore_after_failed_stop(layout: &Layout, name: &str, exec: &dyn Exec) -> Result<()> {
    let task = verify(layout, name, exec)?;
    Saved::read(layout, &task, false)?.restore_login(layout, exec)
}

#[cfg_attr(not(any(windows, test)), allow(dead_code))]
pub(in crate::upgrade) struct LoginRestore(Saved);

#[cfg(any(windows, test))]
impl LoginRestore {
    pub(in crate::upgrade) fn restore(&self, layout: &Layout, exec: &dyn Exec) -> Result<()> {
        // Recheck against the immutable pre-stop receipt, including its
        // original enabled flag, before issuing an enable without a run.
        self.0.restore_login(layout, exec)
    }
}

pub fn stop_for_upgrade(layout: &Layout, name: &str, exec: &dyn Exec, timeout: Duration) -> Result<()> {
    stop_with_receipt(layout, name, exec, timeout).map(drop)
}

pub(in crate::upgrade) fn stop_with_receipt(
    layout: &Layout,
    name: &str,
    exec: &dyn Exec,
    timeout: Duration,
) -> Result<Option<LoginRestore>> {
    let observed = verify(layout, name, exec)?;
    let saved = Saved::read(layout, &observed, true)?;
    let task = saved.recheck(layout, exec)?;
    ensure!(
        saved.running || (!task.running && !running_checked(layout)?),
        "unexpected supervisor startup"
    );
    // A disabled but manually running supervisor cannot be relaunched by
    // Task Scheduler without granting a login right the owner did not give.
    ensure!(
        saved.enabled || (!saved.running && !task.enabled),
        "cannot withdraw a manually running disabled supervisor"
    );
    verify_before_disable(layout)?;
    // Task Scheduler may commit the disable even if its reply is lost.
    if let Err(stop) = disable_and_await_shutdown(layout, &task, exec, timeout) {
        if let Err(restore) = saved.restore_login(layout, exec) {
            return Err(stop.context(format!("could not restore prior supervisor login state: {restore:#}")));
        }
        return Err(stop);
    }
    Ok(task.enabled.then_some(LoginRestore(saved)))
}

/// The caller waits for a live supervisor only if one was running before
/// withdrawal. Explicit human Start and first install have separate authority.
pub fn start_for_upgrade(layout: &Layout, name: &str, exec: &dyn Exec) -> Result<bool> {
    let observed = verify(layout, name, exec)?;
    let saved = Saved::read(layout, &observed, false)?;
    let task = saved.recheck(layout, exec)?;
    ensure!(
        saved.running || (!task.running && !running_checked(layout)?),
        "unexpected supervisor startup"
    );
    if !saved.enabled {
        ensure!(
            !saved.running && !task.enabled,
            "cannot enable an originally disabled supervisor"
        );
        return Ok(false);
    }
    enable_and_start(layout, task, exec, saved.running)?;
    Ok(saved.running)
}
