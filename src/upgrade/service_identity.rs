//! Read-only service discovery. Neither the executable name, the manager
//! environment nor a marker on its own is a capability to control services.
//! The binding to the instance and its online API is checked by the caller
//! under the operation lease. Never initialize a data directory here.
use std::{
    fs, io,
    path::{Path, PathBuf},
};

use anyhow::{ensure, Context, Result};

use super::program_pair::ProgramPair;
use super::{
    launchd,
    layout::{self, InstallRecord, Layout},
    service::{self, Exec, ServiceControl, ServiceNames},
    service_manager,
};

#[path = "service_identity/manager.rs"]
mod manager;
#[path = "service_identity/startup.rs"]
mod startup;
pub(super) use startup::{LoginRestore, Withdrawal};
#[cfg(test)]
#[path = "service_identity/tests.rs"]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Stamp {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    size: u64,
    modified: std::time::SystemTime,
}

fn metadata(path: &Path) -> Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("inspect {}", path.display())),
    }
}

fn stamp(path: &Path, directory: bool) -> Result<Stamp> {
    let m = metadata(path)?.with_context(|| format!("missing {}", path.display()))?;
    ensure!(
        if directory { m.is_dir() } else { m.is_file() },
        "linked or unexpected service path {}",
        path.display()
    );
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;
    #[cfg(unix)]
    {
        ensure!(
            crate::config::identity::private_write_path_ok(path, &m),
            "wrong owner or writable by others: {}",
            path.display()
        );
        if !directory {
            ensure!(m.nlink() == 1, "multiple links to {}", path.display());
        }
    }
    Ok(Stamp {
        #[cfg(unix)]
        dev: m.dev(),
        #[cfg(unix)]
        ino: m.ino(),
        size: if directory { 0 } else { m.len() },
        modified: if directory {
            std::time::UNIX_EPOCH
        } else {
            m.modified()?
        },
    })
}

pub(super) fn read_record(layout: &Layout) -> Result<Option<InstallRecord>> {
    if metadata(&layout.base)?.is_some() {
        stamp(&layout.base, true)?;
    }
    if metadata(&layout.install_record_path())?.is_none() {
        return Ok(None);
    }
    stamp(&layout.install_record_path(), false)?;
    let record = layout.read_install()?;
    ensure!(
        record.os == std::env::consts::OS
            && matches!(
                (record.os.as_str(), record.service_manager.as_str()),
                ("linux", service_manager::SYSTEMD)
                    | ("macos", service_manager::LAUNCHD)
                    | ("windows", service_manager::SUPERVISOR)
            ),
        "recorded service controller does not match this platform"
    );
    ServiceNames::checked(&record)?;
    Ok(Some(record))
}

pub(super) fn default_dir() -> Result<PathBuf> {
    if cfg!(target_os = "macos") {
        launchd::default_agents_dir()
    } else {
        service::default_unit_dir()
    }
    .context("no user service directory")
}

pub(super) fn recorded_dir(record: &InstallRecord) -> Result<PathBuf> {
    let dir = match record.unit_dir.as_deref() {
        Some(path) => PathBuf::from(path),
        None => default_dir()?,
    };
    ensure!(
        dir.is_absolute()
            && !dir
                .components()
                .any(|c| c == std::path::Component::ParentDir),
        "invalid service directory"
    );
    Ok(dir)
}

pub(super) fn path_for(dir: &Path, unit: &str) -> PathBuf {
    if cfg!(target_os = "macos") {
        dir.join(launchd::plist_file_name(&launchd::label_for_unit(unit)))
    } else {
        dir.join(unit)
    }
}

fn units(names: &ServiceNames) -> [&str; 2] {
    [&names.bus_unit, &names.management_unit]
}

fn other_family(names: &ServiceNames) -> Option<ServiceNames> {
    if names == &ServiceNames::default() {
        Some(ServiceNames::fresh())
    } else if names == &ServiceNames::fresh() {
        Some(ServiceNames::default())
    } else {
        None
    } // A validated debug drill is isolated from production names.
}

fn absent(dir: &Path, names: &[&str], query: bool, exec: &dyn Exec) -> Result<()> {
    for &unit in names {
        let path = path_for(dir, unit);
        ensure!(
            metadata(&path)?.is_none(),
            "{} exists and was not written by this installation",
            path.display()
        );
    }
    if query {
        manager::absent(names, exec)?;
    }
    Ok(())
}

pub(super) fn check_vacant(
    dir: &Path,
    names: &ServiceNames,
    query: bool,
    exec: &dyn Exec,
) -> Result<()> {
    if metadata(dir)?.is_some() {
        stamp(dir, true)?;
    }
    // One manager snapshot per discovery round. Never reuse it across the
    // identity lock, and check both families against the very same listing.
    let other = other_family(names);
    let mut all = units(names).to_vec();
    if let Some(other) = &other {
        all.extend(units(other));
    }
    absent(dir, &all, query, exec)
}

/// Exclude both service families even when the candidate base does not exist.
pub fn verify_absent(layout: &Layout, exec: &dyn Exec) -> Result<()> {
    ensure!(
        read_record(layout)?.is_none(),
        "existing installation must retain its registered services"
    );
    #[cfg(windows)]
    {
        ensure!(
            super::supervisor::task::inspect(exec)?.is_empty(),
            "existing supervisor task"
        );
        return Ok(());
    }
    #[cfg(not(windows))]
    check_vacant(&default_dir()?, &ServiceNames::for_install()?, true, exec)
}

#[derive(Clone, PartialEq, Eq)]
pub struct Observation {
    pub name: String,
    pub enabled: bool,
    pub running: bool,
    runtime: bool,
    loaded_job: bool,
    identity: Option<(u32, String)>,
}

#[derive(Clone, PartialEq)]
pub struct OwnedGroup {
    layout: Layout,
    record: InstallRecord,
    names: ServiceNames,
    dir: PathBuf,
    files: Vec<Stamp>,
    observations: Vec<Observation>,
    // Changes are permitted only at the stopped upgrade boundary.
    pending: Vec<(PathBuf, String)>,
}

impl OwnedGroup {
    pub fn names(&self) -> &ServiceNames {
        &self.names
    }
    pub fn observations(&self) -> &[Observation] {
        &self.observations
    }
    pub fn running(&self) -> bool {
        self.observations.iter().any(|item| item.running)
    }

    #[cfg(unix)]
    pub(super) fn needs_rebind(&self) -> bool {
        !self.pending.is_empty()
    }

    fn same_definition(&self, other: &Self) -> bool {
        self.layout == other.layout
            && self.record == other.record
            && self.names == other.names
            && self.files == other.files
            && self.dir == other.dir
    }
}

fn legacy_template(text: &str, mac: bool) -> String {
    // The old generator emitted exactly the same ordered template without
    // the new environment keys. Keep comments and every other line exact.
    let mut result = String::new();
    let mut skip_value = false;
    for line in text.split_inclusive('\n') {
        if skip_value {
            skip_value = false;
            continue;
        }
        if mac && line.trim_start().starts_with("<key>TETHYS_UNE_") {
            skip_value = true;
        } else if !line.starts_with("Environment=TETHYS_UNE_")
            && !line.starts_with("Environment=\"TETHYS_UNE_")
        {
            result.push_str(line);
        }
    }
    result
}

fn expected(
    layout: &Layout,
    names: &ServiceNames,
    home: Option<&Path>,
    bus: bool,
    mac: bool,
) -> String {
    if mac {
        if bus {
            launchd::bus_agent(&layout.base, names, home).plist()
        } else {
            launchd::management_agent(&layout.base, names, home).plist()
        }
    } else if bus {
        service::bus_unit_with(&layout.base, home)
    } else {
        service::management_unit_with(&layout.base, &names.bus_unit, home)
    }
}

// An inherited new HOME would otherwise override a legacy unit's empty
// CUTEX_HOME. Mark only the two exact older variants, so rollback can restore
// the old template without saving raw environment or command text.
fn adopted(template: String, mac: bool, had_home: bool) -> String {
    let variant = if had_home {
        "explicit-home"
    } else {
        "implicit-home"
    };
    let (marker, comment) = if mac {
        (
            launchd::PLIST_MARKER,
            format!("<!-- TethysUNE Core predecessor: {variant} -->"),
        )
    } else {
        (
            service::UNIT_MARKER,
            format!("# TethysUNE Core predecessor: {variant}"),
        )
    };
    template.replacen(marker, &format!("{marker}\n{comment}"), 1)
}

fn aliases_required(release: &str) -> bool {
    // 0.3.0 and 0.3.1 already generate the new service template (`TETHYS_UNE_HOME`).
    matches!(release, "0.3.0" | "v0.3.0" | "0.3.1" | "v0.3.1")
        || ProgramPair::for_release(release).is_ok_and(ProgramPair::is_renamed)
}

struct Definition<'a> {
    layout: &'a Layout,
    names: &'a ServiceNames,
    home: &'a Path,
    bus: bool,
    mac: bool,
}

impl Definition<'_> {
    fn rebind<'a>(
        &self,
        text: &str,
        active: &'a str,
        previous: Option<&'a str>,
        transition: bool,
        record: &InstallRecord,
    ) -> Result<(&'a str, Option<String>, PathBuf)> {
        let mut program = active;
        let canonical = rewrite_command(text, self.layout, active, layout::CUTEX_EXE, self.mac)
            .or_else(|| {
                program = previous?;
                rewrite_command(text, self.layout, program, layout::CUTEX_EXE, self.mac)
            })
            .context("wrong service command")?;
        let (selected, home) = self.select_home(&canonical, transition, record)?;
        let replacement = if program != active || selected != canonical {
            Some(
                rewrite_command(&selected, self.layout, layout::CUTEX_EXE, active, self.mac)
                    .context("unrecognized service command")?,
            )
        } else {
            None
        };
        Ok((program, replacement, home))
    }

    fn select_home(
        &self,
        text: &str,
        transition: bool,
        record: &InstallRecord,
    ) -> Result<(String, PathBuf)> {
        if let Some(selected) = self.select(text, transition, record) {
            return Ok((selected, self.home.to_owned()));
        }
        // Older installers could write an absolute default slot. Never parse
        // an arbitrary path from the file. Recreate only whole known templates
        // and prove the matched slot still names the selected default root.
        if self.home.as_os_str().is_empty() {
            use crate::config::{identity as roots, paths};
            let user = paths::home_dir().context("missing OS user home")?;
            for slot in [roots::LEGACY_DATA_NAME, roots::DATA_NAME] {
                let path = user.join(slot);
                let candidate = Definition { home: &path, ..*self };
                if let Some(selected) = candidate.select(text, transition, record) {
                    ensure!(
                        service::instance_home(Some(&path))?.as_os_str().is_empty(),
                        "independent service home"
                    );
                    return Ok((selected, path));
                }
            }
        }
        anyhow::bail!("unexpected service template")
    }

    /// Accept only a complete generated template. A predecessor hint cannot
    /// legitimize an edited command, other environment or additional action.
    fn select(&self, text: &str, transition: bool, record: &InstallRecord) -> Option<String> {
        let current = expected(self.layout, self.names, Some(self.home), self.bus, self.mac);
        if text == current {
            return Some(current);
        }
        if self.names == &ServiceNames::fresh() {
            return None;
        }
        let upgrade = transition && aliases_required(&record.active_release);
        let rollback = transition
            && !aliases_required(&record.active_release)
            && record
                .previous_release
                .as_deref()
                .is_some_and(aliases_required);
        for had_home in [true, false] {
            if !had_home && !self.home.as_os_str().is_empty() {
                continue;
            }
            let migrated = adopted(current.clone(), self.mac, had_home);
            let old = legacy_template(
                &expected(
                    self.layout,
                    self.names,
                    had_home.then_some(self.home),
                    self.bus,
                    self.mac,
                ),
                self.mac,
            );
            if text == migrated {
                return Some(if rollback { old } else { migrated });
            }
            if text == old
                || (self.bus && !self.mac && text == old.replace(service::BUS_KEEP_CHILDREN, ""))
            {
                return Some(if upgrade { migrated } else { text.to_string() });
            }
        }
        None
    }
}

fn validate_selection(layout: &Layout, record: &InstallRecord) -> Result<Vec<Stamp>> {
    let release = &record.active_release;
    layout::ensure_label(release, "active release")?;
    let target =
        fs::read_link(layout.current_link()).context("missing managed current selector")?;
    ensure!(
        target == Path::new("releases").join(release) || target == layout.release_dir(release),
        "current selector does not match recorded active release"
    );
    let mut files = vec![
        stamp(&layout.base, true)?,
        stamp(&layout.install_record_path(), false)?,
        stamp(&layout.releases_dir(), true)?,
        stamp(&layout.release_dir(release), true)?,
    ];
    let pair = ProgramPair::for_release(release)?;
    pair.verify(&layout.release_dir(release))?;
    for name in pair.names() {
        files.push(stamp(&layout.release_dir(release).join(name), false)?);
    }
    Ok(files)
}

/// Collect only machine-service evidence. The caller has already selected
/// this physical installation. A missing half of a pair is not a fresh install.
pub fn verify(layout: &Layout, exec: &dyn Exec) -> Result<OwnedGroup> {
    inspect(layout, exec, false)
}

// Replace only the token in ExecStart or the first ProgramArguments entry.
// Legacy comments, markers, disabled state, environment and labels survive
// forward and reverse transitions byte-for-byte.
fn rewrite_command(text: &str, layout: &Layout, from: &str, to: &str, mac: bool) -> Option<String> {
    let prefix = |name: &str| {
        let path = layout.current_link().join(name);
        if mac {
            format!(
                "  <array>\n    <string>{}</string>\n",
                launchd::xml_escape(&path.to_string_lossy())
            )
        } else {
            format!(
                "\nExecStart={} ",
                service::systemd_quote(&path.to_string_lossy())
            )
        }
    };
    let old = prefix(from);
    (text.matches(&old).count() == 1).then(|| text.replacen(&old, &prefix(to), 1))
}

fn inspect(layout: &Layout, exec: &dyn Exec, transition: bool) -> Result<OwnedGroup> {
    inspect_units(layout, exec, transition, None)
}

// Only a withdrawal authenticated by the upgrade journal may reconcile a
// failed reload. Normal discovery and control never accept a cached command.
fn inspect_units(
    layout: &Layout,
    exec: &dyn Exec,
    transition: bool,
    mut stale: Option<&mut bool>,
) -> Result<OwnedGroup> {
    let record = read_record(layout)?.context("missing install record for service control")?;
    let names = ServiceNames::checked(&record)?;
    let mut observations = Vec::new();
    #[cfg(windows)]
    {
        let task = super::supervisor::task::verify(layout, &names.task_name, exec)?;
        if transition {
            super::supervisor::task::verify_withdrawal(layout, &task)?;
        }
        observations.push(Observation {
            name: task.name,
            enabled: task.enabled,
            running: task.running,
            runtime: false,
            loaded_job: false,
            identity: Some((0, task.sid)),
        });
        let files = vec![
            stamp(&layout.base, true)?,
            stamp(&layout.install_record_path(), false)?,
            stamp(&layout.service_executable(), false)?,
        ];
        return Ok(OwnedGroup {
            layout: layout.clone(),
            record,
            names,
            dir: layout.bin_dir(),
            pending: Vec::new(),
            files,
            observations,
        });
    }
    #[cfg(not(windows))]
    {
        let mut files = validate_selection(layout, &record)?;
        let mut pending = Vec::new();
        let active = ProgramPair::for_release(&record.active_release)?.main_name();
        let previous = if transition {
            record
                .previous_release
                .as_deref()
                .map(ProgramPair::for_release)
                .transpose()?
                .map(|p| p.main_name())
        } else {
            None
        };
        let dir = recorded_dir(&record)?;
        files.push(stamp(&dir, true)?);
        let query = dir == default_dir()?;
        if let Some(other) = other_family(&names) {
            absent(&dir, &units(&other), query, exec)?;
        }
        let home = service::instance_home(None)?;
        let mut pair_home = None;
        let mac = cfg!(target_os = "macos");
        for (i, name) in units(&names).into_iter().enumerate() {
            let path = path_for(&dir, name);
            let before = stamp(&path, false)?;
            ensure!(
                before.size <= 1024 * 1024,
                "oversized service file {}",
                path.display()
            );
            let text = fs::read_to_string(&path)?;
            let definition = Definition {
                layout,
                names: &names,
                home: &home,
                bus: i == 0,
                mac,
            };
            let (program, replacement, matched_home) = definition
                .rebind(&text, active, previous, transition, &record)
                .with_context(|| {
                    format!(
                        "service definition differs from the managed installation: {}",
                        path.display()
                    )
                })?;
            if let Some(first) = &pair_home {
                ensure!(first == &matched_home, "different service homes");
            } else {
                pair_home = Some(matched_home.clone());
            }
            if let Some(replacement) = replacement {
                pending.push((path.clone(), replacement));
            }
            let observation = if query {
                let cached = previous
                    .filter(|old| !mac && program == active && *old != active)
                    .and_then(|old| {
                        stale
                            .as_deref_mut()
                            .map(|flag| (layout.current_link().join(old), flag))
                    });
                manager::observe(
                    &layout.current_link().join(program),
                    &path,
                    name,
                    &names.bus_unit,
                    (&text, &matched_home),
                    exec,
                    cached,
                )?
            } else {
                Observation {
                    name: name.into(),
                    enabled: false,
                    running: false,
                    runtime: false,
                    loaded_job: false,
                    identity: None,
                }
            };
            ensure!(
                before == stamp(&path, false)?,
                "service changed while inspecting {}",
                path.display()
            );
            files.push(before);
            observations.push(observation);
        }
        ensure!(
            files[..6] == validate_selection(layout, &record)? && layout.read_install()? == record,
            "program selection changed during service inspection"
        );
        Ok(OwnedGroup {
            layout: layout.clone(),
            record,
            names,
            dir,
            files,
            observations,
            pending,
        })
    }
}

pub fn recheck(group: &OwnedGroup, exec: &dyn Exec) -> Result<()> {
    ensure!(
        *group == verify(&group.layout, exec)?,
        "service ownership or process changed"
    );
    Ok(())
}

/// Restrict only the directories created by this install. Never chmod an
/// existing service directory or a user's shared configuration ancestors.
pub(super) fn create_service_dir(path: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.recursive(true).create(path)?;
    #[cfg(unix)]
    stamp(path, true)?;
    Ok(())
}

/// Publish without replacing a file registered between preflight and install.
pub(super) fn publish_new(path: &Path, text: &str) -> Result<()> {
    let dir = path.parent().context("invalid service path")?;
    stamp(dir, true)?;
    let temp = dir.join(format!(".service-{}", uuid::Uuid::new_v4().simple()));
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temp)?;
    let result = (|| -> Result<()> {
        use std::io::Write;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        fs::hard_link(&temp, path)
            .with_context(|| format!("could not claim service file {}", path.display()))?;
        Ok(())
    })();
    drop(file);
    fs::remove_file(temp)?;
    result
}

fn run(exec: &dyn Exec, program: &str, args: &[&str]) -> Result<()> {
    exec.run(
        program,
        &args.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
    )?;
    Ok(())
}

fn reload(exec: &dyn Exec) -> Result<()> {
    run(exec, "systemctl", &["--user", "daemon-reload"])
}

/// Verify the group and apply the historical bus child-preservation fix before a stop.
pub fn prepare_stop(group: &OwnedGroup, exec: &dyn Exec) -> Result<OwnedGroup> {
    recheck(group, exec)?;
    if group.record.os == "linux"
        && group.dir == default_dir()?
        && service::keep_bus_children(&group.dir, &group.names.bus_unit)?
    {
        reload(exec)?;
        let patched = verify(&group.layout, exec)?;
        ensure!(
            patched.record == group.record && patched.observations == group.observations,
            "service changed during reload"
        );
        Ok(patched)
    } else {
        Ok(group.clone())
    }
}

fn prepare_start(layout: &Layout, exec: &dyn Exec) -> Result<OwnedGroup> {
    let before = inspect(layout, exec, true)?;
    if before.pending.is_empty() {
        return Ok(before);
    }
    ensure!(!before.running(), "cannot rebind a running service");
    let reload_needed = before.record.os == "linux" && before.dir == default_dir()?;
    for (index, (path, content)) in before.pending.iter().enumerate() {
        let current = inspect(layout, exec, true)?;
        ensure!(
            current.record == before.record
                && current.observations == before.observations
                && current.files[..7] == before.files[..7]
                && current.pending == before.pending[index..],
            "service change interrupted program switch"
        );
        let slot = if path == &path_for(&before.dir, &before.names.bus_unit) {
            7
        } else {
            8
        };
        ensure!(
            stamp(path, false)? == before.files[slot],
            "service file changed during program switch"
        );
        crate::config::atomic::write_private_bytes_atomic(path, content.as_bytes())?;
        if reload_needed {
            reload(exec)?;
        }
    }
    let selected = verify(layout, exec)?;
    ensure!(
        selected.record == before.record && selected.observations == before.observations,
        "service state changed during program switch"
    );
    Ok(selected)
}

/// Use this controller for upgrades. Selection is re-read after a program
/// switch or rollback. Never control a staged directory through the manager.
pub struct UnixControl<'a> {
    pub layout: &'a Layout,
    pub exec: &'a dyn Exec,
}

impl UnixControl<'_> {
    /// Keep the original startup receipt usable until the writer fence is held.
    pub(super) fn stop_confirmed(
        &self,
        confirm: impl FnOnce(Option<LoginRestore>) -> Result<()>,
    ) -> Result<()> {
        let group = verify(self.layout, self.exec)?;
        ensure!(
            group.dir == default_dir()?,
            "staged services have no manager authority"
        );
        startup::stop(&group, self.exec, confirm)
    }
}

impl ServiceControl for UnixControl<'_> {
    fn stop_all(&self) -> Result<()> {
        self.stop_confirmed(|_| Ok(()))
    }
    fn start_all(&self) -> Result<()> {
        let record = read_record(self.layout)?.context("missing install record")?;
        ensure!(
            recorded_dir(&record)? == default_dir()?,
            "staged services have no manager authority"
        );
        startup::start(self.layout, self.exec)
    }
}

pub(super) fn start_fresh(layout: &Layout, exec: &dyn Exec) -> Result<()> {
    let group = verify(layout, exec)?;
    ensure!(
        group.dir == default_dir()?,
        "staged services have no manager authority"
    );
    change(&group, exec, true, false, [true; 2]).map(|_| ())
}

/// Before snapshot and selection changes the runner must prove that neither
/// service has regained a writer or login authorization.
pub fn verify_stopped(layout: &Layout, exec: &dyn Exec) -> Result<()> {
    startup::check(layout, exec)
}

fn change(
    group: &OwnedGroup,
    exec: &dyn Exec,
    start: bool,
    disable: bool,
    restore: [bool; 2],
) -> Result<OwnedGroup> {
    let original = if start {
        group.clone()
    } else {
        prepare_stop(group, exec)?
    };
    change_prepared(&original, exec, start, disable, restore, &mut [false; 2])
}

fn change_prepared(
    original: &OwnedGroup,
    exec: &dyn Exec,
    start: bool,
    disable: bool,
    restore: [bool; 2],
    attempted: &mut [bool; 2],
) -> Result<OwnedGroup> {
    let mut previous = original.clone();
    for index in if start { [0, 1] } else { [1, 0] } {
        recheck(&previous, exec)?;
        // A resumed start must not bootstrap an already loaded launch agent.
        if start && (!restore[index] || previous.observations[index].running) {
            continue;
        }
        let unit = units(&original.names)[index];
        if original.record.os == "linux" {
            if disable && previous.observations[index].enabled {
                // --now can fail after the manager has already disabled login.
                attempted[index] = true;
                if previous.observations[index].runtime {
                    run(
                        exec,
                        "systemctl",
                        &["--user", "--runtime", "disable", "--now", unit],
                    )?;
                } else {
                    run(exec, "systemctl", &["--user", "disable", "--now", unit])?;
                }
            } else {
                run(
                    exec,
                    "systemctl",
                    &["--user", if start { "start" } else { "stop" }, unit],
                )?;
            }
        } else {
            let ctl = launchd::LaunchdControl {
                exec,
                names: original.names.clone(),
                agents_dir: original.dir.clone(),
                uid: launchd::current_uid(),
            };
            if start {
                ctl.bootstrap(unit)?;
            } else {
                ctl.bootout(unit)?;
            }
        }
        let next = verify(&original.layout, exec)?;
        ensure!(
            original.same_definition(&next),
            "service definition changed during control"
        );
        ensure!(
            next.observations[index].running == start,
            "service did not reach requested state: {unit}"
        );
        if disable && original.record.os == "linux" {
            ensure!(
                !next.observations[index].enabled,
                "service still enabled: {unit}"
            );
        }
        let other = 1 - index;
        ensure!(
            previous.observations[other] == next.observations[other],
            "other service changed during control"
        );
        previous = next;
    }
    Ok(previous)
}

/// Revoke only the selected, checked pair. The caller owns the install
/// record, component services and transaction journal.
pub fn remove_unix(group: &OwnedGroup, exec: &dyn Exec) -> Result<()> {
    ensure!(
        matches!(group.record.os.as_str(), "linux" | "macos"),
        "not Unix services"
    );
    recheck(group, exec)?;
    let managed = group.dir == default_dir()?;
    let stopped = if managed {
        change(group, exec, false, true, [false; 2])?
    } else {
        group.clone()
    };
    ensure!(!stopped.running(), "service group still running");
    recheck(&stopped, exec)?;
    for i in [1, 0] {
        let path = path_for(&stopped.dir, units(&stopped.names)[i]);
        ensure!(
            stamp(&path, false)? == stopped.files[stopped.files.len() - 2 + i]
                && stamp(&stopped.dir, true)? == stopped.files[stopped.files.len() - 3],
            "service file changed before removal: {}",
            path.display()
        );
        fs::remove_file(&path)?;
    }
    if managed && stopped.record.os == "linux" {
        reload(exec)?;
    }
    Ok(())
}
