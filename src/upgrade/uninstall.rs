//! Explicit local removal. Preview bypasses CLI startup migrations.
use std::{
    collections::BTreeSet,
    fs, io,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    layout::{InstallRecord, Layout, CUTEX_EXE, FACADE_EXE},
    service::{Exec, RealExec, ServiceNames},
};

const SCHEMA: &str = "cutex/uninstall/v1";
const INSTALL_ENTRIES: &[&str] = &[
    "bin",
    "components",
    "current",
    "install.json",
    "natives",
    "old-releases",
    "releases",
    "run",
    "runtimes",
    "staging",
    "state",
    "upgrade",
];

#[derive(Clone, Serialize, Deserialize)]
struct Target {
    path: PathBuf,
    key: (u64, u64),
    directory: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Receipt {
    schema: String,
    operation_id: Uuid,
    status: String,
    base: Target,
    record: InstallRecord,
    home: PathBuf,
    cleanup: Vec<Target>,
    #[serde(default)]
    data_root: Option<Target>,
    services_done: bool,
    completed: Vec<PathBuf>,
    failure: Option<Value>,
    retry: Vec<String>,
    parent: Option<(u32, chrono::DateTime<chrono::Utc>)>,
}

struct Plan {
    view: Value,
    base: Target,
    install: Vec<Target>,
    data: Option<DataPlan>,
    record: InstallRecord,
    home: PathBuf,
}

#[derive(Serialize)]
struct DataPlan {
    root: Target,
    entries: Vec<Target>,
}

fn private_service_fixture() -> bool {
    cfg!(debug_assertions) && std::env::var_os("CUTEX_TEST_PRIVATE_HOME").is_some()
}

fn issue(code: &str, blocking: bool, detail: impl ToString) -> Value {
    json!({"code": code, "area": "backend", "blocking": blocking, "detail": detail.to_string()})
}

fn report(value: Value, json_output: bool) -> Result<()> {
    if json_output {
        println!("{}", serde_json::to_string(&value)?);
    } else {
        println!("{}", serde_json::to_string_pretty(&value)?);
    }
    Ok(())
}

pub fn run(
    json_output: bool,
    apply: bool,
    data: bool,
    expected: Option<&str>,
    resume: Option<Uuid>,
) -> Result<()> {
    if let Some(id) = resume {
        return resume_operation(id);
    }
    if !cfg!(any(windows, target_os = "linux")) {
        return report(
            unavailable(
                apply,
                "unsupportedPlatform",
                "This platform requires manual removal",
            ),
            json_output,
        );
    }
    let Some(layout) = Layout::detect() else {
        return report(
            unavailable(
                apply,
                "backendUnavailable",
                "No managed local backend was found",
            ),
            json_output,
        );
    };
    let plan = match make_plan(&layout) {
        Ok(plan) => plan,
        Err(error) => {
            return report(
                unavailable(apply, "backendInventoryUnavailable", format!("{error:#}")),
                json_output,
            );
        }
    };
    if !apply {
        return report(plan.view, json_output);
    }
    if expected.is_some_and(|id| plan.view["planId"].as_str() != Some(id)) {
        return report(
            blocked(issue(
                "installationChanged",
                true,
                "Run uninstall --dry-run again",
            )),
            json_output,
        );
    }
    let issues = plan.view["issues"]
        .as_array()
        .context("missing uninstall issues")?;
    let mut blocking: Vec<_> = issues
        .iter()
        .filter(|entry| {
            entry["blocking"] == true || data && entry["code"] == "protectedPathOverlap"
        })
        .cloned()
        .collect();
    if data && plan.data.is_none() && plan.home.try_exists()? && blocking.is_empty() {
        blocking.push(issue(
            "backendInventoryUnavailable",
            true,
            "Backend data could not be verified",
        ));
    }
    if !blocking.is_empty() {
        return report(
            json!({"status": "blocked", "issues": blocking}),
            json_output,
        );
    }
    match schedule(plan, data) {
        Ok((path, None)) => report(
            json!({"status": "scheduled", "receiptPath": path}),
            json_output,
        ),
        Ok((path, Some(error))) => report(
            failed("cleanupLaunchFailed", error, Some(&path)),
            json_output,
        ),
        Err(err) => report(failed("cleanupLaunchFailed", err, None), json_output),
    }
}

fn unavailable(apply: bool, code: &str, detail: impl ToString) -> Value {
    let problem = issue(code, true, detail);
    if apply {
        return blocked(problem);
    }
    json!({"schema": SCHEMA, "scope": "local", "planId": null, "paths": [], "services": [], "issues": [problem]})
}

fn blocked(problem: Value) -> Value {
    json!({"status": "blocked", "issues": [problem]})
}

fn failed(code: &str, error: anyhow::Error, receipt: Option<&Path>) -> Value {
    let mut response =
        json!({"status": "failed", "issues": [issue(code, true, format!("{error:#}"))]});
    if let Some(path) = receipt {
        response["receiptPath"] = json!(path);
    }
    response
}

fn path_row(
    kind: &str,
    path: &Path,
    bytes: Option<u64>,
    disposition: &str,
    option: Option<&str>,
) -> Value {
    let mut row = json!({"kind": kind, "path": path, "bytes": bytes, "disposition": disposition});
    if let Some(option) = option {
        row["option"] = json!(option);
    }
    row
}

fn make_plan(layout: &Layout) -> Result<Plan> {
    crate::config::project_workspace_root::require_local(&layout.base)?;
    let base = target(&layout.base, true)?;
    let home = crate::config::paths::config_dir()?;
    let user_home = crate::config::paths::home_dir().context("No user home")?;
    ensure!(
        !within(&user_home, &base.path) && !within(&base.path, &home),
        "install base overlaps the user home or cutex data"
    );
    ensure!(
        fs::symlink_metadata(layout.install_record_path())?.is_file(),
        "linked installation record"
    );
    let record = layout.read_install()?;
    ensure!(
        record.os == std::env::consts::OS,
        "install record belongs to another platform"
    );
    super::layout::ensure_label(&record.active_release, "active release")?;
    verify_install_layout(layout, &record)?;
    let names = service_names(&record)?;
    let registered = registrations(layout, &record, &names, &home, &RealExec)?;
    let mut paths = Vec::new();
    let mut issues = Vec::new();
    let worktrees = worktree_paths(&home)?;
    let mut protected = protected_project_paths(&home)?;
    for (logical, physical) in &protected {
        paths.push(path_row("project", logical, None, "keep", None));
        if !same_path(logical, physical) {
            paths.push(path_row("project", physical, None, "keep", None));
        }
    }
    for path in worktrees {
        paths.push(path_row("project", &path, None, "keep", None));
        protected.push((path.clone(), resolve_existing_parent(&path)?));
    }
    // Always reserve this name, even if a worktree is created after preview.
    let worktree_root = home.join("wt");
    protected.push((worktree_root.clone(), worktree_root));
    let mut install = Vec::new();
    for entry in fs::read_dir(&base.path)? {
        let entry = entry?;
        let path = entry.path();
        let name = entry.file_name();
        if !INSTALL_ENTRIES.iter().any(|entry| name == *entry) || within(&home, &path) {
            paths.push(path_row("other", &path, None, "keep", None));
        } else if overlaps_project(&path, &protected) {
            issues.push(issue("protectedPathOverlap", true, path.display()));
            paths.push(path_row("backendInstall", &path, None, "keep", None));
        } else {
            let metadata = fs::symlink_metadata(&path)?;
            let directory = metadata.is_dir() && !is_link(&metadata);
            // Only the installer-owned current link may be an alternate target.
            ensure!(
                !is_link(&metadata) || name == "current",
                "unexpected link in install: {}",
                path.display()
            );
            install.push(target(&path, directory)?);
            paths.push(path_row(
                "backendInstall",
                &path,
                tree_size(&path),
                "optional",
                Some("removeBackend"),
            ));
        }
    }
    for unit in &registered {
        if let Some(path) = &unit.path {
            paths.push(path_row(
                "backendInstall",
                path,
                tree_size(path),
                "optional",
                Some("removeBackend"),
            ));
        }
    }
    #[cfg(target_os = "linux")]
    {
        let launcher = user_home.join(".local/bin/cutex");
        if fs::read_link(&launcher)
            .is_ok_and(|destination| destination == layout.service_executable())
        {
            install.push(target(&launcher, false)?);
            paths.push(path_row(
                "shortcut",
                &launcher,
                Some(0),
                "optional",
                Some("removeBackend"),
            ));
        }
    }
    let data = if home.try_exists()? {
        let protected_home = within(&base.path, &home)
            || within(&user_home, &home)
            || !same_path(&home, &user_home.join(".cutex"));
        if protected_home {
            issues.push(issue("protectedPathOverlap", false, home.display()));
            paths.push(path_row("backendData", &home, None, "keep", None));
            None
        } else {
            Some(plan_data(&home, &protected, &mut paths)?)
        }
    } else {
        None
    };
    paths.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    install.sort_by(|a, b| a.path.cmp(&b.path));
    let plans = serde_json::to_vec(&(
        &base,
        &record,
        &install,
        &data,
        &registered,
        paths
            .iter()
            .map(|row| (&row["path"], &row["disposition"]))
            .collect::<Vec<_>>(),
    ))?;
    let plan_id = format!("{:x}", Sha256::digest(plans));
    let services: Vec<_> = registered
        .iter()
        .map(|unit| {
            json!({
                "id": unit.name, "disposition": "stopAndRemove", "option": "removeBackend"
            })
        })
        .collect();
    let view = json!({"schema": SCHEMA, "scope": "local", "planId": plan_id, "paths": paths, "services": services, "issues": issues});
    Ok(Plan {
        view,
        base,
        install,
        data,
        record,
        home,
    })
}

fn verify_install_layout(layout: &Layout, record: &InstallRecord) -> Result<()> {
    let active = layout.release_dir(&record.active_release);
    target(&active, true)?;
    for executable in [CUTEX_EXE, FACADE_EXE] {
        let path = active.join(executable);
        ensure!(
            fs::symlink_metadata(&path)?.is_file(),
            "missing managed release file: {}",
            path.display()
        );
        if cfg!(windows) {
            let stable = layout.bin_dir().join(executable);
            target(&stable, false)?;
            ensure!(
                fs::symlink_metadata(&stable)?.is_file(),
                "missing managed launcher: {}",
                stable.display()
            );
        }
    }
    if cfg!(target_os = "linux") {
        ensure!(
            fs::symlink_metadata(layout.current_link())?
                .file_type()
                .is_symlink()
                && same_path(&resolve_existing_parent(&layout.current_link())?, &active),
            "current does not select this managed release"
        );
    }
    Ok(())
}

fn plan_data(
    home: &Path,
    protected: &[(PathBuf, PathBuf)],
    rows: &mut Vec<Value>,
) -> Result<DataPlan> {
    let root = target(home, true)?;
    let mut entries = Vec::new();
    for entry in fs::read_dir(home)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_name() == "wt" {
            continue;
        }
        if overlaps_project(&path, protected) {
            rows.push(path_row("backendData", &path, None, "keep", None));
        } else {
            let metadata = fs::symlink_metadata(&path)?;
            entries.push(target(&path, metadata.is_dir() && !is_link(&metadata))?);
            rows.push(path_row(
                "backendData",
                &path,
                tree_size(&path),
                "optional",
                Some("removeBackendData"),
            ));
        }
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(DataPlan { root, entries })
}

fn worktree_paths(home: &Path) -> Result<Vec<PathBuf>> {
    #[derive(Deserialize)]
    struct ExternalIndex {
        by_session: std::collections::BTreeMap<String, ExternalCheckout>,
    }
    #[derive(Deserialize)]
    struct ExternalCheckout {
        path: PathBuf,
        #[serde(rename = "repoPath")]
        repo_path: PathBuf,
    }

    let root = home.join("wt");
    let meta = match fs::symlink_metadata(&root) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut paths = vec![root.clone()];
    if !meta.is_dir() || is_link(&meta) {
        return Ok(paths);
    }
    target(&root, true)?;
    for entry in fs::read_dir(&root)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() || kind.is_symlink() {
            paths.push(entry.path());
        }
    }
    let external = root.join("external.json");
    match fs::symlink_metadata(&external) {
        Ok(meta) if meta.is_file() && !is_link(&meta) => {
            let index: ExternalIndex = serde_json::from_reader(fs::File::open(&external)?)?;
            paths.extend(
                index
                    .by_session
                    .into_values()
                    .flat_map(|entry| [entry.path, entry.repo_path])
                    .filter(|path| path.is_absolute()),
            );
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    paths.sort();
    paths.dedup();
    Ok(paths)
}

fn protected_project_paths(home: &Path) -> Result<Vec<(PathBuf, PathBuf)>> {
    let mut projects = BTreeSet::new();
    let roster = home.join("runtime/agent-management/v1");
    if let Some(snapshot) = crate::agent_management::read_committed_roster(&roster)? {
        projects.extend(
            snapshot
                .project_states
                .values()
                .filter_map(|state| state.workspace_root.as_deref())
                .map(PathBuf::from),
        );
        projects.extend(
            snapshot
                .agents
                .values()
                .filter(|agent| agent.project_id.is_some())
                .map(|agent| PathBuf::from(&agent.spec.cwd)),
        );
    }
    projects.insert(PathBuf::from(
        crate::config::project_workspace_root::get()?.root,
    ));
    projects
        .into_iter()
        .filter(|path| path.is_absolute())
        .map(|path| {
            let physical = resolve_existing_parent(&path)?;
            Ok((path, physical))
        })
        .collect()
}

fn overlaps_project(path: &Path, protected: &[(PathBuf, PathBuf)]) -> bool {
    protected
        .iter()
        .any(|(logical, physical)| within(logical, path) || within(physical, path))
}

fn same_path(a: &Path, b: &Path) -> bool {
    within(a, b) && within(b, a)
}

fn within(path: &Path, base: &Path) -> bool {
    #[cfg(windows)]
    {
        let mut components = path.components();
        return base.components().all(|expected| {
            components.next().is_some_and(|part| {
                part.as_os_str()
                    .to_string_lossy()
                    .eq_ignore_ascii_case(&expected.as_os_str().to_string_lossy())
            })
        });
    }
    #[cfg(not(windows))]
    path.starts_with(base)
}

fn resolve_existing_parent(path: &Path) -> Result<PathBuf> {
    match path.canonicalize() {
        Ok(resolved) => Ok(clean_windows_path(resolved)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            let parent = path.parent().context("path has no existing parent")?;
            Ok(resolve_existing_parent(parent)?.join(path.file_name().context("invalid path")?))
        }
        Err(err) => Err(err).with_context(|| format!("resolving {}", path.display())),
    }
}

fn clean_windows_path(path: PathBuf) -> PathBuf {
    #[cfg(windows)]
    if let Some(text) = path.to_str() {
        if let Some(tail) = text.strip_prefix(r"\\?\UNC\") {
            return PathBuf::from(format!(r"\\{tail}"));
        }
        if let Some(tail) = text.strip_prefix(r"\\?\") {
            return PathBuf::from(tail);
        }
    }
    path
}

fn is_link(meta: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        return meta.file_attributes() & 0x400 != 0;
    }
    #[cfg(not(windows))]
    meta.file_type().is_symlink()
}

fn target(path: &Path, directory: bool) -> Result<Target> {
    ensure!(
        path.is_absolute() && path.parent().is_some(),
        "invalid removal path {}",
        path.display()
    );
    let parent = path.parent().context("no parent")?;
    ensure!(
        same_path(parent, &resolve_existing_parent(parent)?),
        "path traverses a link: {}",
        path.display()
    );
    let metadata = fs::symlink_metadata(path)?;
    ensure!(
        (metadata.is_dir() && !is_link(&metadata)) == directory,
        "path type changed: {}",
        path.display()
    );
    #[cfg(unix)]
    let key = {
        use std::os::unix::fs::MetadataExt;
        ensure!(
            metadata.uid() == unsafe { libc::geteuid() },
            "path belongs to another user: {}",
            path.display()
        );
        (metadata.dev(), metadata.ino())
    };
    #[cfg(windows)]
    let key = {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
        };
        let handle = fs::OpenOptions::new()
            .access_mode(FILE_READ_ATTRIBUTES)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?;
        crate::platform::private_fs::identity(&handle)?.publication_key()
    };
    #[cfg(not(any(unix, windows)))]
    let key = (0, 0);
    Ok(Target {
        path: path.into(),
        directory,
        key,
    })
}

fn tree_size(path: &Path) -> Option<u64> {
    let mut pending = vec![path.to_path_buf()];
    let mut total = 0u64;
    let mut count = 0;
    while let Some(next) = pending.pop() {
        let metadata = fs::symlink_metadata(&next).ok()?;
        count += 1;
        if count > 300_000 {
            return None;
        }
        if is_link(&metadata) {
            continue;
        }
        if metadata.is_dir() {
            for entry in fs::read_dir(next).ok()? {
                pending.push(entry.ok()?.path());
            }
        } else {
            total = total.checked_add(metadata.len())?;
        }
    }
    Some(total)
}

#[derive(Serialize)]
struct Registration {
    name: String,
    path: Option<PathBuf>,
}

fn service_names(record: &InstallRecord) -> Result<ServiceNames> {
    let names = ServiceNames::of(record);
    let expected = ServiceNames::for_install()?;
    let owned_names = if cfg!(windows) {
        names.task_name == expected.task_name
    } else {
        names.bus_unit == expected.bus_unit && names.management_unit == expected.management_unit
    };
    ensure!(
        owned_names,
        "unexpected service registration in install record"
    );
    Ok(names)
}

fn registrations(
    layout: &Layout,
    record: &InstallRecord,
    names: &ServiceNames,
    home: &Path,
    exec: &dyn Exec,
) -> Result<Vec<Registration>> {
    if cfg!(windows) {
        if private_service_fixture() {
            return Ok(Vec::new());
        }
        let tasks = exec.run("schtasks", &strings(&["/Query", "/FO", "CSV", "/NH"]))?;
        if !tasks.lines().any(|line| {
            line.split(',').next().is_some_and(|task| {
                task.trim_matches('"')
                    .eq_ignore_ascii_case(&names.task_name)
            })
        }) {
            return Ok(Vec::new());
        }
        let xml = exec.run(
            "schtasks",
            &strings(&["/Query", "/TN", &names.task_name, "/XML"]),
        )?;
        let expected = super::service::task_xml(&layout.base, "");
        let command = expected
            .lines()
            .find(|line| line.contains("<Command>"))
            .context("missing task command")?
            .trim();
        ensure!(
            xml.contains(command)
                && xml.contains("<Arguments>service run</Arguments>")
                && xml.contains(super::service::UNIT_MARKER)
                && xml.matches("<Command>").count() == 1,
            "task belongs to another installation"
        );
        return Ok(vec![Registration {
            name: names.task_name.clone(),
            path: None,
        }]);
    }
    let unit_dir = PathBuf::from(
        record
            .unit_dir
            .as_deref()
            .context("missing recorded unit directory")?,
    );
    let mut units = Vec::new();
    for (name, args) in [
        (&names.management_unit, "management serve"),
        (&names.bus_unit, "agent serve"),
    ] {
        let path = unit_dir.join(name);
        if !path.try_exists()? {
            continue;
        }
        ensure!(
            !is_link(&fs::symlink_metadata(&path)?),
            "linked unit: {}",
            path.display()
        );
        let text = fs::read_to_string(&path)?;
        let command =
            super::service::systemd_quote(&layout.current_link().join(CUTEX_EXE).to_string_lossy());
        let expected_home =
            super::service::systemd_quote(&format!("CUTEX_HOME={}", home.display()));
        ensure!(
            text.starts_with(super::service::UNIT_MARKER)
                && text
                    .lines()
                    .any(|line| line == format!("ExecStart={command} {args}"))
                && text
                    .lines()
                    .filter(|line| line.starts_with("ExecStart="))
                    .count()
                    == 1,
            "unit belongs to another installation: {}",
            path.display()
        );
        let home_line = text
            .lines()
            .filter_map(|line| line.strip_prefix("Environment="))
            .find(|line| line.trim_start_matches('"').starts_with("CUTEX_HOME="));
        if let Some(line) = home_line {
            ensure!(
                line == expected_home,
                "service cutex home differs from this CLI instance"
            );
        } else {
            ensure!(
                crate::config::instance::custom_home()?.is_none() || private_service_fixture(),
                "service uses the default cutex home"
            );
        }
        units.push(Registration {
            name: name.clone(),
            path: Some(path),
        });
    }
    if let Some(dir) = crate::components::job_service::default_unit_dir() {
        let name = crate::components::job_service::unit_name()?;
        let path = dir.join(&name);
        if path.try_exists()? && !is_link(&fs::symlink_metadata(&path)?) {
            let text = fs::read_to_string(&path)?;
            let executable = text
                .lines()
                .find_map(|line| line.strip_prefix("ExecStart="))
                .and_then(shlex::split)
                .and_then(|argv| argv.into_iter().next())
                .map(|path| PathBuf::from(path.replace("%%", "%")));
            if executable.is_some_and(|path| {
                path.file_name()
                    .is_some_and(|name| name == crate::components::job_service::JOB_EXE)
                    && resolve_existing_parent(&path).is_ok_and(|physical| {
                        within(&physical, &crate::components::components_dir(layout))
                    })
            }) && !crate::components::job_service::uninstall_unit(exec, true)?.is_empty()
            {
                units.insert(
                    0,
                    Registration {
                        name,
                        path: Some(path),
                    },
                );
            }
        }
    }
    Ok(units)
}

fn strings(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

fn receipts_root() -> Result<PathBuf> {
    let home = crate::config::paths::home_dir().context("No user home")?;
    Ok(home.join(".cutex-uninstall"))
}

fn receipt_location(id: Uuid) -> Result<PathBuf> {
    Ok(receipts_root()?.join(id.to_string()).join("receipt.json"))
}

fn schedule(plan: Plan, remove_data: bool) -> Result<(PathBuf, Option<anyhow::Error>)> {
    let id = Uuid::new_v4();
    let path = receipt_location(id)?;
    let dir = path.parent().context("missing receipt directory")?;
    ensure!(
        !within(dir, &plan.base.path) && !within(dir, &plan.home),
        "cleanup receipt inside removal scope"
    );
    let root = receipts_root()?;
    ensure!(
        same_path(&root, &resolve_existing_parent(&root)?),
        "cleanup receipt directory traverses a link"
    );
    fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(windows)]
    let _ = crate::platform::private_fs::secure_directory(dir)?;
    let helper = dir.join(CUTEX_EXE);
    fs::copy(std::env::current_exe()?, &helper)?;
    let mut cleanup = plan.install;
    cleanup.sort_by_key(|entry| {
        entry
            .path
            .file_name()
            .is_some_and(|name| name == "install.json")
    });
    let data_root = if remove_data {
        plan.data.map(|data| {
            cleanup.extend(data.entries);
            data.root
        })
    } else {
        None
    };
    let pid = std::process::id();
    let mut receipt = Receipt {
        schema: SCHEMA.into(),
        operation_id: id,
        status: "scheduled".into(),
        base: plan.base,
        record: plan.record,
        home: plan.home,
        cleanup,
        data_root,
        services_done: false,
        completed: Vec::new(),
        failure: None,
        retry: vec![
            helper.to_string_lossy().into_owned(),
            "uninstall".into(),
            "--resume".into(),
            id.to_string(),
        ],
        parent: Some((pid, crate::platform::process::process_started_at(pid)?)),
    };
    save(&path, &receipt)?;
    let mut command = Command::new(helper);
    command
        .args(["uninstall", "--resume", &id.to_string()])
        .current_dir(dir);
    if let Err(err) = start_worker(command, dir) {
        receipt.status = "failed".into();
        receipt.failure = Some(issue("cleanupLaunchFailed", true, format!("{err:#}")));
        save(&path, &receipt)?;
        return Ok((path, Some(err)));
    }
    Ok((path, None))
}

fn start_worker(mut command: Command, _dir: &Path) -> Result<()> {
    #[cfg(windows)]
    {
        let log = fs::File::create(_dir.join("cleanup.log"))?;
        crate::platform::windows_spawn::spawn_detached(&command, &log)?;
    }
    #[cfg(unix)]
    {
        use std::{os::unix::process::CommandExt, process::Stdio};
        let log = fs::File::create(_dir.join("cleanup.log"))?;
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(log);
        // New session, independent of the original terminal.
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() < 0 {
                    Err(io::Error::last_os_error())
                } else {
                    Ok(())
                }
            });
        }
        command.spawn()?;
    }
    Ok(())
}

fn save(path: &Path, receipt: &Receipt) -> Result<()> {
    crate::config::atomic::write_private_pretty_json_atomic(path, receipt, "uninstall receipt")
}

fn resume_operation(id: Uuid) -> Result<()> {
    let path = receipt_location(id)?;
    let dir = path.parent().context("no receipt directory")?;
    ensure!(
        same_path(
            &clean_windows_path(std::env::current_exe()?.canonicalize()?),
            &dir.join(CUTEX_EXE)
        ),
        "run the exact retry command stored in the receipt"
    );
    let lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("operation.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock).context("cleanup already running")?;
    let mut receipt: Receipt = serde_json::from_slice(&fs::read(&path)?)?;
    ensure!(
        receipt.operation_id == id && receipt.schema == SCHEMA,
        "invalid uninstall receipt"
    );
    if receipt.status == "completed" {
        return Ok(());
    }
    ensure!(
        same_path(&receipt.home, &crate::config::paths::config_dir()?),
        "restore the cutex home from the original uninstall before retrying"
    );
    let root = receipts_root()?;
    let base_lock_path = root.join(format!(
        "{:x}.lock",
        Sha256::digest(serde_json::to_vec(&receipt.base.key)?)
    ));
    let base_lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(base_lock_path)?;
    let result = match fs2::FileExt::try_lock_exclusive(&base_lock) {
        Ok(()) => execute(&path, &mut receipt),
        Err(_) => Err(anyhow::anyhow!(
            "alreadyRunning: another cleanup is already running for this installation"
        )),
    };
    receipt.status = if result.is_ok() {
        "completed".into()
    } else {
        "failed".into()
    };
    receipt.failure = result.as_ref().err().map(|error| {
        issue(
            if error.to_string() == "serviceStopFailed" {
                "serviceStopFailed"
            } else {
                "cleanupFailed"
            },
            true,
            format!("{error:#}"),
        )
    });
    save(&path, &receipt)?;
    result
}

fn execute(path: &Path, receipt: &mut Receipt) -> Result<()> {
    if let Some((pid, start)) = receipt.parent {
        let deadline = Instant::now() + Duration::from_secs(60);
        while crate::platform::process::process_started_at(pid).ok() == Some(start) {
            ensure!(
                Instant::now() < deadline,
                "the calling cutex process has not exited"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
        receipt.parent = None;
        save(path, receipt)?;
    }
    if receipt.base.path.try_exists()? {
        crate::config::project_workspace_root::require_local(&receipt.base.path)?;
        validate_target(&receipt.base)?;
    }
    let layout = Layout::at(&receipt.base.path);
    if !receipt.services_done {
        let operation = super::state::OperationLock::try_acquire(&layout)?
            .context("serviceBusy: backend update is active")?;
        ensure!(
            layout.read_install()? == receipt.record,
            "installationChanged"
        );
        verify_install_layout(&layout, &receipt.record)?;
        stop_services(&layout, &receipt.record, &receipt.home, &RealExec)
            .context("serviceStopFailed")?;
        receipt.services_done = true;
        save(path, receipt)?;
        drop(operation);
    }
    let mut protected = protected_project_paths(&receipt.home)?;
    let worktree_root = receipt.home.join("wt");
    protected.push((worktree_root.clone(), worktree_root));
    for path in worktree_paths(&receipt.home)? {
        protected.push((path.clone(), resolve_existing_parent(&path)?));
    }
    if let Some(root) = &receipt.data_root {
        if root.path.try_exists()? {
            validate_target(root)?;
        }
    }
    for item in &receipt.cleanup {
        ensure!(
            !overlaps_project(&item.path, &protected),
            "protectedPathOverlap: {}",
            item.path.display()
        );
        if !receipt.completed.contains(&item.path) {
            match fs::symlink_metadata(&item.path) {
                Ok(_) => validate_target(item)?,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(err).with_context(|| format!("checking {}", item.path.display()))
                }
            }
        }
    }
    for item in receipt.cleanup.clone() {
        if receipt.completed.contains(&item.path) {
            continue;
        }
        remove_target(&item)?;
        receipt.completed.push(item.path);
        save(path, receipt)?;
    }
    if let Some(root) = &receipt.data_root {
        remove_empty(root)?;
    }
    remove_empty(&receipt.base)
}

fn remove_empty(item: &Target) -> Result<()> {
    match fs::symlink_metadata(&item.path) {
        Ok(_) => validate_target(item)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    match fs::remove_dir(&item.path) {
        Ok(()) => {}
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::DirectoryNotEmpty | io::ErrorKind::NotFound
            ) => {}
        Err(err) => return Err(err.into()),
    }
    Ok(())
}

fn remove_target(item: &Target) -> Result<()> {
    let metadata = match fs::symlink_metadata(&item.path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(error).with_context(|| format!("checking {}", item.path.display()));
        }
    };
    validate_target(item)?;
    if item.directory {
        check_mounts(&item.path)?;
        ensure_quiet(&item.path)?;
        fs::remove_dir_all(&item.path)?;
    } else if cfg!(windows) && metadata.is_dir() && is_link(&metadata) {
        fs::remove_dir(&item.path)?;
    } else {
        fs::remove_file(&item.path)?;
    }
    Ok(())
}

fn validate_target(item: &Target) -> Result<()> {
    ensure!(
        target(&item.path, item.directory)?.key == item.key,
        "installationChanged: {}",
        item.path.display()
    );
    Ok(())
}

fn stop_services(
    layout: &Layout,
    record: &InstallRecord,
    home: &Path,
    exec: &dyn Exec,
) -> Result<()> {
    let names = service_names(record)?;
    let units = registrations(layout, record, &names, home, exec)?;
    if cfg!(windows) {
        if let Some(task) = units.first() {
            exec.run(
                "schtasks",
                &strings(&["/Change", "/TN", &task.name, "/DISABLE"]),
            )?;
        }
        if !private_service_fixture() && super::supervisor::running(layout) {
            let seq =
                super::supervisor::request(layout, super::supervisor::Desired::Exit, "uninstall")?;
            super::supervisor::wait_ack(layout, seq, Duration::from_secs(60))?;
            let deadline = Instant::now() + Duration::from_secs(10);
            while super::supervisor::running(layout) {
                ensure!(Instant::now() < deadline, "the supervisor is still running");
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        if let Some(task) = units.first() {
            exec.run("schtasks", &strings(&["/Delete", "/TN", &task.name, "/F"]))?;
        }
        return Ok(());
    }
    for unit in &units {
        let Some(path) = &unit.path else {
            continue;
        };
        let active_dir = super::service::default_unit_dir();
        if !private_service_fixture() && active_dir.as_deref() == path.parent() {
            let loaded = exec.run(
                "systemctl",
                &strings(&[
                    "--user",
                    "show",
                    "--property=FragmentPath",
                    "--property=DropInPaths",
                    &unit.name,
                ]),
            )?;
            let expected = format!("FragmentPath={}", path.display());
            ensure!(
                loaded
                    .lines()
                    .any(|line| line == expected || line == "FragmentPath=")
                    && loaded
                        .lines()
                        .all(|line| !line.starts_with("DropInPaths=") || line == "DropInPaths="),
                "the active unit belongs to another installation or has overrides"
            );
            exec.run(
                "systemctl",
                &strings(&["--user", "disable", "--now", &unit.name]),
            )?;
        }
        fs::remove_file(path)?;
    }
    if !private_service_fixture()
        && record.unit_dir.as_ref().map(PathBuf::from) == super::service::default_unit_dir()
    {
        exec.run("systemctl", &strings(&["--user", "daemon-reload"]))?;
    }
    Ok(())
}

fn check_mounts(path: &Path) -> Result<()> {
    #[cfg(target_os = "linux")]
    for line in fs::read_to_string("/proc/self/mountinfo")?.lines() {
        let Some(mount) = line.split_ascii_whitespace().nth(4) else {
            continue;
        };
        let mount = mount
            .replace("\\040", " ")
            .replace("\\011", "\t")
            .replace("\\012", "\n")
            .replace("\\134", "\\");
        ensure!(
            !Path::new(&mount).starts_with(path),
            "a mounted filesystem is inside {}",
            path.display()
        );
    }
    let _ = path;
    Ok(())
}

fn ensure_quiet(path: &Path) -> Result<()> {
    #[cfg(windows)]
    for pid in crate::platform::process::windows_snapshot_running_process_ids()
        .context("cannot enumerate local processes")?
    {
        if pid == std::process::id() {
            continue;
        }
        let exe = crate::platform::process::process_executable(pid)
            .ok()
            .map(clean_windows_path);
        ensure!(
            !exe.is_some_and(|exe| within(&exe, path)),
            "local process {pid} is still using {}",
            path.display()
        );
    }
    #[cfg(target_os = "linux")]
    for process in fs::read_dir("/proc")? {
        let process = process?;
        let Some(pid) = process
            .file_name()
            .to_str()
            .and_then(|value| value.parse::<u32>().ok())
        else {
            continue;
        };
        if pid == std::process::id() {
            continue;
        }
        for name in ["exe", "cwd"] {
            ensure!(
                !fs::read_link(process.path().join(name))
                    .is_ok_and(|found| found.starts_with(path)),
                "local process {pid} is still using {}",
                path.display()
            );
        }
        if let Ok(files) = fs::read_dir(process.path().join("fd")) {
            for file in files.flatten() {
                ensure!(
                    !fs::read_link(file.path()).is_ok_and(|found| found.starts_with(path)),
                    "local process {pid} is still using {}",
                    path.display()
                );
            }
        }
    }
    let _ = path;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch() -> PathBuf {
        let path = clean_windows_path(std::env::temp_dir().canonicalize().unwrap())
            .join(format!("cutex-uninstall-test-{}", Uuid::new_v4()));
        fs::create_dir(&path).unwrap();
        path
    }

    #[test]
    fn worktrees_and_registered_repositories_are_kept_while_other_data_is_removed() {
        let root = scratch();
        let home = root.join(".cutex");
        let worktrees = home.join("wt");
        let owned = worktrees.join("active");
        let archive = home.join("archive");
        let external = archive.join("external-project");
        let repo = root.join("repository");
        let profiles = home.join("profiles");
        for dir in [&owned, &external, &repo, &profiles] {
            fs::create_dir_all(dir).unwrap();
        }
        fs::write(
            worktrees.join("external.json"),
            serde_json::to_vec(&json!({
                "by_session": {"one": {"path": external, "repoPath": repo}}
            }))
            .unwrap(),
        )
        .unwrap();
        fs::write(owned.join("uncommitted"), "keep").unwrap();
        let inventory = worktree_paths(&home).unwrap();
        for path in [&worktrees, &owned, &external, &repo] {
            assert!(inventory.contains(path));
        }
        let protected: Vec<_> = inventory
            .into_iter()
            .map(|path| (path.clone(), path))
            .collect();
        let mut rows = Vec::new();
        let plan = plan_data(&home, &protected, &mut rows).unwrap();
        assert_eq!(plan.entries.len(), 1);
        assert_eq!(plan.entries[0].path, profiles);
        assert!(rows
            .iter()
            .any(|row| row["path"] == json!(archive) && row["disposition"] == "keep"));
        remove_target(&plan.entries[0]).unwrap();
        remove_empty(&plan.root).unwrap();
        assert!(owned.join("uncommitted").is_file());
        assert!(worktrees.join("external.json").is_file());
        assert!(external.is_dir());
        assert!(!profiles.exists());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn data_plan_never_captures_a_future_worktree_directory() {
        let root = scratch();
        let home = root.join(".cutex");
        fs::create_dir(&home).unwrap();
        fs::write(home.join("profiles.json"), "{}").unwrap();
        let plan = plan_data(&home, &[], &mut Vec::new()).unwrap();
        let checkout = home.join("wt/new");
        fs::create_dir_all(&checkout).unwrap();
        for entry in &plan.entries {
            remove_target(entry).unwrap();
        }
        remove_empty(&plan.root).unwrap();
        assert!(checkout.is_dir());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn retry_removes_only_the_previewed_identity() {
        let root = scratch();
        let path = root.join("release");
        fs::create_dir(&path).unwrap();
        let selected = target(&path, true).unwrap();
        fs::rename(&path, root.join("original")).unwrap();
        fs::create_dir(&path).unwrap();
        fs::write(path.join("user-file"), b"keep").unwrap();
        assert!(remove_target(&selected).is_err());
        assert_eq!(fs::read(path.join("user-file")).unwrap(), b"keep");
        fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn previewed_link_does_not_remove_its_target() {
        let root = scratch();
        let external = root.join("workspace");
        fs::create_dir(&external).unwrap();
        fs::write(external.join("user-file"), b"keep").unwrap();
        let link = root.join("current");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&external, &link).unwrap();
        #[cfg(windows)]
        if std::os::windows::fs::symlink_dir(&external, &link).is_err() {
            // Without Developer Mode the non-elevated process can't create symlinks.
            fs::remove_dir_all(&root).unwrap();
            return;
        }
        let selected = target(&link, false).unwrap();
        assert_eq!(tree_size(&link), Some(0));
        remove_target(&selected).unwrap();
        remove_target(&selected).unwrap();
        assert_eq!(fs::read(external.join("user-file")).unwrap(), b"keep");
        fs::remove_dir_all(&root).unwrap();
    }
}
