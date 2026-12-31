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
    identity::Removal,
    layout::{InstallRecord, Layout, CUTEX_EXE},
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
    bin_programs: Option<Vec<Target>>,
    #[serde(default)]
    aliases: Option<Vec<PathBuf>>,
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
    bin_programs: Vec<Target>,
    aliases: Vec<PathBuf>,
    data: Option<DataPlan>,
    record: InstallRecord,
    home: PathBuf,
}

#[derive(Serialize)]
struct DataPlan {
    root: Target,
    entries: Vec<Target>,
}

fn issue(code: &str, blocking: bool, detail: impl ToString) -> Value {
    json!({"code": code, "area": "backend", "blocking": blocking, "detail": detail.to_string()})
}

// Use the physical root from the verified binding, never the legacy alias.
fn retained_data(home: &Path) -> Value {
    let physical = clean_windows_path(home.to_owned());
    let path = physical.to_string_lossy();
    let alias = if physical.file_name().is_some_and(|name| name == ".cutex") {
        ".tethys-une"
    } else {
        ".cutex"
    };
    #[cfg(unix)]
    let (shell, quoted, manual) = (
        "shell",
        format!("'{}'", path.replace('\'', "'\\''")),
        format!("On Unix remove only the verified dangling symlink with rm ~/{alias}"),
    );
    #[cfg(windows)]
    let (shell, quoted, manual) = (
        "PowerShell",
        format!("'{}'", path.replace('\'', "''")),
        format!(
            r#"In cmd.exe remove only the verified dangling junction with rmdir "%USERPROFILE%\{alias}" without /s. Never use Remove-Item -Recurse on a junction in PowerShell 5.1 because it may delete the target's contents"#
        ),
    );
    let steps = if path.contains(char::is_control)
        || (cfg!(windows) && path.contains(['‘', '’', '‚', '‛']))
    {
        "Use a file manager to remove the empty physical directory. Supply its exact path to \
         tethys-une-core instance forget-missing --data-dir <physical-path>."
            .to_owned()
    } else {
        #[cfg(unix)]
        let empty = format!("rmdir {quoted}");
        #[cfg(windows)]
        let empty = format!("[System.IO.Directory]::Delete({quoted}, $false)");
        format!(
            "To discard the whole instance, empty the verified physical folder in a file manager, \
             then remove the empty directory in {shell}:\n  {empty}\n\
             After deletion, use a standalone CLI to preview clearing the registration:\n  \
             tethys-une-core instance forget-missing --data-dir {quoted}"
        )
    };
    json!({
        "path": home,
        "reason": "outsideRemovalScope",
        "detail": format!("Uninstall keeps the data at this real path. Before deleting anything manually, \
                   wait for the uninstall receipt to show completed and stop all apps and services \
                   using this directory. Verify the path and back up your data, including projects \
                   and worktrees. Delete only unwanted files in the verified directory. \
                   Never delete through a link or junction.\n{steps}\n\
                   Review the preview and repeat with --apply <digest> --confirm-stopped before reinstalling. \
                   This also removes the verified compatibility link. If removing it manually, first \
                   verify that it points directly to the deleted directory. {manual}.")
    })
}

const PROTECTED_DATA_HELP: &str = "Linked, external or overlapping data is protected. \
    --remove-data blocks the entire uninstall. Use uninstall --apply \
    without --remove-data to remove only the backend.";

fn protected_data_issue(home: &Path) -> Value {
    let mut problem = issue("protectedPathOverlap", false, PROTECTED_DATA_HELP);
    problem["path"] = json!(home);
    problem
}

fn report_text(mut value: Value, json_output: bool) -> Result<String> {
    if json_output {
        return Ok(serde_json::to_string(&value)?);
    }
    let Some(notice) = value
        .as_object_mut()
        .and_then(|obj| obj.remove("retainedData"))
    else {
        return Ok(serde_json::to_string_pretty(&value)?);
    };
    let path = notice["path"]
        .as_str()
        .context("missing retained data path")?;
    let detail = notice["detail"].as_str().context("missing data guidance")?;
    let status = match value["status"].as_str() {
        Some("scheduled") => "Uninstall scheduled. Check receiptPath for the final result.\n",
        Some("blocked") => "Uninstall blocked.\n",
        Some("completed") => "Uninstall completed.\n",
        Some("failed") => "Uninstall failed.\n",
        _ => "Uninstall preview.\n",
    };
    // Keep Windows separators readable while escaping terminal control bytes.
    let physical = clean_windows_path(PathBuf::from(path));
    let path = physical.to_string_lossy();
    let path = if path.contains(char::is_control) {
        path.escape_debug().to_string()
    } else {
        path.into_owned()
    };
    let warning = if value["issues"].as_array().is_some_and(|issues| {
        issues
            .iter()
            .any(|i| i["code"] == "protectedPathOverlap" && i["path"] == notice["path"])
    }) {
        format!("{PROTECTED_DATA_HELP}\n")
    } else {
        String::new()
    };
    Ok(format!(
        "{status}Data retained at {path}\n{warning}{detail}\n{}",
        serde_json::to_string_pretty(&value)?
    ))
}

fn report(value: Value, json_output: bool) -> Result<()> {
    println!("{}", report_text(value, json_output)?);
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
        return resume_operation(id, json_output);
    }
    if !cfg!(any(windows, target_os = "linux", target_os = "macos")) {
        return report(
            unavailable(
                apply,
                "unsupportedPlatform",
                "This platform requires manual removal",
            ),
            json_output,
        );
    }
    let user = crate::config::paths::home_dir().context("No user home")?;
    if let Some(id) = Removal::pending_id(&user)? {
        let mut notice = unavailable(
            apply,
            "uninstallPending",
            format!("Uninstall {id} is pending. Use the original receipt's retry command. If preparation was interrupted before the helper was ready, run the installed backend with uninstall --resume {id} to cancel preparation, then preview again."),
        );
        notice["operationId"] = json!(id);
        notice["receiptPath"] = json!(receipt_location(id)?);
        return report(notice, json_output);
    }
    let Some(layout) = Layout::detect_checked()? else {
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
    let retained =
        (!data || plan.view.get("retainedData").is_some()).then(|| retained_data(&plan.home));
    let mut result = apply_plan(plan, data, expected)?;
    if let Some(notice) = retained {
        result["retainedData"] = notice;
    }
    report(result, json_output)
}

fn apply_plan(plan: Plan, data: bool, expected: Option<&str>) -> Result<Value> {
    if expected.is_some_and(|id| plan.view["planId"].as_str() != Some(id)) {
        return Ok(blocked(issue(
            "installationChanged",
            true,
            "Run uninstall --dry-run again",
        )));
    }
    let issues = plan.view["issues"]
        .as_array()
        .context("missing uninstall issues")?;
    let mut blocking = blocking_issues(issues, data);
    if data && plan.data.is_none() && plan.home.try_exists()? && blocking.is_empty() {
        blocking.push(issue(
            "backendInventoryUnavailable",
            true,
            "Backend data could not be verified",
        ));
    }
    if !blocking.is_empty() {
        return Ok(json!({"status": "blocked", "issues": blocking}));
    }
    Ok(match schedule(plan, data) {
        Ok((path, None)) => json!({"status": "scheduled", "receiptPath": path}),
        Ok((path, Some(error))) => failed("cleanupLaunchFailed", error, Some(&path)),
        Err(err) => failed("cleanupLaunchFailed", err, None),
    })
}

fn blocking_issues(issues: &[Value], data: bool) -> Vec<Value> {
    issues
        .iter()
        .filter(|entry| {
            entry["blocking"] == true || data && entry["code"] == "protectedPathOverlap"
        })
        .cloned()
        .map(|mut problem| {
            problem["blocking"] = json!(true);
            problem
        })
        .collect()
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
    make_plan_with(layout, &RealExec)
}

fn make_plan_with(layout: &Layout, exec: &dyn Exec) -> Result<Plan> {
    crate::config::project_workspace_root::require_local(&layout.base)?;
    let base = target(&layout.base, true)?;
    let mut request =
        crate::config::identity::Request::current(crate::config::identity::Intent::Uninstall)?;
    request.explicit_base = Some(layout.base.clone());
    let crate::config::identity::Decision::Existing(binding) =
        super::identity::plan_with(&request, exec)?
    else {
        anyhow::bail!("unresolved instance or unfinished operation")
    };
    ensure!(
        binding.scope == crate::config::identity::Scope::Default
            && binding.install.as_ref()
                == Some(&crate::config::identity::Root::open(&layout.base)?),
        "not the selected installation"
    );
    let home = binding.data.path.clone();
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
    let registered = registrations(layout, &record, &names, &home, exec)?;
    let mut paths = vec![path_row(
        "registry",
        &crate::config::identity::registry_root(&user_home),
        None,
        "keep",
        None,
    )];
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
    let bin_programs = bin_inventory(layout, &record)?;
    for file in &bin_programs {
        paths.push(path_row(
            "backendInstall",
            &file.path,
            tree_size(&file.path),
            "optional",
            Some("removeBackend"),
        ));
    }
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
            if path == layout.bin_dir() {
                ensure!(directory, "unexpected bin type");
                for file in fs::read_dir(&path)? {
                    let file = file?.path();
                    if !bin_programs.iter().any(|p| p.path == file) {
                        paths.push(path_row("other", &file, None, "keep", None));
                    }
                }
                continue;
            }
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
    let aliases = super::aliases::uninstall_preview(layout, &user_home)?;
    for launcher in &aliases {
        paths.retain(|row| row["path"].as_str() != launcher.to_str());
        paths.push(path_row(
            "shortcut",
            &launcher,
            Some(0),
            "optional",
            Some("removeBackend"),
        ));
    }
    let mut retained = None;
    let data = if home.try_exists()? {
        // A deleted compatibility link will be restored under the identity
        // lock on apply. Its absence cannot grant permission to delete data.
        let protected_home = super::identity::default_slot(&user_home, &home)?
            || within(&base.path, &home)
            || within(&user_home, &home)
            || !removable_home(&user_home, &home)?;
        if protected_home {
            retained = Some(retained_data(&home));
            issues.push(protected_data_issue(&home));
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
        &binding,
        &record,
        &install,
        &bin_programs,
        &aliases,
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
    let mut view = json!({"schema": SCHEMA, "scope": "local", "planId": plan_id, "paths": paths, "services": services, "issues": issues});
    if let Some(notice) = retained {
        view["retainedData"] = notice;
    }
    Ok(Plan {
        view,
        base,
        install,
        bin_programs,
        aliases,
        data,
        record,
        home,
    })
}

fn verify_install_layout(layout: &Layout, record: &InstallRecord) -> Result<()> {
    ensure!(
        layout.verify_install()? == *record,
        "installation changed during inventory"
    );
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
        let path = clean_windows_path(path.to_owned());
        let base = clean_windows_path(base.to_owned());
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

pub(super) fn clean_windows_path(path: PathBuf) -> PathBuf {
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
    ServiceNames::checked(record)
}

fn registrations(
    layout: &Layout,
    record: &InstallRecord,
    names: &ServiceNames,
    home: &Path,
    exec: &dyn Exec,
) -> Result<Vec<Registration>> {
    let _ = home;
    #[cfg(windows)]
    {
        if super::supervisor::task::inspect(exec)?.is_empty() {
            return Ok(vec![]);
        }
        super::supervisor::task::verify(layout, &names.task_name, exec)?;
        return Ok(vec![Registration {
            name: names.task_name.clone(),
            path: None,
        }]);
    }
    #[cfg(not(windows))]
    {
        let group = super::service_identity::verify(layout, exec)?;
        ensure!(group.names() == names, "service family changed");
        let unit_dir = super::service_identity::recorded_dir(record)?;
        let mut units = vec![];
        for name in [&names.management_unit, &names.bus_unit] {
            units.push(Registration {
                name: name.clone(),
                path: Some(super::service_identity::path_for(&unit_dir, name)),
            });
        }
        #[cfg(target_os = "linux")]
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
}

fn receipts_root() -> Result<PathBuf> {
    let home = crate::config::paths::home_dir().context("No user home")?;
    #[cfg(windows)]
    let root = super::layout::windows::uninstall_receipts(&home)?;
    #[cfg(not(windows))]
    let root = home.join(".cutex-uninstall");
    Ok(root)
}

fn receipt_location(id: Uuid) -> Result<PathBuf> {
    Ok(receipts_root()?.join(id.to_string()).join("receipt.json"))
}

/// A canonical data path may be the target of a legacy mapping. Neither
/// the mapping nor its target is owned by this uninstall transaction.
fn removable_home(user: &Path, data: &Path) -> Result<bool> {
    let mut direct = false;
    for name in [".cutex", ".tethys-une"] {
        let candidate = user.join(name);
        direct |= same_path(data, &candidate);
        match fs::symlink_metadata(candidate) {
            Ok(meta) if is_link(&meta) => return Ok(false),
            Ok(_) => (),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(direct)
}

fn check_data_scope(user: &Path, data: &Path, deleting: bool) -> Result<()> {
    if deleting {
        ensure!(
            removable_home(user, data)?,
            "linked or external data must be retained"
        );
    } else if ![".cutex", ".tethys-une"]
        .iter()
        .any(|name| same_path(data, &user.join(name)))
    {
        // Only a retained instance may use the physical default spelling.
        // Removal still needs the original direct-name proof above.
        #[cfg(windows)]
        {
            let profile = super::layout::windows::default_parent(user)?;
            if profile != user {
                for name in [".cutex", ".tethys-une"] {
                    let slot = profile.join(name);
                    if same_path(data, &slot)
                        && super::layout::checked_directory(&slot)?
                        && super::layout::checked_directory(data)?
                        && crate::config::identity::same_root(data, &slot)?
                    {
                        return Ok(());
                    }
                }
            }
        }
        let legacy = user.join(".cutex");
        ensure!(
            is_link(&fs::symlink_metadata(&legacy)?)
                && crate::config::identity::Root::open(&legacy)?.path == data,
            "unknown external instance"
        );
    }
    Ok(())
}

/// The worker can only remove direct descendants of the two authorized
/// roots. Even an old receipt cannot promote a user project into a target.
fn validate_scope(receipt: &Receipt) -> Result<()> {
    let user = crate::config::paths::home_dir().context("No user home")?;
    let base = &receipt.base.path;
    let data = &receipt.home;
    ensure!(
        receipt.base.directory
            && base.is_absolute()
            && !base
                .components()
                .any(|c| c == std::path::Component::ParentDir)
            && !within(&user, base)
            && !within(base, data)
            && !within(data, base)
            && !within(&user, data),
        "unsafe uninstall roots"
    );
    check_data_scope(&user, data, receipt.data_root.is_some())?;
    ensure!(
        receipt
            .data_root
            .as_ref()
            .is_none_or(|t| t.path == *data && t.directory),
        "wrong uninstall data root"
    );
    let mut unique = BTreeSet::new();
    for t in &receipt.cleanup {
        let path = &t.path;
        let name = path.file_name().context("missing removal name")?;
        ensure!(
            unique.insert(path)
                && !path
                    .components()
                    .any(|c| c == std::path::Component::ParentDir),
            "duplicate or unsafe removal"
        );
        let managed =
            path.parent() == Some(base.as_path()) && INSTALL_ENTRIES.iter().any(|n| name == *n);
        let authorized_data =
            receipt.data_root.is_some() && path.parent() == Some(data.as_path()) && name != "wt";
        let legacy = path == &user.join(".local/bin/cutex") && !t.directory;
        ensure!(
            managed || authorized_data || legacy,
            "unapproved cleanup target"
        );
    }
    ensure!(
        receipt.completed.iter().all(|p| unique.contains(p)),
        "invalid cleanup progress"
    );
    Ok(())
}

fn seal(receipt: &Receipt) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&(
            &receipt.operation_id,
            &receipt.base,
            &receipt.home,
            &receipt.record,
            &receipt.cleanup,
            &receipt.bin_programs,
            &receipt.aliases,
            &receipt.data_root
        ))?)
    ))
}

fn bin_inventory(layout: &Layout, record: &InstallRecord) -> Result<Vec<Target>> {
    #[cfg(windows)]
    {
        let pair = super::program_pair::ProgramPair::for_release(&record.active_release)?;
        let dir = layout.bin_dir();
        let main = target(&dir.join(pair.main_name()), false)?;
        let companion = target(&dir.join(pair.facade_name()), false)?;
        let alias = dir.join(if pair.main_name() == "cutex.exe" {
            "tethys-une-core.exe"
        } else {
            "cutex.exe"
        });
        let mut owned = Vec::new();
        // A skipped CLI name may be a foreign directory, junction or
        // inaccessible object. Only collect a proven hard link to the main.
        if fs::symlink_metadata(&alias).is_ok_and(|m| m.is_file() && !is_link(&m)) {
            if let Ok(alias) = target(&alias, false) {
                if alias.key == main.key {
                    owned.push(alias);
                }
            }
        }
        owned.extend([main, companion]);
        Ok(owned)
    }
    #[cfg(not(windows))]
    {
        let _ = (layout, record);
        Ok(vec![])
    }
}

fn remove_bin(item: &Target, receipt: &Receipt) -> Result<()> {
    if !item.path.try_exists()? {
        return Ok(());
    }
    validate_target(item)?;
    ensure!(item.directory, "unexpected bin type");
    let layout = Layout::at(&receipt.base.path);
    // A legacy receipt only identifies bin itself. Rebuild the list while
    // the original release can still prove ownership, never recurse into bin.
    let legacy;
    let programs = if let Some(programs) = &receipt.bin_programs {
        programs
    } else {
        ensure!(
            layout.verify_install()? == receipt.record,
            "legacy bin cannot be verified"
        );
        legacy = bin_inventory(&layout, &receipt.record)?;
        &legacy
    };
    for file in programs {
        ensure!(
            file.path.parent() == Some(item.path.as_path())
                && !file.directory
                && file.path.file_name().is_some_and(|name| [
                    "cutex.exe",
                    "cutex-mcp.exe",
                    "tethys-une-core.exe"
                ]
                .iter()
                .any(|s| name == *s)),
            "unsafe stable program"
        );
        remove_target(file)?;
    }
    remove_empty(item)
}

fn remove_aliases(layout: &Layout, user: &Path, receipt: &Receipt) -> Result<()> {
    let actual = super::aliases::uninstall_preview(layout, user)?;
    if let Some(approved) = &receipt.aliases {
        ensure!(
            actual.iter().all(|path| approved.contains(path)),
            "CLI ownership changed after preview"
        );
    }
    super::aliases::uninstall(layout, user)
}

fn scheduled_receipt(
    plan: Plan,
    remove_data: bool,
    id: Uuid,
    helper: &Path,
    parent: Option<(u32, chrono::DateTime<chrono::Utc>)>,
) -> Receipt {
    let mut cleanup = plan.install;
    cleanup.sort_by_key(
        |entry| match entry.path.file_name().and_then(|s| s.to_str()) {
            Some("upgrade") => 2,
            Some("install.json") => 1,
            _ => 0,
        },
    );
    let data_root = if remove_data {
        plan.data.map(|data| {
            cleanup.extend(data.entries);
            data.root
        })
    } else {
        None
    };
    Receipt {
        schema: SCHEMA.into(),
        operation_id: id,
        status: "scheduled".into(),
        base: plan.base,
        record: plan.record,
        home: plan.home,
        cleanup,
        bin_programs: Some(plan.bin_programs),
        aliases: Some(plan.aliases),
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
        parent,
    }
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
    let pid = std::process::id();
    let helper = dir.join(CUTEX_EXE);
    let mut receipt = scheduled_receipt(
        plan,
        remove_data,
        id,
        &helper,
        Some((pid, crate::platform::process::process_started_at(pid)?)),
    );
    validate_scope(&receipt)?;
    let layout = Layout::at(&receipt.base.path);
    let removal = Removal::start(
        &layout,
        &receipt.home,
        &receipt.record,
        &id.to_string(),
        &seal(&receipt)?,
        false,
    )?;
    removal.prepare(|| {
        fs::create_dir_all(&root)?;
        ensure!(
            super::layout::checked_directory(&root)?,
            "untrusted receipt root"
        );
        target(&root, true)?;
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(dir)?;
        #[cfg(unix)]
        {
            // Persist both directory entries before the registry can say "ready".
            crate::config::atomic::sync_parent_dir_after_atomic_replace(&root)?;
            crate::config::atomic::sync_parent_dir_after_atomic_replace(dir)?;
        }
        #[cfg(windows)]
        let _ = crate::platform::private_fs::secure_directory(dir)?;
        save(&path, &receipt)?;
        copy_helper(&std::env::current_exe()?, &helper)
    })?;
    let mut command = Command::new(helper);
    command
        .args(["uninstall", "--resume", &id.to_string()])
        .current_dir(dir);
    if let Err(err) = start_worker(command, dir) {
        receipt.status = "failed".into();
        receipt.failure = Some(issue("cleanupLaunchFailed", true, format!("{err:#}")));
        let error = match save(&path, &receipt) {
            Ok(()) => err,
            Err(save_error) => {
                err.context(format!("could not record launch failure: {save_error:#}"))
            }
        };
        return Ok((path, Some(error)));
    }
    Ok((path, None))
}

fn copy_helper(exe: &Path, helper: &Path) -> Result<()> {
    let mut source = fs::File::open(exe)?;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o700);
    }
    let mut file = options.open(helper)?;
    io::copy(&mut source, &mut file)?;
    file.sync_all()?;
    drop(file);
    #[cfg(unix)]
    crate::config::atomic::sync_parent_dir_after_atomic_replace(helper)?;
    ensure!(
        super::manifest::file_sha256_hex(exe)? == super::manifest::file_sha256_hex(helper)?,
        "uninstall helper copy changed"
    );
    Ok(())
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
    // Detached workers have no console. Derive the notice from sealed fields
    // on every write, including upgrades from a receipt without the notice.
    #[derive(Serialize)]
    struct Report<'a> {
        #[serde(flatten)]
        receipt: &'a Receipt,
        #[serde(rename = "retainedData", skip_serializing_if = "Option::is_none")]
        retained_data: Option<Value>,
    }
    let report = Report {
        receipt,
        retained_data: receipt
            .data_root
            .is_none()
            .then(|| retained_data(&receipt.home)),
    };
    crate::config::atomic::write_private_pretty_json_atomic(path, &report, "uninstall receipt")
}

/// Only the installed backend can retire a damaged *unstarted* handoff.
/// A usable helper remains the sole entry point for executing a sealed plan.
/// Returns true only for a matching receipt that still awaits its parent.
fn require_incomplete(path: &Path, id: Uuid, expected: &str, exe: &Path) -> Result<bool> {
    let dir = path.parent().context("missing receipt directory")?;
    if !super::layout::checked_directory(dir)? {
        return Ok(false);
    }
    target(dir, true)?;
    // The launcher opens cleanup.log before spawn. Even a manually invoked
    // worker opens operation.lock before it can contend for the registry.
    // Refuse ambiguous evidence of a worker, including stale locks and links.
    for name in ["cleanup.log", "operation.lock"] {
        ensure!(
            fs::symlink_metadata(dir.join(name))
                .is_err_and(|error| error.kind() == io::ErrorKind::NotFound),
            "uninstall {id} may already have a worker"
        );
    }
    let ordinary = |path: &Path| -> Result<bool> {
        match fs::symlink_metadata(path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error.into()),
            Ok(meta) => {
                ensure!(
                    meta.is_file() && !is_link(&meta),
                    "untrusted uninstall file"
                );
                target(path, false)?;
                Ok(true)
            }
        }
    };
    let helper = dir.join(CUTEX_EXE);
    let copied = ordinary(&helper)?;
    if !ordinary(path)? {
        ensure!(!copied, "uninstall receipt disappeared");
        return Ok(false);
    }
    ensure!(
        fs::metadata(path)?.len() <= 16 * 1024 * 1024,
        "oversized uninstall receipt"
    );
    let receipt: Receipt = serde_json::from_slice(&fs::read(path)?)?;
    ensure!(
        receipt.schema == SCHEMA
            && receipt.operation_id == id
            && seal(&receipt)? == expected
            && !receipt.services_done
            && receipt.completed.is_empty()
            && receipt.parent.is_some()
            && receipt.status == "scheduled"
            && receipt.failure.is_none(),
        "uninstall receipt changed or worker already started"
    );
    ensure!(
        !copied
            || super::manifest::file_sha256_hex(exe)? != super::manifest::file_sha256_hex(&helper)?,
        "run the exact retry command stored in the receipt"
    );
    Ok(true)
}

fn cancel_preparation(layout: &Layout, id: Uuid, path: &Path, launched: &Path) -> Result<()> {
    let user = crate::config::paths::home_dir().context("No user home")?;
    Removal::recover_preparation(&user, layout, &id.to_string(), |expected| {
        let record = layout.verify_install()?;
        #[cfg(windows)]
        super::program_pair::require_regular_file(launched)?;
        let exe = clean_windows_path(launched.canonicalize()?);
        let active = layout.release_executable(&record.active_release);
        let stable = layout.service_executable();
        let installed = same_path(&exe, &clean_windows_path(active.canonicalize()?))
            || same_path(&exe, &clean_windows_path(stable.canonicalize()?));
        // Canonicalization preserves separate hard-link names. Only the
        // registered command slot can stand in for the renamed stable main.
        #[cfg(windows)]
        let installed = installed
            || (same_path(&exe, &layout.bin_dir().join(CUTEX_EXE))
                && target(&exe, false)?.key == target(&stable, false)?.key);
        ensure!(installed, "not the active installed backend");
        require_incomplete(path, id, expected, &exe)
    })
}

fn resume_operation(id: Uuid, json_output: bool) -> Result<()> {
    let path = receipt_location(id)?;
    let dir = path.parent().context("no receipt directory")?;
    let launched = std::env::current_exe()?;
    let exe = clean_windows_path(launched.canonicalize()?);
    if !same_path(&exe, &dir.join(CUTEX_EXE)) {
        let layout = Layout::detect_checked()?.context("missing original installation")?;
        cancel_preparation(&layout, id, &path, &launched)?;
        return report(
            json!({"status":"aborted", "operationId":id, "reason":"preparationInterrupted"}),
            true,
        );
    }
    resume_worker(id, path, json_output, execute)
}

#[cfg(any(windows, test))]
fn windows_shutdown_retry(id: Uuid, detail: &str) -> String {
    format!(
        "{detail}. The previous worker already confirmed shutdown. A retry will not stop services again. \
         In Task Scheduler, check the account, executable and arguments against this installation. \
         Have an administrator disable and unregister only a task confirmed to belong to this installation. \
         Close its launchers and wait for the supervisor and its children to exit. Never end a process by PID alone. \
         If ownership or shutdown is uncertain, preserve the receipt and supervisor status for support. \
         Once shutdown is confirmed, use the verified original receipt helper with uninstall --resume {id}."
    )
}

#[cfg(test)]
#[test]
fn windows_shutdown_retry_uses_the_original_uninstall_operation() {
    let id = Uuid::new_v4();
    let detail = windows_shutdown_retry(id, "serviceStopFailed: supervisor still registered");
    assert!(detail.starts_with("serviceStopFailed: supervisor still registered"));
    assert!(detail.contains("will not stop services again"));
    assert!(detail.contains("confirmed to belong to this installation"));
    assert!(detail.contains("Never end a process by PID alone"));
    assert!(detail.contains(&format!(
        "original receipt helper with uninstall --resume {id}"
    )));
}

fn resume_worker(
    id: Uuid,
    path: PathBuf,
    json_output: bool,
    execute: impl FnOnce(&Path, &mut Receipt, &mut Removal) -> Result<()>,
) -> Result<()> {
    let dir = path.parent().context("no receipt directory")?;
    ensure!(
        super::layout::checked_directory(dir)? && fs::symlink_metadata(&path)?.is_file(),
        "untrusted uninstall receipt"
    );
    target(dir, true)?;
    target(&path, false)?;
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
    let user = crate::config::paths::home_dir().context("No user home")?;
    if receipt.status == "completed"
        && super::identity::projection(&user)?
            .1
            .is_none_or(|r| r.run_id != id.to_string())
    {
        return Ok(());
    }
    validate_scope(&receipt)?;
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
    let layout = Layout::at(&receipt.base.path);
    let mut removal = Removal::start(
        &layout,
        &receipt.home,
        &receipt.record,
        &id.to_string(),
        &seal(&receipt)?,
        true,
    )?;
    let result = match fs2::FileExt::try_lock_exclusive(&base_lock) {
        Ok(()) => execute(&path, &mut receipt, &mut removal),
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
        let stop_failed = error.to_string() == "serviceStopFailed";
        let detail = format!("{error:#}");
        #[cfg(windows)]
        let detail = if stop_failed && (receipt.services_done || removal.confirmed("services")) {
            windows_shutdown_retry(id, &detail)
        } else {
            detail
        };
        issue(
            if stop_failed {
                "serviceStopFailed"
            } else {
                "cleanupFailed"
            },
            true,
            detail,
        )
    });
    save(&path, &receipt)?;
    if result.is_ok() {
        removal.finish(receipt.data_root.is_some())?;
    }
    if receipt.data_root.is_none() {
        report(
            json!({"status": receipt.status, "receiptPath": path, "retainedData": retained_data(&receipt.home)}),
            json_output,
        )?;
    }
    result
}

fn execute(path: &Path, receipt: &mut Receipt, removal: &mut Removal) -> Result<()> {
    execute_with(path, receipt, removal, &RealExec)
}

fn execute_with(
    path: &Path,
    receipt: &mut Receipt,
    removal: &mut Removal,
    exec: &dyn Exec,
) -> Result<()> {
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
    // A saved checkpoint describes the previous worker. The scheduler and
    // processes can change independently while the installation lock is free.
    #[cfg(windows)]
    if receipt.services_done {
        require_windows_shutdown(&layout, exec).context("serviceStopFailed")?;
    }
    if receipt.services_done && !removal.confirmed("aliases") {
        // A legacy receipt may have withdrawn its units. Require a fresh
        // negative observation before continuing with program removal.
        ensure!(
            layout.verify_install()? == receipt.record,
            "legacy installation changed"
        );
        let user = crate::config::paths::home_dir().context("No user home")?;
        #[cfg(not(windows))]
        {
            let dir = super::service_identity::recorded_dir(&receipt.record)?;
            super::service_identity::check_vacant(
                &dir,
                &service_names(&receipt.record)?,
                dir == super::service_identity::default_dir()?,
                exec,
            )?;
        }
        removal.mark("aliases", false)?;
        remove_aliases(&layout, &user, receipt)?;
        removal.mark("aliases", true)?;
    }
    if !receipt.services_done {
        if let Some(programs) = receipt.bin_programs.as_ref() {
            ensure!(
                bin_inventory(&layout, &receipt.record)?
                    .iter()
                    .map(|p| (&p.path, p.key))
                    .eq(programs.iter().map(|p| (&p.path, p.key))),
                "stable program changed after preview"
            );
        }
        removal.mark("services", false)?;
        ensure!(
            layout.read_install()? == receipt.record,
            "installationChanged"
        );
        verify_install_layout(&layout, &receipt.record)?;
        let user = crate::config::paths::home_dir().context("No user home")?;
        let needs_stop = !removal.confirmed("services");
        if needs_stop {
            stop_services(&layout, &receipt.record, &receipt.home, exec)
                .context("serviceStopFailed")?;
        }
        // Also covers an already absent registration and a crash after
        // confirming services but before saving the alias checkpoint.
        #[cfg(windows)]
        require_windows_shutdown(&layout, exec).context("serviceStopFailed")?;
        if needs_stop {
            removal.mark("services", true)?;
        }
        removal.mark("aliases", false)?;
        remove_aliases(&layout, &user, receipt)?;
        removal.mark("aliases", true)?;
        receipt.services_done = true;
        save(path, receipt)?;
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
    let mut items = receipt.cleanup.clone();
    items.sort_by_key(|item| {
        if item.path == layout.bin_dir() {
            0
        } else if item.path == layout.upgrade_dir() {
            2
        } else {
            1
        }
    });
    let user = crate::config::paths::home_dir().context("No user home")?;
    for item in items {
        if receipt.completed.contains(&item.path) {
            continue;
        }
        if item.path.parent() == Some(receipt.home.as_path()) {
            check_data_scope(&user, &receipt.home, true)?;
        }
        if item.path == layout.upgrade_dir() {
            removal.unlock_install()?;
        }
        let key = item.path.to_str().context("invalid receipt target")?;
        removal.mark(key, false)?;
        if item.path
            == crate::config::paths::home_dir()
                .context("No user home")?
                .join(".local/bin/cutex")
        {
            ensure!(
                fs::symlink_metadata(&item.path)
                    .is_err_and(|e| e.kind() == io::ErrorKind::NotFound),
                "legacy launcher not owned"
            );
        } else if item.path == layout.bin_dir() {
            remove_bin(&item, receipt)?;
        } else {
            remove_target(&item)?;
        }
        removal.mark(key, true)?;
        receipt.completed.push(item.path);
        save(path, receipt)?;
    }
    if let Some(root) = &receipt.data_root {
        check_data_scope(&user, &receipt.home, true)?;
        remove_empty(root)?;
    }
    removal.unlock_install()?;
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

#[cfg(windows)]
fn require_windows_shutdown(layout: &Layout, exec: &dyn Exec) -> Result<()> {
    use super::supervisor::{self, task};

    ensure!(task::inspect(exec)?.is_empty(), "supervisor still registered");
    if !super::layout::checked_directory(&layout.supervisor_dir())? {
        // The run directory may already have been removed by a prior worker.
        return Ok(());
    }
    for path in [supervisor::lock_path(layout), supervisor::status_path(layout)] {
        match fs::symlink_metadata(path) {
            Ok(m) => ensure!(m.is_file() && !is_link(&m), "invalid supervisor file"),
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
    }
    ensure!(
        !supervisor::running_checked(layout)?,
        "supervisor still running"
    );
    task::require_children_stopped(layout)
}

fn stop_services(
    layout: &Layout,
    record: &InstallRecord,
    home: &Path,
    exec: &dyn Exec,
) -> Result<()> {
    let names = service_names(record)?;
    let units = registrations(layout, record, &names, home, exec)?;
    #[cfg(windows)]
    if !units.is_empty() {
        super::supervisor::task::uninstall(layout, &names.task_name, false, exec)?;
    }
    #[cfg(not(windows))]
    {
        let group = super::service_identity::verify(layout, exec)?;
        #[cfg(target_os = "linux")]
        if units.len() > 2 {
            super::service_identity::recheck(&group, exec)?;
            crate::components::job_service::uninstall_unit(exec, false)?;
        }
        super::service_identity::remove_unix(&group, exec)?;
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

#[cfg(all(test, any(windows, target_os = "linux")))]
pub(super) mod renamed_tests;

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
    fn retained_notice_quotes_the_physical_path_and_never_suggests_unlinking_it() -> Result<()> {
        #[cfg(unix)]
        let (home, quoted) = (r"/home/O'Brien/.cutex", r"'/home/O'\''Brien/.cutex'");
        #[cfg(windows)]
        let (home, quoted) = (r"\\?\D:\O'Brien\.cutex", r"'D:\O''Brien\.cutex'");
        let notice = retained_data(Path::new(home));
        assert_eq!(notice["path"], home);
        let human = report_text(json!({"retainedData": notice}), false)?;
        assert!(human.contains(&format!("instance forget-missing --data-dir {quoted}")));
        #[cfg(unix)]
        {
            assert!(human.contains(&format!("rmdir {quoted}")));
            assert!(!human.contains("rm ~/.cutex"));
        }
        #[cfg(windows)]
        {
            assert!(!human.contains(r"\\?\"));
            assert!(human.contains(&format!("::Delete({quoted}, $false)")));
            assert!(!human.contains(r#"%USERPROFILE%\.cutex"#));
        }
        Ok(())
    }

    #[test]
    fn linked_data_notice_survives_preview_block_and_detached_completion() -> Result<()> {
        let home = Path::new(r"D:\Shared data\Actual instance");
        let notice = retained_data(home);
        let problem = protected_data_issue(home);
        assert_eq!(problem["blocking"], false);
        let preview = json!({"issues": [problem], "retainedData": notice});
        let issues = preview["issues"].as_array().unwrap();
        assert!(blocking_issues(issues, false).is_empty());
        let blocking = blocking_issues(issues, true);
        assert_eq!(blocking.len(), 1);
        assert_eq!(blocking[0]["blocking"], true);
        assert_eq!(issues[0]["blocking"], false);
        let human = report_text(preview.clone(), false)?;
        assert!(human.contains("--remove-data blocks the entire uninstall"));
        assert!(human.contains("uninstall --apply without --remove-data"));
        for value in [
            preview,
            json!({"status":"blocked","issues":blocking,"retainedData":notice}),
            json!({"status":"scheduled","receiptPath":"receipt.json","retainedData":notice}),
            json!({"status":"failed","retainedData":notice}),
            json!({"status":"completed","retainedData":notice}),
        ] {
            let wire: Value = serde_json::from_str(&report_text(value.clone(), true)?)?;
            assert_eq!(wire, value);
            assert_eq!(wire["retainedData"]["path"], json!(home));
            let human = report_text(value.clone(), false)?;
            assert!(human.contains(home.to_str().unwrap()));
            assert!(human.contains("back up"));
            assert!(human.contains("Never delete through a link or junction"));
            assert!(human
                .contains("instance forget-missing --data-dir 'D:\\Shared data\\Actual instance'"));
            assert!(human.contains("--apply <digest> --confirm-stopped"));
            #[cfg(unix)]
            assert!(human.contains("rm ~/.cutex"));
            #[cfg(windows)]
            {
                assert!(human.contains(r#"rmdir "%USERPROFILE%\.cutex" without /s"#));
                assert!(human
                    .contains("Never use Remove-Item -Recurse on a junction in PowerShell 5.1"));
            }
            if value["status"] == "scheduled" {
                assert!(human.contains("Uninstall scheduled"));
                assert!(human.contains("receipt.json"));
                assert!(!human.contains("Uninstall completed"));
            }
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn interrupted_worker_copy_cannot_retarget_or_replace_a_ready_worker() -> Result<()> {
        let user = scratch();
        let (_, layout) = super::super::identity::test_install(&user, "0.2.9")?;
        let id = Uuid::new_v4();
        let dir = user.join(".cutex-uninstall").join(id.to_string());
        let path = dir.join("receipt.json");
        let helper = dir.join(CUTEX_EXE);
        let exe = layout.release_executable("0.2.9");
        let mut receipt = Receipt {
            schema: SCHEMA.into(),
            operation_id: id,
            status: "scheduled".into(),
            base: target(&layout.base, true)?,
            record: layout.verify_install()?,
            home: user.join(".cutex"),
            cleanup: Vec::new(),
            bin_programs: Some(Vec::new()),
            aliases: Some(Vec::new()),
            data_root: None,
            services_done: false,
            completed: Vec::new(),
            failure: None,
            retry: Vec::new(),
            parent: Some((1, chrono::Utc::now())),
        };
        let expected = seal(&receipt)?;
        assert!(!require_incomplete(&path, id, &expected, &exe)?);
        fs::create_dir_all(&dir)?;
        assert!(!require_incomplete(&path, id, &expected, &exe)?);
        save(&path, &receipt)?;
        let stored: Value = serde_json::from_slice(&fs::read(&path)?)?;
        assert_eq!(stored["retainedData"], retained_data(&receipt.home));
        let decoded: Receipt = serde_json::from_value(stored)?;
        assert_eq!(seal(&decoded)?, expected);
        assert!(require_incomplete(&path, id, &expected, &exe)?);
        assert!(require_incomplete(&path, Uuid::new_v4(), &expected, &exe).is_err());
        receipt.data_root = Some(target(&receipt.home, true)?);
        save(&path, &receipt)?;
        let stored: Value = serde_json::from_slice(&fs::read(&path)?)?;
        assert!(stored.get("retainedData").is_none());
        assert!(require_incomplete(&path, id, &expected, &exe).is_err());
        receipt.data_root = None;
        save(&path, &receipt)?;
        copy_helper(&exe, &helper)?;
        assert!(require_incomplete(&path, id, &expected, &exe).is_err());
        fs::write(&helper, b"x")?;
        assert!(require_incomplete(&path, id, &expected, &exe)?);
        receipt.parent = None;
        save(&path, &receipt)?;
        assert!(require_incomplete(&path, id, &expected, &exe).is_err());
        assert!(copy_helper(&exe, &helper).is_err());
        assert_eq!(fs::read(&helper)?, b"x");
        receipt.parent = Some((1, chrono::Utc::now()));
        save(&path, &receipt)?;
        fs::write(dir.join("operation.lock"), b"")?;
        assert!(require_incomplete(&path, id, &expected, &exe).is_err());
        fs::remove_dir_all(user)?;
        Ok(())
    }

    #[cfg(windows)]
    #[test]
    fn windows_uninstall_retains_but_cannot_delete_data_below_a_profile_junction() -> Result<()> {
        let root = scratch();
        let physical = root.join("moved");
        let user = root.join("profile");
        fs::create_dir(&physical)?;
        crate::platform::shared_assets::link_directory(&physical, &user)?;
        for name in [".tethys-une", ".cutex"] {
            let slot = physical.join(name);
            fs::create_dir(&slot)?;
            let data = slot.canonicalize()?;
            fs::write(data.join("marker"), "keep")?;
            check_data_scope(&user, &data, false)?;
            assert!(check_data_scope(&user, &data, true).is_err());
            assert!(!removable_home(&user, &data)?);
            assert!(removable_home(&physical, &data)?);
            let nested = data.join("nested");
            fs::create_dir(&nested)?;
            assert!(check_data_scope(&user, &nested, false).is_err());
            assert_eq!(fs::read_to_string(data.join("marker"))?, "keep");
            fs::remove_dir_all(slot)?;
        }
        let external = root.join("external");
        fs::create_dir(&external)?;
        let slot = physical.join(".tethys-une");
        crate::platform::shared_assets::link_directory(&external, &slot)?;
        for path in [&slot, &external] {
            assert!(check_data_scope(&user, path, false).is_err());
            assert!(check_data_scope(&user, path, true).is_err());
        }
        fs::remove_dir(&slot)?;
        fs::remove_dir(&user)?;
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn uninstall_retains_compatibility_links_and_external_data() -> Result<()> {
        for external in [false, true] {
            let user = scratch();
            let legacy = user.join(".cutex");
            let data = user.join(if external { "external" } else { ".tethys-une" });
            fs::create_dir(&data)?;
            fs::write(data.join("keep"), b"owner data")?;
            assert_eq!(removable_home(&user, &data)?, !external);
            std::os::unix::fs::symlink(&data, &legacy)?;
            let bound = crate::config::identity::Root::open(&legacy)?;
            let notice = retained_data(&bound.path);
            assert_eq!(notice["path"], json!(data));
            assert_ne!(notice["path"], json!(legacy));
            check_data_scope(&user, &data, false)?;
            assert!(check_data_scope(&user, &data, true).is_err());
            assert!(check_data_scope(&user, &legacy, true).is_err());
            assert!(check_data_scope(&user, &user.join("other"), false).is_err());
            assert_eq!(fs::read_link(&legacy)?, data);
            assert_eq!(fs::read(data.join("keep"))?, b"owner data");
            fs::remove_dir_all(user)?;
        }
        Ok(())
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
