//! Read-only manager evidence. Never include raw command output (which can
//! contain environment values) in an error or the stored observation.
use super::*;
use std::collections::BTreeMap;

fn query(exec: &dyn Exec, program: &str, args: &[&str]) -> Result<String> {
    exec.run(
        program,
        &args.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
    )
    .map_err(|_| anyhow::anyhow!("could not inspect the user service manager ({program})"))
}

pub(super) fn absent(names: &[&str], exec: &dyn Exec) -> Result<()> {
    if cfg!(target_os = "macos") {
        let jobs = query(exec, "launchctl", &["list"])?;
        for &unit in names {
            let label = launchd::label_for_unit(unit);
            ensure!(
                !jobs
                    .lines()
                    .any(|row| row.split_whitespace().last() == Some(&label)),
                "launchd job already registered: {label}"
            );
        }
    } else {
        for command in ["list-unit-files", "list-units"] {
            let listing = query(
                exec,
                "systemctl",
                &[
                    "--user",
                    command,
                    "--all",
                    "--type=service",
                    "--no-legend",
                    "--no-pager",
                    "--plain",
                ],
            )?;
            for &name in names {
                ensure!(
                    !listing
                        .lines()
                        .any(|row| row.split_whitespace().next() == Some(name)),
                    "systemd unit already registered: {name}"
                );
            }
        }
    }
    Ok(())
}

pub(super) fn observe(
    program: &Path,
    path: &Path,
    name: &str,
    bus: &str,
    template: (&str, &Path),
    exec: &dyn Exec,
    cached: Option<(PathBuf, &mut bool)>,
) -> Result<Observation> {
    let args = if name == bus {
        "agent serve"
    } else {
        "management serve"
    };
    if cfg!(target_os = "macos") {
        return launch_job(program, path, name, args, template, exec);
    }
    let (template, _) = template;
    let fields=query(exec,"systemctl",&["--user","show",name,"--all","--no-pager",
        "--property=Id,LoadState,FragmentPath,DropInPaths,NeedDaemonReload,ExecStart,Environment,EnvironmentFiles,UnsetEnvironment,Restart,KillMode,Wants,After,UnitFileState,ActiveState,MainPID,ControlGroup"])?;
    let fields = complete_environment_files(fields);
    if let Some((old, stale)) = cached {
        if fields.lines().any(|line| line == "NeedDaemonReload=yes") {
            // Keep all ownership and effective property checks. Only the
            // previous command is allowed in the manager's stale definition.
            let result =
                systemd_with_reload(&old, path, name, bus, template, &fields, "yes", &real_node)?;
            ensure!(
                !result.running && !result.enabled,
                "stale service is not withdrawn"
            );
            *stale = true;
            return Ok(result);
        }
    }
    systemd(program, path, name, bus, template, &fields)
}

/// `systemctl show` prints EnvironmentFiles through its own formatter: one line
/// per entry, and nothing at all for an empty list, even with `--all`. Every
/// systemd release does this (v249, v252, v255 and v259 sources; observed on
/// 259.5). A missing line is therefore the empty list. A non-empty list always
/// prints a line, which the parser refuses (a value, or a repeated key), and the
/// loaded definition is pinned by the fragment text, FragmentPath, an empty
/// DropInPaths and NeedDaemonReload. No user D-Bus session is needed: `systemctl
/// --user` also works through the manager's private socket.
pub(super) fn complete_environment_files(show: String) -> String {
    if show.lines().any(|line| line.starts_with("EnvironmentFiles=")) {
        return show;
    }
    let mut show = show;
    if !show.is_empty() && !show.ends_with('\n') {
        show.push('\n');
    }
    show.push_str("EnvironmentFiles=\n");
    show
}

/// What `check_drop_ins` needs to know about one path component, read
/// without following links.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Node {
    pub uid: u32,
    pub mode: u32,
    pub kind: NodeKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum NodeKind {
    Dir,
    File,
    Symlink,
    Other,
}

#[cfg(unix)]
pub(super) fn real_node(path: &Path) -> std::io::Result<Node> {
    use std::os::unix::fs::MetadataExt;
    let meta = fs::symlink_metadata(path)?;
    let kind = meta.file_type();
    Ok(Node {
        uid: meta.uid(),
        mode: meta.mode(),
        kind: if kind.is_symlink() {
            NodeKind::Symlink
        } else if kind.is_dir() {
            NodeKind::Dir
        } else if kind.is_file() {
            NodeKind::File
        } else {
            NodeKind::Other
        },
    })
}

#[cfg(not(unix))]
pub(super) fn real_node(_: &Path) -> std::io::Result<Node> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "systemd drop-ins exist only on Unix",
    ))
}

/// Accept only type-level drop-ins that are as trusted as systemd itself.
/// Some distributions ship one for every user service (Fedora 44/45:
/// `/usr/lib/systemd/user/service.d/10-timeout-abort.conf`), so the list is
/// never empty there. An entry passes only if it is a `*.conf` directly in a
/// directory named exactly `service.d`, and every component from `/` down to
/// the file is owned by root, not writable by group or others, and not a
/// link. Ownership decides, not a fixed path, because XDG variables move the
/// user manager's search path. Unit-name or prefix directories
/// (`<unit>.service.d`, `tethys-.service.d`) and anything a user can write are
/// refused. The caller still checks every effective property, so an allowed
/// drop-in cannot change what is verified. The refusal names the drop-in;
/// systemd prints the list space-separated, so a path with a space fails as
/// fragments.
pub(super) fn check_drop_ins(
    value: &str,
    name: &str,
    node: &dyn Fn(&Path) -> std::io::Result<Node>,
) -> Result<()> {
    for entry in value.split_whitespace() {
        let path = Path::new(entry);
        if let Err(reason) = trusted_drop_in(path, node) {
            anyhow::bail!("unverified or overridden service {name}: drop-in {path:?} {reason}");
        }
    }
    Ok(())
}

fn trusted_drop_in(
    path: &Path,
    node: &dyn Fn(&Path) -> std::io::Result<Node>,
) -> std::result::Result<(), &'static str> {
    use std::path::Component;
    if !path.is_absolute()
        || path
            .components()
            .any(|c| !matches!(c, Component::RootDir | Component::Normal(_)))
    {
        return Err("is not a plain absolute path");
    }
    let file = path.file_name().and_then(|f| f.to_str()).unwrap_or("");
    let parent = path.parent().and_then(Path::file_name).and_then(|f| f.to_str());
    if parent != Some("service.d") {
        return Err("is not a type-level service.d drop-in");
    }
    if !file.ends_with(".conf") || file == ".conf" {
        return Err("is not a .conf file");
    }
    let mut chain: Vec<&Path> = path.ancestors().collect();
    chain.reverse();
    for (i, part) in chain.iter().enumerate() {
        let last = i + 1 == chain.len();
        let Ok(found) = node(part) else {
            return Err("cannot be inspected");
        };
        match found.kind {
            NodeKind::Symlink => return Err("goes through a symbolic link"),
            NodeKind::Dir if !last => {}
            NodeKind::File if last => {}
            _ => return Err("is not a regular file in plain directories"),
        }
        if found.uid != 0 {
            return Err("is not owned by root");
        }
        if found.mode & 0o022 != 0 {
            return Err("is writable by group or others");
        }
    }
    Ok(())
}

pub(super) fn systemd(
    program: &Path,
    path: &Path,
    name: &str,
    bus: &str,
    template: &str,
    show: &str,
) -> Result<Observation> {
    systemd_with_reload(program, path, name, bus, template, show, "no", &real_node)
}

/// `systemd` with the drop-in inspector supplied (tests).
#[cfg(test)]
pub(super) fn systemd_with_nodes(
    program: &Path,
    path: &Path,
    name: &str,
    bus: &str,
    template: &str,
    show: &str,
    node: &dyn Fn(&Path) -> std::io::Result<Node>,
) -> Result<Observation> {
    systemd_with_reload(program, path, name, bus, template, show, "no", node)
}

#[allow(clippy::too_many_arguments)]
fn systemd_with_reload(
    program: &Path,
    path: &Path,
    name: &str,
    bus: &str,
    template: &str,
    show: &str,
    reload: &str,
    node: &dyn Fn(&Path) -> std::io::Result<Node>,
) -> Result<Observation> {
    let mut fields = BTreeMap::new();
    for (key, value) in show.lines().filter_map(|line| line.split_once('=')) {
        ensure!(
            fields.insert(key, value).is_none(),
            "ambiguous manager response for {name}"
        );
    }
    let get = |key: &str| {
        fields
            .get(key)
            .copied()
            .with_context(|| format!("missing {key} for {name}"))
    };
    ensure!(
        get("Id")? == name
            && get("LoadState")? == "loaded"
            && Path::new(get("FragmentPath")?) == path,
        "unverified or overridden service {name}"
    );
    check_drop_ins(get("DropInPaths")?, name, node)?;
    ensure!(
        get("NeedDaemonReload")? == reload
            && get("EnvironmentFiles")?.is_empty()
            && get("UnsetEnvironment")?.is_empty(),
        "unverified or overridden service {name}"
    );
    let bus_role = name == bus;
    let args = if bus_role {
        "agent serve"
    } else {
        "management serve"
    };
    let exe = program;
    let exe = exe.to_str().context("non-UTF8 service executable")?;
    let start = get("ExecStart")?;
    let expected = format!("{{ path={exe} ; argv[]={exe} {args} ;");
    ensure!(
        start.starts_with(&expected) && start.matches("argv[]=").count() == 1,
        "unexpected effective command for {name}"
    );
    let kill_mode = if bus_role && !template.contains("\nKillMode=process\n") {
        "control-group"
    } else {
        "process"
    };
    ensure!(
        get("Restart")? == "on-failure" && get("KillMode")? == kill_mode,
        "unexpected restart or kill policy for {name}"
    );
    if !bus_role {
        for key in ["Wants", "After"] {
            ensure!(
                get(key)?.split_whitespace().any(|word| word == bus),
                "missing bus dependency for {name}"
            );
        }
    }
    let expected = template
        .lines()
        .filter_map(|line| line.strip_prefix("Environment="))
        .map(|v| {
            v.trim_matches('"')
                .replace("%%", "%")
                .replace("\\\"", "\"")
                .replace("\\\\", "\\")
        })
        .collect::<Vec<_>>();
    ensure!(
        split_environment(get("Environment")?)? == expected,
        "unexpected effective environment for {name}"
    );
    let enabled = match get("UnitFileState")? {
        "enabled" | "enabled-runtime" => true,
        "disabled" => false,
        _ => anyhow::bail!("unknown enablement for {name}"),
    };
    let pid = get("MainPID")?.parse::<u32>()?;
    let identity = match (get("ActiveState")?, pid) {
        ("inactive" | "failed", 0) => None,
        ("active", pid) if pid > 0 => Some((
            pid,
            linux_process(program, name, args, pid, get("ControlGroup")?)?,
        )),
        _ => anyhow::bail!("unsettled service {name}"),
    };
    Ok(Observation {
        name: name.into(),
        runtime: get("UnitFileState")? == "enabled-runtime",
        loaded_job: false,
        enabled,
        running: identity.is_some(),
        identity,
    })
}

fn split_environment(input: &str) -> Result<Vec<String>> {
    let mut result = Vec::new();
    let mut part = String::new();
    let mut quoted = false;
    let mut chars = input.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => part.push(chars.next().context("truncated environment")?),
            '"' => quoted = !quoted,
            ' ' if !quoted => {
                if !part.is_empty() {
                    result.push(std::mem::take(&mut part));
                }
            }
            _ => part.push(c),
        }
    }
    ensure!(!quoted, "malformed environment");
    if !part.is_empty() {
        result.push(part);
    }
    Ok(result)
}

fn linux_process(program: &Path, name: &str, args: &str, pid: u32, cgroup: &str) -> Result<String> {
    #[cfg(all(test, target_os = "linux"))]
    if let Some(identity) = super::tests::recovery::process(program, name, pid, cgroup) {
        return identity;
    }
    let proc = PathBuf::from(format!("/proc/{pid}"));
    let birth = || -> Result<String> {
        let stat = fs::read_to_string(proc.join("stat"))?;
        Ok(stat
            .rsplit_once(')')
            .and_then(|(_, tail)| tail.split_whitespace().nth(19))
            .context("missing process start time")?
            .parse::<u64>()?
            .to_string())
    };
    let started = birth()?;
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(
            fs::metadata(&proc)?.uid() == launchd::current_uid(),
            "service runs as another user"
        );
    }
    ensure!(
        cgroup.rsplit('/').next() == Some(name)
            && fs::read_to_string(proc.join("cgroup"))?
                .lines()
                .any(|line| line.splitn(3, ':').nth(2) == Some(cgroup)),
        "unexpected cgroup for {name}"
    );
    let exe = program;
    ensure!(
        fs::read_link(proc.join("exe"))? == exe.canonicalize()?,
        "unexpected process image for {name}"
    );
    let cmd = format!("{}\0{}\0", exe.display(), args.replace(' ', "\0"));
    ensure!(
        fs::read(proc.join("cmdline"))? == cmd.as_bytes() && birth()? == started,
        "service process changed: {name}"
    );
    Ok(started)
}

pub(super) fn launch_job(
    program: &Path,
    path: &Path,
    name: &str,
    args: &str,
    (template, home): (&str, &Path),
    exec: &dyn Exec,
) -> Result<Observation> {
    let label = launchd::label_for_unit(name);
    let uid = launchd::current_uid();
    let domain = launchd::domain(uid);
    let disabled = query(exec, "launchctl", &["print-disabled", &domain])?;
    let enabled = !disabled
        .lines()
        .any(|s| s.trim().starts_with(&format!("\"{label}\" => disabled")));
    let listing = query(exec, "launchctl", &["list"])?;
    let listed = listing
        .lines()
        .any(|row| row.split_whitespace().last() == Some(&label));
    let target = format!("{domain}/{label}");
    let output = exec.run("launchctl", &launchd::print_args(uid, &label));
    let details = match output {
        Err(e) if !listed && e.to_string().contains("Could not find service") => {
            return Ok(Observation {
                name: label,
                runtime: false,
                loaded_job: false,
                enabled,
                running: false,
                identity: None,
            });
        }
        Ok(text) if listed => text,
        _ => anyhow::bail!("could not verify loaded launchd job {label}"),
    };

    let lines: Vec<_> = details.lines().map(str::trim).collect();
    let has = |key: &str, value: &str| lines.iter().any(|s| *s == format!("{key} = {value}"));
    ensure!(
        has(&target, "{")
            && has("path", &path.to_string_lossy())
            && has("program", &program.to_string_lossy()),
        "launchd definition differs from the selected service {label}"
    );
    let list = lines
        .iter()
        .position(|s| *s == "arguments = {")
        .context("missing loaded arguments")?;
    let loaded = lines[list + 1..]
        .iter()
        .copied()
        .take_while(|s| *s != "}")
        .collect::<Vec<_>>();
    let exe = program.to_str().context("non-UTF8 service executable")?;
    ensure!(
        loaded
            == std::iter::once(exe)
                .chain(args.split_whitespace())
                .collect::<Vec<_>>(),
        "unexpected loaded arguments for {label}"
    );
    let env = lines
        .iter()
        .position(|s| *s == "environment = {")
        .context("missing launchd service environment")?;
    let entries = lines[env + 1..]
        .iter()
        .copied()
        .take_while(|s| *s != "}")
        .collect::<Vec<_>>();
    let base = program
        .parent()
        .and_then(Path::parent)
        .context("invalid launchd program path")?;
    // Compare the loaded value to the exact on-disk variant already checked.
    for prefix in ["CUTEX", "TETHYS_UNE"] {
        for (suffix, value) in [
            ("HOME", home.as_os_str()),
            ("INSTALL_BASE", base.as_os_str()),
            ("SERVICE_MANAGER", std::ffi::OsStr::new("launchd")),
        ] {
            let key = format!("{prefix}_{suffix}");
            let prefix = format!("{key} =>");
            let mut values = entries
                .iter()
                .filter_map(|s| s.strip_prefix(&prefix))
                .map(str::trim_start);
            let expected = template
                .contains(&format!("<key>{key}</key>"))
                .then(|| value.to_string_lossy());
            ensure!(
                values.next() == expected.as_deref() && values.next().is_none(),
                "unexpected loaded launchd environment for {label}"
            );
        }
    }
    let identity = if has("state", "running") {
        let pid = lines
            .iter()
            .find_map(|s| s.strip_prefix("pid = "))
            .context("missing launchd PID")?
            .parse::<u32>()?;
        ensure!(pid > 0, "invalid launchd PID");
        let get = || {
            query(
                exec,
                "ps",
                &["-p", &pid.to_string(), "-o", "uid=,lstart=,command="],
            )
        };
        let snapshot = get()?;
        ensure!(
            snapshot.split_whitespace().next() == Some(&uid.to_string())
                && snapshot.trim_end().ends_with(&format!(" {exe} {args}"))
                && snapshot == get()?,
            "launchd process changed"
        );
        Some((pid, snapshot))
    } else {
        ensure!(
            has("state", "not running") || has("state", "waiting"),
            "unsettled launchd job"
        );
        None
    };
    Ok(Observation {
        name: label,
        runtime: false,
        loaded_job: true,
        enabled,
        running: identity.is_some(),
        identity,
    })
}
