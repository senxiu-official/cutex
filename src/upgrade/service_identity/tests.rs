#[cfg(target_os = "linux")]
#[path = "tests/home.rs"]
mod home;

#[cfg(target_os = "linux")]
#[path = "tests/recovery.rs"]
pub(super) mod recovery;

use super::*;
use crate::upgrade::service::{fake::FakeExec, InstallOptions};

#[cfg(unix)]
#[test]
fn new_service_paths_are_private_even_under_group_writable_umask() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::os::unix::process::CommandExt;

    // Do not change the umask of concurrently running unit tests.
    const CHILD: &str = "CUTEX_TEST_SERVICE_UMASK_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.arg("new_service_paths_are_private_even_under_group_writable_umask")
            .env(CHILD, "1");
        unsafe {
            cmd.pre_exec(|| {
                libc::umask(0o002);
                Ok(())
            });
        }
        assert!(cmd.status().unwrap().success());
        return;
    }

    let root = std::env::temp_dir().join(format!("units-{}", uuid::Uuid::new_v4().simple()));
    let dir = root.join("services");
    create_service_dir(&dir).unwrap();
    let mode = |path: &Path| fs::symlink_metadata(path).unwrap().mode() & 0o777;
    assert_eq!(mode(&root), 0o700);
    assert_eq!(mode(&dir), 0o700);
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    create_service_dir(&dir).unwrap();
    assert_eq!(mode(&dir), 0o755, "do not chmod existing directories");
    let unit = dir.join("bus.service");
    publish_new(&unit, "first").unwrap();
    assert_eq!(mode(&unit), 0o600);
    assert!(publish_new(&unit, "second").is_err());
    assert_eq!(fs::read_to_string(&unit).unwrap(), "first");
    let link = dir.join("hardlink");
    fs::hard_link(&unit, &link).unwrap();
    assert!(stamp(&unit, false).is_err());
    fs::remove_file(link).unwrap();
    fs::set_permissions(&unit, fs::Permissions::from_mode(0o602)).unwrap();
    assert!(stamp(&unit, false).is_err());
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn predecessor_comments_are_separate_lines_for_both_service_formats() {
    let layout = Layout::at("/opt/test & service");
    let names = ServiceNames::default();
    for (had_home, variant) in [(true, "explicit-home"), (false, "implicit-home")] {
        for bus in [true, false] {
            let template = |mac| expected(&layout, &names, Some(Path::new("")), bus, mac);
            let plist = adopted(template(true), true, had_home);
            let prolog = plist.split_once("<!DOCTYPE plist ").unwrap().0;
            assert_eq!(
                prolog,
                format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n{}\n<!-- TethysUNE Core predecessor: {variant} -->\n",
                    launchd::PLIST_MARKER
                )
            );
            assert!(
                adopted(template(false), false, had_home).starts_with(&format!(
                    "{}\n# TethysUNE Core predecessor: {variant}\n[Unit]\n",
                    service::UNIT_MARKER
                ))
            );
            #[cfg(target_os = "macos")]
            {
                let dir = std::env::temp_dir().join(format!("plist-{}", uuid::Uuid::new_v4()));
                create_service_dir(&dir).unwrap();
                let path = dir.join("migrated.plist");
                publish_new(&path, &plist).unwrap();
                let out = std::process::Command::new("/usr/bin/plutil")
                    .arg("-lint")
                    .arg(&path)
                    .output()
                    .unwrap();
                fs::remove_dir_all(dir).unwrap();
                assert!(out.status.success(), "{out:?}");
            }
        }
    }
}

#[test]
fn launchd_validates_both_generations_of_the_complete_plist() {
    let layout = Layout::at("/opt/core test");
    let old = ServiceNames::default();
    let new = ServiceNames::fresh();
    let home = Path::new("");
    for bus in [true, false] {
        let current = expected(&layout, &new, Some(home), bus, true);
        let legacy = legacy_template(&expected(&layout, &old, Some(home), bus, true), true);
        let record:InstallRecord=serde_json::from_value(serde_json::json!({
            "schema":layout::INSTALL_SCHEMA,"os":"macos","serviceManager":"launchd","createdAt":"then",
            "channel":"release","activeRelease":"0.3.1","previousRelease":"r1"
        })).unwrap();
        let modern = Definition {
            layout: &layout,
            names: &new,
            home,
            bus,
            mac: true,
        };
        let prior = Definition {
            layout: &layout,
            names: &old,
            home,
            bus,
            mac: true,
        };
        assert!(modern.select(&current, false, &record).is_some());
        assert!(prior.select(&legacy, false, &record).is_some());
        assert!(modern.select(&legacy, false, &record).is_none());
        assert!(modern
            .select(&current.replace("serve", "unexpected"), false, &record)
            .is_none());
        let upgraded = prior.select(&legacy, true, &record).unwrap();
        assert!(upgraded.contains("<key>TETHYS_UNE_HOME</key>"));
        assert_eq!(prior.select(&upgraded, false, &record).unwrap(), upgraded);
        let rollback = InstallRecord {
            active_release: "r1".into(),
            previous_release: Some("0.3.1".into()),
            ..record
        };
        assert_eq!(prior.select(&upgraded, true, &rollback).unwrap(), legacy);
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
struct Fixture {
    root: PathBuf,
    options: InstallOptions,
    exec: FakeExec,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Fixture {
    fn new(names: ServiceNames) -> Self {
        let root = std::env::temp_dir().join(format!("units-{}", uuid::Uuid::new_v4().simple()));
        let payload = root.join("payload");
        fs::create_dir_all(&payload).unwrap();
        for file in [layout::CUTEX_EXE, layout::FACADE_EXE] {
            fs::write(payload.join(file), file).unwrap();
        }
        Self {
            options: InstallOptions {
                base: root.join("本地 test"),
                unit_dir: Some(root.join("units")),
                source_dir: payload,
                channel: "release".into(),
                no_start: false,
                dry_run: false,
                force: false,
                release: "r1".into(),
                names,
                cutex_home: Some(PathBuf::new()),
            },
            exec: FakeExec::default(),
            root,
        }
    }
    fn layout(&self) -> Layout {
        Layout::at(&self.options.base)
    }
    fn dir(&self) -> &Path {
        self.options.unit_dir.as_ref().unwrap()
    }
    fn install(&self) {
        service::install_with_id(&self.options, &self.exec, Some("i-test")).unwrap();
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn legacy_missing_names_preserve_the_only_group_and_unknown_fields() {
    let mut fixture = Fixture::new(ServiceNames::default());
    fixture.install();
    let layout = fixture.layout();
    let mut record = layout.read_install().unwrap();
    record.extra.remove("busUnit");
    record.extra.remove("managementUnit");
    record
        .extra
        .insert("unknownFuture".into(), serde_json::json!(true));
    layout.write_install(&record).unwrap();
    for unit in units(&ServiceNames::default()) {
        let p = fixture.dir().join(unit);
        fs::write(&p, legacy_template(&fs::read_to_string(&p).unwrap(), false)).unwrap();
    }
    let bus = fixture.dir().join(service::BUS_UNIT);
    let before = stamp(&bus, false).unwrap();
    fixture.options.names = ServiceNames::fresh();
    fixture.install();
    let after = layout.read_install().unwrap();
    assert_eq!(after.extra["installId"], "i-test");
    assert_eq!(after.extra["unknownFuture"], true);
    assert_eq!(after.extra["busUnit"], service::BUS_UNIT);
    assert_eq!(stamp(&bus, false).unwrap(), before);
    assert!(!fixture.dir().join(service::NEW_BUS_UNIT).exists());
    assert!(service::install_with_id(&fixture.options, &fixture.exec, Some("other")).is_err());
    assert!(fixture.exec.calls.lock().unwrap().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn fresh_writes_one_pair_and_recheck_rejects_changes() {
    let f = Fixture::new(ServiceNames::fresh());
    let layout = f.layout();
    let mut dry = f.options.clone();
    dry.dry_run = true;
    service::install(&dry, &f.exec).unwrap();
    assert!(!layout.base.exists() && !f.dir().exists());
    fs::create_dir_all(layout.upgrade_dir()).unwrap();
    f.install();
    let group = verify(&layout, &f.exec).unwrap();
    let bus = f.dir().join(service::NEW_BUS_UNIT);
    let api = f.dir().join(service::NEW_MANAGEMENT_UNIT);
    let original = fs::read_to_string(&bus).unwrap();
    for path in [&bus, &api] {
        let unit = fs::read_to_string(path).unwrap();
        for key in ["TETHYS_UNE_HOME", "CUTEX_HOME"] {
            assert!(unit.contains(&format!("Environment={key}=\n")));
        }
    }
    assert!(fs::read_to_string(&api).unwrap().contains(&format!(
        "Wants={}\nAfter={}",
        service::NEW_BUS_UNIT,
        service::NEW_BUS_UNIT
    )));
    let foreign = f.dir().join(service::BUS_UNIT);
    fs::write(&foreign, "unmanaged").unwrap();
    assert!(recheck(&group, &f.exec).is_err());
    assert!(remove_unix(&group, &f.exec).is_err());
    assert!(bus.exists() && api.exists());
    fs::remove_file(&foreign).unwrap();
    for replaced in [
        original.replace(" agent serve", " management serve"),
        original.replace("KillMode=process", "KillMode=mixed"),
        original.replace("TETHYS_UNE_HOME=", "TETHYS_UNE_HOME=/other"),
        format!("{original}\n[Service]\nExecStart=/other\n"),
    ] {
        fs::write(&bus, replaced).unwrap();
        assert!(service::uninstall(&layout, false, &f.exec).is_err());
        assert!(layout.is_managed() && api.exists());
    }
    fs::remove_file(&bus).unwrap();
    std::os::unix::fs::symlink(&api, &bus).unwrap();
    assert!(verify(&layout, &f.exec).is_err());
    fs::remove_file(&bus).unwrap();
    fs::write(&bus, original).unwrap();
    assert!(recheck(&group, &f.exec).is_err());
    let valid = verify(&layout, &f.exec).unwrap();
    remove_unix(&valid, &f.exec).unwrap();
    assert!(!bus.exists() && !api.exists() && layout.is_managed());
    assert!(f.exec.calls.lock().unwrap().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn conflicts_and_incomplete_programs_deny_control_before_mutation() {
    let mut f = Fixture::new(ServiceNames::fresh());
    let layout = f.layout();
    fs::create_dir_all(f.dir()).unwrap();
    let path = f.dir().join(service::MANAGEMENT_UNIT);
    fs::write(&path, service::UNIT_MARKER).unwrap();
    f.options.force = true;
    assert!(service::install(&f.options, &f.exec).is_err());
    assert!(!layout.base.exists());
    assert_eq!(fs::read_to_string(&path).unwrap(), service::UNIT_MARKER);
    fs::remove_file(path).unwrap();
    f.install();
    fs::remove_file(layout.release_dir("r1").join(layout::FACADE_EXE)).unwrap();
    assert!(verify(&layout, &f.exec).is_err());
    assert!(f.exec.calls.lock().unwrap().is_empty());
}

/// Opt-in on a host with a systemd user manager (`CUTEX_REAL_SYSTEMD_TEST=1`;
/// point XDG_RUNTIME_DIR at a private manager where possible): three throwaway
/// transient units with zero, one and two EnvironmentFiles. Checks the premise of
/// `complete_environment_files`: no line for the empty list, one line per entry.
/// Never touches an installed service.
#[cfg(target_os = "linux")]
#[test]
#[ignore = "needs a real systemd user manager; set CUTEX_REAL_SYSTEMD_TEST=1"]
fn real_systemd_prints_one_environment_files_line_per_entry_and_none_when_empty() {
    use std::process::Command;
    if std::env::var_os("CUTEX_REAL_SYSTEMD_TEST").is_none() {
        return;
    }
    let tag = format!("{}-{}", std::process::id(), std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos());
    let dir = std::env::temp_dir().join(format!("cutex-envfiles-{tag}"));
    fs::create_dir_all(&dir).unwrap();
    let files = ["one.env", "two.env"].map(|name| {
        let path = dir.join(name);
        fs::write(&path, "PROBE=1\n").unwrap();
        path
    });
    let units = ["none", "one", "two"].map(|n| format!("cutex-envfiles-probe-{tag}-{n}.service"));
    struct Stop(Vec<String>, PathBuf);
    impl Drop for Stop {
        fn drop(&mut self) {
            for unit in &self.0 {
                let _ = Command::new("systemctl").args(["--user", "stop", unit]).status();
            }
            let _ = fs::remove_dir_all(&self.1);
        }
    }
    let _stop = Stop(units.to_vec(), dir.clone());
    for (count, unit) in units.iter().enumerate() {
        let mut start = Command::new("systemd-run");
        start.args(["--user", "--collect", "--quiet", &format!("--unit={unit}")]);
        for file in &files[..count] {
            start.arg(format!("--property=EnvironmentFile={}", file.display()));
        }
        assert!(start.args(["sleep", "300"]).status().unwrap().success(), "systemd-run {unit}");
    }
    let exec = crate::upgrade::service::RealExec;
    for (count, unit) in units.iter().enumerate() {
        let show = exec
            .run("systemctl", &["--user", "show", unit, "--all", "--no-pager", "--property=Id,EnvironmentFiles,UnsetEnvironment,ActiveState"].map(String::from))
            .unwrap();
        eprintln!("systemctl show {unit}: {show:?}");
        let lines = |text: &str| text.lines().filter_map(|l| l.strip_prefix("EnvironmentFiles=")).map(str::to_owned).collect::<Vec<_>>();
        let printed = lines(&show);
        assert_eq!(printed.len(), count, "{show:?}");
        for (line, file) in printed.iter().zip(&files) {
            assert!(line.starts_with(&file.display().to_string()), "{show:?}");
        }
        let completed = lines(&manager::complete_environment_files(show));
        if count == 0 {
            assert_eq!(completed, [""]);
        } else {
            assert_eq!(completed, printed, "a printed list is left as it is");
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn effective_unit_must_match_every_registered_property() {
    let layout = Layout::at("/tmp/Core Demo");
    let exe = layout.service_executable();
    let names = ServiceNames::fresh();
    let bus = &names.bus_unit;
    let unit = &names.management_unit;
    let file = PathBuf::from("/tmp/systemd").join(unit);
    let text = service::management_unit_with(&layout.base, bus, Some(Path::new("")));
    let env = text
        .lines()
        .filter_map(|line| line.strip_prefix("Environment="))
        .collect::<Vec<_>>()
        .join(" ");
    let show=format!("Id={unit}\nLoadState=loaded\nFragmentPath={}\nDropInPaths=\nNeedDaemonReload=no\n\
        ExecStart={{ path={} ; argv[]={} management serve ; ignore_errors=no ; }}\n\
        Environment={env}\nEnvironmentFiles=\nUnsetEnvironment=\nRestart=on-failure\nKillMode=process\n\
        Wants={bus}\nAfter=default.target {bus}\nUnitFileState=disabled\nActiveState=inactive\nMainPID=0\nControlGroup=\n",file.display(),exe.display(),exe.display());
    let inspect = |answer: &str| manager::systemd(&exe, &file, unit, bus, &text, answer);
    let obs = inspect(&show).unwrap();
    assert!(!obs.running && !obs.enabled);
    assert!(
        inspect(&show.replace("=disabled", "=enabled"))
            .unwrap()
            .enabled
    );
    for (from, to) in [
        ("=disabled", "=masked"),
        ("MainPID=0", "MainPID=12"),
        ("management serve", "agent serve"),
        ("Restart=on-failure", "Restart=always"),
        ("NeedDaemonReload=no", "NeedDaemonReload=yes"),
        ("KillMode=process", "KillMode=mixed"),
        ("DropInPaths=", "DropInPaths=/foreign.conf"),
        ("TETHYS_UNE_HOME=", "TETHYS_UNE_HOME=/other"),
        ("FragmentPath=", "FragmentPath=/other"),
        ("EnvironmentFiles=", "EnvironmentFiles=/etc/override"),
        // The parser alone stays strict; observe() supplies the empty line.
        ("EnvironmentFiles=\n", ""),
        ("Wants=", "X-Wants="),
        ("ControlGroup=", "Id=foreign.service\nControlGroup="),
    ] {
        assert!(
            inspect(&show.replace(from, to)).is_err(),
            "accepted changed {from}"
        );
    }
}

/// A fake filesystem for the drop-in rule: every listed path with its owner,
/// mode and kind; anything else is missing.
#[cfg(target_os = "linux")]
fn drop_in_tree(entries: &[(&str, u32, u32, manager::NodeKind)]) -> impl Fn(&Path) -> std::io::Result<manager::Node> {
    let map: std::collections::BTreeMap<PathBuf, manager::Node> = entries
        .iter()
        .map(|&(path, uid, mode, kind)| (PathBuf::from(path), manager::Node { uid, mode, kind }))
        .collect();
    move |path: &Path| map.get(path).copied().ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound))
}

/// The system directories a Fedora user manager reads, all root-owned 0755.
#[cfg(target_os = "linux")]
fn system_dirs() -> Vec<(&'static str, u32, u32, manager::NodeKind)> {
    use manager::NodeKind::Dir;
    [
        "/", "/usr", "/usr/lib", "/usr/lib/systemd", "/usr/lib/systemd/user", "/usr/lib/systemd/user/service.d",
        "/etc", "/etc/systemd", "/etc/systemd/user", "/etc/systemd/user/service.d",
        "/etc/systemd/user/tethys-une-agent-bus.service.d", "/etc/systemd/user/tethys-.service.d",
    ]
    .into_iter()
    .map(|p| (p, 0, 0o40755, Dir))
    .collect()
}

/// Review delegation-41059d F-1: Fedora 44/45 ship a type-level user drop-in, so
/// DropInPaths is never empty there. Root-owned type-level `service.d/*.conf`
/// passes; user-writable, unit-specific, prefix, linked or odd entries do not,
/// and the refusal names the drop-in.
#[cfg(target_os = "linux")]
#[test]
fn only_root_owned_type_level_service_drop_ins_pass() {
    use manager::NodeKind::{Dir, File, Other, Symlink};
    const FEDORA: &str = "/usr/lib/systemd/user/service.d/10-timeout-abort.conf";
    let mut base = system_dirs();
    base.extend([
        (FEDORA, 0, 0o100644, File),
        ("/etc/systemd/user/service.d/50-admin.conf", 0, 0o100644, File),
        ("/etc/systemd/user/tethys-une-agent-bus.service.d/override.conf", 0, 0o100644, File),
        ("/etc/systemd/user/tethys-.service.d/override.conf", 0, 0o100644, File),
        ("/etc/systemd/user/service.d/notes.txt", 0, 0o100644, File),
    ]);
    let check = |value: &str, extra: &[(&'static str, u32, u32, manager::NodeKind)]| {
        let mut tree = base.clone();
        // A later entry for the same path replaces the base one.
        tree.extend_from_slice(extra);
        manager::check_drop_ins(value, "tethys-une-agent-bus.service", &drop_in_tree(&tree))
    };
    check("", &[]).unwrap();
    check(FEDORA, &[]).unwrap();
    check(&format!("{FEDORA} /etc/systemd/user/service.d/50-admin.conf"), &[]).unwrap();
    let refused = |value: &str, extra: &[(&'static str, u32, u32, manager::NodeKind)], reason: &str| {
        let error = format!("{:#}", check(value, extra).unwrap_err());
        let first = value.split_whitespace().find(|p| !p.starts_with(FEDORA)).unwrap_or(value);
        assert!(error.contains(&format!("{first:?}")), "{value}: {error}");
        assert!(error.contains(reason), "{value}: {error}");
    };
    // A user's own drop-in directory.
    refused(
        "/home/u/.config/systemd/user/service.d/override.conf",
        &[
            ("/home", 0, 0o40755, Dir), ("/home/u", 1000, 0o40700, Dir), ("/home/u/.config", 1000, 0o40700, Dir),
            ("/home/u/.config/systemd", 1000, 0o40755, Dir), ("/home/u/.config/systemd/user", 1000, 0o40755, Dir),
            ("/home/u/.config/systemd/user/service.d", 1000, 0o40755, Dir),
            ("/home/u/.config/systemd/user/service.d/override.conf", 1000, 0o100644, File),
        ],
        "not owned by root",
    );
    // Unit-specific and prefix directories, even when root-owned.
    refused(&format!("{FEDORA} /etc/systemd/user/tethys-une-agent-bus.service.d/override.conf"), &[], "type-level");
    refused("/etc/systemd/user/tethys-.service.d/override.conf", &[], "type-level");
    // Group- or world-writable directories and files.
    refused(FEDORA, &[("/usr/lib/systemd/user/service.d", 0, 0o40775, Dir)], "writable by group or others");
    refused(FEDORA, &[("/usr/lib/systemd/user", 0, 0o40777, Dir)], "writable by group or others");
    refused(FEDORA, &[(FEDORA, 0, 0o100666, File)], "writable by group or others");
    refused(
        "/tmp/systemd/user/service.d/x.conf",
        &[
            ("/tmp", 0, 0o41777, Dir), ("/tmp/systemd", 0, 0o40755, Dir), ("/tmp/systemd/user", 0, 0o40755, Dir),
            ("/tmp/systemd/user/service.d", 0, 0o40755, Dir), ("/tmp/systemd/user/service.d/x.conf", 0, 0o100644, File),
        ],
        "writable by group or others",
    );
    // Links anywhere on the way: a linked service.d, a linked file (a /dev/null mask), a linked ancestor.
    refused(FEDORA, &[("/usr/lib/systemd/user/service.d", 0, 0o120777, Symlink)], "symbolic link");
    refused(FEDORA, &[(FEDORA, 0, 0o120777, Symlink)], "symbolic link");
    refused(FEDORA, &[("/usr/lib", 0, 0o120777, Symlink)], "symbolic link");
    // Not a regular .conf in plain directories, missing, or not a plain absolute path.
    refused("/etc/systemd/user/service.d/notes.txt", &[], "not a .conf file");
    refused(FEDORA, &[(FEDORA, 0, 0o20644, Other)], "not a regular file");
    refused(FEDORA, &[("/usr/lib/systemd/user/service.d", 0, 0o100644, File)], "not a regular file");
    refused("/etc/systemd/user/service.d/gone.conf", &[], "cannot be inspected");
    refused("/usr/lib/systemd/user/service.d/../service.d/10-timeout-abort.conf", &[], "plain absolute path");
    refused("service.d/10-timeout-abort.conf", &[], "plain absolute path");
    // A path with a space arrives as fragments, which fail.
    refused("/etc/systemd/user/service.d/a b.conf", &[], "");
    assert!(check("/etc/systemd/user/service.d/a b.conf", &[]).is_err());
}

/// An allowed drop-in does not relax any effective property, and a refused one
/// is reported by path through the whole unit check.
#[cfg(target_os = "linux")]
#[test]
fn allowed_drop_ins_still_verify_every_effective_property() {
    use manager::NodeKind::File;
    const FEDORA: &str = "/usr/lib/systemd/user/service.d/10-timeout-abort.conf";
    let layout = Layout::at("/tmp/Core Demo");
    let exe = layout.service_executable();
    let names = ServiceNames::fresh();
    let bus = &names.bus_unit;
    let unit = &names.management_unit;
    let file = PathBuf::from("/tmp/systemd").join(unit);
    let text = service::management_unit_with(&layout.base, bus, Some(Path::new("")));
    let env = text
        .lines()
        .filter_map(|line| line.strip_prefix("Environment="))
        .collect::<Vec<_>>()
        .join(" ");
    let show=format!("Id={unit}\nLoadState=loaded\nFragmentPath={}\nDropInPaths={FEDORA}\nNeedDaemonReload=no\n\
        ExecStart={{ path={} ; argv[]={} management serve ; ignore_errors=no ; }}\n\
        Environment={env}\nUnsetEnvironment=\nRestart=on-failure\nKillMode=process\n\
        Wants={bus}\nAfter=default.target {bus}\nUnitFileState=disabled\nActiveState=inactive\nMainPID=0\nControlGroup=\n",file.display(),exe.display(),exe.display());
    let mut tree = system_dirs();
    tree.push((FEDORA, 0, 0o100644, File));
    let nodes = drop_in_tree(&tree);
    let inspect = |answer: &str| manager::systemd_with_nodes(&exe, &file, unit, bus, &text, &manager::complete_environment_files(answer.into()), &nodes);
    let obs = inspect(&show).unwrap();
    assert!(!obs.running && !obs.enabled);
    for (from, to) in [
        ("Restart=on-failure", "Restart=always"),
        ("KillMode=process", "KillMode=mixed"),
        ("management serve", "agent serve"),
        ("TETHYS_UNE_HOME=", "TETHYS_UNE_HOME=/other"),
        ("UnsetEnvironment=", "UnsetEnvironment=TETHYS_UNE_HOME"),
        ("UnsetEnvironment=", "EnvironmentFiles=/etc/override (ignore_errors=no)\nUnsetEnvironment="),
        ("Wants=", "X-Wants="),
        ("=disabled", "=masked"),
    ] {
        assert!(inspect(&show.replace(from, to)).is_err(), "accepted changed {from} with an allowed drop-in");
    }
    let foreign = show.replace(&format!("DropInPaths={FEDORA}"), &format!("DropInPaths={FEDORA} /etc/systemd/user/tethys-une-agent-bus.service.d/override.conf"));
    let Err(error) = inspect(&foreign) else { panic!("accepted a unit-specific drop-in") };
    let error = format!("{error:#}");
    assert!(error.contains("\"/etc/systemd/user/tethys-une-agent-bus.service.d/override.conf\""), "{error}");
    // The production inspector reads the real filesystem: a temp-dir lookalike is not root's.
    let dir = std::env::temp_dir().join(format!("cutex-dropin-{}", std::process::id())).join("service.d");
    fs::create_dir_all(&dir).unwrap();
    let conf = dir.join("10-timeout-abort.conf");
    fs::write(&conf, "[Service]\n").unwrap();
    let real = manager::check_drop_ins(conf.to_str().unwrap(), unit, &manager::real_node).unwrap_err();
    let _ = fs::remove_dir_all(dir.parent().unwrap());
    let real = format!("{real:#}");
    assert!(real.contains("not owned by root") || real.contains("writable by group or others"), "{real}");
    assert_eq!(manager::real_node(Path::new("/")).unwrap().kind, manager::NodeKind::Dir);
    assert_eq!(manager::real_node(Path::new("/")).unwrap().uid, 0);
}

/// systemctl prints nothing for an empty EnvironmentFiles in every release, so
/// observe() reads a missing line as the empty list. A non-empty list always
/// prints, one line per entry, and stays refused (a value, or a repeated key).
#[cfg(target_os = "linux")]
#[test]
fn missing_environment_files_line_is_the_empty_list_and_printed_entries_stay_refused() {
    let layout = Layout::at("/tmp/Core Demo");
    let exe = layout.service_executable();
    let names = ServiceNames::fresh();
    let bus = &names.bus_unit;
    let unit = &names.management_unit;
    let file = PathBuf::from("/tmp/systemd").join(unit);
    let text = service::management_unit_with(&layout.base, bus, Some(Path::new("")));
    let env = text
        .lines()
        .filter_map(|line| line.strip_prefix("Environment="))
        .collect::<Vec<_>>()
        .join(" ");
    // The systemd 259.5 answer from the rehearsal: no EnvironmentFiles line, UnsetEnvironment printed.
    let omitted=format!("Id={unit}\nLoadState=loaded\nFragmentPath={}\nDropInPaths=\nNeedDaemonReload=no\n\
        ExecStart={{ path={} ; argv[]={} management serve ; ignore_errors=no ; }}\n\
        Environment={env}\nUnsetEnvironment=\nRestart=on-failure\nKillMode=process\n\
        Wants={bus}\nAfter=default.target {bus}\nUnitFileState=disabled\nActiveState=inactive\nMainPID=0\nControlGroup=",file.display(),exe.display(),exe.display());
    let inspect = |answer: String| manager::systemd(&exe, &file, unit, bus, &text, &manager::complete_environment_files(answer));
    assert!(manager::systemd(&exe, &file, unit, bus, &text, &omitted).is_err(), "the parser alone needs the line");
    let completed = manager::complete_environment_files(omitted.clone());
    assert_eq!(completed, format!("{omitted}\nEnvironmentFiles=\n"));
    assert_eq!(manager::complete_environment_files(format!("{omitted}\n")), completed);
    let obs = inspect(omitted.clone()).unwrap();
    assert!(!obs.running && !obs.enabled);
    // Printed lines are kept as they are: an empty one passes, entries are refused.
    let with = |lines: &str| omitted.replace("UnsetEnvironment=", &format!("{lines}UnsetEnvironment="));
    assert!(inspect(with("EnvironmentFiles=\n")).is_ok());
    for entries in [
        "EnvironmentFiles=/etc/override (ignore_errors=no)\n",
        "EnvironmentFiles=/home/u/.env (ignore_errors=yes)\n",
        "EnvironmentFiles=/a (ignore_errors=no)\nEnvironmentFiles=/b (ignore_errors=yes)\n",
        "EnvironmentFiles=\nEnvironmentFiles=/b (ignore_errors=no)\n",
    ] {
        assert_eq!(manager::complete_environment_files(with(entries)), with(entries));
        assert!(inspect(with(entries)).is_err(), "accepted {entries:?}");
    }
}

/// A fresh install with default units on a host whose user manager answers
/// `systemctl --user` (private socket) in the systemd 259 shape and has no user
/// D-Bus session: install, verify and uninstall complete, and nothing but
/// systemctl is run (review delegation-6d12ef P2-1 / P3-4).
#[cfg(target_os = "linux")]
#[test]
fn fresh_install_and_uninstall_need_no_user_bus() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::fresh_install_and_uninstall_need_no_user_bus",
    ) {
        return;
    }
    struct NoBus {
        layout: Layout,
        dir: PathBuf,
        names: ServiceNames,
        enabled: std::cell::Cell<[bool; 2]>,
        mutating: std::cell::RefCell<Vec<String>>,
    }
    impl Exec for NoBus {
        fn run(&self, program: &str, args: &[String]) -> Result<String> {
            ensure!(program == "systemctl", "{program}: no user bus on this host");
            match args[1].as_str() {
                "list-unit-files" | "list-units" | "daemon-reload" => return Ok(String::new()),
                "show" => {}
                _ => {
                    self.mutating.borrow_mut().push(args.join(" "));
                    let to = if args.iter().any(|a| a == "enable") {
                        Some(true)
                    } else if args.iter().any(|a| a == "disable") {
                        Some(false)
                    } else {
                        None
                    };
                    if let Some(to) = to {
                        let mut enabled = self.enabled.get();
                        for (i, name) in units(&self.names).iter().enumerate() {
                            if args.iter().any(|a| a.as_str() == *name) {
                                enabled[i] = to;
                            }
                        }
                        self.enabled.set(enabled);
                    }
                    return Ok(String::new());
                }
            }
            let group = units(&self.names);
            let i = group.iter().position(|n| args.iter().any(|a| a.as_str() == *n)).expect("show for a managed unit");
            let name = group[i];
            let file = self.dir.join(name);
            let text = fs::read_to_string(&file)?;
            let verb = if i == 0 { "agent" } else { "management" };
            let main = ProgramPair::for_release(&self.layout.read_install()?.active_release)?.main_name();
            let exe = self.layout.current_link().join(main);
            let env = text.lines().filter_map(|l| l.strip_prefix("Environment=")).collect::<Vec<_>>().join(" ");
            let state = if self.enabled.get()[i] { "enabled" } else { "disabled" };
            Ok(format!("Id={name}\nLoadState=loaded\nFragmentPath={}\nDropInPaths=\nNeedDaemonReload=no\n\
                ExecStart={{ path={} ; argv[]={} {verb} serve ; ignore_errors=no ; }}\n\
                Environment={env}\nUnsetEnvironment=\nRestart=on-failure\nKillMode=process\n\
                Wants={}\nAfter=default.target {}\nUnitFileState={state}\nActiveState=inactive\nMainPID=0\nControlGroup=\n",
                file.display(), exe.display(), exe.display(), group[0], group[0]))
        }
    }
    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let names = ServiceNames::for_install().unwrap();
    let mut f = Fixture::new(names.clone());
    f.options.unit_dir = None;
    let layout = f.layout();
    let dir = default_dir().unwrap();
    assert!(dir.starts_with(home.root()));
    let sim = NoBus {
        layout: layout.clone(),
        dir: dir.clone(),
        names: names.clone(),
        enabled: std::cell::Cell::new([false; 2]),
        mutating: Default::default(),
    };
    service::install_with_id(&f.options, &sim, Some("i-nobus")).unwrap();
    verify(&layout, &sim).unwrap();
    assert!(sim.mutating.borrow().iter().any(|c| c.starts_with("--user enable --now")), "{:?}", sim.mutating.borrow());
    service::uninstall(&layout, false, &sim).unwrap();
    assert!(units(&names).iter().all(|u| !dir.join(u).exists()), "uninstall removes both units");
}

#[cfg(target_os = "linux")]
#[test]
fn fresh_probe_does_not_create_or_authorize_orphaned_units() {
    struct Listing(&'static str);
    impl Exec for Listing {
        fn run(&self, program: &str, args: &[String]) -> Result<String> {
            assert_eq!(program, "systemctl");
            assert!(args[1] == "list-unit-files" || args[1] == "list-units");
            if self.0 == "offline" {
                anyhow::bail!("unavailable")
            }
            Ok(self.0.into())
        }
    }
    let f = Fixture::new(ServiceNames::fresh());
    let layout = f.layout();
    for reply in [
        "offline",
        "cutex-agent-bus.service enabled enabled",
        "tethys-une-management-api.service loaded active running",
    ] {
        assert!(verify_absent(&layout, &Listing(reply)).is_err());
    }
    verify_absent(&layout, &Listing("unrelated.service enabled enabled")).unwrap();
    assert!(!layout.base.exists());
}

#[cfg(target_os = "linux")]
#[test]
fn partial_stop_or_changed_definition_cannot_authorize_second_stop() {
    struct Tamper(std::sync::Mutex<Vec<String>>, PathBuf);
    impl Exec for Tamper {
        fn run(&self, program: &str, args: &[String]) -> Result<String> {
            assert_eq!(program, "systemctl");
            self.0.lock().unwrap().push(args.join(" "));
            fs::write(&self.1, "changed")?;
            Ok(String::new())
        }
    }
    let f = Fixture::new(ServiceNames::fresh());
    f.install();
    let group = verify(&f.layout(), &f.exec).unwrap();
    let fake = Tamper(Default::default(), f.dir().join(service::NEW_BUS_UNIT));
    assert!(change(&group, &fake, false, false, [false; 2]).is_err());
    assert_eq!(
        fake.0.lock().unwrap().as_slice(),
        ["--user stop tethys-une-management-api.service"]
    );
    assert!(f.dir().join(service::NEW_MANAGEMENT_UNIT).exists());
}

#[cfg(target_os = "linux")]
#[test]
fn stopped_pair_switches_program_only_and_can_resume_or_roll_back() {
    let f = Fixture::new(ServiceNames::default());
    f.install();
    let layout = f.layout();
    let bus = f.dir().join(service::BUS_UNIT);
    let api = f.dir().join(service::MANAGEMENT_UNIT);
    let bus_old = fs::read_to_string(&bus).unwrap();
    let api_old = fs::read_to_string(&api).unwrap();
    let renamed = ProgramPair::for_release("0.3.2").unwrap();
    fs::create_dir_all(layout.release_dir("0.3.2")).unwrap();
    for name in renamed.names() {
        fs::write(layout.release_dir("0.3.2").join(name), name).unwrap();
    }
    let switch = |from: &str, to: &str| {
        let mut record = layout.read_install().unwrap();
        record.previous_release = Some(from.into());
        record.active_release = to.into();
        layout.write_install(&record).unwrap();
        // Simulate the interop swap with a relative current selector.
        fs::remove_file(layout.current_link()).unwrap();
        std::os::unix::fs::symlink(Path::new("releases").join(to), layout.current_link()).unwrap();
    };
    switch("r1", "0.3.2");
    assert!(verify(&layout, &f.exec).is_err());
    let change = inspect(&layout, &f.exec, true).unwrap();
    assert_eq!(change.pending.len(), 2);
    fs::write(&change.pending[0].0, &change.pending[0].1).unwrap();
    let partial = inspect(&layout, &f.exec, true).unwrap();
    assert_eq!(partial.pending.len(), 1);
    let before = stamp(&bus, false).unwrap();
    let after = prepare_start(&layout, &f.exec).unwrap();
    assert_eq!(stamp(&bus, false).unwrap(), before);
    assert!(after.pending.is_empty());
    assert_eq!(after.names(), &ServiceNames::default());
    assert!(fs::read_to_string(&api)
        .unwrap()
        .contains("/current/tethys-une-core"));
    assert!(!f.dir().join(service::NEW_BUS_UNIT).exists());
    switch("0.3.2", "r1");
    prepare_start(&layout, &f.exec).unwrap();
    assert_eq!(fs::read_to_string(&bus).unwrap(), bus_old);
    assert_eq!(fs::read_to_string(&api).unwrap(), api_old);
    assert!(f.exec.calls.lock().unwrap().is_empty());
}

#[test]
fn launchd_plist_uses_posix_command_and_default_home_for_both_labels() {
    let layout = Layout::at("/Users/test/Applications/cutex & core");
    for names in [ServiceNames::default(), ServiceNames::fresh()] {
        let text = expected(&layout, &names, Some(Path::new("")), true, true);
        assert!(text.contains(&launchd::label_for_unit(&names.bus_unit)));
        assert!(text
            .contains("<string>/Users/test/Applications/cutex &amp; core/current/cutex</string>"));
        for key in ["CUTEX_HOME", "TETHYS_UNE_HOME"] {
            assert!(text.contains(&format!("<key>{key}</key>\n    <string></string>")));
        }
    }
}

// Rebinding uses native Path joins, which match launchd's POSIX paths on Unix.
#[cfg(unix)]
#[test]
fn launchd_rebind_keeps_labels_and_default_home() {
    let layout = Layout::at("/Users/test/Applications/cutex & core");
    for names in [ServiceNames::default(), ServiceNames::fresh()] {
        let text = expected(&layout, &names, Some(Path::new("")), true, true);
        let changed = rewrite_command(&text, &layout, "cutex", "tethys-une-core", true).unwrap();
        assert!(changed.contains(&launchd::label_for_unit(&names.bus_unit)));
        assert!(changed.contains("<key>TETHYS_UNE_HOME</key>"));
        assert_eq!(
            text,
            rewrite_command(&changed, &layout, "tethys-une-core", "cutex", true).unwrap()
        );
        assert!(rewrite_command(
            &text.replace("/current/cutex", "/other/cutex"),
            &layout,
            "cutex",
            "tethys-une-core",
            true
        )
        .is_none());
    }
}

#[cfg(target_os = "linux")]
#[test]
fn bridge_adds_both_home_keys_to_stopped_legacy_units_and_reverts_exactly() {
    for had_home in [false, true] {
        let f = Fixture::new(ServiceNames::default());
        f.install();
        let layout = f.layout();
        let mut record = layout.read_install().unwrap();
        let mut original = Vec::new();
        for (index, unit) in units(&f.options.names).iter().enumerate() {
            let text = legacy_template(
                &expected(
                    &layout,
                    &f.options.names,
                    had_home.then_some(Path::new("")),
                    index == 0,
                    false,
                ),
                false,
            );
            let path = f.dir().join(unit);
            fs::write(&path, &text).unwrap();
            original.push((path, text));
        }
        fs::rename(layout.release_dir("r1"), layout.release_dir("0.3.1")).unwrap();
        record.active_release = "0.3.1".into();
        record.previous_release = Some("r1".into());
        layout.write_install(&record).unwrap();
        layout::point_current(&layout, "0.3.1").unwrap();
        prepare_start(&layout, &f.exec).unwrap();
        for (path, _) in &original {
            let text = fs::read_to_string(path).unwrap();
            for key in ["CUTEX_HOME", "TETHYS_UNE_HOME"] {
                assert_eq!(
                    text.lines()
                        .filter(|s| s == &format!("Environment={key}="))
                        .count(),
                    1
                );
            }
        }
        fs::rename(layout.release_dir("0.3.1"), layout.release_dir("r1")).unwrap();
        record.active_release = "r1".into();
        record.previous_release = Some("0.3.1".into());
        layout.write_install(&record).unwrap();
        layout::point_current(&layout, "r1").unwrap();
        prepare_start(&layout, &f.exec).unwrap();
        for (path, text) in original {
            assert_eq!(fs::read_to_string(path).unwrap(), text);
        }
        assert!(f.exec.calls.lock().unwrap().is_empty());
    }
}

#[test]
fn loaded_launch_job_requires_same_domain_program_arguments_and_home() {
    check_loaded_launch_home(Path::new(""));
}

fn check_loaded_launch_home(home: &Path) {
    struct Launch(String);
    impl Exec for Launch {
        fn run(&self, program: &str, args: &[String]) -> Result<String> {
            assert_eq!(program, "launchctl");
            Ok(match args[0].as_str() {
                "list" => "- 0 dev.tethysune.agent-bus".into(),
                "print-disabled" => "disabled services = {}".into(),
                "print" => self.0.clone(),
                other => panic!("unexpected launchctl action {other}"),
            })
        }
    }
    let uid = launchd::current_uid();
    let spec = launchd::bus_agent(
        Path::new("/opt/core"),
        &ServiceNames::fresh(),
        Some(home),
    );
    let env = spec
        .environment
        .iter()
        .map(|(k, v)| format!("{k} => {v}\n"))
        .collect::<String>();
    let plist = Path::new("/agents/dev.tethysune.agent-bus.plist");
    let program = Path::new("/opt/core/current/cutex");
    let layout = Layout::at("/opt/core");
    let names = ServiceNames::fresh();
    let selected = service::instance_home(None).unwrap();
    let definition = Definition {
        layout: &layout,
        names: &names,
        home: &selected,
        bus: true,
        mac: true,
    };
    let record: InstallRecord = serde_json::from_value(serde_json::json!({
        "schema":layout::INSTALL_SCHEMA,"os":"macos","serviceManager":"launchd","createdAt":"then",
        "channel":"release","activeRelease":"0.3.1"
    })).unwrap();
    let text = spec.plist();
    let (_, matched) = definition.select_home(&text, false, &record).unwrap();
    assert_eq!(matched, home);
    let reply=format!("gui/{uid}/dev.tethysune.agent-bus = {{\npath = {}\nprogram = {}\narguments = {{\n{}\nagent\nserve\n}}\nenvironment = {{\n{env}}}\nstate = waiting\n}}",
        plist.display(),program.display(),program.display());
    let probe = |output: String| {
        manager::launch_job(
            program,
            plist,
            service::NEW_BUS_UNIT,
            "agent serve",
            (&text, &matched),
            &Launch(output),
        )
    };
    assert!(!probe(reply.clone()).unwrap().running);
    for bad in [
        reply.replace("gui/", "system/"),
        reply.replace("current/cutex", "other"),
        reply.replace("\nserve", "\nstart"),
        reply.replace("TETHYS_UNE_HOME => ", "TETHYS_UNE_HOME => /other"),
        reply.replace("CUTEX_HOME => ", "CUTEX_HOME => /other"),
    ] {
        assert!(probe(bad).is_err());
    }
}

#[cfg(target_os = "linux")]
#[test]
fn systemd_escapes_specifiers_once_and_keeps_the_old_service_marker() {
    let text = service::bus_unit_with(Path::new("/opt/100%"), Some(Path::new("")));
    assert!(text.starts_with(service::UNIT_MARKER));
    assert!(text.contains("ExecStart=\"/opt/100%%/current/cutex\" agent serve"));
    for key in ["CUTEX_INSTALL_BASE", "TETHYS_UNE_INSTALL_BASE"] {
        assert!(text.contains(&format!("Environment=\"{key}=/opt/100%%\"")));
    }
    assert!(!text.contains("%%%%"));
}

// The login-control fixture changes process HOME. Parallel bootstrap tests
// discover systemd paths from HOME without taking the profile fixture lock.
#[cfg(target_os = "linux")]
#[test]
fn upgrade_withdraws_login_authority_detects_restart_and_restores_only_original_scope() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::upgrade_withdraws_login_authority_detects_restart_and_restores_only_original_scope",
    ) {
        return;
    }
    exercise_login_control(LoginCase::Normal);
}

#[cfg(target_os = "linux")]
#[test]
fn partial_stop_restores_login_scope_without_starting_services() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::partial_stop_restores_login_scope_without_starting_services",
    ) {
        return;
    }
    exercise_login_control(LoginCase::PartialStop);
}

#[cfg(target_os = "linux")]
#[test]
fn live_upgrade_rolls_back_before_the_first_unit_rewrite() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::live_upgrade_rolls_back_before_the_first_unit_rewrite",
    ) {
        return;
    }
    exercise_login_control(LoginCase::BeforeRewrite);
}

#[cfg(target_os = "linux")]
#[test]
fn live_upgrade_rolls_back_after_only_one_unit_was_rewritten() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::live_upgrade_rolls_back_after_only_one_unit_was_rewritten",
    ) {
        return;
    }
    exercise_login_control(LoginCase::AfterOneRewrite);
}

#[cfg(target_os = "linux")]
#[test]
fn manual_resume_restarts_original_services_after_swap_intent_before_activation() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::manual_resume_restarts_original_services_after_swap_intent_before_activation",
    ) {
        return;
    }
    exercise_login_control(LoginCase::BeforeActivation);
}

#[cfg(target_os = "linux")]
#[test]
fn manual_resume_records_needs_owner_between_selector_and_install_record() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::manual_resume_records_needs_owner_between_selector_and_install_record",
    ) {
        return;
    }
    exercise_login_control(LoginCase::SplitSelector);
}

#[cfg(target_os = "linux")]
#[test]
fn manual_resume_rolls_back_after_swap_before_any_unit_rewrite() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::manual_resume_rolls_back_after_swap_before_any_unit_rewrite",
    ) {
        return;
    }
    exercise_login_control(LoginCase::Swapped);
}

#[cfg(target_os = "linux")]
#[test]
fn manual_resume_rolls_back_when_first_reload_left_the_old_command_cached() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::manual_resume_rolls_back_when_first_reload_left_the_old_command_cached",
    ) {
        return;
    }
    exercise_login_control(LoginCase::StaleReload);
}

#[cfg(target_os = "linux")]
#[test]
fn manual_resume_rolls_back_both_rewritten_units_before_start() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::manual_resume_rolls_back_both_rewritten_units_before_start",
    ) {
        return;
    }
    exercise_login_control(LoginCase::BothRewritten);
}

#[cfg(target_os = "linux")]
#[test]
fn manual_resume_rolls_back_one_running_group_after_readiness_failure() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::manual_resume_rolls_back_one_running_group_after_readiness_failure",
    ) {
        return;
    }
    exercise_login_control(LoginCase::NotReady);
}

#[cfg(target_os = "linux")]
#[test]
fn confirmed_stop_recovers_only_prior_login_with_or_without_recovery_checkpoint() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::confirmed_stop_recovers_only_prior_login_with_or_without_recovery_checkpoint",
    ) {
        return;
    }
    exercise_login_control(LoginCase::MissingCheckpoint);
    exercise_login_control(LoginCase::FailedIntegrity);
    exercise_login_control(LoginCase::FailedWorker);
    exercise_login_control(LoginCase::ChangedReceipt);
}

#[cfg(target_os = "linux")]
#[test]
fn login_proof_survives_preflight_but_never_an_uncertain_enable() {
    if crate::test_support::test_runs_in_private_home(
        "upgrade::service_identity::tests::login_proof_survives_preflight_but_never_an_uncertain_enable",
    ) {
        return;
    }
    exercise_login_control(LoginCase::PreflightFailure);
    exercise_login_control(LoginCase::LostEnableReply);
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy, PartialEq)]
enum LoginCase {
    PreflightFailure,
    LostEnableReply,
    MissingCheckpoint,
    FailedIntegrity,
    FailedWorker,
    ChangedReceipt,
    Normal,
    PartialStop,
    BeforeRewrite,
    AfterOneRewrite,
    BeforeActivation,
    SplitSelector,
    Swapped,
    StaleReload,
    BothRewritten,
    NotReady,
}

#[cfg(target_os = "linux")]
fn exercise_login_control(case: LoginCase) {
    use crate::upgrade::{
        manifest::{MigrationClass, Mode},
        state::{PackageRun, Phase, Run, RunKind, State},
    };
    use std::cell::{Cell, RefCell};
    struct Sim {
        names: ServiceNames,
        layout: Layout,
        dir: PathBuf,
        scope: Cell<[&'static str; 2]>,
        log: RefCell<Vec<String>>,
        fail_after_disable: Cell<Option<usize>>,
        lose_enable_reply: bool,
        fail_show_after: Cell<Option<usize>>,
        fail_reload: Cell<bool>,
        stale: Cell<bool>,
        crash_after_both: bool,
        running: Cell<[u32; 2]>,
        next_pid: Cell<u32>,
    }
    impl Exec for Sim {
        fn run(&self, program: &str, args: &[String]) -> Result<String> {
            assert_eq!(program, "systemctl");
            if args[1] == "daemon-reload" {
                self.log.borrow_mut().push(args.join(" "));
                ensure!(!self.fail_reload.replace(false), "lost reload reply");
                self.stale.set(false);
                if self.crash_after_both
                    && self.layout.active_release()? == "0.3.2"
                    && self
                        .log
                        .borrow()
                        .iter()
                        .filter(|s| s.ends_with("daemon-reload"))
                        .count()
                        == 2
                {
                    self.fail_show_after.set(Some(0));
                }
                return Ok(String::new());
            }
            let group = units(&self.names);
            let i = group
                .iter()
                .position(|name| args.iter().any(|a| a.as_str() == *name))
                .unwrap();
            let name = group[i];
            let file = self.dir.join(name);
            let mut scope = self.scope.get();
            if args[1] == "show" {
                if let Some(left) = self.fail_show_after.take() {
                    ensure!(left > 0, "manager temporarily unavailable");
                    self.fail_show_after.set(Some(left - 1));
                }
                let verb = if i == 0 { "agent" } else { "management" };
                let text = fs::read_to_string(&file)?;
                let new = ProgramPair::for_release("0.3.2")?.main_name();
                let stale = self.stale.get() && i == 0 && !self.fail_reload.get();
                let reload = if stale { "yes" } else { "no" };
                let pid = self.running.get()[i];
                let active = if pid > 0 { "active" } else { "inactive" };
                let exe = self.layout.current_link().join(
                    if !stale && rewrite_command(&text, &self.layout, new, new, false).is_some() {
                        new
                    } else {
                        layout::CUTEX_EXE
                    },
                );
                let env = text
                    .lines()
                    .filter_map(|line| line.strip_prefix("Environment="))
                    .collect::<Vec<_>>()
                    .join(" ");
                // The bus unit answers like systemd 259 (no line for the empty
                // EnvironmentFiles), the management unit like older managers.
                let files = if i == 0 { "" } else { "EnvironmentFiles=\n" };
                return Ok(format!("Id={name}\nLoadState=loaded\nFragmentPath={}\nDropInPaths=\nNeedDaemonReload={reload}\n\
                ExecStart={{ path={} ; argv[]={} {verb} serve ; ignore_errors=no ; }}\n\
                Environment={env}\n{files}UnsetEnvironment=\nRestart=on-failure\nKillMode=process\n\
                Wants={}\nAfter=default.target {}\nUnitFileState={}\nActiveState={active}\nMainPID={pid}\nControlGroup=/fixture/{name}\n",
                    file.display(),exe.display(),exe.display(),group[0],group[0],scope[i]));
            }
            self.log.borrow_mut().push(args.join(" "));
            let runtime = args.iter().any(|a| a == "--runtime");
            let mut running = self.running.get();
            match args[if runtime { 2 } else { 1 }].as_str() {
                "start" => {
                    assert_eq!(running[i], 0);
                    running[i] = self.next_pid.get();
                    self.next_pid.set(running[i] + 1);
                    recovery::start(running[i], name, &self.layout.service_executable());
                }
                "stop" | "disable" => {
                    if running[i] != 0 {
                        recovery::stop(running[i]);
                        running[i] = 0;
                    }
                    if args.iter().any(|a| a == "disable") {
                        assert!(args.iter().any(|a| a == "--now"));
                        scope[i] = "disabled";
                    }
                }
                "enable" => {
                    scope[i] = if runtime {
                        "enabled-runtime"
                    } else {
                        "enabled"
                    }
                }
                _ => panic!("unexpected manager action"),
            }
            self.running.set(running);
            self.scope.set(scope);
            if self.lose_enable_reply && args.iter().any(|a| a == "enable") {
                anyhow::bail!("lost enable reply");
            }
            if args.iter().any(|a| a == "disable") && self.fail_after_disable.get() == Some(i) {
                anyhow::bail!("disable succeeded but stop failed");
            }
            Ok(String::new())
        }
    }
    impl Drop for Sim {
        fn drop(&mut self) {
            for pid in self.running.get().into_iter().filter(|pid| *pid > 0) {
                recovery::stop(pid);
            }
            for name in units(&self.names) {
                let _ = fs::remove_file(self.dir.join(name));
            }
        }
    }
    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let manual = matches!(
        case,
        LoginCase::BeforeActivation
            | LoginCase::SplitSelector
            | LoginCase::Swapped
            | LoginCase::StaleReload
            | LoginCase::BothRewritten
            | LoginCase::NotReady
    );
    let continuity = matches!(
        case,
        LoginCase::MissingCheckpoint
            | LoginCase::PreflightFailure
            | LoginCase::LostEnableReply
            | LoginCase::FailedIntegrity
            | LoginCase::FailedWorker
            | LoginCase::ChangedReceipt
    );
    let rebind = manual
        || continuity
        || matches!(case, LoginCase::BeforeRewrite | LoginCase::AfterOneRewrite);
    let names = ServiceNames::for_test_label(&uuid::Uuid::new_v4().simple().to_string());
    let mut f = Fixture::new(names.clone());
    if rebind {
        f.options.release = "0.3.1".into();
        f.options.base = home.root().join(".local/share/cutex");
    }
    f.install();
    let layout = f.layout();
    let dir = default_dir().unwrap();
    assert!(dir.starts_with(crate::config::paths::home_dir().unwrap()));
    fs::create_dir_all(&dir).unwrap();
    for unit in units(&names) {
        let content = fs::read_to_string(f.dir().join(unit)).unwrap();
        publish_new(&dir.join(unit), &content).unwrap();
    }
    let mut record = layout.read_install().unwrap();
    record.unit_dir = Some(dir.to_string_lossy().into_owned());
    layout.write_install(&record).unwrap();
    let original = ["enabled-runtime", "disabled"];
    let sim = Sim {
        layout: layout.clone(),
        dir,
        names,
        scope: Cell::new(original),
        log: Default::default(),
        fail_after_disable: Cell::new(None),
        lose_enable_reply: case == LoginCase::LostEnableReply,
        fail_show_after: Cell::new(None),
        fail_reload: Cell::new(false),
        stale: Cell::new(false),
        crash_after_both: case == LoginCase::BothRewritten,
        running: Cell::new([0, 0]),
        next_pid: Cell::new(10003),
    };
    if manual {
        sim.running.set([10001, 10002]);
        for (pid, name) in sim.running.get().into_iter().zip(units(&sim.names)) {
            recovery::start(pid, name, &layout.service_executable());
        }
    }
    let control = UnixControl {
        layout: &layout,
        exec: &sim,
    };
    if rebind {
        use crate::config::identity::{Intent, Request};
        use crate::upgrade::{
            control::transaction::Transaction,
            host::RealHost,
            identity::{reserve_runner_for, Claim},
            runner::Host,
            swap,
        };
        let data = home.root().join(".cutex");
        fs::write(data.join("instance-id"), "ci-rebind").unwrap();
        let request = Request {
            intent: Intent::Upgrade,
            user_home: home.root().into(),
            explicit_base: Some(layout.base.clone()),
            explicit_home: None,
            base: [None, None],
            home: [None, None],
            expected_instance: None,
            run_id: None,
        };
        let mut run = Run::new(
            RunKind::Apply,
            "0.3.1",
            "0.3.2",
            Mode::Full,
            MigrationClass::ReloadSafe,
            60,
            PackageRun::None,
        );
        let Claim::Execute(lease) = reserve_runner_for(&request, &layout, &run, &sim).unwrap()
        else {
            panic!("missing upgrade lease");
        };
        let mut tx = Transaction::for_service_test(lease, &layout, &run).unwrap();
        if manual {
            use crate::upgrade::aliases;
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(
                layout.release_executable("0.3.1"),
                fs::Permissions::from_mode(0o700),
            )
            .unwrap();
            aliases::with_test_home(home.root(), || {
                aliases::snapshot(&layout, "original").unwrap();
                aliases::apply(&layout, "original").unwrap();
                aliases::snapshot(&layout, &run.run_id).unwrap();
            });
            crate::upgrade::state::record_run(&layout, &run).unwrap();
            tx.remember_previous(&layout, &run).unwrap();
        }
        let host = RealHost::for_service_test(&layout, data.clone(), tx, &run).unwrap();
        let release = layout.release_dir(&run.to_release);
        fs::create_dir(&release).unwrap();
        for name in ProgramPair::for_release(&run.to_release).unwrap().names() {
            fs::write(release.join(name), name).unwrap();
        }
        run.enter(Phase::Stopping, None);
        host.record(&run).unwrap();
        if continuity {
            use crate::upgrade::{control::writers::ContinuityFailure, integrity};
            fs::write(data.join("cutex-sessions.json"), "{").unwrap();
            let error = host.stop_services_with(&sim).unwrap_err();
            assert!(error.is::<ContinuityFailure>(), "{error:#}");
            assert_eq!(sim.scope.get(), ["disabled"; 2]);
            sim.log.borrow_mut().clear();
            run.fail(
                Phase::RollingBack,
                "continuity_failed",
                format!("{error:#}"),
            );
            if case != LoginCase::MissingCheckpoint {
                host.record(&run).unwrap();
            }
            if case == LoginCase::PreflightFailure {
                // Each refusal must leave the group disabled and must not consume
                // the only proof for the unchanged, fully verified intent below.
                let mut wrong_plan = run.clone();
                wrong_plan.run_id = "other".into();
                assert!(host.restore_withdrawn_login_with(&wrong_plan, &sim).is_err());
                sim.fail_show_after.set(Some(0));
                assert!(host.restore_withdrawn_login_with(&run, &sim).is_err());
                assert_eq!(sim.fail_show_after.get(), None);
                let mut wrong_intent = run.clone();
                wrong_intent.extra.insert("changed".into(), true.into());
                let error = host.restore_withdrawn_login_with(&wrong_intent, &sim).unwrap_err();
                assert!(format!("{error:#}").contains("upgrade changed after stop"));
                assert_eq!(sim.scope.get(), ["disabled"; 2]);
                assert!(sim.log.borrow().is_empty());
            }
            if case == LoginCase::LostEnableReply {
                assert!(host.restore_withdrawn_login_with(&run, &sim).is_err());
                assert_eq!(sim.scope.get(), original);
                host.restore_withdrawn_login_with(&run, &sim).unwrap();
                assert_eq!(*sim.log.borrow(), [format!("--user --runtime enable {}", sim.names.bus_unit)]);
                return;
            }
            if case == LoginCase::ChangedReceipt {
                let path = layout.run_dir(&run.run_id).join("service-startup.json");
                let mut saved: serde_json::Value =
                    serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
                saved["runtime"][0] = false.into();
                fs::write(&path, serde_json::to_vec(&saved).unwrap()).unwrap();
                let error = host.restore_withdrawn_login_with(&run, &sim).unwrap_err();
                assert!(
                    format!("{error:#}").contains("startup receipt changed"),
                    "{error:#}"
                );
                assert!(sim.log.borrow().is_empty());
                return;
            }
            if case == LoginCase::FailedWorker {
                fs::create_dir_all(data.join("services")).unwrap();
                fs::write(
                    data.join("services/state.json"),
                    r#"{"worker":{"health":"reachable","pid":0}}"#,
                )
                .unwrap();
                let error = host.verify_fence_with(&sim, false).unwrap_err();
                assert!(error.to_string().contains("managed worker"), "{error:#}");
            }
            if case == LoginCase::FailedIntegrity {
                fs::write(integrity::record_path(&layout, &run.from_release), "{").unwrap();
                assert!(integrity::verify_executable(&layout, &[], &run.from_release).is_err());
            }
            host.restore_withdrawn_login_with(&run, &sim).unwrap();
            host.restore_withdrawn_login_with(&run, &sim).unwrap();
            assert_eq!(sim.scope.get(), original);
            assert_eq!(
                *sim.log.borrow(),
                [format!("--user --runtime enable {}", sim.names.bus_unit)]
            );
            return;
        }
        host.stop_services_with(&sim).unwrap();
        let before = units(&sim.names).map(|unit| fs::read(sim.dir.join(unit)).unwrap());
        for phase in [Phase::BackingUp, Phase::Swapping] {
            run.enter(phase, None);
            let backup = layout.run_dir(&run.run_id).join("backup");
            run.backup_dir = Some(backup.display().to_string());
            host.record(&run).unwrap();
            if manual && phase == Phase::BackingUp {
                crate::upgrade::backup::backup(&data, &backup).unwrap();
                let mut tx = host.take_transaction().unwrap();
                tx.snapshot(&crate::runtime::continuity::fingerprint_for_home(&data).unwrap())
                    .unwrap();
                host.attach_transaction(tx).unwrap();
            }
        }
        host.verify_fence_with(&sim, false).unwrap();
        if case == LoginCase::SplitSelector {
            let install = fs::read(layout.install_record_path()).unwrap();
            let actions = sim.log.borrow().len();
            crate::upgrade::program_pair::point_current(&layout, &run.to_release).unwrap();
            drop(host);
            let result = crate::upgrade::control::resume_service_test(
                &request,
                &sim,
                &layout,
                &run.run_id,
                |_, _, _| panic!("split selector authorized service recovery"),
            )
            .unwrap();
            assert_eq!(result.phase, Phase::NeedsOwner);
            assert!(result
                .needs_owner
                .as_ref()
                .unwrap()
                .reason
                .contains("swapping"));
            assert_eq!(State::try_load(&layout).unwrap().run, Some(result));
            assert_eq!(fs::read(layout.install_record_path()).unwrap(), install);
            assert_eq!(layout.active_release().unwrap(), run.to_release);
            assert_eq!(sim.scope.get(), ["disabled"; 2]);
            assert_eq!(sim.log.borrow().len(), actions);
            assert_eq!(recovery::count(), 0);
            return;
        }
        if case != LoginCase::BeforeActivation {
            swap::activate(&layout, &run.to_release).unwrap();
        }
        if manual {
            use crate::upgrade::aliases;
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(
                layout.release_executable("0.3.2"),
                fs::Permissions::from_mode(0o700),
            )
            .unwrap();
            if !matches!(case, LoginCase::BeforeActivation | LoginCase::Swapped) {
                aliases::with_test_home(home.root(), || aliases::apply(&layout, &run.run_id))
                    .unwrap();
                run.enter(Phase::Starting, None);
                host.record(&run).unwrap();
                if case == LoginCase::StaleReload {
                    sim.stale.set(true);
                    sim.fail_reload.set(true);
                }
                let start = host.start_fenced_with(&sim, &control);
                if case == LoginCase::NotReady {
                    start.unwrap();
                    run.enter(Phase::WaitingReady, None);
                    host.record(&run).unwrap();
                    assert_eq!(recovery::count(), 2);
                    recovery::fail_readiness(&host, &layout, &sim);
                } else {
                    assert!(start.is_err());
                    assert_eq!(recovery::count(), 0);
                }
            }
            let converted = match case {
                LoginCase::BeforeActivation | LoginCase::Swapped => 0,
                LoginCase::StaleReload => 1,
                _ => 2,
            };
            let partial = units(&sim.names).map(|unit| fs::read(sim.dir.join(unit)).unwrap());
            assert_eq!(
                partial.iter().zip(&before).filter(|(a, b)| a != b).count(),
                converted
            );
            assert_eq!(
                verify(&layout, &sim).is_ok(),
                case == LoginCase::BeforeActivation || converted == 2
            );
            drop(host);
            aliases::with_test_home(home.root(), || {
                recovery::resume(&request, &layout, &run, &sim).unwrap();
                aliases::verify(&layout).unwrap();
            });
            assert_eq!(
                before,
                units(&sim.names).map(|unit| fs::read(sim.dir.join(unit)).unwrap())
            );
            recovery::assert_plists(&layout, &sim.names, converted);
            assert_eq!(sim.scope.get(), original);
            assert_eq!(recovery::count(), 2);
            assert!(verify(&layout, &sim)
                .unwrap()
                .observations()
                .iter()
                .all(|item| item.running));
            return;
        }
        run.enter(Phase::Starting, None);
        host.record(&run).unwrap();
        if case == LoginCase::BeforeRewrite {
            // Both units answer the last fence check. Fail the first
            // observation after the host releases its writer locks.
            sim.fail_show_after.set(Some(2));
        } else {
            sim.fail_reload.set(true);
        }
        let error = host.start_fenced_with(&sim, &control).unwrap_err();
        let expected = if case == LoginCase::BeforeRewrite {
            2
        } else {
            1
        };
        assert_eq!(
            inspect(&layout, &sim, true).unwrap().pending.len(),
            expected
        );
        assert!(verify(&layout, &sim).is_err());
        assert!(control.stop_all().is_err());
        assert!(host.stop_services_with(&sim).is_err(), "still Starting");
        run.fail(Phase::RollingBack, "start_failed", error.to_string());
        host.record(&run).unwrap();

        let actions = sim.log.borrow().len();
        let tx = host.take_transaction().unwrap();
        assert!(host.stop_services_with(&sim).is_err(), "no live lease");
        host.attach_transaction(tx).unwrap();
        let old = sim.dir.join(&sim.names.management_unit);
        let original_unit = old.with_extension("saved");
        fs::rename(&old, &original_unit).unwrap();
        fs::copy(&original_unit, &old).unwrap();
        assert!(host.stop_services_with(&sim).is_err(), "unit was replaced");
        fs::rename(original_unit, old).unwrap();
        sim.scope.set(["enabled", "disabled"]);
        assert!(host.stop_services_with(&sim).is_err());
        sim.scope.set(["disabled"; 2]);
        let receipt = layout.run_dir(&run.run_id).join("service-startup.json");
        let saved = fs::read(&receipt).unwrap();
        let mut changed: serde_json::Value = serde_json::from_slice(&saved).unwrap();
        changed["enabled"][1] = true.into();
        fs::write(&receipt, changed.to_string()).unwrap();
        assert!(host.stop_services_with(&sim).is_err());
        fs::write(&receipt, &saved).unwrap();
        host.stop_services_with(&sim).unwrap();
        host.verify_fence_with(&sim, false).unwrap();
        assert_eq!(sim.log.borrow().len(), actions);
        assert!(verify(&layout, &sim).is_err());
        swap::activate(&layout, &run.from_release).unwrap();
        fs::write(&receipt, changed.to_string()).unwrap();
        assert!(host.start_fenced_with(&sim, &control).is_err());
        fs::write(&receipt, saved).unwrap();
        host.start_fenced_with(&sim, &control).unwrap();
        verify(&layout, &sim).unwrap();
        assert_eq!(sim.scope.get(), original);
        return;
    }
    let mut run = Run::new(
        RunKind::Apply,
        "r1",
        "r2",
        Mode::Full,
        MigrationClass::ReloadSafe,
        60,
        PackageRun::None,
    );
    run.phase = Phase::Stopping;
    fs::create_dir_all(layout.run_dir(&run.run_id)).unwrap();
    let mut state = State {
        run: Some(run.clone()),
        ..Default::default()
    };
    state.save(&layout).unwrap();
    if case == LoginCase::Normal {
        control.stop_all().unwrap();
        verify_stopped(&layout, &sim).unwrap();
        assert_eq!(sim.scope.get(), ["disabled"; 2]);
        assert!(sim.log.borrow()[0].starts_with("--user stop "));
        assert!(sim.log.borrow()[1].starts_with("--user --runtime disable --now "));
        let mut raced = verify(&layout, &sim).unwrap();
        raced.observations[0].running = true;
        assert!(startup::ensure_quiet(&raced).is_err());
        sim.scope.set(["disabled", "enabled"]);
        assert!(verify_stopped(&layout, &sim).is_err());
        assert!(
            control.start_all().is_err(),
            "an unexpected authorization must block restart"
        );
        assert!(
            control.stop_all().is_err(),
            "a repeated stop must not erase new startup authority"
        );
        sim.scope.set(["disabled"; 2]);
        assert_eq!(
            sim.log.borrow().len(),
            2,
            "read-only checks never stop an unexpected writer"
        );
        state.run.as_mut().unwrap().run_id = "another-run".into();
        state.save(&layout).unwrap();
        assert!(control.start_all().is_err());
        run.phase = Phase::Starting;
        state.run = Some(run);
        state.save(&layout).unwrap();
        control.start_all().unwrap();
        assert_eq!(sim.scope.get(), original);
        assert_eq!(sim.log.borrow().len(), 3);
        assert!(sim.log.borrow()[2].starts_with("--user --runtime enable "));
        control.start_all().unwrap();
        assert_eq!(sim.log.borrow().len(), 3, "no duplicate restore");

        return;
    }

    // Each case gets its own active run. Once the runner records NeedsOwner
    // there is no authority to repair this receipt in a different run.
    let stopping = |scope| {
        let mut run = Run::new(
            RunKind::Apply,
            "r1",
            "r2",
            Mode::Full,
            MigrationClass::ReloadSafe,
            60,
            PackageRun::None,
        );
        run.phase = Phase::Stopping;
        fs::create_dir_all(layout.run_dir(&run.run_id)).unwrap();
        State {
            run: Some(run),
            ..Default::default()
        }
        .save(&layout)
        .unwrap();
        sim.scope.set(scope);
        sim.log.borrow_mut().clear();
    };
    for (scope, index) in [
        (["enabled-runtime", "enabled"], 0),
        (["disabled", "enabled-runtime"], 1),
        (["enabled", "disabled"], 0),
    ] {
        stopping(scope);
        sim.fail_after_disable.set(Some(index));
        let error = control.stop_all().unwrap_err();
        assert!(error.to_string().contains("stop failed"), "{error:#}");
        assert_eq!(sim.scope.get(), scope);
        let log = sim.log.borrow();
        assert_eq!(
            log.iter().filter(|cmd| cmd.contains(" enable ")).count(),
            scope.iter().filter(|s| **s != "disabled").count()
        );
        assert!(log
            .iter()
            .all(|cmd| !cmd.contains(" start ") && !cmd.contains(" enable --now ")));
    }
    sim.fail_after_disable.set(None);

    // A runtime check failed only after the service stop was confirmed.
    // Both units were offline, even the one authorized for this login.
    for prior in [["disabled"; 2], ["enabled-runtime", "disabled"]] {
        stopping(prior);
        control.stop_all().unwrap();
        verify_stopped(&layout, &sim).unwrap();
        let mut state = State::try_load(&layout).unwrap();
        let run = state.run.as_mut().unwrap();
        run.enter(Phase::Stopping, None);
        run.fail(Phase::RollingBack, "continuity_failed", "inventory changed");
        state.save(&layout).unwrap();
        sim.log.borrow_mut().clear();
        control.start_all().unwrap();
        assert_eq!(sim.scope.get(), prior);
        let log = sim.log.borrow();
        if prior[0] == "disabled" {
            assert!(log.is_empty(), "{log:?}");
        } else {
            assert_eq!(log.len(), 1);
            assert_eq!(
                log[0],
                format!("--user --runtime enable {}", sim.names.bus_unit)
            );
        }
    }

    let scope = ["enabled-runtime", "enabled"];
    stopping(scope);
    let err = control
        .stop_confirmed(|_| anyhow::bail!("writer fence failed"))
        .unwrap_err();
    assert!(err.to_string().contains("writer fence failed"), "{err:#}");
    assert_eq!(sim.scope.get(), scope);
    assert!(verify_stopped(&layout, &sim).is_err());

    // Even a well-formed receipt for this run cannot be substituted.
    stopping(scope);
    let err = control
        .stop_confirmed(|_| {
            let run = State::try_load(&layout)?.run.unwrap();
            let path = layout.run_dir(&run.run_id).join("service-startup.json");
            let mut saved: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
            saved["runtime"][0] = false.into();
            fs::write(&path, serde_json::to_vec(&saved)?)?;
            anyhow::bail!("writer fence failed")
        })
        .unwrap_err();
    assert!(format!("{err:#}").contains("startup receipt changed"));
    assert_eq!(sim.log.borrow().len(), 2);
    assert_eq!(sim.scope.get(), ["disabled"; 2]);

    // An unexpected authorization or a changed definition blocks compensation.
    for replace_file in [false, true] {
        stopping(scope);
        let error = control
            .stop_confirmed(|_| {
                if replace_file {
                    fs::write(
                        sim.dir.join(&sim.names.management_unit),
                        "foreign replacement",
                    )?;
                } else {
                    sim.scope.set(["enabled", "disabled"]);
                }
                anyhow::bail!("injected stop failure")
            })
            .unwrap_err();
        let message = format!("{error:#}");
        assert!(
            message.contains("could not restore login authorization")
                && message.contains("injected stop failure"),
            "{message}"
        );
        assert_eq!(sim.log.borrow().len(), 2);
        if replace_file {
            assert_eq!(
                fs::read_to_string(sim.dir.join(&sim.names.management_unit)).unwrap(),
                "foreign replacement"
            );
        } else {
            assert_eq!(sim.scope.get(), ["enabled", "disabled"]);
        }
    }
}

#[cfg(target_os = "macos")]
#[test]
fn launchd_failed_withdrawal_restores_only_prior_login_authorization() {
    use crate::upgrade::{
        manifest::{MigrationClass, Mode},
        state::{PackageRun, Phase, Run, RunKind, State},
    };
    use std::cell::{Cell, RefCell};
    struct Launch {
        labels: [String; 2],
        dir: PathBuf,
        enabled: Cell<[bool; 2]>,
        fail: &'static str,
        changes: RefCell<Vec<String>>,
    }
    impl Exec for Launch {
        fn run(&self, program: &str, args: &[String]) -> Result<String> {
            assert_eq!(program, "launchctl");
            let mut enabled = self.enabled.get();
            let domain = launchd::domain(launchd::current_uid());
            match args[0].as_str() {
                "list" => return Ok(String::new()),
                "print-disabled" => {
                    assert_eq!(args[1], domain);
                    let mut text = String::from("disabled services = {\n");
                    for (i, label) in self.labels.iter().enumerate() {
                        if !enabled[i] {
                            text.push_str(&format!("\"{label}\" => disabled\n"))
                        }
                    }
                    text.push('}');
                    return Ok(text);
                }
                "print" => anyhow::bail!("Could not find service"),
                _ => {}
            }
            let index = self
                .labels
                .iter()
                .position(|label| args[1] == format!("{domain}/{label}"))
                .unwrap();
            self.changes.borrow_mut().push(args.join(" "));
            match args[0].as_str() {
                "disable" => enabled[index] = false,
                "enable" => enabled[index] = true,
                "bootout" => {}
                other => panic!("unexpected launchctl operation {other}"),
            }
            self.enabled.set(enabled);
            if index == 0 && args[0] == self.fail {
                anyhow::bail!("simulated launchd failure");
            }
            Ok(String::new())
        }
    }
    impl Drop for Launch {
        fn drop(&mut self) {
            for label in &self.labels {
                let _ = fs::remove_file(self.dir.join(launchd::plist_file_name(label)));
            }
        }
    }

    let _home = crate::config::paths::test_home_env_lock();
    for (fail, original) in [
        ("disable", [true, true]),
        ("bootout", [true, false]),
        ("after_stop", [true, false]),
    ] {
        let names = ServiceNames::for_test_label(&uuid::Uuid::new_v4().simple().to_string());
        let f = Fixture::new(names.clone());
        f.install();
        let layout = f.layout();
        let dir = default_dir().unwrap();
        assert!(dir.starts_with(crate::config::paths::home_dir().unwrap()));
        fs::create_dir_all(&dir).unwrap();
        for unit in units(&names) {
            let content = fs::read_to_string(path_for(f.dir(), unit)).unwrap();
            publish_new(&path_for(&dir, unit), &content).unwrap();
        }
        let mut record = layout.read_install().unwrap();
        record.unit_dir = Some(dir.to_string_lossy().into_owned());
        layout.write_install(&record).unwrap();
        let sim = Launch {
            labels: units(&names).map(launchd::label_for_unit),
            dir,
            enabled: Cell::new(original),
            fail,
            changes: RefCell::default(),
        };
        let mut run = Run::new(
            RunKind::Apply,
            "r1",
            "r2",
            Mode::Full,
            MigrationClass::ReloadSafe,
            60,
            PackageRun::None,
        );
        run.phase = Phase::Stopping;
        fs::create_dir_all(layout.run_dir(&run.run_id)).unwrap();
        State {
            run: Some(run),
            ..Default::default()
        }
        .save(&layout)
        .unwrap();
        let control = UnixControl {
            layout: &layout,
            exec: &sim,
        };
        if fail == "after_stop" {
            let mut withdrawn = None;
            control
                .stop_confirmed(|proof| {
                    withdrawn = proof;
                    Ok(())
                })
                .unwrap();
            assert_eq!(sim.enabled.get(), [false; 2]);
            withdrawn.unwrap().restore(&sim).unwrap();
        } else {
            let error = control.stop_all().unwrap_err();
            assert!(
                error.to_string().contains("simulated launchd failure"),
                "{error:#}"
            );
        }
        assert_eq!(sim.enabled.get(), original);
        let changes = sim.changes.borrow();
        for (i, label) in sim.labels.iter().enumerate() {
            assert_eq!(
                changes
                    .iter()
                    .filter(|s| s.starts_with("enable ") && s.ends_with(label))
                    .count(),
                usize::from(original[i])
            );
        }
        assert!(!changes.iter().any(|cmd| cmd.starts_with("bootstrap ")));
    }
}

#[test]
fn both_pre_rename_bridge_releases_and_renamed_releases_require_the_new_template() {
    // 0.3.1 shipped without the program rename. It still generates the new
    // service template (`TETHYS_UNE_HOME`) that 0.3.0 introduced.
    for release in ["0.3.0", "v0.3.0", "0.3.1", "v0.3.1", "0.3.2", "0.4.0"] {
        assert!(aliases_required(release), "{release}");
    }
    for release in ["0.2.11", "v0.2.9", "r362", "r1"] {
        assert!(!aliases_required(release), "{release}");
    }
    assert!(!ProgramPair::for_release("0.3.1").unwrap().is_renamed());
    assert!(ProgramPair::for_release("0.3.2").unwrap().is_renamed());
}
