#![cfg(unix)]

use super::*;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::Command;

pub(super) struct Fixture {
    home: PathBuf,
    layout: Layout,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.home);
    }
}

impl Fixture {
    pub(super) fn new() -> Result<Self> {
        let home = std::env::temp_dir().join(format!("entry 测试 {}", uuid::Uuid::new_v4()));
        fs::create_dir(&home)?;
        let layout = Layout::at(home.join("install root"));
        Ok(Self { layout, home })
    }

    pub(super) fn scope(&self) -> Result<Scope<'_>> {
        let mut s = Scope::new(&self.layout, &self.home)?;
        s.search = vec![s.bin.clone()];
        Ok(s)
    }

    pub(super) fn switch(&self, i: usize) -> Result<()> {
        let version = ["0.3.1", "0.3.2"][i];
        let release = self.layout.release_dir(version);
        fs::create_dir_all(&release)?;
        let exe = release.join(COMMANDS[i]);
        fs::write(&exe, b"#!/bin/sh\nif [ \"$1\" = interrupt ]; then kill -INT $$; fi\nprintf '%s\\n' \"$PWD\" \"$@\"\nexit 42\n")?;
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o755))?;
        let _ = fs::remove_file(self.layout.current_link());
        symlink(
            Path::new("releases").join(version),
            self.layout.current_link(),
        )?;
        self.layout.write_install(&layout::InstallRecord {
            schema: layout::INSTALL_SCHEMA.into(),
            os: "linux".into(),
            service_manager: "systemd".into(),
            channel: "release".into(),
            created_at: "2026-12-29".into(),
            active_release: version.into(),
            previous_release: None,
            unit_dir: None,
            task_name: None,
            extra: Default::default(),
        })
    }
}

#[test]
fn fresh_then_reverse_alias_preserves_shell_semantics_and_rollback() -> Result<()> {
    let f = Fixture::new()?;
    let s = f.scope()?;
    s.check_bin()?;
    platform::snapshot(&s)?;
    assert!(!s.bin.exists() && !f.layout.base.exists());
    fs::create_dir(&f.layout.base)?;
    s.receipt("fresh", true)?;
    f.switch(0)?;
    s.change("fresh", false)?;
    for name in ["cutex", "tethys-une-core", SHORT_COMMAND] {
        let invoke = || {
            let mut c = Command::new(name);
            c.env_clear().env("PATH", &s.bin).current_dir(&f.home);
            c
        };
        let output = invoke().args(["one two", "λ", "", "$literal"]).output()?;
        assert_eq!(output.status.code(), Some(42));
        assert_eq!(
            String::from_utf8(output.stdout)?,
            format!("{}\none two\nλ\n\n$literal\n", f.home.display())
        );
        // Background test runners can pass SIG_IGN to every child. Restore
        // the terminal default only in the child exercising this alias.
        let mut interrupt = invoke();
        // SAFETY: only async-signal-safe operations run before exec.
        unsafe {
            interrupt.pre_exec(|| {
                if libc::signal(libc::SIGINT, libc::SIG_DFL) == libc::SIG_ERR {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        assert_eq!(
            interrupt.arg("interrupt").status()?.signal(),
            Some(libc::SIGINT)
        );
    }
    assert_eq!(fs::read_dir(&s.bin)?.count(), 3);
    for dir in [s.home.join(".local"), s.bin.clone(), f.layout.upgrade_dir()] {
        assert_eq!(fs::metadata(dir)?.permissions().mode() & 0o777, 0o700);
    }
    s.receipt("reverse", true)?;
    f.switch(1)?;
    s.change("reverse", false)?;
    s.receipt("reverse", true)?;
    s.change("reverse", false)?;
    s.verify()?;
    assert!(short::installed(&s)?);
    f.switch(0)?;
    s.change("reverse", true)?;
    s.change("reverse", true)?;
    s.verify()?;
    assert!(short::installed(&s)?);
    Ok(())
}

#[test]
fn legacy_link_and_unrelated_objects_survive_rollback_and_uninstall() -> Result<()> {
    let f = Fixture::new()?;
    f.switch(0)?;
    let s = f.scope()?;
    fs::create_dir_all(&s.bin)?;
    let old = s.bin.join(COMMANDS[0]);
    symlink(f.layout.current_link().join(COMMANDS[0]), &old)?;
    let old_id = platform::id(&old)?;
    fs::write(s.bin.join("unrelated"), b"keep")?;
    s.receipt("existing", true)?;
    s.change("existing", false)?;
    s.change("existing", true)?;
    assert_eq!(platform::id(&old)?, old_id);
    assert_eq!(uninstall_preview(&f.layout, &f.home)?, vec![old.clone()]);
    s.receipt("repair", true)?;
    s.change("repair", false)?;
    assert_eq!(uninstall_preview(&f.layout, &f.home)?.len(), 3);
    let outside = f.home.join("external");
    fs::write(&outside, b"keep")?;
    fs::remove_file(&old)?;
    symlink(&outside, &old)?;
    s.change("repair", true)?;
    uninstall(&f.layout, &f.home)?;
    uninstall(&f.layout, &f.home)?;
    assert_eq!(fs::read(&old)?, b"keep");
    assert_eq!(fs::read(s.bin.join("unrelated"))?, b"keep");
    assert!(uninstall_preview(&f.layout, &f.home)?.is_empty());
    Ok(())
}

#[test]
fn path_shadow_and_dangling_or_foreign_entries_are_not_adopted() -> Result<()> {
    let f = Fixture::new()?;
    let mut s = f.scope()?;
    let foreign = f.home.join("previous");
    fs::create_dir(&foreign)?;
    let exe = foreign.join(COMMANDS[1]);
    fs::write(&exe, b"must never run")?;
    fs::set_permissions(&exe, fs::Permissions::from_mode(0o755))?;
    s.search.insert(0, foreign);
    s.check_bin()?;
    assert!(s.occupied(1));
    assert!(!s.bin.exists());
    fs::create_dir_all(&s.bin)?;
    let path = s.bin.join(COMMANDS[1]);
    symlink(f.layout.current_link().join(COMMANDS[0]), &path)?;
    fs::create_dir(&f.layout.base)?;
    let before = platform::id(&path)?;
    s.receipt("foreign", true)?;
    f.switch(0)?;
    s.change("foreign", false)?;
    s.verify()?;
    assert!(!uninstall_preview(&f.layout, &f.home)?.contains(&path));
    uninstall(&f.layout, &f.home)?;
    assert_eq!(platform::id(&path)?, before);
    assert_eq!(fs::read(&exe)?, b"must never run");
    Ok(())
}

#[test]
fn optional_bin_symlink_is_deferred_without_following_or_claiming_its_contents() -> Result<()> {
    for dangling in [false, true] {
        let f = Fixture::new()?;
        let layout = &f.layout;
        let local = f.home.join(".local");
        let bin = local.join("bin");
        let target = f.home.join("dotfiles");
        let legacy = target.join(COMMANDS[0]);
        fs::create_dir(&local)?;
        fs::set_permissions(&local, fs::Permissions::from_mode(0o700))?;
        if !dangling {
            fs::create_dir(&target)?;
            symlink(layout.current_link().join(COMMANDS[0]), &legacy)?;
        }
        symlink(&target, &bin)?;
        let stamp = platform::id(&bin)?;
        with_test_home(&f.home, || -> Result<()> {
            assert!(!optional_bin_available(&f.home)?);
            assert!(f.scope()?.check_bin().is_err());
            #[cfg(target_os = "linux")]
            assert_eq!(vetoes(&f.scope()?), SKIP_ALL);
            preflight(layout)?;
            fs::create_dir(&layout.base)?;
            snapshot(layout, "fresh")?;
            f.switch(0)?;
            apply(layout, "fresh")?;
            snapshot(layout, "rename")?;
            f.switch(1)?;
            apply(layout, "rename")?;
            verify(layout)?;
            verify_rollback_receipt(layout, "rename", true)?;
            assert!(!on_current_path(layout)? && !short_installed(layout)?);
            f.switch(0)?;
            rollback(layout, "rename")?;
            assert!(uninstall_preview(layout, &f.home)?.is_empty());
            uninstall(layout, &f.home)?;
            assert_eq!(platform::id(&bin)?, stamp);
            assert_eq!(fs::read_link(&bin)?, target);
            if dangling {
                assert!(metadata(&target)?.is_none());
            } else {
                assert_eq!(fs::read_dir(&target)?.count(), 1);
                let expected = layout.current_link().join(COMMANDS[0]);
                assert_eq!(fs::read_link(&legacy)?, expected);
            }
            // Restoring a private directory cannot authorize this run to write.
            fs::remove_file(&bin)?;
            fs::create_dir(&bin)?;
            apply(layout, "fresh")?;
            assert_eq!(fs::read_dir(&bin)?.count(), 0);
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn optional_bin_symlink_after_snapshot_vetoes_apply_but_parent_links_still_fail() -> Result<()> {
    let f = Fixture::new()?;
    f.switch(0)?;
    let s = f.scope()?;
    s.receipt("late", true)?;
    let local = f.home.join(".local");
    let target = f.home.join("dotfiles");
    fs::create_dir(&target)?;
    fs::create_dir(&local)?;
    fs::set_permissions(&local, fs::Permissions::from_mode(0o700))?;
    symlink(&target, &s.bin)?;
    s.change("late", false)?;
    assert_eq!(fs::read_dir(&target)?.count(), 0);
    fs::remove_file(&s.bin)?;
    fs::write(&s.bin, b"not a directory")?;
    assert!(optional_bin_available(&f.home).is_err());
    fs::rename(&local, f.home.join("saved"))?;
    symlink(&target, &local)?;
    assert!(optional_bin_available(&f.home).is_err());
    assert!(s.capture_cli_entries().is_err());
    assert!(s.change("late", true).is_err());
    assert_eq!(fs::read_dir(&target)?.count(), 0);
    Ok(())
}

#[test]
fn refuses_foreign_parent_selector_and_replaced_directories() -> Result<()> {
    let f = Fixture::new()?;
    f.switch(0)?;
    let s = f.scope()?;
    symlink(&f.layout.base, f.home.join(".local"))?;
    assert!(s.check_bin().is_err());
    fs::remove_file(f.home.join(".local"))?;
    fs::create_dir_all(&s.bin)?;
    s.receipt("bound", true)?;
    fs::rename(&s.bin, f.home.join("previous"))?;
    fs::create_dir(&s.bin)?;
    assert!(s.change("bound", false).is_err());
    assert_eq!(fs::read_dir(&s.bin)?.count(), 0);
    fs::remove_file(f.layout.current_link())?;
    symlink(&f.home, f.layout.current_link())?;
    assert!(platform::snapshot(&s).is_err());
    Ok(())
}

// A real selector switch also records the predecessor and publishes the
// facade. Supply both so recovery performs the normal install verification.
fn planned_switch(f: &Fixture) -> Result<(PathBuf, Receipt)> {
    let scope = f.scope()?;
    f.switch(0)?;
    scope.receipt("install", true)?;
    scope.change("install", false)?;
    let (path, mut receipt) = scope.receipt("rename", true)?;
    f.switch(1)?;
    let mut record = f.layout.read_install()?;
    record.os = std::env::consts::OS.into();
    record.previous_release = Some("0.3.1".into());
    let facade = f.layout.release_dir("0.3.2").join("cutex-mcp");
    fs::write(&facade, b"facade")?;
    fs::set_permissions(facade, fs::Permissions::from_mode(0o755))?;
    f.layout.write_install(&record)?;
    with_test_home(&f.home, || {
        verify_rollback_receipt(&f.layout, "rename", true)
    })?;
    platform::prepare(&scope, &mut receipt.entries)?;
    save(&path, &receipt)?;
    Ok((path, receipt))
}

#[test]
fn swapping_resumes_after_cli_plan_and_partial_or_complete_link_publication() -> Result<()> {
    for changed in 0..=3 {
        let f = Fixture::new()?;
        let (_, mut receipt) = planned_switch(&f)?;
        let scope = f.scope()?;
        if changed == 3 {
            // Ownership marker published, final receipt not yet saved.
            platform::change(&scope, &mut receipt.entries, false)?;
        } else {
            for name in &COMMANDS[..changed] {
                let path = scope.bin.join(name);
                fs::remove_file(&path)?;
                symlink(f.layout.current_link().join(COMMANDS[1]), path)?;
            }
        }
        with_test_home(&f.home, || -> Result<()> {
            if changed < 2 {
                assert!(verify_rollback_receipt(&f.layout, "rename", false).is_err());
            }
            assert!(verify_rollback_receipt(&f.layout, "other", true).is_err());
            verify_rollback_receipt(&f.layout, "rename", true)?;
            f.switch(0)?;
            rollback(&f.layout, "rename")?;
            rollback(&f.layout, "rename")?;
            verify(&f.layout)?;
            assert_eq!(uninstall_preview(&f.layout, &f.home)?.len(), 3);
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn swapping_cli_plan_rejects_replaced_original_unrelated_link_and_wrong_selector() -> Result<()> {
    let f = Fixture::new()?;
    let (path, mut receipt) = planned_switch(&f)?;
    let scope = f.scope()?;
    let entry = scope.bin.join(COMMANDS[0]);
    let original = scope.bin.join("original");
    let check = || {
        with_test_home(&f.home, || {
            verify_rollback_receipt(&f.layout, "rename", true)
        })
    };
    fs::rename(&entry, &original)?;
    assert!(check().is_err());
    let old = f.layout.current_link().join(COMMANDS[0]);
    for target in [old, f.home.join("other")] {
        symlink(&target, &entry)?;
        assert!(check().is_err());
        assert_eq!(fs::read_link(&entry)?, target);
        fs::remove_file(&entry)?;
    }
    fs::rename(&original, &entry)?;
    check()?;
    let mut record = f.layout.read_install()?;
    record.previous_release = Some("0.3.2".into());
    f.layout.write_install(&record)?;
    assert!(check().is_err());
    record.previous_release = Some("0.3.1".into());
    f.layout.write_install(&record)?;
    platform::change(&scope, &mut receipt.entries, false)?;
    save(&path, &receipt)?;
    check()?;
    fs::rename(&entry, &original)?;
    symlink(f.layout.current_link().join(COMMANDS[1]), &entry)?;
    assert!(check().is_err());
    Ok(())
}

#[test]
fn partial_apply_and_missing_program_rollback() -> Result<()> {
    let f = Fixture::new()?;
    fs::create_dir(&f.layout.base)?;
    let s = f.scope()?;
    let (path, mut r) = s.receipt("../not-a-path", true)?;
    assert_eq!(path.parent(), Some(f.layout.upgrade_dir().as_path()));
    f.switch(0)?;
    platform::prepare(&s, &mut r.entries)?;
    platform::bind(&s, &mut r.entries)?;
    save(&path, &r)?;
    symlink(
        f.layout.current_link().join(COMMANDS[0]),
        s.bin.join(COMMANDS[0]),
    )?;
    s.change("../not-a-path", false)?;
    fs::remove_file(f.layout.current_link())?;
    fs::remove_file(f.layout.install_record_path())?;
    s.change("../not-a-path", true)?;
    s.change("../not-a-path", true)?;
    assert_eq!(fs::read_dir(&s.bin)?.count(), 0);
    fs::write(&path, b"{")?;
    assert!(s.receipt("../not-a-path", true).is_err());
    assert_eq!(fs::read(path)?, b"{");
    Ok(())
}

#[test]
fn optional_conflicts_are_skipped_including_matching_unregistered_links() -> Result<()> {
    for conflict in [
        "file",
        "other path",
        "same target",
        "late",
        "broken",
        "directory",
    ] {
        let f = Fixture::new()?;
        f.switch(0)?;
        let mut s = f.scope()?;
        fs::create_dir_all(&s.bin)?;
        let path = s.bin.join(SHORT_COMMAND);
        let other = f.home.join(SHORT_COMMAND);
        match conflict {
            "file" => fs::write(&path, b"retain")?,
            "other path" => {
                s.search.push(f.home.clone());
                fs::write(&other, b"retain")?;
            }
            "same target" => symlink(f.layout.current_link().join(COMMANDS[0]), &path)?,
            "broken" => symlink(f.home.join("gone"), &path)?,
            "directory" => fs::create_dir(&path)?,
            _ => (),
        }
        s.receipt("setup", true)?;
        if conflict == "late" {
            fs::write(&path, b"retain")?;
        }
        let expected = if conflict == "other path" {
            &other
        } else {
            &path
        };
        let before = platform::id(expected)?;
        s.change("setup", false)?;
        assert!(!short::installed(&s)?);
        assert_eq!(uninstall_preview(&f.layout, &f.home)?.len(), 2);
        s.change("setup", true)?;
        uninstall(&f.layout, &f.home)?;
        assert_eq!(platform::id(expected)?, before);
        if conflict == "other path" {
            assert!(!path.exists());
        }
    }
    Ok(())
}

#[test]
fn optional_replacement_after_install_is_preserved() -> Result<()> {
    let f = Fixture::new()?;
    f.switch(0)?;
    let s = f.scope()?;
    s.receipt("install", true)?;
    s.change("install", false)?;
    let short = s.bin.join(SHORT_COMMAND);
    fs::remove_file(&short)?;
    fs::write(&short, b"external")?;
    s.change("install", true)?;
    uninstall(&f.layout, &f.home)?;
    assert_eq!(fs::read(short)?, b"external");
    Ok(())
}

#[test]
fn public_adapter_is_thread_local_and_handles_preflight_through_removal() -> Result<()> {
    let f = Fixture::new()?;
    with_test_home(&f.home, || -> Result<()> {
        let layout = &f.layout;
        preflight(layout)?;
        assert!(!layout.base.exists());
        fs::create_dir(&layout.base)?;
        snapshot(layout, "first")?;
        f.switch(0)?;
        apply(layout, "first")?;
        verify(layout)?;
        assert!(on_current_path(layout)? && short_installed(layout)?);
        assert_eq!(uninstall_preview(layout, &f.home)?.len(), 3);
        rollback(layout, "first")?;
        assert!(uninstall_preview(layout, &f.home)?.is_empty());
        Ok(())
    })
}

#[test]
fn unregistered_link_arriving_late_is_skipped_even_with_matching_destination() -> Result<()> {
    let f = Fixture::new()?;
    f.switch(0)?;
    let s = f.scope()?;
    fs::create_dir_all(&s.bin)?;
    s.receipt("race", true)?;
    let path = s.bin.join(COMMANDS[1]);
    symlink(f.layout.current_link().join(COMMANDS[0]), &path)?;
    let original = platform::id(&path)?;
    s.change("race", false)?;
    s.verify()?;
    assert!(!uninstall_preview(&f.layout, &f.home)?.contains(&path));
    s.change("race", true)?;
    uninstall(&f.layout, &f.home)?;
    assert_eq!(platform::id(&path)?, original);
    assert_eq!(fs::read_dir(&s.bin)?.count(), 1);
    Ok(())
}

#[test]
fn owned_short_command_follows_upgrade_despite_a_later_path_conflict() -> Result<()> {
    for target in [0, 1] {
        let f = Fixture::new()?;
        f.switch(0)?;
        let mut s = f.scope()?;
        s.receipt("install", true)?;
        s.change("install", false)?;
        assert!(short::installed(&s)?);
        let local = s.bin.join(SHORT_COMMAND);
        let original = fs::symlink_metadata(&local)?;
        let other = f.home.join("other");
        fs::create_dir(&other)?;
        let external = other.join(SHORT_COMMAND);
        fs::write(&external, b"other program")?;
        fs::set_permissions(&external, fs::Permissions::from_mode(0o755))?;
        s.search.push(other.clone());
        s.receipt("upgrade", true)?;
        f.switch(target)?;
        for _ in 0..2 {
            s.change("upgrade", false)?;
            assert!(short::installed(&s)?);
            assert_eq!(
                fs::read_link(&local)?,
                f.layout.current_link().join(COMMANDS[target])
            );
            if target == 0 {
                use std::os::unix::fs::MetadataExt;
                assert_eq!(fs::symlink_metadata(&local)?.ino(), original.ino());
            }
            assert_eq!(fs::read(&external)?, b"other program");
            assert_eq!(s.search, [s.bin.clone(), other.clone()]);
        }
        f.switch(0)?;
        s.change("upgrade", true)?;
        assert!(short::installed(&s)?);
        assert_eq!(fs::read(&external)?, b"other program");
    }
    Ok(())
}

#[test]
fn missing_or_replaced_short_command_is_not_recreated_over_a_conflict() -> Result<()> {
    for replaced in [false, true] {
        let f = Fixture::new()?;
        f.switch(0)?;
        let mut s = f.scope()?;
        s.receipt("install", true)?;
        s.change("install", false)?;
        assert!(short::installed(&s)?);
        s.receipt("upgrade", true)?;
        let local = s.bin.join(SHORT_COMMAND);
        fs::remove_file(&local)?;
        if replaced {
            fs::write(&local, b"replacement")?;
        }
        let other = f.home.join("other");
        fs::create_dir(&other)?;
        fs::write(other.join(SHORT_COMMAND), b"other program")?;
        s.search.push(other);
        f.switch(1)?;
        s.change("upgrade", false)?;
        assert!(!short::installed(&s)?);
        if replaced {
            assert_eq!(fs::read(local)?, b"replacement");
        } else {
            assert!(metadata(&local)?.is_none());
        }
    }
    Ok(())
}

#[test]
fn existing_commands_may_precede_but_never_displace_foreign_programs() -> Result<()> {
    let f = Fixture::new()?;
    f.switch(0)?;
    let mut s = f.scope()?;
    let other = f.home.join("other");
    fs::create_dir(&other)?;
    for name in COMMANDS {
        let path = other.join(name);
        fs::write(&path, b"untouched")?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
    }
    s.search.push(other.clone());
    s.receipt("fresh", true)?;
    assert!(!s.bin.exists());
    s.change("fresh", false)?;
    s.verify()?;
    for name in COMMANDS {
        assert!(!s.bin.join(name).exists());
    }
    assert!(short::installed(&s)?);
    s.change("fresh", true)?;

    s.search.pop();
    s.receipt("install", true)?;
    s.change("install", false)?;
    s.search.push(other.clone());
    s.receipt("upgrade", true)?;
    f.switch(1)?;
    s.change("upgrade", false)?;
    s.verify()?;
    s.search.swap(0, 1);
    s.verify()?;
    s.search.swap(0, 1);
    fs::remove_file(s.bin.join(COMMANDS[1]))?;
    s.receipt("repair", true)?;
    s.change("repair", false)?;
    s.verify()?;
    assert!(!s.bin.join(COMMANDS[1]).exists());
    for name in COMMANDS {
        assert_eq!(fs::read(other.join(name))?, b"untouched");
    }
    Ok(())
}

// Exercise a negative proof even on a host with an enumerable private group.
thread_local! {
    pub(super) static DENY_GROUP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn without_private_group(f: impl FnOnce() -> Result<()>) -> Result<()> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            DENY_GROUP.set(false);
        }
    }
    DENY_GROUP.set(true);
    let _reset = Reset;
    f()
}

#[test]
fn unproven_group_skips_optional_entries_but_still_checks_primary_and_receipts() -> Result<()> {
    for parent in [true, false] {
        let f = Fixture::new()?;
        let layout = &f.layout;
        let local = f.home.join(".local");
        let bin = local.join("bin");
        fs::create_dir(&local)?;
        fs::set_permissions(
            &local,
            fs::Permissions::from_mode(if parent { 0o775 } else { 0o700 }),
        )?;
        if parent {
            // Descending into this directory would fail the non-link check.
            symlink(f.home.join("outside"), &bin)?;
        } else {
            fs::create_dir(&bin)?;
            fs::set_permissions(&bin, fs::Permissions::from_mode(0o775))?;
            fs::write(bin.join(COMMANDS[0]), b"owner")?;
        }
        let before = platform::id(&bin)?;
        with_test_home(&f.home, || {
            without_private_group(|| {
                preflight(layout)?;
                assert!(!layout.base.exists());
                fs::create_dir(&layout.base)?;
                snapshot(layout, "fresh")?;
                assert!(apply(layout, "fresh").is_err());
                f.switch(0)?;
                apply(layout, "fresh")?;
                verify(layout)?;
                assert!(!on_current_path(layout)? && !short_installed(layout)?);
                #[cfg(target_os = "linux")]
                assert_eq!(vetoes(&f.scope()?), SKIP_ALL);
                snapshot(layout, "upgrade")?;
                f.switch(1)?;
                verify_rollback_receipt(layout, "upgrade", true)?;
                assert!(verify_rollback_receipt(layout, "wrong-run", true).is_err());
                apply(layout, "upgrade")?;
                verify_rollback_receipt(layout, "upgrade", false)?;
                verify(layout)?;
                assert!(uninstall_preview(layout, &f.home)?.is_empty());
                uninstall(layout, &f.home)?;
                let program = layout.release_dir("0.3.2").join(COMMANDS[1]);
                fs::set_permissions(&program, fs::Permissions::from_mode(0o600))?;
                assert!(preflight(layout).is_err());
                assert!(apply(layout, "upgrade").is_err());
                assert!(verify(layout).is_err());
                assert!(rollback(layout, "upgrade").is_err());
                f.switch(0)?;
                rollback(layout, "upgrade")?;
                rollback(layout, "upgrade")?;
                verify(layout)?;
                let (path, _) = f.scope()?.receipt("upgrade", false)?;
                fs::set_permissions(path, fs::Permissions::from_mode(0o644))?;
                assert!(rollback(layout, "upgrade").is_err());
                Ok(())
            })
        })?;
        assert_eq!(platform::id(&bin)?, before);
        if !parent {
            assert_eq!(fs::read_dir(&bin)?.count(), 1);
            assert_eq!(fs::read(bin.join(COMMANDS[0]))?, b"owner");
        }
    }
    Ok(())
}

#[test]
fn unproven_group_during_snapshot_or_apply_vetoes_retries_after_permission_repair() -> Result<()> {
    for late in [false, true] {
        let f = Fixture::new()?;
        f.switch(0)?;
        let s = f.scope()?;
        fs::create_dir_all(&s.bin)?;
        fs::set_permissions(s.home.join(".local"), fs::Permissions::from_mode(0o700))?;
        fs::set_permissions(&s.bin, fs::Permissions::from_mode(0o700))?;
        without_private_group(|| {
            if late {
                s.receipt("switch", true)?;
            }
            fs::set_permissions(&s.bin, fs::Permissions::from_mode(0o775))?;
            if !late {
                s.receipt("switch", true)?;
            }
            f.switch(1)?;
            if late {
                s.change("switch", false)?;
            }
            fs::set_permissions(&s.bin, fs::Permissions::from_mode(0o700))?;
            s.change("switch", false)?;
            s.verify()?;
            f.switch(0)?;
            s.change("switch", true)?;
            assert_eq!(fs::read_dir(&s.bin)?.count(), 0);
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn losing_group_proof_after_apply_leaves_managed_links_untouched_until_safe_rollback() -> Result<()>
{
    let f = Fixture::new()?;
    f.switch(0)?;
    let s = f.scope()?;
    s.receipt("switch", true)?;
    f.switch(1)?;
    s.change("switch", false)?;
    let managed = uninstall_preview(&f.layout, &f.home)?;
    assert_eq!(managed.len(), 3);
    let stamps = || {
        managed
            .iter()
            .map(|p| platform::id(p))
            .collect::<Result<Vec<_>>>()
    };
    let before = stamps()?;
    f.switch(0)?;
    without_private_group(|| {
        fs::set_permissions(&s.bin, fs::Permissions::from_mode(0o775))?;
        s.change("switch", true)?;
        s.verify()?;
        uninstall(&f.layout, &f.home)?;
        assert_eq!(stamps()?, before);
        fs::set_permissions(&s.bin, fs::Permissions::from_mode(0o700))?;
        s.change("switch", true)?;
        assert_eq!(fs::read_dir(&s.bin)?.count(), 0);
        Ok(())
    })
}

#[test]
fn alias_directory_access_under_umask_002() -> Result<()> {
    const CHILD: &str = "ALIAS_UMASK_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let f = Fixture::new()?;
        fs::set_permissions(&f.home, fs::Permissions::from_mode(0o700))?;
        fs::write(f.home.join(".cutex-test-private-home"), b"alias test")?;
        let mut child = Command::new(std::env::current_exe()?);
        child
            .args([
                "--exact",
                "upgrade::aliases::tests::alias_directory_access_under_umask_002",
            ])
            .env(CHILD, "1")
            .env("HOME", &f.home)
            .env("TMPDIR", &f.home)
            .env("CUTEX_TEST_PRIVATE_HOME", &f.home)
            .env("TETHYS_UNE_TEST_PRIVATE_HOME", &f.home);
        // SAFETY: only change the isolated child's umask, never the test process.
        unsafe {
            child.pre_exec(|| {
                libc::umask(0o002);
                Ok(())
            });
        }
        let output = child.output()?;
        assert!(output.status.success(), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
        return Ok(());
    }

    let f = Fixture::new()?;
    f.switch(0)?;
    // Keep this case specific to an existing user bin. On a system with a
    // shared primary group, the same group-writable mode must remain unsafe.
    for dir in [
        f.home.clone(),
        f.layout.base.clone(),
        f.layout.releases_dir(),
        f.layout.release_dir("0.3.1"),
    ] {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    let s = f.scope()?;
    fs::create_dir_all(&s.bin)?;
    let local = f.home.join(".local");
    let mut trusted = true;
    for path in [&local, &s.bin] {
        let m = fs::symlink_metadata(path)?;
        assert_eq!(m.permissions().mode() & 0o777, 0o775);
        trusted &= crate::config::identity::private_write_path_ok(path, &m);
    }
    if !trusted {
        with_test_home(&f.home, || -> Result<()> {
            preflight(&f.layout)?;
            snapshot(&f.layout, "shared")?;
            apply(&f.layout, "shared")?;
            verify(&f.layout)?;
            rollback(&f.layout, "shared")
        })?;
        assert_eq!(fs::read_dir(&s.bin)?.count(), 0);
        for path in [&local, &s.bin] {
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
        }
    }
    let (receipt, _) = s.receipt("install", true)?;
    s.change("install", false)?;
    assert_eq!(fs::metadata(receipt)?.permissions().mode() & 0o777, 0o600);
    assert_eq!(uninstall_preview(&f.layout, &f.home)?.len(), 3);

    fs::set_permissions(&s.bin, fs::Permissions::from_mode(0o777))?;
    assert!(s.check_bin().is_err());
    assert!(uninstall(&f.layout, &f.home).is_err());
    assert_eq!(fs::read_dir(&s.bin)?.count(), 3);
    fs::set_permissions(&s.bin, fs::Permissions::from_mode(0o700))?;
    uninstall(&f.layout, &f.home)?;
    assert_eq!(fs::read_dir(&s.bin)?.count(), 0);
    Ok(())
}

#[test]
fn occupied_legacy_slot_skips_only_that_entry_during_bootstrap_and_reverse_swap() -> Result<()> {
    for is_link in [false, true] {
        let f = Fixture::new()?;
        let s = f.scope()?;
        fs::create_dir_all(&s.bin)?;
        let path = s.bin.join(COMMANDS[0]);
        let external = f.home.join("external");
        fs::write(&external, b"owner")?;
        if is_link {
            symlink(&external, &path)?;
        } else {
            fs::write(&path, b"owner")?;
        }
        let stamp = platform::id(&path)?;
        with_test_home(&f.home, || -> Result<()> {
            preflight(&f.layout)?;
            fs::create_dir(&f.layout.base)?;
            snapshot(&f.layout, "bootstrap")?;
            f.switch(0)?;
            apply(&f.layout, "bootstrap")?;
            verify(&f.layout)?;
            assert!(short_installed(&f.layout)?);
            assert!(s.bin.join(COMMANDS[1]).is_symlink());
            snapshot(&f.layout, "switch")?;
            f.switch(1)?;
            apply(&f.layout, "switch")?;
            verify(&f.layout)?;
            f.switch(0)?;
            rollback(&f.layout, "switch")?;
            verify(&f.layout)?;
            assert!(!uninstall_preview(&f.layout, &f.home)?.contains(&path));
            uninstall(&f.layout, &f.home)
        })?;
        assert_eq!(platform::id(&path)?, stamp);
        assert_eq!(fs::read(path)?, b"owner");
        assert_eq!(fs::read(external)?, b"owner");
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn detached_skip_reason_survives_resume_even_when_all_names_are_occupied() -> Result<()> {
    let f = Fixture::new()?;
    f.switch(0)?;
    let mut caller = f.scope()?;
    caller.search.clear();
    let unavailable = runner_hint(Some(&caller));
    assert_eq!(unavailable, runner_hint(None));
    let other = f.home.join("login-only");
    fs::create_dir(&other)?;
    for name in COMMANDS.into_iter().chain([SHORT_COMMAND]) {
        fs::write(other.join(name), b"private")?;
    }
    caller.search.push(other);
    let occupied = runner_hint(Some(&caller));
    assert_eq!(occupied, "7");
    for (hint, expected) in [
        (unavailable, "alias-skip-login-path-unavailable"),
        (occupied, "alias-skip-occupied"),
    ] {
        let mut runner = f.scope()?;
        runner.denied = parse_vetoes(Some(&hint));
        assert_eq!(vetoes(&runner), SKIP_ALL);
        runner.receipt(expected, true)?;
        let resumed = f.scope()?;
        for _ in 0..2 {
            resumed.change(expected, false)?;
            let (_, receipt) = resumed.receipt(expected, false)?;
            assert_eq!(receipt.entries.skip_code(), expected);
            assert!(matches!(receipt.short, short::Before::Occupied));
            for name in COMMANDS.into_iter().chain([SHORT_COMMAND]) {
                assert!(metadata(&resumed.bin.join(name))?.is_none());
            }
        }
        resumed.change(expected, true)?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
fn detached_runner_only_adds_vetoes_and_preserves_login_only_commands() -> Result<()> {
    let f = Fixture::new()?;
    f.switch(0)?;
    let mut caller = f.scope()?;
    let login_only = f.home.join("custom commands");
    fs::create_dir(&login_only)?;
    let old = login_only.join(COMMANDS[0]);
    symlink(f.home.join("unrelated release"), &old)?;
    let short = login_only.join(SHORT_COMMAND);
    fs::write(&short, b"private wrapper")?;
    caller.search.push(login_only);
    let mask = vetoes(&caller);
    assert_eq!(mask, 0b101);
    let mut runner = f.scope()?;
    runner.denied = parse_vetoes(Some(&mask.to_string()));
    runner.receipt("detached", true)?;
    // The process that applies or recovers the operation need not retain the
    // caller environment. The snapshot persists the original restrictions.
    let resumed = f.scope()?;
    resumed.change("detached", false)?;
    resumed.verify()?;
    assert!(!resumed.bin.join(COMMANDS[0]).is_symlink());
    assert!(!resumed.bin.join(SHORT_COMMAND).is_symlink());
    assert!(resumed.bin.join(COMMANDS[1]).is_symlink());
    resumed.change("detached", true)?;
    assert!(old.is_symlink());
    assert_eq!(fs::read(short)?, b"private wrapper");

    // An old launcher cannot supply a mask. An invalid hint cannot authorize
    // any new entry. Even zero cannot override the runner's own observations.
    for hint in [None, Some(""), Some("8"), Some("bad")] {
        runner.denied = parse_vetoes(hint);
        assert_eq!(runner.denied, None);
        assert_eq!(vetoes(&runner), SKIP_ALL);
    }
    runner.denied = parse_vetoes(Some("0"));
    let login = f.home.join("bin");
    fs::create_dir(&login)?;
    for name in [COMMANDS[0], SHORT_COMMAND] {
        fs::write(login.join(name), b"owner")?;
    }
    assert_eq!(vetoes(&runner), 0b101);
    runner.receipt("local", true)?;
    runner.change("local", false)?;
    runner.verify()?;
    assert_eq!(
        uninstall_preview(&f.layout, &f.home)?,
        vec![runner.bin.join(COMMANDS[1])]
    );
    uninstall(&f.layout, &f.home)?;
    for name in [COMMANDS[0], SHORT_COMMAND] {
        assert_eq!(fs::read(login.join(name))?, b"owner");
    }
    Ok(())
}

#[cfg(target_os = "linux")]
mod device {
    use super::*;
    use crate::config::identity::with_device;
    use serde_json::Value;

    #[test]
    fn cli_receipts_survive_remount_but_live_bin_identity_stays_exact() -> Result<()> {
        let f = Fixture::new()?;
        let layout = &f.layout;
        let (_, mut saved) = with_device(1, || planned_switch(&f))?;
        let scope = f.scope()?;
        with_test_home(&f.home, || -> Result<()> {
            with_device(2, || -> Result<()> {
                // A loaded plan cannot silently cross a mount change mid-write.
                assert!(platform::change(&scope, &mut saved.entries, false).is_err());
                verify_rollback_receipt(layout, "rename", true)?;
                apply(layout, "rename")?;
                verify(layout)?;
                assert!(short_installed(layout)?);
                Ok(())
            })?;
            with_device(3, || -> Result<()> {
                verify_rollback_receipt(layout, "rename", false)?;
                assert_eq!(uninstall_preview(layout, &f.home)?.len(), 3);
                f.switch(0)?;
                rollback(layout, "rename")?;
                rollback(layout, "rename")?;
                verify(layout)?;
                assert!(short_installed(layout)?);
                Ok(())
            })?;
            with_device(4, || uninstall(layout, &f.home))
        })?;
        assert_eq!(fs::read_dir(scope.bin)?.count(), 0);
        Ok(())
    }

    fn legacy(value: &mut Value) {
        match value {
            Value::Object(map) if map.contains_key("witness") => {
                *value = map.remove("pair").unwrap();
            }
            Value::Object(map) => map.values_mut().for_each(legacy),
            Value::Array(values) => values.iter_mut().for_each(legacy),
            _ => {}
        }
    }

    #[test]
    fn legacy_cli_receipts_require_exact_device_before_reuse() -> Result<()> {
        let f = Fixture::new()?;
        f.switch(0)?;
        let scope = f.scope()?;
        let dir = f.layout.upgrade_dir();
        let path = with_device(7, || -> Result<_> {
            let (path, _) = scope.receipt("old", true)?;
            scope.change("old", false)?;
            Ok(path)
        })?;
        for path in [
            path,
            dir.join("aliases-unix.json"),
            dir.join("aliases-short.json"),
        ] {
            let mut json = serde_json::from_slice(&fs::read(&path)?)?;
            legacy(&mut json);
            fs::write(path, serde_json::to_vec(&json)?)?;
        }
        with_device(8, || -> Result<()> {
            assert!(scope.receipt("old", false).is_err());
            assert!(scope.verify().is_err());
            assert!(!short::installed(&scope)?);
            assert!(uninstall_preview(&f.layout, &f.home)?.is_empty());
            uninstall(&f.layout, &f.home)?;
            assert_eq!(fs::read_dir(&scope.bin)?.count(), 3);
            Ok(())
        })?;
        with_device(7, || -> Result<()> {
            scope.receipt("old", false)?;
            scope.verify()?;
            assert!(short::installed(&scope)?);
            assert_eq!(uninstall_preview(&f.layout, &f.home)?.len(), 3);
            Ok(())
        })
    }

    #[test]
    fn cli_link_witness_mismatch_prevents_adoption_after_remount() -> Result<()> {
        let f = Fixture::new()?;
        f.switch(0)?;
        let scope = f.scope()?;
        with_device(11, || -> Result<()> {
            scope.receipt("install", true)?;
            scope.change("install", false)
        })?;
        let path = f.layout.upgrade_dir().join("aliases-unix.json");
        let mut marker: Value = serde_json::from_slice(&fs::read(&path)?)?;
        let byte = &mut marker["managed"][0]["witness"][0];
        *byte = Value::from(byte.as_u64().unwrap() ^ 1);
        fs::write(path, serde_json::to_vec(&marker)?)?;
        let link = scope.bin.join(COMMANDS[0]);
        with_device(12, || -> Result<()> {
            let before = platform::id(&link)?;
            assert!(scope.verify().is_err());
            assert!(!uninstall_preview(&f.layout, &f.home)?.contains(&link));
            uninstall(&f.layout, &f.home)?;
            assert_eq!(platform::id(&link)?, before);
            Ok(())
        })
    }
}
