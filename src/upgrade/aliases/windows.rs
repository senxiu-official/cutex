use super::path_delta::{Delta, Value};
use super::*;
use crate::upgrade::manifest::file_sha256_hex;
use std::os::windows::fs::OpenOptionsExt;
use windows_sys::Win32::Storage::FileSystem::{
    FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
};
use windows_sys::Win32::System::Registry::*;

pub(super) const EXTENSIONS: &[&str] = &["exe", "com", "bat", "cmd", "ps1", ""];

pub(super) fn id(path: &Path) -> Result<Id> {
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    ensure!(regular(&file.metadata()?), "reparse point in CLI path");
    let (a, b) = crate::platform::private_fs::identity(&file)
        .map_err(|e| anyhow::anyhow!("{e}"))?
        .publication_key();
    Ok([a, b])
}

fn executable(path: &Path) -> Result<Option<Id>> {
    let Some(m) = metadata(path)? else {
        return Ok(None);
    };
    ensure!(regular(&m) && m.is_file(), "foreign entry in CLI bin");
    Ok(Some(id(path)?))
}

pub(super) fn verify_primary(scope: &Scope, release: &Path, i: usize) -> Result<()> {
    let path = scope.bin.join(COMMANDS[i]);
    ensure!(
        scope.check_bin()?
            && executable(&path)?.is_some()
            && file_sha256_hex(&path)? == file_sha256_hex(&release.join(COMMANDS[i]))?,
        "active CLI executable differs from installed release"
    );
    Ok(())
}

fn wide(value: &str) -> Vec<u16> {
    value.encode_utf16().chain([0]).collect()
}

fn isolated() -> bool {
    cfg!(test) || crate::config::paths::real_home_forbidden()
}

// A marked test process never accesses the live user's registry.
fn user_path(home: &Path, expand: bool) -> Result<Option<Value>> {
    if isolated() {
        return read(&home.join("test-user-path.json"));
    }
    let mut buf = vec![0u16; 32768];
    let mut size = (buf.len() * 2) as u32;
    let mut kind = 0;
    let flags = if expand {
        RRF_RT_ANY
    } else {
        RRF_RT_REG_SZ | RRF_RT_REG_EXPAND_SZ | RRF_NOEXPAND
    };
    // SAFETY: keys are terminated, size is in bytes, buffer is live for the entire call.
    let status = unsafe {
        RegGetValueW(
            HKEY_CURRENT_USER,
            wide("Environment").as_ptr(),
            wide("Path").as_ptr(),
            flags,
            &mut kind,
            buf.as_mut_ptr().cast(),
            &mut size,
        )
    };
    if status == windows_sys::Win32::Foundation::ERROR_FILE_NOT_FOUND {
        return Ok(None);
    }
    ensure!(
        status == 0
            && matches!(kind, REG_SZ | REG_EXPAND_SZ)
            && size >= 2
            && size % 2 == 0
            && (size as usize) <= buf.len() * 2,
        "cannot read Windows user PATH ({status})"
    );
    buf.truncate(size as usize / 2);
    ensure!(
        buf.pop() == Some(0) && !buf.contains(&0),
        "malformed Windows user PATH"
    );
    Ok(Some(Value {
        raw: String::from_utf16(&buf)?,
        expand: kind == REG_EXPAND_SZ,
    }))
}

pub(super) fn search(home: &Path) -> Result<Vec<PathBuf>> {
    Ok(user_path(home, true)?
        .map(|v| std::env::split_paths(&v.raw).collect())
        .unwrap_or_default())
}

// Explorer starts children with its cached environment. Notify it after
// successful readback on install, rollback and uninstall. A hung listener
// must not turn a verified registry change into a failed transaction.
fn broadcast_environment() {
    use windows_sys::Win32::Foundation::HWND;
    #[link(name = "user32")]
    extern "system" {
        fn SendMessageTimeoutW(
            window: HWND,
            message: u32,
            wparam: usize,
            lparam: isize,
            flags: u32,
            timeout_ms: u32,
            result: *mut usize,
        ) -> isize;
    }
    const WM_SETTINGCHANGE: u32 = 0x001a;
    const SMTO_BLOCK: u32 = 1;
    const SMTO_ABORTIFHUNG: u32 = 2;
    let broadcast = 0xffffusize as HWND;
    let section = wide("Environment");
    // SAFETY: the NUL-terminated UTF-16 section lives through this synchronous
    // call. HWND_BROADCAST and a null (unused) result are valid here.
    let sent = unsafe {
        SendMessageTimeoutW(
            broadcast,
            WM_SETTINGCHANGE,
            0,
            section.as_ptr() as isize,
            SMTO_BLOCK | SMTO_ABORTIFHUNG,
            1000,
            std::ptr::null_mut(),
        )
    };
    if sent == 0 {
        eprintln!("tethys-une-core: PATH changed, but some applications may need a new login");
    }
}

fn replace(home: &Path, before: Option<&Value>, after: Option<&Value>) -> Result<()> {
    replace_and_notify(home, before, after, || {
        if !isolated() {
            broadcast_environment();
        }
    })
}

fn replace_and_notify(
    home: &Path,
    before: Option<&Value>,
    after: Option<&Value>,
    notify: impl FnOnce(),
) -> Result<()> {
    if before == after {
        return Ok(());
    }
    ensure!(
        user_path(home, false)?.as_ref() == before,
        "user PATH changed during update"
    );
    if isolated() {
        let fixture = home.join("test-user-path.json");
        match after {
            Some(v) => save(&fixture, v)?,
            None => fs::remove_file(fixture)?,
        }
    } else {
        let key = wide("Environment");
        let name = wide("Path");
        // SAFETY: all strings are terminated, the supplied byte count covers the live UTF-16 value.
        let status = unsafe {
            if let Some(v) = after {
                let bytes = wide(&v.raw);
                RegSetKeyValueW(
                    HKEY_CURRENT_USER,
                    key.as_ptr(),
                    name.as_ptr(),
                    if v.expand { REG_EXPAND_SZ } else { REG_SZ },
                    bytes.as_ptr().cast(),
                    (bytes.len() * 2) as u32,
                )
            } else {
                RegDeleteKeyValueW(HKEY_CURRENT_USER, key.as_ptr(), name.as_ptr())
            }
        };
        ensure!(status == 0, "cannot update Windows user PATH ({status})");
    }
    ensure!(
        user_path(home, false)?.as_ref() == after,
        "user PATH readback failed"
    );
    notify();
    Ok(())
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Marker {
    bin: Id,
    delta: Delta,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Entries {
    bin: Option<Id>,
    before: [Option<Id>; 2],
    original: Option<usize>,
    planned: Option<(usize, Id)>,
    delta: Option<Delta>,
    finished: bool,
    #[serde(default)]
    skipped: [bool; 2],
}

fn marker(scope: &Scope) -> PathBuf {
    scope.layout.upgrade_dir().join("aliases-path.json")
}

fn segment<'a>(scope: &'a Scope) -> Result<&'a str> {
    scope.bin.to_str().context("invalid CLI bin path")
}

fn path_present(scope: &Scope) -> Result<bool> {
    let bin = segment(scope)?;
    Ok(
        path_delta::present(user_path(&scope.home, false)?.as_ref(), bin)
            || path_delta::present(user_path(&scope.home, true)?.as_ref(), bin),
    )
}

// Never add a new PATH segment pointing at an unclaimed command in bin.
fn foreign_in_bin(scope: &Scope, allowed: &[Option<Id>; 2]) -> bool {
    for (i, name) in COMMANDS.into_iter().chain([SHORT_COMMAND]).enumerate() {
        for &extension in EXTENSIONS {
            let path = scope.bin.join(name).with_extension(extension);
            if matches!(metadata(&path), Ok(None)) {
                continue;
            }
            if extension != "exe" {
                return true;
            }
            if i == COMMANDS.len() {
                if !short::installed(scope).unwrap_or(false) {
                    return true;
                }
            } else if allowed[i].is_none() || executable(&path).ok() != Some(allowed[i]) {
                return true;
            }
        }
    }
    false
}

pub(super) fn snapshot(scope: &Scope) -> Result<Entries> {
    let bin = scope.check_bin()?.then(|| id(&scope.bin)).transpose()?;
    let original = if metadata(&scope.layout.install_record_path())?.is_some() {
        Some(scope.primary()?)
    } else {
        None
    };
    // bin/cutex.exe is also the registered supervisor target. External PATH
    // copies never have authority over it. A foreign file *at* this exact
    // service position cannot safely be used or overwritten.
    let mut before = [None; 2];
    let mut skipped = [false; 2];
    if let Some(i) = original {
        before[i] = executable(&scope.bin.join(COMMANDS[i]))?;
        if i == 1 {
            before[0] = executable(&scope.bin.join(COMMANDS[0]))?;
            ensure!(before[0] == before[i], "foreign supervisor executable");
        }
    } else {
        ensure!(
            metadata(&scope.bin.join(COMMANDS[0]))?.is_none(),
            "occupied supervisor executable"
        );
    }
    if original != Some(1) {
        let alias = scope.bin.join(COMMANDS[1]);
        match executable(&alias) {
            Ok(Some(file)) if Some(file) == before[0] => before[1] = Some(file),
            Ok(None) => skipped[1] = scope.occupied(1),
            _ => skipped[1] = true,
        }
    }
    let delta = if path_present(scope)? || foreign_in_bin(scope, &before) {
        None
    } else {
        Delta::plan(user_path(&scope.home, false)?.as_ref(), segment(scope)?)?
    };
    if directory(&scope.layout.upgrade_dir())? {
        if let Some(m) = read::<Marker>(&marker(scope))? {
            ensure!(Some(m.bin) == bin, "registered CLI directory changed");
        }
    }
    Ok(Entries {
        bin,
        before,
        original,
        planned: None,
        delta,
        finished: false,
        skipped,
    })
}

pub(super) fn prepare(scope: &Scope, e: &mut Entries) -> Result<()> {
    let i = scope.primary()?;
    let planned = (i, id(&scope.bin.join(COMMANDS[i]))?);
    ensure!(
        *e.planned.get_or_insert(planned) == planned,
        "CLI switch target changed"
    );
    Ok(())
}

pub(super) fn bind(scope: &Scope, e: &mut Entries) -> Result<()> {
    let bin = id(&scope.bin)?;
    ensure!(*e.bin.get_or_insert(bin) == bin, "CLI bin replaced");
    Ok(())
}

// Runner switches only the primary. Replace an old hard link only when the
// snapshot proves it belongs to the previous primary (or this exact switch).
pub(super) fn change(scope: &Scope, e: &mut Entries, restore: bool) -> Result<()> {
    let Some((planned, new_id)) = e.planned else {
        return Ok(());
    };
    let Some(bin) = e.bin else { return Ok(()) };
    ensure!(
        planned < 2 && e.original.is_none_or(|i| i < 2),
        "invalid CLI snapshot"
    );
    ensure!(
        scope.check_bin()? && id(&scope.bin)? == bin,
        "CLI bin changed"
    );
    let primary = if restore { e.original } else { Some(planned) };
    let active = if let Some(i) = primary {
        ensure!(scope.primary()? == i, "CLI selector not restored");
        Some(id(&scope.bin.join(COMMANDS[i]))?)
    } else {
        None
    };
    let j = 1 - primary.unwrap_or(planned);
    let path = scope.bin.join(COMMANDS[j]);
    let wanted = if restore && e.before[j].is_none() {
        None
    } else {
        active
    };
    if !restore && scope.occupied(0) {
        report_skip(0, OCCUPIED);
    }
    if !restore && planned == 1 && scope.occupied(1) {
        report_skip(1, OCCUPIED);
    }
    if !restore && j == 1 && e.before[j].is_none() && scope.occupied(j) {
        e.skipped[j] = true;
    }
    let current = executable(&path);
    let known = current.as_ref().is_ok_and(|file| {
        file.is_none()
            || *file == wanted
            || *file == e.before[j]
            || (restore && *file == Some(new_id))
    });
    // When undoing a cross-name swap the previous alias position may
    // contain the exact primary placed there by this operation.
    if restore && j == planned && current.as_ref().ok() == Some(&Some(new_id)) {
        e.skipped[j] = false;
    }
    if j == 1
        && (e.skipped[j] || !known || (e.finished && !restore && !matches!(&current, Ok(Some(_)))))
    {
        e.skipped[j] = true;
        report_skip(j, OCCUPIED);
    } else {
        let current = current?;
        if current != wanted {
            ensure!(
                (!e.finished || restore)
                    && (current.is_none()
                        || current == e.before[j]
                        || (restore && current == Some(new_id))),
                "foreign or changed CLI alias"
            );
            if current.is_some() {
                ensure!(
                    executable(&path)? == current,
                    "CLI alias changed during switch"
                );
                fs::remove_file(&path)?;
            }
            if let Some(i) = primary.filter(|_| wanted.is_some()) {
                if let Err(error) = fs::hard_link(scope.bin.join(COMMANDS[i]), &path) {
                    if j != 1 || error.kind() != ErrorKind::AlreadyExists {
                        return Err(error.into());
                    }
                    e.skipped[j] = true;
                    report_skip(j, OCCUPIED);
                }
            }
            if !e.skipped[j] {
                ensure!(executable(&path)? == wanted, "CLI link readback failed");
            }
        }
    }
    if restore {
        change_path(scope, e, bin, true)?;
    }
    Ok(())
}

// Only check the complete bin after the short hard link has followed the
// primary. During the swap its old file ID would look like a foreign entry.
pub(super) fn publish_path(scope: &Scope, e: &mut Entries) -> Result<()> {
    let bin = e.bin.context("missing CLI bin identity")?;
    let (_, active) = e.planned.context("missing CLI switch target")?;
    ensure!(
        scope.check_bin()? && id(&scope.bin)? == bin,
        "CLI bin changed"
    );
    if e.delta.is_some() && foreign_in_bin(scope, &[Some(active); 2]) {
        report_notice(
            PATH_SKIP_UNCLAIMED,
            "skipping PATH update because bin contains an unclaimed command",
        );
        e.delta = None;
    }
    change_path(scope, e, bin, false)
}

fn change_path(scope: &Scope, e: &mut Entries, bin: Id, restore: bool) -> Result<()> {
    if let Some(delta) = &e.delta {
        let before = user_path(&scope.home, false)?;
        let bin_path = segment(scope)?;
        if restore {
            let registered = read::<Marker>(&marker(scope))?;
            let ours = registered
                .as_ref()
                .is_some_and(|m| m.bin == bin && m.delta == *delta);
            let interrupted = registered.is_none()
                && delta
                    .append(before.as_ref(), bin_path)
                    .is_ok_and(|after| Some(&after) == before.as_ref());
            if ours || interrupted {
                let after = delta.remove(before.as_ref(), bin_path)?;
                replace(&scope.home, before.as_ref(), after.as_ref())?;
                if registered.is_some() {
                    fs::remove_file(marker(scope))?;
                }
            }
        } else if !e.finished {
            let Ok(after) = delta.append(before.as_ref(), bin_path) else {
                report_notice(
                    PATH_SKIP_CHANGED,
                    "user PATH changed, leaving it untouched",
                );
                e.delta = None;
                e.finished = true;
                return Ok(());
            };
            replace(&scope.home, before.as_ref(), Some(&after))?;
            save(
                &marker(scope),
                &Marker {
                    bin,
                    delta: delta.clone(),
                },
            )?;
        }
    }
    e.finished = true;
    Ok(())
}

pub(super) fn verify(scope: &Scope) -> Result<()> {
    let i = scope.primary()?;
    // Public aliases and user PATH are optional. The registered supervisor
    // remains a mandatory reference even after the primary changes names.
    ensure!(
        executable(&scope.bin.join(COMMANDS[0]))? == Some(id(&scope.bin.join(COMMANDS[i]))?),
        "supervisor command does not refer to the active executable"
    );
    Ok(())
}

pub(super) fn uninstall(scope: &Scope, remove: bool) -> Result<Vec<PathBuf>> {
    if !directory(&scope.layout.upgrade_dir())? {
        return Ok(vec![]);
    }
    let Some(m) = read::<Marker>(&marker(scope))? else {
        return Ok(vec![]);
    };
    ensure!(
        scope.check_bin()? && m.bin == id(&scope.bin)?,
        "registered CLI bin changed"
    );
    let before = user_path(&scope.home, false)?;
    let after = m.delta.remove(before.as_ref(), segment(scope)?)?;
    let mut items = vec![];
    if before != after {
        items.push(scope.bin.clone());
        if remove {
            replace(&scope.home, before.as_ref(), after.as_ref())?;
        }
    }
    if remove {
        fs::remove_file(marker(scope))?;
    }
    Ok(items)
}

#[cfg(test)]
#[test]
fn windows_fresh_hard_links_reverse_swap_rollback_and_uninstall() -> Result<()> {
    struct Temp(PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let root = Temp(std::env::temp_dir().join(format!("Core 测试 {}", uuid::Uuid::new_v4())));
    fs::create_dir(&root.0)?;
    let notifications = std::cell::Cell::new(0);
    let notify = || notifications.set(notifications.get() + 1);
    let probe = Value {
        raw: "probe".into(),
        expand: true,
    };
    replace_and_notify(&root.0, None, Some(&probe), notify)?;
    assert_eq!(notifications.get(), 1);
    replace_and_notify(&root.0, Some(&probe), Some(&probe), notify)?;
    assert!(replace_and_notify(&root.0, None, Some(&probe), notify).is_err());
    assert_eq!(notifications.get(), 1);
    replace_and_notify(&root.0, Some(&probe), None, notify)?;
    assert_eq!(notifications.get(), 2);
    with_test_home(&root.0, || {
        let layout = Layout::at(root.0.join("install"));
        let switch = |i: usize| -> Result<()> {
            let version = ["0.3.1", "0.3.2"][i];
            let release = layout.release_dir(version);
            fs::create_dir_all(&release)?;
            fs::create_dir_all(layout.bin_dir())?;
            let src = release.join(COMMANDS[i]);
            fs::write(&src, version)?;
            layout::copy_file_atomic(&src, &layout.bin_dir().join(COMMANDS[i]))?;
            layout.write_install(&layout::InstallRecord {
                schema: layout::INSTALL_SCHEMA.into(),
                os: "windows".into(),
                service_manager: "cutex-supervisor".into(),
                channel: "release".into(),
                created_at: "2026-12-29".into(),
                active_release: version.into(),
                previous_release: None,
                unit_dir: None,
                task_name: None,
                extra: Default::default(),
            })
        };
        preflight(&layout)?;
        fs::create_dir(&layout.base)?;
        super::snapshot(&layout, "fresh")?;
        switch(0)?;
        apply(&layout, "fresh")?;
        assert!(short_installed(&layout)?);
        // An old process PATH must not hide a conflict in the next login.
        let other = root.0.join("other");
        fs::create_dir(&other)?;
        let external = other.join(COMMANDS[1]);
        fs::write(&external, b"foreign")?;
        let mut scope = Scope::current(&layout)?;
        scope.user_search = vec![other, layout.bin_dir()];
        assert!(scope.occupied(1));
        scope.verify()?;
        scope.user_search.swap(0, 1);
        assert!(scope.occupied(1));
        scope.verify()?;
        assert_eq!(fs::read(external)?, b"foreign");
        let original = user_path(&root.0, false)?.unwrap();
        assert_eq!(original.raw, layout.bin_dir().to_str().unwrap());
        super::snapshot(&layout, "reverse")?;
        switch(1)?;
        apply(&layout, "reverse")?;
        super::verify(&layout)?;
        assert!(short_installed(&layout)?);
        switch(0)?;
        rollback(&layout, "reverse")?;
        super::verify(&layout)?;
        assert!(short_installed(&layout)?);
        let changed = Value {
            raw: format!("first;{};last", original.raw),
            expand: false,
        };
        replace(&root.0, Some(&original), Some(&changed))?;
        super::uninstall(&layout, &root.0)?;
        super::uninstall(&layout, &root.0)?;
        let result = user_path(&root.0, false)?.unwrap();
        assert_eq!(result.raw, "first;last");
        assert!(!result.expand);

        // A lost user PATH segment can be repaired even when the old short
        // hard link still points at the previous primary during the swap.
        super::snapshot(&layout, "reinstall")?;
        apply(&layout, "reinstall")?;
        assert!(short_installed(&layout)?);
        let added = user_path(&root.0, false)?.unwrap();
        assert_eq!(added.raw, format!("first;last;{}", original.raw));
        replace(&root.0, Some(&added), Some(&result))?;
        for (run, conflict) in [("repair", false), ("late-conflict", true)] {
            let scope = Scope::current(&layout)?;
            let (_, receipt) = scope.receipt(run, true)?;
            assert!(receipt.entries.delta.is_some());
            switch(1)?;
            let other = layout.bin_dir().join(format!("{SHORT_COMMAND}.cmd"));
            if conflict {
                fs::write(&other, b"unrelated command")?;
            }
            for _ in 0..2 {
                apply(&layout, run)?;
                super::verify(&layout)?;
                let expected = if conflict { &result } else { &added };
                assert!(user_path(&root.0, false)?.as_ref() == Some(expected));
                assert!(short_installed(&layout)?, "{run}");
            }
            switch(0)?;
            rollback(&layout, run)?;
            assert!(user_path(&root.0, false)?.as_ref() == Some(&result));
            assert!(short_installed(&layout)?);
            if conflict {
                assert_eq!(fs::read(&other)?, b"unrelated command");
                fs::remove_file(other)?;
            }
        }
        super::uninstall(&layout, &root.0)?;
        let occupied = layout.bin_dir().join(format!("{SHORT_COMMAND}.exe"));
        fs::write(&occupied, b"foreign")?;
        super::snapshot(&layout, "conflict")?;
        apply(&layout, "conflict")?;
        super::verify(&layout)?;
        assert!(!short_installed(&layout)?);
        rollback(&layout, "conflict")?;
        super::uninstall(&layout, &root.0)?;
        assert_eq!(fs::read(&occupied)?, b"foreign");

        // Neither a foreign Windows alias nor an earlier PATH copy of the
        // legacy command is the verified supervisor image.
        let alias = layout.bin_dir().join(COMMANDS[1]);
        fs::remove_file(&alias)?;
        fs::write(&alias, b"external alias")?;
        let shortcuts = root.0.join("shortcuts");
        fs::create_dir(&shortcuts)?;
        let external = shortcuts.join(COMMANDS[0]);
        fs::write(&external, b"external launcher")?;
        let mut scope = Scope::current(&layout)?;
        scope.search.insert(0, shortcuts);
        assert!(scope.occupied(0));
        scope.receipt("external", true)?;
        scope.change("external", false)?;
        scope.verify()?;
        assert!(!path_present(&scope)?);
        scope.change("external", true)?;
        super::uninstall(&layout, &root.0)?;
        assert_eq!(fs::read(alias)?, b"external alias");
        assert_eq!(fs::read(external)?, b"external launcher");
        Ok(())
    })
}
