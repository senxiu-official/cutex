//! Linux process occurrence independent of btime, NTP and manual clock steps.
use std::{fs, path::Path};

fn valid_boot(boot: &str) -> bool {
    boot.len() == 36
        && boot.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        })
}
fn identity(boot: &str, stat: &[u8]) -> Option<String> {
    let boot = boot.trim();
    if !valid_boot(boot) {
        return None;
    }
    // comm may contain ')' and need not be valid UTF-8. After its final
    // delimiter, state is field 3 and starttime (clock ticks) is field 22.
    let end = stat.iter().rposition(|b| *b == b')')?;
    let ticks = std::str::from_utf8(&stat[end + 1..])
        .ok()?
        .split_ascii_whitespace()
        .nth(19)?
        .parse::<u64>()
        .ok()?;
    Some(format!("linux:{boot}:{ticks}"))
}

fn read_at(root: &Path, pid: u32) -> Option<String> {
    let boot = fs::read_to_string(root.join("sys/kernel/random/boot_id")).ok()?;
    let stat = fs::read(root.join(format!("{pid}/stat"))).ok()?;
    identity(&boot, &stat)
}

pub fn read(pid: u32) -> Option<String> {
    read_at(Path::new("/proc"), pid)
}

pub fn changed(saved: &str, current: &str) -> Option<bool> {
    let (boot, ticks) = saved.strip_prefix("linux:")?.split_once(':')?;
    if !valid_boot(boot) || ticks.parse::<u64>().ok()?.to_string() != ticks {
        return None;
    }
    Some(saved != current)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wall_clock_step_does_not_retire_same_linux_writer() {
        let pid = std::process::id();
        let actual = read(pid).unwrap();
        let root = std::env::temp_dir().join(format!("memory-clock-{pid}"));
        fs::create_dir(&root).unwrap();
        fs::create_dir_all(root.join("sys/kernel/random")).unwrap();
        fs::create_dir(root.join(pid.to_string())).unwrap();
        for path in [
            "sys/kernel/random/boot_id".to_owned(),
            format!("{pid}/stat"),
        ] {
            fs::copy(Path::new("/proc").join(&path), root.join(&path)).unwrap();
        }
        for btime in [1700000000, 1700100000, 1699999999] {
            fs::write(root.join("stat"), format!("btime {btime}\n")).unwrap();
            assert_eq!(changed(&actual, &read_at(&root, pid).unwrap()), Some(false));
        }
        assert_eq!(read_at(&root, 0), None);
        assert_eq!(changed("2026-12-16T00:00:00Z", &actual), None);
        fs::remove_dir_all(&root).unwrap();
    }
    #[test]
    fn raw_ticks_detect_reuse_and_boot_id_detects_reboot() {
        let a = "11111111-1111-1111-1111-111111111111";
        let b = "22222222-2222-2222-2222-222222222222";
        let stat = |ticks| format!("100 (has ) spaces) S {}{ticks} 999", "0 ".repeat(18));
        let before = identity(a, stat(123).as_bytes()).unwrap();
        assert_eq!(before, format!("linux:{a}:123"));
        assert_eq!(
            changed(&before, &identity(a, stat(124).as_bytes()).unwrap()),
            Some(true)
        );
        assert_eq!(
            changed(&before, &identity(b, stat(123).as_bytes()).unwrap()),
            Some(true)
        );
        assert_eq!(identity(a, b"1 () R"), None);
    }
}
