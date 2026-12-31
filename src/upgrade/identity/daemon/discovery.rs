//! Only read-only manager discovery during first use. Mutating service
//! operations have their own acknowledgement and recovery protocols.
use super::*;
use crate::checked_operation;
use std::{
    cell::OnceCell,
    io::Read,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const DISCOVERY_BUDGET: Duration = Duration::from_secs(10);
const MAX_LISTING_BYTES: usize = 16 * 1024 * 1024;

#[derive(Default)]
pub(super) struct Queries(OnceCell<Instant>);

impl Exec for Queries {
    fn run(&self, program: &str, args: &[String]) -> Result<String> {
        // Share one budget across the observations before and under the lock.
        let deadline = *self.0.get_or_init(|| Instant::now() + DISCOVERY_BUDGET);
        query(Command::new(program).args(args), deadline)
    }
}

// On Windows the Rust 1.95 ChildStdout bulk drain can abort on a pending
// overlapped read. Use ordinary reads. A prefix cannot prove service absence:
// require EOF even at the exact limit and stop after one extra byte.
fn read_listing(output: impl Read, limit: usize) -> Result<Vec<u8>> {
    let mut reader = output.take((limit as u64).saturating_add(1));
    let mut bytes = Vec::new();
    let mut chunk = [0; 8192];
    loop {
        match reader.read(&mut chunk) {
            Ok(0) => return Ok(bytes),
            Ok(n) => {
                ensure!(n <= limit - bytes.len(), "service discovery output exceeds {limit} bytes");
                bytes.extend_from_slice(&chunk[..n]);
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        }
    }
}

fn query(command: &mut Command, deadline: Instant) -> Result<String> {
    ensure!(Instant::now() < deadline, "service discovery timed out");
    let mut child = checked_operation!(ProcessStart, command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn())?;
    let result = (|| {
        // Drain concurrently, including listings larger than a pipe buffer.
        // Do not wait indefinitely for EOF inherited by another process.
        let stdout = child.stdout.take().context("missing service query output")?;
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::Builder::new().name("service-discovery".into()).spawn(move || {
            let _ = tx.send(read_listing(stdout, MAX_LISTING_BYTES));
        })?;
        let left = deadline.saturating_duration_since(Instant::now());
        let bytes = checked_operation!(ThreadWait, rx.recv_timeout(left))
            .with_context(|| format!("service discovery did not complete within the remaining {} ms", left.as_millis()))??;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            ensure!(!left.is_zero(), "service discovery timed out");
            if let Some(status) = child.try_wait()? {
                ensure!(status.success(), "service discovery failed");
                return Ok(String::from_utf8_lossy(&bytes).into_owned());
            }
            checked_operation!(RetrySleep, std::thread::sleep(left.min(Duration::from_millis(5))));
        }
    })();
    if result.is_err() {
        let _ = checked_operation!(ProcessStop, child.kill());
        let _ = checked_operation!(ProcessWait, child.wait());
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovery_exhausted_budget_never_launches_a_query() {
        let queries = Queries(OnceCell::from(Instant::now()));
        let error = queries.run("not-a-service-manager", &[]).unwrap_err();
        assert!(error.to_string().contains("timed out"));
    }

    #[test]
    fn discovery_requires_eof_at_the_output_limit_and_never_uses_a_prefix() {
        let valid = b"complete";
        assert_eq!(read_listing(&valid[..], valid.len()).unwrap(), &valid[..]);
        let mut input = std::io::Cursor::new(b"complete\nconflicting-service");
        let error = read_listing(&mut input, valid.len()).unwrap_err();
        assert!(error.to_string().contains("output exceeds"));
        assert_eq!(input.position(), valid.len() as u64 + 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn discovery_rejects_oversized_output_and_reaps_the_still_running_writer() {
        let pid_file = std::env::temp_dir().join(format!("discovery-{}.pid", uuid::Uuid::new_v4()));
        let script = format!(r#"echo $$ > "$1"; printf '%{}s' end; exec sleep 30"#, MAX_LISTING_BYTES + 1);
        let error = query(
            Command::new("/bin/sh").args(["-c", &script, "discovery"]).arg(&pid_file),
            Instant::now() + DISCOVERY_BUDGET,
        ).unwrap_err();
        assert!(error.to_string().contains("output exceeds"), "{error:#}");
        let pid: u32 = std::fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
        assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
        std::fs::remove_file(pid_file).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn discovery_second_observation_does_not_restart_the_budget() {
        let queries = Queries::default();
        let args = ["-c".to_owned(), "printf listing".to_owned()];
        assert_eq!(queries.run("/bin/sh", &args).unwrap(), "listing");
        let deadline = *queries.0.get().unwrap();
        assert_eq!(queries.run("/bin/sh", &args).unwrap(), "listing");
        assert_eq!(queries.0.get(), Some(&deadline));
    }

    #[cfg(windows)]
    fn synthetic_listing(script: &str) -> Command {
        use std::os::windows::process::CommandExt;
        let system = std::path::PathBuf::from(std::env::var_os("SystemRoot").unwrap());
        assert!(system.is_absolute());
        let mut command = Command::new(system.join(r"System32\WindowsPowerShell\v1.0\powershell.exe"));
        command.creation_flags(windows_sys::Win32::System::Threading::CREATE_NO_WINDOW);
        command.args(["-NoLogo", "-NonInteractive", "-NoProfile", "-Command", script]);
        command
    }

    #[cfg(windows)]
    #[test]
    fn discovery_drains_delayed_windows_pipe_across_multiple_reads() {
        let mut cmd = synthetic_listing(
            "Start-Sleep -Milliseconds 150; [Console]::Out.Write(('x' * 131072)); [Console]::Out.Write('end')",
        );
        let listing = query(&mut cmd, Instant::now() + DISCOVERY_BUDGET).unwrap();
        assert_eq!(listing, format!("{}end", "x".repeat(131072)));
    }

    #[cfg(windows)]
    #[test]
    fn discovery_windows_query_cannot_complete_with_a_partial_listing() {
        let mut cmd = synthetic_listing("[Console]::Out.Write('prefix'); Start-Sleep -Seconds 30");
        let start = Instant::now();
        let error = query(&mut cmd, start + Duration::from_secs(2)).unwrap_err();
        assert!(error.to_string().contains("did not complete"), "{error:#}");
        assert!(start.elapsed() < DISCOVERY_BUDGET);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn discovery_drains_large_listings_and_reaps_a_slow_query() {
        let output = query(
            Command::new("/bin/sh").args(["-c", "printf '%131072s' end"]),
            Instant::now() + Duration::from_secs(5),
        ).unwrap();
        assert_eq!(output.len(), 131072);
        let start = Instant::now();
        let error = query(
            Command::new("/bin/sh").args(["-c", "exec sleep 10"]),
            start + Duration::from_millis(150),
        ).unwrap_err();
        assert!(error.to_string().contains("did not complete"));
        assert!(start.elapsed() < Duration::from_secs(5));
    }
}
