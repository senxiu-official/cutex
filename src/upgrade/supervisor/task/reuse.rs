//! A legacy child record can lack the kernel creation time. Only shutdown
//! checks use this evidence. It never authorizes adoption or a stop request.
use super::{regular, same_object};
use crate::upgrade::supervisor::{ChildStatus, Status};
use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Utc};
use std::path::Path;

fn verify_times(
    status: &Status,
    child: &ChildStatus,
    written: DateTime<Utc>,
    created: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<()> {
    let since = DateTime::parse_from_rfc3339(&status.started_at)?;
    let launched = DateTime::parse_from_rfc3339(
        child
            .started_at
            .as_deref()
            .context("missing child launch time")?,
    )?;
    let heartbeat = DateTime::parse_from_rfc3339(&status.heartbeat_at)?;
    // Slot::start records the launch after spawn, then run_loop writes the
    // heartbeat. Windows file timestamps can lag the heartbeat. Both must
    // independently predate process creation by millisecond bucket.
    ensure!(
        child.process_started_at.is_none()
            && !child.adopted
            && matches!(child.state.as_str(), "running" | "stopping")
            && child.pid.is_some_and(|pid| pid != 0 && pid != status.pid)
            && since.timestamp() > 0
            && since <= launched
            && launched <= heartbeat
            && heartbeat.timestamp_millis() < created.timestamp_millis()
            && written.timestamp_millis() < created.timestamp_millis()
            && created <= now,
        "cannot prove that the current process started after the supervisor record"
    );
    Ok(())
}

fn verify_image(image: &Path, bin: &Path, main: &str) -> Result<()> {
    regular(image, false)?;
    regular(bin, true)?;
    let base = bin.parent().context("missing installation root")?;
    ensure!(
        !image.canonicalize()?.starts_with(base.canonicalize()?),
        "process image is inside the installation"
    );
    ensure!(
        !same_object(
            image.parent().context("missing process image directory")?,
            bin
        )?,
        "process still uses the installation bin directory"
    );
    for name in [super::CUTEX_EXE, main, super::FACADE_EXE] {
        let managed = bin.join(name);
        regular(&managed, false)?;
        ensure!(
            !same_object(image, managed)?,
            "process still uses an installed program"
        );
    }
    Ok(())
}

fn confirm_exit(live: Option<bool>, prove_reuse: impl FnOnce() -> Result<()>) -> Result<()> {
    match live {
        Some(false) => Ok(()),
        Some(true) => prove_reuse(),
        None => anyhow::bail!("unknown process liveness"),
    }
}

#[cfg(windows)]
pub(super) fn require_gone(
    layout: &super::Layout,
    status: &Status,
    child: &ChildStatus,
    pid: u32,
) -> Result<()> {
    use crate::platform::process;
    use crate::upgrade::{program_pair::ProgramPair, supervisor};
    ensure!(pid != 0, "invalid supervisor child PID");
    confirm_exit(process::process_liveness(pid), || {
        let path = supervisor::status_path(layout);
        regular(&path, false)?;
        let written = std::fs::symlink_metadata(&path)?.modified()?;
        let created = process::process_started_at(pid)?;
        verify_times(status, child, written.into(), created, Utc::now())?;
        let record = layout.verify_install()?;
        let pair = ProgramPair::for_release(&record.active_release)?;
        let image = process::process_executable(pid)?;
        verify_image(&image, &layout.bin_dir(), pair.main_name())?;
        // The process probes open separate handles. Reject an intervening PID
        // change, a lost query or a new status rather than combining observations.
        ensure!(
            process::process_started_at(pid)? == created
                && process::process_liveness(pid) == Some(true)
                && supervisor::checked_status(layout)?.as_ref() == Some(status)
                && std::fs::symlink_metadata(&path)?.modified()? == written,
            "supervisor child evidence changed"
        );
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_liveness_or_inaccessible_process_is_not_exit_evidence() {
        assert!(confirm_exit(None, || panic!("unknown process")).is_err());
        assert!(confirm_exit(Some(false), || panic!("absent process")).is_ok());
        let denied = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
        assert!(confirm_exit(Some(true), || Err(denied.into())).is_err());
    }

    #[test]
    fn missing_creation_time_requires_a_consistent_earlier_status() -> Result<()> {
        let now = Utc::now();
        let before = |seconds| now - chrono::Duration::seconds(seconds);
        let child = ChildStatus {
            pid: Some(42),
            state: "running".into(),
            started_at: Some(before(8).to_rfc3339()),
            ..Default::default()
        };
        let mut status = Status {
            schema: crate::upgrade::supervisor::STATUS_SCHEMA.into(),
            pid: 41,
            version: "fixture".into(),
            started_at: before(9).to_rfc3339(),
            heartbeat_at: before(7).to_rfc3339(),
            desired: crate::upgrade::supervisor::Desired::Running,
            ack_seq: 0,
            bus: child.clone(),
            management: Default::default(),
        };
        let written = before(6);
        verify_times(&status, &child, written, before(2), now)?;
        for created in [before(8), written, now + chrono::Duration::seconds(1)] {
            assert!(verify_times(&status, &child, written, created, now).is_err());
        }
        let mut bad = child.clone();
        bad.started_at = None;
        assert!(verify_times(&status, &bad, written, before(2), now).is_err());
        bad = child.clone();
        bad.process_started_at = Some("broken".into());
        assert!(verify_times(&status, &bad, written, before(2), now).is_err());
        // A coarse file clock can be behind a valid heartbeat.
        status.heartbeat_at = before(4).to_rfc3339();
        verify_times(&status, &child, written, before(2), now)?;
        let created = DateTime::from_timestamp_millis(before(2).timestamp_millis()).unwrap()
            + chrono::Duration::microseconds(500);
        status.heartbeat_at = (created - chrono::Duration::microseconds(500)).to_rfc3339();
        assert!(verify_times(&status, &child, written, created, now).is_err());
        for heartbeat in ["bad".into(), before(9).to_rfc3339(), before(2).to_rfc3339(), before(1).to_rfc3339()] {
            status.heartbeat_at = heartbeat;
            assert!(verify_times(&status, &child, written, before(2), now).is_err());
        }
        Ok(())
    }

    #[test]
    fn reused_pid_requires_a_readable_distinct_image_even_across_hard_links() -> Result<()> {
        use std::fs;
        let root = crate::upgrade::stage::fixtures::temp("pid-reuse");
        let bin = root.join("installation/bin");
        fs::create_dir_all(&bin)?;
        let main = "tethys-une-core.exe";
        let outside = root.join("outside");
        fs::write(&outside, "fixture")?;
        assert!(verify_image(&outside, &bin, main).is_err());
        for name in [super::super::CUTEX_EXE, main, super::super::FACADE_EXE] {
            fs::write(bin.join(name), "installed")?;
        }
        verify_image(&outside, &bin, main)?;
        let other = root.join("installation/other");
        fs::write(&other, "other")?;
        assert!(verify_image(&other, &bin, main).is_err());
        assert!(verify_image(&root.join("unknown"), &bin, main).is_err());
        let alias = root.join("alias");
        fs::hard_link(bin.join(main), &alias)?;
        assert!(verify_image(&alias, &bin, main).is_err());
        fs::remove_dir_all(root)?;
        Ok(())
    }
}
