//! Read-only preflight and offline reader. Defaults and selected instance are
//! deliberately unrelated to a saved runtime or its reviewed Job descriptor.
use super::{session_error, snapshot, CutexSessionRecord, JobMcpDescriptor, SessionFailure};
use crate::agent_management::ExplicitLaunchActionReceipt;
use crate::upgrade::avatar_compat::{session_source, SessionRead, SessionSource};
use anyhow::{ensure, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[derive(serde::Deserialize)]
struct Legacy {
    sessions: BTreeMap<String, Box<serde_json::value::RawValue>>,
    #[serde(default)]
    explicit_launch_receipts: BTreeMap<String, ExplicitLaunchActionReceipt>,
}

#[derive(Default)]
struct Pins {
    rows: Vec<CutexSessionRecord>,
    jobs: BTreeMap<String, (u64, JobMcpDescriptor)>,
}

impl Pins {
    // Same generation choice as components::job_service::pinned_descriptors.
    fn receipt(&mut self, receipt: ExplicitLaunchActionReceipt) {
        if let ExplicitLaunchActionReceipt::Runtime(r) = receipt {
            let Some(job) = r.review.job_mcp else { return };
            let key = r.review.subject.cutex_session_id.as_str();
            if self
                .jobs
                .get(key)
                .is_none_or(|(generation, _)| *generation <= r.expected_generation)
            {
                self.jobs
                    .insert(key.to_owned(), (r.expected_generation, job.descriptor));
            }
        }
    }

    fn read(home: &Path, mode: SessionRead) -> Result<Self> {
        let mut pins = Self::default();
        match session_source(home, mode)? {
            SessionSource::Empty => {}
            SessionSource::Legacy(bytes) => {
                let legacy: Legacy = serde_json::from_slice(&bytes)?;
                for (id, raw) in legacy.sessions {
                    pins.rows.push(
                        serde_json::from_str(raw.get())
                            .map_err(|_| session_error(&id, "invalid session record"))?,
                    );
                }
                for receipt in legacy.explicit_launch_receipts.into_values() {
                    pins.receipt(receipt);
                }
            }
            SessionSource::Sqlite(mut db) => {
                let tx = db.transaction()?;
                let version: i64 = tx.query_row("PRAGMA user_version", [], |row| row.get(0))?;
                ensure!(version == 1, "unknown session schema");
                // Schema v1 uses a rowid table. The session ID is not unique:
                // even duplicate bindings must reach the snapshot validator.
                // Keep the same snapshot across pages and the receipt query.
                let budget = crate::store::PageBudget::LIST_DEFAULT;
                let mut sessions = tx.prepare(
                    "SELECT rowid, cutex_session_id, record_json FROM sessions WHERE rowid >= ?1
                     ORDER BY rowid LIMIT ?2",
                )?;
                let limit = i64::try_from(budget.max_rows)?;
                let mut start = Some(i64::MIN);
                while let Some(first) = start {
                    let mut rows = sessions.query([first, limit])?;
                    let (mut count, mut used) = (0, 0);
                    while let Some(row) = rows.next()? {
                        let id = row.get_ref(1)?.as_str()?;
                        let json = row
                            .get_ref(2)?
                            .as_str()
                            .map_err(|_| session_error(id, "invalid session record"))?;
                        if !budget.admits(count, used, json.len()) {
                            break;
                        }
                        let record: CutexSessionRecord = serde_json::from_str(json)
                            .map_err(|_| session_error(id, "invalid session record"))?;
                        if record.cutex_session_id != id {
                            return Err(session_error(id, "inconsistent session binding"));
                        }
                        pins.rows.push(record);
                        count += 1;
                        used += json.len();
                        start = row.get::<_, i64>(0)?.checked_add(1);
                    }
                    if count == 0 {
                        break;
                    }
                }
                let mut receipts = tx.prepare(
                    "SELECT json FROM receipts WHERE map='explicit_launch' ORDER BY key",
                )?;
                let mut rows = receipts.query([])?;
                while let Some(row) = rows.next()? {
                    pins.receipt(serde_json::from_str(row.get_ref(0)?.as_str()?)?);
                }
            }
        }
        // Runtime state (including pending-deployment sidecars) belongs to
        // this instance. External login homes, interpreters and workspaces
        // may legitimately live elsewhere and are compared separately.
        let root = home.canonicalize()?;
        for record in &pins.rows {
            for state in record
                .claude_session
                .iter()
                .map(|c| &c.state_dir)
                .chain(record.dsh_session.iter().map(|d| &d.state_dir))
            {
                validate_state(&root, state, record).map_err(|_| {
                    session_error(
                        &record.cutex_session_id,
                        "invalid or foreign runtime state directory",
                    )
                })?;
            }
        }
        // Like Job Service pruning, exclude receipts left behind after the
        // owning session was removed. Retired rows still own their pins.
        let owners: BTreeSet<_> = pins
            .rows
            .iter()
            .map(|r| r.cutex_session_id.as_str())
            .collect();
        pins.jobs.retain(|id, _| owners.contains(id.as_str()));
        Ok(pins)
    }
}

// A missing offline state directory is admissible only when its nearest
// existing ancestor still belongs to this instance. Never turn a broken
// link, denied lookup or parent traversal into an absent sidecar.
fn validate_state(root: &Path, state: &Path, record: &CutexSessionRecord) -> Result<()> {
    ensure!(
        state.is_absolute()
            && !state
                .components()
                .any(|part| part == std::path::Component::ParentDir),
        "invalid runtime state path"
    );
    for ancestor in state.ancestors() {
        match ancestor.symlink_metadata() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                ensure!(
                    !crate::session::archive::record_has_runtime_claim(record),
                    "missing claimed runtime state"
                );
            }
            other => {
                let meta = other?;
                ensure!(
                    meta.is_dir() && !crate::upgrade::layout::linked(&meta),
                    "linked runtime state"
                );
                let resolved = ancestor.canonicalize()?;
                ensure!(resolved.starts_with(root), "foreign runtime state");
                if resolved == root {
                    return Ok(());
                }
            }
        }
    }
    anyhow::bail!("runtime state boundary unavailable")
}

fn read_pins(home: &Path, mode: SessionRead) -> Result<Pins> {
    Pins::read(home, mode).map_err(|error| {
        if error.is::<SessionFailure>() {
            error
        } else {
            anyhow::anyhow!("runtime session inventory unavailable")
        }
    })
}

impl Pins {
    fn fingerprint(&self) -> Result<String> {
        snapshot(
            &self.rows,
            self.jobs.iter().map(|(id, (_, job))| (id.as_str(), job)),
        )
    }
}

/// Advisory check after draining launches, while the service can still run.
/// Read a single store snapshot. Repeat all checks at the stopped boundary.
pub fn preflight_for_home(home: &Path) -> Result<()> {
    let pins = read_pins(home, SessionRead::LivePreflight)?;
    super::writers::preflight(&pins.rows)?;
    pins.fingerprint().map(drop)
}

/// Supply the trusted, existing data root with writers stopped. Never log
/// raw store, account or path errors.
pub fn fingerprint_for_home(home: &Path) -> Result<String> {
    read_pins(home, SessionRead::Stopped)?.fingerprint()
}

pub(super) fn saved_records(home: &Path) -> Result<Vec<CutexSessionRecord>> {
    Ok(read_pins(home, SessionRead::Stopped)?.rows)
}
