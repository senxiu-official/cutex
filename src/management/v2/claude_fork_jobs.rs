//! Durable binding between an authenticated request and exactly one adapter target.
//! The daemon may finish that binding later. It must never redispatch the native call.
use super::*;
use crate::management::v2::session_fork::SessionForkRequest;

/// There is no safe native retry after an ambiguous dispatch. Release only
/// the management reservation after a day, never the projection or receipt.
const RECOVERY_WINDOW_MS: i64 = 24 * 60 * 60 * 1000;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdapterIdentity {
    pub pid: u32,
    pub started_at: Option<DateTime<Utc>>,
}

impl AdapterIdentity {
    pub fn capture(pid: u32) -> Self {
        Self {
            pid,
            started_at: crate::platform::process::process_started_at(pid).ok(),
        }
    }

    pub fn exited(&self) -> bool {
        use crate::platform::process::{process_liveness, process_started_at};
        match process_started_at(self.pid) {
            Ok(current) => self.started_at.is_some_and(|old| old != current),
            Err(_) => process_liveness(self.pid) == Some(false),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Intent {
    pub source: String,
    #[serde(default)]
    pub source_cwd: Option<String>,
    #[serde(default)]
    pub adapter: Option<AdapterIdentity>,
    pub source_thread: String,
    pub source_profile: Option<String>,
    pub source_home: PathBuf,
    pub target: String,
    pub thread: String,
    pub target_home: PathBuf,
    pub cwd: String,
    pub name: String,
    pub model: String,
    pub effort: Option<String>,
    pub project: Option<String>,
    pub request: SessionForkRequest,
}

impl Intent {
    pub fn source_matches(&self, row: Option<&crate::session::model::CutexSessionRecord>) -> bool {
        let Some(row) = row else { return false };
        let cwd = self
            .source_cwd
            .as_deref()
            .or_else(|| self.request.worktree.is_none().then_some(self.cwd.as_str()));
        !row.is_retired()
            && row.cutex_session_id == self.source
            && cwd.is_none_or(|expected| std::path::Path::new(expected) == std::path::Path::new(&row.cwd))
            && row
                .claude_session
                .as_ref()
                .is_some_and(|c| c.thread_id == self.source_thread)
    }

    pub fn matches(&self, other: &SessionForkRequest) -> bool {
        let mut original = self.request.clone();
        original.request_id.clone_from(&other.request_id);
        original.resume_target.clone_from(&other.resume_target);
        &original == other
    }
}

pub struct Job {
    pub intent: Intent,
    pub result: Option<Value>,
    pub updated_at: i64,
}

impl Job {
    pub fn recent(&self) -> bool {
        now_ms().saturating_sub(self.updated_at) < 60_000
    }
}

impl RequestIdempotencyRepository {
    pub fn claude_fork_job(&self, source: &str) -> anyhow::Result<Option<Job>> {
        self.with_connection(|db| {
            let row = db
                .query_row(
                    "SELECT intent,result,updated_at FROM claude_fork_jobs WHERE source=?1",
                    [source],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get(2)?)),
                )
                .optional()?;
            row.map(|(intent, result, updated_at)| {
                Ok(Job {
                    intent: serde_json::from_str(&intent)?,
                    result: result.as_deref().map(serde_json::from_str).transpose()?,
                    updated_at,
                })
            })
            .transpose()
        })
    }

    pub fn reserve_claude_fork(&self, intent: &Intent) -> anyhow::Result<()> {
        let body = serde_json::to_string(intent)?;
        self.with_connection(|db| {
            let tx = crate::platform::lock_accounting::runtime::Immediate::begin(db, "idempotency_fork")?;
            // Never replace pending work, including another caller's checkout.
            tx.execute("DELETE FROM claude_fork_jobs WHERE source=?1 AND result IS NOT NULL
                AND NOT EXISTS (SELECT 1 FROM requests WHERE cutex_session_id=source
                AND requests.request_id=claude_fork_jobs.request_id AND body_sha256=claude_fork_jobs.body_sha256
                AND (state<>'completed' OR response_status<>200))",
                [&intent.source])?;
            let n = tx.execute(
                "INSERT INTO claude_fork_jobs(source,target,request_id,body_sha256,intent,updated_at)
                 SELECT cutex_session_id,?1,request_id,body_sha256,?2,?3 FROM requests WHERE cutex_session_id=?4
                 AND request_id=?5 AND state='forwarded' AND process_instance_id=?6",
                params![intent.target,body,now_ms(),intent.source,intent.request.request_id,self.process_instance_id],
            )?;
            anyhow::ensure!(n==1,"Claude fork requires an active management request");
            tx.commit()?;
            Ok(())
        })
    }

    pub fn discard_claude_fork(&self, source: &str, target: &str) -> anyhow::Result<()> {
        self.with_connection(|db| {
            db.execute(
                "DELETE FROM claude_fork_jobs WHERE source=?1 AND target=?2 AND result IS NULL",
                [source, target],
            )?;
            Ok(())
        })
    }

    pub fn finish_claude_fork(&self, source: &str, target: &str, result: &Value) -> anyhow::Result<()> {
        anyhow::ensure!(
            result["newCutexSessionId"] == target,
            "Claude fork result target mismatch"
        );
        let result = serde_json::to_string(result)?;
        self.with_connection(|db| {
            anyhow::ensure!(
                db.execute(
                    "UPDATE claude_fork_jobs SET result=?3,updated_at=?4
                WHERE source=?1 AND target=?2 AND result IS NULL",
                    params![source, target, result, now_ms()]
                )? == 1,
                "Claude fork reservation changed"
            );
            Ok(())
        })
    }

    pub(crate) fn pending_claude_forks(&self) -> anyhow::Result<Vec<Intent>> {
        let rows = self.with_connection(|db| {
            let mut query = db.prepare(
                "SELECT j.intent FROM claude_fork_jobs j WHERE j.next_check<=?1
                 AND EXISTS (SELECT 1 FROM requests r WHERE r.cutex_session_id=j.source
                   AND r.request_id=j.request_id AND r.body_sha256=j.body_sha256
                   AND (r.state='outcome_unknown' OR
                     (r.state='forwarded' AND r.process_instance_id<>?2) OR
                     (r.state='completed' AND r.response_status>=400)))
                 ORDER BY j.next_check LIMIT 16",
            )?;
            let rows = query
                .query_map(params![now_ms(), self.process_instance_id], |r| {
                    r.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })?;
        rows.iter().map(|row| Ok(serde_json::from_str(row)?)).collect()
    }

    pub(crate) fn claim_claude_recovery(&self, intent: &Intent) -> anyhow::Result<bool> {
        self.with_connection(|db| {
            let now = now_ms();
            Ok(db.execute(
                "UPDATE claude_fork_jobs SET next_check=?1 + CASE WHEN updated_at<?1-1800000
                    THEN 300000 ELSE 15000 END WHERE source=?2 AND target=?3 AND request_id=?4 AND next_check<=?1",
                params![now, intent.source, intent.target, intent.request.request_id],
            )? == 1)
        })
    }

    /// Only called for a lost reply or stopped Management process. Keep the
    /// original request tombstone, files, and audit receipt for owner recovery.
    pub(crate) fn retire_claude_recovery(
        &self,
        intent: &Intent,
        invalid_source: bool,
    ) -> anyhow::Result<bool> {
        self.with_connection(|db| {
            Ok(db.execute(
                "DELETE FROM claude_fork_jobs WHERE source=?1 AND target=?2 AND request_id=?3
                 AND (?4 OR updated_at<=?5)",
                params![
                    intent.source,
                    intent.target,
                    intent.request.request_id,
                    invalid_source,
                    now_ms().saturating_sub(RECOVERY_WINDOW_MS)
                ],
            )? == 1)
        })
    }

    pub(crate) fn settle_claude_fork(&self, intent: &Intent, body: &Value) -> anyhow::Result<bool> {
        anyhow::ensure!(
            body["cutexSessionId"] == intent.source
                && body["requestId"] == intent.request.request_id
                && body["cutex"]["method"] == crate::management::v2::session_fork::METHOD
                && body["cutex"]["result"]["newCutexSessionId"] == intent.target,
            "recovered response does not match the reserved fork"
        );
        let text = serde_json::to_string(body)?;
        let digest = sha256_hex(text.as_bytes());
        let retained = (text.len() <= self.policy.max_retained_body_bytes).then_some(text);
        self.with_connection(|db| {
            Ok(db.execute("UPDATE requests SET state='completed',updated_at=?1,response_status=200,
                response_reason='OK',response_body=?2,response_sha256=?3
                WHERE cutex_session_id=?4 AND request_id=?5 AND
                  (state='outcome_unknown' OR (state='forwarded' AND process_instance_id<>?6)
                  OR (state='completed' AND response_status>=400))
                  AND EXISTS (SELECT 1 FROM claude_fork_jobs j WHERE j.source=?4 AND j.target=?7
                     AND j.request_id=requests.request_id AND j.body_sha256=requests.body_sha256 AND j.result IS NOT NULL)",
                params![now_ms(),retained,digest,intent.source,intent.request.request_id,self.process_instance_id,intent.target])?==1)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Intent {
        Intent {
            source: "cutex.source".into(),
            source_cwd: Some("work".into()),
            adapter: None,
            source_thread: "source-thread".into(),
            source_profile: Some("test".into()),
            source_home: "source".into(),
            target: "cutex.target".into(),
            thread: "thread".into(),
            target_home: "target".into(),
            cwd: "work".into(),
            name: "Archive".into(),
            model: "sonnet".into(),
            effort: None,
            project: None,
            request: SessionForkRequest {
                request_id: "r1".into(),
                ..Default::default()
            },
        }
    }

    #[test]
    fn restart_resumes_only_the_bound_target_and_settles_original_key() {
        let root = std::env::temp_dir().join(format!("cutex-fork-restart-{}", Uuid::new_v4()));
        let source = "cutex.source";
        let request = json!({"method":"cutex/session/fork","params":{},"requestId":"r1"});
        let repo = RequestIdempotencyRepository::open(&root, "before".into()).unwrap();
        let intent = fixture();
        assert!(repo.reserve_claude_fork(&intent).is_err());
        assert!(matches!(
            repo.begin(source, "r1", &request).unwrap(),
            BeginRequest::Forward(_)
        ));
        repo.reserve_claude_fork(&intent).unwrap();
        assert!(repo.pending_claude_forks().unwrap().is_empty());
        let mut other = intent.clone();
        other.target = "cutex.other".into();
        assert!(repo.reserve_claude_fork(&other).is_err());
        drop(repo);

        let repo = RequestIdempotencyRepository::open(&root, "after".into()).unwrap();
        let jobs = repo.pending_claude_forks().unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].target, "cutex.target");
        let mut clicked_again = intent.request.clone();
        clicked_again.request_id = "r2".into();
        assert!(jobs[0].matches(&clicked_again));
        clicked_again.after_turn_id = Some("earlier".into());
        assert!(!jobs[0].matches(&clicked_again));
        let facts = json!({"newCutexSessionId":"cutex.target"});
        let response = json!({"requestId":"r1","cutexSessionId":source,
            "cutex":{"method":"cutex/session/fork","result":facts}});
        assert!(!repo.settle_claude_fork(&intent, &response).unwrap());
        assert!(repo.finish_claude_fork(source, "cutex.other", &facts).is_err());
        repo.finish_claude_fork(source, "cutex.target", &facts).unwrap();
        assert!(repo.settle_claude_fork(&other, &response).is_err());
        assert!(repo.settle_claude_fork(&intent, &response).unwrap());
        assert!(!repo.settle_claude_fork(&intent, &response).unwrap());
        assert!(repo.pending_claude_forks().unwrap().is_empty());
        let BeginRequest::Completed(result) = repo.begin(source, "r1", &request).unwrap() else {
            panic!("original key did not replay")
        };
        assert_eq!(result.body, response);
        drop(repo);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn claude_fork_recovery_caps_liveness_uncertainty_without_losing_the_request_tombstone() {
        let root = std::env::temp_dir().join(format!("cutex-fork-abandon-{}", Uuid::new_v4()));
        let repo = RequestIdempotencyRepository::open(&root, "test".into()).unwrap();
        let intent = fixture();
        let body = json!({"method":"cutex/session/fork","params":{}});
        let BeginRequest::Forward(claim) = repo.begin(&intent.source, "r1", &body).unwrap() else {
            panic!()
        };
        repo.reserve_claude_fork(&intent).unwrap();
        repo.mark_outcome_unknown(&claim).unwrap();
        assert!(!repo.retire_claude_recovery(&intent, false).unwrap());
        repo.with_connection(|db| {
            db.execute(
                "UPDATE claude_fork_jobs SET updated_at=?1 WHERE source=?2",
                params![now_ms() - RECOVERY_WINDOW_MS - 1, intent.source],
            )?;
            Ok(())
        })
        .unwrap();
        assert!(repo.retire_claude_recovery(&intent, false).unwrap());
        assert!(repo.pending_claude_forks().unwrap().is_empty());
        assert!(matches!(
            repo.begin(&intent.source, "r1", &body).unwrap(),
            BeginRequest::OutcomeUnknown
        ));
        assert!(!AdapterIdentity::capture(std::process::id()).exited());
        drop(repo);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn unresolved_fork_survives_expiry_and_is_released_only_by_its_target() {
        let root = std::env::temp_dir().join(format!("cutex-fork-expiry-{}", Uuid::new_v4()));
        let intent = fixture();
        let repo = RequestIdempotencyRepository::open_with_policy(
            &root,
            "first".into(),
            RetentionPolicy {
                pending_ttl: Duration::ZERO,
                ..Default::default()
            },
        )
        .unwrap();
        let BeginRequest::Forward(claim) = repo
            .begin(&intent.source, "r1", &json!({"method":"cutex/session/fork"}))
            .unwrap()
        else {
            panic!()
        };
        repo.reserve_claude_fork(&intent).unwrap();
        repo.mark_outcome_unknown(&claim).unwrap();
        repo.with_connection(|db| {
            db.execute("UPDATE requests SET updated_at=0 WHERE request_id='r1'", [])?;
            Ok(())
        })
        .unwrap();
        repo.prune_now().unwrap();
        repo.discard_claude_fork(&intent.source, "wrong").unwrap();
        assert_eq!(repo.pending_claude_forks().unwrap().len(), 1);
        repo.discard_claude_fork(&intent.source, &intent.target).unwrap();
        assert!(repo.pending_claude_forks().unwrap().is_empty());
        drop(repo);
        std::fs::remove_dir_all(root).unwrap();
    }
}
