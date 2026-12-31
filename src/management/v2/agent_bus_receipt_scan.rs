//! Enumerate validated positive candidates only. Missing or isolated rows
//! are never evidence of absence and never authorize a new submission.
use super::super::hot_store;
use super::*;
use std::time::{Duration, Instant};

#[derive(Default)]
pub struct NativeReceiptScan {
    pub envelopes: Vec<crate::app_server::external_input::Envelope>,
    pub timeline_pending: bool,
    pub invalid_rows: usize,
}

const LOG_INTERVAL: Duration = Duration::from_secs(300);
const MAX_ERRORS: usize = 256;

#[derive(Default)]
struct Diagnostics(BTreeMap<(String, Option<u64>, &'static str), Instant>);
impl Diagnostics {
    fn due(
        &mut self,
        id: &str,
        generation: Option<u64>,
        reason: &'static str,
        now: Instant,
    ) -> bool {
        let key = (id.chars().take(512).collect(), generation, reason);
        if self
            .0
            .get(&key)
            .is_some_and(|then| now.saturating_duration_since(*then) < LOG_INTERVAL)
        {
            return false;
        }
        if self.0.len() >= MAX_ERRORS {
            self.0
                .retain(|_, then| now.saturating_duration_since(*then) < LOG_INTERVAL);
            if self.0.len() >= MAX_ERRORS {
                return false;
            }
        }
        self.0.insert(key, now);
        true
    }
}

/// Log only bounded identifiers and fixed reason labels. Limit both
/// repeated diagnostics per item and the total number of distinct keys.
pub fn log_isolated_bus_row(id: &str, generation: Option<u64>, reason: &'static str) {
    static LOG: std::sync::OnceLock<Mutex<Diagnostics>> = std::sync::OnceLock::new();
    let due = LOG
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .due(id, generation, reason, Instant::now());
    if due {
        let id = id.chars().take(512).collect::<String>();
        eprintln!("Bus row isolated message={id:?} generation={generation:?} field={reason}");
    }
}

#[derive(Clone, Copy)]
pub(super) enum Selection<'a> {
    Receipts(&'a str),
    Pending,
    Outbox,
}

impl Selection<'_> {
    fn matches(self, row: &Value) -> bool {
        let snapshot = &row["snapshot"];
        match self {
            Self::Receipts(owner) => {
                snapshot["toCutexSessionId"] == owner
                    && matches!(
                        snapshot["state"].as_str(),
                        Some("pending" | "inbox_accepted")
                    )
            }
            Self::Pending => {
                snapshot["state"] == "pending" && row["settlement"]["closure"].is_null()
            }
            Self::Outbox => {
                !row["settlement"]["closure"].is_null()
                    && row["settlement"]["pendingSessions"]
                        .as_array()
                        .is_some_and(|s| !s.is_empty())
            }
        }
    }
}

fn checked_message(
    version: u8,
    id: &str,
    bytes: &[u8],
) -> Result<StoredAgentBusMessage, (Option<u64>, &'static str)> {
    let message: StoredAgentBusMessage =
        serde_json::from_slice(bytes).map_err(|_| (None, "decode"))?;
    let snapshot = &message.snapshot;
    let generation = snapshot
        .external_input
        .as_ref()
        .map(|e| e.runtime_generation);
    if id.is_empty()
        || snapshot.message_id != id
        || message.owner_cutex_session_id != snapshot.to_cutex_session_id
        || snapshot.external_input.as_ref().is_some_and(|e| {
            e.owner_id != message.owner_cutex_session_id
                || !native_id_matches_source(id, &e.message.id)
        })
    {
        return Err((generation, "binding"));
    }
    let mut single = AgentBusMessageStore {
        version,
        ..Default::default()
    };
    single.messages.insert(id.to_owned(), message);
    let valid = validate_store(single).map_err(|err| {
        let reason = match err
            .to_string()
            .strip_prefix("stale acknowledgement durable identity changed: ")
        {
            Some("queuedAt") => "queuedAt",
            Some("sourceOrView") => "sourceOrView",
            Some("acceptedAt") => "acceptedAt",
            Some("attempt") => "attempt",
            _ => "messageValidation",
        };
        (generation, reason)
    })?;
    valid
        .messages
        .into_values()
        .next()
        .ok_or((generation, "missing"))
}

impl AgentBusMessageRepository {
    pub fn native_receipt_scan(&self, owner: &str) -> anyhow::Result<NativeReceiptScan> {
        let mut scan = NativeReceiptScan::default();
        scan.invalid_rows = self.for_each_candidate(Selection::Receipts(owner), |m| {
            if let Some(envelope) = m.snapshot.external_input {
                scan.timeline_pending |= m.native_timeline.is_none();
                if !m
                    .settlement
                    .as_ref()
                    .is_some_and(|s| s.owner_request.is_some())
                {
                    scan.envelopes.push(envelope);
                }
            }
        })?;
        Ok(scan)
    }

    pub fn pending_v2(&self) -> anyhow::Result<Vec<PendingAgentBusMessage>> {
        let mut pending = Vec::new();
        self.for_each_candidate(Selection::Pending, |stored| {
            let snapshot = stored.snapshot;
            let generation = snapshot
                .external_input
                .as_ref()
                .map(|e| e.runtime_generation);
            let id = &snapshot.message_id;
            let Some(message) = stored.canonical_envelope.filter(|m| {
                m.id == *id
                    && m.to_cutex_session_id.as_deref()
                        == Some(snapshot.to_cutex_session_id.as_str())
            }) else {
                log_isolated_bus_row(id, generation, "canonicalEnvelope");
                return;
            };
            let Some(sha) = snapshot
                .semantic_sha256
                .filter(|sha| validate_semantic_sha256(sha).is_ok())
            else {
                log_isolated_bus_row(id, generation, "semanticDigest");
                return;
            };
            pending.push(PendingAgentBusMessage {
                owner_cutex_session_id: stored.owner_cutex_session_id,
                target_cutex_session_id: snapshot.to_cutex_session_id,
                canonical_envelope: message,
                semantic_sha256: sha,
                native_submission_present: snapshot.a2_submission_id.is_some()
                    || snapshot.a4_receipt.is_some()
                    || snapshot.external_input.is_some()
                    || snapshot.external_input_receipt.is_some(),
                stale_release_authorized: snapshot.stale_release_authorized,
            });
        })?;
        Ok(pending)
    }

    /// Read one coherent snapshot, then release the database before any
    /// callback. Global storage errors and unknown versions fail the scan.
    pub(super) fn for_each_candidate(
        &self,
        selection: Selection<'_>,
        mut visit: impl FnMut(StoredAgentBusMessage),
    ) -> anyhow::Result<usize> {
        let db = self.database_path();
        let selected = hot_store::verified_snapshot(&db, "agent_bus", |conn, _| {
            let version = hot_store::verified_row(conn, "agent_bus", "state", "version")?
                .map(|v| serde_json::from_slice::<u8>(&v))
                .transpose()?
                .unwrap_or(2);
            let rows = match selection {
                Selection::Receipts(owner) => hot_store::recipient_recovery_rows(conn, owner)?,
                Selection::Pending => hot_store::pending_redrive_rows(conn)?,
                Selection::Outbox => hot_store::settlement_outbox_rows(conn)?,
            };
            Ok((version, rows))
        })?;
        let (version, rows) = match selected {
            Some(rows) => rows,
            None => self.legacy_candidates(selection)?,
        };
        validate_store(AgentBusMessageStore {
            version,
            ..Default::default()
        })?;
        let mut invalid = 0;
        for ((kind, id), bytes) in rows {
            if kind != "message" {
                continue;
            }
            match checked_message(version, &id, &bytes) {
                Ok(message) => visit(message),
                Err((generation, reason)) => {
                    invalid += 1;
                    log_isolated_bus_row(&id, generation, reason);
                }
            }
        }
        Ok(invalid)
    }

    fn legacy_candidates(&self, selection: Selection<'_>) -> anyhow::Result<(u8, hot_store::Rows)> {
        let db = self.database_path();
        // A legacy-only home may be inspected without creating or migrating
        // it. Fence against a writer installing the database during fallback.
        let _guard = self
            .process_lock
            .lock()
            .map_err(|_| anyhow::anyhow!("agent-bus lock poisoned"))?;
        let _lock = match OpenOptions::new()
            .read(true)
            .open(self.root.join(AGENT_BUS_LOCK_FILE))
        {
            Ok(lock) => {
                lock.lock_shared()?;
                Some(lock)
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        anyhow::ensure!(
            !hot_store::has_store(&db, "agent_bus")?,
            "no verified agent-bus recovery snapshot"
        );
        let bytes = match fs::read(self.root.join(AGENT_BUS_STATE_FILE)) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok((2, Default::default())),
            Err(e) => return Err(e.into()),
        };
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Legacy {
            version: u8,
            #[serde(default)]
            messages: BTreeMap<String, Value>,
            #[serde(default)]
            live_discards: BTreeMap<String, Value>,
        }
        let legacy: Legacy = serde_json::from_slice(&bytes)?;

        let mut rows = hot_store::Rows::new();
        for (id, row) in legacy.messages {
            if selection.matches(&row) && !legacy.live_discards.contains_key(&id) {
                rows.insert(("message".into(), id), serde_json::to_vec(&row)?);
            }
        }
        Ok((legacy.version, rows))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn diagnostics_are_bounded_and_expire_without_coupling_generations() {
        let mut log = Diagnostics::default();
        let now = Instant::now();
        assert!(log.due("one", Some(1), "decode", now));
        assert!(!log.due("one", Some(1), "decode", now + Duration::from_secs(299)));
        assert!(log.due("one", Some(2), "decode", now));
        assert!(log.due("one", Some(1), "binding", now));
        for i in 0..MAX_ERRORS * 2 {
            log.due(&i.to_string(), None, "decode", now);
        }
        assert_eq!(log.0.len(), MAX_ERRORS);
        assert!(!log.due("overflow", None, "decode", now));
        assert!(log.due("one", Some(1), "decode", now + LOG_INTERVAL));
    }
}
