//! Transaction domains (design 058 §9, first row).
//!
//! A domain is one SQLite file, or one JSON/JSONL file or directory together
//! with its lock. Atomicity exists only inside a domain; follow-up work in
//! another domain goes through the outbox. There is no host-wide database.
//! A new SQL store joins an existing domain only when its writes must be
//! atomic with rows already there.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DomainKind {
    Sqlite,
    /// The store's canonical JSON file (or directory) and its lock.
    OwnFile,
    /// Written by a native runtime or a runtime component, not by cutex.
    External,
}

#[derive(Debug)]
pub struct TxDomain {
    pub id: &'static str,
    pub kind: DomainKind,
    /// Relative to the cutex home, except for the detached maintenance inbox.
    /// Empty for `OwnFile`.
    pub path: &'static str,
    pub note: &'static str,
}

macro_rules! sqlite_domain {
    ($name:ident, $id:literal, $path:literal, $note:literal) => {
        pub static $name: TxDomain = TxDomain {
            id: $id,
            kind: DomainKind::Sqlite,
            path: $path,
            note: $note,
        };
    };
}

sqlite_domain!(
    MANAGEMENT_STATE,
    "management-state",
    "runtime/management-v2/management-state.sqlite3",
    "hot_store rows (asks, agent_bus, settlement evidence) and the asks cold archive; per-store generation CAS"
);
sqlite_domain!(SESSIONS, "sessions", "cutex-sessions.sqlite3", "session rows and receipts");
sqlite_domain!(
    OPERATION_NOTICES,
    "operation-notices",
    "runtime/operation-notices/outbox.sqlite3",
    "operation notice imports, batches and delivery receipts"
);
sqlite_domain!(SERVICE_ACTIVITY, "service-activity", "services/activity.sqlite",
    "last use by service registration");
sqlite_domain!(FILE_TRANSFERS, "file-transfers", "runtime/file-transfers/v1/index.sqlite3",
    "file upload, attachment, download and deletion authority");
sqlite_domain!(
    INPUT_LEDGER,
    "input-ledger",
    "runtime/management-v2/input-ledger.sqlite3",
    "054 input ledger with its own outbox"
);
sqlite_domain!(
    INPUT_DISPOSITIONS,
    "input-dispositions",
    "runtime/management-v2/input-dispositions.sqlite3",
    "durable owner disposal authority; independent of the rebuildable input ledger; standalone user_version=1, retained without expiry"
);
sqlite_domain!(
    INCOMING_REVIEW,
    "incoming-review",
    "runtime/management-v2/incoming-review.sqlite3",
    "incoming review decisions, revert and hold state, and replay receipts"
);
sqlite_domain!(
    SUBMITTED_INPUT_INDEX,
    "submitted-input-index",
    "runtime/management-v2/submitted-input-index.sqlite3",
    "rebuildable advisory submitted-input fingerprints and atomic journal byte checkpoint; included in kit SQLite snapshots; journal remains authoritative"
);
sqlite_domain!(
    MEMBER_SETTINGS_INDEX,
    "member-settings-index",
    "runtime/management-v2/member-settings-index.sqlite3",
    "rebuildable member settings audit projection and atomic journal checkpoint"
);
sqlite_domain!(
    REQUEST_IDEMPOTENCY,
    "request-idempotency",
    "runtime/management-v2/request-idempotency.sqlite3",
    "request idempotency receipts"
);
sqlite_domain!(PAN, "pan", "pan/pan.sqlite", "Pan download tasks and audit entries commit together");
sqlite_domain!(PROFILE_QUOTA_NOTES, "profile-quota-notes", "runtime/profile-quota-notes/quota-notes-v1.sqlite3", "passive quota note outbox and per-window dedupe"); // r290 P12.
// r290 P5: schedule cursor, occurrence audit and owner receipts are atomic.
sqlite_domain!(SCHEDULES, "schedules", "runtime/schedules/schedules-v1.sqlite3", "owner recurring schedules, occurrence audit and idempotent writes");
sqlite_domain!(RESET_CREDIT_SCHEDULE, "reset-credit-schedule", "runtime/reset-credit-schedule/schedule.sqlite3",
    "profile coupon schedules and account-scoped redemption receipts");
#[cfg(feature = "external-subagents")]
sqlite_domain!(EXTERNAL_SUBAGENTS, "external-subagents", "external-subagents/v1.sqlite3", "local opt-in inference accounts, approvals, usage and transactional outbox");
sqlite_domain!(MAINTENANCE_INBOX, "maintenance-inbox", "inbox-v1.sqlite3",
    "relative to the owner-private maintenance root outside the installation snapshot; holds, receipts and release clocks");
sqlite_domain!(INTERACTION_HISTORY, "interaction-history", "runtime/management-v2/interaction-history/history.sqlite3", "submitted question and approval replies; keyed retention within each session");
sqlite_domain!(PERSONAL_ASSISTANTS, "personal-assistants", "runtime/personal-assistants/assistants-v1.sqlite3", "assistant bindings, Director requests, confirmations and audit");
sqlite_domain!(MENTION_GRANTS, "mention-grants", "runtime/mention-grants/mention-grants-v1.sqlite3", "mention grant authority and submission receipts");
sqlite_domain!(BROWSER_IDENTITIES, "browser-identities", "runtime/browser-identities/directory.sqlite3", "owner browser identity directory, durable deletion fences and peer receipts");
sqlite_domain!(NAME_TARGET_PINS, "name-target-pins", "runtime/name-target-pins.sqlite3", "immutable action recipient bindings");
sqlite_domain!(
    INTEGRATION_DEDUPE,
    "integration-dedupe",
    "runtime/management-v2/integration-event-dedupe-v2.sqlite",
    "integration event identities (kept forever)"
);
sqlite_domain!(
    PENDING_STOPS,
    "pending-stops",
    "runtime/management-v2/pending-stops.sqlite",
    "native stop observer queue"
);
sqlite_domain!(
    PROJECT_EVENTS,
    "project-events",
    "runtime/project-events/journal.sqlite3",
    "paged project event journal"
);
sqlite_domain!(
    OWNER_IMAGES,
    "owner-images",
    "runtime/owner-image-forward/images.sqlite3",
    "owner image snapshots, forward scopes, delivery modes and ask receipts"
);
sqlite_domain!(
    WORKFLOWS,
    "workflows",
    "runtime/workflows/runs.sqlite3",
    "workflow runs, steps and logs"
);
sqlite_domain!(
    ARTIFACTS,
    "artifacts",
    "runtime/artifacts/artifacts-v1.sqlite3",
    "artifact versions and actions"
);
sqlite_domain!(
    DOCUMENTS,
    "documents",
    "runtime/documents/documents-v1.sqlite3",
    "documents"
);
sqlite_domain!(ARCHIVE, "archive", "archive/index-v1.sqlite3", "archive index");
sqlite_domain!(SUMMARY, "summary", "summary/summary.sqlite3", "summary journal and projections");
sqlite_domain!(NOTES, "notes", "notes/notes.sqlite3", "notes, pins and nonces");
sqlite_domain!(OWNER_PINS, "owner-pins", "runtime/owner-pins/owner-pins.sqlite3", "备忘: pins agents put up for the owner, and their action receipts");
sqlite_domain!(OWNER_VARIABLES, "owner-variables", "runtime/owner-variables.sqlite3", "owner variable revisions, history, and explicit reminders commit together");
sqlite_domain!(MEMBER_REQUESTS, "member-requests", "runtime/member-requests/requests.sqlite3", "local project member requests and Director response receipts");
sqlite_domain!(WORK_MODES, "work-modes", "runtime/work-modes/policy.sqlite3", "project policy revisions and owner command receipts");
sqlite_domain!(MEMORY_HISTORY, "memory-history", "runtime/memory-history/topics.sqlite3", "per-topic version evidence, owner actions and correction outbox");
sqlite_domain!(PROJECT_AGENDAS, "project-agendas", "runtime/project-agendas/agendas.sqlite3", "project agenda settings, directions, references and event history");
sqlite_domain!(
    NOTIFY_STATES,
    "notify-states",
    "notifications/states.sqlite3",
    "notification read state"
);
sqlite_domain!(
    NOTIFY_OUTBOUND,
    "notify-outbound",
    "notifications/outbound.sqlite3",
    "outbound notification deliveries"
);
sqlite_domain!(
    SERVICE_NOTIFICATIONS,
    "service-notifications",
    "services/notifications/service-notifications.sqlite3",
    "service notification settings, credential digests, stream metadata and bounded history"
);
sqlite_domain!(
    STORAGE,
    "storage",
    "runtime/storage/storage.sqlite3",
    "storage walk cache and cleanup records"
);
sqlite_domain!(
    USAGE,
    "usage",
    "runtime/management-v2/usage-index.sqlite3",
    "reserved for S1: usage index, day aggregates, quota reads; raw samples stay JSONL"
);
sqlite_domain!(
    USAGE_COLLECTORS,
    "usage-collectors",
    "runtime/management-v2/usage-collector-checkpoints.sqlite3",
    "collector source/file checkpoints and small scan status; separate from billing JSONL and the report index"
);
sqlite_domain!(
    ROSTER,
    "roster",
    "runtime/agent-management/v1/roster.sqlite3",
    "S4 (r276): agents, projects, memberships, grants, actions, receipts, history; next to the roster lock files"
);
sqlite_domain!(
    OWNER_INPUT,
    "owner-input",
    "runtime/management-v2/owner-input.sqlite3",
    "reserved for S5 (r276); separate from the 054 input ledger"
);
sqlite_domain!(OWNER_CONTROLS, "owner-controls", "runtime/management-v2/owner-controls.sqlite3",
    "Owner HTTP delegation control dispatch and settlement arbitration");
sqlite_domain!(OWNER_INGRESS, "owner-ingress", "runtime/management-v2/owner-ingress.sqlite3",
    "owner-ingress-v1 durable owner input receipts; separate from owner-input (C-010) and the ledger");
sqlite_domain!(OWNER_NOTIFY, "owner-notify", "runtime/owner-notify/owner-notify.sqlite3", "S10 notifications, action receipts and notice outbox");
sqlite_domain!(APPROVALS, "approvals", "runtime/approvals/approvals.sqlite3", "S10 approvals, rules and confirmation nonces");

sqlite_domain!(SESSION_ACTIVITY, "session-activity", "runtime/management-v2/session-activity.sqlite3", "S7 activity rows and deletion fences");
sqlite_domain!(SESSION_PROJECTION, "session-projection", "runtime/management-v2/session-projection.sqlite3", "S7 presentation revisions and focus; independent of delivery");

pub static OWN_FILE: TxDomain = TxDomain {
    id: "own-file",
    kind: DomainKind::OwnFile,
    path: "",
    note: "the store's canonical file or directory and its lock",
};

pub static EXTERNAL: TxDomain = TxDomain {
    id: "external",
    kind: DomainKind::External,
    path: "",
    note: "native runtime or runtime component owned; cutex registers and measures only",
};

pub static DOMAINS: &[&TxDomain] = &[
    &INTERACTION_HISTORY,
    &SCHEDULES, // r290 P5 schedules.
    &RESET_CREDIT_SCHEDULE,
    #[cfg(feature = "external-subagents")]
    &EXTERNAL_SUBAGENTS,
    &MAINTENANCE_INBOX,
    &PERSONAL_ASSISTANTS,
    &BROWSER_IDENTITIES,
    &OWNER_NOTIFY,
    &APPROVALS,
    &MANAGEMENT_STATE,
    &SESSIONS,
    &OPERATION_NOTICES,
    &SERVICE_ACTIVITY,
    &FILE_TRANSFERS,
    &INPUT_LEDGER,
    &INPUT_DISPOSITIONS,
    &INCOMING_REVIEW,
    &SUBMITTED_INPUT_INDEX,
    &MEMBER_SETTINGS_INDEX,
    &REQUEST_IDEMPOTENCY,
    &MENTION_GRANTS,
    &NAME_TARGET_PINS,
    &PAN,
    &PROFILE_QUOTA_NOTES, // r290 P12.
    &INTEGRATION_DEDUPE,
    &PENDING_STOPS,
    &PROJECT_EVENTS,
    &OWNER_IMAGES,
    &WORKFLOWS,
    &ARTIFACTS,
    &DOCUMENTS,
    &ARCHIVE,
    &SUMMARY,
    &NOTES,
    &OWNER_PINS,
    &OWNER_VARIABLES,
    &MEMBER_REQUESTS,
    &WORK_MODES,
    &MEMORY_HISTORY,
    &PROJECT_AGENDAS,
    &NOTIFY_STATES,
    &NOTIFY_OUTBOUND,
    &SERVICE_NOTIFICATIONS,
    &STORAGE,
    &USAGE,
    &USAGE_COLLECTORS,
    &ROSTER,
    &OWNER_INPUT,
    &OWNER_CONTROLS,
    &OWNER_INGRESS,
    &SESSION_ACTIVITY,
    &SESSION_PROJECTION,
    &OWN_FILE,
    &EXTERNAL,
];

pub fn domain(id: &str) -> Option<&'static TxDomain> {
    DOMAINS.iter().copied().find(|domain| domain.id == id)
}
