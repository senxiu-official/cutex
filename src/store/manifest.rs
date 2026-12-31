//! Store manifest (design 058 §2 "新存储的强制入口").
//!
//! Every persistent store cutex writes under its home is registered here:
//! owner files, canonical location, class, transaction domain, key/scope,
//! budgets, growth, rollback class and its access status. Stores already on
//! the layer are `Access::Keyed`; legacy whole-state stores name the 058
//! slice that retires them. Paths are relative to the cutex home. The host
//! maintenance stores are relative to the detached maintenance root.
//! <registry> is the per-user identity registry v1 directory. <install>
//! is the verified program installation, separate from the data root.
//!
//! Growth figures are the 2026-11-03 EVA evidence (design §7); `0` means not
//! measured yet. Fixture ids are store ids of the scale gate
//! (`tools/scale_gate/manifest.json`, branch test/scale-gate).

use super::domain::{self, TxDomain};
use super::keyed::{PageBudget, ScopeKind};

#[derive(Clone, Copy, Debug)]
pub enum Canonical {
    Sqlite {
        file: &'static str,
        tables: &'static [&'static str],
    },
    /// Logical store in `management-state.sqlite3` (`hot_store_rows`).
    HotStore { logical: &'static str },
    Json { path: &'static str },
    /// Opaque bytes (for example an encrypted credential envelope or key).
    File { path: &'static str },
    JsonDir { path: &'static str },
    Jsonl { path: &'static str },
    Markdown { path: &'static str },
    Dir { path: &'static str },
    External { owner: &'static str, path: &'static str },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreClass {
    /// Queried and changed in place: SQLite rows with indexes.
    MutableState,
    /// Append-only evidence/audit/samples: sealed JSONL segments (or paged SQLite history).
    AppendLog,
    /// Small capped document, replaced as a whole on explicit edits.
    SmallConfig,
    /// Rebuildable cache or derived read model.
    Cache,
    /// Blobs addressed by key (media, attachments, artifacts' files).
    Blob,
    External,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rollback {
    R0,
    R1,
    R2,
    R3,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    /// On the layer (or already keyed rows); whole-state ratchet count must be 0.
    Keyed,
    /// Legacy whole-state access, retired by the named slice.
    WholeState { retire_in: &'static str },
    /// Whole-document read/replace allowed under this cap.
    SmallConfig { max_bytes: usize },
    /// Append plus bounded tail/offset reads.
    AppendOnly,
    /// Not cutex code (native runtime / component).
    External,
}

#[derive(Clone, Copy, Debug)]
pub struct Retention {
    pub max_rows: u64,
    pub max_bytes: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct Growth {
    /// Serialized bytes at 1x (design §7), 0 = not measured.
    pub bytes_1x: u64,
    pub rows_1x: u64,
    /// What it grows with.
    pub with: &'static str,
}

#[derive(Debug)]
pub struct StoreSpec {
    pub id: &'static str,
    /// Repository files allowed to open/write it (repo-relative, `src/...`).
    pub owner: &'static [&'static str],
    pub canonical: Canonical,
    pub class: StoreClass,
    pub domain: &'static TxDomain,
    pub scopes: &'static [ScopeKind],
    pub key: &'static str,
    pub indexes: &'static [&'static str],
    pub page: PageBudget,
    pub max_row_bytes: usize,
    pub change_retention: Retention,
    pub growth: Growth,
    /// Layer-managed schema version; 0 = not on the layer yet.
    pub schema_version: u32,
    pub rollback: Rollback,
    /// Kit exporter to the exact previous build (R1/R3).
    pub previous_exporter: Option<&'static str>,
    pub access: Access,
    /// Scale-fixture area (design §7), built by the scale gate.
    pub fixture: Option<&'static str>,
    /// 058 slice that owns its migration, or "keep".
    pub slice: &'static str,
}

/// Default change-log transport budget (design §9: bounded, separate from history).
pub const DEFAULT_RETENTION: Retention = Retention {
    max_rows: 50_000,
    max_bytes: 8 * 1024 * 1024,
};
pub const DEFAULT_MAX_ROW_BYTES: usize = 1024 * 1024;
pub(crate) const EXTERNAL_WORKTREE_CONFIG_BYTES: usize = 4 * 1024 * 1024;
/// Stores at or above this 1x size are "hot": they need a fixture area or a slice adding one.
pub const HOT_BYTES: u64 = 64 * 1024;
/// Store list of the end-to-end scale gate, relative to the repo root.
pub const SCALE_GATE_MANIFEST: &str = "tools/scale_gate/manifest.json";

const NO_GROWTH: Growth = Growth {
    bytes_1x: 0,
    rows_1x: 0,
    with: "",
};

const fn base(
    id: &'static str,
    owner: &'static [&'static str],
    canonical: Canonical,
    class: StoreClass,
    domain: &'static TxDomain,
) -> StoreSpec {
    StoreSpec {
        id,
        owner,
        canonical,
        class,
        domain,
        scopes: &[ScopeKind::Host],
        key: "",
        indexes: &[],
        page: PageBudget::LIST_DEFAULT,
        max_row_bytes: DEFAULT_MAX_ROW_BYTES,
        change_retention: DEFAULT_RETENTION,
        growth: NO_GROWTH,
        schema_version: 0,
        rollback: Rollback::R0,
        previous_exporter: None,
        access: Access::Keyed,
        fixture: None,
        slice: "keep",
    }
}

impl StoreSpec {
    const fn key(self, key: &'static str, scopes: &'static [ScopeKind]) -> Self {
        Self { key, scopes, ..self }
    }
    const fn indexes(self, indexes: &'static [&'static str]) -> Self {
        Self { indexes, ..self }
    }
    const fn grows(self, bytes_1x: u64, rows_1x: u64, with: &'static str) -> Self {
        Self {
            growth: Growth {
                bytes_1x,
                rows_1x,
                with,
            },
            ..self
        }
    }
    const fn whole(self, retire_in: &'static str) -> Self {
        Self {
            access: Access::WholeState { retire_in },
            slice: retire_in,
            ..self
        }
    }
    const fn config(self, max_bytes: usize) -> Self {
        Self {
            access: Access::SmallConfig { max_bytes },
            ..self
        }
    }
    const fn append(self) -> Self {
        Self {
            access: Access::AppendOnly,
            ..self
        }
    }
    const fn external(self) -> Self {
        Self {
            access: Access::External,
            ..self
        }
    }
    const fn slice(self, slice: &'static str) -> Self {
        Self { slice, ..self }
    }
    const fn rollback(self, rollback: Rollback, previous_exporter: Option<&'static str>) -> Self {
        Self {
            rollback,
            previous_exporter,
            ..self
        }
    }
    const fn fixture(self, fixture: &'static str) -> Self {
        Self {
            fixture: Some(fixture),
            ..self
        }
    }
    pub(crate) const fn layer(self, schema_version: u32) -> Self {
        Self {
            schema_version,
            ..self
        }
    }

    pub fn is_hot(&self) -> bool {
        matches!(self.class, StoreClass::MutableState | StoreClass::AppendLog)
            && self.growth.bytes_1x >= HOT_BYTES
    }
}

use Canonical::*;
use ScopeKind as K;
use StoreClass::{AppendLog, Blob, Cache, MutableState, SmallConfig};

const SMALL: usize = 256 * 1024;

pub static MANIFEST: &[StoreSpec] = &[
    base("instance-id", &["src/config/identity/publication.rs"],
        File { path: "instance-id" }, SmallConfig, &domain::OWN_FILE).config(256),
    base("instance-reservations", &["src/config/identity/publication.rs"],
        JsonDir { path: "<registry>/first-<file-id>.json" }, SmallConfig, &domain::OWN_FILE)
        .key("physical data root identity", &[K::Host]).config(64 * 1024)
        .grows(0, 0, "one reservation per data root until its instance ID is published"),
    base("upgrade-aliases", &["src/upgrade/aliases.rs", "src/store/upgrade.rs"],
        JsonDir { path: "<install>/upgrade/aliases-<run-hash|short|path>.json" }, SmallConfig, &domain::OWN_FILE)
        .key("operation digest or entry marker", &[K::Host]).config(super::upgrade::ALIAS_BYTES)
        .grows(0, 0, "one receipt per CLI entry operation and fixed short-name and PATH markers"),
    base("upgrade-previous", &["src/upgrade/control/transaction.rs", "src/store/upgrade.rs"],
        JsonDir { path: "<install>/upgrade/runs/<run>/previous.json" }, SmallConfig, &domain::OWN_FILE)
        .key("run ID", &[K::Host]).config(super::upgrade::PREVIOUS_BYTES)
        .grows(0, 0, "one previous release per upgrade run"),
    base("upgrade-terminal", &["src/upgrade/control/transaction.rs"],
        JsonDir { path: "<install>/upgrade/runs/<run>/terminal.json" }, MutableState, &domain::OWN_FILE)
        .key("run ID", &[K::Host])
        .grows(0, 0, "one terminal receipt including the run timeline per upgrade run"),
    // service_identity::publish_new claims the initial receipt without
    // replacement. startup checkpoints it under the same operation lease.
    base("upgrade-service-startup", &["src/upgrade/service_identity.rs",
        "src/upgrade/service_identity/startup.rs", "src/store/upgrade.rs"],
        JsonDir { path: "<install>/upgrade/runs/<run>/service-startup.json" }, SmallConfig, &domain::OWN_FILE)
        .key("run ID", &[K::Host]).config(super::upgrade::STARTUP_BYTES)
        .grows(0, 0, "one service group and startup decision per upgrade run"),
    base("upgrade-signed-manifests", &["src/upgrade/stage/source_trust.rs"],
        JsonDir { path: "<install>/upgrade/cache/<release>/<channel>/<source-hash>/signed-manifest.json" },
        Cache, &domain::OWN_FILE).key("release, channel, source digest", &[K::Host])
        .grows(0, 0, "one verified release manifest per release, channel and source"),
    base("maintenance-operation", &["src/maintenance/store.rs"],
        Json { path: "state.json" }, MutableState, &domain::OWN_FILE)
        .key("host, operation and revision", &[K::Host])
        .grows(0, 0, "current operation, grant and request receipts under the detached maintenance root")
        .whole("maintenance-state"),
    base("maintenance-supervisor", &["src/maintenance/store.rs"],
        Json { path: "supervisor.json" }, Cache, &domain::OWN_FILE)
        .key("host and owning process occurrence", &[K::Host]),
    base("maintenance-inbox", &["src/maintenance/inbox.rs"],
        Sqlite { file: domain::MAINTENANCE_INBOX.path, tables: &["inbox", "release_clock", "publication_checkpoints"] },
        MutableState, &domain::MAINTENANCE_INBOX)
        .key("operation, source, event and recipient; dispatch claim ID", &[K::Host, K::Recipient])
        .indexes(&["maintenance_recipient_head", "maintenance_source_receipts", "maintenance_ordinary_completion"])
        .grows(0, 0, "held events and their durable receipts across backend replacement"),
    StoreSpec {
        max_row_bytes: 512 * 1024,
        page: PageBudget { max_rows: 50, max_bytes: 2 * 1024 * 1024 },
        ..base("interaction-history", &["src/management/v2/interaction_history.rs"],
            Sqlite { file: "runtime/management-v2/interaction-history/history.sqlite3", tables: &["interactions"] },
            AppendLog, &domain::INTERACTION_HISTORY)
            .key("session_id,seq / session_id,runtime_generation,request_id", &[K::Host, K::Session])
            .indexes(&["interactions_turn", "PRIMARY KEY(session_id,seq)", "UNIQUE(session_id,runtime_generation,request_id)"])
            .grows(0, 0, "at most 256 retained replies per session; each reply at most 512 KiB")
    },
    base("archive-migration-jobs", &["src/management/v2/archive_jobs.rs", "src/management/v2/archive_records.rs"],
        JsonDir { path: "runtime/archive-migration/jobs" }, SmallConfig, &domain::OWN_FILE).config(4 * 1024 * 1024),
    base("archive-migration-auto-revisions", &["src/management/v2/archive_records.rs"],
        JsonDir { path: "runtime/archive-migration/auto-revisions" }, SmallConfig, &domain::OWN_FILE).config(32),
    base("archive-migration-queue", &["src/management/v2/archive_jobs.rs", "src/management/v2/archive_records.rs"],
        JsonDir { path: "runtime/archive-migration/queue" }, SmallConfig, &domain::OWN_FILE).config(256),
    base("archive-history-locations", &["src/management/v2/archive_records.rs"],
        JsonDir { path: "runtime/archive-migration/locations" }, SmallConfig, &domain::OWN_FILE).config(64 * 1024),
    base("session-delete-recovery", &["src/cli_app/session_delete.rs", "src/management/v2/session_delete.rs", "src/management/v2/storage_cleanup_fs.rs"],
        Dir { path: "runtime/session-deletes" }, Blob, &domain::OWN_FILE).key("session or project action", &[K::Project, K::Session]),
    base("archive-location", &["src/management/v2/archive_location.rs", "src/management/v2/archive_inventory.rs"],
        Json { path: "archive-location-v1.json" }, SmallConfig, &domain::OWN_FILE).config(64 * 1024),
    base("archive-migration-schedule", &["src/management/v2/archive_jobs.rs"],
        Json { path: "runtime/archive-migration/schedule-v1.json" }, SmallConfig, &domain::OWN_FILE).config(64 * 1024),
    base("keeper-archive-index", &["src/management/v2/archive_keeper.rs"],
        Json { path: "runtime/archive-migration/keeper-v1.json" }, SmallConfig, &domain::OWN_FILE)
        .key("session", &[K::Host, K::Session]).config(4 * 1024 * 1024),
    base("personal-assistants", &["src/personal_assistants/store.rs", "src/personal_assistants/communications.rs", "src/personal_assistants/communications_peer.rs", "src/personal_assistants/message_wake.rs", "src/personal_assistants/message_body.rs", "src/personal_assistants/profile_access.rs", "src/personal_assistants/project_contacts.rs", "src/personal_assistants/standalone.rs", "src/personal_assistants/owner_rule_edits.rs", "src/personal_assistants/crosshost_outbox.rs", "src/personal_assistants/crosshost_requests.rs", "src/personal_assistants/creation_rules.rs", "src/personal_assistants/inbox.rs", "src/personal_assistants/request_confirmation.rs", "src/personal_assistants/resource_access.rs", "src/personal_assistants/request_notice.rs", "src/personal_assistants/request_stop.rs", "src/personal_assistants/request_followup.rs", "src/personal_assistants/brief_submission.rs", "src/personal_assistants/recurring_health.rs", "src/personal_assistants/owner_views.rs", "src/personal_assistants/owner_settings.rs", "src/personal_assistants/owner_instruction.rs", "src/personal_assistants/own_schedule.rs", "src/personal_assistants/self_actions.rs", "src/personal_assistants/self_local.rs", "src/personal_assistants/self_host.rs", "src/personal_assistants/self_profile.rs", "src/personal_assistants/self_profile_settlement.rs", "src/personal_assistants/self_supersession.rs", "src/personal_assistants/self_runtime.rs", "src/personal_assistants/self_runtime_settlement.rs", "src/personal_assistants/self_settlement.rs", "src/personal_assistants/self_rollback.rs", "src/personal_assistants/self_confirmation.rs", "src/personal_assistants/default_target.rs", "src/personal_assistants/recurring_source.rs", "src/personal_assistants/phase1.rs", "src/personal_assistants/project_scope.rs", "src/personal_assistants/project_tasks.rs", "src/personal_assistants/project_rules.rs", "src/personal_assistants/project_admin.rs", "src/personal_assistants/project_admin/creation.rs", "src/personal_assistants/project_admin/roles.rs", "src/personal_assistants/lifecycle.rs", "src/personal_assistants/naming.rs", "src/personal_assistants/naming_host.rs", "src/personal_assistants/rollback.rs", "src/personal_assistants/boundaries.rs"],
        Sqlite { file: "runtime/personal-assistants/assistants-v1.sqlite3", tables: &["pa_assistants","pa_actions","pa_audit","pa_requests","pa_memory","pa_notices","pa_reminder_cancellations","pa_calendar_sources","pa_calendar_events","pa_calendar_subscriptions","pa_project_scope_state","pa_project_scope_actions","pa_lifecycle","pa_lifecycle_actions","pa_pending_renames","pa_name_sync","pa_owner_settings","pa_owner_sources","pa_self_actions","pa_recurring_sources","pa_self_profile_stops","pa_self_runtime_stops","pa_self_settlements","pa_creation_approval_rules","pa_request_confirmation_windows","pa_request_owner_confirmations","pa_recurring_health","pa_recurring_health_notices","pa_recurring_brief_runs","pa_crosshost_rule_edits", "pa_project_creation", "pa_project_creation_ready", "pa_project_creation_delivery", "pa_communication_policy", "pa_communication_grants", "pa_communication_messages", "pa_communication_agent_senders", "pa_communication_director_sources", "pa_communication_threads", "pa_communication_contacts", "pa_project_contact_requests", "pa_message_wake_policy", "pa_message_wake_window", "pa_message_wake_unread", "pa_contact_reply_origins", "pa_contact_reply_outbox", "pa_contact_body", "pa_contact_body_batch", "pa_profile_access_excluded"] },
        MutableState, &domain::PERSONAL_ASSISTANTS)
        .key("id", &[K::Host,K::Session]).indexes(&["pa_audit_by_assistant","pa_requests_by_source","pa_requests_by_director","pa_requests_due","pa_calendar_agenda","pa_calendar_subscription_due","pa_requests_source_state","pa_requests_project_history","pa_requests_project_state","pa_requests_director_history","pa_requests_director_state","pa_requests_seat_history","pa_closed_schedule","pa_requests_passive_pending","pa_requests_stop_recipient","pa_requests_stop_unassigned","pa_recurring_health_pending","pa_recurring_brief_recent","pa_recurring_brief_submitted","pa_owner_sources_recent","pa_owner_sources_hot","pa_owner_sources_retained","pa_self_actions_state","pa_self_actions_actor","pa_self_actions_effect","pa_self_settlements_latest","pa_creation_approval_rules_pending","pa_crosshost_rule_edits_pending", "pa_project_creation_due", "pa_project_creation_delivery_due", "pa_project_creation_owner_page", "pa_communication_source", "pa_communication_target", "pa_project_contact_recipient", "pa_message_wake_unread_sender", "pa_message_wake_unread_age", "pa_contact_reply_due", "pa_contact_reply_origins_age"]),
    base("chat-bubbles", &["src/chat_bubbles/store.rs", "src/chat_bubbles/colors.rs"],
        Sqlite { file: "runtime/personal-assistants/assistants-v1.sqlite3", tables: &["cutex_chat_bubble_packs", "cutex_chat_bubble_users", "cutex_chat_bubble_assistants", "cutex_chat_bubble_removals", "cutex_chat_bubble_migration", "cutex_chat_bubble_colors", "cutex_chat_bubble_colors_schema", "cutex_chat_bubble_color_revisions"] },
        MutableState, &domain::PERSONAL_ASSISTANTS)
        .key("sha256 / user_id / assistant_id / viewer_id and series", &[K::Host]).indexes(&["cutex_chat_bubble_users_by_pack", "cutex_chat_bubble_assistants_by_pack", "cutex_chat_bubble_colors_series"]),
    base("chat-bubble-packs", &["src/chat_bubbles/files.rs"],
        Dir { path: "runtime/personal-assistants/chat-bubbles/packs" }, MutableState, &domain::OWN_FILE)
        .key("sha256", &[K::Host]).grows(0, 0, "content-addressed archives capped at 200 MiB per uploader and 1 GiB per host"),
    base("pa-calendar-subscription-credentials", &["src/personal_assistants/calendar_subscription.rs"],
        Dir { path: crate::personal_assistants::calendar_subscription::CREDENTIAL_TREE }, SmallConfig, &domain::OWN_FILE)
        .key("credential generation", &[K::Host]).config(4096),
    // r290 P12: standalone SQLite user_version=2, migrates v1 outbox metadata.
    base("profile-quota-notes", &["src/profile_quota_agents/alerts.rs", "src/profile_quota_agents/alert_mode.rs"],
        Sqlite { file: "runtime/profile-quota-notes/quota-notes-v1.sqlite3", tables: &["quota_notes", "quota_note_windows", "quota_note_facts", "quota_alert_mode", "quota_alert_arms", "quota_alert_manual_notes"] }, MutableState, &domain::PROFILE_QUOTA_NOTES)
        .key("id", &[K::Host, K::Recipient]).indexes(&["quota_notes_pending", "quota_notes_cycle", "quota_notes_expiry", "quota_note_windows_cycle", "quota_notes_pending_reset"]),
    base("reset-credit-schedule", &["src/management/v2/reset_credit_schedule.rs"],
        Sqlite { file: domain::RESET_CREDIT_SCHEDULE.path, tables: &["policy", "attempts"] },
        MutableState, &domain::RESET_CREDIT_SCHEDULE)
        .key("profile / account,credit", &[K::Host]).indexes(&["attempts_profile"]),
    // Optional local inference. Terminal receipts, usage and routes share a commit.
    #[cfg(feature = "external-subagents")]
    base("external-subagents", &["src/store/upgrade.rs", "src/external_subagents/store.rs", "src/external_subagents/owner.rs",
        "src/external_subagents/handoff.rs", "src/external_subagents/delivery.rs",
        "src/external_subagents/quota.rs", "src/external_subagents/usage.rs", "src/external_subagents/progress.rs"],
        Sqlite { file: domain::EXTERNAL_SUBAGENTS.path, tables: &["settings", "attempts", "actions", "outbox",
            "inbox", "continued", "quota", "usage"] }, MutableState, &domain::EXTERNAL_SUBAGENTS)
        .key("attempt, account, source or scoped action", &[K::Host, K::Project, K::Session])
        .indexes(&["by_run", "active", "by_account", "one_writer", "due", "statistics"])
        .grows(0, 0, "owner-enabled accounts, receipts, provider observations and action digests"),
    // r290 P5 schedules: standalone versioned SQLite, keyed and bounded.
    base("schedules", &["src/schedules/store.rs", "src/schedules/store/pa_own.rs", "src/personal_assistants/recurring_source.rs", "src/personal_assistants/recurring_health.rs"],
        Sqlite { file: "runtime/schedules/schedules-v1.sqlite3", tables: &["schedules", "schedule_runs", "schedule_actions","schedule_template_events","schedule_template_reviews","pa_recurring_sources","pa_recurring_health","pa_recurring_health_notices"] },
        MutableState, &domain::SCHEDULES)
        .key("schedule_id / occurrence_id / action_id", &[K::Host, K::Session])
        .indexes(&["schedules_due", "schedules_active", "schedules_target", "schedule_runs_history", "schedule_runs_due", "schedule_one_open_run","schedules_by_assistant","schedule_template_history","schedule_reviews_pending","schedule_template_maintenance","schedule_retention_summary","pa_recurring_health_pending"]), // v2 on first confirmed assistant template
    // --- management-state.sqlite3 (hot_store) ---------------------------------
    // asks_summary_{hot,cold}_v1 are rebuildable projections of the two
    // source collections. Their insert/update/delete triggers commit with
    // source writes, including writes from builds predating the projections.
    // Each tier's transient _cursor table tracks the last committed key;
    // its _loading trigger is replaced by _insert only upon publication.
    base("asks", &["src/asks/store.rs", "src/asks/store/presence_refresh.rs", "src/asks/store/control_write.rs", "src/asks/store_diagnostics.rs", "src/asks/receipt_uncertainty/read_context/observer.rs", "src/asks/short_id_lookup.rs", "src/asks/project_history.rs", "src/asks/collection_window.rs", "src/asks/overview.rs", "src/asks/overview_headers.rs", "src/management/v2/ask_changes.rs"],
        HotStore { logical: "asks" }, MutableState, &domain::MANAGEMENT_STATE)
        .key("ask_id or project", &[K::Host, K::Project, K::Recipient, K::Session])
        .indexes(&["requester", "target", "deadline", "asks_short_id_hot_prefix", "asks_short_id_hot_suffix", "asks_tree_hot_project",
            "asks_list_hot_seq_v1", "asks_list_hot_question_v1", "asks_meta_hot_store_rows_v1",
            "asks_overview_events_v1", "asks_overview_ids_v1", "asks_overview_active_v1", "asks_overview_jobs_v2", "asks_overview_owner_v1", "asks_summary_hot_v1_page", "asks_summary_hot_v1_meta", "asks_summary_hot_v1_dates", "asks_summary_hot_v1_peer",
            "asks_overview_approval_v1", "asks_overview_deliveries_v1", "asks_overview_questions_v1", "asks_overview_answers_v1"])
        .grows(13_650_000, 0, "asks incl. closed history")
        .fixture("asks").whole("S6"),
    base("asks-archive", &["src/asks/archive.rs", "src/asks/short_id_lookup.rs", "src/asks/project_history.rs", "src/asks/collection_window.rs", "src/asks/overview.rs", "src/asks/overview_headers.rs"],
        Sqlite { file: "runtime/management-v2/management-state.sqlite3", tables: &["asks_archive_meta", "asks_archive_rows", "asks_summary_cold_v1", "asks_summary_cold_v1_cursor"] },
        AppendLog, &domain::MANAGEMENT_STATE)
        .key("ask_id or project", &[K::Host, K::Project]).indexes(&["asks_short_id_cold_prefix", "asks_short_id_cold_suffix", "asks_tree_cold_project",
            "asks_list_cold_seq_v1", "asks_list_cold_question_v1", "asks_meta_asks_archive_rows_v1", "asks_archive_ids_v1", "asks_archive_jobs_v2", "asks_summary_cold_v1_page", "asks_summary_cold_v1_meta", "asks_summary_cold_v1_dates", "asks_summary_cold_v1_peer"])
        .grows(0, 0, "closed asks moved to cold archive").slice("S6"),
    // Arrival ordinals commit atomically with hot_store source rows; windows
    // and immutable publication plans share the same SQLite snapshot domain.
    base("automatic-input-order", &["src/management/v2/automatic_input_order.rs"],
        Sqlite { file: "runtime/management-v2/management-state.sqlite3", tables: &["automatic_input_order"] },
        MutableState, &domain::MANAGEMENT_STATE)
        .key("store,collection,row_key / ordinal", &[K::Host])
        .indexes(&["PRIMARY KEY(ordinal)", "UNIQUE(store,collection,row_key)"])
        .grows(0, 0, "one immutable arrival ordinal per source row, deleted with that source row"),
    base("automatic-input-windows", &["src/management/v2/automatic_input_order.rs"],
        Sqlite { file: "runtime/management-v2/management-state.sqlite3", tables: &["automatic_input_windows"] },
        MutableState, &domain::MANAGEMENT_STATE)
        .key("session / id", &[K::Host, K::Session])
        .indexes(&["UNIQUE(session)"])
        .grows(0, 0, "one active delivery window per session; retired after prefix promotion or reconciliation"),
    base("automatic-input-window-anchors", &["src/management/v2/automatic_input_order.rs"],
        Sqlite { file: "runtime/management-v2/management-state.sqlite3", tables: &["automatic_input_window_anchors"] },
        MutableState, &domain::MANAGEMENT_STATE)
        .key("window_id", &[K::Host, K::Session])
        .indexes(&["PRIMARY KEY(window_id)"])
        .grows(0, 0, "one source anchor per window, cascade-deleted with its window"),
    base("automatic-input-publications", &["src/management/v2/automatic_input_order.rs", "src/management/v2/automatic_input/manifest.rs"],
        Sqlite { file: "runtime/management-v2/management-state.sqlite3", tables: &["automatic_input_publications"] },
        MutableState, &domain::MANAGEMENT_STATE)
        .key("batch / session,thread,generation", &[K::Host, K::Session])
        .indexes(&["PRIMARY KEY(batch)", "automatic_input_active_publication", "automatic_input_reconciliation"])
        .grows(0, 0, "one active publication per session plus pending replaced-generation reconciliation"),
    base("bus-messages", &["src/management/v2/agent_bus_state.rs", "src/management/v2/agent_bus_stuck.rs", "src/cli_app/agent_bus_runtime.rs", "src/management/v2/bus_changes.rs",
        "src/management/v2/bus_history_index.rs"],
        HotStore { logical: "agent_bus" }, MutableState, &domain::MANAGEMENT_STATE)
        .key("message_id", &[K::Host, K::Recipient])
        .indexes(&["snapshot.state (B6)", "recipient,next_attempt (C1)"])
        .grows(14_739_440, 1_846, "canonical bus messages")
        .fixture("agent_bus").slice("C1").layer(1),
    base("bus-settlement-evidence", &["src/management/v2/agent_bus_settlement_state.rs", "src/management/v2/agent_bus_settlement.rs", "src/management/v2/bus_changes.rs"],
        HotStore { logical: "agent_bus_settlement_evidence" }, MutableState, &domain::MANAGEMENT_STATE)
        .key("evidence_id", &[K::Host]).layer(1),
    base("peers-strip", &["src/peers/strip.rs"],
        HotStore { logical: "asks" }, MutableState, &domain::MANAGEMENT_STATE)
        .key("ask_id", &[K::Host]).whole("S6"),
    // --- own SQLite files -------------------------------------------------------
    base("session-store", &["src/session/store.rs", "src/session/store/sqlite.rs",
            "src/session/store/sqlite/indexed.rs",
            "src/session/store/sqlite/indexed_repository.rs",
            "src/session/store/sqlite/name_ledger.rs",
            "src/session/store/bench.rs",
            "src/session/pa_self_effects.rs",
        ],
        Sqlite { file: "cutex-sessions.sqlite3", tables: &["meta", "sessions", "receipts",
                "session_query_head",
                "session_changes",
                "session_catalog_index",
                "agent_name_events", "agent_name_claims", "agent_name_outbox",
                "store_instance", "store_head", "store_changes", "store_outbox", "store_migrations",
                "store_kv", "store_kv_index",
            ],
        },
        MutableState, &domain::SESSIONS,
    )
        .key("cutex_session_id", &[K::Host, K::Session, K::Project])
        .indexes(&["rev",
        "sessions_id",
        "agent_name_events_session", "agent_name_claims_name", "agent_name_outbox_pending",
        "session_catalog_active",
        "sessions_active_key",
        "sessions_active_id",
        "sessions_lifecycle_key",
        "sessions_lifecycle_page",
        "receipts_map_rev",
        "receipts_prepared_session",
        "session_changes_map",
        "session_changes_revision",
        "session_changes_subject",
        "session_changes_bytes",
    ])
        .grows(
        7_816_490,
        1918,
        "369 sessions + 1549 receipts; 2026-11-04 consistent aggregate metadata",
    )
        .fixture("sessions").slice("S3")
    .layer(1),
    base("input-ledger", &["src/management/v2/input_ledger.rs"],
        Sqlite { file: "runtime/management-v2/input-ledger.sqlite3", tables: &["input_ledger", "input_ledger_meta", "input_ledger_sessions", "input_ledger_payloads", "input_ledger_outbox", "input_ledger_losses"] },
        MutableState, &domain::INPUT_LEDGER)
        .key("input_id", &[K::Session]).grows(0, 0, "owner inputs (054)").indexes(&["input_ledger_owner_context_turn"]),
    // Source authority, not cache: never expire/prune business decisions. The
    // generic change_retention is only the layer change journal, not row TTL.
    // Like input-ledger this is standalone SQLite (schema_version=0 means not
    // StoreDb-managed); input_disposal::configure owns transactional user_version=1.
    // R0 is additive: the preceding r284 writer already uses this exact format.
    // Backup/data-copy roots include runtime/management-v2; keep DB + WAL snapshot.
    base("input-dispositions", &["src/management/v2/input_disposal.rs"],
        Sqlite { file: "runtime/management-v2/input-dispositions.sqlite3", tables: &["owner_dispositions"] },
        MutableState, &domain::INPUT_DISPOSITIONS)
        .key("session,input_id", &[K::Host, K::Session])
        .indexes(&["PRIMARY KEY(session,input_id)", "owner_dispositions_pending(next_check_ms,requested_at) WHERE applied_at IS NULL"])
        .grows(0, 0, "permanent owner decisions; no row TTL or automatic pruning; standalone schema user_version=1"),
    base("incoming-review", &[
        "src/management/v2/incoming_review.rs",
        "src/management/v2/incoming_review/replay.rs",
        "src/management/v2/incoming_review/revert.rs",
    ], Sqlite {
        file: domain::INCOMING_REVIEW.path,
        tables: &["incoming_hold", "incoming_item", "incoming_action", "incoming_replay", "revert_review", "incoming_bus_claim"],
    }, MutableState, &domain::INCOMING_REVIEW)
        .key("session and input, action or review ID; session and sequence for inbox paging", &[K::Session])
        .indexes(&["incoming_item_visible", "incoming_item_identity", "incoming_replay_pending", "revert_review_active"])
        .grows(0, 0, "captured inputs and durable decisions, replay receipts, revert reviews and one prior-poll claim per live Bus input; terminal claims are pruned in batches"),
    // Repository child module: owns only an advisory fingerprint index. It is
    // reconstructible from the retained journal if absent. Kit/data-copy roots
    // include management-v2 and consistently snapshot this DB, not its sidecars.
    // Standalone schema (schema_version=0), additive R0; no previous exporter.
    base("submitted-input-index", &["src/management/v2/submitted_input_lookup.rs"],
        Sqlite { file: "runtime/management-v2/submitted-input-index.sqlite3", tables: &["submitted_inputs", "submitted_checkpoint"] },
        Cache, &domain::SUBMITTED_INPUT_INDEX)
        .key("session,input_id", &[K::Host, K::Session])
        .indexes(&["PRIMARY KEY(session,input_id)", "submitted_checkpoint(singleton)"])
        .grows(0, 0, "one advisory fingerprint per submitted input and one journal checkpoint; rebuildable from retained journal; contains no input content"),
    base("member-settings-index", &["src/management/v2/member_settings_history.rs"],
        Sqlite { file: "runtime/management-v2/member-settings-index.sqlite3", tables: &["member_settings_events", "member_settings_checkpoint"] },
        Cache, &domain::MEMBER_SETTINGS_INDEX)
        .key("session,event_id", &[K::Host, K::Session])
        .indexes(&["PRIMARY KEY(session,event_id)", "member_settings_page(session,seq)", "member_settings_cursor(session,cursor)", "member_settings_retention(seq)", "member_settings_reverts(session,reverts) WHERE reverts IS NOT NULL"])
        .grows(0, 0, "one projected audit envelope per retained event and one journal checkpoint; journal remains authoritative"),
    base("member-settings-receipts", &["src/management/v2/member_settings.rs"],
        JsonDir { path: "runtime/member-settings" }, MutableState, &domain::OWN_FILE)
        .key("request ID", &[K::Host, K::Session]),
    base("file-transfer-index", &["src/management/v2/file_data/store.rs"],
        Sqlite { file: domain::FILE_TRANSFERS.path, tables: &["uploads", "parts", "chunks",
            "blobs", "files", "downloads", "removals", "deleted_sessions"] },
        MutableState, &domain::FILE_TRANSFERS)
        .key("upload, part, attachment, hash, lease and session epoch", &[K::Host, K::Session]),
    base("file-transfer-parts", &["src/management/v2/file_data/parts.rs", "src/management/v2/file_data/store.rs"],
        Dir { path: "runtime/file-transfers/v1/parts" }, Blob, &domain::OWN_FILE)
        .key("part ID", &[K::Host]),
    base("owner-images", &["src/management/v2/owner_images.rs"],
        Sqlite { file: domain::OWNER_IMAGES.path, tables: &[
            "owner_image_snapshots", "owner_image_project", "owner_image_merge",
            "owner_image_remote_scope", "owner_image_pa_project", "owner_image_contact_scope",
            "owner_image_assistant", "image_message_modes", "image_message_reasons",
            "image_ask_receipts", "image_ask_history",
        ] }, MutableState, &domain::OWNER_IMAGES)
        .key("session, message and input index or recipient, sender and message", &[K::Session, K::Project, K::Recipient])
        .indexes(&["owner_image_merge_ref"])
        .grows(0, 0, "owner input images, forwarding scopes and delivery receipts until session deletion"),
    base("owner-image-recipients", &["src/management/v2/owner_images.rs"],
        Dir { path: "runtime/owner-image-forward/recipients" }, Blob, &domain::OWN_FILE)
        .key("recipient session hash, image digest and extension", &[K::Recipient])
        .grows(0, 0, "distinct image copies until recipient session deletion"),
    base("owner-image-staging", &["src/peers/owner_images/staging.rs"],
        Sqlite { file: domain::PERSONAL_ASSISTANTS.path, tables: &["image_reservations", "image_chunks"] },
        MutableState, &domain::PERSONAL_ASSISTANTS)
        .key("digest, ordinal and byte offset", &[K::Host])
        .grows(0, 0, "unexpired bytes reserved against the host staging budget"),
    base("request-idempotency", &[
            "src/management/v2/request_idempotency.rs", "src/management/v2/claude_fork_jobs.rs",
            "src/management/v2/request_idempotency/capacity.rs",
            "src/management/v2/request_idempotency/browser_capacity.rs",
            "src/management/v2/idempotency_diagnostics.rs",
        ],
        Sqlite { file: "runtime/management-v2/request-idempotency.sqlite3", tables: &["requests", "claude_fork_jobs", "legacy_json_import", "request_counts", "browser_counts"] },
        MutableState, &domain::REQUEST_IDEMPOTENCY)
        .key("request_id", &[K::Host]).grows(0, 0, "idempotent requests"),
    // Preserve all pan/ metadata across upgrades, including SQLite WAL/SHM
    // and the encrypted credential envelope together with its local key.
    base("pan-downloads", &["src/pan/repository.rs"],
        Sqlite { file: "pan/pan.sqlite", tables: &["pan_downloads"] }, MutableState, &domain::PAN)
        .key("id; unique caller,request_id", &[K::Host, K::Session])
        .indexes(&["id", "caller,request_id"])
        .grows(0, 0, "download tasks; bounded recent lists and keyed control"),
    base("pan-download-log", &["src/pan/repository.rs"],
        Sqlite { file: "pan/pan.sqlite", tables: &["pan_log"] }, AppendLog, &domain::PAN)
        .key("seq", &[K::Host, K::Session]).append()
        .grows(0, 0, "initial task and every state transition; retained audit evidence"),
    base("pan-credentials", &["src/pan/store.rs"],
        File { path: "pan/credentials" }, SmallConfig, &domain::OWN_FILE)
        .config(SMALL),
    base("pan-key", &["src/pan/store.rs"],
        File { path: "pan/key" }, SmallConfig, &domain::OWN_FILE).config(32),
    base("launch-credential-custody", &["src/management/v2/launch_credentials.rs"],
        Json { path: "runtime/credential-custody.json" }, SmallConfig, &domain::OWN_FILE)
        .key("launch source", &[K::Host]).config(SMALL),
    base("mention-grants", &[
            "src/management/v2/mention_grant_recovery.rs",
            "src/management/v2/mention_grants.rs",
            "src/mention_grants/agent.rs",
            "src/mention_grants/batch.rs",
            "src/mention_grants/delivery.rs",
            "src/mention_grants/mod.rs",
            "src/mention_grants/peer.rs",
            "src/mention_grants/peer_child.rs",
            "src/mention_grants/peer_child_use.rs",
            "src/mention_grants/peer_contact.rs",
            "src/mention_grants/peer_revoke.rs",
            "src/mention_grants/peer_use.rs",
            "src/mention_grants/reshare.rs",
            "src/mention_grants/views.rs"
        ],
        Sqlite { file: "runtime/mention-grants/mention-grants-v1.sqlite3", tables: &["submissions", "grants", "revoke_receipts", "submission_delivery", "reshare_authority", "managed_recipients", "child_issuance", "authority_receipts", "peer_preparations", "pending_peer_uses", "peer_grants", "peer_revocations", "peer_commit_receipts", "peer_compensations", "outgoing_peer_preparations", "peer_contact_operations", "peer_contact_checks", "peer_managed_recipients", "peer_child_decisions", "peer_child_uses", "peer_child_revocations", "batch_receipts"] },
        MutableState, &domain::MENTION_GRANTS)
        .key("recipient, message, grant and peer operation", &[K::Host, K::Session]),
    base("name-target-pins", &["src/name_target_pins.rs"],
        Sqlite {file:"runtime/name-target-pins.sqlite3",tables:&["name_target_pins"]},
        MutableState,&domain::NAME_TARGET_PINS)
        .key("caller,tool,action",&[K::Host,K::Session])
        .grows(0,0,"immutable recipient IDs and resolution metadata only; no brief, auth, eviction or expiry"),
    base("integration-dedupe", &["src/management/v2/integration_event_ledger.rs", "src/management/v2/integration_events.rs"],
        Sqlite { file: "runtime/management-v2/integration-event-dedupe-v2.sqlite", tables: &["identities", "metadata", "integration_locations", "integration_lookup_checkpoint"] },
        AppendLog, &domain::INTEGRATION_DEDUPE)
        .key("identity", &[K::Host]).grows(0, 0, "integration event identities"),
    base("pending-stops", &["src/management/v2/native_events.rs"],
        Sqlite { file: "runtime/management-v2/pending-stops.sqlite", tables: &["pending_stop"] },
        MutableState, &domain::PENDING_STOPS)
        .key("session,generation", &[K::Session]),
    base("member-requests", &["src/member_requests.rs", "src/member_requests/director_notice.rs"],
        Sqlite { file: "runtime/member-requests/requests.sqlite3", tables: &["member_requests", "member_request_settings", "member_request_actions", "member_request_replies", "member_request_reply_views", "member_request_reply_retry", "member_request_director_events", "member_request_director_batches", "member_request_cleanup"] },
        MutableState, &domain::MEMBER_REQUESTS).key("project, request id or action", &[K::Project]),
    base("work-modes", &["src/work_mode/store.rs"],
        Sqlite { file: "runtime/work-modes/policy.sqlite3", tables: &["work_mode_revisions"] },
        MutableState, &domain::WORK_MODES).key("project, revision or owner action", &[K::Project]),
    base("project-agendas", &["src/project_agendas/mod.rs", "src/project_agendas/actions.rs", "src/project_agendas/artifact_refs.rs", "src/project_agendas/projection.rs",
        "src/project_agendas/feed.rs", "src/project_agendas/result_notices.rs", "src/project_agendas/selection.rs",
        "src/project_agendas/tools.rs", "src/project_agendas/views.rs", "src/project_agendas/schema.sql", "src/project_agendas/artifact-refs.sql"],
        Sqlite { file: "runtime/project-agendas/agendas.sqlite3", tables: &["agenda_settings", "agendas", "agenda_refs", "agenda_events", "agenda_actions", "agenda_bindings", "agenda_project_order", "agenda_migrations",
            "agenda_origins", "agenda_work", "agenda_history", "agenda_work_events", "agenda_members", "agenda_source_cursor",
            "agenda_selections", "agenda_candidates", "agenda_result_receipts", "agenda_member_results", "agenda_result_batches", "agenda_artifact_refs", "agenda_detached_artifacts"] },
        MutableState, &domain::PROJECT_AGENDAS)
        .key("project,agenda or scoped action id", &[K::Project]).indexes(&["agendas_by_state", "agenda_refs_by_order", "agenda_events_by_agenda", "agenda_bindings_by_agenda"]),
    base("project-events", &["src/management/v2/project_events.rs"],
        Sqlite { file: "runtime/project-events/journal.sqlite3", tables: &["events", "floors", "meta"] },
        AppendLog, &domain::PROJECT_EVENTS)
        .key("project,seq", &[K::Project]).grows(0, 0, "project events"),
    base("workflow-runs", &["src/workflows/store.rs"],
        Sqlite { file: "runtime/workflows/runs.sqlite3", tables: &["workflow_run", "workflow_step", "workflow_log"] },
        MutableState, &domain::WORKFLOWS)
        .key("run_id", &[K::Project]).grows(0, 0, "workflow runs and logs"),
    base("artifacts", &["src/artifacts/store.rs", "src/artifacts/project_delete.rs", "src/artifacts/store/version_notices.rs"],
        Sqlite { file: "runtime/artifacts/artifacts-v1.sqlite3", tables: &["artifacts", "artifact_versions", "artifact_source_stamps", "actions", "capture_files", "turn_windows", "meta",
            "artifact_reads", "artifact_notice_outbox", "artifact_notice_retries"] },
        AppendLog, &domain::ARTIFACTS)
        .key("artifact_id,version for version and outbox rows; artifact_id,version,reader for reads", &[K::Project])
        .grows(0, 0, "artifact versions"),
    base("documents", &["src/documents/mod.rs", "src/documents/sweep.rs"],
        Sqlite { file: "runtime/documents/documents-v1.sqlite3", tables: &["documents"] },
        MutableState, &domain::DOCUMENTS)
        .key("document_id", &[K::Host]),
    base("archive", &["src/documents/archive.rs"],
        Sqlite { file: "archive/index-v1.sqlite3", tables: &["records"] },
        AppendLog, &domain::ARCHIVE)
        .key("record_id", &[K::Host]).grows(0, 0, "archived records"),
    base("summary", &["src/management/v2/summary.rs", "src/management/v2/attention.rs"],
        Sqlite { file: "summary/summary.sqlite3", tables: &["agents", "events", "meta",
            "attention_session", "attention_turn", "attention_read", "attention_dismiss", "attention_owner_turn"] },
        Cache, &domain::SUMMARY)
        .key("session", &[K::Host, K::Session]).slice("S8")
        .indexes(&["attention_turn_agent", "attention_turn_agent_id", "attention_owner_turn_agent"]),
    base("notes", &["src/notes/store.rs", "src/notes/mod.rs"],
        Sqlite { file: "notes/notes.sqlite3", tables: &["notes", "note_pins", "note_nonces"] },
        MutableState, &domain::NOTES)
        .key("note_id", &[K::Host]),
    base("owner-pins", &["src/owner_pins/store.rs", "src/owner_pins/mod.rs"],
        Sqlite { file: "runtime/owner-pins/owner-pins.sqlite3", tables: &["pins", "pin_actions", "owner_create_actions", "pin_reply_outbox"] },
        MutableState, &domain::OWNER_PINS)
        .key("pin_id", &[K::Host]),
    base("owner-variables", &["src/owner_variables/store.rs"],
        Sqlite { file: "runtime/owner-variables.sqlite3", tables: &["state", "history", "notices"] },
        MutableState, &domain::OWNER_VARIABLES)
        .key("host singleton, history revision, notice ID", &[K::Host, K::Session])
        .indexes(&["notices_session", "notices_waiting"]),
    base("notify-state", &["src/notify/state.rs"],
        Sqlite { file: "notifications/states.sqlite3", tables: &["state", "meta"] },
        MutableState, &domain::NOTIFY_STATES)
        .key("thread", &[K::Host]).grows(75_671, 0, "notifications").slice("S10"),
    base("notify-outbound", &["src/notify/outbound.rs"],
        Sqlite { file: "notifications/outbound.sqlite3", tables: &["delivery", "meta"] },
        AppendLog, &domain::NOTIFY_OUTBOUND)
        .key("delivery_id", &[K::Host]),
    // The same database also holds cleanup and Native launch ownership receipts.
    base("storage-cache", &["src/management/v2/storage.rs", "src/management/v2/stock_temp.rs", "src/management/v2/storage_cleanup_state.rs", "src/management/v2/storage_cleanup_catalog.rs", "src/management/v2/storage_cleanup_homes.rs", "src/management/v2/storage_cleanup_vacuum.rs", "src/management/v2/storage_cleanup.rs"],
        Sqlite { file: "runtime/storage/storage.sqlite3", tables: &["walk", "walk_items", "stock_temp_owners", "cleanup_previews", "cleanups", "cleanup_items", "cleanup_audit"] },
        MutableState, &domain::STORAGE)
        .key("walk,item", &[K::Host]),
    // --- management JSON / JSONL ---------------------------------------------
    base("events", &["src/management/v2/repository.rs"],
        Jsonl { path: "runtime/management-v2/events.jsonl" }, AppendLog, &domain::OWN_FILE)
        .key("event seq", &[K::Host, K::Session]).grows(0, 0, "management events").append(),
    base("user-input", &["src/management/v2/user_input.rs", "src/management/v2/user_input/sql.rs"],
        Sqlite { file: "runtime/management-v2/owner-input.sqlite3", tables: &["owner_sessions", "owner_inputs", "owner_identities"] }, MutableState, &domain::OWNER_INPUT)
        .key("session,input_id", &[K::Session]).indexes(&["queue_order", "delivery", "admission revision"])
        .grows(1_458_863, 0, "owner input queue and identities")
        .fixture("user_input").layer(1).slice("S5").rollback(Rollback::R1, Some("scripts/owner-input-rollback.py (r275 9cf4cbab)")),
    base("session-activity", &["src/management/v2/activity.rs", "src/management/v2/session_row_store.rs"],
        Sqlite { file: "runtime/management-v2/session-activity.sqlite3", tables: &["session_rows", "session_rows_ready", "turn_error_notices"] }, MutableState, &domain::SESSION_ACTIVITY)
        .key("cutex_session_id", &[K::Session]).grows(442_230, 0, "sessions")
        .fixture("sessions").layer(1).slice("S7").rollback(Rollback::R1, Some("tools/session_rows_r1.py (9cf4cbab v1)")),
    base("memory-history", &["src/memory/history.rs", "src/memory/history/adapter.rs", "src/memory/history/plan.rs", "src/memory/history/restore.rs", "src/memory/history/rewind.rs"],
        Sqlite { file: "runtime/memory-history/topics.sqlite3", tables: &["memory_versions", "memory_calls", "memory_actions", "memory_plans", "memory_corrections", "memory_rewinds"] },
        MutableState, &domain::MEMORY_HISTORY)
        .key("project,topic,version or action", &[K::Project]).indexes(&["memory_file", "memory_turn", "memory_page", "memory_pending", "memory_instance", "memory_retirement", "memory_instance_versions", "memory_rewind_active"])
        .grows(0, 0, "bounded topic images per observed change; owner forget or project deletion clears history"),
    base("memory-idle-note", &["src/memory/idle_note.rs", "src/memory/idle_note/transport.rs"],
        Sqlite { file: "runtime/management-v2/session-activity.sqlite3", tables: &["store_kv"] }, MutableState, &domain::SESSION_ACTIVITY)
        .key("session,seen|activity", &[K::Session]).layer(1)
        .grows(0, 0, "one overwritten seen/launch/pending index snapshot per session; bounded index reads; no history"),
    base("agent-identity-note", &["src/memory/identity_note.rs"],
        Sqlite { file: "runtime/management-v2/session-activity.sqlite3", tables: &["store_kv"] }, MutableState, &domain::SESSION_ACTIVITY)
        .key("session,current", &[K::Session]).layer(1)
        .grows(0, 0, "one runtime admission cursor per session; no history or prompt text"),
    base("session-fork-reminder", &["src/session/fork/reminder.rs"],
        Sqlite { file: "runtime/management-v2/session-activity.sqlite3", tables: &["store_kv"] }, MutableState, &domain::SESSION_ACTIVITY)
        .key("session,current|action hash|delivery ID", &[K::Session]).layer(1)
        .grows(0, 0, "one current preference and keyed receipts for owner actions and accepted fork reminders"),
    base("profile-switch-groups", &["src/profiles/switch_groups.rs"],
        Sqlite { file: "runtime/management-v2/session-activity.sqlite3", tables: &["store_kv"] }, MutableState, &domain::SESSION_ACTIVITY)
        .key("host,current|action hash", &[K::Host]).layer(1)
        .grows(0, 0, "one group directory and keyed owner action receipts"),
    base("same-service-switch", &["src/session/same_service_switch.rs"],
        Sqlite { file: "runtime/management-v2/session-activity.sqlite3", tables: &["store_kv"] }, MutableState, &domain::SESSION_ACTIVITY)
        .key("session,preview|action hash|active", &[K::Host]).layer(1)
        .grows(0, 0, "one current owner preview, one in-flight claim and keyed switch receipts"),
    base("session-projection", &["src/management/v2/session.rs", "src/management/v2/session_row_store.rs"],
        Sqlite { file: "runtime/management-v2/session-projection.sqlite3", tables: &["session_rows", "session_rows_ready"] }, MutableState, &domain::SESSION_PROJECTION)
        .key("cutex_session_id", &[K::Session]).grows(256_327, 0, "sessions")
        .fixture("sessions").layer(1).slice("S7").rollback(Rollback::R1, Some("tools/session_rows_r1.py (9cf4cbab v1)")),
    base("session-usage", &["src/management/v2/usage/store.rs"],
        Json { path: "runtime/management-v2/session-usage-state.json" }, MutableState, &domain::OWN_FILE)
        .key("session", &[K::Session]).grows(0, 0, "usage counters and pending outbox").whole("S9"),
    base("usage-ledger", &["src/management/v2/usage/store.rs"],
        Jsonl { path: "runtime/management-v2/usage-ledger/YYYY-MM.jsonl" }, AppendLog, &domain::OWN_FILE)
        .key("entry_id", &[K::Host, K::Session]).indexes(&["scope,source,profile,time (S1 usage domain)"])
        .grows(82_992_850, 0, "native usage samples per month").fixture("usage").append().slice("S1"),
    base("usage-ledger-external", &["src/management/v2/usage/store.rs", "src/management/v2/usage/external.rs", "src/management/v2/usage/external_zcode.rs"],
        Jsonl { path: "runtime/management-v2/usage-ledger-external" }, AppendLog, &domain::OWN_FILE)
        .key("entry_id", &[K::Host]).grows(99_861_683, 0, "external usage samples").fixture("usage").append().slice("S1"),
    // S1: derived read model of the two ledgers above (JSONL stays canonical; R0: the previous build ignores it).
    base("usage-index", &["src/management/v2/usage/index.rs", "src/management/v2/usage/index_archive.rs"],
        Sqlite { file: "runtime/management-v2/usage-index.sqlite3", tables: &["usage_index_meta", "usage_index_files", "usage_index_entries", "usage_index_duplicates", "usage_index_warnings", "usage_index_native_threads", "usage_index_archive_samples", "usage_index_archive_ready"] },
        Cache, &domain::USAGE)
        .key("entry_id", &[K::Host]).indexes(&["observed_ms", "profile_id,observed_ms", "file_id"])
        .grows(0, 0, "one row per ledger entry; rebuilt from the ledger when missing").slice("S1").layer(1),
    base("usage-source-checkpoints", &["src/management/v2/usage/external_checkpoints.rs", "src/management/v2/usage/external_discovery.rs"],
        Sqlite { file:"runtime/management-v2/usage-collector-checkpoints.sqlite3", tables:&["collector_header","collector_files"] },
        Cache, &domain::USAGE_COLLECTORS).key("source_id,relative_file", &[K::Host]).indexes(&["pending"])
        .grows(0,0,"rebuildable collector offsets; canonical entry IDs remain JSONL").slice("S9").layer(1),
    base("quota-history", &["src/management/v2/usage/quota_history.rs"],
        Jsonl { path: "runtime/management-v2/usage-quota-history" }, AppendLog, &domain::OWN_FILE)
        .key("profile,time", &[K::Host]).grows(0, 0, "quota gauge samples").whole("S9"),
    base("usage-prices", &["src/management/v2/usage/prices.rs"],
        Json { path: "usage-prices-v2.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("usage-pricing-catalog", &["src/management/v2/usage/catalog.rs"],
        JsonDir { path: "runtime/usage-pricing" }, Cache, &domain::OWN_FILE).config(4 * 1024 * 1024),
    base("claude-token-usage", &["src/management/v2/claude_token_usage.rs", "src/management/v2/claude_plan.rs"],
        JsonDir { path: "runtime/management-v2" }, MutableState, &domain::OWN_FILE)
        .key("session", &[K::Session]).config(SMALL),
    base("activity-projector", &["src/app_server/activity_bridge.rs"],
        Json { path: "runtime/management-v2/activity-projector-state.json" }, MutableState, &domain::OWN_FILE)
        .key("session cursor", &[K::Session]).whole("B2 (mgmt-incident)"),
    base("busy-wake-capabilities", &["src/agent_bus/busy_delivery.rs"],
        JsonDir { path: "runtime/busy-wake-capabilities" }, Cache, &domain::OWN_FILE)
        .key("session,generation", &[K::Session]).config(SMALL),
    base("event-owners", &["src/app_server/single_writer.rs"],
        Json { path: "runtime/management-v2/event-owners.json" }, MutableState, &domain::OWN_FILE)
        .key("session", &[K::Session]).config(SMALL),
    base("server-requests", &["src/management/v2/server_requests.rs"],
        Json { path: "runtime/management-v2/pending-server-requests.json" }, MutableState, &domain::OWN_FILE)
        .key("session,generation,request_id", &[K::Session]).whole("S14").rollback(Rollback::R1, Some("S14 exporter")),
    base("owner-controls", &["src/management/v2/delegations/control_queue.rs"],
        Sqlite { file: "runtime/management-v2/owner-controls.sqlite3", tables: &["owner_controls"] },
        MutableState, &domain::OWNER_CONTROLS)
        .key("action_id", &[K::Host])
        .grows(0, 0, "pending owner controls and permanent idempotency fences").indexes(&["owner_controls_open","owner_controls_lane","owner_controls_grant"]),
    // owner-ingress-v1 (reports/lock-ingress.md): owner input persisted before
    // the session lane; standalone SQLite behind a leaf mutex. An older build
    // does not read it: rollback preflight refuses while records are open
    // (upgrade::older_stores::preflight).
    base("owner-ingress", &["src/management/v2/owner_ingress.rs"],
        Sqlite { file: "runtime/management-v2/owner-ingress.sqlite3", tables: &["owner_ingress"] },
        MutableState, &domain::OWNER_INGRESS)
        .key("session,client_user_message_id", &[K::Host, K::Session])
        .grows(0, 0, "owner inputs awaiting dispatch, settled rows kept 7 days").indexes(&["owner_ingress_open"]),
    base("owner-held", &["src/management/v2/owner_held.rs"],
        Json { path: "runtime/management-v2/owner-held-inputs.json" }, MutableState, &domain::OWN_FILE)
        .key("input_id", &[K::Session]).whole("S14").rollback(Rollback::R1, Some("S14 exporter")),
    base("continuation-command-receipts", &["src/asks/continuation/external_command.rs", "src/asks/continuation/external_command/linux.rs"],
        Dir { path: "runtime/continuation-commands" }, Blob, &domain::OWN_FILE)
        .key("operation digest, start claim, process tree identity and result", &[K::Host]),
    base("browser-script-kernel", &["src/browser_relay/script.rs"],
        Dir { path: "runtime/browser/script" }, Blob, &domain::OWN_FILE)
        .key("embedded kernel source digest", &[K::Host]),
    base("history-media", &["src/management/v2/media_refs.rs"],
        Dir { path: "runtime/management-v2/history-media" }, Blob, &domain::OWN_FILE).key("sha256", &[K::Host]),
    base("management-timing", &["src/management/v2/control_timing/file_log.rs"],
        Jsonl { path: "runtime/service-logs/management-timing.jsonl" }, AppendLog, &domain::OWN_FILE).append(),
    base("management-errors", &["src/management/v2/error_log.rs"],
        Jsonl { path: "runtime/service-logs/management-errors.jsonl" }, AppendLog, &domain::OWN_FILE).append(),
    base("event-blobs", &["src/management/v2/event_blobs.rs"],
        JsonDir { path: "runtime/management-v2/event-blobs" }, Blob, &domain::OWN_FILE).key("grant", &[K::Host]),
    // SHA-256-addressed avatar images use private atomic file replacement under
    // the directory lock. The sweep also takes the session writer lock while
    // checking durable references, including archived sessions.
    base("session-avatar-images", &["src/management/v2/session_avatars.rs"],
        Dir { path: crate::management::v2::session_avatars::DIR }, Blob, &domain::OWN_FILE).key("sha256", &[K::Host]),
    base("project-icon-images", &["src/management/v2/project_icon_pictures.rs"],
        Dir { path: crate::management::v2::project_icon_pictures::DIR }, Blob, &domain::OWN_FILE).key("sha256", &[K::Host]),
    base("attachments", &["src/management/v2/attachments.rs"],
        Dir { path: "runtime/attachments" }, Blob, &domain::OWN_FILE).key("session,file", &[K::Session]),
    base("skills-archive", &["src/management/v2/skills_archive.rs"],
        JsonDir { path: "archive/skills" }, AppendLog, &domain::OWN_FILE).key("skill_id", &[K::Host]).append(),
    base("runtime-packages", &["src/management/v2/runtime_packages.rs", "src/agent_management/runtime_package.rs"],
        JsonDir { path: "runtime/package-upgrade-runs" }, AppendLog, &domain::OWN_FILE).key("run_id", &[K::Host]).append(),
    base("quota-continue", &["src/management/v2/quota_continue.rs"],
        Json { path: "runtime/quota-continue/state-v1.json" }, MutableState, &domain::OWN_FILE)
        .key("session", &[K::Session]).whole("S13").rollback(Rollback::R1, Some("S13 exporter")),
    // Quota guard (2026-12-26): additive R0, the previous build ignores the file.
    base("quota-guard", &["src/management/v2/quota_guard.rs"],
        Json { path: "runtime/quota-guard/state-v1.json" }, MutableState, &domain::OWN_FILE)
        .key("session", &[K::Session]).whole("S13"),
    base("model-overload-retry", &["src/management/v2/model_overload_retry.rs"],
        Json { path: "runtime/model-overload-retry/state-v1.json" }, MutableState, &domain::OWN_FILE)
        .key("session", &[K::Session]).whole("S13").rollback(Rollback::R1, Some("S13 exporter")),
    base("owner-rotation", &["src/management/v2/owner_rotation.rs"],
        Json { path: "runtime/owner-rotation/rotations.json" }, MutableState, &domain::OWN_FILE)
        .key("session", &[K::Session]).whole("S13").rollback(Rollback::R1, Some("S13 exporter")),
    base("guides-prefs", &["src/management/v2/guides_preferences.rs"],
        Json { path: "runtime/users/guides-preferences-v1.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("profile-auto-pick", &["src/management/v2/profile_auto_pick.rs"],
        JsonDir { path: "runtime/profile-auto-pick" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("profile-quota", &["src/profiles/quota.rs", "src/management/v2/profile_quota_native.rs", "src/management/v2/profile_quota_claude.rs"],
        JsonDir { path: "runtime/profile-quota" }, Cache, &domain::OWN_FILE).key("profile_id", &[K::Host]).config(SMALL),
    base("user-instructions", &["src/management/v2/user_instructions.rs"],
        File { path: "codex-home/AGENTS.md" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("fork-preview", &["src/management/v2/fork_preview.rs", "src/session/fork_preview_size.rs"],
        Dir { path: "runtime/fork-preview" }, Cache, &domain::OWN_FILE),
    base("downgrade-drill", &["src/management/v2/downgrade_drill.rs"],
        Dir { path: "runtime/downgrade-drill" }, Cache, &domain::OWN_FILE),
    // --- agent bus / roster / director ----------------------------------------
    // S4: SQLite rows; the legacy JSON is only the import source and the R1
    // export target. Writes still go through the whole-state `with_state`
    // callback (typed diff -> changed rows) until the call sites move to row
    // mutations, hence WholeState until then.
    // PA helper admission changes one roster_extra witness; completion changes
    // that witness and its keyed public receipt atomically. The persistent-map
    // adapter commits only these changed rows, without a history scan.
    // Permanent project deletion uses keyed roster_extra rows for the project
    // journal and action-ID index. A completed journal drops the work plan.
    base("agent-management", &["src/agent_management/store.rs", "src/agent_management/roster_sql.rs", "src/agent_management/create_abandon.rs", "src/agent_management/projects/personal_assistant.rs", "src/agent_management/provider/project_helper.rs", "src/agent_management/profile_scope.rs", "src/management/v2/project_delete/journal.rs"],
        Sqlite { file: "runtime/agent-management/v1/roster.sqlite3", tables: &["roster_meta", "roster_agents", "roster_projects", "roster_project_states", "roster_project_tombstones", "roster_presentations", "roster_memberships", "roster_grants", "roster_grant_revisions", "roster_actions", "roster_receipts", "roster_events", "roster_extra", "roster_changes", "roster_audit_outbox"] },
        MutableState, &domain::ROSTER)
        .key("agent_id / project_id / action_id", &[K::Host, K::Project])
        .indexes(&["agents.project_id", "agents.name", "memberships.project_id", "actions.project_id", "actions.phase", "events.action_id"])
        .grows(4_173_656, 3_324, "agents, projects, memberships, actions, receipts, history events")
        .fixture("roster").whole("S4").rollback(Rollback::R1, Some("cutex storage roster-export (roster_sql::export_previous)")),
    base("agent-management-audit", &["src/agent_management/roster_sql.rs"],
        Jsonl { path: "runtime/agent-management/v1/roster-audit.jsonl" }, AppendLog, &domain::OWN_FILE)
        .key("outbox seq", &[K::Host]).grows(1_112_994, 2_048, "roster history events").append().slice("S4"),
    base("pending-forget", &["src/agent_management/pending_forget.rs"],
        Json { path: "runtime/agent-management/deleted-sessions-pending-forget.json" }, MutableState, &domain::OWN_FILE)
        .key("session", &[K::Session]).whole("S4"),
    base("agent-bus-registry", &["src/agent_bus/store.rs"],
        Json { path: "runtime/agent-bus-registry.json" }, MutableState, &domain::OWN_FILE)
        .key("session", &[K::Host]).whole("S4"),
    base("agent-bus-audit", &["src/agent_bus/audit.rs"],
        Jsonl { path: "runtime/agent-bus-audit.jsonl" }, AppendLog, &domain::OWN_FILE).append(),
    base("operation-notices", &["src/agent_bus/operation_notices.rs"],
        Sqlite { file: domain::OPERATION_NOTICES.path,
            tables: &["sources", "source_anchors", "expired_history", "bad_legacy_receipts",
                "events", "batches", "deliveries", "delivery_review"] },
        MutableState, &domain::OPERATION_NOTICES)
        .key("source name, fact ID, batch ID and delivery ID", &[K::Host])
        .indexes(&["operation_events_due", "operation_events_group", "operation_events_boundary",
            "operation_batches_due", "operation_deliveries_batch", "operation_delivery_review_due"])
        .grows(0, 0, "pending operation notices and 90 days of completed delivery history"),
    base("session-operation-notice-facts", &["src/agent_bus/operation_notices.rs"],
        Sqlite { file: domain::SESSIONS.path, tables: &["operation_notice_facts"] }, AppendLog, &domain::SESSIONS)
        .key("sequence, fact ID", &[K::Host, K::Session]).append(),
    base("roster-operation-notice-facts", &["src/agent_bus/operation_notices.rs"],
        Sqlite { file: domain::ROSTER.path, tables: &["operation_notice_facts"] }, AppendLog, &domain::ROSTER)
        .key("sequence, fact ID", &[K::Host, K::Project]).append(),
    base("request-operation-notice-facts", &["src/agent_bus/operation_notices.rs"],
        Sqlite { file: domain::REQUEST_IDEMPOTENCY.path, tables: &["operation_notice_facts"] }, AppendLog, &domain::REQUEST_IDEMPOTENCY)
        .key("sequence, fact ID", &[K::Host]).append(),
    base("assistant-operation-notice-facts", &["src/agent_bus/operation_notices.rs"],
        Sqlite { file: domain::PERSONAL_ASSISTANTS.path, tables: &["operation_notice_facts"] }, AppendLog, &domain::PERSONAL_ASSISTANTS)
        .key("sequence, fact ID", &[K::Host]).append(),
    base("alarms", &["src/agent_bus/alarms.rs", "src/agent_bus/alarms/retire.rs"],
        Json { path: "runtime/alarms/alarms.json" }, MutableState, &domain::OWN_FILE)
        .key("alarm_id", &[K::Host, K::Recipient]).indexes(&["next_due", "state"])
        .grows(216_915, 0, "alarms incl. fired history")
        .whole("S12").rollback(Rollback::R1, Some("S12 exporter")),
    base("director-address", &["src/director_address/store.rs"],
        Json { path: "runtime/director-address/ownership-v1.json" }, MutableState, &domain::OWN_FILE)
        .key("project", &[K::Project]).whole("S12").rollback(Rollback::R1, Some("S12 exporter")),
    base("director-management", &["src/director_address/management.rs"],
        Json { path: "runtime/director-address/management-v1.json" }, MutableState, &domain::OWN_FILE)
        .key("project", &[K::Project]).whole("S12").rollback(Rollback::R1, Some("S12 exporter")),
    base("owner-notify", &["src/owner_notify/store.rs", "src/owner_notify/sql.rs"],
        Sqlite { file: "runtime/owner-notify/owner-notify.sqlite3", tables: &["notifications", "notification_actions", "notification_meta", "notification_count", "notification_outbox_count", "notification_template_reviews", "notification_recurring_health", "store_outbox"] }, MutableState, &domain::OWNER_NOTIFY)
        .key("notification_id", &[K::Host]).grows(75_671, 0, "owner notifications")
        .fixture("owner_notify").layer(1).slice("S10").indexes(&["pending/time", "agent/time", "state/agent", "safety", "action_id"]).rollback(Rollback::R1, Some("storage notification-store --rollback --daemon-stopped")),
    base("approvals", &["src/approvals.rs", "src/approvals_sql.rs", "src/approval_rules.rs"],
        Sqlite { file: "runtime/approvals/approvals.sqlite3", tables: &["approval_rows", "approval_rules", "approval_audit", "approval_nonces", "approval_overrides", "approval_meta", "approval_count", "approval_rule_count", "approval_audit_count", "approval_orphan_seen", "approval_pa_creation_receipts", "store_outbox"] }, MutableState, &domain::APPROVALS)
        .key("approval_id / rule_id / nonce", &[K::Host]).layer(1).slice("S10").indexes(&["state/time", "requester/digest", "rule subject", "nonce", "wait deadline"]).rollback(Rollback::R1, Some("storage approval-store --rollback --daemon-stopped")),
    base("notify-config", &["src/notify/session.rs"],
        JsonDir { path: "notifications" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    // --- peers / services ------------------------------------------------------
    base("peers", &["src/peers/store.rs", "src/peers/routes.rs"],
        Json { path: "runtime/peers/peers.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("peer-tells", &["src/peers/tells.rs"],
        Json { path: "runtime/peers/tell-receipts.json" }, MutableState, &domain::OWN_FILE)
        .key("receipt", &[K::Host]).whole("S13"),
    base("peer-audit", &["src/peers/audit.rs"],
        Jsonl { path: "runtime/peers/peer-audit.jsonl" }, AppendLog, &domain::OWN_FILE)
        .key("peer,seq", &[K::Host]).grows(4_000_000, 0, "peer audit records")
        .append().slice("S13").rollback(Rollback::R3, Some("S13 exporter")),
    base("services", &["src/services/store.rs", "src/services/supervisor.rs"],
        Json { path: "services/registry.json" }, MutableState, &domain::OWN_FILE)
        .key("slug", &[K::Host, K::Project]).grows(47_400, 0, "registered services")
        .whole("S11").rollback(Rollback::R1, Some("S11 exporter")),
    base("service-activity", &["src/services/usage.rs"],
        Sqlite { file: domain::SERVICE_ACTIVITY.path, tables: &["activity"] },
        MutableState, &domain::SERVICE_ACTIVITY)
        .key("slug and registration", &[K::Host])
        .indexes(&["PRIMARY KEY(slug,registration)"])
        .grows(0, 0, "one last-use timestamp per registration, retired with the service"),
    base("service-notifications", &["src/services/notifications.rs"],
        Sqlite { file: "services/notifications/service-notifications.sqlite3", tables: &["metadata", "configuration", "notices"] },
        MutableState, &domain::SERVICE_NOTIFICATIONS)
        .key("metadata name; configuration slug; notice sequence and (instance, dedup)", &[K::Host])
        .indexes(&["notices_slug_seq", "notices_slug_at", "notices_at"])
        .grows(0, 0, "one configuration per service and up to 2,000 retained notice rows per host"),
    // --- users / profiles / small config ----------------------------------------
    base("project-workspace-root", &["src/config/project_workspace_root.rs"],
        Json { path: "project-workspace-root.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("storage-default-directories", &["src/management/v2/storage_directories.rs", "src/management/v2/storage_temp_recovery.rs"],
        Json { path: "storage-default-directories-v1.json" }, SmallConfig, &domain::OWN_FILE)
        .config(1024 * 1024).grows(0, 0, "up to 256 retained root identities per instance"),
    base("storage-default-workspaces", &["src/management/v2/storage_directories.rs"],
        JsonDir { path: "runtime/storage/default-workspaces" }, MutableState, &domain::OWN_FILE)
        .key("sha256 of normalized workspace path", &[K::Host])
        .grows(0, 0, "one ownership receipt per allocated external workspace"),
    base("storage-workspace-migrations", &["src/management/v2/workspace_migrations.rs"],
        JsonDir { path: "runtime/storage/workspace-migrations" }, MutableState, &domain::OWN_FILE)
        .key("request_id (UUID); cancel-<request_id> for cancellation", &[K::Host])
        .grows(0, 0, "one receipt per owner-requested migration batch"),
    // Best-effort diagnostics. The worker caps the entire snapshot at 4096
    // identities and an overflow count; it never stores per-call history.
    base("deprecated-tool-alias-counters", &["src/agent_bus/deprecated_tools.rs"],
        Json { path: "runtime/deprecated-tool-aliases-v1.json" }, Cache, &domain::OWN_FILE)
        .key("alias, replacement, caller and runtime", &[K::Host])
        .grows(0, 4096, "up to 4096 diagnostic counter identities plus an overflow counter")
        .config(4 * 1024 * 1024),
    base("archived-workspace-cache", &["src/management/v2/archived_workspace/mod.rs"],
        JsonDir { path: "runtime/archived-workspaces" }, Cache, &domain::OWN_FILE)
        .key("project ID and workspace root", &[K::Project]),
    base("browser-identities", &["src/browser_identities/store.rs"],
        Sqlite { file: domain::BROWSER_IDENTITIES.path,
            tables: &["directory", "identities", "desktop_mutations", "peer_receipts"] },
        MutableState, &domain::BROWSER_IDENTITIES)
        .key("identity ID, mutation ID or peer instance ID", &[K::Host])
        .indexes(&["identities(id)", "desktop_mutations(id)", "peer_receipts(instance_id)"])
        .grows(0, 0, "local creates capped at 128 active and 2048 total; grows with paired directory rows and permanent deletion records; 4096 desktop mutation receipts"),
    base("feature-profiles", &["src/management/v2/feature_profiles.rs"],
        JsonDir { path: "feature-profiles" }, SmallConfig, &domain::OWN_FILE).config(16 * 1024),
    base("text-rewrite-templates", &["src/management/v2/text_rewrite/templates.rs"],
        Json { path: "text-rewrite-templates.json" }, SmallConfig, &domain::OWN_FILE).config(1024 * 1024)
        .rollback(Rollback::R1, Some("cutex storage rollback-export --target r297 --daemon-stopped")),
    base("users", &["src/management/users.rs", "src/management/persons.rs", "src/management/user_home.rs"],
        Json { path: "runtime/users/users-v1.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    // 056 user layout: one JSON document per user/device key under the users dir (r275 merge).
    base("user-layout", &["src/management/user_layout.rs"],
        JsonDir { path: "runtime/users/layout" }, SmallConfig, &domain::OWN_FILE).config(512 * 1024),
    base("user-profiles", &["src/management/user_profiles.rs"],
        Json { path: "runtime/users/profiles-v1.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("client-tokens", &["src/management/client_tokens.rs"],
        Json { path: "management-clients/tokens.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    // Relay trust is separate from ordinary upgrade backups. These R0 entries
    // retain current trust, never restore stale auth snapshots. Pre-QR readers
    // reject bootstrap metadata in identity.json: the kit refuses an r279
    // rollback before stopping services when those fields are present.
    base("relay-identity", &["src/management/relay.rs", "src/management/relay/bootstrap.rs"],
        Json { path: "management-relay/identity.json" }, SmallConfig, &domain::OWN_FILE).config(64 * 1024),
    base("relay-certificates", &["src/management/relay.rs"],
        Json { path: "management-relay/certificates.json" }, SmallConfig, &domain::OWN_FILE).config(16 * 1024 * 1024),
    // Bounded authentication coordination, not an unbounded cache. Each file
    // is an OwnFile domain; the encrypted journal is the durable cross-file
    // operation/outbox and token activation is its final security commit.
    base("relay-pairing-key", &["src/management/relay/pairing.rs"],
        Json { path: "management-relay/pairing-recovery-key.json" }, SmallConfig, &domain::OWN_FILE).config(4 * 1024),
    base("relay-pairing-journal", &["src/management/relay/pairing.rs"],
        Json { path: "management-relay/pairing-journal.json" }, SmallConfig, &domain::OWN_FILE).config(2 * 1024 * 1024),
    base("relay-audit", &["src/management/relay.rs"],
        Jsonl { path: "management-relay/audit.jsonl" }, AppendLog, &domain::OWN_FILE).append(),
    base("hosts", &["src/management/connections.rs"],
        Json { path: "hosts.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("im-sessions", &["src/im/registry.rs", "src/session/im_exposure_migration.rs"],
        Json { path: "im-sessions.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("profile-avatars", &["src/profiles/avatar.rs"],
        Json { path: "runtime/profile-avatars/avatars-v1.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("account-delete-plans", &["src/management/v2/archive_batch/account_delete_plan.rs"],
        JsonDir { path: "runtime/management-v2/account-delete-plans" }, MutableState, &domain::OWN_FILE)
        .key("confirmed account plan ID", &[K::Host]),
    base("account-cleanup-progress", &["src/management/v2/archive_batch/account_cleanup.rs"],
        JsonDir { path: "runtime/management-v2/account-cleanup-progress" }, MutableState, &domain::OWN_FILE)
        .key("account cleanup request ID", &[K::Host]),
    base("profile-deletion-receipts", &["src/profiles/lifecycle/delete_journal.rs"],
        Json { path: "profiles/.deletion-receipt-<key>/profile.json, profiles/.deletion-fences/<key>.json" }, MutableState, &domain::OWN_FILE)
        .key("stable account ID", &[K::Host]),
    base("profiles", &["src/profiles/store.rs", "src/profiles/identity.rs", "src/profiles/lifecycle.rs", "src/profiles/settings_api.rs", "src/profiles/catalog_api.rs", "src/profiles/catalog_overlay.rs", "src/profiles/reasoning.rs", "src/profiles/generic_switches.rs", "src/profiles/claude_compaction.rs", "src/profiles/claude_tool_defaults.rs", "src/profiles/reviewer_catalog.rs", "src/profiles/account_link.rs", "src/profiles/transfer.rs", "src/profiles/stored_keys.rs", "src/profiles/cc_switch.rs", "src/profiles/materialize.rs", "src/profiles/kimi_launch.rs", "src/profiles/kimi_accounts.rs"],
        JsonDir { path: "profiles" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    // Fresh installation seeds config.json before starting either service.
    base("config", &["src/config/store.rs", "src/upgrade/bootstrap.rs", "src/config/paths.rs", "src/config/text.rs", "src/config/fresh_agent_permissions.rs", "src/config/notification_levels.rs", "src/cli_app/profile.rs"],
        Json { path: "config.json, accounts.json, state.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("claude-accounts", &["src/runtime/claude_accounts.rs"],
        Json { path: "runtime/claude/accounts.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("claude-process-launch", &["src/runtime/claude/process_receipt.rs"],
        JsonDir { path: "runtime/claude/sessions/<session>/process-launch-receipt.json" },
        SmallConfig, &domain::OWN_FILE).key("cutex_session_id", &[K::Host, K::Session]).config(64 * 1024),
    base("claude-account-switch-history", &["src/runtime/claude/account_switch_history.rs"],
        JsonDir { path: "runtime/claude/sessions/<session>/account-switch-history.json" },
        SmallConfig, &domain::OWN_FILE).key("cutex_session_id", &[K::Host, K::Session]).config(SMALL)
        .grows(0, 0, "one receipt per switched session, with one fingerprint and at most two retained copies per account"),
    base("claude-account-switch-lineage", &["src/runtime/claude/account_switch_history.rs"],
        JsonDir { path: "runtime/claude/sessions/<session>/account-switch-binding.json" },
        SmallConfig, &domain::OWN_FILE).key("cutex_session_id", &[K::Host, K::Session]).config(SMALL)
        .grows(0, 0, "one receipt per switched session, scoped to its current native UUID"),
    base("claude-account-switch-probes", &["src/runtime/claude/account_switch.rs", "src/runtime/claude/structure.rs"],
        Dir { path: "runtime/claude/account-switch-probes/account-switch-probe-<operation>" }, Cache, &domain::OWN_FILE)
        .key("operation", &[K::Host, K::Session])
        .grows(0, 0, "one temporary adapter snapshot per active or interrupted verification"),
    base("runtime-intent", &["src/session/runtime_intent.rs"],
        Json { path: "runtime/runtime-intent/online.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL)
        .grows(0, 0, "one online intent per session; pending starts and failures from the latest boot only"),
    base("antigravity-deployment", &["src/runtime/antigravity.rs"],
        Json { path: "runtime/antigravity/deployment.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("antigravity-observations", &["src/runtime/antigravity.rs"],
        Json { path: "runtime/antigravity/status.json, runtime/antigravity/usage.json" }, Cache, &domain::OWN_FILE)
        .key("latest local probe by kind", &[K::Host]).config(SMALL),
    base("antigravity-setup-paths", &["src/runtime/antigravity/setup.rs"],
        Json { path: "runtime/antigravity/setup-paths.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("antigravity-source-observation", &["src/runtime/antigravity/setup.rs"],
        Json { path: "runtime/antigravity/source-observation.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("acp-approval-settings", &["src/runtime/acp_approval.rs"],
        JsonDir { path: "runtime/antigravity/<session>/antigravity-approval.json" },
        SmallConfig, &domain::OWN_FILE).key("cutex_session_id", &[K::Host, K::Session]).config(SMALL),
    base("acp-repin-pending", &["src/management/v2/acp_runtime_repin.rs"],
        JsonDir { path: "runtime/acp-repins" }, SmallConfig, &domain::OWN_FILE)
        .key("cutex_session_id", &[K::Host, K::Session]).config(SMALL),
    base("acp-repin-previous", &["src/management/v2/acp_runtime_repin.rs"],
        JsonDir { path: "runtime/acp-repin-previous" }, SmallConfig, &domain::OWN_FILE)
        .key("cutex_session_id", &[K::Host, K::Session]).config(SMALL),
    base("prompt-cache-key", &["src/launch/prompt_cache_key.rs"],
        Json { path: "runtime/prompt-cache-key.json" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("memory", &["src/memory/store.rs", "src/memory/index.rs", "src/memory/project_delete.rs"],
        Markdown { path: "projects/<key>/memory" }, MutableState, &domain::OWN_FILE).key("project,file", &[K::Project]),
    base("files-revert-journal", &["src/files_revert/journal.rs"],
        Dir { path: "runtime/file-reverts" }, MutableState, &domain::OWN_FILE).key("action", &[K::Session]),
    base("worktree-reservations", &["src/management/v2/managed_worktrees.rs"],
        JsonDir { path: "wt/<id>.json and wt/<id>.lock" }, MutableState, &domain::OWN_FILE)
        .key("request scope,id", &[K::Host, K::Session])
        .grows(0, 0, "one reservation and advisory lock per managed creation request"),
    base("external-worktree-bindings", &["src/management/v2/managed_worktrees/ownership.rs"],
        Json { path: "wt/external.json" }, SmallConfig, &domain::OWN_FILE)
        .key("session,request", &[K::Host, K::Session])
        .grows(0, 0, "one binding per external checkout, with up to 4096 rolling request receipts")
        .config(EXTERNAL_WORKTREE_CONFIG_BYTES),
    base("managed-checkouts", &["src/management/v2/managed_worktrees.rs"],
        Dir { path: "wt/<id>/" }, MutableState, &domain::OWN_FILE)
        .key("id", &[K::Host, K::Session])
        .grows(0, 0, "one complete Git checkout per reservation, plus user files; outside the upgrade snapshot"),
    base("history-reverts", &["src/cli_app/dsh_structure.rs", "src/cli_app/session_history.rs"],
        Dir { path: "runtime/history-reverts" }, AppendLog, &domain::OWN_FILE).key("action", &[K::Session]).append(),
    base("inbound-mail", &["src/inbound_mail/mod.rs"],
        JsonDir { path: "runtime/inbound-mail" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("nci-verification", &["src/nci_verification/mod.rs"],
        JsonDir { path: "runtime/nci-verification" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("app-server-journal", &["src/app_server/journal.rs", "src/app_server/live_settings.rs"],
        Dir { path: "runtime/app-server-journal" }, AppendLog, &domain::OWN_FILE).append(),
    base("session-fork-provenance", &["src/session/fork.rs"],
        JsonDir { path: crate::session::fork::PROVENANCE_DIR }, MutableState, &domain::OWN_FILE)
        .key("forked session ID", &[K::Host, K::Session]),
    base("action-recovery", &["src/session/runtime_stop.rs", "src/cli_app/session_delete.rs", "src/agent_management/human_config.rs", "src/agent_management/human_runtime.rs"],
        JsonDir { path: "runtime/<per-action journals>" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("session-display", &["src/launch/session_display.rs", "src/launch/selected_status.rs"],
        JsonDir { path: "runtime/session-presentation" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    base("components-index", &["src/components/index.rs", "src/components/mod.rs"],
        JsonDir { path: "components" }, SmallConfig, &domain::OWN_FILE).config(SMALL),
    // --- native runtimes / components (registered, measured; not cutex stores) ---
    base("codex-thread-history", &["src/launch/native_history.rs"],
        External { owner: "cute-codex", path: "codex-home/thread_history_1.sqlite" }, StoreClass::External, &domain::EXTERNAL)
        .external().slice("native-history (conditional)"),
    base("claude-adapter-state", &["src/runtime/claude/structure.rs", "src/runtime/claude/fork_history.rs", "src/runtime/claude_pin.rs", "src/cli_app/asks_claude/owner_note_evidence.rs", "src/management/v2/automatic_input/durable_receipts.rs"],
        External { owner: "claude runtime component", path: "runtime/claude/<session>/state.sqlite3" }, StoreClass::External, &domain::EXTERNAL)
        .external().slice("S2").rollback(Rollback::R2, None),
    base("dsh-timeline", &["src/runtime/dsh.rs", "src/runtime/dsh/product.rs"],
        External { owner: "dsh runtime component", path: "runtime/dsh/<session>/timeline.sqlite" }, StoreClass::External, &domain::EXTERNAL).external(),
];

pub fn find(id: &str) -> Option<&'static StoreSpec> {
    MANIFEST.iter().find(|spec| spec.id == id)
}

/// Manifest entry by id. An unknown id is a programming error.
pub fn spec(id: &str) -> &'static StoreSpec {
    find(id).unwrap_or_else(|| panic!("store {id:?} is not registered in store::manifest"))
}

/// Store ids owned by a repo-relative source file.
pub fn owned_by(file: &str) -> impl Iterator<Item = &'static StoreSpec> + '_ {
    MANIFEST.iter().filter(move |spec| spec.owner.contains(&file))
}

/// Problems with the manifest; empty means valid.
pub fn validate(repo_root: Option<&std::path::Path>) -> Vec<String> {
    let mut problems = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for spec in MANIFEST {
        let id = spec.id;
        if !seen.insert(id) {
            problems.push(format!("{id}: duplicate store id"));
        }
        if id.is_empty() || !id.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') {
            problems.push(format!("{id}: id must be kebab-case"));
        }
        if spec.owner.is_empty() {
            problems.push(format!("{id}: no owner file"));
        }
        if domain::domain(spec.domain.id).is_none() {
            problems.push(format!("{id}: domain {} is not in DOMAINS", spec.domain.id));
        }
        if let Some(root) = repo_root {
            for owner in spec.owner {
                if !root.join(owner).is_file() {
                    problems.push(format!("{id}: owner file {owner} does not exist"));
                }
            }
        }
        match (spec.domain.kind, &spec.canonical) {
            (domain::DomainKind::Sqlite, Sqlite { file, .. }) if *file != spec.domain.path => {
                problems.push(format!("{id}: SQLite file {file} is not its domain file {}", spec.domain.path))
            }
            (domain::DomainKind::Sqlite, Sqlite { .. } | HotStore { .. }) => {}
            (domain::DomainKind::Sqlite, _) => problems.push(format!("{id}: SQLite domain but non-SQLite canonical")),
            (domain::DomainKind::External, External { .. }) => {}
            (domain::DomainKind::External, _) | (_, External { .. }) => {
                problems.push(format!("{id}: external canonical and domain must match"))
            }
            (domain::DomainKind::OwnFile, Sqlite { .. } | HotStore { .. }) => {
                problems.push(format!("{id}: SQLite store needs its SQLite domain"))
            }
            _ => {}
        }
        if matches!(spec.class, MutableState | AppendLog) && spec.access != Access::External {
            if spec.key.is_empty() && !matches!(spec.access, Access::AppendOnly) {
                problems.push(format!("{id}: mutable/append store without a key description"));
            }
            if spec.is_hot() {
                if spec.growth.with.is_empty() {
                    problems.push(format!("{id}: hot store must say what it grows with"));
                }
                if spec.fixture.is_none() && spec.slice == "keep" {
                    problems.push(format!("{id}: hot store needs a fixture area or a slice that adds one"));
                }
                if spec.page.max_rows == 0 || spec.page.max_bytes == 0 {
                    problems.push(format!("{id}: hot store needs a page budget"));
                }
            }
        }
        if let Access::WholeState { retire_in } = spec.access {
            if retire_in.is_empty() || retire_in == "keep" {
                problems.push(format!("{id}: whole-state access must name the slice retiring it"));
            }
        }
        if matches!(spec.rollback, Rollback::R1 | Rollback::R3) && spec.previous_exporter.is_none() {
            problems.push(format!("{id}: {:?} rollback needs a previous-kit exporter", spec.rollback));
        }
        if spec.schema_version > 0 && spec.access != Access::Keyed {
            problems.push(format!("{id}: a store on the layer must be Access::Keyed"));
        }
        if let Access::SmallConfig { max_bytes } = spec.access {
            if spec.growth.bytes_1x > max_bytes as u64 {
                problems.push(format!("{id}: grew past its small-config cap; reclassify"));
            }
        }
    }
    problems
}

#[cfg(test)]
mod tests {
    #[test]
    fn every_r1_store_has_an_explicit_r297_path() {
        use super::{MANIFEST, Rollback};
        use std::collections::BTreeSet;
        // These representations were already understood by r297. Any new
        // R1 entry needs a reader-compatibility test or an exporter below.
        const IN_PLACE: &[&str] = &[
            "user-input", "session-activity", "session-projection",
            "server-requests", "owner-held", "quota-continue", "model-overload-retry",
            "owner-rotation", "agent-management", "alarms", "director-address",
            "director-management", "owner-notify", "approvals", "services",
        ];
        const EXPORTED: &[&str] = &["text-rewrite-templates"];
        let actual: BTreeSet<_> = MANIFEST.iter().filter(|entry| entry.rollback == Rollback::R1)
            .map(|entry| entry.id).collect();
        let covered: BTreeSet<_> = IN_PLACE.iter().chain(EXPORTED).copied().collect();
        assert_eq!(actual, covered);
        for id in EXPORTED {
            assert!(super::spec(id).previous_exporter.unwrap().contains("--target r297"));
        }
    }

    use super::*;

    #[test]
    fn service_notifications_owns_the_sqlite_store_in_the_services_backup_root() {
        let entry = spec("service-notifications");
        assert_eq!(entry.owner, &["src/services/notifications.rs"]);
        assert_eq!(entry.domain.kind, domain::DomainKind::Sqlite);
        assert_eq!(domain::domain(entry.domain.id).unwrap().path, entry.domain.path);
        assert!(matches!(entry.canonical, Canonical::Sqlite { file, tables }
            if file == entry.domain.path && tables == ["metadata", "configuration", "notices"]));
        assert_eq!(entry.access, Access::Keyed);
        assert!(crate::upgrade::backup::STATE_DIRS.iter().any(|root|
            entry.domain.path.starts_with(&format!("{root}/"))));
    }

    #[test]
    fn browser_identity_directory_has_its_own_backup_domain() {
        let entry = spec("browser-identities");
        assert_eq!(entry.owner, &["src/browser_identities/store.rs"]);
        assert_eq!(entry.domain.kind, domain::DomainKind::Sqlite);
        assert!(matches!(entry.canonical, Canonical::Sqlite { file, .. }
            if file == entry.domain.path && file == "runtime/browser-identities/directory.sqlite3"));
        assert!(crate::upgrade::backup::STATE_DIRS.iter().any(|root|
            entry.domain.path.starts_with(&format!("{root}/"))));
    }

    #[test]
    fn submitted_interactions_are_registered_with_their_own_transaction_domain() {
        let entry = spec("interaction-history");
        assert_eq!(entry.owner, &["src/management/v2/interaction_history.rs"]);
        assert!(matches!(entry.canonical, Canonical::Sqlite { file: "runtime/management-v2/interaction-history/history.sqlite3", tables } if tables == ["interactions"]));
        assert_eq!(entry.domain.kind, domain::DomainKind::Sqlite);
        assert_eq!(domain::domain(entry.domain.id).unwrap().path, entry.domain.path);
        assert_eq!(entry.access, Access::Keyed);
        assert_eq!(entry.class, StoreClass::AppendLog);
        assert_eq!((entry.max_row_bytes, entry.page.max_rows, entry.page.max_bytes), (512 * 1024, 50, 2 * 1024 * 1024));
        assert!(entry.growth.with.contains("256"));
        assert!(crate::upgrade::backup::STATE_DIRS.iter().any(|root| entry.domain.path.starts_with(&format!("{root}/"))));
    }

    #[test]
    fn submitted_input_index_is_registered_as_a_rebuildable_repository_cache() {
        let entry=spec("submitted-input-index");
        assert_eq!(entry.owner,&["src/management/v2/submitted_input_lookup.rs"]);
        assert!(matches!(entry.canonical,Canonical::Sqlite{file:"runtime/management-v2/submitted-input-index.sqlite3",tables}
            if tables==["submitted_inputs","submitted_checkpoint"]));
        assert_eq!(entry.class,StoreClass::Cache);
        assert_eq!(entry.domain.path,"runtime/management-v2/submitted-input-index.sqlite3");
        assert_eq!(domain::domain(entry.domain.id).unwrap().path,entry.domain.path);
        assert_eq!(entry.access,Access::Keyed);assert_eq!(entry.key,"session,input_id");
        assert_eq!(entry.rollback,Rollback::R0);assert!(entry.previous_exporter.is_none());
        assert_eq!(entry.schema_version,0,"standalone schema, not StoreDb-managed");
        assert!(entry.growth.with.contains("rebuildable"));
        assert!(crate::upgrade::backup::STATE_DIRS.iter().any(|root|entry.domain.path.starts_with(&format!("{root}/"))));
        assert!(include_str!("../management/v2/repository.rs").contains("mod submitted_input_lookup;"),
            "SQLite stays in the EventRepository child module, not a caller allowlist");
    }

    #[test]
    fn owner_dispositions_are_registered_as_permanent_source_authority() {
        let entry=spec("input-dispositions");
        assert_eq!(entry.owner,&["src/management/v2/input_disposal.rs"]);
        assert!(matches!(entry.canonical,Canonical::Sqlite{file:"runtime/management-v2/input-dispositions.sqlite3",tables} if tables==["owner_dispositions"]));
        assert_eq!(entry.class,StoreClass::MutableState);
        assert_eq!(entry.domain.path,"runtime/management-v2/input-dispositions.sqlite3");
        assert_eq!(entry.access,Access::Keyed);assert_eq!(entry.key,"session,input_id");
        assert_eq!(entry.rollback,Rollback::R0);assert!(entry.previous_exporter.is_none());
        assert_eq!(entry.schema_version,0,"schema is standalone PRAGMA user_version, not StoreDb layer");
        assert!(entry.growth.with.contains("no row TTL"));
        assert!(crate::upgrade::backup::STATE_DIRS.iter().any(|root|
            entry.domain.path.starts_with(&format!("{root}/"))));
    }

    #[test]
    fn owner_images_register_the_database_and_independent_recipient_copies() {
        let images = spec("owner-images");
        assert_eq!(images.owner, &["src/management/v2/owner_images.rs"]);
        assert_eq!(images.domain.kind, domain::DomainKind::Sqlite);
        assert_eq!(images.domain.path, "runtime/owner-image-forward/images.sqlite3");
        let Canonical::Sqlite { file, tables } = images.canonical else { panic!("expected SQLite") };
        assert_eq!(file, images.domain.path);
        let source = include_str!("../management/v2/owner_images.rs");
        let created: std::collections::BTreeSet<_> = source.split("CREATE TABLE IF NOT EXISTS ")
            .skip(1)
            .map(|ddl| ddl.split([' ', '(']).next().unwrap())
            .collect();
        assert_eq!(tables.iter().copied().collect::<std::collections::BTreeSet<_>>(), created);
        let copies = spec("owner-image-recipients");
        assert_eq!(copies.owner, images.owner);
        assert!(matches!(copies.canonical, Dir { path: "runtime/owner-image-forward/recipients" }));
    }

    #[test]
    fn manifest_is_valid() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let problems = validate(Some(root));
        assert!(problems.is_empty(), "store manifest problems:\n{}", problems.join("\n"));
    }

    #[test]
    fn spec_lookup_finds_registered_and_rejects_unknown() {
        assert_eq!(spec("asks").domain.id, "management-state");
        assert!(find("no-such-store").is_none());
        assert!(std::panic::catch_unwind(|| spec("no-such-store")).is_err());
    }

    #[test]
    fn relay_pairing_auth_files_have_real_owners_and_caps() {
        for (id,path,cap) in [("relay-pairing-key","management-relay/pairing-recovery-key.json",4*1024),("relay-pairing-journal","management-relay/pairing-journal.json",2*1024*1024)] {
            let entry=spec(id);assert_eq!(entry.owner,&["src/management/relay/pairing.rs"]);
            assert!(matches!(entry.canonical,Canonical::Json{path:p} if p==path));
            assert_eq!(entry.access,Access::SmallConfig{max_bytes:cap});assert_eq!(entry.rollback,Rollback::R0);
        }
        assert!(spec("relay-identity").owner.contains(&"src/management/relay/bootstrap.rs"));
    }

    /// The scale gate (design §7) and the manifest name the same stores.
    /// Active once `tools/scale_gate/manifest.json` is in the tree.
    #[test]
    fn scale_gate_stores_match_manifest_fixtures() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(SCALE_GATE_MANIFEST);
        let Ok(bytes) = std::fs::read(&path) else {
            eprintln!("scale gate manifest not in this tree yet: {}", path.display());
            return;
        };
        let gate: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let gate_ids: std::collections::BTreeSet<&str> = gate["stores"]
            .as_array()
            .unwrap()
            .iter()
            .map(|store| store["id"].as_str().unwrap())
            .collect();
        let fixtures: std::collections::BTreeSet<&str> =
            MANIFEST.iter().filter_map(|spec| spec.fixture).collect();
        assert_eq!(gate_ids, fixtures, "scale gate stores and manifest fixture ids differ");
    }
}
