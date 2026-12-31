//! Minimal project-owned Agent lifecycle service.
//!
//! The provider owns project authority, Agent ownership metadata, action
//! idempotency, and receipts. Process/thread/Agent Bus work remains behind the
//! production lifecycle adapter so the durable state machine can be tested
//! without creating real Agents.

mod archive;
mod automatic_online;
pub use automatic_online::AutomaticManagedOnline;
mod bootstrap_intent;
mod create_abandon;
mod durable_adoption;
mod durable_import;
mod quick_chat_promote;
pub use quick_chat_promote::*;
/// Child ⊆ creator permission check for agent-initiated launches.
pub mod envelope;
pub mod creator_paths;
mod explicit_launch;
mod fence_first;
mod host_hold;
pub use host_hold::{
    host_fence_registered, host_fence_releases, outside_host_fence, verify_claim_outside_host_fence,
};
pub use fence_first::{fence_first_active, with_fence_first};
/// Delivery state of create / replace start messages (read-only).
pub mod first_message;
mod human_config;
pub use human_config::*;
mod human_runtime;
pub use human_runtime::*;
mod launch_lock;
pub use launch_lock::*;
#[cfg(target_os = "linux")]
mod migration;
#[cfg(target_os = "linux")]
mod migration_files;
mod model;
mod names;
#[cfg(target_os = "linux")]
pub use migration::*;
pub(crate) mod member_scope;
mod projects;
mod provider;
pub mod profile_scope;
pub(crate) use provider::project_helper::ArchiveAuthorizationBoundary;
mod runtime_package;
mod stock_runtime;
mod session_delete;
pub(crate) use session_delete::store_references as session_delete_references_in;
pub mod pending_forget;
mod sparse;
mod name_projection;
pub(crate) mod roster_map;
mod roster_sql;
pub(crate) use roster_sql::{reference_meta_at as roster_reference_meta_at, RosterMeta};
pub use roster_sql::{
    ensure_legacy_authoritative as ensure_roster_legacy_authoritative,
    export_previous as export_roster_previous, import_legacy as import_roster_legacy,
    read_committed as read_committed_roster, status as roster_status, ExportReport as RosterExportReport,
    ImportReport as RosterImportReport,
    start_roster_audit_exporter,
};
mod store;

pub use archive::*;
pub use bootstrap_intent::*;
pub use create_abandon::*;
pub use durable_adoption::*;
pub use durable_import::*;
pub use explicit_launch::*;
pub(crate) use explicit_launch::{launch_file_stamp, LaunchFileStamp};
pub use model::*;
pub use projects::*;
pub use provider::*;
pub use runtime_package::*;
pub use stock_runtime::*;
pub use session_delete::*;
pub use sparse::*;
pub use store::*;

pub const AGENT_MANAGEMENT_CONTRACT: &str = "cutex/agent-management/v1";
pub const AGENT_MANAGEMENT_START_CONTROL_TYPE: &str = "cutex.agent_management.start.v1";
/// A notice to the requester of a create / replace (its start message was
/// not delivered). Only the in-process Management principal sends it.
pub const AGENT_MANAGEMENT_NOTICE_CONTROL_TYPE: &str = "cutex.agent_management.notice.v1";
pub const AGENT_MANAGEMENT_SYSTEM_SENDER: &str = "AgentManagementSystem";
pub const AGENT_MANAGEMENT_MAX_BODY_BYTES: usize = 256 * 1024;

mod runtime_permit;
pub use runtime_permit::RuntimeExecutionPermit;
