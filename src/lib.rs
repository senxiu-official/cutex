//! Shared cutex library surface.
//!
//! The current binary still owns most behavior in `main.rs`.  These modules are
//! the behavior-preserving extraction targets for the staged modularization
//! plan in `agent-log/260629-cutex-modularization-blueprint.md`.

#[macro_use]
mod diagnostic_stderr;

pub mod agent_bus;
pub mod agent_management;
pub mod agent_names;
pub mod name_target_pins;
pub mod app_server;
pub mod build_info;
pub mod browser_relay;
/// Owner approvals for agent actions outside the caller's envelope.
pub mod approvals;
pub mod approval_rules;
pub mod artifacts;
/// Asks (委托): call/return between persistent agents.
pub mod asks;
pub mod catalog;
pub(crate) mod chat_bubbles;
pub mod components;
pub mod cli;
pub mod compat;
pub mod config;
pub mod documents;
pub mod director_address;
pub mod files_revert;
pub mod http;
pub mod im;
pub mod launch;
pub mod management;
pub mod maintenance;
pub mod memory;
pub mod mention_grants;
pub mod peers;
pub mod pan;
pub mod notes;
pub mod notification_levels;
pub mod notify;
pub mod observability;
pub mod owner_notify;
pub mod owner_pins;
mod owner_variables;
pub mod member_requests;
// Staged A: no HTTP/MCP registration or dispatch until the whole feature is ready.
#[allow(dead_code)]
pub(crate) mod work_mode;
pub mod project_agendas;
pub mod platform;
pub mod profiles;
pub mod profile_quota_agents; // r290 P12.
/// One-time r219 on-load migration: archives Task Service / Release rotation /
/// seat stores under `archive/r219-removed/`.
pub mod r219_migration;
pub mod role_revision;
pub mod runtime;
// r290 P5 owner-created recurring schedules.
pub mod schedules;
pub mod personal_assistants;
pub(crate) mod browser_identities;
pub mod services;
pub mod session;
pub mod short_ids;
/// Common store layer (design 058 S0): keyed access, manifest, ratchet.
pub mod store;
/// Deterministic Task Service provider. The public surface is the revised v2
/// contract; the older transition engine remains crate-private implementation
/// evidence for the pre-deployment pilot.
pub mod ui;
/// Backend auto-update: install layout, services, signed releases, `cutex upgrade`.
pub mod upgrade;
/// Workflow runs (W1): approved orchestration scripts whose steps are asks.
pub mod workflows;
#[cfg(feature = "external-subagents")]
pub(crate) mod external_subagents;

#[cfg(test)]
pub(crate) mod test_support;

#[cfg(target_os = "linux")]
pub mod inbound_mail;

#[cfg(all(target_os = "linux", feature = "nci-qstat"))]
pub mod nci_verification;
