//! Inter-agent registry, message routing, delivery modes.
//!
//! Target boundary: keep volatile `runtime_agent_id` routing here, while durable
//! `cutex_session` identity remains in `session`.

pub mod agent_auth;
pub mod audit;
pub mod boundary;
pub mod busy_delivery;
pub mod contact_delivery;
pub mod client;
pub mod claude_occurrence;
pub mod delivery;
pub mod groups;
pub mod identity;
pub mod job_completion;
pub mod maintenance_delivery;
pub mod launch;
pub mod mcp;
pub(crate) mod deprecated_tools;
pub mod mcp_browser;
pub mod peer_tell;
pub mod claude_task;
pub mod rename_notice;
pub mod quota_notice;
pub mod operation_notices;
pub mod model;
pub mod projection;
pub mod ready_reconnect;
pub mod queue;
pub mod routing;
pub mod server;
pub mod service;
pub mod service_identity;
pub mod store;
pub mod tool_policy;
pub mod wake_log;
pub mod web_search;

pub mod alarms;
pub mod notice_view;

pub mod runtime_gate_notice;

pub mod native_subagent;
