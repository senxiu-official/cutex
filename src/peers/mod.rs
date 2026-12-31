//! Daemon-to-daemon peers. These credentials never confer management authority.
#[cfg(test)]
mod accounts_prep_tests;
mod agent_presentation;
pub mod asks;
pub(crate) mod owner_images;
pub mod audit;
pub mod client;
#[cfg(test)]
mod fixes_tests;
#[cfg(test)]
mod http_tests;
pub mod model;
pub mod names;
mod name_bindings;
mod owner_pair_upgrade;
mod own_host_undo;
pub(crate) use owner_pair_upgrade::FEATURE as OWNER_PAIR_UPGRADE_FEATURE;
#[cfg(test)]
mod names_tests;
pub mod pair;
pub mod pa_scope;
pub(crate) mod pa_members;
pub(crate) mod pa_catalog;
pub mod policy;
pub mod profiles;
pub(crate) mod receipt;
pub mod routes;
pub(crate) mod relay_auth;
mod stall;
pub mod store;
pub mod strip;
pub mod tells;
#[cfg(test)]
pub(crate) mod tells_tests;
#[cfg(test)]
pub(crate) mod tests;
pub mod token;
pub mod wire;
#[cfg(test)]
mod wire_tests;
pub mod worker;

use serde_json::{json, Value};

#[derive(Debug, Clone)]
pub struct Error {
    pub code: String,
    pub status: u16,
    pub retryable: bool,
    pub details: Value,
}
impl Error {
    pub fn new(code: &str, status: u16) -> Self {
        Self {
            code: code.into(),
            status,
            retryable: (status == 429 || status >= 500)
                && !matches!(
                    code,
                    "peer_protocol_error" | "peer_response_too_large" | "peer_unsupported"
                ),
            details: json!({}),
        }
    }
    pub fn is_protocol(&self) -> bool {
        matches!(
            self.code.as_str(),
            "peer_protocol_error" | "peer_response_too_large" | "peer_unsupported"
        )
    }
    pub fn is_transport(&self) -> bool {
        self.status >= 500 && !self.is_protocol()
    }
    pub fn is_address_rejected(&self) -> bool {
        matches!(
            self.code.as_str(),
            "peer_url_insecure" | "peer_callback_forbidden"
        )
    }
    /// Only fixed local codes may become durable failure reasons or diagnostics.
    pub fn request_failure_code(&self) -> &'static str {
        match self.code.as_str() {
            "peer_url_insecure" => "peer_url_insecure",
            "peer_callback_forbidden" => "peer_callback_forbidden",
            "peer_response_too_large" => "peer_response_too_large",
            "peer_unreachable" => "peer_unreachable",
            "persistence_unavailable" => "persistence_unavailable",
            "peer_store_corrupt" => "peer_store_corrupt",
            "peer_event_expired" => "peer_event_expired",
            receipt::UNSPECIFIED_CREATE_REFUSAL => receipt::UNSPECIFIED_CREATE_REFUSAL,
            code => Self::remote_failure_code(code),
        }
    }
    /// The peer can report a known refusal, but cannot impersonate a failure of
    /// our own address validation, response reader, transport or storage.
    pub(super) fn remote_failure_code(code: &str) -> &'static str {
        if code == receipt::RoutingRefusal::Destination.code() {
            return receipt::RoutingRefusal::Destination.code();
        }
        match code {
            "director_changed" => "director_changed",
            "director_required" => "director_required",
            "pair_changed" => "pair_changed",
            "stale_project_authority" => "stale_project_authority",
            "project_revision_conflict" => "project_revision_conflict",
            "operator_grant_revision_conflict" => "operator_grant_revision_conflict",
            "operator_already_granted" => "operator_already_granted",
            "operator_not_granted" => "operator_not_granted",
            "project_outside_scope" => "project_outside_scope",
            "project_observe_only" => "project_observe_only",
            "assistant_capability_disabled" => "assistant_capability_disabled",
            "destination_scope_stale" => "destination_scope_stale",
            "target_unavailable" => "target_unavailable",
            "communication_not_found" => "communication_not_found",
            "communication_revoked" => "communication_revoked",
            "communication_not_allowed" => "communication_not_allowed",
            "communication_attachment_not_granted" => "communication_attachment_not_granted",
            "communication_inbox_full" => "communication_inbox_full",
            "communication_identity_changed" => "communication_identity_changed",
            "action_conflict" => "action_conflict",
            "scope_changed" => "scope_changed",
            "grant_replaced" => "grant_replaced",
            "outside_scope" => "outside_scope",
            "owner_pair_mismatch" => "owner_pair_mismatch",
            "owner_pair_upgrade_token_invalid" => "owner_pair_upgrade_token_invalid",
            "peer_feature_unsupported" => "peer_feature_unsupported",
            "scope_revision_conflict" => "scope_revision_conflict",
            "owner_proof_invalid" => "owner_proof_invalid",
            "catalog_changed" => "catalog_changed",
            "revision_conflict" => "revision_conflict",
            "observe_only" => "observe_only",
            "intent_mismatch" => "intent_mismatch",
            "intent_unavailable" => "intent_unavailable",
            "grantRevoked" => "grantRevoked",
            "grantNotFound" => "grantNotFound",
            "staleRevision" => "staleRevision",
            "peerPolicyDenied" => "peerPolicyDenied",
            "peerUnavailable" => "peerUnavailable",
            "persistenceUnavailable" => "persistenceUnavailable",
            "featureUnsupported" => "featureUnsupported",
            "preparationExpired" => "preparationExpired",
            "actionConflict" => "actionConflict",
            "receiptPending" => "receiptPending",
            "targetOutsideManagement" => "targetOutsideManagement",
            "roleChanged" => "roleChanged",
            "scopeEscalation" => "scopeEscalation",
            "resourceNotFound" => "resourceNotFound",
            "invalidIntent" => "invalidIntent",
            "invalid_request" => "invalid_request",
            "request_too_large" => "request_too_large",
            "not_found" => "not_found",
            "recipient_outside_boundary" => "recipient_outside_boundary",
            "personal_assistant_request_required" => "personal_assistant_request_required",
            "peer_policy_denied" => "peer_policy_denied",
            "peer_asks_disabled" => "peer_asks_disabled",
            "peer_hops_exceeded" => "peer_hops_exceeded",
            "peer_rate_limited" => "peer_rate_limited",
            "peer_cancellation_backlog" => "peer_cancellation_backlog",
            "peer_sender_capacity" => "peer_sender_capacity",
            "wake_not_allowed" => "wake_not_allowed",
            "ask_id_conflict" => "ask_id_conflict",
            "idempotency_conflict" => "idempotency_conflict",
            "ask_not_found" => "ask_not_found",
            "ask_gone" => "ask_gone",
            "remote_unsupported" => "remote_unsupported",
            "peer_request_incompatible" => "peer_request_incompatible",
            "peer_unavailable" => "peer_unavailable",
            "peer_not_found" => "peer_not_found",
            "peer_user_unsupported" => "peer_user_unsupported",
            "peer_already_active" => "peer_already_active",
            "pair_incomplete" => "pair_incomplete",
            "invalid_pairing_code" => "invalid_pairing_code",
            "self_peer" => "self_peer",
            "peer_exists" => "peer_exists",
            "label_taken" => "label_taken",
            "id_not_found" => "id_not_found",
            "id_ambiguous" => "id_ambiguous",
            "delegation_loop" => "delegation_loop",
            "peer_protocol_error" => "peer_protocol_error",
            "peer_unsupported" => "peer_unsupported",
            "identity_changed" => "identity_changed",
            "peer_credential_required" => "peer_credential_required",
            "remote_credential_refused" => "remote_credential_refused",
            "loopback_only" => "loopback_only",
            "peer_callback_unavailable" => "peer_callback_unavailable",
            _ => "peer_request_failed",
        }
    }
    pub fn value(&self) -> Value {
        json!({"code":self.code,"message":self.code.replace('_', " "),"retryable":self.retryable,"details":self.details})
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.code)
    }
}
impl std::error::Error for Error {}
impl From<anyhow::Error> for Error {
    fn from(_: anyhow::Error) -> Self {
        Self::new("persistence_unavailable", 503)
    }
}
impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Self::new("persistence_unavailable", 503)
    }
}
impl From<serde_json::Error> for Error {
    fn from(_: serde_json::Error) -> Self {
        Self::new("invalid_request", 400)
    }
}
pub type Result<T> = std::result::Result<T, Error>;

pub fn instance_id() -> String {
    // The ignored two-daemon fixture is a client of a real private daemon.
    // Ordinary unit tests keep management's fixed test ID. This test-only
    // adapter reads only that marked HOME's public instance ID; authentication
    // remains the real receiver's unchanged token + instance-header gate.
    #[cfg(test)]
    if crate::config::env::var_os("CUTEX_PEER_NAME_FIXTURE").is_some() {
        if let Some(home)=crate::config::paths::home_dir() {
            if home.join(crate::config::paths::PRIVATE_HOME_MARKER).is_file() {
                if let Ok(selected)=crate::config::paths::config_dir() {
                    if selected==home.join(".cutex") {
                        if let Ok(id)=std::fs::read_to_string(selected.join("instance-id")) {
                            if valid_id(id.trim()) {return id.trim().into();}
                        }
                    }
                }
            }
        }
    }
    crate::management::instance::instance_id()
}
pub fn now() -> String {
    crate::management::instance::now_utc()
}
pub fn valid_id(id: &str) -> bool {
    id.strip_prefix("ci-")
        .is_some_and(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
}
pub fn valid_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 32
        && label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

#[cfg(test)]
mod review2_client_tests;
#[cfg(test)]
mod review2_policy_tests;
#[cfg(test)]
mod review2_worker_tests;
#[cfg(test)]
mod review_protocol_tests;
#[cfg(test)]
mod review_snapshot_tests;
#[cfg(test)]
mod review_view_tests;
#[cfg(test)]
mod review_worker_tests;
