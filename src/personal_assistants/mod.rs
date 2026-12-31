//! Home-host registry and Director inbox for owner-configured Personal Assistants.
pub mod agenda;
pub(crate) mod padelete;
pub(crate) mod parun;
pub(crate) mod paset;
pub(crate) mod paagenda;
pub(crate) mod pamemo;
pub(crate) mod pasched;
pub(crate) mod paup;
pub mod boundaries;
pub(crate) mod project_contacts;
mod bindings;
mod brief_submission;
pub mod creation_rules;
pub mod director_runtime;
pub(crate) mod owner_rule_edits;
pub(crate) mod crosshost_outbox;
pub mod crosshost_notice;
pub(crate) mod communications;
pub(crate) mod message_body;
pub(crate) mod message_wake;
pub(crate) mod crosshost_requests;
pub mod calendar;
pub mod calendar_subscription;
mod conversation_tools;
pub(crate) mod default_target;
pub mod host;
pub mod lifecycle;
pub mod lifecycle_host;
pub mod naming;
pub mod naming_host;
pub mod recovery;
pub(crate) mod rollback;
mod inbox;
pub use owner_views::overview;
pub mod owner_views;
pub mod owner_instruction;
pub mod own_schedule;
pub mod owner_settings;
pub mod self_actions;
pub mod self_host;
pub(crate) mod self_confirmation;
pub mod self_profile;
pub(crate) mod self_profile_settlement;
pub(super) mod self_supersession;
pub mod self_runtime;
pub mod standalone;
pub mod self_settlement;
pub(crate) mod self_runtime_settlement;
pub(crate) mod self_rollback;
pub mod recurring_source;
pub mod request_notice;
pub(crate) mod request_confirmation;
mod request_staleness;
pub mod request_results;
mod request_stop;
mod request_followup;
pub(crate) mod resource_access;
pub(crate) mod self_local;
pub mod phase1;
pub mod project_scope;
pub(crate) mod project_tasks;
pub mod project_rules;
pub mod project_activity;
pub(crate) mod project_lookup;
pub mod project_admin;
pub mod profile_access;
pub mod parity;
pub mod recurring;
pub mod recurring_health;
pub mod readiness;
pub mod runtime_policy;
#[cfg(test)]
mod runtime_policy_tests;
pub mod write_check;
mod store;
#[cfg(test)]
mod tests;
mod tool_arguments;
pub mod tools;

use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
pub use store::{Store, Update};

pub const CAPABILITY: &str = "personal-assistants-local-v1";
pub(crate) const CROSS_HOST_SCOPE_FEATURE: &str = "personal-assistants-cross-host-scope-v1";
pub(crate) const CROSS_HOST_SCOPE_AVAILABLE: bool = true;
pub const CHANGED_EVENT: &str = "cutex/personalAssistant/changed";
pub use crate::chat_bubbles::Selection as ChatBubbleSelection;

pub fn capabilities() -> serde_json::Value {
    serde_json::json!({"localDirectorRequests":true,"agenda":true,"requiresHandoffConfirmation":true,
        "ownerOperationDelegation":false,"recurringDirectorTemplates":true,"readOnlyCalendarSnapshot":true,
        "qualifiedProjectRefs":true,"crossHostProjectScope":CROSS_HOST_SCOPE_AVAILABLE,"projectAdmin":true,"projectCreation":true,
        "projectRoleAdministration":true,
        "ownerMessageRequestConfirmation":true,"directorRequestConversationCopies":true,"projectAssistantContacts":true,
        "projectArtifactReads":true,"projectServiceReads":true,"workspaceArtifactPublish":true,
        "passiveRequestMarkers":true,"requestAcceptanceEvidence":true,
        "requestReportOutcomes":true,"requestVerification":true,"requestStopReceipts":true,"requestFollowup":true,
        "recurringSubmissionHealth":true,"recurringSubmissionEvidence":true,"projectActivityRead":true,"directorRuntime":true,"paParityV1":true})
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Tier {
    Inbox,
    #[default]
    Coordinator,
    ProjectAdmin,
    Operational,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Operation {
    LiveServices,
    KitActivation,
    Publishing,
    Destructive,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Grants {
    pub tier: Tier,
    #[serde(default)]
    pub operations: BTreeSet<Operation>,
    #[serde(default)]
    pub full_owner: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProjectRef {
    pub instance_id: String,
    pub project_id: String,
}
impl ProjectRef {
    fn local_project(&self) -> Result<&str> {
        require(
            self.instance_id == crate::management::instance::instance_id(),
            "destination_scope_required",
        )?;
        Ok(&self.project_id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "ScopeConfig", into = "ScopeConfig")]
pub struct Config {
    pub name: String,
    pub profile: String,
    pub home_instance_id: String,
    pub project_ids: BTreeSet<String>,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ScopeConfig {
    name: String,
    profile: String,
    home_instance_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_ids: Option<BTreeSet<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_refs: Option<BTreeSet<ProjectRef>>,
}
impl From<Config> for ScopeConfig {
    fn from(c: Config) -> Self {
        let refs = c.project_ids.iter().map(|id| c.project_ref(id)).collect();
        Self {
            name: c.name,
            profile: c.profile,
            home_instance_id: c.home_instance_id,
            project_ids: Some(c.project_ids),
            project_refs: Some(refs),
        }
    }
}
impl TryFrom<ScopeConfig> for Config {
    type Error = &'static str;
    fn try_from(c: ScopeConfig) -> std::result::Result<Self, Self::Error> {
        let ids = match c.project_refs {
            None => c.project_ids.ok_or("project scope required")?,
            Some(refs) => {
                if refs.iter().any(|r| r.instance_id != c.home_instance_id) {
                    return Err("destination scope required");
                }
                let ids = refs.into_iter().map(|r| r.project_id).collect();
                if c.project_ids.is_some_and(|old| old != ids) {
                    return Err("project scope mismatch");
                }
                ids
            }
        };
        Ok(Self {
            name: c.name,
            profile: c.profile,
            home_instance_id: c.home_instance_id,
            project_ids: ids,
        })
    }
}
impl Config {
    fn project_ref(&self, project: &str) -> ProjectRef {
        ProjectRef {
            instance_id: self.home_instance_id.clone(),
            project_id: project.into(),
        }
    }
    fn validate(&self) -> Result<()> {
        require(
            !self.name.trim().is_empty()
                && self.name.chars().count() <= 80
                && !self.name.chars().any(char::is_control),
            "invalid_name",
        )?;
        bounded(&self.profile, 256)?;
        require(
            !self.profile.chars().any(char::is_control),
            "invalid_profile",
        )?;
        bounded(&self.home_instance_id, 100)?;
        require(self.project_ids.len() <= 256, "scope_too_large")?;
        for id in &self.project_ids {
            crate::agent_management::ProjectId::new(id.as_str())
                .map_err(|_| fault("invalid_project_id"))?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Assistant {
    pub id: String,
    pub revision: u64,
    pub config: Config,
    pub grants: Grants,
    pub coordination_project_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordination_project_ref: Option<ProjectRef>,
    pub session_id: Option<String>,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_policy: Option<runtime_policy::AgentRuntime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_transition: Option<runtime_policy::RuntimeTransition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_rules: Option<phase1::RuleSet>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub brief: Option<phase1::BriefState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_scope: Option<project_scope::Selection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_rules: Option<project_rules::RuleSet>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_creation: Option<project_admin::ProjectCreationPolicy>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auto_confirm_project_role_changes: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standalone_agents: Option<standalone::Policy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_access: Option<profile_access::Policy>,
    /// Accounts the owner removed from the default "every local account"
    /// quota scope. Used only while `profile_access` is `None`; an explicit
    /// policy replaces it. Stored in pa_profile_access_excluded, not in the
    /// registry body: older releases rewrite the body without this field, and
    /// the exclusions must survive a rollback and upgrade. Store reads fill
    /// it; views serialize it.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub profile_access_excluded: BTreeSet<String>,
    // Pre-parity rows inherit the same limits as new assistants. Within a stored
    // object, read_stored keeps every omitted flag off.
    #[serde(default, deserialize_with = "parity::read_stored")]
    pub parity: parity::Settings,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    scope_revisions: Vec<ScopeRevision>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScopeRevision {
    project_ref: ProjectRef,
    since: u64,
}
impl Assistant {
    fn scope_since(&self, project: &str) -> u64 {
        self.scope_revisions
            .iter()
            .find(|entry| {
                entry.project_ref.project_id == project
                    && entry.project_ref.instance_id == self.config.home_instance_id
            })
            .map_or(self.revision, |entry| entry.since)
    }
    fn current_scope(&self, project: &str, reviewed: u64) -> bool {
        self.config.project_ids.contains(project)
            && (self.scope_since(project)..=self.revision).contains(&reviewed)
    }
    pub(crate) fn request_revision_current(&self, request: &DirectorRequest) -> bool {
        if request.occurrence.is_some() {
            self.current_scope(&request.project_id, request.assistant_revision)
        } else {
            self.revision == request.assistant_revision
        }
    }
    fn track_scope_change(&mut self, prior: &Assistant) {
        self.scope_revisions = self
            .config
            .project_ids
            .iter()
            .map(|project| {
                let continued = self.enabled == prior.enabled
                    && self.grants.tier == prior.grants.tier
                    && match (&self.project_rules, &prior.project_rules) {
                        (None, None) => self.scope_rules == prior.scope_rules && self.project_scope == prior.project_scope,
                        (Some(_), Some(_)) => true,
                        _ => false,
                    }
                    && phase1::role(self, project) == phase1::role(prior, project)
                    && prior.config.project_ids.contains(project);
                ScopeRevision {
                    project_ref: self.config.project_ref(project),
                    since: if continued {
                        prior.scope_since(project)
                    } else {
                        self.revision
                    },
                }
            })
            .collect();
    }
    pub fn require_active(&self) -> Result<()> {
        require(
            self.enabled && self.session_id.is_some(),
            "assistant_disabled",
        )
    }
    fn scoped(&self, project: &str) -> Result<()> {
        self.require_active()?;
        require(
            self.config.project_ids.contains(project),
            "project_outside_scope",
        )
    }
    pub(crate) fn requestable(&self, project: &str) -> Result<()> {
        self.scoped(project)?;
        require(phase1::role(self, project) != phase1::Role::Observe, "project_observe_only")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Seat {
    pub session_id: Option<String>,
    pub epoch: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RequestState {
    AwaitingOwner,
    Queued,
    Accepted,
    Clarification,
    Declined,
    Completed,
    Cancelled,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectorRequest {
    pub id: String,
    pub assistant_id: String,
    pub project_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_ref: Option<ProjectRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub occurrence: Option<recurring::Occurrence>,
    pub outcome: String,
    pub constraints: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acceptance_criteria: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_to_return: Option<String>,
    pub source_ref: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs_owner: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation: Option<request_notice::Confirmation>,
    pub director: Seat,
    pub assistant_revision: u64,
    pub state: RequestState,
    pub revision: u64,
    pub updated_at: String,
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report_outcome: Option<request_results::ReportOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reported_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<request_results::Verification>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_requested: Option<request_results::StopRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_receipt: Option<request_results::StopReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_on: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_check_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_since: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub report_overdue: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub not_picked_up: bool,
    /// Internal timing anchor after a lifecycle hold; never included in read DTOs.
    #[serde(default, skip_serializing)]
    pub(super) followup_resumed_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Persisted by inbox::save, omitted from public DTOs. Absence stays unknown.
    #[serde(default, skip_serializing)]
    pub(super) ever_accepted: Option<bool>,
}

#[derive(Debug)]
pub struct Fault(pub &'static str);
impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Fault {}
pub(super) fn fault(code: &'static str) -> anyhow::Error {
    Fault(code).into()
}
pub(super) fn require(ok: bool, code: &'static str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(fault(code))
    }
}
pub(super) fn bounded(value: &str, max: usize) -> Result<()> {
    require(
        !value.trim().is_empty() && value.len() <= max,
        "invalid_text",
    )
}
pub(super) fn id(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4().simple())
}

pub(super) fn agent_error_message(code: &'static str) -> &'static str {
    account_error_message(code).unwrap_or_else(|| error_message(code))
}

#[test]
fn applied_account_change_keeps_the_settlement_instruction() {
    assert_eq!(agent_error_message("assistant_profile_effect_applied"),
        "The account change has a saved session receipt. Finish this action using the current session account instead of cancelling it.");
}

pub(crate) fn account_error_message(code: &str) -> Option<&'static str> {
    Some(match code {
        "profile_outside_scope" => "This account is outside the assistant's owner-configured quota access.",
        "profile_binding_changed" => "The provider account binding changed. Review its grant or request a new confirmation.",
        "profile_quota_unavailable" => "The local account quota snapshot is unavailable.",
        "project_creation_director_changed" => "The Director's launch settings changed. Review the current account, model and reasoning before approval.",
        "assistant_profile_effect_applied" => "The account change has a saved session receipt. Finish this action using the current session account instead of cancelling it.",
        "assistant_profile_effect_missing" => "No session account change was committed. Cancel this saved action before configuring a new account.",
        _ => return None,
    })
}

pub(crate) fn error_message(code: &'static str) -> &'static str {
    match code {
        "profile_outside_scope" => "This Profile is outside the assistant's owner-configured quota access.",
        "profile_binding_changed" => "The Profile or account binding changed. Review its grant or request a new confirmation.",
        "profile_quota_unavailable" => "The local Profile quota snapshot is unavailable.",
        "reset_credit_not_available" => "The selected credit is not currently available on this account.",
        "reset_account_identity_unavailable" => "This account's current login could not be verified.",
        "reset_credit_list_unavailable" => "The provider's reset credit state is unavailable.",
        "reset_credit_consume_in_progress" => "A reset for this account is already in progress.",
        "reset_credit_consume_unverified" => "The reset outcome is unverified. Retry the same approval to recover the receipt.",
        "reset_credits_unsupported" => "This provider account does not support consuming reset credits.",
        "project_workspace_changed" => "The selected project directory changed. Review its current location and choose it again.",
        "project_workspace_already_exists" => "The proposed new project directory is already in use.",
        "project_workspace_root_required" => "Choose a workspace directory for the project.",
        "project_workspace_outside_allowed_roots" => "Choose an existing project workspace under an owner-authorized directory.",
        "project_creation_approval_changed" => "The project creation approval no longer matches that proposal or decision.",
        "project_creation_director_changed" => "The Director's launch settings changed. Review the current Profile, model and reasoning before approval.",
        "request_stop_pending" => "This request is stopping. Wait for the Director's stop receipt before revising it.",
        "owner_source_stale" => "The owner reply must arrive after this request revision. Show the current request and use a fresh reply, or confirm it in Management.",
        "owner_source_reused" => "This owner reply already confirms another saved request action. Use a fresh reply for this request.",
        "owner_source_turn_required" => "Request confirmation needs the owner reply's explicit turnId.",
        "owner_source_turn_changed" => "Confirm the request in the active turn containing the owner's fresh reply, or use Management confirmation.",
        "approval_rules_full" => "This host has reached its approval-rule limit. Remove unused rules and retry the same assistant creation.",
        "self_action_owner_settlement_required" => "This assistant action is being settled by the owner. Use its owner settlement entry to finish or cancel the saved action.",
        "assistant_runtime_effect_applied" => "The runtime settings were already committed. Finish the original saved action instead of cancelling it.",
        "assistant_profile_effect_applied" => "The Profile change has a saved session receipt. Finish this action using the current session Profile instead of cancelling it.",
        "assistant_profile_effect_missing" => "No session Profile change was committed. Cancel this saved action before configuring a new Profile.",
        "self_runtime_cancel_then_configure_required" => "No session runtime settings were committed. Cancel this saved action, then choose the intended runtime policy in the owner settings.",
        "owner_settlement_stale" => "The assistant or runtime changed after this owner review. Read its current versions and explicitly review the settlement again.",
        "self_action_has_no_effect_to_settle" => "This action has no unfinished external journal for the owner to settle. Its normal assistant worker can process it.",
        "owner_instruction_not_found"|"owner_instruction_required"|"owner_instruction_not_delivered"|"owner_source_unverified"=>"This action needs a verified owner message. Ask the owner to send the request from the desktop or phone; direct Native/Claude TUI input and shared messages cannot supply owner proof.",
        "director_or_project_paused" => "The Director or project is paused. The owner must resume it before changing its runtime.",
        "director_changed" => "The Director seat changed after this action was prepared. Read the current seat before proposing another action.",
        "director_not_assigned" => "This project currently has no Director.",
        "director_owner_stopped" => "The owner stopped this Director. The delegation remains queued.",
        "project_rules_rollback_snapshot_unavailable" => "This assistant has no legacy project rules snapshot to restore.",
        "director_runtime_confirmation_required" => "This action requires the owner's confirmation for this Director and operation.",
        "open_request_limit" => "This assistant already has 50 requests waiting for owner review or clarification. Retry after an existing request is confirmed, declined, or cancelled.",
        "assistant_unavailable" => "Personal Assistant storage or provisioning is unavailable. Retry the same action.",
        "communication_peer_unavailable" => "The other host could not be reached. Retry the same action to reconcile its receipt.",
        "communication_revoked" => "The owner revoked this communication direction.",
        "assistant_capability_disabled" => "This operation is turned off in the Personal Assistant settings.",
        "communication_not_allowed" => "This contact has no active permission for the requested operation.",
        "communication_attachment_not_granted" => "The recipient must have an active read grant for each exact attachment version.",
        "pair_changed" => "The hosts' current pairing does not match this saved communication.",
        "full_owner_native_confirmation_required" => "Granting full owner access requires native owner confirmation, which this host does not support yet.",
        _ => code,
    }
}

pub fn error_status(error: &anyhow::Error) -> (u16, &'static str) {
    if let Some(error) = error.downcast_ref::<crate::chat_bubbles::BubbleError>() {
        return (error.status, error.code);
    }
    if let Some(e) = error.downcast_ref::<crate::peers::Error>() {
        return match e.code.as_str() {
            "destination_scope_unconfirmed" => (409, "destination_scope_unconfirmed"),
            "destination_scope_stale" => (409, "destination_scope_stale"),
            "grant_replaced" => (409, "grant_replaced"),
            "project_outside_scope" => (403, "project_outside_scope"),
            "owner_required" => (403, "owner_required"),
            "owner_pair_mismatch" | "peers_disabled" | "owner_proof_invalid" => (403, "destination_scope_required"),
            "peer_not_found" | "not_found" => (404, "not_found"),
            "idempotency_conflict" => (409, "action_conflict"),
            "scope_capacity_exceeded" => (409, "scope_too_large"),
            "revision_conflict" | "catalog_changed" => (409, "revision_conflict"),
            "invalid_request" => (400, "invalid_arguments"),
            _ => (503, "assistant_unavailable"),
        };
    }
    if error.downcast_ref::<crate::approval_rules::ApprovalRulesFull>().is_some() {return (409,"approval_rules_full");}
    if let Some(e)=error.downcast_ref::<crate::agent_management::AgentManagementError>() {
        use crate::agent_management::AgentManagementError as E;
        let status=match e {
            E::InvalidRequest(_)|E::InvalidRequestDetail(_)=>400,
            E::Unauthorized|E::NotAuthorizedDirector|E::ProjectSelectionRequired|E::ProjectNotAuthorized=>403,
            E::NotFound(_)=>404,
            E::Removed(_)=>410,
            E::Conflict(_)|E::ConflictDetail(_)|E::NameConflict(_)|E::CreatorPathsChanged(_)=>409,
            E::PersistenceUnavailable|E::HostBusy(_)=>503,
            _=>500,
        };
        return (status,e.code());
    }
    if let Some(e)=error.downcast_ref::<crate::agent_names::NameError>() {
        let status=match e.code {
            "invalid_request"|"agent_name_invalid"=>400,
            "session_not_found"|"agent_not_found"=>404,
            "persistence_unavailable"|"admission_busy"=>503,
            _=>409,
        };
        return (status,e.code);
    }
    if let Some(e) = error.downcast_ref::<crate::schedules::Error>() {
        return match e {
            crate::schedules::Error::NotFound => (404, "template_not_found"),
            crate::schedules::Error::Invalid(_) => (400, "invalid_arguments"),
            crate::schedules::Error::Conflict(_) => (409, "revision_conflict"),
        };
    }
    let Some(Fault(code)) = error.downcast_ref::<Fault>() else {
        return (503, "assistant_unavailable");
    };
    let status = match *code {
        "run_not_found" => 404,
        "upgrade_unavailable" => 503,
        "timezone_unavailable" | "project_directory_unavailable" | "communication_peer_unavailable" => 503,
        "communication_not_found" | "communication_grant_not_found" | "target_unavailable" => 404,
        "project_unresolved" | "request_not_found" | "assistant_not_found" | "project_not_found" | "agent_not_found" | "route_not_found" => {
            404
        }
        "assistant_required"
        | "current_agent_required"
        | "assistant_project_admin_required"
        | "assistant_project_admin_protected_target"
        | "full_owner_native_confirmation_required"
        | "director_required"
        | "owner_required"
        | "communication_revoked"
        | "communication_not_allowed"
        | "communication_attachment_not_granted"
        | "assistant_disabled"
        | "assistant_capability_disabled"
        | "project_observe_only"
        | "project_confirmation_required"
        | "project_workspace_outside_allowed_roots"
        | "project_outside_scope" | "standalone_agent_outside_scope" | "profile_outside_scope" => 403,
        "revision_conflict"
        | "profile_binding_changed" | "reset_credit_not_available" | "reset_account_identity_unavailable"
        | "reset_credit_consume_in_progress" | "reset_credits_unsupported"
        | "pair_changed" | "capability_required" | "communication_identity_changed"
        | "communication_inbox_full" | "invalid_communication_state"
        | "destination_scope_stale"
        | "grant_replaced"
        | "director_changed"
        | "director_or_project_paused"
        | "director_not_assigned"
        | "director_owner_stopped"
        | "director_runtime_confirmation_required"
        | "owner_source_stale"
        | "owner_source_reused"
        | "owner_source_turn_changed"
        | "project_lifecycle_conflict"
        | "project_revision_conflict"
        | "project_presentation_revision_conflict"
        | "stale_project_authority"
        | "project_id_already_used"
        | "project_workspace_changed"
        | "project_workspace_already_exists"
        | "project_creation_approval_changed"
        | "project_creation_director_changed"
        | "personal_assistant_lifecycle_managed"
        | "assistant_lifecycle_locked"
        | "assistant_lifecycle_conflict"
        | "assistant_names_changed"
        | "assistant_rename_stale"
        | "assistant_rename_pending"
        | "self_action_owner_settlement_required"
        | "assistant_runtime_effect_applied"
        | "assistant_profile_effect_applied"
        | "assistant_profile_effect_missing"
        | "self_runtime_cancel_then_configure_required"
        | "owner_settlement_stale"
        | "self_action_has_no_effect_to_settle"
        | "assistant_name_collision"
        | "name_is_profile"
        | "project_scope_rules_required"
        | "project_rules_upgrade_required"
        | "project_rules_preview_required"
        | "project_rules_rollback_review_required"
        | "project_rules_rollback_snapshot_unavailable"
        | "project_scope_folder_unknown"
        | "memory_full"
        | "open_request_limit"
        | "action_conflict"
        | "invalid_transition"
        | "request_stop_pending"
        | "director_changed"
        | "director_missing"
        | "confirmation_stale"
        | "calendar_changed"
        | "destination_scope_required"
        | "project_inactive"
        | "binding_conflict"
        | "provisioning_in_progress"
        | "creation_binding_inactive"
        | "creation_binding_incomplete"
        | "assistant_runtime_unavailable"
        | "assistant_runtime_unsupported"
        | "assistant_runtime_agent_upgrade_required"
        | "assistant_auto_mode_unsupported"
        | "assistant_write_check_unsupported"
        | "assistant_facade_unverified"
        | "assistant_runtime_stop_required"
        | "assistant_runtime_migration_pending"
        | "assistant_agent_migration_required"
        | "assistant_workspace_missing"
        | "assistant_workspace_mismatch"
        | "assistant_permission_mode_missing"
        | "assistant_permission_mode_unsupported"
        | "assistant_memory_migration_required"
        | "assistant_memory_migration_conflict"
        | "assistant_provider_unqualified"
        | "assistant_profile_runtime_unsupported"
        | "assistant_account_unavailable"
        | "assistant_account_runtime_unsupported"
        | "assistant_profile_selector_unsupported"
        | "profile_unavailable"
        | "home_instance_mismatch" => 409,
        "profile_quota_unavailable" | "reset_credit_list_unavailable" | "reset_credit_consume_unverified" => 503,
        _ => 400,
    };
    (status, code)
}
mod operation_notices;
