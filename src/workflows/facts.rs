//! [`Facts`] from the profile, session and Agent Management stores (used by
//! both the management service and the Agent Bus tool path).

use super::engine::{AuthorFacts, Facts, ProfileFact};
use super::model::{RunError, StepPermissions};
use super::store::WorkflowStore;

pub struct LibraryFacts {
    /// The workflow store root (step-session check).
    pub store_root: Option<std::path::PathBuf>,
}

impl LibraryFacts {
    pub fn new() -> Self {
        Self { store_root: WorkflowStore::default_root().ok() }
    }
}

impl Default for LibraryFacts {
    fn default() -> Self {
        Self::new()
    }
}

impl Facts for LibraryFacts {
    fn profile_facts(&self, names: &[String]) -> Result<Vec<ProfileFact>, RunError> {
        let store = crate::profiles::settings_api::load_store()
            .map_err(|e| RunError { code: "profiles_unavailable".into(), message: format!("{e:#}") })?;
        names
            .iter()
            .map(|name| {
                use crate::management::v2::feature_profiles::{require_agent_id, AGENT_REFUSAL_CODE};
                require_agent_id(name).map_err(|error| RunError { code: AGENT_REFUSAL_CODE.into(), message: error.to_string() })?;
                let account = crate::profiles::lookup::find_account(&store, name)
                    .ok()
                    .flatten()
                    .ok_or_else(|| RunError { code: "unknown_profile".into(), message: format!("Account \"{name}\" does not exist") })?;
                let variant_id = crate::profiles::runtime_variants::default_variant_id(account);
                let variant = crate::profiles::runtime_variants::variants(account).into_iter()
                    .find(|variant| variant.id == variant_id)
                    .ok_or_else(|| RunError {
                        code: "workflow_variant_missing".into(),
                        message: "The workflow account's default runtime is unavailable.".into(),
                    })?;
                Ok(ProfileFact {
                    id: account.id.clone(), name: account.name.clone(),
                    runtime: variant.runtime.to_string(), variant_id: Some(variant.id),
                })
            })
            .collect()
    }

    fn author_facts(&self, session_id: &str) -> Option<AuthorFacts> {
        let record = crate::session::store::with_cutex_session_store(|store| {
            store
                .sessions
                .get(session_id)
                .or_else(|| store.sessions.values().find(|record| record.cutex_session_id == session_id))
                .cloned()
        })
        .ok()
        .flatten()?;
        let world = crate::asks::scheduler::HostWorld::load();
        let info = crate::asks::scheduler::SchedulerWorld::directory(&world)
            .ok()
            .and_then(|directory| directory.resolve(None, &record.cutex_session_id).ok().cloned());
        let is_step_session = self
            .store_root
            .as_ref()
            .filter(|root| root.join("runs.sqlite3").exists())
            .and_then(|root| WorkflowStore::open(root).ok())
            .and_then(|store| store.is_step_session(&record.cutex_session_id).ok())
            .unwrap_or(false);
        Some(AuthorFacts {
            permissions: step_permissions(&record).ok(),
            name: info.as_ref().and_then(|i| i.name.clone()),
            profile: record.profile.clone().or_else(|| info.as_ref().and_then(|i| i.profile.clone())),
            cwd: record.cwd.clone(),
            project_id: info.as_ref().and_then(|i| i.project.clone()),
            is_step_session,
        })
    }
}

pub(crate) fn step_permissions(record: &crate::session::model::CutexSessionRecord) -> Result<StepPermissions, String> {
    use crate::agent_management::envelope::{clamp_or_refuse, effective_tool_permissions, PermissionEnvelope, RequestedPermissions};
    if record.is_retired() || record.retired_at.is_some() {
        return Err("The workflow author is retired.".into());
    }
    let envelope = PermissionEnvelope::from_record(record)?;
    let (allow_write, allow_exec) = effective_tool_permissions(record)?;
    let mut permissions = clamp_or_refuse(&envelope, &RequestedPermissions {
        cwd: record.cwd.clone(),
        writable_roots: Some(envelope.writable_roots.iter().skip(1).cloned().collect()),
        ..Default::default()
    }).map_err(|error| error.detail())?;
    permissions.approvals_reviewer = Some("user".into());
    Ok(StepPermissions { permissions, allow_write, allow_exec })
}
