//! Final agent writes share the roster mutation fence with membership and
//! Director changes. Approval waits must finish before entering this scope.
use super::store::{Caller, ServicesError, ServicesResult};
use crate::agent_management::AgentManagementStore;
use std::{cell::RefCell, collections::BTreeSet};

thread_local! {
    static PA_PROJECTS: RefCell<Option<(String, BTreeSet<String>)>> = const { RefCell::new(None) };
}

pub(super) fn pa_projects(session: &str) -> BTreeSet<String> {
    PA_PROJECTS.with(|value| value.borrow().as_ref()
        .filter(|(owner, _)| owner == session).map(|(_, projects)| projects.clone()))
        .unwrap_or_else(|| read_pa_projects(session))
}

pub(super) fn read_pa_projects(session: &str) -> BTreeSet<String> {
    current_pa_projects(crate::personal_assistants::resource_access::read_access(session).1)
}

pub(super) fn current_pa_projects(mut projects: BTreeSet<String>) -> BTreeSet<String> {
    if !projects.is_empty() {
        let Ok(roster) = crate::memory::load_agent_management_directory() else {
            return BTreeSet::new();
        };
        retain_known_projects(&mut projects, &roster);
    }
    projects
}

fn retain_known_projects(projects: &mut BTreeSet<String>, directory: &crate::agent_management::AgentManagementSnapshot) {
    projects.retain(|project| crate::agent_management::ProjectId::new(project).ok()
        .is_some_and(|id| crate::memory::project_is_known(directory, &id)));
}

fn with_pa_projects<T>(caller: &Caller, run: impl FnOnce() -> T) -> T {
    struct Restore(Option<(String, BTreeSet<String>)>);
    impl Drop for Restore {
        fn drop(&mut self) {
            PA_PROJECTS.with(|value| *value.borrow_mut() = self.0.take());
        }
    }
    let Caller::Agent { cutex_session_id, .. } = caller else {
        return run();
    };
    let projects = crate::personal_assistants::resource_access::read_access(cutex_session_id).1;
    let _restore = Restore(PA_PROJECTS.with(|value| value.replace(Some((cutex_session_id.clone(), projects)))));
    super::change_notice::with_actor(caller, run)
}

pub(super) fn commit<T>(
    caller: &Caller,
    revalidate: bool,
    mutation: impl FnOnce(&Caller) -> ServicesResult<T>,
) -> ServicesResult<T> {
    if !revalidate {
        // Internal test adapters explicitly provide their trusted caller.
        return mutation(caller);
    }
    let roster = AgentManagementStore::open_default().map_err(ServicesError::unavailable)?;
    with_pa_projects(caller, || commit_in(&roster, caller, mutation))
}

fn commit_in<T>(
    roster: &AgentManagementStore,
    caller: &Caller,
    mutation: impl FnOnce(&Caller) -> ServicesResult<T>,
) -> ServicesResult<T> {
    let _fence = roster.lock_mutations().map_err(ServicesError::unavailable)?;
    let snapshot = roster.directory_snapshot_shared().map_err(ServicesError::unavailable)?;
    let fresh = match caller {
        Caller::Owner => Caller::Owner,
        Caller::Agent { cutex_session_id, .. } => {
            let projects = crate::asks::directory::Directory::director_projects(&snapshot, cutex_session_id);
            Caller::Agent {
                cutex_session_id: cutex_session_id.clone(),
                project_id: (projects.len() == 1).then(|| projects[0].clone()),
            }
        }
    };
    if let (
        Caller::Agent { project_id: before, .. },
        Caller::Agent { project_id: after, .. },
    ) = (caller, &fresh) {
        if before != after {
            return Err(ServicesError::new(
                403,
                "not_service_owner",
                "your project context changed while the request was pending; retry in the current project",
            ));
        }
    }
    PA_PROJECTS.with(|projects| {
        if let Some((_, projects)) = projects.borrow_mut().as_mut() {
            retain_known_projects(projects, &snapshot);
        }
    });
    crate::director_address::with_authority_snapshot(&snapshot, || mutation(&fresh))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::store::{RegisterRequest, ServiceStore, UpdateRequest};

    #[test]
    fn final_write_refreshes_membership_and_serializes_director_changes() {
        let root = std::env::temp_dir().join(format!("services-authority-{}", uuid::Uuid::new_v4()));
        let roster = AgentManagementStore::open(root.join("roster")).unwrap();
        let services = ServiceStore::new(root.join("services"), "test").with_port_probe(|_| true);
        let registrant = "cutex.00000000-0000-0000-0000-000000000001";
        let old = "cutex.00000000-0000-0000-0000-000000000002";
        let new = "cutex.00000000-0000-0000-0000-000000000003";
        let caller = |id: &str| Caller::Agent { cutex_session_id: id.into(), project_id: Some("proj".into()) };
        services.register(serde_json::from_value::<RegisterRequest>(serde_json::json!({
            "slug":"board", "projectId":"proj", "ownerScope":"project", "ownerCutexSessionId":registrant,
            "runtime":"managed", "command":"fixture"
        })).unwrap(), &Caller::Owner).unwrap();
        let set_director = |director: &str| {
            let _fence = roster.lock_mutations().unwrap();
            roster.with_state(true, |mut snapshot| {
                snapshot.projects.insert(crate::agent_management::ProjectId::new("proj").unwrap(),
                    serde_json::from_value(serde_json::json!({"project_id":"proj", "authorized_director_session":director,
                        "authority_epoch":1, "updated_at":"2026-10-28T00:00:00Z"})).unwrap());
                Ok((snapshot, (), true))
            }).unwrap();
        };
        set_director(old);
        let (session_record, _) = services.register(serde_json::from_value::<RegisterRequest>(serde_json::json!({
            "slug":"session-board", "projectId":"proj", "ownerScope":"session", "ownerCutexSessionId":registrant,
            "runtime":"managed", "command":"fixture"
        })).unwrap(), &Caller::Owner).unwrap();
        let rename = |name: &str| UpdateRequest { display_name: Some(name.into()), ..Default::default() };
        // The original caller's project hint cannot revive removed membership.
        assert_eq!(commit_in(&roster, &caller(registrant), |fresh| services.update("board", rename("stale"), fresh))
            .unwrap_err().code, "not_service_owner");
        commit_in(&roster, &caller(old), |fresh| {
            assert!(roster.try_lock_delivery_mutations().unwrap().is_none(), "handoff fence must span write");
            services.update("board", rename("before handoff"), fresh)
        }).unwrap();
        set_director(new);
        assert_eq!(commit_in(&roster, &caller(old), |fresh| services.update("board", rename("stale director"), fresh))
            .unwrap_err().code, "not_service_owner");
        commit_in(&roster, &caller(new), |fresh| services.update("board", rename("new director"), fresh)).unwrap();
        assert_eq!(services.get("board").unwrap().display_name, "new director");
        assert_eq!(commit_in(&roster, &caller(old), |fresh| services.update("session-board", rename("old"), fresh))
            .unwrap_err().code, "not_service_owner");
        let updated = commit_in(&roster, &caller(new), |fresh| {
            services.register(serde_json::from_value(serde_json::json!({
                "slug":"session-board", "displayName":"handoff", "runtime":"managed", "command":"fixture"
            })).unwrap(), fresh).map(|(record, _)| record)
        }).unwrap();
        assert_eq!(updated.created_at, session_record.created_at);
        assert_eq!(updated.owner_cutex_session_id, session_record.owner_cutex_session_id);
        assert_eq!(updated.project_id, session_record.project_id);
        assert_eq!(updated.owner_scope, session_record.owner_scope);
        let promote = UpdateRequest { owner_scope: Some("project".into()), ..Default::default() };
        assert_eq!(commit_in(&roster, &caller(new), |fresh| services.update("session-board", promote.clone(), fresh))
            .unwrap_err().code, "not_service_owner");
        assert_eq!(services.update("session-board", promote, &Caller::Owner).unwrap().owner_scope,
            crate::services::store::ServiceOwnerScope::Project);
        let notices = services.load().unwrap().pending_service_notices;
        assert!(notices.len() >= 3);
        for (notice, actor) in notices.iter().take(3).zip([old, new, new]) {
            assert_eq!(notice.recipient, registrant);
            assert_eq!(notice.payload()["actor"]["id"], actor);
            assert_eq!(notice.payload()["actor"]["kind"], "agent");
        }
    }
}
