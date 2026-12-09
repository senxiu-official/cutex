use super::*;
use crate::agent_management::{AgentManagementStore, ProjectAuthority, ProjectId};
use crate::role_revision::{CutexSessionId, Rfc3339};

pub(crate) const NAME: &str = "Remote-rule PA";
pub(crate) const PROJECT: &str = "name-preflight-project";

pub(crate) fn install(caller: &str, catalog: &str) -> (String, String) {
    let roster = AgentManagementStore::open_default().unwrap();
    let project_id = ProjectId::new(PROJECT).unwrap();
    roster
        .with_state(true, |mut state| {
            state.projects.insert(
                project_id.clone(),
                ProjectAuthority {
                    project_id,
                    authorized_director_session: CutexSessionId::new(caller).unwrap(),
                    authority_epoch: 1,
                    updated_at: Rfc3339::new(crate::management::instance::now_utc()).unwrap(),
                },
            );
            Ok((state, (), true))
        })
        .unwrap();
    let store = Store::open_default().unwrap();
    let home = crate::management::instance::instance_id();
    let pa = store
        .begin(
            "owner",
            "name-preflight-create",
            super::super::Config {
                name: NAME.into(),
                profile: "fixture".into(),
                home_instance_id: home,
                project_ids: [PROJECT.to_string()].into(),
            },
            |_| Ok(()),
        )
        .unwrap();
    let session = format!("cutex.{}", uuid::Uuid::new_v4());
    let mut pa = store.bind(&pa.id, &session).unwrap();
    use super::super::project_rules::{Rule, RuleSet, Scope};
    pa.project_rules = Some(RuleSet {
        revision: 1,
        rules: vec![Rule {
            id: "group".into(),
            scope: Scope::Folder {
                catalog_instance_id: Some(catalog.into()),
                group_id: "remote-group".into(),
            },
            effect: super::super::project_scope::Effect::Include,
            role: Some(phase1::Role::Coordinate),
            note: None,
        }],
        ..Default::default()
    });
    let mut conn = store.connection().unwrap();
    let tx = conn.transaction().unwrap();
    Store::save(&tx, &pa).unwrap();
    super::super::project_scope::save_state(
        &tx,
        "projects",
        &std::collections::BTreeSet::from([pa.config.project_ref(PROJECT)]),
    )
    .unwrap();
    tx.commit().unwrap();
    (pa.id, session)
}

pub(crate) fn rename(assistant: &str) {
    let store = Store::open_default().unwrap();
    let mut conn = store.connection().unwrap();
    let tx = conn.transaction().unwrap();
    let mut row = Store::read(&tx, assistant).unwrap();
    row.config.name = "Renamed PA".into();
    row.revision += 1;
    Store::save(&tx, &row).unwrap();
    tx.commit().unwrap();
}

pub(crate) fn remove_seat() {
    AgentManagementStore::open_default()
        .unwrap()
        .with_state(true, |mut state| {
            state.projects.remove(&ProjectId::new(PROJECT).unwrap());
            Ok((state, (), true))
        })
        .unwrap();
}

pub(crate) fn archive_project() {
    AgentManagementStore::open_default()
        .unwrap()
        .with_state(true, |mut state| {
            let project_id = ProjectId::new(PROJECT).unwrap();
            let now = crate::management::instance::now_utc();
            let archived = serde_json::from_value(json!({
                "project_id":PROJECT,"lifecycle":"archived","revision":2,
                "created_at":now,"updated_at":now,"archived_at":now,
            }))
            .unwrap();
            state.project_states.insert(project_id, archived);
            Ok((state, (), true))
        })
        .unwrap();
}
