use super::*;
fn reference(home: &str, id: &str) -> ProjectRef {
    ProjectRef {
        instance_id: home.into(),
        project_id: id.into(),
    }
}
fn rule(id: &str, scope: Scope, effect: Effect) -> Rule {
    Rule {
        id: id.into(),
        scope,
        effect,
    }
}
fn add(roster: &mut AgentManagementSnapshot, id: &str) {
    use crate::role_revision::Rfc3339;
    let id = ProjectId::new(id).unwrap();
    // The role timestamp is canonical UTC. The management clock can emit
    // a trailing .000 at a second boundary, which is not canonical here.
    let stamp = Rfc3339::new("2026-11-28T00:00:00Z").unwrap();
    roster.project_states.insert(
        id.clone(),
        crate::agent_management::ProjectStateRecord {
            project_id: id,
            lifecycle: ProjectLifecycle::Active,
            revision: 1,
            created_at: stamp.clone(),
            updated_at: stamp,
            archived_at: None,
            workspace_root: None,
            allow_director_ultrafast: false,
            last_director_epoch: None,
        },
    );
}
fn fixture() -> (
    crate::profiles::lifecycle::tests::TestHome,
    Store,
    Assistant,
    AgentManagementSnapshot,
) {
    let home = crate::profiles::lifecycle::tests::TestHome::new();
    let store = Store::open_default().unwrap();
    let row = store
        .begin(
            "owner",
            "create",
            Config {
                name: "scope test".into(),
                profile: "fixture".into(),
                home_instance_id: crate::management::instance::instance_id(),
                project_ids: BTreeSet::new(),
            },
            |_| Ok(()),
        )
        .unwrap();
    let row = store.bind(&row.id, "cutex.scope-fixture").unwrap();
    (home, store, row, AgentManagementSnapshot::empty())
}

#[test]
fn unconfirmed_catalog_projection_rolls_back_its_staged_changes() {
    let (_home, store, _row, mut roster) = fixture();
    add(&mut roster, "prepared-project");
    let result = store.reconcile_project_catalog_with(&roster, false, |tx| {
        let staged: BTreeSet<ProjectRef> = state(&tx, "projects")?;
        assert!(staged.iter().any(|project| project.project_id == "prepared-project"));
        Ok(false)
    }).unwrap();
    assert!(result.is_none());
    let committed: BTreeSet<ProjectRef> = state(&store.connection().unwrap(), "projects").unwrap();
    assert!(!committed.iter().any(|project| project.project_id == "prepared-project"));
    store.reconcile_project_catalog(&roster).unwrap();
    let committed: BTreeSet<ProjectRef> = state(&store.connection().unwrap(), "projects").unwrap();
    assert!(committed.iter().any(|project| project.project_id == "prepared-project"));
}

#[test]
fn pa_tool_uses_committed_catalog_during_another_write_and_retries() {
    let (_home, store, row, mut roster) = fixture();
    add(&mut roster, "stale-project");
    store.reconcile_project_catalog(&roster).unwrap();

    let mut writer = store.connection().unwrap();
    let write = writer.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).unwrap();
    let caller = row.session_id.as_deref().unwrap();
    let reply = super::super::tools::call(&store, caller, "pa_self", &json!({})).unwrap();
    assert_eq!(reply["id"], row.id);
    assert!(!refresh_committed(&store).unwrap());
    let projects: BTreeSet<ProjectRef> = state(&store.connection().unwrap(), "projects").unwrap();
    assert!(projects.iter().any(|project| project.project_id == "stale-project"));
    drop(write);

    assert!(refresh_committed(&store).unwrap());
    let projects: BTreeSet<ProjectRef> = state(&store.connection().unwrap(), "projects").unwrap();
    assert!(!projects.iter().any(|project| project.project_id == "stale-project"));
}

#[test]
fn scope_matches_future_projects_and_paginates_without_the_old_256_limit() {
    let (_home, store, row, mut roster) = fixture();
    add(&mut roster, "one");
    add(&mut roster, &row.coordination_project_id);
    store.reconcile_project_catalog(&roster).unwrap();
    let rules = [rule("all", Scope::All, Effect::Include)];
    let saved = store
        .save_project_scope(
            &row.id,
            "scope",
            0,
            &rules,
            &BTreeSet::new(),
            &BTreeSet::new(),
        )
        .unwrap();
    assert_eq!(
        saved["effective"].as_array().unwrap().len(),
        1,
        "internal PA projects never become management scope"
    );
    for n in 0..301 {
        add(&mut roster, &format!("project-{n:03}"));
    }
    store.reconcile_project_catalog(&roster).unwrap();
    let fresh = store.get(&row.id).unwrap();
    assert_eq!(fresh.config.project_ids.len(), 302);
    let renamed = store
        .configure(
            "owner",
            &row.id,
            "large-scope-name",
            fresh.revision,
            &Update::Name {
                name: "renamed large scope".into(),
            },
            |_| Ok(()),
        )
        .unwrap();
    assert_eq!(
        renamed.config.project_ids.len(),
        302,
        "a persisted dynamic projection must not hit the static input cap when changing a name"
    );
    assert!(fresh.revision > row.revision);
    let mut cursor = String::new();
    let mut seen = BTreeSet::new();
    loop {
        let page = store.project_scope_view(&row.id, &cursor, 100).unwrap();
        for r in page["effective"].as_array().unwrap() {
            assert!(seen.insert(r["projectId"].as_str().unwrap().to_owned()));
        }
        match page["nextCursor"].as_str() {
            Some(next) => cursor = next.into(),
            None => break,
        }
    }
    assert_eq!(seen.len(), 302);
    assert_eq!(
        store
            .save_project_scope(
                &row.id,
                "scope",
                0,
                &rules,
                &BTreeSet::new(),
                &BTreeSet::new()
            )
            .unwrap(),
        saved,
        "same-action replay stays exact even after projection changes"
    );
}
#[test]
fn folder_sync_is_authoritative_and_specific_rules_and_project_exceptions_win() {
    let (_home, store, row, mut roster) = fixture();
    let home = &row.config.home_instance_id;
    for id in ["one", "two", "three"] {
        add(&mut roster, id);
    }
    store.reconcile_project_catalog(&roster).unwrap();
    let folder = Folder {
        id: "section-a".into(),
        name: "Research".into(),
        members: [reference(home, "one")].into(),
    };
    let initial = store
        .save_project_folders("folders", 0, &[folder.clone()])
        .unwrap();
    assert_eq!(
        store
            .save_project_folders("folders", 0, &[folder.clone()])
            .unwrap(),
        initial
    );
    let rules = [
        rule("all", Scope::All, Effect::Include),
        rule(
            "folder",
            Scope::Group {
                group_id: folder.id.clone(),
                name: None,
            },
            Effect::Exclude,
        ),
    ];
    let saved = store
        .save_project_scope(
            &row.id,
            "scope",
            0,
            &rules,
            &BTreeSet::new(),
            &BTreeSet::new(),
        )
        .unwrap();
    assert_eq!(saved["effective"].as_array().unwrap().len(), 2);
    let changed = Folder {
        members: [reference(home, "one"), reference(home, "two")].into(),
        ..folder
    };
    store
        .save_project_folders("folder-update", 1, &[changed])
        .unwrap();
    assert_eq!(
        store.get(&row.id).unwrap().config.project_ids,
        ["three".to_string()].into()
    );
    let mut rules = rules.to_vec();
    rules.push(rule(
        "host",
        Scope::Host {
            instance_id: home.clone(),
        },
        Effect::Include,
    ));
    let out = store
        .save_project_scope(
            &row.id,
            "host",
            1,
            &rules,
            &[reference(home, "one")].into(),
            &[reference(home, "one")].into(),
        )
        .unwrap();
    assert_eq!(
        out["effective"],
        json!([reference(home, "three")]),
        "folder exclusion overrides host inclusion; project exclusion overrides project inclusion"
    );
    store.save_project_folders("remove-folder", 2, &[]).unwrap();
    let unknown = store.project_scope_view(&row.id, "", 100).unwrap();
    assert_eq!(unknown["ready"], false);
    assert_eq!(unknown["unresolvedGroups"], json!(["section-a"]));
    assert!(
        store.get(&row.id).unwrap().config.project_ids.is_empty(),
        "unknown folder never falls through to all/host include"
    );
}
#[test]
fn scope_rejects_foreign_hosts_reserved_tags_stale_revisions_and_changed_actions() {
    let (_home, store, row, mut roster) = fixture();
    add(&mut roster, "one");
    store.reconcile_project_catalog(&roster).unwrap();
    assert!(store
        .save_project_scope(
            &row.id,
            "foreign",
            0,
            &[rule(
                "foreign",
                Scope::Host {
                    instance_id: "foreign".into()
                },
                Effect::Include
            )],
            &BTreeSet::new(),
            &BTreeSet::new()
        )
        .is_err());
    assert!(store
        .save_project_scope(
            &row.id,
            "tag",
            0,
            &[rule(
                "tag",
                Scope::Tag {
                    tag: "future".into()
                },
                Effect::Include
            )],
            &BTreeSet::new(),
            &BTreeSet::new()
        )
        .is_err());
    let rules = [rule("all", Scope::All, Effect::Include)];
    store
        .save_project_scope(
            &row.id,
            "save",
            0,
            &rules,
            &BTreeSet::new(),
            &BTreeSet::new(),
        )
        .unwrap();
    assert!(store
        .save_project_scope(
            &row.id,
            "stale",
            0,
            &rules,
            &BTreeSet::new(),
            &BTreeSet::new()
        )
        .is_err());
    assert!(store
        .save_project_scope(&row.id, "save", 0, &[], &BTreeSet::new(), &BTreeSet::new())
        .is_err());
}
