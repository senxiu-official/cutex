use super::*;
use crate::agent_management::{AgentManagementInvocation, AgentManagementStore, ProjectId};
use crate::personal_assistants::{parity, phase1, Assistant, Config, Update};
use crate::profiles::lifecycle::tests::TestHome;
use crate::project_agendas::{Action, Actor, Authority, Choice, Store as Agendas};
use crate::role_revision::CutexSessionId;
use crate::session::{model::CutexSessionRecord, store as sessions};

struct Fixture {
    _home: TestHome,
    store: Store,
    agendas: Agendas,
    row: Assistant,
    caller: VerifiedCaller,
    session: CutexSessionId,
}

impl Fixture {
    fn new() -> Self {
        let home = TestHome::new();
        let roster = AgentManagementStore::open_default().unwrap();
        roster.with_state(true, |mut state| {
            for project in ["selected", "other"] {
                let id = ProjectId::new(project).unwrap();
                state.project_states.insert(id, serde_json::from_value(json!({
                    "project_id":project,"lifecycle":"active","revision":1,
                    "created_at":"2026-10-24T00:00:00Z","updated_at":"2026-10-24T00:00:00Z",
                })).unwrap());
            }
            Ok((state, (), true))
        }).unwrap();
        let store = Store::open_default().unwrap();
        let row = store.begin("owner", "create-agenda-pa", Config {
            name: "Agenda PA".into(),
            profile: "fixture".into(),
            home_instance_id: crate::management::instance::instance_id(),
            project_ids: ["selected".into()].into(),
        }, |_| Ok(())).unwrap();
        let session = CutexSessionId::new(format!("cutex.{}", uuid::Uuid::new_v4())).unwrap();
        let row = store.bind(&row.id, session.as_str()).unwrap();
        let mut record = CutexSessionRecord::new(
            session.as_str().into(),
            Some("agenda-thread".into()),
            crate::platform::host::current_host_name(),
            home.root().to_string_lossy().into_owned(),
            None,
        ).unwrap();
        record.agent_enabled = true;
        record.registration_class = crate::agent_bus::model::AgentRegistrationClass::Persistent;
        record.creation_action = Some(format!("human-agent:personal-assistant-{}", row.id));
        record.current_runtime_agent_id = Some("agenda-runtime".into());
        record.runtime_generation = 3;
        let mut session_rows = sessions::load_cutex_session_store().unwrap();
        session_rows.sessions.insert(session.as_str().into(), record);
        sessions::save_cutex_session_store(&session_rows).unwrap();
        let caller = VerifiedCaller::verify(AgentManagementInvocation {
            caller_cutex_session: session.clone(),
            caller_runtime_agent_id: "agenda-runtime".into(),
        }, 3, "agenda-thread").unwrap();
        let agendas = Agendas::for_host().unwrap();
        for project in ["selected", "other"] {
            agendas.set_choice(project, "enable-agendas", 0, Choice::On).unwrap();
        }
        Self { _home: home, store, agendas, row, caller, session }
    }

    fn switches(&self, action: &str, read: bool, write: bool) {
        let row = self.store.get(&self.row.id).unwrap();
        self.store.configure("owner", &row.id, action, row.revision, &Update::Parity {
            parity: parity::Settings { agenda_read: read, agenda_write: write, ..Default::default() },
        }, |_| Ok(())).unwrap();
    }

    fn call(&self, mut args: Value) -> Result<Value> {
        if args.get("projectId").is_none() {
            args["projectId"] = json!("selected");
        }
        call(&self.store, &self.caller, NAME, &args)
    }

    fn legacy(&self, args: Value, id: &str) -> Result<Value> {
        tools::call(self.session.as_str(), args, id)
    }
}

#[test]
fn independent_switches_cover_new_and_legacy_agenda_paths() {
    let f = Fixture::new();
    let list = json!({"op":"list"});
    let create = json!({"op":"create","actionId":"create-one","title":"One","goal":"Trace"});
    let legacy_create = json!({"op":"create","title":"Legacy","goal":"Trace"});
    assert!(f.call(list.clone()).is_ok());
    assert!(f.legacy(list.clone(), "list").is_ok());
    assert!(require_day_read(&f.store, &f.caller).is_ok());
    assert_eq!(f.call(create.clone()).unwrap_err().to_string(), "assistant_capability_disabled");
    assert!(f.legacy(legacy_create.clone(), "create-old").is_err());

    f.switches("write-only", false, true);
    assert_eq!(f.call(list.clone()).unwrap_err().to_string(), "assistant_capability_disabled");
    assert_eq!(require_day_read(&f.store, &f.caller).unwrap_err().to_string(), "assistant_capability_disabled");
    assert!(f.legacy(list, "list").is_err());
    let first = f.call(create.clone()).unwrap();
    assert_eq!(f.call(create.clone()).unwrap(), first);
    assert!(f.legacy(legacy_create.clone(), "create-old").is_ok());

    f.switches("read-only-again", true, false);
    assert_eq!(f.call(create).unwrap_err().to_string(), "assistant_capability_disabled");
    assert!(f.legacy(legacy_create, "create-old").is_err());
    assert!(f.legacy(json!({"op":"attach","agendaId":first["agendaId"],"artifactId":"af-fixture"}), "attach-old").is_err());
    assert!(crate::project_agendas::artifact_refs::PublishAttachment::prepare_agent(
        &crate::artifacts::Scope::project("selected"), first["agendaId"].as_str(), None, f.session.as_str()
    ).is_err());
    let list = f.call(json!({"op":"list"})).unwrap();
    assert_eq!(list["items"].as_array().unwrap().len(), 2);
}

#[test]
fn scoped_editor_reuses_agenda_revisions_and_records_its_own_actor() {
    // Exercise the nonblocking agenda write without an unrelated authority holder.
    if crate::test_support::test_runs_in_private_home(
        "personal_assistants::paagenda::tests::scoped_editor_reuses_agenda_revisions_and_records_its_own_actor",
    ) {
        return;
    }
    let f = Fixture::new();
    f.switches("edit", true, true);
    let cross_project = f.call(json!({"projectId":"other","op":"create","actionId":"outside","title":"Outside","goal":"Trace"})).unwrap_err();
    assert_eq!(cross_project.to_string(), "agenda_forbidden");

    let owner = Actor { id: "owner", authority: Authority::Owner };
    let first = f.agendas.action("selected", &owner, "owner-create", &Action::Create {
        title: "First".into(), goal: "Goal".into(), status_line: None, notes: None,
    }).unwrap();
    let agenda = first["agendaId"].as_str().unwrap().to_owned();
    f.agendas.action("selected", &owner, "owner-close", &Action::SetState {
        agenda_id: agenda.clone(), expected_revision: 1, state: "closed".into(),
    }).unwrap();

    let edit = |rev, id| json!({"op":"update","agendaId":agenda,"expectedRevision":rev,"actionId":id,"statusLine":"Updated"});
    assert_eq!(f.call(edit(2,"while-closed")).unwrap_err().to_string(), "owner_reopen_required");
    let reopened = f.call(json!({"op":"setState","agendaId":agenda,"expectedRevision":2,"actionId":"reopen","state":"open"})).unwrap();
    assert_eq!(reopened["revision"], 3);
    assert_eq!(f.call(edit(2,"stale")).unwrap_err().to_string(), "revision_conflict");
    assert_eq!(f.call(edit(3,"update")).unwrap()["revision"], 4);
    let detail = f.call(json!({"op":"get","agendaId":agenda})).unwrap();
    assert_eq!(detail["agenda"]["statusBy"], f.session.as_str());

    let pinned = f.call(json!({"op":"setPinOrder","actionId":"pin","agendaIds":[agenda],"expectedOrderRevision":0})).unwrap();
    assert_eq!(pinned["orderRevision"], 1);
    let refs = |rev, id, change| json!({"op":"refs","agendaId":agenda,"expectedRevision":rev,"actionId":id,"change":change});
    for (revision, label) in [(4, "First"), (5, "Second")] {
        let added = f.call(refs(revision,label,json!({"type":"add","label":label,"kind":"url","target":{"url":"https://example.test/"}}))).unwrap();
        assert_eq!(added["revision"], revision + 1);
    }
    let read = f.call(json!({"op":"refs","agendaId":agenda})).unwrap();
    let reordered = f.call(refs(6,"sort",json!({"type":"reorder","refIds":[read["refs"][1]["refId"],read["refs"][0]["refId"]]}))).unwrap();
    assert_eq!(reordered["revision"], 7);
    let read = f.call(json!({"op":"refs","agendaId":agenda})).unwrap();
    assert_eq!(read["refs"][0]["label"], "Second");

    f.store.save_scope_rules(&f.row.id, "observe", 0, &[phase1::Rule {
        id: "observe".into(),
        scope: phase1::Scope::All,
        role: phase1::Role::Observe,
        note: None,
    }]).unwrap();
    assert!(f.call(json!({"op":"get","agendaId":agenda})).is_ok());
    assert_eq!(f.call(edit(7,"observe-edit")).unwrap_err().to_string(), "agenda_forbidden");
    assert!(f.legacy(json!({"op":"update","agendaId":agenda,"expectedRevision":7,"title":"Changed"}), "observe-legacy").is_err());
}

#[test]
fn artifact_attach_defers_on_busy_writer_and_keeps_scope_revision_and_receipt() {
    use crate::artifacts::{Scope, store::{ArtifactStore, tests::{agent, blob}}};

    let f = Fixture::new();
    f.switches("attach-write", true, true);
    let created = f.call(json!({
        "op":"create","actionId":"agenda-for-attachment","title":"Release","goal":"Review",
    })).unwrap();
    let agenda = created["agendaId"].as_str().unwrap();
    let artifacts = ArtifactStore::open_default().unwrap();
    let publish = |project, name| {
        artifacts.publish(
            blob(&Scope::project(project), name, "Synthetic notes", agent("cutex.publisher")),
            u64::MAX,
            chrono::Utc::now(),
        ).unwrap().artifact.artifact_id
    };
    let local = publish("selected", "local.md");
    let outside = publish("other", "outside.md");
    let attach = |action, artifact, revision| json!({
        "op":"attach","actionId":action,"agendaId":agenda,"artifactId":artifact,"expectedRevision":revision,
    });
    let request = attach("attach-local", &local, 1);
    let path = crate::config::paths::runtime_dir().unwrap().join("project-agendas/agendas.sqlite3");
    tools::compete_with_next_assistant_agenda_write(rusqlite::Connection::open(path).unwrap());
    let busy = f.call(request.clone()).unwrap_err();
    assert_eq!(busy.to_string(), "agenda_busy");
    assert_eq!(error_response(&busy).unwrap().0, 503);
    let roster = AgentManagementStore::open_default().unwrap();
    assert!(roster.try_lock_delivery_mutations().unwrap().is_some());
    let mut conn = f.store.connection().unwrap();
    conn.busy_timeout(std::time::Duration::ZERO).unwrap();
    drop(conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).unwrap());

    assert_eq!(
        f.call(attach("attach-outside", &outside, 1)).unwrap_err().to_string(),
        "agenda_artifact_unavailable",
    );
    assert_eq!(
        f.call(attach("attach-stale", &local, 9)).unwrap_err().to_string(),
        "revision_conflict",
    );
    let applied = f.call(request.clone()).unwrap();
    assert_eq!(applied["revision"], 2);
    assert_eq!(f.call(request.clone()).unwrap(), applied);
    f.switches("revoke-attachment-write", true, false);
    assert_eq!(f.call(request).unwrap_err().to_string(), "assistant_capability_disabled");
}

#[test]
fn validation_refuses_actor_metadata_and_missing_revisions() {
    for invalid in [
        json!({"projectId":"selected","op":"list","actor":"owner"}),
        json!({"projectId":"selected","op":"list","actionId":"read-id"}),
        json!({"projectId":"selected","op":"create","actionId":"bad id","title":"Title","goal":"Goal"}),
        json!({"projectId":"selected","op":"attach","actionId":"attach","agendaId":"ag-fixture","artifactId":"af-fixture"}),
        json!({"projectId":"selected","op":"detach","actionId":"detach","agendaId":"ag-fixture","expectedRevision":1,"artifactId":"af-fixture","askRef":{"hostId":"here","askId":"delegation-fixture"}}),
        json!({"projectId":"selected","op":"setPinOrder","actionId":"pin","agendaIds":[],"expectedOrderRevision":-1}),
    ] {
        assert_eq!(parse(&invalid).err().unwrap().to_string(), "invalid_arguments", "{invalid}");
    }
}

#[test]
fn revoked_runtime_cannot_use_a_previous_verified_caller() {
    let f = Fixture::new();
    f.switches("edit", true, true);
    let mut rows = sessions::load_cutex_session_store().unwrap();
    rows.sessions.get_mut(f.session.as_str()).unwrap().runtime_generation += 1;
    sessions::save_cutex_session_store(&rows).unwrap();

    let error = f.call(json!({"op":"create","actionId":"stale","title":"Title","goal":"Goal"})).unwrap_err();
    assert_eq!(error.to_string(), "current_agent_required");
}
